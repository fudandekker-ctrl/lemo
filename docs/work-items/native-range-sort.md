# 原生末端 RangeSort 迁移方案

状态：只读设计，尚未实现或运行验收。本文持有原生片段的范围路由、排序证明与有序交付这一独立问题；旧实现及历史验证仍见[Shuffle 分布补齐](shuffle-distribution.md)，不复制成新制品证据。

## 现状与范围

旧 `src/master/planning/relational.cpp::range_sort` 对末端 Sort 采用：准备首排序键→共享已求值输入→原生 MIN/MAX 小状态→广播 bounds→私有范围桶→Range Exchange→分区内排序→删除隐藏字段。`range_sort` 默认开启，但不是当前 CLI 的独立显式开关。
原生 `lower_native_order` 目前只有完整 Gather、DuckDB 排序及已有有限 TopN 局部候选；SQL 排序语义已有实现，缺的是旧分布物理能力。Single/Hash 属性复用属于减少多余 Exchange 的另一性能问题，不应与本项一起重建通用物理优化器。

本项建议先迁移既有 min/max 单调分桶机制，仅支持可证明的终端排序。它不是 Spark RangePartitioner 的采样分位点，不承诺均衡、容量或性能收益。有限 TopN 沿既有 Local/Global 配对；WITH TIES、内部/共享 Sort、含局部切片或证明不足的图保留完整域，不允许截断 peers。

## 已读固定实现与差异

- cspark：`relational.cpp:215` 的共享 bag/minmax/range_sort；`src/worker/local_plan.cpp` 的 `ScalarFamily::RangeBucket`；`src/common/expression.cpp` 的六参数类型合同；`src/plan/typed_execution.cpp` 的终端 PartitionSort、路由图和桶覆盖校验；`src/master/query/coordinator.cpp` 的 `finish` 有序文件交付。
- DuckDB **2.0.0**，固定归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：`src/planner/operator/logical_order.cpp` 的 bindings/projection map，`src/execution/physical_plan/plan_order.cpp` 的 PhysicalOrder 构造，`src/include/duckdb/execution/operator/order/physical_order.hpp` 的本地排序接口，`test/sql/order/test_nulls_first.test` 和 `top_n_nulls.test` 的混合多键、NULL、DESC 行序合同。排序比较及 Task 内执行继续交给该内核；未运行上游测试，未审计整个 spill 恢复实现。
- Spark **4.0.1**，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：官方 [Partitioner.scala](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Partitioner.scala) 的 RangePartitioner/sketch/determineBounds/getPartition，及 [PartitioningSuite](https://github.com/apache/spark/blob/v4.0.1/core/src/test/scala/org/apache/spark/PartitioningSuite.scala) 的重复界限、空输入、候选数小于分区数、加权边界和不均衡采样测试。它按采样权重选择边界并比较查找，不是 cspark 的首键 min/max 数值/前缀映射。
- 同版本 [SortExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SortExec.scala) 区分 OrderedDistribution 和本地排序；[SortSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/SortSuite.scala) 以不重排答案验证多键/全 NULL；[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 先检查分布满足，再补排序，[EnsureRequirementsSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/exchange/EnsureRequirementsSuite.scala) 检查 Single/Hash/Range 兼容及不兼容。仅借鉴分布与本地排序分离、已满足属性复用；不声称已迁移 Spark 采样、均衡和全部属性系统。

## 现有 range_bucket 的精确行为

现六参数合同为 `(value, low, high, 固定桶数, 固定DESC, 固定NULLS_FIRST)`；前三项必须同型，桶数 `1..10000`，结果非 NULL BIGINT。当前类型合同没有独立的 Range 类型白名单，不能据此认为任意内核类型都已获证明。公共 schema 的具体处理如下：

| 类型 | worker 实际路径 | 原生迁移必须保留的边界 |
|---|---|---|
| 有/无符号整数、DECIMAL、BOOLEAN、FLOAT、DOUBLE | DefaultCastAs(DOUBLE)，以 long double 计算比例 | 大整数/小数可能合并到同桶，不能声称精确等宽或均衡；相同/相邻值落同桶由本地原类型排序处理 |
| DATE、TIME、TIMESTAMP、TIMESTAMPTZ | days 或 micros 原生值 | 使用原类型比较语义；不新增时区解释或公共类型 |
| VARCHAR、BLOB | 首个不同前缀后至多八字节、基数257的 unsigned-byte ordinal | 截断只形成平台；VARCHAR 必须无额外 collation，不能用字节桶证明语言排序 |
| UUID | canonical text 后走同一前缀路径 | 旧代码明确依赖 canonical text 与固定内核 UUID 顺序一致；新制品仍需真实 UUID 排序 oracle，不把注释当新增验证 |

边界推导与待验事实须区分：

- 桶数1直接返回0。NULL 在所有其他计算之前单独进入首桶或末桶，不受 DESC 再翻转；全NULL时 MIN/MAX 均NULL仍按该规则路由。
- `low==high` 的有限值（或两者映射为相同DOUBLE）、同前缀无法区分的文本，比例保持0；ASC归首桶、DESC归末桶。所有相等首键必须共桶，后续完整多键排序仍在桶内完成。
- 一般有限数值以 `(v-low)/(high-low)` 映射，截到 `[0,1]`，DESC再取 `1-fraction`。文本使用上述前缀 ordinal，平台不能跨桶逆序。
- 非有限数值且 `h!=l` 时，NaN显式比例1，其余值用 atan 映射；最终NaN比例也归1。`-inf/+inf` 对应端点；全NaN、全同无限值与有限/无限/NaN混合必须分别跑内核排序 oracle，尤其验证 DuckDB 的 NaN 顺序。当前只读源码推导不是运行证明。
- 输出桶 `min(buckets-1,floor(fraction*buckets))`；先按桶序拼接，再由每桶完整原排序键排序。多排序键只用首键分桶，但首键相等的行不能被拆到不同桶；否则后续键无法保证全局顺序。

## 最小原生合同与接入点（拟议）

1. 编译 bridge 复用同一已求值生产 bag。排序键只求值一次，bounds 聚合和路由消费同一选定输出；不得为 metadata 与排序重复执行 volatile/fallible 表达式。MIN/MAX 仍由 DuckDB 聚合执行，不在 master 读取业务数据计算。
2. 将旧 bucket 实现提取为两条路径可复用的受限固定 factory。新 Worker 在私有编译/恢复上下文注册，并验证实际函数来源/实现合同、签名、返回型、固定桶数及方向/NULL参数、value与bounds绑定。**仅比较私有函数名不构成身份或正确性证明**；不允许用户同名函数冒充。序列化必须能在 fresh Worker 原样恢复，不能携带进程局部 closure 状态。
3. 增加原生范围路由和末端排序的明确图合同；候选为下一 graph19/Task28（正式分工时再固定字段/编号）。必须携带或可从 actual graph重做：首键身份、完整有序键序列/方向/NULL、桶数、隐藏桶字段、bounds端口/完整broadcast角色。已有 Single/Hash/TopN 合同不可改义。
4. Worker strictrestore重新验证实际 LogicalOrder、直接绑定、路由factory及bounds来源关系；旧 Worker 无法校验该新资格，须能力门禁。普通未使用Range的新图保持原能力，不按前端版本整体升级。
5. `typed_execution.cpp` 当前 Range 验证显式跳过native，且访问legacy LocalPlan。须增加native实际合同校验：唯一选定完整bounds、同bag来源、路由/排序参数一致、每桶完整生产者覆盖、消费者task.id与bucket一致、无交叉桶/重复/缺失、终端stage且无未证明下游。保原Stage/Attempt/manifest/recovery权威，不增加第二个发布机制。
6. `coordinator.cpp` 当前仅从legacy PartitionSort判定ordered finish。新路径必须在上述证明后按range task.id及其选定文件顺序交付，沿已有单线程/保插入顺序串接；不能依赖RPC完成顺序、普通并行Parquet扫描或无序manifest。隐藏字段不得泄漏公共输出。

不支持类型、collation、内部Sort、无法证明共享bag/函数身份、宽度预算或下游有序性时，编译明确保留Gather及原因。损坏/伪造的持久化合同应拒绝，不能在Worker静默降级成另一执行语义。

## 验收缺口

在实现前固定聚焦用例：ASC/DESC×NULL顺序、多键与隐藏首键、空/全NULL/全同值、重复跨文件、NaN与正负无限、极值整数/DECIMAL精度平台、字符串长公共前缀/BLOB/UUID、freshWorker codec及旧能力拒绝、参数/角色/桶域伪造拒绝。真实网络按原型比较完整行序而非仅bag，覆盖多桶和空桶，并复用原lineage输出丢失重算/选定代际验证。
本设计没有修改执行源码或测试制品，也没有取得上述新制品运行证据。
