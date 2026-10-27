# Task、LocalPlan、远端封装与结果协议

公共定义为 [TaskSpec / ResultManifest](../../../include/cspark/protocol/task.hpp)和[LocalPlan](../../../include/cspark/protocol/local_plan.hpp)；编码校验见 [task.cpp](../../../src/protocol/task.cpp)、[local_plan_codec.cpp](../../../src/protocol/local_plan_codec.cpp)。本文规定协议对象与兼容边界，SQL 能力见[能力矩阵](../../development/capabilities.md)。

## 协议对象和版本

| 对象 | 当前最高版本 | 职责 |
|---|---|---|
| Task | v5 | Query/Stage/Task/Attempt 身份、输入、计算片段、输出端口和布局 |
| LocalPlan | v45 | 类型化任务内关系与表达式；独立于 Task 外壳版本 |
| Remote | v7 | 网络输入定位、来源分类、发布目标及广播完整块证明 |
| Result | v3 | 完整 Attempt 输出清单与表输出用途；数据结果也可保持 v2 |

当前托管集群准入要求 Task 5 / Remote 7 及固定 DuckDB 版本，见[Registry 校验](../../../src/master/cluster/registry.cpp)。编码器按实际字段选用兼容版本，不把最高版本当作所有消息的固定前缀；未知能力必须拒绝，不能降级重提为另一输出用途。混合版本滚动部署没有由兼容 reader 自动得到验证。

## 身份与发布

`query/stage/task/attempt` 标识执行，Worker incarnation 和注册关系区分进程实例。相同 Attempt 和规范描述重发幂等；不同描述不能复用身份。只有关闭完整文件并生成成功清单后才报告成功，调度器验收并选择一个完整 Attempt；失败/迟到输出不参与结果。

数据端口、目标 Schema、分区编号、文件大小及摘要按相应格式校验。输出清单不授权表提交；表适配收到选中候选并确认原生提交后，才能报告写入成功。

## Task 外壳兼容

| 版本 | 新增内容 |
|---|---|
| v1 | 显式历史 SQL Task；旧操作和模分区规则按原意义读取 |
| v2 | `local_plan`、多端口类型化输出和原生计算 |
| v3 | 输入的单文件半开行号范围 `[begin,end)`；空输入不带范围 |
| v4 | 表输出端口与目标 Schema，使用目标字段 ID 写 Parquet |
| v5 | Range 分布及有界直接桶号路由 |

字符串使用 `std::quoted`，不是 JSON。路径、计数、输入范围、Schema、版本、输出覆盖和尾随内容由 codec 与验收层拒绝检查；不能忽略范围后读取整个文件。源文件行号属于各文件，不能当作多文件全局行号。

## LocalPlan

普通执行使用 Worker 原生逻辑计划，PG OID、SQL 文本和后端对象布局不进入片段。LocalPlan 的版本门禁同时约束节点、表达式、参数向量与输出类型。

重要兼容节点包括 v31 多参数聚合、v35 有类型 Empty/零输入、v38/v39 内部组合 Hash 与 Range、v40–v44 新类型、v45 WindowOffset（LAG/LEAD）。v40 旧 LAG/LEAD 分支布局不是合并后的 v45 契约，不能仅因旧分支名称相同就解释为兼容；见[算子集成记录](../../work-items/operator-extension-main-integration.md)。

可失败中间节点须完成既定验收，不能被后续 HAVING/TopK 等裁掉错误；节点内临时物化不是新的 Stage 或可复用输出。计算语义见[参考](../sql-semantics.md)。

## LocalPlan 编码与版本字段

源码核对：2026-10-27，运行源码基线 `c01c4db`。`CSPARK_LOCAL_PLAN VERSION` 后依次是 `inputs`（端口 ID 与 Schema）、`nodes` 和 `outputs`。每个 node 先记录 ID/kind/input_port/children，再记录结果 Schema、可选 predicate、expressions、aggregates 和以下版本条件字段：

| 最低版本 | 固定顺序中的附加字段 |
|---|---|
| v2 | sort key 的方向/NULL 顺序与表达式，随后 limit 标志/值及 offset |
| v3 | 每个 aggregate 在 kind/argument 标志后增加 distinct 标志 |
| v12 | aggregates 后依次写 grouping_sets 和 grouping_functions 两个 `grouping` 列表 |
| v18 | grouping 后写 `rankings`，保留同 spec 的排名类型 |
| v19 | rankings 后写可选 `rows_frame` 与首尾边界/偏移 |
| v31 | 每个 aggregate 的可选单 argument 后再写 `arguments` 向量；由 kind 校验实际参数元数 |
| v45 | rows_frame 后、sort 之前写 `offset_windows`；每项保存 lead 标志及 value/offset/default 三个表达式 |

Schema 按 field ID、名称、type kind/precision/scale 和 nullable 编码。表达式采用递归 `expression kind type nullable relation column name integer children...`；内部枚举值按稳定编号而非名字推断，作用域和字段绑定由语义验证器核对。outputs 逐项保存输出 ID、根 node 和 required 标志。

LocalPlan payload 最多 8 MiB，单个列表最多 10000、累计计数最多 100000、表达式深度小于 64、字符串最多 16384 字节；拒绝 NUL、尾随内容和不被当前版本允许的节点/类型/表达式。Task 外壳最多 16 MiB，Result 最多 8 MiB；嵌套在 BoundPlan 或 submit 消息中还须满足更小的外层上限，不把局部上限当作端到端可提交保证。

## Task 与 Result 字段顺序

当前[Task codec](../../../src/protocol/task.cpp)按字段顺序解析，不能忽略未知字段。类型化 Task 在前缀、执行身份和 operation 后编码表输出信息（若有）、output_directory、引号 LocalPlan、input_ports、output_ports 和 inputs。输入为本地 input/path/bytes、object/URI 或 empty；v3 起每项再写 range 标志。v4 的 `table_output PORT` 自带目标 Schema；v5 则先写 table_output 0/1，可选 `table_port`/table_schema，再进入共同字段。

Result 前缀和相同执行身份后是 operation、可选 table_output 标志、`status succeeded` 与 outputs。v1 每项为 partition/path/rows/bytes；v2/v3 在 partition 前增加 port，v3 要求 LocalPlan 操作且 table_output=1。普通成功清单本身不包含 SHA-256；摘要由输出元数据/选中回执和发布契约绑定，不能仅凭清单字节大小认定内容相同。清单需要结合 Task 完整布局验收，不能从 Result 解码成功推断已选中或已提交。

## Remote v7 广播证明

广播标记保存输入索引和选中完整块 SHA-256，要求完整 Exchange 文件，不与 URI、empty、range 或 native_write 混用。Worker 下载后核对字节与摘要，失败按对应索引报告 FetchFailed。恢复还须核对原 Broadcast 端口与选中回执。

有证明的完整 payload 才可按既有容量和生命周期规则复用；未标记的旧输入仍是普通下载。Remote v6 原生写入和 v7 广播封装各有适用范围，不能只按最大版本推断字段组合有效。

## 旧格式明细与证据

历史 v1 文本示例、逐版本节点布局和验收入口保留在[协议历史快照](../../history/task-protocol-snapshot-2026-10-27.md)。其中旧 Task 4 准入、Gather 限制和“未验证”描述属于对应基线；当前门禁以上表和源码为准。验证选择见[测试规则](../../testing/README.md)。
