# 标量函数与集合判断扩展

日期：2026-10-24。承接 expression-types 的 10/99 原始 TPC-DS 基线。本轮只补 IN/NOT IN、NOT、SUBSTRING、文本 CONCAT、LIKE/NOT LIKE；原始查询、24 个来源 Schema 和 Parquet 文件不变。

## 实现边界

公共表达式新增一个 Scalar kind，以白名单函数名承载扩展。common 的 ScalarContract 集中记录名称、原生绑定名称、参数数量、语义类别及执行验收要求；scalar_expression 统一推导参数转换、结果类型及可空性。converter 的 Describe 推导和实际图适配复用它，协议校验再次核对同一契约。Worker 通过契约绑定 DuckDB 原生函数，NOT/IN 使用原生布尔/集合表达式。未登记名称、错误参数和伪造结果 Schema 明确拒绝。

PG adapter 将 ScalarArrayOpExpr 的 = ANY、<> ALL 映射为 IN、NOT IN；支持单维固定列表及列表内标量表达式，不开放一般数组类型、动态数组参数或子查询。空列表的 ANY/ALL 按 false/true 处理；NULL、重复列表项保持 SQL 三值逻辑。没有将 IN 展开成可能指数增长的 OR 树。

SUBSTRING 支持文本及整数索引的两/三参数形式。Worker 将 SQL/PG 起点区间规范化后绑定 DuckDB substring；起点为零或负数不按 DuckDB 的倒数索引解释，负长度报错，严格 NULL 优先。LIKE 默认使用反斜线转义；显式 ESCAPE 传递原始 escape 参数；CONCAT 忽略 NULL，全 NULL 返回空串，仅接受文本实参，PG concat(any) 中的未定类型字面量按文本映射。

沿用既有 BoundPlan、Dataset/RDD/Stage/Task、调度、Shuffle 和恢复机制，不增加分布式状态。窗口、子查询/CTE、外连接继续明确拒绝，不在本轮实现。

## 开发中定位的问题

首轮用例发现 PG concat(any) 的 UNKNOWN 文本字面量，已在 converter 按文本转换；边界用例发现重复显示列名触发既有 Schema 约束，按本轮范围保留限制；类型推导 ABI 仅返回 DataType，测试不应断言其未返回的 nullable 字段，NULL 契约由公共表达式测试验证。一次构建期间追加了 fallible 函数验收标记，旧 common 对象的聚焦断言失败，随后完成最终统一重建再验收；该旧构建结果不作为最终证据。开发日志保留在 runs/scalar-functions-validation/development-focus*.log。

## 验证

现有 local_plan 测试补白名单、类型/可空性及 wire 往返；pg_adapter 补共用推导与异常边界；pg_resident 补两 Worker 三分区执行、Unicode、NULL、集合列表、NOT、转义、SUBSTRING 边界及 Statement/Portal Describe 一致性。没有新增重复测试入口。

完整 99 条使用同一 SF=0.01 数据集、两个独立 Worker，DuckDB oracle 99/99；19 条通过前端 PREPARE，其中 18 条执行并精确一致，Q19 在分布规划阶段失败，80 条编译拒绝。DOUBLE 无容差，其余类型精确比较，有 ORDER BY 时检查序列。逐条结果见 [状态表](../../runs/scalar-functions-final/query-status.md) 和 [原始报告](../../runs/scalar-functions-final/report.json)。

新增通过 Q13、Q15、Q29、Q37、Q48、Q82、Q84、Q91；原 10 条全部保持通过。成功结果的列数/行宽再次核对。原始 99 SQL 的 SHA、24 来源 Schema 与 pin、24 Parquet 文件 SHA 均由 runner 核对不变。18 条中 Q3/Q25/Q37/Q82/Q91 为零行；其他查询也可能返回 NULL 聚合或零计数，因此该小数据基线不是全数据语义或性能认证；非空字符串和 NULL/三值逻辑由已有 resident 集成用例补充。

聚焦 local_plan/pg_adapter/pg_resident 3/3，59.76 秒；独立 frontend-only 构建及 adapter 1/1（C++ 验证后仅重建 PG C 拒绝诊断）；元信息构建和 2/2，1.44 秒；模块边界 206 文件、Python 语法和 diff 检查通过。最终运行源码、测试脚本及二进制共 323 个哈希冻结在 runs/scalar-functions-validation/validated-inputs.json。最终完整主回归一次 68/68，729.20 秒，包括 Hudi/S3/Iceberg、真实 PG resident、两 Worker、typed recovery、全部拆分网络故障场景。network_cluster 44.16 秒通过，本次未复现上一轮的取消等待超时。最终所有 323 个冻结输入哈希均未变化。结果汇总见 [summary.json](../../runs/scalar-functions-validation/summary.json)，主日志见 [main-ctest.log](../../runs/scalar-functions-validation/main-ctest.log)。最终完整回归已覆盖聚焦项，不重复 quick；本轮未提交、未推送。

## 留待讨论的已有框架约束

公共 Schema 当前要求列名唯一；两个未起别名的 SUBSTRING 结果会因重复列名被拒绝。此次保留该约束，独立函数边界测试使用显式别名，TPC-DS 原始 SQL 不动。若要支持重复显示列名，需要单独讨论结果字段身份与显示名称的分离，不在本批修改公共 Schema。

## 剩余 81 条的首次缺口

| 首次错误 | 条数 | 当前边界 |
|---|---:|---|
| unsupported business query shape | 37 | CTE/子查询/集合/分组等复杂查询形状，不能仅凭首次错误细分全部后续缺口 |
| only registered foreign sources | 26 | 当前仅适配直接受控来源；不能把这些错误解释为 26 个表未注册 |
| internal execution parameters | 9 | PG 内部参数/子计划路径，不是外部绑定参数 |
| window expression | 3 | Q12/Q20/Q98，未实现窗口 |
| outer Join | 2 | 未实现外连接 |
| unsupported aggregate | 1 | Q17，原始查询使用 STDDEV_SAMP，当前聚合白名单未支持 |
| Join lacks cross-input equi key | 1 | Q19，中间 Join 不满足现有分布规划前提，保留失败等待讨论 |
| text requires C collation | 1 | Q85，补函数后暴露文本 collation 限制，未放宽语义检查 |
| GROUPING expression | 1 | Q86，未实现 GROUPING/分组集 |

这些都是首次错误，不是互斥的 SQL 功能清单；补齐一个后仍可能有下一层缺口。下一步涉及窗口、子查询/CTE、外连接及 Join 分布规则时先讨论，不在本次顺手扩展。

## 本地提交收尾（2026-10-24）

本次及相互依赖的运行时改动以 `2cbc192` 本地提交，前序多进程测试 `7ef2d89`、原始基线工具 `7a67884` 分开提交，均未推送。收尾前 323 个冻结输入与原验收一致；仅基线 Python 脚本尾随空格作格式清理，清理前后 AST 完全一致，固定 Q96 文本/SHA 未改。未改变运行二进制或其他测试脚本，因此复用本页 68/68 与独立验证，不重跑引擎。原 summary 的 committed=false 是验收当时状态，原始日志不追改；格式等价证明另存 runs/scalar-functions-validation/commit-closeout.json。
