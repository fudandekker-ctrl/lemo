# LAG / LEAD 基础能力与分支原始 LocalPlan v40

main集成采用LocalPlan v45，保留main v40–v44类型编码；本文下述v40及测试结果属于来源分支原制品。旧分支v40窗口计划不能与main同版本类型计划混用，当前支持边界见[SQL 能力矩阵](../development/capabilities.md)，全局位置查找及回退条件见[窗口设计](../design/planning/windows.md)，不能把来源制品结果当作后续重编号制品的重新验收。

基线 `564030e`，分支 `codex/operator-extension`。沿 PG → adapter → C++ master → Worker/DuckDB 的原链路补齐基线九类公共类型上的 LAG/LEAD，不包含 FIRST_VALUE 等其他函数、性能优化或新公共类型。

## 来源分支的语义与范围

- 一至三个参数：值；可选 INTEGER 偏移（默认 1）；可选同共同类型默认值（默认有类型 NULL）。偏移可为正、零、负、NULL、外部参数或安全逐行表达式；负偏移沿相反方向，NULL 偏移返回 NULL。
- 目标行不存在时取当前行的默认值；目标存在但值为 NULL 时返回 NULL，不用默认值替换。所有窗口保持 RESPECT NULLS。
- 值/默认值按已采用的公共类型和共同数值类型转换，保留字段身份、DECIMAL 精度、REAL、DATE、BOOLEAN 和文本。派生输入定型后刷新 PG polymorphic WindowFunc 的结果及参数共同类型，原函数 OID/权限保留。
- LAG/LEAD 不受帧内行范围限制；聚合仍受现有帧门禁约束。PG 没有为 LAG/LEAD 提供纯排名那样的帧优化回调，因此保留 frame offset 的 NULL 检查及 ROWS/GROUPS 负值检查；非简单 RANGE frame offset 明确拒绝。不扩展 aggregate RANGE/GROUPS/EXCLUDE。
- 同一 spec 的聚合、排名、LAG/LEAD 放在同一个原生 LogicalWindow 中；输出按聚合、排名、offset 三组排列并以稳定字段 ID 引用，避免 peer 行顺序不同。无排序时不承诺具体输入顺序，但同 spec 输出仍共享同一行顺序。

**求值边界：本切片只开放可证明不失败的参数。** PG 仅按需计算被访问行的值及越界默认值，固定 DuckDB 会提前计算窗口参数。adapter 和独立 LocalPlan validator 均使用既有 `expression_requires_acceptance` 门禁，拒绝可能失败的 value/offset/default 及不安全转换，不能绕过 PG 的 NULL/条件求值边界。已在派生物化边界执行的计算可作为列输入。列、常量、参数、现有安全表达式及扩宽转换可用；一般可失败表达式、IGNORE NULLS、ARRAY 等新类型和任意 UDF 不在本切片。

## 固定源码与差异

- PG 17.4 `utils/adt/windowfuncs.c::leadlag_common`：INTEGER 偏移、NULL 偏移、目标行和当前行默认值；`executor/nodeWindowAgg.c`：frame offset 的独立求值与检查。
- DuckDB v1.4.3 `planner/expression/bound_window_expression.hpp` 和 `function/window/window_value_function.cpp`：typed value/offset/default、提前参数求值、NULL offset 与分区位置计算。本实现原生绑定 WINDOW_LAG/WINDOW_LEAD，不生成业务 SQL。
- 固定 Spark 4.0.1 [windowExpressions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) 的 FrameLessOffsetWindowFunction/Lag/Lead 提供输入、偏移、默认值及 NULL 契约。本切片沿 PG 接入允许安全逐行偏移，与 Spark 的常量偏移限制区分，不宣称全部 Spark 窗口语义迁移完成。

## 计划、分布与恢复

LocalPlan v40 在既有 window 节点追加 `window_offsets` 参数向量，输出跟在聚合和排名输出后。方向、value、INTEGER offset、default、输出类型/可空性及安全求值边界在无 PG 的 codec 路径也检查。v1–v39 字节布局不变并继续读取；旧版本不得携带新字段。Task v5、ExecutionPlan、BoundPlan 和 Remote 外层协议不变；v40 作业须部署本批 master/Worker，不承诺混合版本滚动升级。

master 复用已有按分区键 Hash/无键 Gather 的完整窗口域，无新调度或并行规划路径。持久图保存全部参数；AQE 严格比较器逐项比较方向、值、偏移、默认值，不能在恢复或决策中忽略新状态。三类 offset 保存图场景覆盖选中输出复用、Worker 重启且输出丢失后的 lineage 重算、保留原重试预算；不回到 PG 重编译。

主要代码：`modules/cluster/protocol/include/lemo/protocol/local_plan.hpp`、`modules/cluster/protocol/src/local_plan{,_codec}.cpp`、两段 PG adapter、`modules/cluster/worker/src/local_plan.cpp`、`modules/query/runtime/master/include/lemo/master/plan_comparison.hpp`。未改变模块所有权。

## 开发与最终验证

开发日志位于 `runs/lag-lead-validation/`。`focused-core.log` 中 protocol/typed execution 通过，Worker 最初失败是默认偏移 1 被构造成 BIGINT→INTEGER 的可失败窄转换；修为原生 INTEGER literal 后，原生参数路径接通。`focused-worker-2/3.log` 的保留错误来自对照 SQL 的保留字 alias 和重复命名 WINDOW；修正测试 oracle 后 `focused-worker-4.log` 通过，覆盖 6000 行跨 chunk、动态 NULL/负/零偏移、越界默认值及共享 ROW_NUMBER。

`focused-pg-2.log` 的 86 条真实 PG 对照通过；后续增加 frame offset 错误、无序共享 spec 及派生 AVG/除法定型用例。`focused-final-boundaries.log` 中新 CTest 因误继承 private debug 环境而在启动断言拒绝，属于注册/准备故障；已将 `pg_lag_lead` 加入正常 resident 例外，不放松断言。修正后的 `focused-pg-3.log` 通过。`focused-recovery.log` 覆盖全部 9 个 range/window/offset shuffle 恢复场景，其中新增 offset 三项。

新增 `pg_lag_lead` 是独立正常 resident 集成，包含九种公共类型、分区与全局窗口、NULL/空输入、极值/逐行偏移和当前行默认值、同 spec peer 顺序、参数、Describe 及原函数缓存撤权。原完整 `pg_resident` 不重复该专项。协议测试还覆盖旧版本、字段/类型/NULL 违规、缺失参数、未知字段 ID、非法方向字节；typed execution 检查严格比较器不能漏掉新状态。

公共持久协议与比较器均变化，本轮完整注册 CTest 运行一次，首轮 **68/69 通过**（1056.41 秒），独立 metadata **2/2 通过**（1.26 秒）。唯一失败为新 LAG/LEAD 专项中新增的帧窄转换反例：修正前模块忽略 BIGINT→INTEGER 的帧参数转换并继续返回结果。初始失败保留在 `ctest-final.log`，不改写为一次 69/69。

随后仅收紧 LAG/LEAD 的帧参数准入，并将同名嵌套 LAG/LEAD 的表达式去重限制在当前窗口节点内，防止复用另一个查询层的相同 winref/子槽签名。重建前端转换库/模块后，`pg_lag_lead` 和 `pg_adapter` 补验 **2/2 通过**（46.54 秒），见 `build-supplement.log`、`supplement-final.log`。补验覆盖 **90 条 SQL 对照**、同名嵌套 LAG/LEAD、三组 Describe、无序/peer 共享顺序、帧 NULL/负值与窄转换拒绝、原函数缓存撤权；原始结果保存在 `runs/pg-resident-hd0w1w3t/lag-lead-acceptance.json`。

Worker、master、master planning、query protocol、plan 五个执行相关静态库在补验前后 SHA-256 相同，记录为 `unchanged-runtime-libraries.json`，复用它们的主回归证据，不重跑全量。`artifact-before-supplement.json` 保留首次制品，`artifact.json`/`summary.json` 保存最终制品与范围结论。原 Iceberg fixture 已显式配置，69 项注册完整性见 `registration-final.json`；模块边界 216 个源码/头文件和新增本地文档链接检查通过。

用户后续明确要求按影响范围聚焦验证、无需默认全量；本轮不再追加测试。本地提交，不推送、不合入 main。

## 并行 main 的合并边界

交付时 main 为 `aed2eb9`，并行公共类型扩展的实际 codec 已支持 LocalPlan v44，而本分支按基线使用 v40，存在版本编号冲突。**本分支制品不能直接与该 main 的制品混用或直接按版本号拼接。** 合入时需要整合/重编号 LocalPlan 与新增类型契约，再做联合影响范围验证；本切片没有引入 main 后续的 UUID/BLOB/时间戳/无符号整数等类型，不宣称已经完成该整合。

验证平台限 macOS ARM64 单机回环多进程；不证明 Linux、物理多机、规模容量、完整 Spark/PG 兼容或性能收益。本批不重跑原始 TPC-DS 99。
