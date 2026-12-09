# 原生 Join 策略、Broadcast 与宽键

本篇记录历史 M5B 的策略接入及所选验收。现行初始策略见[自动广播选择合同](../reference/optimizer-framework.md#初始自动广播的选择合同)。范围是现有JoinStrategy入口迁移、显式right-build Broadcast与普通直接同型宽键Hash，不引入AQE状态权威。

## 分层与合同

入口将JoinStrategy同时传入原生与旧编译；Auto保持保守策略，不据此开启成本自动广播。
Shuffle沿实际普通Join资格Hash；BroadcastRight首批为INNER/LEFT/SEMI/ANTI右侧完整build、左侧probe。right指原SQL/owned树右侧身份，不能因优化器交换左右而偷偷广播另一关系。
不合法Right/Full等形状保留明确fallback reason，不能冒充合法广播；没有Join的显式Broadcast请求明确拒绝。
Generator/Mark/Single/Delim等特殊完整域不切成普通Broadcast。

公共NativePartitionContract新增BroadcastJoin scope8及build_port/probe_port，保留两项实际等值键。
sourceproxy身份、类型/列序与固定来源合同不变；restore核实际LP的Join类型、左右输入与角色完全匹配。
Stage probe是无Exchange的Narrow，每块全Stage恰一次；build经Broadcast Exchange，所有消费者读取全部已选块。
既有OutputTracker完整selected manifests、SHA/Worker广播缓存、失败重算和Attempt选择继续为权威；不新增另一套build状态。

普通直接同型BOOLEAN/DECIMAL/FLOAT/DOUBLE/VARCHAR/DATE/TIME/TIMESTAMP/TIMESTAMPTZ/UUID/BLOB等公共宽键
按固定DuckDB Hash和比较语义取得新分布资格；computed key/复合或不透明类型不随此放开。
仅实际新资格或Broadcast使用format17/Task26，原整数Hash、窗口/Distinct既有宽键不机械升级。
range/table/object组合取能力最大值，旧Worker25派发前拒绝，详见[Task26](../reference/protocols/task.md#task-v26-原生-join-分布合同)。

## 固定上游证据与保留差异

实际检查Spark4.0.1官方：

- `sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala`：
  requiredChildDistribution区分完整build Broadcast和probe Unspecified，逐probe partition访问完整广播关系。
- `sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala`：
  分布不满足才插BroadcastExchange，已有合法属性继续保留。
- `sql/core/src/test/scala/org/apache/spark/sql/JoinSuite.scala`：Join选择与Broadcast禁止hint、build-side选择的实际断言。

本项目采用这些完整build/合法build side与probe分区约束；不引入Spark JVM HashedRelation广播变量，
仍由既有文件Exchange/选中块证明与BroadcastInputCache复用完整Parquet块，每个Task仍由DuckDB本地构造Join。
不宣称跨Task共享DuckDB哈希表，也不声称迁入Spark完整Join/AQE实现。
项目源码依据：typed_execution.cpp已有Broadcast全块与Narrow唯一覆盖、OutputTracker.complete完整物化和Worker既有广播缓存。
固定DuckDB2.0.0实际检查`modules/foundation/common/src/types/hash.cpp::FloatingPointEqualityTransform`与
`modules/foundation/common/src/vector_operations/vector_hash.cpp`；前者统一正负零与NaN，后者按物理类型Hash。
`test/optimizer/joins/join_on_doubles.test`和`join_on_floats.test`包含NaN/负NaN、正负零左右反向及外连接匹配。
实际图准入和serialize/restore身份校验由native规划负责。

## 本批验证选择

协议测试含format17/Task26 roundtrip、旧25拒绝、角色/端口/scope错误、宽键Hash及range/table max能力。
`native_join_network`复用两个真实Worker：六类宽键Hash/Broadcast，普通等值及NULL-safe、重复及DOUBLE NaN/正负零；
VARCHAR另测LEFT/SEMI/ANTI，缺build块、重复probe块与交换角色拒绝；丢失build选中输出沿既有lineage重算。
`native_join_cli`以真实CLI/两Worker核显式策略、Auto reason、重复/NULL与empty build、非法right-build形状及无Join请求。

## 有效验收证据

- `runs/test-runner/20261029T213947Z-0505ab62/report.json`：prepare通过。
- `runs/test-runner/20261029T214034Z-598f9067/report.json`：native_join_cli（8.13秒）、native_join_network（3.46秒）、
  native_raw_query、task_protocol、cluster_registry、native_scan_network、模块与文档检查通过。
  网络含普通等值/NULL-safe宽键跨Worker结果、build完整覆盖/probe唯一覆盖拒绝及丢build输出的选中Attempt重算。
- `runs/test-runner/20261029T214824Z-bb1bcf04/report.json`：native_fragment最终复验通过（2.30秒），
  包括原SQL右侧身份与旧saved Single兼容。旧Single不因新宽键资格重新解释，旧Window/Distinct能力不升版。
- `runs/test-runner/20261029T214303Z-8a73974e/report.json`：pg_native_relations、pg_native_subqueries、pg_native_generators通过；
  该轮另有unit fixture失败，不称整轮全部通过。

证据仅覆盖本机选定场景及两个Worker，不外推生产多机、容量或网络性能。
computed/可抛错键不提前投影，computed/non-equi键、特殊完整域与非法right-build形状保留明确完整域fallback；Auto reason仍是保守Hash，
不据本批宣称成本模型或CBO迁移完成。
自动成本Broadcast、computed keys、分布复用、RangeSort、原生AQE、raw CLI切换、M6/M7和main门槛继续保留。
