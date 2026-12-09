# 原生分区局部 Top-N 候选裁剪

本篇记录早期候选裁剪。现行默认开关、唯一全局消费者与完整候选覆盖见[算子设计](../design/planning/operators.md#topn-的局部候选与最终选择)。

## 范围与合同

基线为 `c305e57`。本批在已有全局 Gather 排序/切片前增加可验证的局部候选裁剪，
不改变默认关闭的原生入口，也不改变固定来源、Attempt 选择或恢复权威。

仅对已优化为 LogicalTopN、有限正数 limit、可由直接列绑定证明的排序键、多个生产 Task
和允许的完整底层计算域进行裁剪。K 为 checked(limit + offset)，局部 offset 必须为零；
各 Task 最多保留 K 行，末端仍按同样排序键执行原 limit/offset。
巨大 K、无界/零 limit、不满足键/输入证明或单 Task 无收益时保留完整 Gather 路径。
隐藏键和整行候选 Schema 在全局排序前不提前删除。

NativeTaskFragment 的可选 Top-N 元数据区分 Local/Global，并保留原 RowLocal/HashJoin/
HashAggregate/HashJoinAggregate 输入分区 scope 与 keys。Local 不得成为结果或表输出，
只能经唯一 Gather 给单 Task Global；两端候选 Schema、排序列位置、方向、NULL 顺序与
K/offset 关系均需一致。Worker 复核真实图，ExecutionPlan 复核两端角色配对及完整生产者覆盖。
PartialAggregate/Single 不能借 Local 合同绕过原全域要求。

格式 5 / Task v11 显式携带 state_codec，使包住聚合末端 finalize/unpack 的候选片段
保留原状态解码能力；旧格式编码不变，旧 Worker 在派发前拒绝。
列位置是已核验候选 Schema 内的零基位置，不是未经证明的输出别名或新的字段身份。

## 网络验证设计

`modules/query/native_planning/tests/network_test.cpp::local_topn_stages` 沿既有两个独立 Worker 子进程、
编译上下文销毁、计划持久化往返及输出验收执行。新增三个各 240 行以上的 Parquet，
含跨文件 NULL 键、NULL 值和重复行，使用 unused 作为每个可观察结果的稳定 tie-breaker。

新增场景包括：

- 单源三文件 Top-N，limit=3、offset=2，严格检查 local limit=5、offset=0；
- Join 后候选裁剪，保留 HashJoin 输入证明；
- 分组 COUNT/SUM/AVG 后候选裁剪，保留 HashAggregate 输入证明及显式 state_codec；
- 单文件无收益与巨大有限 LIMIT 的完整路径回退。

每条裁剪场景读取实际选中输出的 `stage-statistics.txt`，检查候选总行数不超过 K×生产 Task 数，
且严格小于未裁剪的完整行数/组数。结果直接读取最终 Parquet 的实际行序对照固定 DuckDB，
不在验收时重新排序。附加校验 Local 冒充 result、缺失生产者被拒绝，以及 Task v10 Worker
只收到 inventory 探测而没有接到任务。既有十五条全局排序/切片场景继续覆盖回退与边界。

没有新增候选输出丢失故障机制；既有聚合输出失效回归保持原路径，其通过不单独证明所有新候选
故障组合。测试由本批网络子 agent 编写，未自行构建或运行，交由主 agent 统一 runner 验证。

## 固定源码证据与差异

本批网络测试子 agent 实际只读固定 DuckDB **2.0.0** 归档：

- `src/include/duckdb/planner/operator/logical_top_n.hpp`：limit/offset、输出 bindings 继承 child，
  以及 dynamic_filter/unpruned_offset 是额外局部优化状态；局部节点应重新构造。
- `test/sql/order/top_n_nulls.test`：多键 NULLS FIRST、DESC NULLS LAST 且 nosort 验证真实行序。
- `test/sql/order/top_n_limit_zero.test`：LIMIT 0/OFFSET 空结果及重复 zero-sized Top-N 回归。

本批合同/降低子 agent 实际检查并向团队交接：

- Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667` 的
  `limit.scala::TakeOrderedAndProjectExec.doExecute`：分区内 takeOrdered、SinglePartitionShuffle、
  全局 takeOrdered；`TakeOrderedAndProjectSuite` 的十个分区、两排序键、有/无投影和
  sortAnswers=false 场景。
- DuckDB **2.0.0** 的 `optimizer/topn_optimizer.cpp::CanOptimize/Optimize`：常量资格、
  Projection 重排与新建 TopN。

采用局部候选加完整域末端排序的正确性约束，保留 lemo 已有 Shuffle、Schema、Worker 能力
门槛和 DuckDB 排序语义；没有迁移 JVM、Spark Range 排序或全部恢复实现。
未运行上游测试，本轮没有检查目标 Spark 4.0.1 对应实现，不将 3.1.3 阅读证据写成全面迁移证明。

## 最终验证与交付

最终源码摘要（文档收尾前）：`9f13fa6928182680faa212053c2315e180b79aa56e09a1b7640f839ecf594dec`。
统一入口先 --list 核对 native_fragment、native_fragment_network、task_protocol、typed_execution、
cluster_registry、worker_local_plan、pg_native_query、module_boundaries 八项。
`runs/test-runner/20261029T102525Z-fa6abfda/report.json` 构建/注册预检通过；
`runs/test-runner/20261029T102911Z-1dd72fdb/report.json` 首轮统一验证 8/8 通过。

生产实现没有再改动；追加真实接收端拒绝测试以补齐图复核证据：在独立 DuckDB 中先恢复合法
Local/Global，再保持 wire 合法而分别改 Local.limit、Global.offset、排序方向，恢复均须拒绝；
状态合并候选关闭显式 state_codec 同样必须拒绝。仅新增测试后通过统一入口运行 native_fragment，
`runs/test-runner/20261029T103222Z-581e641c/report.json` 通过，其他七项不重复执行。

网络正常路径验证单源、Join、聚合后候选均实际减少选中输出行数且不超过 K×Task 数，
最终真实行序与 DuckDB 一致；Task v10 Worker 在任何派发前拒绝新片段。
PG 专项验证五桶 Join 与分组聚合的 Explain 出现候选上限和 required_task_protocol 11，
并继续覆盖 NULL 顺序、隐藏键、OFFSET、参数、缓存、ACL、执行错误及全局-only 回退。
非法 Local 结果暴露、错配排序/边界、缺生产者与旁路读取沿计划验证拒绝。

以该行为范围选择验证，没有重跑全仓、上游或无关表格式测试；文档本地链接与 diff 检查通过。
本机 macOS ARM64 loopback，未验证多主机、容量、全新恢复机制或生产 HA，默认原生开关保持关闭。
