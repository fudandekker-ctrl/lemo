# 原生多来源 Join 树

## 范围

基线 `f3de299`。本批将原生 Query 的双表上限扩展为显式多来源二叉 Join 树，支持
INNER/LEFT/RIGHT/FULL 的受控组合，继续沿 DuckDB 完整原生图、现有 Stage/Task/Hash Exchange
和 Worker 局部执行路径。该切片的原生开关当时默认关闭。现行生产入口和能力边界见[规划总览](../design/planning.md)与[能力矩阵](../development/capabilities.md)。

Native Query v8 / Native Values v7 使用一基后序 `NativeJoinNode`：叶子保存 relation ID，
内部节点保存左右子树 ID、Join kind 和独立 ON；WHERE、GROUP/HAVING、ORDER/slice 保持查询层语义。
旧 v1..v7 的编码和形状约束不变。实际前端能力、权限与缓存检查以代码及验证结果为准。

## 分布式实现

`query.cpp` 从 owned Join 树构造 DuckDB JoinRef；DuckDB 继续负责绑定、关系优化和合法换边。
全部原始固定来源先核对身份、Schema、快照及位置资格，再按优化后真实代理来源选择活跃输入。
优化删去的来源不参与 Stage 覆盖，但原权限及固定来源检查不能省略。

`split.cpp::lower_native_query` 对每个实际 comparison Join 分别取得左右输入的同型整数 Hash
需求。每个子树先固定输出字段次序和宽度，再递归降低为自身 Stage DAG；本层仅保留两个
Exchange 代理，沿原 ColumnBindingReplacer 替换绑定，Worker 接收的每个 Join 片段仍只有两个
已有输入代理，不放宽 HashJoin/RowLocal/Single 的图证明。

每个本层 Join 重新 Hash 两个子树的完整输出：不能把下层 Join 曾经分桶当成本层键的证明。
下层输出重新分发后，每个消费桶按输入端口包含所有生产 Task 的该桶；中间 Stage 与 Exchange
ID 及 ProducerPartition 引用统一重新编号，避免左右子 DAG 和后续聚合的 ID 冲突。
因此 N 个未消去来源、N-1 个 Join 的基本图是 2N-1 个 Stage；扫描文件仍各有一个源 Task，
typed-empty 保留一个源 Task。暂未迁移 Spark 的跨 Join 等价分布/Narrow 复用优化。

聚合、HAVING、全局排序与 Top-N 继续在原实现上组合：完整组/partial-state 路径调用递归 Join
降低，再追加原 Hash/Gather/final-state Stage；追加 Exchange ID 改为实际最大值加一，避免旧
双 Join 前提下固定 ID3 与多 Join 图冲突。现有 INNER-only 单 Join 分组复用证明不扩展为
外连接或任意多 Join 的等价分布承诺。Task/Worker wire、Attempt 选择、输出发布与恢复权威不变。

## 优化后的空域和来源删减

无代理来源的递归子树由一个完整 Task 执行。DuckDB 对恒假外连接可能产生保留输入与
source-free NULL row 的 CrossProduct；仅由 GET/Filter/Projection/Dummy/Empty 以及至少一侧
无来源的 CrossProduct 构成、且总共只剩一个实际来源时，使用一个 Task 读取该来源全部文件。
这是完整域执行，并未把该图认作 RowLocal 或允许任意 Join 按文件独立执行。
保留侧本身包含多个来源时，先沿递归 Stage DAG 分布式执行保留侧 Join，再把完整输出 Gather
到单 Task 执行原 NULL 扩展包装；不能先把原始来源全部 Gather 来替代分布式 Join。完整查询
仅余一个来源的已有完整域回退继续保留；纯无比较键 AnyJoin 仍明确拒绝。

## 固定上游源码及采用差异

实际阅读本地 Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `sql/core/.../exchange/EnsureRequirements.scala::ensureDistributionAndOrdering`：逐算子核对每个
  child distribution，需求不满足时插入 Shuffle，并要求参与匹配的两侧桶数一致。
- `sql/core/.../joins/ShuffledJoin.scala::requiredChildDistribution/outputPartitioning/output`：
  双侧 HashClusteredDistribution；INNER 保留两侧可用分布，LEFT/RIGHT 仅保留对应侧，FULL
  标记 UnknownPartitioning；外侧输出字段拓宽 NULL 性。
- `sql/core/.../joins/ShuffledHashJoinExec.scala::doExecute/fullOuterJoin`：按匹配分区执行，FULL
  两侧未匹配行输出与 build 行匹配标记。具体局部 Join 仍由 DuckDB 执行，没有迁入 JVM 执行器。
- `sql/core/src/test/.../execution/PlannerSuite.scala` 的不同桶数、同桶不同键、满足需求的分布
  用例，及 `exchange/EnsureRequirementsSuite.scala` 的 PartitioningCollection/键重排用例。

采用逐节点需求、同桶域与完整生产者覆盖约束。当前保守地在每层重新分发，不声称已迁移
Spark 的分布满足/Narrow 复用、CBO、AQE、spill 或故障恢复全部机制。未执行 Spark 上游测试；
本批实际读取的是 3.1.3，不将其表述为目标 4.0.1 的完整迁移证据。

实际阅读固定 DuckDB **2.0.0** 来源归档
`/Users/dekker/code/ai/lemo/.deps/duckdb/v2.0.0-source.tar.gz`，SHA256
`7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`：

- `src/planner/binder/tableref/plan_joinref.cpp::LogicalComparisonJoin::CreateJoin`：有比较条件时
  构造 comparison Join；没有比较条件时构造 AnyJoin，后者不因此获得当前分布式资格。
- `test/sql/join/full_outer/test_full_outer_join.test`：重复域、等值并附加不等式条件、空右侧
  的补 NULL 语义。保持原生图的 Join kind/ON/WHERE 和匹配条件，切分仅替换完整输入边界。

前端实际读取固定 PG **17.4** override `91a68f1e`：`parse_clause.c::transformFromClauseItem`
1180–1225 的左右递归和命名空间组合、1410–1450 在当前 ON 之后标记外连接可空性，以及
`markRelsAsNulledBy` 1770–1800 对嵌套 Join 的递归；`primnodes.h` 198–235 的 Var base
referent/varnullingrels，以及 `regress/sql/join.sql` 1950–1975 的嵌套 LEFT 消去场景。
采用拓扑、作用域和 NULL 扩展约束，不传 PG 物理算法。缓存内部 `_3` 保存 marker、wire、
N 个来源 binding String 和末尾 Query，共 N+3 槽；旧 `_2` 五槽不变。

主 agent 另读固定 DuckDB2 `column_binding_replacer.cpp::AddReplacements/VisitOperator`：
绑定重写保持 child 布局及 projection maps；`bind_logical_plan.cpp::Binder::Bind` 将新索引起点
设为原图最大 table index+1。沿此机制先显式投影固定子树出口，再替换代理绑定。
网络 agent 读取 `test_full_outer_join_complex.test`，Spark `OuterJoinSuite` 与
`fullOuterJoinWithNonUniqueKey` 的按 keyIndex/valueIndex 标记匹配行，验证重复和剩余未匹配行。

本批未执行 DuckDB/PG 上游回归，未全面审计它们的 spill/外部排序/恢复实现。

## 验证

编译合同新增三来源 INNER、FULL→LEFT、RIGHT→LEFT 及四来源 bushy FULL 树；检查源文件
Task、二元 Join Stage、结果 Schema、原图不可变、嵌套外连接删源后文件覆盖。故意删除
中间输入和错配消费桶须被原计划校验拒绝。旧重复来源引用场景由拒绝改为五 Stage 正常降低。
另验证 FULL(a,b) LEFT c ON key AND false 保留前三个分布式 Join Stage，追加完整包装 Gather；
v8 使用稀疏且乱序 relation IDs [11,7,2] 编解码后仍按身份绑定正确来源，不能用 ID减一索引数组。

网络新增 19 个三/四来源场景：每个来源三个固定文件，核对重复/NULL/未匹配键、两侧空域、
链式及 bushy 图、GROUP/HAVING、全局排序/Top-N、实际 Task/Attempt 与文件覆盖。
第 19 个复现 FULL(a,b) LEFT c ON key AND false，断言实际 a/b 各三文件被完整读取，
消去来源 c 没有扫描 Stage/文件，内部三个 Stage 的分布式 Join 后接完整 Gather 包装。
PG 新增 18 个袋结果场景和 3 个有序结果场景，另核对 v8 wire/Explain、外部参数 TRUE/FALSE/NULL、
generic cache、开关关闭后的原生缓存路线、权限及优化删源/空结果。
协议/前端组件验证树往返、非法拓扑/重复叶/越界作用域/降级与缓存 kind 变化。

先通过统一入口 --list 核对七项：native_fragment、native_fragment_network、pg_adapter、bound_plan、
pg_native_query、typed_execution、module_boundaries。`20261029T112131Z-1835f03f` prepare-only
构建/注册通过。首轮 `20261029T112306Z-630f6b1a` 为 6/7：PG 在多来源保留侧的 NULL 扩展包装
失败，其余通过；这是产品规划缺口，不是环境故障。补分布式子树后的 Gather 包装和稀疏 ID 绑定后，
`20261029T112928Z-7eead6cd` 复验三项，compiler/network 通过，PG 在同形状的 grouped partial
包装失败；继续让包装识别越过显式 partial 状态导出层，完整输入只生成一次状态，再沿既有 final merge。
未改原测试期望来绕过失败。之后仅复验受修正影响的三项，`runs/test-runner/20261029T113128Z-7ab6876f/report.json`
最终 3/3 通过，源码摘要 `2ea3173b7d15cdb7e1f3cb325883f2f34e1563427112a57edf55d3557329373a`（文档收尾前）；
前端/codec、typed_execution 与模块边界的已通过证据保留，不因提交或文档收尾重复执行。
当前不据源码实现推断多机、容量或生产 HA 已验证。


统一入口命令使用同一只读固定依赖：
`--duckdb-root /Users/dekker/code/ai/lemo/.deps/duckdb`
`--pg-deps /Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e`
`--build-jobs 4 --jobs 4`。首次选择上述七个 `--tests`；后两轮仅选择
`native_fragment native_fragment_network pg_native_query`。报告目录均为本 checkout 的
`runs/test-runner/` 下同名时间戳目录。
最终三项复验后仅修改文档；本地 Markdown 链接和 `git diff --check` 通过。
验证环境限 macOS ARM64 本机 loopback；三/四来源场景通过，不代表已证明 32 来源容量、
多机性能或生产 HA。默认开关仍关闭。本批随本记录本地提交，未推送。
