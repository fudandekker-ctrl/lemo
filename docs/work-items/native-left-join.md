# 原生 LEFT JOIN 接入

## 本批范围和计算边界

基线为 `83c7a4f`。本批沿显式原生入口接入两个直接来源的 LEFT JOIN，不改变默认关闭的开关、
PG 权限/Portal、固定读取上下文或 Attempt/恢复权威。INNER Join 的分组分布复用证明不扩大到
LEFT JOIN：右侧补 NULL 后，来自不同 Join 桶的未匹配行会属于同一个右 NULL 分组，必须重新分组。
PG 值合同、Query builder 与最终验证由主 agent 核对补入；此记录不提前宣称实现或测试通过。

已有原生片段和 Hash Stage 正常链路已经能执行 LEFT/RIGHT 物理 Join，DuckDB 优化器可能交换
物理方向；本批网络测试按实际 source identity 核对文件域，不能用物理 child 顺序猜保留侧。
ON 条件与 WHERE 条件保持独立，匹配条件失败时由 DuckDB 补右 NULL；后续 WHERE 仍按三值逻辑过滤。
没有新增 Join 执行器、Shuffle 算法、分布复用规则或运行失败后的跨路线回退。

## 网络验证设计

`tests/native_planning/network_test.cpp::left_join_stages` 复用两个独立 Worker 子进程、
原生编译上下文销毁、ExecutionPlan 编解码往返、NetworkCoordinator 和既有输出验收。
三份左 Parquet 和三份右 Parquet 含跨文件重复键、NULL 键/值及只在一侧出现的键。
未匹配左键经过 DuckDB Hash 后须覆盖多个桶，保证右侧 NULL 组不能靠偶然同桶正确。

十三条新增场景覆盖：

- 普通 LEFT Join 的重复行与补 NULL；
- 右侧 ON 过滤与相同 WHERE 过滤产生不同结果；左侧 ON 谓词及额外不等式；
- 按右键和左键分组的 count(*)、count(right-key)、SUM/AVG 及 HAVING；保守要求不使用
  HashJoinAggregate。右 NULL 组必须全局合为一行，count(*)=9、匹配数=0、SUM/AVG 为 NULL；
- LEFT Join 后和分组后多键排序/Top-N，比较最终 Parquet 的真实行序；
- 右 typed-empty、右空 Parquet、左 typed-empty；右空和左空时的全局聚合空值边界。

袋结果使用双向 EXCEPT ALL；有序结果不在验收端重新排序。所有来源按真实 identity 核对
每个文件恰由一个 Task 读取，typed-empty 必须保留一个空 Task；精确 Attempt 数须等于计划 Task 总数。
已有 Hash 分区覆盖、状态输出丢失恢复和局部 Top-N 测试保持，不把旧通过结果替代本批证据。

## 实际读取的固定上游源码

网络测试子 agent 实际只读固定 DuckDB **2.0.0** 归档 `.deps/duckdb/v2.0.0-source.tar.gz`：

- `src/execution/operator/join/physical_hash_join.cpp` 的 sink finalize 空 build 判断与 operator
  `EmptyResultIfRHSIsEmpty` / `ConstructEmptyJoinResult` 路径：非空结果的 outer 情况不能把空 build
  当成全部无输出，仍需构造补 NULL 结果；读取相关片段而非全面审计所有 join/spill 分支。
- `test/sql/join/left_outer/test_left_join_filter_pushdown.test`：右侧 ON 过滤、左侧 ON 过滤、
  false ON 和跨侧条件都保留未匹配左行；用作 ON/WHERE 与补 NULL 的场景依据。
- `test/sql/join/hash_join/hash_join_residual_predicates.test` 的 LEFT 段：等值键外的残余条件和
  左侧条件必须参与匹配，不能在补 NULL 之后作为普通 WHERE 处理。

本地 Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `HashJoin.scala::output` 的 LeftOuter 将右输出 nullable；`outerJoin` 分别处理唯一键和重复键，
  仅在满足 boundCondition 时发匹配行，否则发一次 nullRow，不能丢掉未匹配保留侧。
- `EnsureRequirements.scala::ensureDistributionAndOrdering` 对不满足输入要求的 child 插入
  ShuffleExchange，并要求参与 Join 的分区布局满足同域条件。

采用既有完整输入域和 DuckDB 原生匹配/补 NULL 行为；不迁移 Spark JVM 本地执行器或新的恢复机制。
未运行上游测试；本轮未检查目标 Spark 4.0.1 的全部 outer 分布保证，不能据 3.1.3 片段声称全面迁移。
前端子 agent 实际读取固定 PG **17.4** override `91a68f1e`：`primnodes.h` Var 注释
保留 base referent 与 varnullingrels；`parse_clause.c` 的 LEFT markRelsAsNulledBy；
`parse_relation.c::markNullableIfNeeded`；`regress/sql/join.sql` 的 outer/WHERE 场景。
采用已有绑定和权限/缓存依赖，导出 Join kind 后由 DuckDB 执行补 NULL，不跨服务携带 PG nulling RTID。

主 agent 与只读调查子 agent 实际读取固定 DuckDB 2.0.0 的
`pushdown_left_join.cpp::CreateDummyRHS/PushdownLeftJoin`、`empty_result_pullup.cpp` 和
`logical_empty_result.cpp`：恒假 ON 可删除 RHS 来源，以 NULL Projection(DummyScan) CrossProduct
或空右侧图表达；null-reject WHERE 可变 INNER。调查还核对 `BuildProbeSideOptimizer::FlipChildren`、
`outer_join_simplification.test` 的 ANTI 改写。原代理来源 cardinality 未知，所以物理空 Parquet/typed-empty
仍保留双源执行，不假定来源空就删除 Join。

本批不扩大 RowLocal 图形证明：Query builder 在已校验原全部来源后，若 LEFT 优化图只使用
一个来源，则保留完整图并以一个 Task 读取其全部固定文件（typed-empty 为一个空输入）；
聚合/排序也在该完整域内执行。此保守分支可串行退化，但不冒充逐文件可并行 NULL 扩展。
`split.cpp` 的严格 source coverage 与 INNER-only Hash 分布复用规则保持不变。
未运行上游测试。

## 最终实现和验证

Native Query v6 / Native Values v5 已实现：双直接来源、显式 Left kind，ON/WHERE 分离，
右表达式保守可空而输入 Schema 不变；旧 Native v1..v5 合同不扩展，缓存签名核对 Join kind。
query.cpp 显式设置 DuckDB JoinRef::LEFT；通常仍为双 Hash 输入三 Stage，聚合/排序/局部 Top-N
沿原链路。优化后仅一来源时采用上述完整域单 Task 回退；不修改 Worker/Task wire、恢复权威或 INNER 复用规则。

最终源码摘要（文档收尾前）：`7b3153ef69c3c6b22f6bfb1611fa14910325d26750ef6cf919edce18135acbd1`。
统一入口先 --list 核对 native_fragment、native_fragment_network、pg_adapter、bound_plan、
pg_native_query、typed_execution、module_boundaries 七项。
`runs/test-runner/20261029T104802Z-32fd3931/report.json` 构建/注册预检通过；
`runs/test-runner/20261029T105100Z-0ec67e03/report.json` 一次范围匹配验证 7/7 通过，无失败或追加重跑。

网络新增十三场景验证跨三左/三右文件、重复/NULL/未匹配、ON 与 WHERE 差异、空侧、右 NULL 组
跨桶合并，以及聚合与 Top-N 实际行序；原 INNER 与既有其他优化图场景继续通过。
PG 专项验证 v6 值信封、普通与过滤 LEFT、LEFT→ANTI/INNER 的原生优化结果、空侧、
按右键聚合、恒假 ON 与参数 TRUE/FALSE/NULL、排序、GUC 关闭后的缓存路线和 ACL。
完整域回退在编译合同中核对三文件只属于一个 Task，真实 PG 路径验证恒假 ON 的结果与 Explain。
不将该证据夸大为三文件回退的独立端到端性能证明。

文档本地链接和 diff 检查通过；未运行全仓或上游回归。
验证限 macOS ARM64 本机 loopback，不宣称真实多主机、容量或生产 HA。
默认原生开关仍关闭；本阶段尚未提交、未推送，最近提交为 `83c7a4f`。

后续提交状态：LEFT JOIN 阶段已本地提交为 `8152ddd`，未推送；没有因提交重复运行测试。
