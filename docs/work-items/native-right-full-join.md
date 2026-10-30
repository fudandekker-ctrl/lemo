# 原生 RIGHT/FULL JOIN 接入

## 范围与边界

基线为 `8152ddd`。本批沿已有双表外连接路径接入 RIGHT JOIN 和 FULL JOIN，默认原生开关
保持关闭。ON 与 WHERE 必须保持不同的匹配/过滤语义；RIGHT 保留右侧未匹配行，FULL 保留
两侧未匹配行，补 NULL 不得丢失重复次数或把 NULL 等值键错误匹配。

继续复用现有 Hash Exchange、Worker 内固定 DuckDB Join、Attempt 选择和输出发布。
INNER-only 分组分布复用不扩展到 RIGHT/FULL；优化器若已合法变成 INNER，按实际图处理。
不增加通用 Join 执行器、Shuffle 算法或新的恢复权威。PG 值合同和 Query builder 由本批主 agent
在收尾时核对，不以本测试设计代替实现/验证声明。

## 网络验证设计

`tests/native_planning/network_test.cpp::right_full_join_stages` 使用两个独立 Worker 子进程，
先销毁规划上下文，再经 ExecutionPlan 持久化往返与 NetworkCoordinator 执行。
三份左、三份右 Parquet 包含重复键、重复行、NULL 键/值、左独有键和右独有键。
两侧独有键都要求经过 DuckDB hash 落入多个 Join 桶，使补 NULL 后的分组必须跨桶合流。

RIGHT/FULL 各十六个场景，共三十二个：

- 普通外连接、右侧 ON 过滤与 WHERE 过滤、额外左条件及跨侧不等式；
- 按左键/右键分组 COUNT(*)、COUNT(left/right)、SUM/AVG，NULL 组只能全局输出一行；
- Join 后与分组后多键 NULL 排序、LIMIT/OFFSET，比较真实最终行序；
- 左、右、双侧 typed-empty，左右空 Parquet；单/双空侧时全局聚合的 0/NULL 边界。

袋结果用双向 EXCEPT ALL；有序结果不在验收端重新排序。来源按实际 source identity 核对
每文件恰有一个 Task，避免把 DuckDB 换边误判成来源变化。typed-empty 必须保留一个空 Task，
实际 Attempt 数须等于计划 Task 总数。普通外连接聚合保持第二次 Hash/Gather，不冒用 INNER
HashJoinAggregate 的等价键证明。

## 实际读取的固定上游源码

网络测试子 agent 实际读取固定 DuckDB **2.0.0** 归档 `.deps/duckdb/v2.0.0-source.tar.gz`：

- `src/execution/operator/join/physical_hash_join.cpp`：空 build 时
  `EmptyResultIfRHSIsEmpty`/`ConstructEmptyJoinResult` 的补 NULL 路径，以及 source 阶段
  `ScanFullOuter` 对尚未匹配 build 行的输出；只读相关片段，未全面审计 spill/恢复实现。
- `test/sql/join/full_outer/test_full_outer_join.test`：等值键、额外非等值 ON 条件及空 RHS；
- `test/sql/join/right_outer/test_right_outer.test`：换边后的 RIGHT 等价性、ON/WHERE 与恒假条件；
- `test/sql/join/right_outer/right_join_complex_null.test`：含 NULL 条件的 RIGHT 保留侧与聚合场景。

本地 Spark **3.1.3** commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：

- `ShuffledHashJoinExec.scala::fullOuterJoin`、`fullOuterJoinWithUniqueKey` 与
  `fullOuterJoinWithNonUniqueKey`：按实际 build 方向构造两类 NULL row，标记满足残余条件的
  build 行，输出无匹配 stream 行后再输出尚未匹配的 build 行；重复键按行身份保留。
- `OuterJoinSuite.scala` 的 basic right/full outer、两侧空输入及含重复键/条件失败结果用例。

采用完整输入域、重复次数、条件匹配和补 NULL 的正确性约束；具体 Join 执行仍由 DuckDB
承担，没有迁移 Spark JVM 本地执行器、Range 分区或新的恢复机制。未运行上游测试，
本轮未检查目标 Spark 4.0.1 对应全部实现，不将 3.1.3 阅读证据写成全面迁移证明。
前端子 agent 实际读取固定 PG **17.4** override `91a68f1e`：`parse_clause.c` 1435–1450
对 FULL 两侧、RIGHT 左侧执行 markRelsAsNulledBy；`primnodes.h` Var 注释对 base referent 与
varnullingrels 的区分；`regress/sql/join.sql` 的 RIGHT/FULL 与 WHERE 场景。
采用原绑定、权限和缓存依赖，仅在 owned Join kind/表达式可空性中承载语义，不传 PG nulling RTID。

只读调查子 agent 实际核对固定 DuckDB 2.0.0 `plan_joinref.cpp::ExtractJoinConditions/CreateJoin`
及 RIGHT→LEFT 换边逻辑、`pushdown_outer_join.cpp`、`empty_result_pullup.cpp`。
RIGHT 的换边由 DuckDB 处理，cspark 不按 SQL 左右位置猜物理子节点；非 INNER 图优化后仅余
一来源时复用原单 Task 完整文件域分支，保留全局算子，编译合同核对保留的是原右来源及其三个文件。
FULL 的等值条件加 FALSE/NULL 仍可保留 comparison Join 并走 Hash；纯 ON FALSE/NULL 无比较条件
可成为 LogicalAnyJoin，现有白名单继续拒绝。本批不扩大 AnyJoin/非等值 Join 能力，也不未经能力门槛
改变旧 Worker 的可执行图集合。未运行 PG/DuckDB 上游回归。

## 最终实现与验证

已实现 Native Query v7 / Native Values v6：严格双源、Right(2)/Full(3)、可选排序切片；
旧 Native v6 仍只为 Left，旧 v1..v5 约束和编码不变。RIGHT 左列/FULL 两侧列保守可空，
来源 Schema 不变；缓存同时核对版本、kind、形状和结果，拒绝同 v7/schema 的 RIGHT/FULL 互换。
Query builder 显式映射 DuckDB RIGHT/OUTER，完整域回退推广至非 INNER 单源图，不修改 Worker
分区证明、INNER-only 组分布复用、Task wire、Shuffle 或恢复权威。

最终源码摘要（文档收尾前）：`bfea3d5e0b21f9fa8f8ef23719b42c20727c1fa8f661449eb3c7df6679eb09f8`。
统一入口先 --list 核对 native_fragment、native_fragment_network、pg_adapter、bound_plan、
pg_native_query、typed_execution、module_boundaries 七项；
`runs/test-runner/20261029T110730Z-ae035176/report.json` 构建/注册预检通过；
`runs/test-runner/20261029T111027Z-2a5fb729/report.json` 一次范围匹配验证 7/7 通过，无失败重跑。

网络新增 RIGHT/FULL 各十六场景，共三十二场景，核对文件/Task/Attempt 覆盖、未匹配补 NULL、
双向 EXCEPT ALL 和排序真实行序。PG 专项覆盖 v7、ON/WHERE、双方 NULL 分组、空侧、
全局/分组聚合、Top-N、参数 TRUE/FALSE/NULL、generic plan、关闭 GUC 后的缓存路线及 ACL。
纯 FULL ON FALSE 保持 0A000 拒绝。编译合同验证 RIGHT 删源后的一个 Task 包含原右来源三个文件；
真实 PG 验证参数 FALSE 的完整域结果，不声称三文件串行回退的独立端到端性能证明。

文档本地链接及 diff 检查通过；未执行全仓或上游回归。
验证限 macOS ARM64 本机 loopback，不构成多主机、容量或生产 HA 证明；默认开关仍关闭。
本阶段尚未提交、未推送，最近提交为 `8152ddd`。
