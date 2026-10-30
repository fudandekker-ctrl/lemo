# 原生单源查询与聚合

## 范围与实现交接

本批在已有显式原生规划入口上接入单个固定来源，不改变默认关闭的开关、PG 权限/Portal
权威或 Worker 局部 DuckDB 执行职责。单源读取沿原有固定文件集合组织 Task；一份文件只交给
一个源 Task，空文件与没有物理文件的 typed-empty 来源分别保留。

逐行 Scan/Filter/Project 保持单 Stage。符合既有状态合同的聚合复用局部状态输出，
按分组键 Hash Exchange 后逐桶最终合并；全局聚合 Gather 到单一最终 Task。变长 MIN/MAX、
无聚合调用的普通 GROUP BY 等不符合 partial 资格的形状沿既有完整组聚合路径，不能把
普通完整聚合直接按文件执行后拼接标量结果。这里没有新增聚合状态格式、调度/恢复权威。

PG 直接 RangeTblRef 经已绑定 rtindex 和现有权限/依赖检查接入；公共值使用 Native Query v4 /
Native Values v3，严格单源、无 Join。旧原生 Join v1/v2/v3 保持原布局与双源合同。
缓存保留五槽内部信封，第二 binding 空占位，每次绑定按保存的 Query 形状刷新并核对签名。
master Query builder 为单源构造直接 FROM，复用既有表达式、Binder 和 Stage 入口。
排序、LIMIT、窗口、子查询和自动跨路线回退不在本批范围。

## 网络验证设计

`tests/native_planning/network_test.cpp::single_source_stages` 复用已有两个独立 Worker 子进程、
NetworkCoordinator、原生 codec 和输出验收路径。编译连接及整个 DuckDB 数据库在派发前销毁，
再做执行计划持久化往返和 Worker 重建，不使用同一规划上下文替代跨进程验证。

独立夹具包含三个有数据 Parquet 和一个空 Parquet：重复行和同组键跨文件分布，包含 NULL
分组键、NULL 输入值、变长标签及不同分组内输入。每个结果使用双向 EXCEPT ALL 与固定 DuckDB
查询对照，同时检查 Stage/Task 数和源 Task 的精确文件覆盖。

新增场景：

- 单 Stage 过滤/计算投影、常量投影；后者检查列裁剪后仍保留输入行数。
- 两 Stage 全局及分组 COUNT/SUM/MIN/MAX/AVG 状态合并，含过滤和 HAVING。
- 变长 VARCHAR MIN/MAX 与无聚合调用的 GROUP BY 完整聚合回退。
- 无物理文件的 typed-empty 扫描、全局 count=0/sum=NULL 与空分组结果。

没有变动已有 Join Hash 分区、状态输出丢失恢复和旧 Worker 能力拒绝场景。
新增测试代码由本批网络测试子 agent 编写，未自行构建或执行，统一由主 agent 验证。

## 源码依据与验证记录

本批 Stage lowering 子 agent 实际检查以下固定源码，并向主 agent 与网络测试子 agent 交接：

- 本地 Spark **3.1.3**，commit `d1f8a503a26bcfb4e466d9accc5fa241a7933667`：
  `AggUtils.scala::planAggregateWithoutDistinct` 的 partial 无分布要求与 final
  `Some(groupingAttributes)`；`EnsureRequirements::ensureDistributionAndOrdering` 的需求不满足时插入
  Exchange；`FileScanRDD::compute/getPartitions` 的每分区只读取自身 files、缺文件默认错误传播。
- Spark `FileSourceStrategySuite` 的 unpartitioned table/multiple partitions 和 bucketed table
  文件分区覆盖场景，以及 `SQLQuerySuite` 的未投影分组列上过滤场景。
- 固定 DuckDB **2.0.0** 归档中的 `logical_aggregate.cpp::GetColumnBindings/ResolveTypes/EstimateCardinality`，
  以及 `test/optimizer/partial_aggregate_pushdown.test` 的 count/avg/NULL 分组及 combine_aggr Explain。

采用已有源任务完整文件域与 partial/Exchange/final 分布要求。cspark 仍按每个完整文件一个
Task，没有迁移 Spark 文件 bin packing 或文件内 split；状态 codec、DuckDB Hash 与原有恢复机制
保持现有合同，未运行上游测试。没有把 Spark 3.1.3 阅读证据写成目标 Spark 4.0.1 的全面迁移证明。

本批前端子 agent 实际检查 PG **17.4** override `91a68f1e`：
`primnodes.h` 的 RangeTblRef/JoinExpr/FromExpr；`analyze.c::transformSelectStmt` 的 FROM、rtable、
permissioninfo、jointree 绑定；`setrefs.c::extract_query_dependencies` 与 `regress/sql/prepare.sql`
的单表参数和参数错误场景。采用已有绑定、权限/依赖与缓存机制，未运行 PG 上游测试。

## 最终验证与交付

运行源码摘要（文档收尾前）：`2e23cefa1dc9b6e73948d026e50355639f99bd68f4636e4ee8610ed540957c5d`。
通过 `python3 scripts/run_tests.py --list` 核对七项入口：native_fragment、native_fragment_network、
pg_adapter、bound_plan、pg_native_query、typed_execution、module_boundaries。
这些入口分别覆盖单源图/文件域、独立 Worker 交接、值合同、旧版本兼容、真实 PG、计划校验与模块边界。
没有改变调度/恢复/Worker wire 或状态 codec，未追加全仓、全调度或全部 SQL 回归。

- 首次准备报告 `runs/test-runner/20261029T094554Z-001fbe7d/report.json` 在构建时发现
  const 原计划不能传给序列化接口。runner 将准备失败归为 environment-failure，但本次根因是
  实现编译错误，非依赖/bootstrap 故障；已改为复用私有 Copy/Bind 后的图，保持原图不变。
- `runs/test-runner/20261029T094835Z-22a6498b/report.json`：构建与注册预检通过。
- 首轮统一验证 `runs/test-runner/20261029T094958Z-c8f46c12/report.json`：六项通过；
  pg_native_query 的新增全数值分组用例直接比较 PG/DuckDB 浮点文本，出现表示差异。
- 只将该组用例改为 Decimal 数值袋比较，保留 NULL 和重复次数，生产代码没有变化。
  `runs/test-runner/20261029T095218Z-2c4ae5a7/report.json` 中 pg_native_query 复验通过。
  因其余六项的代码/制品未受该测试修正影响，复用首轮通过证据，不重复执行。

七项均已取得通过证据，不声称最终制品一次七项全跑通过。新增网络九场景验证四文件域、
一/两 Stage 和双向 EXCEPT ALL；PG 验证单源 v4、普通/分组/全局聚合、HAVING、NULL、空表、
无聚合 GROUP BY、隐藏组键、参数 NULL、generic plan、GUC 关闭后的缓存、ACL、Explain/CLI 和执行错误不跨路线重提。
既有双源 Join 用例继续随这些入口通过。文档本地链接及 diff 检查通过。

默认开关保持关闭；验证限本机 loopback，没有多主机、容量、上游完整测试或生产 HA 证明。
本阶段与此前两个阶段的改动仍未提交、未推送；最近本地提交为 `013b339`。


后续提交状态：本阶段已随 `46b13e1` 统一本地提交，未推送；上述验证记录不因此重复运行。
