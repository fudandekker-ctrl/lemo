# RBO/CBO/AQE 优化器推进

日期：2026-10-27～28；分支 `codex/main-work-20261027`，本轮基线 `b40f70d`（来源统计切片），前一片基础为 `c0ebfa6`。用户授权在 RBO/CBO/AQE 范围内持续推进，不清楚处参考开源。采用既有 PG→adapter→C++ Master→DuckDB Worker 链路，不改 Catalog、SQL 准入或 Worker 内核。按本轮可完整交付边界推进并本地提交，不推送，不宣称 Spark 优化器全部完成。

## 本轮交付边界

| 依赖与切片 | 实际行为 |
|---|---|
| 既有 RBO → 统计 | 前片来源采集已独立提交 b40f70d；本片补普通等值 InnerJoin、Aggregate、Sort/window、Limit/Offset 的行数估计/上界及有界列提示 |
| RBO 清理 | redundant-sort 默认关闭，仅清理相邻完全相同直接字段排序；共享根、表达式与不同排序语义回退 |
| 初始 CBO | cost-based-join 默认关闭，Auto 模式比较既有 Hash 与合法广播侧的传输模型；缺失/溢出回退，显式策略优先；没有 DP Join 顺序搜索 |
| AQE | coalesce/broadcast/skew 独立开关（默认开启）；avoid-sparse-broadcast 默认关闭，按有效右输出端口实际分区行数排除非空比例低于20%的广播候选 |

精确公式、门禁和未知传播以[唯一机制契约](../design/data-description.md#optimizer-rbo-cbo-aqe)为准；入口见[部署说明](../guides/deployment/cluster.md#optimizer-rule-controls)。所有新策略沿现有 Dataset/RDD/Stage 降低、物化 generation、选中 Attempt、持久修订与激活围栏，不建立新执行或恢复权威。平均宽度和传输成本是估计，不是 Hash 内存安全保证。

## 开源对照与采用范围

均对照固定 Spark 4.0.1，未引入 JVM/Catalyst 运行依赖，也未把其实现整体复制到本项目。

- [JoinEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/JoinEstimation.scala)：较大 NDV 分母、最有选择性键及支持不足回退；本片缺少直方图、重叠域、唯一性与 outer/NULL 安全估计，不宣称等价覆盖。
- [AggregateEstimation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/statsEstimation/AggregateEstimation.scala)：去重域乘积、NULL 组和输入行数封顶；本项目进一步区分证明上界与点估计，绝不把估计 NDV 或估计输入行数升级为上界。
- [RemoveRedundantSorts](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/RemoveRedundantSorts.scala)：已有顺序满足时清理 Sort 的原则；本片只做相邻相同全局字段 Sort，不迁移一般局部/全局排序改写。
- [SparkStrategies.JoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)：合法 build 侧、显式策略优先和规模门禁；传输比较为 cspark 自有简化模型，不冒充 Spark 完整成本搜索。
- [DynamicJoinSelection](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/DynamicJoinSelection.scala)：非空分区比例偏低时避免广播。Parquet 空块有头字节，本项目改用已验证实际行数，仅覆盖已支持 InnerJoin 的运行时转换。

## 开发验证

bound_plan 新反例覆盖 NDV/NULL 等值估计、残余回退、缺失与空输入、全局/单键/多键分组、估计不能成为上界、两侧广播、等成本 Hash、硬行数门禁、显式策略和父开关，以及 Sort 方向/NULL/计算键/共享根/幂等性。dataset 新检查覆盖原 AQE 顺序下独立开关、未知规则拒绝、稀疏排除后合并回退。真实 resident `--case optimizer` 覆盖两侧初始广播、显式 Hash 优先、结果正确及独立 Worker 的 AQE 全关/总开关关闭/仅广播/仅合并，检查是否产生持久修订及对应转换。

开发期修正了：错误的测试 NDV 大于非 NULL 行数；InnerJoin 不属于 matching_partition_keys 的接口范围，改用其既有 equi_join_keys；补齐缺失输入统计时的空值门禁，避免估计数误标上界。聚焦入口通过后进入最终制品验收，不减少原 SQL、超时或故障强度。

## 最终验收选择

本worktree独立构建，沿用固定 DuckDB1.4.3/PG17.4 和既有共享安装。构建全部消费者、模块边界、Python 语法、文档链接和注册/标签准备完成后，对最终制品运行一次43项范围：前片30项加全部 master 标签检查，包含控制/注册/查询服务/检查点、六种 network_resume、调度重试、恢复矩阵、Worker 执行、原前端/类型/扫描和网络执行。新增 runtime 配置穿过 NetworkOptions，因此补齐整个 Master 相关验收，而非仅跑统计组件。

另运行默认43项未覆盖的 `--case optimizer` 显式配置入口，以及同一制品 AQE off 的28场景恢复矩阵。保持现有注册、分层、并发、超时、数据量和失败注入强度。Catalog 服务未修改；Hudi、S3/HDFS 特有实现与持久协议未修改，不运行独立存储系统批次或 TPC-DS 性能整批；不是全仓、多机、吞吐或稳定提速结论。

原始构建、注册、选择、制品摘要和验收结果保存在 `runs/optimizer-rbo-cbo-aqe/`，生成数据不提交。最终结果如下；首次失败与复验分别保留。

## 最终结果

全部消费者构建通过；模块边界、注册/标签、Python 语法、新增/修改本地链接及锚点和 diff 检查通过。43项首次范围回归 **42/43**，482.70秒。唯一失败 typed_execution 是原测试将优化规则注册数量固定为23，新添两条后需要25；运行时和其他42项均通过，首次制品运行期间源码及二进制摘要一致。

注册断言改为核对25条完整规则名称集合，拒绝重复和缺失，增加两个新开关默认关闭的检查，原逐条独立开关断言保持。只重建该测试并补跑完整 typed_execution，**1/1通过**，78.86秒；没有修改生产代码、超时、SQL、数据、失败注入或其他测试。前后唯一源码差异是 `tests/master/typed_execution_test.cpp`；生产主二进制保持不变。因此43项均有通过证据，不是新制品一次43/43；原始42/43记录保留。

同一生产制品真实 `--case optimizer` 聚焦通过，包括两侧 CBO、显式策略和独立 Worker 的四种 AQE 配置/持久修订/结果对照。默认AQE28场景恢复矩阵在43项范围内通过；随后同一制品的 `--aqe off` 28场景也全部通过，覆盖原SIGKILL、Worker重启、保留文件、lineage修复、共享输出、丢失回复和预算边界。

`build/cspark` SHA-256 为 `a069bb8849abf90cd878a1163296fb32ab69f02dadbd1e6dbb4c0894ed5eb3aa`。`artifact.json` 为首次范围前摘要；`final-artifact.json` 为测试断言修订后摘要（增加对应测试二进制）；`results.json` 记录首次范围和补验；`registry-test-build.log` / `registry-test-recheck.log` 保存测试修订构建及补验；`focused-optimizer.log` 保存真实配置入口及独立生成证据目录；`recovery-matrices.json` 指向两份原始28场景报告，`aqe-off-recovery.log` 保存关闭AQE运行日志。均在 `runs/optimizer-rbo-cbo-aqe/`，保留现有构建和数据，不提交生成材料。

本轮本地提交，不推送；完整RBO/CBO/AQE覆盖、估计误差分布、性能收益和物理多机稳定性未验证，也不从该范围验收外推。

## 后续边界

本轮完成后仍缺一般 outer/semi/anti/NULL 安全及范围估计、直方图/sketch/统计持久化与刷新、CPU/I/O/实际 Hash 内存成本、有预算的 Join 顺序搜索和一般自适应重规划。下一依赖顺序见[路线图](../development/roadmap.md#优化器的当前依赖顺序)。
