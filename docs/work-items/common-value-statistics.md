# 有预算的单列常见值采集与等值估计

> 历史实施与验收记录：其中主动扫描补齐来源统计的入口和专属测试已于 2026-10-29 删除。当前只读取页脚/已有元信息，缺失保持未知；已有统计消费与执行期实际统计保留。以下旧命令和数字仅对应当时制品，不能作为当前能力或运行指引。见[当前统计契约](../reference/optimizer-statistics.md)及[删除记录](remove-scan-statistics-20261029.md)。

日期：2026-10-28。基线 `305b9a0`，分支 `codex/architecture-boundaries`。这是成本估计议题的第一片，用户授权沿开源机制实现；不同时推进多列统计、直方图、HA、自动重跑或固定slot。

<a id="正常路径与职责"></a>
## 已退役的主动采集路径与职责

当时由 CLI sql/explain、coordinator-serve 的显式 analyze-statistics 触发 → table.cpp::discover_parquet_table / collect_parquet_column_statistics → 固定来源 TableStatistics / ColumnStatistics → master::source_statistics → selectivity → 原有成本选择。

原统计保持 rows/NULL/NDV/范围/宽度；NDV准确仍无法分辨热点和冷门值。新增可选常见值列表仅位于本地统计结构和编译期估计，公共BoundPlan来源仍禁止包含物理统计，Task/ExecutionPlan协议不变。frontend不采集或选择策略，Worker不决定全局关系成本。

## 实际读取的固定上游证据

PostgreSQL **17.4**，本地 `.deps/pg/postgresql-17.4`：

- `src/backend/utils/adt/selfuncs.c::var_eq_const`：常量匹配MCV使用对应频率；未命中时以扣掉MCV及NULL的剩余人口分摊剩余NDV，按最小MCV频率封顶。
- `src/backend/commands/analyze.c::compute_scalar_stats / analyze_mcv_list`：频率列表按计数选择，受目标预算限制；全表都采样到时保留完整目标列表，不采用样本显著性裁剪。
- `src/test/regress/sql/stats_ext.sql`：实际读取常见值/依赖统计的前后估计断言与相关条件案例；该文件偏多列，不宣称它完整覆盖本次单列整数适配。另读既有自有 bound_plan 测试的采集、类型、NDV、固定来源及缺失回退边界。

采用命中与残余人口分离的估计机制。适配差异：沿项目已有显式全袋精确聚合，不引入PG采样、系统目录、OID/collation、多列MCV或PG执行器；首片仅有符号整数，计数而非浮点频率存储。每来源前16个支持列，各保留16项，确定性频率降序/值升序。额外至多16次GROUP BY扫描，保留结果有界，不声称计算成本有界。Spark 4.0.1 与 DuckDB 2.0.0 的上一轮只读对照保存在 `runs/cost-upstream-review/`；本片不改变其AQE或Hash spill机制，不重复宣称迁移。

## 正确性与失败边界

- NULL单独计数；重复文件依固定输入袋重数；不累加不同文件Top-K。未开启分析不额外读取数据页。
- 采集校验来源Schema、文件行数和大小，临时构造全部统计，成功后才替换来源；异常沿原调用失败，未增加部分发布或重试。
- 固定输入继续遵守不可变约定，行数/大小核对不是事务快照或内容哈希保证。
- 输入统计严格校验列表条数/列预算、类型、排序、重复、非正计数、NULL与NDV覆盖及总量，防止下溢或误用。
- 频率结果仅是 estimated，不收紧row_upper，不作为空输入/删算子的证明；数据缺失仍走原估计回退。
- 直接Project/Sort/窗口保留原字段行袋可沿用；改变行袋的Filter/Join/Aggregate/Limit清除。独立Join估计入口也清除，避免DP保留来源频率。
- 诊断显示条目数、来源/未知原因，不打印热点值。没有新执行算子或资源恢复策略；DuckDB临时空间不足可令显式分析失败。

## 验证计划与开发结果

新增 bound_plan 测试覆盖：热点90/120、非热点1、原110/21均匀回退6、保留16项后的残余NDV、未出现值不冒充精确空、INT64端点、NULL、重复文件、16列预算、非法频率拒绝、页脚刷新保持已分析值、投影/排序传播及Filter/Join/Limit失效。

首次开发测试因新增夹具保留无人消费的Filter节点被现有校验拒绝，修正夹具后 bound_plan 1/1通过（6.43秒）；未放松生产校验。随后补充端点、完整列表与传播边界，须以最终制品另行验收。

最终准备完整构建、模块边界、文档链接、diff检查及注册预览。按受影响行为选择 bound_plan（含新测试）、pg_resident（显式分析/成本选择与PG主链）、typed_execution（编译/执行交接）及独立 optimizer-audit（热点/冷门估计与真实结果对照）；不扩大到无关存储/资源/HA或上游全套。旧成本估计依然是模型，不用小样本声明整体性能提升。

## 最终结果

- 完整构建成功；模块归属及include边界234个源/头文件通过，文档本地文件链接、diff及4项注册预览通过。
- 冻结制品的选定 CTest **4/4通过，166.10秒**：module_boundaries、pg_resident、typed_execution、bound_plan。没有跳过或产品失败，没有运行无关全库回归。
- 独立 PG optimizer-audit **13条查询、26组测量通过**：8 exact / 12 estimated / 6 upper / 0 unknown；全部结果行袋、精确行数和证明上界断言通过。额外明确核对当前 analyzed 的 hot-key=900、rare-key=10，分别与实际900/10一致，保持estimated；footer均估计91。
- **局限也有实际证据**：correlated-and从footer估计9、analyzed估计1，实际10；contradictory-correlated估计1、实际0。单列频率叠加独立性假设可能比原模型更差，未解决多列相关性，也不宣称总体误差或性能都改善。不按这13条合成查询更改默认优化开关，不增加临时修正系数。
- 编译/运行/恢复交接仍使用原协议和权威。未运行上游测试、性能基准、物理多机、生产负载或采样采集；未实施其他统计类型。

证据在 `runs/common-value-statistics/`：最终构建、注册与选择表、JUnit/日志、源与二进制摘要、复制的optimizer-calibration.json。原PG查询、BoundPlan和explain现场在 `runs/pg-resident-bvr0faxc/`。测试与独立审计之间二进制摘要一致。开发首次夹具错误与修正记录保留，不改写为开发过程全绿。

实现尚未提交、未推送。
