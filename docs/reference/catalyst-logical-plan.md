# Catalyst LogicalPlan 组成与分析改写

本页维护 LogicalPlan 组成模块的移植状态与接口。[框架设计](../design/planning/spark-framework.md)拥有目标，[固定清单](spark-porting.md#logical-nodes)拥有上游范围，[路线图](../development/roadmap.md#spark-framework-migration)拥有阶段。当前已组合正式 LogicalPlan 主类与叶/单子/双子形状，保留 AnalysisHelper、SubqueryExpression 基础、统计/唯一键/约束组成及 Join 类型与提示描述；OneRowRelation、Project、Filter、Join、GlobalLimit/LocalLimit/Offset/Tail、Sort、Aggregate、Intersect/Except、SubqueryAlias/Distinct 与 Hint 节点及别名排序投影已加入。固定非 streaming LP 清单的字段、树与 helper 合同已完成逐项源码翻译和独立静态审查；现行生产路径已消费受支持的 LP。PG 输入覆盖、完整 Analyzer 的剩余范围及各节点的物理策略分别见[规划内核两层对账](planning-kernel.md#bound-pg-lp-coverage)、[规则参考](catalyst-rules.md)和下文 LP 到 PP 清单。

## 全量 LP 翻译范围与逐项清单

当前工作范围是固定 Spark 4.0.1 的全部非 streaming LP 描述，逐项 1:1 核对并翻译；
不再只以 PG SELECT 会产生哪些节点筛选。完整具名清单维护在
[LP 实现与基类清单](spark-lp-inventory.json)，PG 映射仍归下节的两层对账，二者分别记账。

### LP 到 PP 对接进度

以现有清单中 293 个非流式具体 LP 为核对范围。每项沿实际入口检查构造位置、分析或优化后的节点、默认 Planner 策略、输出 PP 及剩余依赖。固定 Spark 策略若要求 LP 在规划前消除，就跟踪对应规则及消除后的 PP。执行与运行验收沿[物理节点清单](spark-plan.md#按清单顺序推进)维护。

下表记录已逐项核对的 LP，其余条目按[现有清单](spark-lp-inventory.json)继续核对。首批按已解析目录命令的接线依赖排序。Spark 对照为固定提交的 [DataSourceV2Strategy](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Strategy.scala#L327-L368)。

原始 66 项固定取自 `5c125cf4c` 的本表。该版本状态以“阻塞”开头的 60 项为 127–133、138、144、147–149、151、159、164–165、169、172–173、239–240、245–248、254–262、264、266–290。另 6 项在 Spark PP 列标为“规划阶段拒绝”，即 38–43。核对实际已解析 V2 表的规划分支后，这 6 项均延续固定 Spark 的拒绝行为，当前范围内没有对应 PP。其余项目的当期实现和证据仍见下表。[固定 Spark V2 策略](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Strategy.scala#L389-L465) · [Lemo V2 策略](../../modules/query/execution/src/datasources/v2/data_source_v2_strategy.cpp)

| 顺序 | LP 与 Spark 解析输入 | Spark 选出的 PP | Lemo 源码状态及剩余依赖 |
|---|---|---|---|
| 1 | `CreateNamespace` + `ResolvedNamespace` | `CreateNamespaceExec` | V2 策略已将已解析 LP 接到现有 PP，传递实际 namespace catalog、名称、存在标志和属性，并拒绝空 location。可信 owner 由现有 PP 在创建时写入。生产目录命令入口与 provider 尚未联通；未编译或运行。 |
| 2 | `DropTable` + `ResolvedIdentifier` | `DropTableExec` | 已接 V2 分派，保留实际 catalog、identifier、ifExists/purge；缓存回调按完整限定名级联失效，沿 Spark CommandUtils 的行为。Iceberg 1.10.0 SparkCatalog 保持 drop 与 purge 独立，实际目录操作仍由现有 PP 委托。生产命令 provider 待接；未编译或运行。 |
| 3 | `RenameTable` + `ResolvedTable` | `RenameTableExec` | 已接 V2 分派，保留 table/view 门禁与目标标识；按 Spark 的原表关系查询缓存级别、级联失效，再由现有 PP 在目录重命名成功后按该级别登记。Iceberg 的目录重命名仍由 catalog 承担。生产 provider 待接；未编译或运行。 |
| 4 | `DropNamespace` + `ResolvedNamespace` | `DropNamespaceExec` | 已接 V2 分派，保留已解析 catalog、namespace 和 IF EXISTS/CASCADE。沿 Spark 策略将能力校验和目录变更留给现有 PP 与 catalog；Iceberg 在 SparkCatalog 层处理 namespace drop。生产 provider 待接；未编译或运行。 |
| 5 | `SetNamespaceProperties` + `ResolvedNamespace` | `AlterNamespaceSetPropertiesExec` | 已接 V2 分派，校验 namespace catalog 角色并传递命名空间和属性。沿 Spark 将修改委托给现有 PP，其目录交接对应 Iceberg SparkCatalog 的 alterNamespace → setProperties。生产 provider 待接；未编译或运行。 |
| 6 | `SetNamespaceLocation` + `ResolvedNamespace` | `AlterNamespaceSetPropertiesExec` | 待接。Spark 在构造 PP 前按会话文件系统限定 location；现有 V2 策略没有对应路径限定来源，PP 直接提交属性。需确认能复用的路径限定接口；保留空值拒绝。 |
| 7 | `CommentOnNamespace` + `ResolvedNamespace` | `AlterNamespaceSetPropertiesExec` | 已接 V2 分派。按 Spark 把注释放入 PROP_COMMENT，现有 PP 委托 catalog；Iceberg SparkCatalog 将该变更交给 namespace 元数据更新。生产 provider 待接；未编译或运行。 |
| 8 | `DescribeNamespace` + `ResolvedNamespace` | `DescribeNamespaceExec` | 已接 V2 分派，保留 LP 输出属性身份、namespace catalog、命名空间与 EXTENDED；元数据读取仍由现有 PP 与 catalog 承担，沿用 Iceberg SparkCatalog 的 loadNamespaceMetadata 边界。未编译或运行。 |
| 9 | `ShowNamespaces` + `ResolvedNamespace` | `ShowNamespacesExec` | 已接 V2 分派，保留 LP 输出属性、目录角色、命名空间和可选 pattern，空 namespace 原样交接。Spark/Iceberg 的根级与子级枚举由执行端选择；现有 PP 的结果执行仍为占位。未编译或运行。 |
| 10 | `DescribeRelation` + `ResolvedTable` | `DescribeTableExec` | 已接 V2 分派，保留 resolved table、输出属性身份与 EXTENDED；沿 Spark 拒绝非空分区规格，其他 relation 角色保留原策略边界。Iceberg SparkCatalog 的 loadTable 提供表对象，规划器不重新加载。未编译或运行。 |
| 11 | `DescribeColumn` + `ResolvedTable` | `DescribeColumnExec` | 已接 V2 分派，沿 Spark 只接受 Attribute，拒绝嵌套字段；保留 LP 输出、列身份、EXTENDED 与实际 table 对象。Iceberg SparkTable 暴露绑定版本的 schema，策略不重新加载。PP 结果执行仍为占位；未编译或运行。 |
| 12 | `ShowTables` + `ResolvedNamespace` | `ShowTablesExec` | 已接 V2 分派，沿 Spark 传递 TableCatalog、命名空间、原输出属性和可选 pattern。Iceberg SparkCatalog 将列表请求委托目录；现有 PP 的结果执行仍为占位。未编译或运行。 |
| 13 | `ShowTablesExtended` + `ResolvedNamespace` | `ShowTablesExtendedExec` | 已接 V2 分派，保留命名空间、TableCatalog、必填 pattern 和原输出属性。沿 Spark 保留单分区命令独立分派；Iceberg 枚举仍由 catalog 承担。现有 PP 结果执行为占位；未编译或运行。 |
| 14 | `ShowTablePartition` + `ResolvedTable` + `ResolvedPartitionSpec` | `ShowTablePartitionExec` | 已接 V2 分派，保留输出属性、catalog、表标识和已解析分区规格；按 Spark 校验 SupportsPartitionManagement。Iceberg 分区规格存在本身不授予该接口。现有 PP 结果执行为占位；未编译或运行。 |
| 15 | `SetCatalogAndNamespace` + `ResolvedNamespace` | `SetCatalogAndNamespaceExec` | 已接 V2 分派，沿 Spark 使用当前 Session Analyzer 持有的 CatalogManager。空命名空间仅切换 catalog，非空时同时传递 namespace；这是 Session 状态切换，无 Iceberg 表元数据操作。生产读会话的 setter 仍明确拒绝；未编译或运行。 |
| 16 | `ShowTableProperties` + `ResolvedTable` | `ShowTablePropertiesExec` | 已接 V2 分派，沿 Spark 传递原输出、已解析表对象、解析后的表名和可选属性键。Iceberg SparkTable 暴露属性，策略不重新读取目录。现有 PP 结果执行为占位；未编译或运行。 |
| 17 | `ShowColumns` + `ResolvedTable` | `ShowColumnsExec` | 已接 V2 分派，保留原输出和解析后的表。沿 Spark 以会话大小写规则校验显式命名空间与表标识的 namespace。表 schema 仍由 connector（如 Iceberg SparkTable）提供。PP 结果执行为占位；未编译或运行。 |
| 18 | `ShowCreateTable` + `ResolvedTable` | `ShowCreateTableExec` | 已接 V2 分派，保留原输出和解析后的表，按 Spark 拒绝 AS SERDE。Iceberg 的 schema、分区描述和属性由表对象暴露，策略不重新查目录。PP 的 DDL 生成仍为占位；未编译或运行。 |
| 19 | `TruncateTable` + `ResolvedTable` | `TruncateTableExec` | 已接 V2 分派，要求 TruncatableTable，并用实际表、catalog 和 identifier 构造缓存刷新回调。现有 PP 仅在 connector 返回成功时刷新；Iceberg 的表发布能力仍由实际 connector 提供。未编译或运行。 |
| 20 | `TruncatePartition` + `ResolvedTable` + `ResolvedPartitionSpec` | `TruncatePartitionExec` | 已接 V2 分派，要求 SupportsPartitionManagement，保留已解析完整或部分规格和原表缓存刷新回调。实际分区清空由现有 PP 委托 connector；Iceberg 1.10.0 SparkTable 未声明该接口。未编译或运行。 |
| 21 | `AddPartitions` + `ResolvedTable` | `AddPartitionExec` | 已按 Spark 接入支持分区管理的表，按原顺序传递全部已解析分区规格、IF NOT EXISTS 和缓存刷新回调。批量增分区的原子性由现有 PP 与 connector 决定；Iceberg 1.10.0 SparkTable 未声明该接口。未编译或运行。 |
| 22 | `DropPartitions` + `ResolvedTable` | `DropPartitionExec` | 已按 Spark 接入支持分区管理的表，保留分区规格顺序、IF EXISTS、PURGE 与缓存刷新回调。删除、清理与原子性由现有 PP 和 connector 承担；Iceberg 1.10.0 SparkTable 未声明该分区管理接口。未编译或运行。 |
| 23 | `RenamePartitions` + `ResolvedTable` | `RenamePartitionExec` | 已按 Spark 接入支持分区管理的表，分别传递已解析的源规格、目标规格和缓存刷新回调。重命名由现有 PP 委托 connector；Iceberg 1.10.0 SparkTable 未声明该接口。未编译或运行。 |
| 24 | `ShowPartitions` + `ResolvedTable` | `ShowPartitionsExec` | 已按 Spark 接入支持分区管理的表，保留原输出、catalog 与可选已解析分区规格；有过滤条件时须先解析完成。现有 PP 结果执行为占位，Iceberg 1.10.0 SparkTable 未声明该分区管理接口。未编译或运行。 |
| 25 | `RefreshTable` + `ResolvedTable` | `RefreshTableExec` | 已按 Spark 交接实际 catalog、identifier 和原表关系的缓存刷新回调。现有 PP 先请求目录元数据失效，再刷新缓存；Iceberg SparkCatalog 将失效操作委托底层目录。未编译或运行。 |
| 26 | `ShowFunctions` + `ResolvedNamespace` | `ShowFunctionsExec` | 已按 Spark 交接 FunctionCatalog、命名空间、用户/系统范围、pattern 与原输出。PP 的函数枚举和过滤仍为占位；此项无 Iceberg 表事务。未编译或运行。 |
| 27 | `SetTableProperties` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 策略中的此具体分支，原样传递 catalog、标识与 LP 生成的 TableChange。Iceberg SparkCatalog 的 alterTable 负责提交属性更新；未编译或运行。 |
| 28 | `UnsetTableProperties` + `ResolvedTable` | `AlterTableExec` | 已按 Spark AlterTableCommand 分派，交接实际 catalog、表标识和 LP 生成的 RemoveProperty 序列；IF EXISTS 不作为独立 PP 参数。Iceberg SparkCatalog 将 RemoveProperty 加入属性更新事务。未编译或运行。 |
| 29 | `CommentOnTable` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，交接 LP 生成的 PROP_COMMENT 属性更新，与设置和删除表属性共用分派。Iceberg SparkCatalog 的 alterTable 负责提交属性变更；未编译或运行。 |
| 30 | `AddColumns` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，仅规划已解析命令，由 LP 生成列变更序列。需要默认值分析适配的列仍依赖现有 LP 的默认值分析接口。Iceberg SparkCatalog 将 schema changes 交给目录事务提交。未编译或运行。 |
| 31 | `DropColumns` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，交接 LP 生成的 DeleteColumn（含已解析列路径和 IF EXISTS）。Iceberg 1.10.0 Spark3Util 按列路径生成 schema 删除操作，该转换未另行读取 IF EXISTS。未编译或运行。 |
| 32 | `RenameColumn` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，保留 LP 生成的 RenameColumn 变更中的已解析原列路径及新列名。Iceberg Spark3Util 将二者传给同一个 schema update。未编译或运行。 |
| 33 | `AlterColumns` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，保留 LP 生成的类型、可空性、注释、位置和默认值变更序列。设置非空默认表达式仍依赖默认值分析 provider；实际可用的 schema 变更由 connector 决定。未编译或运行。 |
| 34 | `ReplaceColumns` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，LP 生成的先删除原顶层列、再加入新列的变更序列随一个 PP 交接。SQL 默认值仍依赖现有默认值分析 provider。Iceberg 将 schema 变更交目录事务处理，实际可执行范围由 connector 决定。未编译或运行。 |
| 35 | `AlterTableCollation` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，交接 LP 生成的 PROP_COLLATION 属性更新。Iceberg SparkCatalog 的 SetProperty 分支负责目录属性提交；实际属性支持与计算语义由各自执行边界决定。未编译或运行。 |
| 36 | `SetTableLocation` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径。LP 生成 PROP_LOCATION，仍拒绝任何已指定的分区规格，包括显式空规格；Iceberg SparkCatalog 将该属性转为单独的位置更新并交目录提交。未编译或运行。 |
| 37 | `AlterTableClusterBy` + `ResolvedTable` | `AlterTableExec` | 已接 Spark AlterTableCommand 路径，交接 LP 生成的 ClusterBy 变更，保留聚簇列顺序及清空聚簇的空列表。Iceberg 1.10.0 Spark3Util schema 更新未为 ClusterBy 提供分支，实际执行仍取决于 connector。未编译或运行。 |
| 38 | `AnalyzeTable` + `ResolvedTable` | 规划阶段拒绝 | 按固定 Spark V2 策略明确拒绝，避免误交接到统计执行 PP。仅匹配 V2 ResolvedTable；未编译或运行。 |
| 39 | `AnalyzeColumn` + `ResolvedTable` | 规划阶段拒绝 | 按固定 Spark V2 策略明确拒绝，避免误交接到统计执行 PP。仅匹配 V2 ResolvedTable；未编译或运行。 |
| 40 | `RepairTable` + `ResolvedTable` | 规划阶段拒绝 | 沿固定 Spark V2 策略拒绝已解析 V2 表的 REPAIR TABLE；目录扫描修复与 Iceberg 快照元数据管理各走原路径。未编译或运行。 |
| 41 | `SetTableSerDeProperties` + `ResolvedTable` | 规划阶段拒绝 | 固定 Spark V2 策略明确拒绝；仅匹配已解析 V2 表。未编译或运行。 |
| 42 | `RecoverPartitions` + `ResolvedTable` | 规划阶段拒绝 | 固定 Spark V2 策略明确拒绝；仅匹配已解析 V2 表。未编译或运行。 |
| 43 | `LoadData` + `ResolvedTable` | 规划阶段拒绝 | 固定 Spark V2 策略明确拒绝；仅匹配已解析 V2 表。未编译或运行。 |
| 44 | `CreateTable` + `ResolvedIdentifier` | `CreateTableExec` | V2 策略接收已解析标识与 TableSpec，沿 Spark 4.0.1 检查目录默认值及标识列能力并转换列定义，生成列因缺表达式语义校验而拒绝，向 PP 原样交接受管分区变换、表定义与 IF NOT EXISTS。Iceberg SparkCatalog 在目录层从变换生成 PartitionSpec。当前保留 TableSpec 的 location 字符串，缺会话文件系统限定路径的接线，显式拒绝未限定的绝对路径。原生读入口和 PP 的目录执行仍待接；未编译或运行。 |
| 45 | `NoopCommand` | `LocalTableScanExec` | 已按固定 Spark V2 策略使用零列零行本地扫描；既有 native 结果入口返回 typed empty result。未编译或运行。 |
| 46 | `ReplaceTable` + `ResolvedIdentifier` | ReplaceTableExec / AtomicReplaceTableExec | 已接 V2 分派。复用建表列校验和转换，并沿 Spark 按 staging 能力选型，完整交接分区变换、表定义、orCreate 和旧表级联缓存失效回调。Iceberg 分别使用 replaceTransaction 和 createOrReplaceTransaction。生成列和未限定的绝对路径仍拒绝；生产入口及 PP 执行仍待完成。未编译或运行。 |
| 47 | `CreateTableAsSelect` + `ResolvedIdentifier` | CreateTableAsSelectExec / AtomicCreateTableAsSelectExec | 已接 V2 分派。沿 Spark 检查分析完成标志，按目录是否支持 staging 选择原子或普通 PP；直接交接原查询 LP、受管分区变换、表定义、写入选项和 IF NOT EXISTS。Iceberg stageCreate 使用 createTransaction。未限定的绝对路径因缺会话文件系统限定而拒绝；生产入口和现有 PP 写入仍待完成。未编译或运行。 |
| 48 | `ReplaceTableAsSelect` + `ResolvedIdentifier` | ReplaceTableAsSelectExec / AtomicReplaceTableAsSelectExec | 已接 V2 分派。沿 Spark 仅接受分析完成的命令，按 staging 能力选型，交接原查询、分区变换、表定义、写入选项和 orCreate；回调按 PP 提供的旧表、目录及标识构造关系并级联清理缓存。Iceberg 分别使用 replaceTransaction 和 createOrReplaceTransaction。未限定的绝对路径因缺会话文件系统限定而拒绝；生产入口及 PP 写入仍待完成。未编译或运行。 |
| 49 | `AppendData` + 已构造 Write | `AppendDataExecV1` / `AppendDataExec` | 已按 Spark 对 V1_BATCH_WRITE 使用 V1Write 与保存的已分析查询；V2 使用 PlanLater 规划当前查询。两条路径刷新实际目标关系的缓存。Write 构造、实际批写入及 Iceberg 提交仍由各自执行边界承担；现有执行缺口保留。未编译或运行。 |
| 50 | `OverwriteByExpression` + 已构造 Write | `OverwriteByExpressionExec` / `OverwriteByExpressionExecV1` | 已按 Spark 接线并传递实际目标关系的缓存刷新回调。V1 使用保存的已分析查询与 V1Write；V2 使用 PlanLater。覆盖谓词由上游构造的 Write 承载。 批写入和 Iceberg 提交仍由执行端负责。未编译或运行。 |
| 51 | `OverwritePartitionsDynamic` + 已构造 Write | `OverwritePartitionsDynamicExec` | 已按 Spark 接线并传递实际目标关系的缓存刷新回调。直接使用构造完成的动态分区覆盖 Write 和 PlanLater；动态边界由 connector 的 WriteBuilder 承载。 批写入和 Iceberg 提交仍由执行端负责。未编译或运行。 |
| 52 | `ReplaceData` + 已构造 Write | `ReplaceDataExec` | 已按 Spark 匹配写入关系及原关系，保留投影和既有 Write，以原关系刷新缓存，并通过 PlanLater 规划当前查询。Iceberg 的 OverwriteFiles 仍由写入端提交；现有批写入缺口保留。未编译或运行。 |
| 53 | `WriteDelta` + 已构造 Write | `WriteDeltaExec` | 已按 Spark 匹配写入关系及原关系，保留投影和既有 Write，以原关系刷新缓存，并通过 PlanLater 规划当前查询。Iceberg 的 RowDelta 仍由写入端提交；现有批写入缺口保留。未编译或运行。 |
| 54 | `MergeRows` | `MergeRowsExec` | 已按 Spark 交接源/目标行存在表达式、三组指令、基数检查与原输出，并通过 PlanLater 规划 child。Iceberg 的写入提交仍在外层 ReplaceData/WriteDelta；本项仅接行处理 PP。未编译或运行。 |
| 55 | `DeleteFromTableWithFilters` + `DataSourceV2Relation` | `DeleteFromTableExec` | 已按 Spark 交接 SupportsDeleteV2、原 connector 谓词数组和目标关系缓存刷新回调。Iceberg SparkTable 的 deleteWhere 负责构造和提交删除操作；策略沿用已翻译谓词。未编译或运行。 |
| 56 | `DeleteFromTable` + `DataSourceV2ScanRelation` | `DeleteFromTableExec` / `TruncateTableExec` | 已接 Spark V2 扫描路径：拒绝子查询，按扫描输出规范化并翻译全部合取项，调用 connector 能力检查；仅布尔 TRUE 可进入仅支持 truncate 的表分支。目录删除仍由 connector 执行，其他关系形态不由本分支接管。未编译或运行。 |
| 57 | `DataSourceV2ScanRelation` | BatchScanExec | 默认 DataSourceV2Strategy 的 PhysicalOperation 分支读取真实 Scan、输出属性、表、顺序和分区信息，生成 BatchScanExec，并保留残余 Filter 与必要 Project；动态剪枝明确拒绝。Spark 与 Iceberg 的 scan builder/物理扫描边界已对照，connector 的可用性由生产入口决定。 本轮静态核对，未编译或运行。 |
| 58 | `DataSourceV2Relation` | V2ScanRelationPushDown → DataSourceV2ScanRelation → BatchScanExec | SparkOptimizer 的 V2ScanRelationPushDown 从具备 BATCH_READ 的表取得 ScanBuilder，完成下推和裁剪后构造 DataSourceV2ScanRelation；默认 V2 策略随后选型。Iceberg SparkTable 的 newScanBuilder 是对应的 connector 入口。未构造 Scan 的关系不能直接进入该物理分支。 本轮静态核对，未编译或运行。 |
| 59 | `CacheTable` | `CacheTableExec` | 已有 V2 分派，传递原表 LP、多段标识、lazy 和选项；物化由实际 CacheManager 与缓存宿主负责。 本轮静态核对，未编译或运行。 |
| 60 | `CacheTableAsSelect` | `CacheTableAsSelectExec` | 已有 V2 分派，传递临时视图名、原查询 LP、SQL 原文、lazy、选项和临时函数快照；创建视图和物化由现有 PP 委托宿主。 本轮静态核对，未编译或运行。 |
| 61 | `UncacheTable` | `UncacheTableExec` | 已有 V2 分派，从 LP 的 table getter 读取分析后隐藏的表；临时视图采用非级联，其余采用级联，匹配 Spark 的缓存失效边界。 本轮静态核对，未编译或运行。 |
| 62 | `CreateIndex` + `ResolvedTable` | `CreateIndexExec` | 已接 Spark V2 分派，要求 SupportsIndex，保留名称、类型、IF NOT EXISTS、已解析列路径与逐列和全局属性。Iceberg 1.10.0 SparkTable 未声明该接口；索引执行由实际 connector 承担。未编译或运行。 |
| 63 | `DropIndex` + `ResolvedTable` | `DropIndexExec` | 已接 Spark V2 分派，要求 SupportsIndex，保留名称和 IF EXISTS。Iceberg 1.10.0 SparkTable 未声明该接口；索引执行由实际 connector 承担。未编译或运行。 |
| 64 | `Project` | `ProjectExec` | BasicOperators 现传递原投影列表和 LP 的 AliasProjectionOptions，修复普通策略丢失分区/排序推导选项的问题。V2 扫描取出投影的组合仍由其策略处理。 未编译或运行。 |
| 65 | `Filter` | `FilterExec` | 普通 BasicOperators 已传递谓词与 PlanLater child；V2 扫描策略将剩余谓词交给 FilterExec。 未编译或运行。 |
| 66 | `Sort` | `SortExec` | 普通 BasicOperators 已传递排序表达式、global 与 PlanLater child；带有界全局排序时 SpecialLimits 可优先选择 TakeOrderedAndProjectExec。 未编译或运行。 |
| 67 | `GlobalLimit` | GlobalLimitExec / CollectLimitExec / TakeOrderedAndProjectExec | 普通子计划由 BasicOperators 处理；ReturnAnswer 的常量界限优先选 SpecialLimits。全局排序满足阈值时选 Top-K。 本轮静态核对，未编译或运行。 |
| 68 | `LocalLimit` | LocalLimitExec | BasicOperators 对整数界限生成单分区内限制；当与 GlobalLimit 形成查询根部的 Limit 形状时由 SpecialLimits 整体匹配。 本轮静态核对，未编译或运行。 |
| 69 | `Offset` | GlobalLimitExec / CollectLimitExec / TakeOrderedAndProjectExec | 独立 Offset 使用 -1 无上界标记，根部可选 CollectLimit；与 Limit 组合时先匹配组合形状，保留 offset 和候选上界。 本轮静态核对，未编译或运行。 |
| 70 | `Tail` | CollectTailExec | SpecialLimits 对 ReturnAnswer 内的整数 Tail 选型；核对到的默认策略只处理这个根部形状。 本轮静态核对，未编译或运行。 |
| 71 | `ReturnAnswer` | SpecialLimits → 对应 PP 或 PlanLater | SpecialLimits 优先匹配 Top-K、CollectLimit 与 CollectTail；其余交给 PlanLater 规划实际子计划。 本轮静态核对，未编译或运行。 |
| 72 | `Union` | UnionExec | BasicOperators 按原顺序将每个 child 交给 PlanLater；按名称的对齐属于 Analyzer。 本轮静态核对，未编译或运行。 |
| 73 | `Distinct` | Aggregate → 聚合 PP | 默认优化器的 ReplaceDistinctWithAggregate 将输出列变成分组键；Aggregation 选择聚合 PP，残留 Distinct 在 BasicOperators 明确拒绝。 本轮静态核对，未编译或运行。 |
| 74 | `Intersect` | LeftSemi Join + Aggregate；ALL 走 Union/Aggregate/ReplicateRows | ReplaceIntersectWithSemiJoin 生成左半连接及 Distinct，后者继续改写为 Aggregate；ALL 由 RewriteIntersectAll 统计两侧次数并按较小次数复制行，进入 UnionExec、聚合 PP 和 ReplicateRowsExec。 本轮静态核对，未编译或运行。 |
| 75 | `Except` | LeftAnti Join + Aggregate；ALL 走 Union/Aggregate/ReplicateRows | ReplaceExceptWithAntiJoin 生成左反连接及 Distinct；ALL 由 RewriteExceptAll 聚合两侧计数差、筛掉非正差值并复制行，通过 UnionExec、聚合 PP 和 ReplicateRowsExec 执行。 本轮静态核对，未编译或运行。 |
| 76 | `Join` | BroadcastHashJoinExec / ShuffledHashJoinExec / SortMergeJoinExec / BroadcastNestedLoopJoinExec / CartesianProductExec | JoinSelection 按等值键、join 类型、hint、build-side 资格和可排序性选择 PP，保留剩余条件；候选的生产执行准入仍由各 PP 执行边界决定。 本轮静态核对，未编译或运行。 |
| 77 | `Aggregate` | HashAggregateExec / AggregateInPandasExec | Aggregation 提取 PhysicalAggregation，通过 AggUtils 划分普通及 DISTINCT 聚合阶段；生产 native backend 构造 HashAggregateExec。纯 PythonUDAF 走 AggregateInPandasExec，其运行 provider 尚缺。 本轮静态核对，未编译或运行。 |
| 78 | `Window` | WindowExec / WindowInPandasExec | PhysicalWindow 按 SQL/Python 函数类型分派，保留原窗口表达式、分区、排序和待规划 child；Python 窗口执行仍为占位。 本轮静态核对，未编译或运行。 |
| 79 | `WindowGroupLimit` | WindowGroupLimitExec（Partial 和 Final） | 默认策略构造 Partial 后接 Final，保留分区键、排序键、排名函数和界限；物理准备按现有合同负责必要分布和排序。 本轮静态核对，未编译或运行。 |
| 80 | `Repartition` | ShuffleExchangeExec / CoalesceExec | BasicOperators 按 shuffle 标志选择 Exchange 或 Coalesce，保留原分区描述或分区数。 本轮静态核对，未编译或运行。 |
| 81 | `RepartitionByExpression` | ShuffleExchangeExec | BasicOperators 依据表达式和显式分区数选择 ShuffleOrigin，传递分区描述及 advisory size；具体分区类型的 Worker 支持由执行端决定。 本轮静态核对，未编译或运行。 |
| 82 | `RebalancePartitions` | ShuffleExchangeExec | BasicOperators 按是否携带分区表达式选择 REBALANCE_PARTITIONS_BY_NONE 或 BY_COL，并保留 advisory size；AQE 改写由现有规则负责。 本轮静态核对，未编译或运行。 |
| 83 | `Range` | `RangeExec` | BasicOperators 传递原 Range 和叶节点默认并行度，native backend 有对应 Range RDD 入口。 本轮静态核对，未编译或运行。 |
| 84 | `LocalRelation` | `LocalTableScanExec` | BasicOperators 交接原输出、数据、stream 标记和默认并行度。批结果可由现有 direct local result 路径消费。 本轮静态核对，未编译或运行。 |
| 85 | `OneRowRelation` | `RDDScanExec` | BasicOperators 选用单行 RDDScan 构造，native backend 使用独立 one_row 入口。 本轮静态核对，未编译或运行。 |
| 86 | `EmptyRelation` | `EmptyRelationExec` | BasicOperators 将被包装的原逻辑计划交给 EmptyRelationExec 保留输出合同，native backend 接空 RDD。 本轮静态核对，未编译或运行。 |
| 87 | `Sample` | `SampleExec` | BasicOperators 交接上下界、是否放回、seed 和待规划 child；具体采样组合的执行资格由现有 native 入口决定。 本轮静态核对，未编译或运行。 |
| 88 | `Expand` | ExpandExec | BasicOperators 将投影组、原输出和待规划 child 传入，保留 grouping sets 等上游生成的属性身份。 本轮静态核对，未编译或运行。 |
| 89 | `Generate` | GenerateExec / ReplicateRowsExec | 默认生成器分支保留 outer、required child 输出和带限定符的生成输出；仅无 outer 且无 qualifier 的 ReplicateRows 走独立物理分支。 本轮静态核对，未编译或运行。 |
| 90 | `CollectMetrics` | CollectMetricsExec | BasicOperators 保留观察名、指标表达式和 child；实际累加器与指标计算由现有 native backend 提供。 本轮静态核对，未编译或运行。 |
| 91 | `Deduplicate` | Aggregate → 聚合 PP | 默认 ReplaceDeduplicateWithAggregate 将批处理去重转为按键分组，非键列取 first，空键使用常量组并映射输出身份；残留批处理 Deduplicate 在 BasicOperators 明确拒绝。 本轮静态核对，未编译或运行。 |
| 92 | `UnresolvedWith` | CTESubstitution → WithCTE 或内联子树 | Analyzer 解析 CTE 名称与作用域；保留的定义和引用由后续优化规则继续处理。 本轮静态核对，未编译或运行。 |
| 93 | `WithCTE` | InlineCTE / ReplaceCTERefWithRepartition | 符合内联条件的定义直接展开；保留的 WithCTE 由 SparkOptimizer 的 Replace CTE with Repartition 批次消费。 本轮静态核对，未编译或运行。 |
| 94 | `CTERelationDef` | 定义子树或 Repartition 系列 → ShuffleExchangeExec | 按 CTE ID 保存定义后的替代计划。普通策略按需使用 RepartitionByExpression；生产读 profile 使用带 CTE 身份的单分区 Repartition。 本轮静态核对，未编译或运行。 |
| 95 | `CTERelationRef` | 替代子树，必要时 ProjectExec | 按 CTE ID 使用原定义的替代计划；输出身份不一致时先去重属性身份，再用 Project 恢复引用侧的名称和 ExprId。 本轮静态核对，未编译或运行。 |
| 96 | `UnionLoop` | 待物理消费者 | ResolveWithCTE 和受限 Catalyst ingress 都能构造 anchor/recursive 两分支；默认策略无循环 PP，须有按 loop ID 管理迭代、终止和递归输入的物理消费者，不能用普通 UnionExec 替代。 本轮静态核对，未编译或运行。 |
| 97 | `UnionLoopRef` | 待物理消费者 | 分析与 ingress 都生成携带 loop ID、输出与 accumulated 标志的引用；默认策略无可消费本轮或累计结果的 PP，依赖 UnionLoop 的执行所有者。 本轮静态核对，未编译或运行。 |
| 98 | `SubqueryAlias` | 子计划的 PP | Finish Analysis 的 EliminateSubqueryAliases 去除包装，列绑定已在分析时完成；物理策略消费实际子树。 本轮静态核对，未编译或运行。 |
| 99 | `View` | 展开后的子计划 PP | 原生 Analyzer 和优化前校验接受已解析的持久 View，并递归校验其子查询。Finish Analysis 的 EliminateView 移除包装，优化后校验拒绝残留 View，物理策略消费子计划。Catalyst 配置定义计划构造器后，RelationResolution 在会话目录表查找未命中时加载持久视图，由 ViewResolution 在保存的作用域分析定义。展开时按保存的查询列名及同名序号生成目录输出投影。支持 Binding、Compensation、Type Evolution 和 Evolution。旧式视图按会话配置选择强制转换或安全上转，没有保存查询列名且含 Hive 自动列名时按位置匹配。原生入口仍需支持未绑定关系和视图配置作用域，并供应 DuckDB SQL 转换和授权。缓存命令内部持有的视图另由缓存分派读出。 本轮静态核对，未编译或运行。 |
| 100 | `ResolvedHint` | JoinSelection 选择的 Join PP | EliminateResolvedHint 将匹配提示合并进 JoinHint 后移除包装，未匹配提示走 handler；若残留到 BasicOperators 则明确拒绝。 本轮静态核对，未编译或运行。 |
| 101 | `UnresolvedHint` | ResolvedHint 或分区 LP → 对应 PP | Analyzer 的 ResolveJoinStrategyHints 与 ResolveCoalesceHints 消费已知提示，其余由 RemoveAllHints 交 handler 后移除；已解析提示、分区节点或原 child 继续规划。 本轮静态核对，未编译或运行。 |
| 102 | `Subquery` | 子查询 child 的 PP | FinishAnalysis 用 Subquery 包装表达式内部的计划以递归应用规则，再把改写后的 child 放回表达式；物理 PlanSubqueries 规划实际查询，不给此优化包装分配 PP。 本轮静态核对，未编译或运行。 |
| 103 | `LateralJoin` | Join → JoinSelection | RewriteLateralSubquery 先改写 domain join，再合并相关条件与显式 ON，保留 join 类型及右侧 hint，交普通 JoinSelection。具体相关形状受原生分析准入约束。 本轮静态核对，未编译或运行。 |
| 104 | `DomainJoin` | Aggregate/Join → 聚合和 Join PP | 去相关规则中的 rewrite_domain_joins 在标量、谓词和 LATERAL 子查询路径消费 DomainJoin，将 domain 分组和 join 条件展开成普通逻辑节点。 本轮静态核对，未编译或运行。 |
| 105 | `Unpivot` | Expand → ExpandExec | Analyzer 的 ResolveUnpivot 生成投影组和输出属性，BasicOperators 消费改写后的 Expand。 本轮静态核对，未编译或运行。 |
| 106 | `UnresolvedInlineTable` | ResolvedInlineTable 或 LocalRelation → LocalTableScanExec | Analyzer 校验值和类型；有已安装的内联表类型及求值服务时解析。提前求值的表直接进入 LocalRelation，延后求值的表由 FinishAnalysis 消费。 本轮静态核对，未编译或运行。 |
| 107 | `ResolvedInlineTable` | EvalInlineTables → LocalRelation → LocalTableScanExec | FinishAnalysis 的 EvalInlineTables（含子查询）使用实际求值服务生成 LocalRelation，之后走普通叶节点选型。 本轮静态核对，未编译或运行。 |
| 108 | `LogicalRDD` | `RDDScanExec` | BasicOperators 对批处理传递实际 RDD、输出属性、分区和排序；流输入明确拒绝。 本轮静态核对，未编译或运行。 |
| 109 | `ExternalRDD` | `ExternalRDDScanExec` | BasicOperators 传递对象输出属性及实际外部 RDD。该规划分派不证明存在对象批消费或生产外部 RDD 宿主。 本轮静态核对，未编译或运行。 |
| 110 | `InMemoryRelation` | `InMemoryTableScanExec` | 默认 InMemoryScans 在 PhysicalOperation 中识别真实缓存关系，经 prune_filter_project 传递扫描属性与批剪枝谓词，同时将原行谓词留给物理 Filter。 本轮静态核对，未编译或运行。 |
| 111 | `ArrowEvalPython` | `ArrowEvalPythonExec` | 默认 PythonEvals 已按固定 Spark 4.0.1 分派。保留 UDF、输出属性与 Arrow eval type；现有 native 路径要求合资格原生投影视图。 本轮静态核对，未编译或运行。 |
| 112 | `BatchEvalPython` | `BatchEvalPythonExec` | 默认 PythonEvals 已按固定 Spark 4.0.1 分派。保留 UDF 和输出属性；现有 native 路径要求合资格原生投影视图。 本轮静态核对，未编译或运行。 |
| 113 | `BatchEvalPythonUDTF` | `BatchEvalPythonUDTFExec` | 默认 PythonEvals 已按固定 Spark 4.0.1 分派。保留表函数、required child 输出、结果属性和待规划子树；普通 batch Python UDTF 的 native provider 尚缺。 本轮静态核对，未编译或运行。 |
| 114 | `ArrowEvalPythonUDTF` | `ArrowEvalPythonUDTFExec` | 默认 PythonEvals 已按固定 Spark 4.0.1 分派。保留表函数、required child 输出、结果属性、Arrow eval type 和待规划子树；实际 Arrow UDTF provider 尚缺。 本轮静态核对，未编译或运行。 |
| 115 | `MapInPandas` | `MapInPandasExec` | BasicOperators 已分派。保留函数、输出、barrier、资源 profile 和子计划；缺实际批 evaluator。 本轮静态核对，未编译或运行。 |
| 116 | `MapInArrow` | `MapInArrowExec` | BasicOperators 已分派。保留函数、输出、barrier、资源 profile 和子计划；缺实际 Arrow 批 evaluator。 本轮静态核对，未编译或运行。 |
| 117 | `FlatMapGroupsInPandas` | `FlatMapGroupsInPandasExec` | BasicOperators 已分派。保留分组属性、函数、输出和子计划；缺分组 Pandas evaluator。 本轮静态核对，未编译或运行。 |
| 118 | `FlatMapGroupsInArrow` | `FlatMapGroupsInArrowExec` | BasicOperators 已分派。保留分组属性、函数、输出和子计划；缺分组 Arrow evaluator。 本轮静态核对，未编译或运行。 |
| 119 | `FlatMapCoGroupsInPandas` | `FlatMapCoGroupsInPandasExec` | BasicOperators 已分派。分别保留左右分组属性和左右子计划，并传递函数及原输出；缺两侧分组 Pandas evaluator。 本轮静态核对，未编译或运行。 |
| 120 | `FlatMapCoGroupsInArrow` | `FlatMapCoGroupsInArrowExec` | BasicOperators 已分派。分别保留左右分组属性和左右子计划，并传递函数及原输出；缺两侧分组 Arrow evaluator。 本轮静态核对，未编译或运行。 |
| 121 | `MapPartitionsInRWithArrow` | `MapPartitionsInRWithArrowExec` | BasicOperators 已分派。交接 R 函数、包、广播变量、输入 schema 和原输出；缺 Arrow R 批执行宿主。 本轮静态核对，未编译或运行。 |
| 122 | `FlatMapGroupsInR` | `FlatMapGroupsInRExec` | BasicOperators 已分派。交接 R 函数、键/值反序列化、输入/输出 schema、分组与数据属性；缺 R 分组宿主。 本轮静态核对，未编译或运行。 |
| 123 | `FlatMapGroupsInRWithArrow` | `FlatMapGroupsInRWithArrowExec` | BasicOperators 已分派。交接 R 函数、键反序列化、分组属性、输入 schema 和原输出；缺 R Arrow 分组宿主。 本轮静态核对，未编译或运行。 |
| 124 | `AttachDistributedSequence` | `AttachDistributedSequenceExec` | BasicOperators 已分派。交接序号属性和待规划子树；缺全局连续偏移执行。 本轮静态核对，未编译或运行。 |
| 125 | `DeserializeToObject` | `DeserializeToObjectExec` | BasicOperators 已分派。交接反序列化表达式、对象输出属性和待规划子树；缺实际对象 evaluator。 本轮静态核对，未编译或运行。 |
| 126 | `SerializeFromObject` | `SerializeFromObjectExec` | BasicOperators 已分派。交接 serializer 表达式和待规划子树；执行与 codegen 消费仍为占位。 本轮静态核对，未编译或运行。 |
| 127 | `MapPartitions` | `MapPartitionsExec` | 阻塞。Spark 直接交接迭代器函数和对象输出属性。本地 LP 的 IteratorMappingFunctionDescription 只有描述身份，现有 PP 构造要求 ObjectIteratorFunction1，缺保持函数身份和迭代器行为的绑定。 本轮静态核对，未编译或运行。 |
| 128 | `MapElements` | `MapElementsExec` | 阻塞。Spark 将原单对象函数和对象输出属性交给 PP。本地 ElementMappingFunctionDescription 无法提供现有 PP 所需的 AnyFunction1，缺单对象函数绑定。 本轮静态核对，未编译或运行。 |
| 129 | `AppendColumns` | `AppendColumnsExec` | 阻塞。Spark 交接原函数、反序列化表达式和新增列 serializer。本地 LP 的 NativeFunctionDefinition 与 PP 的 AnyFunction1 缺对象 ABI 绑定，Analyzer 和 Optimizer 仍要求合格物理消费者。 本轮静态核对，未编译或运行。 |
| 130 | `AppendColumnsWithObject` | `AppendColumnsWithObjectExec` | 阻塞。EliminateSerialization 可在本地 identity codec 证明成立后生成此节点，保留原函数及两组 serializer。Spark 策略直接交接这三项，本地 NativeFunctionDefinition 仍缺 PP 所需的 AnyFunction1 绑定。 本轮静态核对，未编译或运行。 |
| 131 | `MapGroups` | `MapGroupsExec` | 阻塞。Spark 交接分组函数、键值反序列化、分组与数据属性、数据排序和对象输出。本地 GroupMappingFunctionDescription 缺 PP 所需的 MapGroupsFunction2 绑定。 本轮静态核对，未编译或运行。 |
| 132 | `CoGroup` | `CoGroupExec` | 阻塞。Spark 交接原函数、三路反序列化及左右各自的属性、排序和待规划子树。本地 CoGroupMappingFunctionDescription 缺 PP 所需的 CoGroupFunction3 绑定。 本轮静态核对，未编译或运行。 |
| 133 | `MapPartitionsInR` | `MapPartitionsExec` | 阻塞。Spark 先用 MapPartitionsRWrapper 将 R 函数、包、广播值与 schema 封装成迭代器函数。本地保留这些规划描述，现有 MapPartitionsExec 要求 ObjectIteratorFunction1，缺非 Arrow R wrapper。 本轮静态核对，未编译或运行。 |
| 134 | `TypedFilter` | `FilterExec` | 按固定 Spark BasicOperators 将 typed_condition(deserializer) 交给现有 FilterExec。重用本地函数绑定和类型校验，opaque 函数继续显式拒绝。原生读取入口对原始 TypedFilter 的门禁仍保留；EliminateSerialization 已能把合格对象子树改写为普通 Filter。 本轮静态核对，未编译或运行。 |
| 135 | `ScriptTransformation` | `SparkScriptTransformationExec` | 按固定 Spark SparkScripts 保留脚本、输出与待规划子树，复用物理 I/O schema 的逻辑元信息转换。默认 Planner 已接线，HiveScripts 的选择仍缺 Hive Session 策略装配，执行宿主未改。 本轮静态核对，未编译或运行。 |
| 136 | `CommandResult` | `CommandResultExec` | BasicOperators 已传递输出、源物理计划和完成数据，并要求活动 Session。QueryExecution 先收集 eager command 结果，后续物理规划消费已有结果。 本轮静态核对，未编译或运行。 |
| 137 | `WriteFiles` | `WriteFilesExec` | BasicOperators 已交接子计划、格式、分区列、bucket spec、options 和静态分区。该节点走写路径，原生读的 Analyzer 和 Optimizer 不接纳。 本轮静态核对，未编译或运行。 |
| 138 | `LogicalRelation` | FileSourceScanExec / RowDataSourceScanExec | 阻塞。固定 Spark FileSourceStrategy 按 HadoopFsRelation 分派，DataSourceStrategy 按具体 scan provider 分派。本地 HadoopFsRelation 未提供 FileSourceScanRelation；现有 V1TableScanRelation.build_scan 返回 RDDNode，而 RowDataSourceScanExec 的实际输入角色是 InternalRowRDDDescription，现有 NativeExistingRDDDescription 归 spark_task。最小扩展是由拥有 RDD 的宿主交接可追踪的实际扫描描述，再在策略内保留关系、源 schema 与剩余过滤；不能传空 RDD 或引入反向依赖。需确认扫描宿主接口范围。本轮静态核对，未编译或运行。 |
| 139 | `InsertIntoHadoopFsRelationCommand` | DataWritingCommandExec | BasicOperators 通过 DataWritingCommand 保留命令身份、活动 Session 和待规划查询。V1Writes 优化开启时可先生成 WriteFiles，继续到 WriteFilesExec；写入与提交仍由现有命令和宿主负责。 本轮静态核对，未编译或运行。 |
| 140 | `InsertIntoDataSourceCommand` | ExecutedCommandExec | LeafRunnableCommand 经 BasicOperators 交接原命令和活动 Session，relation、查询与 overwrite 留在命令内。run 仍拒绝执行，缺 InsertableRelation 写入消费者；上游 InsertIntoStatement 的分析分派见第 147 项。 本轮静态核对，未编译或运行。 |
| 141 | `SaveIntoDataSourceCommand` | ExecutedCommandExec | LeafRunnableCommand 经 BasicOperators 交接原命令和活动 Session。provider、options、mode 和查询由命令持有，规划不提前调用写入宿主。 本轮静态核对，未编译或运行。 |
| 142 | `CreateTempViewUsing` | ExecutedCommandExec | LeafRunnableCommand 经 BasicOperators 交接原命令和活动 Session，schema、provider 及视图作用域参数随命令保留。Session 创建和登记视图仍由命令负责。 本轮静态核对，未编译或运行。 |
| 143 | `InsertIntoDataSourceDirCommand` | ExecutedCommandExec | LeafRunnableCommand 经 BasicOperators 交接原命令和活动 Session，storage、provider、query、overwrite 随命令保留。 本轮静态核对，未编译或运行。 |
| 144 | `InsertIntoDir` | ExecutedCommandExec / DataWritingCommandExec | 阻塞。固定 Spark DataSourceAnalysis 对已解析非 Hive provider 构造 InsertIntoDataSourceDirCommand，覆盖前用 DDLUtils.verifyNotReadPath 比较目标 URI 与查询中 HadoopFsRelation 的 rootPaths；HiveAnalysis 另建 InsertIntoHiveDirCommand。本地 InsertIntoDir 始终 unresolved，须在分析阶段转换。现有命令已能接入 PP，但缺写入 Analyzer 装配及能证明源/目标身份的路径检查；原生读准入拒绝写命令。最小扩展为在写入 Analyzer 装配中使用已有命令，覆盖形态只在真实路径检查可用时生成。待确认宿主范围。 本轮静态核对，未编译或运行。 |
| 145 | `InsertIntoHiveDirCommand` | DataWritingCommandExec | 通过 DataWritingCommand 交接命令、待规划 query 和活动 Session。该分派不建立从 InsertIntoDir 的 Hive 分析规则。 本轮静态核对，未编译或运行。 |
| 146 | `InsertIntoHiveTable` | DataWritingCommandExec | 通过 V1WriteCommand 的 DataWritingCommand 角色进入 BasicOperators，保留命令、待规划 query 和活动 Session。Hive 表分析与写入宿主仍独立。 本轮静态核对，未编译或运行。 |
| 147 | `InsertIntoStatement` | ExecutedCommandExec / DataWritingCommandExec | 阻塞。固定 Spark DataSourceAnalysis 在空 partition spec 且未请求 IF NOT EXISTS 时将 InsertableRelation 分支改写成 InsertIntoDataSourceCommand；文件分支还须还原静态分区投影、解析分区 schema、验证单根路径及覆盖安全。HiveAnalysis 另分派 Hive 表。本地 InsertableRelation 只有前置声明，InsertIntoDataSourceCommand::run 明确拒绝；现有 RunnableCommand 物理分派不能补齐此写入能力。后续需先确定实际 writer 交接，再在 Analyzer 绑定隐藏目标并保留列映射及覆盖检查。固定 InsertSuite 覆盖覆盖模式及自读同一路径拒绝。 本轮静态核对，未编译或运行。 |
| 148 | `UnresolvedCatalogRelation` | LogicalRelation / HiveTableRelation → 扫描 PP | 阻塞。固定 Spark FindDataSourceTable 以目录表和 options 查缓存或解析 V1 relation，再选数据源或 Hive 表；本地缺同等目录与关系解析接线，尚无稳定的已解析扫描输入。 本轮静态核对，未编译或运行。 |
| 149 | `HiveTableRelation` | HiveTableScanExec | 现有 Planner 可将真实 Hive 关系叶节点、原输出属性和活动 Session 交给 HiveTableScanExec。直接 Filter 可把整个条件确定、无异常且无子查询时仅引用分区列的项交给扫描，保留原 Filter 复核；直接 Project 或 Project→Filter 可按原关系列序裁剪扫描输出，保留投影、过滤所需列及原外层算子。多层别名规范化、零列扫描及本地 PP 执行宿主仍待接入。原生读准入未变。本轮静态核对，未编译或运行。 |
| 150 | `UnresolvedRelation` | 解析后的关系 → 对应扫描 PP | CTESubstitution 可先替换 CTE 引用；Analyzer 的 ResolveRelations 或单遍 Resolver 查找具体关系。PP 由解析后的关系决定，未找到关系时保持分析失败。V1 关系的扫描限制见 LogicalRelation。 本轮静态核对，未编译或运行。 |
| 151 | `RelationTimeTravel` | 解析后的版本关系 → 对应扫描 PP | VERSION AS OF 已由 ResolveRelations 将原版本交给现有 RelationResolution，后者按版本区分缓存并委派 catalog；解析成功沿 DataSourceV2Relation 的扫描路径。常量 TIMESTAMP AS OF 复用会话时区验证、DuckDB TRY_CAST 和既有求值器，将有限 epoch 微秒交同一 catalog 路径。timestampAsOf 选项也通过已装配的 native binder 和 evaluator 转换，保留选项冲突检查；时钟表达式复用查询 DuckDB 时钟。命中临时视图时沿固定 Spark RelationResolution 拒绝时间旅行，且不查询同名持久表。ResolveSubquery 沿固定 Spark 在同一分析上下文分析时间表达式中的子查询，并使用无输出的历史关系叶节点作为外部作用域。历史关系仍未解析且无先行表达式分析错误时，CheckAnalysis 按原关系名和位置报告 TABLE_OR_VIEW_NOT_FOUND。实际生产 catalog 和分析期执行标量子查询取时间戳仍待接入。本轮静态核对，未编译或运行。 |
| 152 | `UnresolvedSubqueryColumnAliases` | Project → ProjectExec | ResolveSubqueryColumnAliases 对已解析 child 校验列数，按输出位置构造 Alias 和 Project。单遍 Resolver 也有独立分支；保留的投影交给 BasicOperators。 本轮静态核对，未编译或运行。 |
| 153 | `UnresolvedTableValuedFunction` | 函数返回的 LP → 对应 PP | ResolveFunctions 在参数解析后调用内建、临时或 session catalog 函数，保留 builder 返回的计划供下游规划；未注册的函数在分析时报错，具体 PP 由 builder 返回节点决定。 本轮静态核对，未编译或运行。 |
| 154 | `UnresolvedTVFAliases` | Project → ProjectExec | ResolveFunctions 等待 TVF 子树解析，检查别名数量，再按位置构造 Alias 和 Project。保留的投影交给 BasicOperators。 本轮静态核对，未编译或运行。 |
| 155 | `UnresolvedHaving` | Filter / Aggregate / Project → 对应 PP | ResolveAggregateFunctions 对已解析的 Aggregate 和 HAVING 条件构造 Filter，必要时补充聚合表达式并恢复输出。分组分析另处理 grouping analytics；无法解析时不生成物理过滤。 本轮静态核对，未编译或运行。 |
| 156 | `WithWindowDefinition` | Window → WindowExec / WindowInPandasExec | WindowsSubstitution 先将具名窗口引用替换成 WindowExpression 并移除 wrapper，缺定义时拒绝。窗口提取及实际 analyzer 准入后，Window LP 继续走既有窗口策略。 本轮静态核对，未编译或运行。 |
| 157 | `DataFrameDropColumns` | Project → ProjectExec | Analyzer 的 ResolveReferences 复用列绑定，按语义相等删除命中的输出属性，无匹配时返回 child。现存投影由 BasicOperators 分派。按固定 Spark ResolveDataFrameDropColumns 保留 tagged attribute 的可选解析及失败传播。本轮静态核对，未编译或运行。 |
| 158 | `Transpose` | LocalRelation → LocalTableScanExec | FinishAnalysis 的 ReplaceTranspose 保留结果属性和已物化数据，交给既有本地扫描。 本轮静态核对，未编译或运行。 |
| 159 | `UnresolvedTranspose` | Transpose → LocalRelation → LocalTableScanExec | 阻塞。固定 Spark 4.0.1 ResolveTranspose 在子树和索引解析后构造非空索引 Filter、排序、类型对齐及精确 maxValues+1 Limit，再用活动 Session 收集实际行以决定输出列。现有 ReplaceTranspose 只接受已物化结果。最小扩展是向 Analyzer 注入受限的查询收集入口，复用已有限额及 Session 查询生命周期；在超限/失败时不得发布部分 schema。仍待确认分析期执行范围。 本轮静态核对，未编译或运行。 |
| 160 | `PipeOperator` | child 的 PP | FinishAnalysis 的 EliminatePipeOperators 移除 wrapper 并保留子树，物理策略消费改写后的节点。 本轮静态核对，未编译或运行。 |
| 161 | `OrderedJoin` | Join → JoinSelection | CostBasedJoinReorder 内部标记已处理连接，输出前还原 Join，保留两侧、类型与条件，后续由现有 JoinSelection 分派。 本轮静态核对，未编译或运行。 |
| 162 | `NameParameterizedQuery` | 绑定后的 child → 对应 PP | Analyzer 注册 BindParameters。CTE wrapper 消解且实参已解析后，校验实参，按名称绑定标记并移除 wrapper；最终 PP 由绑定后的子树决定。 本轮静态核对，未编译或运行。 |
| 163 | `PosParameterizedQuery` | 绑定后的 child → 对应 PP | 同一 BindParameters 按参数标记出现位置排序后映射实参，移除 wrapper，保留未绑定标记供分析报错。 本轮静态核对，未编译或运行。 |
| 164 | `PlanWithUnresolvedIdentifier` | builder 生成的 LP → 对应 PP | Analyzer 已注册计划级 ResolveIdentifierClause：等待表达式和子树解析，展开可替代表达式并去别名，通过已有求值和 multipart parser 接口调用原 builder，再执行早期批次。原生 Analyzer 已装配 DuckDB multipart parser，仅接受单个列引用形状；原生读取可接收合格的已解析常量字符串与子树，并在早期批次前校验 builder 产物；PG 生产读取入口仍缺该 LP producer。未编译或运行。 |
| 165 | `ExecuteImmediateQuery` | 解析和绑定后的查询 → 对应 PP | 阻塞。固定 Spark 动态 SQL 分析需要解析 SQL 文本或变量、再处理参数与 INTO；本地节点仅保存描述，缺会话变量、重解析与目标绑定接线。 本轮静态核对，未编译或运行。 |
| 166 | `DummyExpressionHolder` | 无独立 PP | 固定 Spark ExpressionEncoder 将它作为分析表达式的临时宿主，读取处理后的表达式。本地保留空输出宿主描述；编码消费者未接入，不存在将宿主作为查询根的有效 PP 路径。 本轮静态核对，未编译或运行。 |
| 167 | `LogicalQueryStage` | 已有 physical_spark_plan | AQE 构造阶段回链，默认 SparkPlanner 中 LogicalQueryStageStrategy 返回原物理子树，对 Join 等外层继续使用正常策略。保留阶段物理身份。 本轮静态核对，未编译或运行。 |
| 168 | `ScanBuilderHolder` | DataSourceV2ScanRelation → BatchScanExec | V2ScanRelationPushDown 持有同一 relation 与 builder，完成 build/schema 与列绑定后发布扫描 LP；聚合下推支路同时恢复输出身份。DataSourceV2Strategy 消费最终扫描 LP。 本轮静态核对，未编译或运行。 |
| 169 | `Pivot` | Aggregate → 聚合 PP | 阻塞。固定 Spark 4.0.1 ResolvePivot 按聚合结果类型选择双层 Aggregate/PivotFirst 或条件聚合。现有 NativeAggregateFunction 可承接绑定后的普通聚合，并支持 FILTER，但 FILTER 不能直接替代两条源分支：PivotFirst 的缺失槽为 NULL，条件分支要保持 First/Last 的忽略 NULL 与近似百分位的常量参数。最小规划接线须选择实际可用的原生聚合、验证并转换 pivot 值、保持分组与列序，为每个结果分配新 ExprId；若无能保留缺失槽语义的既有算子，须先确认新增计算实现范围。本轮静态核对，未编译或运行。 |
| 170 | `AsOfJoin` | Project / Filter / Aggregate / Join → 对应 PP | FinishAnalysis 的 RewriteAsOfJoin 消费已绑定方向和容差的 LP，经 MinBy 标量子查询保留最近行和外连接行为，再由子查询改写与普通关系策略规划。原生读 Analyzer/Optimizer 仍拒绝该 LP，缺生产入口到已绑定形态的接线。 本轮静态核对，未编译或运行。 |
| 171 | `MultiResult` | MultiResultExec | 按固定 Spark BasicOperators 逐个生成 PlanLater，保留所有子计划的顺序和空列表。PP 沿用末子计划输出和既有空结果处理。 本轮静态核对，未编译或运行。 |
| 172 | `SingleStatement` | 语句自身的 LP → 对应 PP | 阻塞。SQL scripting 解释器应按语句作用域提取并提交子树，现有 SingleStatement 只保留包裹描述，缺该消费路径。 本轮静态核对，未编译或运行。 |
| 173 | `CompoundBody` | 语句结果 → MultiResultExec | 阻塞。CompoundBody 是脚本作用域入口，缺有序执行、变量作用域和异常处理的解释器。MultiResult 的接线只消费显式构造的结果树。 本轮静态核对，未编译或运行。 |
| 174 | `SetCommand` | ExecutedCommandExec | LeafRunnableCommand 分派保留原键值与活动 Session，配置读写归命令。 本轮静态核对，未编译或运行。 |
| 175 | `ResetCommand` | ExecutedCommandExec | LeafRunnableCommand 分派保留可选键和活动 Session，IgnoreCachedData 仍由逻辑命令角色表达。 本轮静态核对，未编译或运行。 |
| 176 | `ExplainCommand` | ExecutedCommandExec | LeafRunnableCommand 分派保留被解释计划和 ExplainMode，SupervisingCommand 仍持有自己的子计划，BasicOperators 不预执行该查询。 本轮静态核对，未编译或运行。 |
| 177 | `DescribeQueryCommand` | ExecutedCommandExec | DescribeCommandBase 继承 LeafRunnableCommand，交接活动 Session 和原命令；所描述的查询由命令持有。 本轮静态核对，未编译或运行。 |
| 178 | `ClearCacheCommand` | ExecutedCommandExec | LeafRunnableCommand 分派交接清缓存命令和活动 Session，保留 IgnoreCachedData，未在策略中持有或改变缓存。 本轮静态核对，未编译或运行。 |
| 179 | `ExternalCommandExecutor` | ExecutedCommandExec | LeafRunnableCommand 分派仅交接原命令及活动 Session，provider 的选择与调用仍由命令承担。 本轮静态核对，未编译或运行。 |
| 180 | `AddJarsCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留原 JAR 路径列表；资源登记归命令宿主。 本轮静态核对，未编译或运行。 |
| 181 | `AddFilesCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留原文件路径列表；文件登记归命令宿主。 本轮静态核对，未编译或运行。 |
| 182 | `AddArchivesCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留原归档路径列表；归档登记归命令宿主。 本轮静态核对，未编译或运行。 |
| 183 | `ListFilesCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留文件资源筛选参数及命令输出属性。 本轮静态核对，未编译或运行。 |
| 184 | `ListJarsCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留 JAR 资源筛选参数及命令输出属性。 本轮静态核对，未编译或运行。 |
| 185 | `ListArchivesCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留归档资源筛选参数及命令输出属性。 本轮静态核对，未编译或运行。 |
| 186 | `SetCatalogCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。命令执行时通过活动 Session 的 Analyzer 获取现有 CatalogManager，原样交付 catalogName 并返回空结果。显式启用目录命令的原生会话已接通准入及结果校验。生产入口仍需提供可切换的目录管理器。 本轮静态核对，未编译或运行。 |
| 187 | `SetNamespaceCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。执行时将原命名空间分段交给活动 Session 的 CatalogManager 校验及切换，成功返回空结果。显式启用目录命令的原生会话已接通准入及结果校验。生产入口仍需提供可切换的目录管理器。 本轮静态核对，未编译或运行。 |
| 188 | `ShowCatalogsCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。执行时将可选 pattern 原样交给活动 Session 的 CatalogManager，再用现有 DuckDB 单列结果适配器返回目录名。显式启用目录命令的原生会话已接通准入及结果校验。基础 CatalogManager 已支持按 Spark 的备选分隔、星号展开及全名匹配流程筛选，正则部分使用 C++ ECMAScript 方言。生产入口仍需供应实际目录管理器。 本轮静态核对，未编译或运行。 |
| 189 | `ShowCurrentNamespaceCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。读取活动 Session 的 CatalogManager，使用既有标识符格式转义命名空间分段并通过 DuckDB 返回一行 catalog 与 namespace。显式启用目录命令的原生会话已接通准入及结果校验。生产入口仍需提供目录管理器。 本轮静态核对，未编译或运行。 |
| 190 | `UnsetNamespacePropertiesCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。命令从 ResolvedNamespace 获取原目录及命名空间，按原顺序生成 RemoveProperty 并调用一次 SupportsNamespaces.alter_namespace。缺少属性由目录按幂等删除处理。生产目录能力及原生入口准入仍待接入。 本轮静态核对，未编译或运行。 |
| 191 | `RefreshResource` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。命令将原路径交给活动 Session 的 CacheManager.recache_by_path，复用文件系统限定、文件索引刷新和缓存重建。共享缓存策略且提供 CacheManagerHost 时，原生会话已接通命令准入及同会话结果校验。生产入口仍需供应实际缓存宿主。 本轮静态核对，未编译或运行。 |
| 192 | `CreateDataSourceTableCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留 V1 catalog 表描述与 ignoreIfExists；这里只核已生成命令的物理分派，V1 表解析和 catalog 写入由命令及其宿主负责。 本轮静态核对，未编译或运行。 |
| 193 | `CreateDataSourceTableAsSelectCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留 V1 catalog 表描述、SaveMode、查询与输出列名。尽管包含查询字段，源角色为 RunnableCommand，查询规划由命令控制。 本轮静态核对，未编译或运行。 |
| 194 | `CreateHiveTableAsSelectCommand` | ExecutedCommandExec | BasicOperators 按固定 Spark RunnableCommand 分派，原命令和活动 Session 交给现有 PP。保留 Hive 表描述、查询、列名与 SaveMode。源角色为 RunnableCommand，建表和后续写入由命令及 Hive 宿主控制。 本轮静态核对，未编译或运行。 |
| 195 | `CreateDatabaseCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，Session catalog 的数据库名、属性和建库条件随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 196 | `DropDatabaseCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，数据库名以及 IF EXISTS 和 CASCADE 参数随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 197 | `AlterDatabasePropertiesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，数据库标识与原属性映射随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 198 | `AlterDatabaseSetLocationCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，数据库标识与原 location随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 199 | `DescribeDatabaseCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，库名、扩展选项与显式输出属性随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 200 | `AnalyzeTablesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，数据库与 noScan 条件随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 201 | `DropTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，原表标识与 IF EXISTS、临时表及 PURGE 标志随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 202 | `DropTempViewCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，临时视图标识随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 203 | `AlterTableSetPropertiesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、属性映射和视图选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 204 | `AlterTableUnsetPropertiesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、键集合和 IF EXISTS、视图选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 205 | `AlterTableChangeColumnCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、旧列名和新列定义随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 206 | `AlterTableSerDePropertiesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、SerDe 类和属性及可选分区限定随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 207 | `AlterTableAddPartitionCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、分区描述和 IF NOT EXISTS随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 208 | `AlterTableRenamePartitionCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识及原、新分区描述随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 209 | `AlterTableDropPartitionCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、分区描述和删除标志随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 210 | `RepairTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识以及增加或移除分区的控制标志随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 211 | `AlterTableSetLocationCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、可选分区及新路径随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 212 | `AnalyzeTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识与 noScan 选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 213 | `AnalyzePartitionCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、分区规格与 noScan 选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 214 | `AnalyzeColumnCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、列选择以及全列统计选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 215 | `CreateTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，该旧版命令的表描述和建表条件随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 216 | `CreateTableLikeCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，源、目标标识和新表存储及属性选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 217 | `AlterTableRenameCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，旧、新标识和视图选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 218 | `AlterTableAddColumnsCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识及新增列定义随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 219 | `LoadDataCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、输入路径、分区及覆盖选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 220 | `TruncateTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识与可选分区随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 221 | `RefreshTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，原始表标识随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 222 | `DescribeRelationJsonCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，原关系描述子树与命令选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 223 | `DescribeTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、分区规格、扩展选项和输出属性随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 224 | `DescribeColumnCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、列路径、扩展选项和输出属性随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 225 | `ShowTablesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，库名、名称模式与扩展选项随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 226 | `ShowTablePropertiesCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识、可选属性键和输出属性随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 227 | `ShowColumnsCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识及可选数据库限定随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 228 | `ShowPartitionsCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，表标识与可选分区过滤随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 229 | `ShowCreateTableCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，原表标识和命令输出随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 230 | `ShowCreateTableAsSerdeCommand` | ExecutedCommandExec | 固定 Spark BasicOperators 通过 RunnableCommand 交接原命令；本地同一分派传递活动 Session，原表标识和 SerDe DDL 输出随命令交给 PP。这里只核物理分派，目录操作由命令消费者负责。本轮静态核对，未编译或运行。 |
| 231 | `AlterViewSchemaBindingCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留视图标识及绑定模式；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 232 | `ShowViewsCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留数据库名、pattern 和输出属性；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 233 | `CreateSQLFunctionCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留函数描述及 IgnoreCachedData 角色；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 234 | `CreateFunctionCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留函数标识、类名与资源声明；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 235 | `DescribeFunctionCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留函数名、扩展选项及描述输出；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 236 | `DropFunctionCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留函数标识、临时选项及 IF EXISTS；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 237 | `ShowFunctionsCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留 pattern、作用域选项和输出属性；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 238 | `RefreshFunctionCommand` | ExecutedCommandExec | BasicOperators 交接原 RunnableCommand 与活动 Session，保留原函数标识；实际目录操作由命令负责。 本轮静态核对，未编译或运行。 |
| 239 | `CreateViewCommand` | ExecutedCommandExec | BasicOperators 接受已分析的 RunnableCommandRole，原命令与活动 Session 交给现有 PP；未分析命令会被拒绝。命令保留已保存的查询与临时函数引用。run 委派给当前 Session 的 ViewCommandHost，成功返回空命令结果；NativeReadSession 可保留显式供应的宿主，持久视图可委派给 MetadataViewCommandHost；生产入口仍须供应有权限的目录映射和解析作用域。未编译或运行。 |
| 240 | `AlterViewAsCommand` | ExecutedCommandExec | BasicOperators 接受已分析的 RunnableCommandRole，原命令与活动 Session 交给现有 PP；未分析命令会被拒绝。命令保留已保存的查询与临时函数引用。run 委派给当前 Session 的 ViewCommandHost，成功返回空命令结果；NativeReadSession 可保留显式供应的宿主，持久视图可委派给 MetadataViewCommandHost；生产入口仍须供应有权限的目录映射和解析作用域。未编译或运行。 |
| 241 | `CurrentNamespace` | ResolvedNamespace → 命令 PP | ResolveCatalogs 捕获活动 catalog 与当前 namespace，真实 ResolvedNamespace 随父命令继续分派。 本轮静态核对，未编译或运行。 |
| 242 | `UnresolvedNamespace` | ResolvedNamespace → 命令 PP | ResolveCatalogs 使用原名称段定位 catalog，支持且请求元数据时加载属性；父命令消费所得 ResolvedNamespace。 本轮静态核对，未编译或运行。 |
| 243 | `UnresolvedIdentifier` | ResolvedIdentifier → 命令 PP | ResolveCatalogs 保留目录与标识符归属，允许临时视图时保留其 FakeSystemCatalog 特殊路径。变量命令限定仍明确拒绝。 本轮静态核对，未编译或运行。 |
| 244 | `UnresolvedFunctionName` | ResolvedPersistentFunc / ResolvedNonPersistentFunc | ResolveFunctions 解析临时/非持久或 catalog 持久函数；只提供父命令输入，具体函数命令分派独立。 本轮静态核对，未编译或运行。 |
| 245 | `ResolvedPersistentFunc` | 父命令 → ExecutedCommandExec | ResolveFunctions 保留 FunctionCatalog、标识符与函数实例。已解析会话目录目标已有 DropFunction、RefreshFunction 和 DescribeFunction 分派；DescribeFunction 要求 V1 元数据。生产函数目录及命令执行仍未闭合。未编译或运行。 |
| 246 | `ResolvedNonPersistentFunc` | DescribeFunctionCommand → ExecutedCommandExec | ResolveFunctions 将内置或临时的标量函数和表值函数元数据包装为 V1Function。DescribeFunction 分派消费已解析描述；已有命令使用 ExpressionInfo 生成描述行。原生读取使用的 BoundSessionCatalog 已沿 SessionCatalog 查询既有虚拟运算符说明。配置注册表的会话可从未解析名称查找标量或表函数，已启用目录命令的原生会话优先查询既有 Catalyst 注册表及虚拟运算符，再从当前 DuckDB 会话的 [duckdb_functions](https://github.com/duckdb/duckdb/blob/v2.0.0/src/function/table/system/duckdb_functions.cpp#L638-L700) 读取系统函数重载、参数、返回类型和说明。此路径只提供描述信息，函数绑定仍由原有路径处理。未编译或运行。 |
| 247 | `ResolvedPersistentView` | 父命令 → ExecutedCommandExec | 现有 legacy_view_identifier 已接受单层命名空间的会话目录持久视图，并交给绑定模式及属性命令。生产 ResolveRelations 尚不能生成持久视图描述；ALTER VIEW AS 另缺分析期转换与命令消费。 未编译或运行。 |
| 248 | `ResolvedTempView` | 父命令 → ExecutedCommandExec | ResolveRelations 可生成临时视图描述，现有绑定模式及属性分派可提取至多一层命名空间的临时视图标识。DROP VIEW 使用 ResolveCatalogs 生成的 FakeSystemCatalog 标识；ALTER VIEW AS 仍缺分析期转换与命令消费。 未编译或运行。 |
| 249 | `TemporaryViewRelation` | 展开视图后交给子计划 PP | RelationResolution 的临时视图 lookup 将此元描述交给 SessionCatalog 取视图，再进入原有视图解析；元描述本身不作为扫描输入。 本轮静态核对，未编译或运行。 |
| 250 | `WriteToDataSourceV2` | WriteToDataSourceV2Exec | 采用固定 Spark DataSourceV2Strategy：保留 BatchWrite、原自定义指标和待规划查询；现有 PP 的缓存回调仅在有目标关系时级联失效。固定 Iceberg SparkWrite 的 BatchWrite 提交和 abort 仍归 writer。 本轮静态核对，未编译或运行。 |
| 251 | `CreateVariable` | CreateVariableExec | 按固定 Spark V2CommandStrategy 交接已解析标识、默认表达式与 replace。原生分析入口仍缺变量作用域限定。 本轮静态核对，未编译或运行。 |
| 252 | `DropVariable` | DropVariableExec | 按固定 Spark V2CommandStrategy 交接已解析变量标识的名称及 IF EXISTS。原生分析入口仍缺变量作用域限定。 本轮静态核对，未编译或运行。 |
| 253 | `SetVariable` | SetVariableExec | 交接按原顺序绑定的 VariableReference 和待规划查询；非变量目标不进入 PP。原生分析入口仍缺目标、列数与类型绑定。 本轮静态核对，未编译或运行。 |
| 254 | `UnresolvedProcedure` | ResolvedProcedure → 过程结果 PP | 阻塞。固定 Spark 4.0.1 ResolveProcedures 只处理 Call 的过程子节点，限定 catalog/identifier 后调用 loadProcedure，并保留参数和 execute 标志。本地 ProcedureCatalogDescription 只有元描述，无加载接口。最小扩展为目录提供可失败的加载接口，保留原始底层错误和限定过程名。待确认接口范围。 |
| 255 | `ResolvedProcedure` | Call → 过程结果 PP | 阻塞。固定 Spark BindProcedures 等参数已解析后根据参数名、类型和 NULL 属性绑定，验证只支持 IN 参数并重排列。本地 BoundProcedureDescription 只提供类型检查，缺实际 bind 与参数描述。需要单独确认从描述到可调用过程的合同。 |
| 256 | `Call` | 分析期产物 → 对应 PP | 阻塞。本地 Explain 已通过 stage_for_explain 禁止副作用，CALL 仍缺实际调用与结果固定入口。须先确定调用权限、分析期副作用归属和重入/失败约束，再由现有结果计划消费。未加入执行阶段或占位 PP。 |
| 257 | `UnresolvedTable` | ResolvedTable → 命令 PP | ResolveRelations 先拒绝同名临时视图，再用扩展后的标识符委派 catalog，保留 catalog/table/identifier 给父命令；缺表时保留未解析。SessionCatalog 提供持久视图元数据时，按实际视图标识拒绝表专用 DDL；生产 catalog provider 仍待装配。 本轮静态核对，未编译或运行。 |
| 258 | `UnresolvedView` | ResolvedTempView / ResolvedPersistentView → 父命令 PP | ResolveRelations 按固定 Spark 顺序优先查临时视图并遵守 allowTemp；目录查到普通表时给出视图类型错误。会话目录提供匹配的持久元数据时生成 ResolvedPersistentView；NativeReadSession 可供应独立授权的 LoadCurrentView 查询，类型化适配保留视图身份和旧位置。生产入口仍须装配读取授权，外部 catalog 仍拒绝 V1 视图查询。本轮静态核对，未编译或运行。 |
| 259 | `UnresolvedTableOrView` | ResolvedTable / ResolvedTempView / ResolvedPersistentView → 父命令 PP | ResolveRelations 优先查临时视图，按 allowTempView 拒绝或保留标识和元数据；其余优先检查会话目录的持久视图元数据，随后使用现有表查找。持久元数据 provider 和剩余父命令待接入。 本轮静态核对，未编译或运行。 |
| 260 | `UnresolvedDataSource` | 已解析数据源 LP → 对应扫描 PP | 阻塞。固定 Spark ResolveDataSource 先拒绝 Hive 文件 API 和非 legacy 模式下 path/paths 选项与位置参数并用，再按 provider 尝试可读 V2 表并回退 V1。本地 FixedSourceResolver 只接受已注册来源或托管表身份，不能消费原始 provider、路径、schema 与 options；直接把路径解释为表名会绕过来源绑定和授权。需先确认批量文件来源宿主及路径授权边界，再交接现有扫描 LP。 本轮静态核对，未编译或运行。 |
| 261 | `UpdateTable` | ReplaceData / WriteDelta → 对应 PP | BasicOperators 沿固定 Spark 明确拒绝未改写的 UpdateTable。ResolveReferences 分别从目标关系解析赋值键、赋值值和条件，复用赋值专用解析去除嵌套字段的顶层别名。ResolveRowLevelCommandAssignments 为支持行级改写的表对齐类型及可空性已满足的顶层赋值，未赋值列保留原值，重复目标列报错。RewriteUpdateTable 可将已对齐且 connector 提供整组替换能力的 UPDATE 改写为 ReplaceData，保留未匹配行和按规则更新的元数据列。含子查询的条件使用 UNION 合并命中行与 false/NULL 时保留的原行，两支共享操作表并去重读关系属性。支持行增量的 connector 走 WriteDelta。直接更新保留被修改的原行标识，拆分模式通过 Expand 为命中行生成 DELETE/REINSERT，并分别建立行、行标识及元数据投影。默认值、嵌套赋值、写入转换及生产 Iceberg provider 仍待接入。 本轮静态核对，未编译或运行。 |
| 262 | `MergeIntoTable` | AppendData 或 MergeRows + ReplaceData / WriteDelta → 对应 PP | BasicOperators 沿固定 Spark 明确拒绝未改写的 MergeIntoTable。DeduplicateRelations 在源子树无缺失引用时消除源与目标的重复 ExprId。ResolveReferences 按动作绑定目标键和源侧或目标侧表达式，展开 UPDATE SET * 和 INSERT *，保留跳过 schema 解析的目标。未解析的赋值列按该赋值实际作用域报告候选名称。现有 V2 策略接收已改写的 MergeRows 及写入节点；兼容的顶层 UPDATE 和具备全部目标列的 INSERT 按目标列顺序对齐，UPDATE 的未赋值列保留原值；已处理的动作拒绝重复赋值。任一动作需要默认值、嵌套赋值或写入转换时，整条 MERGE 保留待后续规则处理；已对齐且仅有一个 NOT MATCHED INSERT 的 V2 MERGE 使用源侧过滤、LeftAnti Join 与按位置 AppendData，沿普通追加写入策略规划。仅有多条 NOT MATCHED INSERT 时，在 LeftAnti Join 上按 SQL 顺序生成 MergeRows Keep 指令，再交给 AppendData。MergeRowsExec 已接入原生 RDD 和 Task111 片段，实际生产 Iceberg 写入仍待接通。支持整组重写且无需重复匹配检查时，已有 MERGE 改写构建外连接、顺序动作、未修改目标行的回写与 ReplaceData。无需重复匹配检查的增量分支按 connector 选择直接 UPDATE 或 DELETE/REINSERT，并通过原行 ID、数据和元数据投影接到 WriteDelta。需要重复匹配检查时，在目标侧的连接前 Project 生成分区内行 ID，禁止复制目标侧，并向 MergeRows 传递基数检查标记。Task112 从实际 Region 分区绑定 ID。生产 Iceberg 行级读写和端到端运行证据仍待接，见下方行增量提交与读取边界。 本轮静态核对，未编译或运行。 |
| 263 | `catalyst.analysis.SQLFunctionNode` | child 的 PP | FinishAnalysis 调用 EliminateSQLFunctionNode，移除函数体 wrapper，保留已生成的函数体子树；原生读入口仍不接收未降低 wrapper。 本轮静态核对，未编译或运行。 |
| 264 | `SQLTableFunction` | 展开后的查询 → 对应 PP | 阻塞。固定 Spark 4.0.1 ResolveSQLTableFunctions 使用函数保存的 SQLConf 与同一分析上下文重新分析函数体。SessionCatalog.makeSQLTableFunctionPlan 补参数默认值、转换并限定参数，在相关查询中保留外层引用，按输出位置转换并保留原 ExprId；只有能保持空输入聚合结果的情况才移除 lateral 关联。固定 SQLFunctionSuite 覆盖普通和 LATERAL 调用。本地已有 ParserInterface 与 SQLFunction.get_expression_and_query，生产 BoundSessionCatalog 仍拒绝表函数解析，Analyzer 未接入函数体解析和配置作用域，FinishAnalysis 明确拒绝残余节点。最小扩展是在现有 Resolution 批次注入受管的函数定义与查询解析宿主，复用现有 Project、LateralJoin 与 DuckDB 绑定；需要确认宿主范围。 本轮静态核对，未编译或运行。 |
| 265 | `catalyst.plans.logical.SQLFunctionNode` | child 的 PP | 固定 inventory 的另一 FQN 映射到同一个本地 SQLFunctionNode。FinishAnalysis 复用同一规则剥离 wrapper，由原子树选 PP。 本轮静态核对，未编译或运行。 |
| 266 | `IfElseStatement` | 选中分支的语句 PP | 阻塞。缺脚本解释器依序判断条件并执行选中的 CompoundBody。 本轮静态核对，未编译或运行。 |
| 267 | `WhileStatement` | 循环体语句 PP | 阻塞。缺脚本解释器在每次进入循环体前计算条件。 本轮静态核对，未编译或运行。 |
| 268 | `RepeatStatement` | 循环体语句 PP | 阻塞。缺脚本解释器执行循环体后判断终止条件。 本轮静态核对，未编译或运行。 |
| 269 | `LeaveStatement` | 无独立 PP | 阻塞。缺解释器内按标签退出作用域的控制转移。 本轮静态核对，未编译或运行。 |
| 270 | `IterateStatement` | 无独立 PP | 阻塞。缺解释器内按标签继续目标循环的控制转移。 本轮静态核对，未编译或运行。 |
| 271 | `SearchedCaseStatement` | 选中分支的语句 PP | 阻塞。缺解释器按顺序求值谓词并选择分支。 本轮静态核对，未编译或运行。 |
| 272 | `SimpleCaseStatement` | 选中分支的语句 PP | 阻塞。缺解释器绑定 CASE 操作数并选择匹配分支。 本轮静态核对，未编译或运行。 |
| 273 | `LoopStatement` | 循环体语句 PP | 阻塞。缺消费 LEAVE/ITERATE 和标签作用域的无限循环宿主。 本轮静态核对，未编译或运行。 |
| 274 | `ForStatement` | 输入查询和循环体的 PP | 阻塞。缺脚本解释器消费查询结果并绑定每轮变量作用域。 本轮静态核对，未编译或运行。 |
| 275 | `ErrorCondition` | 无独立 PP | 阻塞。缺解释器把条件声明登记到当前脚本作用域。 本轮静态核对，未编译或运行。 |
| 276 | `ExceptionHandler` | 处理体语句 PP | 阻塞。缺脚本异常匹配及 EXIT/CONTINUE 恢复控制。 本轮静态核对，未编译或运行。 |
| 277 | `ShowViews` | ShowViewsCommand → ExecutedCommandExec | 已解析形态在本地物理策略接线。按固定 Spark ResolveSessionCatalog 保留会话目录单层数据库约束、pattern 与原输出属性。现有 ShowViewsCommand 的执行宿主仍待接入。 未编译或运行。 |
| 278 | `RefreshFunction` | RefreshFunctionCommand → ExecutedCommandExec | 已解析且限定为 V1 会话目录的目标已按固定 Spark ResolveSessionCatalog 转换合同接入现有命令和 PP。本地转换在物理策略，保留已限定的数据库和函数名。 旧命令 run 仍缺生产函数宿主。未编译或运行。 |
| 279 | `DescribeFunction` | DescribeFunctionCommand → ExecutedCommandExec | 已解析的内置、临时和 V1 会话持久函数按固定 Spark ResolveSessionCatalog 合同将原 ExpressionInfo 和 extended 标志交给现有命令。已启用目录命令的原生 Analyzer 在解析目标后生成旧命令，分析阶段即声明 function_desc，独立物理策略沿同一转换处理已解析目标。外部目录与缺少 V1 元数据的目标明确拒绝。上游 DataSourceV2FunctionSuite 验证外部目录拒绝。命令已复用原生文本结果适配器，返回名称、可选类名、用途和扩展用途。现有 QueryExecution 使用分析阶段的 function_desc 发布结果，已启用目录命令的原生会话可按未限定名称读取 DuckDB 系统函数说明。生产命令入口的权限映射与持久函数目录仍待接入。未编译或运行。 |
| 280 | `CreateFunction` | CreateFunctionCommand → ExecutedCommandExec | 已解析且限定为 V1 会话目录的目标已按固定 Spark ResolveSessionCatalog 转换合同接入现有命令和 PP。本地转换在物理策略，保留类名、资源、IF NOT EXISTS 和 replace，使用原限定标识。 旧命令 run 仍缺生产函数宿主。未编译或运行。 |
| 281 | `CreateUserDefinedFunction` | CreateSQLFunctionCommand → ExecutedCommandExec | 按固定 Spark ResolveSessionCatalog，将已解析会话目录的持久函数交给现有工厂，保留 SQL 文本、参数、返回类型、语言和全部注册选项。本地在物理策略转换，命令 run 仍缺 SQL 函数注册宿主。未编译或运行。 |
| 282 | `DropFunction` | DropFunctionCommand → ExecutedCommandExec | 已解析且限定为 V1 会话目录的目标已按固定 Spark ResolveSessionCatalog 转换合同接入现有命令和 PP。本地转换在物理策略，保留原限定标识和 IF EXISTS；不存在时的 Noop 仍归分析规则。旧命令的临时函数路径已通过会话注册表执行，保护内置函数并保留 IF EXISTS。持久函数删除仍缺生产函数目录。未编译或运行。 |
| 283 | `AnalyzeTables` | AnalyzeTablesCommand → ExecutedCommandExec | 已解析的内置 V1 会话数据库接入现有命令，保留数据库名和 noScan。参照固定 Spark ResolveSessionCatalog 的 ResolvedV1Database；本地使用已有 catalog manager 配置。上游 CatalogExtension 形态与现有命令的统计宿主仍待接入。未编译或运行。 |
| 284 | `DropView` | DropTempViewCommand / DropTableCommand → ExecutedCommandExec | 已解析形态在本地物理策略接线。沿用固定 Spark ResolveSessionCatalog 的 FakeSystemCatalog 临时视图路径及 V1 持久视图路径，保留限定标识与 IF EXISTS，禁止 purge。两种命令的生产目录宿主仍待接入。 未编译或运行。 |
| 285 | `AlterViewAs` | AlterViewAsCommand → ExecutedCommandExec | 阻塞。固定 Spark ResolveSessionCatalog 先转换 ResolvedViewIdentifier 与原查询，HandleSpecialCommand 再保存已检查子树及临时函数引用。不能在 Planner 中补造已分析状态。ResolveViewCommands 已实现持久与临时视图转换；显式提供 ViewCommandHost 的 Session 会注册该规则，且只接纳限定的视图目标和通过原生读校验的定义查询；优化器继续校验定义查询，目录宿主可使用固定 Spark 的 View 依赖链和子查询循环检查，由实际持久视图标识判定；MetadataViewCommandHost 在执行时读取当前视图，检查循环引用后以读取到的视图 ID 和元数据位置提交替换。读取时机沿用 [Spark 4.0.1 AlterViewAsCommand.alterPermanentView](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/command/views.scala#L290-L312)，条件提交沿用 [Iceberg 1.10.0 BaseMetastoreViewCatalog.replace](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/view/BaseMetastoreViewCatalog.java#L206-L251)。[目录 RPC 夹具](../../modules/catalog/metastore/tests/metadata_runtime_test.cpp)断言过期的提交条件返回冲突并保留已发布版本。真实视图依赖解析与生产入口装配仍缺。普通原生读会话仍拒绝命令。固定 SQLViewTestSuite 覆盖递归引用和自动生成别名拒绝。 未编译或运行。 |
| 286 | `AlterViewSchemaBinding` | AlterViewSchemaBindingCommand → ExecutedCommandExec | 已解析视图沿固定 Spark ResolveSessionCatalog 的 ResolvedViewIdentifier 约束接入现有命令，保留 schema 绑定模式。持久视图识别已接到限定的会话目录。Iceberg 元数据构造器已支持只更新属性并保留当前定义版本。生产目录宿主仍需通过条件提交发布属性更新，并处理视图缓存。未编译或运行。 |
| 287 | `CreateView` | CreateViewCommand → ExecutedCommandExec | 阻塞。固定 Spark ResolveSessionCatalog 将会话目录目标、列名及注释、排序规则、属性、文本、查询、存在与替换标志以及绑定模式传给 PersistedView 旧命令，并拒绝外部目录。ResolveViewCommands 已实现该转换，保留待 HandleSpecialCommand 检查的查询，显式提供 ViewCommandHost 的 Session 会注册该扩展。有宿主的 Analyzer 接纳限定目录目标，并复用原生查询校验；普通读会话仍拒绝命令。优化器校验定义查询，并核对完成结果与执行命令的 Session 和来源。Planner 沿现有命令路径交给宿主，现有目录已具备[视图元数据位置的条件发布](../design/metadata.md#持久视图元数据发布)，MetadataViewCommandHost 已消费目录 RPC；生产入口仍须供应该宿主和授权映射，临时视图执行也待接入。Iceberg 1.10.0 ViewCatalog 的 loadView/buildView 是独立持久视图目录接口，不能替代会话临时视图和分析上下文。 未编译或运行。 |
| 288 | `SetViewProperties` | AlterTableSetPropertiesCommand → ExecutedCommandExec | 已解析视图沿固定 Spark ResolveSessionCatalog 的 ResolvedViewIdentifier 约束接入现有命令，保留原属性映射及 is_view。持久视图识别及现有命令的生产目录宿主仍待接入。未编译或运行。 |
| 289 | `UnsetViewProperties` | AlterTableUnsetPropertiesCommand → ExecutedCommandExec | 已解析视图沿固定 Spark ResolveSessionCatalog 的 ResolvedViewIdentifier 约束接入现有命令，保留原属性键、IF EXISTS 及 is_view。持久视图识别及现有命令的生产目录宿主仍待接入。未编译或运行。 |
| 290 | `execution.datasources.CreateTable` | V1/Hive 命令 → 对应 PP | 阻塞。固定 Spark 按 provider 及是否有查询生成 V1/Hive 创建命令，本地缺 DataSourceAnalysis/HiveAnalysis 的对应转换。此处为带 SaveMode 的旧版计划。 本轮静态核对，未编译或运行。 |
| 291 | `ResolvedNamespace` | 父命令 → namespace PP | DataSourceV2Strategy 从已解析描述交接 catalog、命名空间段与所需元数据，按父命令和 catalog 能力选 PP；该描述无独立策略。 本轮静态核对，未编译或运行。 |
| 292 | `ResolvedTable` | 父命令 → 表操作 PP | DataSourceV2Strategy 从已解析描述交接 catalog、identifier 和 table，按父命令及表能力选 PP；该描述无独立策略。 本轮静态核对，未编译或运行。 |
| 293 | `ResolvedIdentifier` | 父命令 → DDL PP | 作为 CreateTable、DropTable 等父命令输入，保留 catalog 和 identifier，DataSourceV2Strategy 据父命令选择具体 PP。 本轮静态核对，未编译或运行。 |

第 261、262 项整组重写边界。现有固定表写入入口从 `StatementPlan` 编译保留行查询，经 `TableOutput` 与原子提交回执执行单个 BIGINT 等值条件的 COW UPDATE。Catalyst 的 `V2Writes` 则从改写后的 `ReplaceData` 取得行与元数据投影并向同一个操作表请求 `WriteBuilder`。新增的固定源表适配器能接收授权入口提供的行级操作构造器，优化器与 RDD 对整组重写包装表仍按原表身份验证实际扫描。整组重写构造器验证实际扫描与原表快照一致，并交接该扫描持有的固定文件清单。V2Writes 确认优化后的计划已消除目标扫描时，仍交接原查询和固定目标身份，由写入端消费剩余输出，例如 MERGE 的插入行。通用替换提交仍需类型化写入意图与冲突范围。现有维护重写合同要求单输出文件且行数不变，COW UPDATE/DELETE 合同只接受 BIGINT 等值条件。生产入口尚未装配该适配器。[固定 Spark V2Writes](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/v2/V2Writes.scala#L95-L108)

第 261、262 项行增量提交与读取边界。现有写入合同已编码基础快照、schema ID、位置删除文件角色和所引用的数据路径，生产写入入口仍拒绝行增量请求。固定版 [Iceberg C++ RowDelta::Validate](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/update/row_delta.cc#L114-L158) 校验起始快照是否为祖先、被引用的数据文件是否仍有效，并按选项校验并发新增的数据文件和删除文件。UPDATE/MERGE 需要启用已删除数据文件和并发删除文件校验，两种隔离级别均适用。可串行化隔离还需要启用并发新增数据文件校验。此处只核对了上游 C++ 实现，未运行相关测试。

生产提交依赖同一快照的读取闭环。[元数据服务](../../modules/catalog/transaction/src/iceberg/service.cpp)拒绝含删除文件的文件任务，[Master 文件规划](../../modules/query/table_access/src/scan.cpp)拒绝删除 manifest，[Worker 文件输入](../../modules/query/native_fragment/include/lemo/native_planning/task.hpp)尚无数据文件与删除文件的关联。写入准备、Seal 和 Commit 的行增量分支已按源码接线，校验固定快照中的文件与行号，并将数据文件和删除文件分别交给 RowDelta。尚无绑定的扫描谓词，冲突校验使用 RowDelta 的全表默认过滤条件。Worker 当前的 TableOutput 与 ResultManifest 尚不能标注位置删除文件和所引用的数据路径，Master 因此无法把类型化文件交给 Seal。行增量回执还须区分物理文件记录数和逻辑受影响行数。例如一次 UPDATE 可同时产出一条位置删除记录和一条替换数据记录。读取与写入侧 Task 合同均待确认，生产入口仍拒绝行增量请求。

第 38–43 项复核：固定 Spark ResolveSessionCatalog 依赖带 V1Table 元数据的 ResolvedTable 才选择旧版命令。当前 TableCatalog 的 ResolvedTable 没有可证明该身份的 producer，仅根据 catalog 名称分派会把同一目录的 V2 表误交给 Hive/文件维护命令。已有旧版命令可以进 ExecutedCommandExec；最小扩展是让实际 V1 目录宿主在解析阶段提供 V1 表元数据，后续再按命令保留分区、统计及修复参数。确认接口范围前保持既有 V2 拒绝，Iceberg 快照/文件维护仍沿其现有元数据 owner。

生产 [PG DDL](../../modules/frontend/postgres/src/pg/ddl.c) 有独立的元数据控制入口。当前 [BoundCatalogManager](../../modules/query/integration/src/native_read_planning.cpp) 拒绝 catalog lookup 及 namespace mutation。接通已解析 LP→PP 后，生产命令的 catalog/provider 接线仍需独立核对。

已校验完整源码归档 SHA256
`62d6cf79217d2b08990210848c5f7aab8d3df9925bd2169547c3b2b67dc8404a`，
扫描全部 `src/main` Scala/Java 文件（3949 文件），按 Scala package/import 解析
LogicalPlan 继承关系，避免把同名表达式、sources.Filter 或流式 Offset 值对象误计为 LP。
识别 **313 个具体 class/object、52 个抽象 class/trait**；本次排除
**20 个 streaming 具体节点与 1 个专属 trait**，固定非 streaming
范围为 **293 个具体节点、51 个抽象组成**。截至 2026-12-03，清单内全部定义与实例/helper 合同已逐项完成源码翻译/核对及独立静态审查，无待翻译或待合同审查条目；179 个具体描述与 11 个抽象角色为新增翻译，114 个既有具体定义与 40 个抽象角色完成核对/必要补齐。C++/DuckDB 类型、受管身份/元描述、同步 adapter 及未支持 helper 的明确拒绝等适配逐项记录在清单及 owner，不承诺 JVM/Scala 字节格式或全部执行行为等价。

本目标遵守不编译、不运行测试的授权。**25 个具体节点、5 个抽象组成的源码增量仍未运行验证**；清单保留的 **268 个具体、46 个抽象**聚焦通过是历史证据，不是当前最终修改集合的编译/运行认证。PP/实际 provider/分析降低缺失时仍在对应准入边界抛异常，源码完成不等于全 SQL、完整 Analyzer/Optimizer 或完整分布式执行完成。

收尾只读核对范围和证据：共 365 个唯一 FQN，排除项仍为 20 个具体节点与 1 个专属 trait；344 个 included 条目的本地候选均存在。对应 72 份上游源文件中，65 份 SHA256 与固定索引一致，其余 7 份已与重新哈希的固定完整归档逐字节匹配。Range 的旧 pending 准入登记已沿实际 Analyzer/Optimizer Range 门禁、BasicOperators→RangeExec 和 native PP 分区资格核对为保留原有 qualified batch 路径；没有修改门禁或 PP。最后两个节点的逐项审查见 [LogicalRelation](spark-plan.md#logical-relation-source-contract) 与 [InsertIntoHadoopFsRelationCommand](spark-plan.md#insert-hadoop-lp-source-contract)。这些为静态清单/来源检查，不是测试或执行能力认证。

streaming 排除包含流式 relation/scan/write、micro-batch/continuous 宿主、watermark、
stateful groups、streaming explain 与 offset/memory 宿主；每项在清单具名标记。
LocalRelation、Deduplicate 等同时用于批处理的公共节点保留批处理合同，已有流式接口
不在本次扩展或删除。命令、写入、对象/Python/R、脚本、未解析中间节点及内部辅助 LP
只要不属于 streaming 均保留在清单中，不能因 PP 未完成自行从范围删去。

逐项状态分别维护：`definition_status`（定义）、`contract_status`（实例及辅助合同）、
`physical_admission`（规划准入）和 `verification_status`（验证）。
`same-name-candidate-unreviewed` 只表示找到候选定义，不证明命名空间/角色或契约对应；
不能将自动名称扫描更新为“1:1 完成”。每项需实读上游字段、父角色、children/output、
expressions/resolved、复制与替换、相等/hash/canonical、约束/行数以及 companion/helper，
记录采用的 C++/DuckDB 适配与未完成依赖，再补对应断言和独立审查。

以下为前序历史运行批次的证据说明，本次无重新编译或执行。历史聚焦验证选择 `catalyst_logical_plan`（节点实例合同）与
`catalyst_logical_descriptions`（[独立准入测试](../../modules/query/native_planning/tests/logical_descriptions_test.cpp)）。
后者直接调用真实 Analyzer/Optimizer Before/After 验证接口，保持 UT/owner/resource_1
及 30 秒超时，通过正式 runner 构建和执行；不调用完整查询构造器。文档/模块边界检查
单列，不把本批聚焦检查写成完整 Analyzer、完整 SQL ingress 或全部 LP 的验证。

既有 SQL ingress 宿主还有已确认的编译与链接缺口：不匹配的类型/Access/表达式/QueryResult
接口及缺括号，以及它拉入的 `bind_sample_controls` 实现在完整查询规划目标中、未由该宿主
链接。该宿主源码本轮原样保留。独立测试和既有 ColumnPruning 消费夹具为闭合现有符号依赖，PRIVATE 链接已有
lemo_native_query_analysis 及其诊断符号所需的 lemo_transport；这只改变测试组装，不改变产品模块依赖、迁移 Sample 实现或在准入
检查中调用完整查询构造器。旧宿主的完整 SQL 场景未在本轮验证，
不能由独立入口的结果推断其已修复或通过。新增描述的实例合同与真实准入拒绝已通过聚焦运行验证，清单分别保留对应报告路径。

PP 缺失时保留真实 LP 定义，构造、复制和树改写不伪造执行能力；在 LP 交给物理规划
之前明确拒绝未支持节点/组合，后续单独补 PP。当前 native read 已有 Analyzer/Optimizer
节点族准入；未经逐项核对，清单中的规划状态保持待核实。未解析中间节点须先经真正的
分析降低，不能仅为通过执行门禁把 `resolved` 改成 true；默认 planner 无候选仍明确失败。

### DataFrameDropColumns 与 InsertIntoDir 定义

首批新增 [DataFrameDropColumns](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/data_frame_drop_columns.hpp)
与 [InsertIntoDir](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/insert_into_dir.hpp)。
固定依据为 basicLogicalOperators.scala:255–267/764–780、cteOperators.scala:190–194；
实读 ResolveDataFrameDropColumns、DataFrameSuite 的缺列 drop 与 InsertSuite 的
SPARK-33294 未解析输入用例。用例仅作取证，未将其运行结果或分析/写入实现算入本次交付。

前者保持原 dropList/child、空 output、始终 unresolved、两种 child 行数上界及
DF_DROP_COLUMNS pattern；缺列可以保留未解析表达式。后者保持 isLocal/storage/provider/
child/overwrite（默认 true）、空 output/metadata、始终 unresolved 和真实 CTEInChildren。
storage 的六项声明值拆为安全 owned 字段，不保存 I/O 或执行对象；这不是新的 wire 格式。
两个节点的复制、表达式替换、字段身份/相等/hash 与 CTE 包装由既有 logical_plan 测试扩展；
native ingress 测试补 Analyzer/Optimizer Before/After 拒绝断言，不引入分析规则或 PP。
**当前源码经独立静态审查未发现可操作问题，实例合同与真实准入拒绝已通过聚焦运行验证**，不是 DataFrame drop 或目录写入已可运行。

### MultiResult 与 UnresolvedTranspose 定义

新增 [MultiResult](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/multi_result.hpp)
与 [UnresolvedTranspose](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_transpose.hpp)。
实际核读固定 MultiResult.scala:22–31、unresolved.scala:1148–1156 及 UnresolvedNode
基类；MultiResult 保全部有序 children，只公开最后一个 child 的原输出，空 children
给空输出，不从最后一个 child 推断所有 child 已 resolved；UnresolvedTranspose 保 indices/
child、UNRESOLVED_TRANSPOSE pattern 与始终 unresolved，不在节点构造执行转置。

实读 SparkStrategies.BasicOperators 的 MultiResult→MultiResultExec 消费；本地 PP/策略
尚未接通该节点，真实 native Analyzer 与 Optimizer Before/After 继续拒绝。
ProcedureSuite 的 multi-result procedure 案例只说明相关 CALL 消费仍有自己的限制，
不是直接验证 MultiResult 字段或执行的上游单测；本轮未发现直接点名
UnresolvedTranspose 的上游定义单测，不冒称上游测试已覆盖这些新断言。
既有 logical_plan 测试补空/多 child、最后输出身份、混合解析状态、复制和表达式替换；
ingress 测试补两节点的真实拒绝边界。**当前源码经独立静态审查未发现可操作问题，实例合同与真实准入拒绝已通过聚焦运行验证**。

### ALTER TABLE 属性描述

新增 [AlterTableCommand 与五个属性节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_alter_table_commands.hpp)：
CommentOnTable、SetTableLocation、SetTableProperties、UnsetTableProperties、AlterTableCollation。
实读固定 v2AlterTableCommands.scala:33–109/283–291、TableChange.java 的属性描述，
AstBuilder.visitComment，以及 DDLParserSuite 的 COMMENT/DEFAULT COLLATION 和
AlterTableTests 的属性增删案例；上游运行用例只作相关消费证据，未执行。

节点继承真实 UnaryCommand/AlterTableCommand，table 即 child；changes 仅构造已有
TableChange 元信息。SetTableLocation 保留 None 与 Some(emptyMap) 差异，在消费 changes
时拒绝任何 present partitionSpec；UnsetTableProperties 保 keys 的顺序/重复和 ifExists
字段，RemoveProperty 本身不承载 ifExists。SQL NULL comment 已由固定 AstBuilder 映射为
空串，本节点保空串值，不生成移除属性操作。C++ 使用 owned text/map/vector、PlanningFields
与既有 TableChange，Scala Map 不依赖迭代顺序，错误使用本地异常表达相同拒绝条件。

logical_plan 断言补 TableChange 内容、空值/重复/顺序、resolved/Command stats、完整
字段/子树复制及相等/hash；ingress 断言补 Analyzer/Optimizer Before/After 拒绝。
本地虽已有 AlterTableExec 定义，本次没有添加 LP→策略→目录执行接线，不能宣称支持
ALTER TABLE。列变更四项及 QualifiedColType/AlterColumnSpec 的本批描述见下节，执行接线仍未提供。**当前源码经独立静态审查未发现可操作问题，实例合同与真实准入拒绝已通过聚焦运行验证**。

### 未解析目录对象叶节点

新增 [UnresolvedTable/View/TableOrView/Procedure](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_catalog_relations.hpp)。
实际核读固定 v2ResolutionPlans.scala 的四个完整声明与 UnresolvedLeafNode 基类，
Analyzer.ResolveRelations 的 table/view/临时视图策略消费者，以及 DDLParserSuite 的
COMMENT、ALTER VIEW 与 DEFAULT COLLATION 构造用例；未运行上游用例。

保留 multipartIdentifier/nameParts 的字面分段、不按点拆分已有分段、不做名称查找；
commandName、allowTemp/allowTempView 与 suggestAlternative 分别保存，默认值只取固定源
明确提供者。始终 unresolved、空 output/children/expressions，Procedure 保独立
UNRESOLVED_PROCEDURE pattern。描述不替代实际目录解析，更不能成为表读、DDL 或 CALL。
新增断言覆盖各字段/默认值、复制与 tags、相等/hash、真实三阶段 LP 准入拒绝；
**当前源码经独立静态审查未发现可操作问题，实例合同与真实准入拒绝已通过聚焦运行验证**。

### 命名空间与目录控制命令描述

新增 [十个 UnaryCommand 定义](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_catalog_commands.hpp)：
CreateNamespace、DropNamespace、SetNamespaceProperties、SetNamespaceLocation、CommentOnNamespace、
SetCatalogAndNamespace、RefreshTable、RefreshFunction、DropTable、RenameTable。
实读固定 v2Commands.scala 各完整声明与 Command.scala；核对 DDLParserSuite 的 rename/
refresh/comment 用例，以及 CreateNamespaceParserSuite、DropNamespaceParserSuite、
AlterNamespaceSetPropertiesParserSuite、AlterNamespaceSetLocationParserSuite 的实际构造，
未执行上游测试。保留 child/name/namespace 对应、原字段与默认值（这十类额外参数均需
显式提供），不在描述中预先执行 IF EXISTS/CASCADE/PURGE、名称变换或目录修改。

Command 的空 output/producedAttributes、dummy stats、COMMAND pattern 与按 child 的
resolved 状态由真实父角色提供；复制与相等/hash 包含每个声明字段。owned properties/name
分段不引入 provider、会话句柄或副作用。断言覆盖字段、默认空注释、解析状态、输出/统计、
child 替换回环、tags、相等/hash 及真实 Analyzer/Optimizer Before/After 拒绝。
已有同名 PP 定义也不等于策略或目录后端已接通；本次保持 LP 准入门禁，不新增执行链。
**当前源码经独立静态审查未发现可操作问题，实例合同与真实准入拒绝已通过聚焦运行验证**。

### 其余基础目录控制命令描述

新增 [十二个 UnaryCommand 描述](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_control_commands.hpp)：
RecoverPartitions、LoadData、TruncateTable、DropView、RepairTable、SetViewProperties、
UnsetViewProperties、SetTableSerDeProperties、DropIndex、AnalyzeTable、AnalyzeTables、AnalyzeColumn。
实读固定 v2Commands.scala:1128–1158/1213–1228/1268–1272/1307–1323/1389–1420/1503–1511，
以及 DDLParserSuite 的 drop view、view properties、analyze、load data、drop index 构造用例；
未执行上游测试，未找到的直接节点单测不作覆盖声明。沿用真实 UnaryCommand 父角色，
保留 child/table/namespace 别名、所有声明字段且不增加源码未提供的默认参数。

AnalyzeColumn 在构造前校验 columnNames 的 Option presence 与 allColumns 恰有一个为真；
Some(empty vector) 合法。LoadData 与 SerDe 各 Option 保留 None/Some(empty) 差异；
AnalyzeTable 的分区值 None 与空字符串分别保存，UnsetViewProperties 不排序或去重。
所有名字、路径、SerDe 类名都只作描述值，不执行加载、文件操作、统计收集或目录变更。
实例测试覆盖这些合法/拒绝边界、复制与结构身份；三阶段真实 LP 准入继续拒绝全部新增节点。
新增描述已完成独立静态审查，实例合同与真实准入拒绝已通过聚焦运行验证，不表示这些 SQL 已能执行。

同轮核对 UnresolvedRelation 与 CatalogV2Implicits.MultipartIdentifierHelper.quoted，
确认空 multipartIdentifier 在本地 table_name 拒绝的行为符合固定源：隐式包装类构造函数
先拒绝空分段，不能只依据 quoted 内部的 mkString 推断为空串。保留原拒绝并补相应断言，
同时覆盖非空名称分段及反引号转义。其余 companion overload 与完整解析消费者仍待核对。

### SHOW 输出描述

新增 [五个 SHOW 命令](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_show_commands.hpp)：
ShowTablesExtended、ShowViews、ShowFunctions、ShowCreateTable、ShowColumns，以及固定源
ShowTablesUtils.getOutputAttrs 帮助方法。实读固定 v2Commands.scala 的完整声明与
ShowTablesUtils/各 companion 默认输出、Command.scala 和四个 ShowTables/ShowColumns/
ShowCreateTable/ShowFunctionsParserSuite，以及 DDLParserSuite 的 SHOW VIEWS 构造案例；
相关上游测试仅作取证，未执行。

默认输出保留原列名、顺序、非空性与每次构造的新 Attribute ExprId；Spark StringType/
BooleanType 分别适配既有 DuckDB VARCHAR/BOOLEAN，不新增本地数据计算。显式 output
保持原 Attribute 身份和任意调用方提供的输出形状，复制/表达式替换均保留其他字段；
属性替换不能变成非 Attribute 表达式。pattern 的 None/空串、ShowColumns 的可选 namespace
分段与 ShowFunctions 的两个 scope 标志分别保存；ShowCreateTable.asSerde 默认 false。

实例断言覆盖默认输出、显式输出、复制/hash/表达式替换及拒绝；真实 Analyzer 与
Optimizer Before/After 对五项继续拒绝，不新增 SHOW 执行消费者。新增描述已完成独立静态审查，实例合同与真实准入拒绝已通过聚焦运行验证。

### RelationTimeTravel 描述

生产接线边界：integration 的 BoundCatalogPlugin 只实现 CatalogPlugin，BoundCatalogManager 拒绝按名查找；TableCatalog 的默认版本/时间戳重载返回缺表，不能用当前表替代。metadata_read_scope 只对已绑定的 table ID、catalog revision、metadata URI、snapshot ID 及 schema 注册读版本。最小扩展应由现有元数据 owner 先按 Iceberg 的 snapshot ID/tag/branch 或时间查找选定快照，然后把完整固定来源交给现有读取范围，复用其身份检查和读事务生命周期。需要确认生产 catalog 装配及快照选择的授权，暂不改 adapter、协议或提交逻辑。

固定 Spark 4.0.1 的 Analyzer.ResolveRelations 将隐藏的 UnresolvedRelation 和版本规格交给关系解析。现有本地版本路径保留版本字符串（包括空字符串）的 catalog 解释权，查找失败时保留原 LP。版本结果只写已有的分版本关系缓存，避免无版本字段的单遍分析桥把同一输入句柄解析成错误版本。对照 Iceberg 1.10.0 SparkCatalog.loadTable 的 snapshot/tag/branch 查找，Planner 不解释版本字符串。静态参考 DataSourceV2SQLSuite 的版本快照选择及缺表案例，本轮未编译或运行。常量时间戳沿固定 Spark TimeTravelSpec.create 的 Cast/NULL 检查顺序，转换与时区验证复用查询 DuckDB 连接的已有 binder 和 evaluator。拒绝非有限时间戳。timestampAsOf 选项经会话注入的带时区 TRY_CAST 解析；没有注入时继续显式拒绝。时钟表达式在快照常量求值前重用 ComputeCurrentTime，经查询连接取得时间。实际生产 catalog 版本加载仍待接入。 RelationResolution 夹具增加自定义时区和键、版本冲突、无效值以及显式时间戳与选项共享缓存但保留独立 ExprId 的源码断言，未执行。

新增 [RelationTimeTravel](../../modules/query/catalyst/include/lemo/catalyst/analysis/relation_time_travel.hpp)。
实读固定 RelationTimeTravel.scala 完整声明、QueryPlan.expressions、TreeNode.clone，
Analyzer.ResolveRelations/ResolveSubquery 消费分支及 PlanParserSuite 的 as-of 构造案例；
未执行上游测试。relation 作为真正的 GC 图字段保存，但保留原 UnresolvedLeafNode 的
空 children/output、始终 unresolved 和 RELATION_TIME_TRAVEL pattern。时间戳可选表达式
参与表达式改写；隐藏 relation 不自动变成可遍历 child，也不继承其 tree pattern。

复制保留隐藏 relation 身份及 timestamp/version 字段，不在节点构造新增只能二选一、
时间戳无列引用、时区求值或快照查找等解析/消费者规则。图引用使用已有 Member/PlanningFields
并校验空句柄；这属于本地 GC 安全的结构输入合同。实例断言覆盖隐藏字段、Option、
克隆/hash/表达式改写，真实 Analyzer/Optimizer Before/After 继续拒绝。没有新增时光查询
执行或元数据服务能力；新增描述已完成独立静态审查，实例合同与真实准入拒绝已通过聚焦运行验证。

### PlanWithUnresolvedIdentifier 描述

按固定 Spark 4.0.1 ResolveIdentifierClause 注册计划级分析规则，安排在参数绑定之后；按 AnalysisSuite 的 alias/RuntimeReplaceable 场景先 prepareForEval 再 trimAliases，使用已有 DuckDB 常量求值以及会话注入的 multipart parser。非折叠、非字符串和 NULL 分别拒绝；错误保留原表达式及其 origin。生成子树重跑已有早期 Analyzer 批次后用正常分析和物理策略。原生 Analyzer 通过 DuckDB parser 取得限定名分段，接受 DuckDB 标识符语法并拒绝别名与其他表达式。原生读取入口校验已解析的常量和子树，builder 产物须在进入早期批次前通过同一准入。PG 生产入口的 LP producer 和表达式级 IDENTIFIER 仍独立。未编译或运行。

新增 [PlanWithUnresolvedIdentifier](../../modules/query/catalyst/include/lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp)。
实读固定 unresolved.scala 的完整声明及辅助构造、ResolveIdentifierClause 的正常/拒绝
消费顺序、AnalysisSuite 的 IDENTIFIER alias/RuntimeReplaceable 案例，并沿本地
UnresolvedPlanNode、PlanningClosure/FieldCodec 与可变 children 节点核对现有所有权合同。
上游规则与测试仅作取证，未新增或运行完整 IDENTIFIER 分析流程。

保留 identifierExpr、有序 children、planBuilder、始终 unresolved 与
UNRESOLVED_IDENTIFIER pattern；辅助构造提供空 children，并将 identifier-only builder
适配为双参回调。回调及捕获使用现有有类型、可追踪 PlanningClosure，不存任意原生闭包；
复制/表达式替换保留同一函数身份，独立回调实例仍不同。诊断仅展示回调占位信息，
不是回调序列化协议。构造不求值名称或运行回调；折叠、类型、NULL、名称分段解析和
分析规则的后续执行仍由实际消费者负责，当前准入明确拒绝该节点。

断言覆盖真实回调传参/捕获、两种构造、不同构造 child 数量、克隆/表达式替换、函数
身份/hash 和三阶段规划拒绝。with_new_children 与固定 Spark 一样只接受同数量替换，
数量变化明确拒绝；不把构造参数为序列误解成树改写可以改变 arity。
新增描述已完成独立静态审查，实例合同与真实准入拒绝已通过聚焦运行验证。

### 函数、变量命令及目录关系描述增量

新增 [DescribeFunction/CreateFunction/CreateUserDefinedFunction](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_function_commands.hpp)、
[SetVariable](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/set_variable.hpp)，以及
[UnresolvedCatalogRelation/TemporaryViewRelation/ResolvedPersistentView/ResolvedTempView](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp)。
此八项及此前 42 项均已完成独立静态审查，实例合同与真实准入拒绝已通过聚焦运行验证。

实际核读固定 v2Commands.scala 的四个完整声明、RoutineLanguage.scala 与 functionResources.scala、
DDLParserSuite 的 DESCRIBE/CREATE FUNCTION 及 CreateSQLFunctionParserSuite 的实际字段构造，
AstBuilder.visitSetVariableImpl 的两条构造路径；未找到直接构造 SetVariable 的上游 Scala 单测，
不冒称该上游定义断言已存在。SQL UDF 字段无额外默认值或互斥约束，None/空串/Some(false)
分别保存；既有 RoutineLanguage::SQL 对应上游唯一的 LanguageSQL，原生无效枚举值在准备期拒绝。
FunctionResource 继续保留既有 UTF-16 单元表示，含重复项与未配对 surrogate，不在描述里加载
类或资源；className 字段的 C++ getter 使用 function_class_name，避免覆盖树节点运行时类名接口。
诊断 JSON 按代码单元转义，不是新增资源执行协议。SetVariable 只持有 targetVariables
表达式与 sourceQuery child，不做赋值、查询或名称解析。

目录关系依据 interface.scala:1055–1074、v2ResolutionPlans.scala 的完整定义与
LeafNodeWithoutStats、Analyzer.lookupTableOrView 消费，以及 AnalysisTest 的临时视图元数据构造；
MetadataResolverSuite 仅作为相关关系解析案例，不当作上述四个构造合同的直接单测。
UnresolvedCatalogRelation 在构造检查 database 的 Option presence，空字符串仍算 present；
TemporaryViewRelation 的可选 plan 不成为 children/expressions，且必须 resolved 并有
VIEW_STORING_ANALYZED_PLAN 属性键，键值不作布尔解释。两者仍始终 unresolved；
ResolvedPersistentView/ResolvedTempView 只公开空输出和原 dummy stats，不能当作查询 View 或 scan。

CatalogTable、Identifier 与 options 复用既有 native qualification：保留完整声明值并复制固定
Identifier 值实现，CatalogPlugin 则保留真正的 GC 图引用和对象身份，不用目录名称替代身份。
Identifier.cpp 的现有工厂、展示、相等/hash 实现编译归属更正到 plans（analysis 仍已公开依赖 plans），
匹配既有模块合同与固定 Spark sql/api 值接口归属；实现和 API 未改，不让 LP 为值类型反向链接 analysis。
诊断文本标识元数据对象，完整 CatalogTable 仍由类型化 getter/复制/相等/hash 合同持有；
不新增通用元数据 wire 格式或 Java/Scala 运行依赖。断言覆盖上述正常/拒绝、Option、资源字符串、
隐藏计划和字段复制，独立准入入口覆盖 50 个节点、150 项检查，已通过聚焦运行验证。

## 标准 SQL 的逐算子补全

PG adapter 与 LP 的完整两层映射、节点筛选及逐项缺口统一维护在[规划内核的两层对账](planning-kernel.md#bound-pg-lp-coverage)，不另建第二份节点状态表。本范围止于 adapter 与永久 LP；已有 PP 可复用，缺少 PP 的组合在下游准入处明确拒绝，不以此缩减合法 LP。本节只描述 PG 接线；全量非 streaming LP 的翻译范围与状态归上节。

纳入范围的 LP 实例合同以逐项 1:1 翻译固定 Spark 4.0.1 为目标；类型、函数、转换及局部计算语义由 DuckDB 提供，PG 已绑定表示经 adapter 适配。字段/children/expressions/output、resolved、复制/替换、规范化、约束及行数分别核对，保留差异须有依据。实例合同与 companion 帮助方法分开记账；例如 Project 的 `matchSchema` 用于 Dataset schema 协调，不能因未找到此方法就推断 SELECT 投影节点缺失，也不能把 Spark ANSI store assignment 政策直接当作 DuckDB 语义。

Project/Filter 既有静态核对覆盖固定实现、LogicalPlanSuite 中 false Filter 行数上界、ConstraintPropagationSuite 的 Filter/Project 约束及 ColumnPruningSuite 的列裁剪组合。上游实现副本已与固定提交逐字节核对；本地已读实例输出、resolved、复制、约束、canonicalize 和 `Builder::build_block` 的 WHERE/HAVING/Project 构造。完整相关测试及 PG 表达式域尚未核完，不能由这些静态核对声明整项完成。这些静态记录不代表这些节点描述的编译或运行结果。

## 固定模块与当前状态

底稿统一为 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。实际核读固定归档的 LogicalPlan.scala、AnalysisHelper.scala、AnalysisHelperSuite.scala，读取 LogicalPlanSuite 中 transform、streaming、maxRows 与惰性表达式集合场景；同时核对被组合的统计和约束接口。未读完整的实现与未迁测试不能算作已完成。

| 上游组成 | 当前 C++ 状态 | 继续实施的依赖 |
|---|---|---|
| `AnalysisHelper.scala`：AnalysisHelper 与 companion object | [analysis_helper.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/analysis_helper.hpp)、[作用域实现](../../modules/query/catalyst/src/plans/logical/analysis_helper.cpp)已移植分析标记、resolve 系列、误用保护及 clone 合同 | 已在正式 LogicalPlan 中组合；实际 Analyzer/CheckAnalysis 消费尚未接通 |
| `expressions/subquery.scala`：SubqueryExpression 抽象 | [subquery_expression.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/subquery_expression.hpp)已有 plan/outerAttrs/exprId/joinCond/hint、children/references/resolved、withNew* 和 hasSubquery/hasCorrelatedSubquery 合同 | 完整 ResolveSubquery 与具体 List/Exists/Lateral 节点及真实分析规则仍待移植；HintInfo 值对象见下文 |
| `joinTypes.scala` | [join_types.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/join_types.hpp)及[实现](../../modules/query/catalyst/src/plans/join_types.cpp)已有完整类型家族、描述解析与合法性校验 | 由正式 Join/Lateral/AsOf 节点及分析/物理规划规则消费，不能直接作为当前 runtime Join 类型替代 |
| `hints.scala` 的值对象与回调 | [hints.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/hints.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/hints.cpp)已有 HintInfo/JoinHint、策略和错误回调合同 | UnresolvedHint/ResolvedHint 与 EliminateResolvedHint 已接入；完整 ResolveHints、Optimizer 批次及物理策略消费仍待移植 |
| `LogicalPlan.scala` 主类 | [logical_plan.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan.hpp)、[实现](../../modules/query/catalyst/src/plans/logical/logical_plan.cpp)已组合真实计划家族及主类的解析、元信息输出、resolved/streaming、maxRows、sameOutput 和诊断合同 | 默认生产入口未切换；完整节点、生产分析/优化接线及物理交接尚未完成 |
| `Statistics.scala` 与 EstimationUtils 的计数缩放/输出映射/行宽估算 | [statistics.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp) 与[实现](../../modules/query/catalyst/src/plans/logical/statistics.cpp)已有原始字段、未知/零区分及任意精度计数；详见[统计基础](#statistics-foundation) | Catalog 转换、HistogramSerializer 及其余 EstimationUtils 仍未迁移 |
| `statsEstimation/LogicalPlanStats.scala` | [logical_plan_stats.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp)已有 CBO/仅字节访客选择、首次配置缓存及普通孩子递归失效合同 | 源码 default 访客、OneRowRelation、Filter 仅字节和折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except 及 Distinct/Union 仅字节估算已接入；[Filter CBO](#filter-estimation)已接入；[Project/聚合及行数边界估算](#unary-statistics)已接入；[Sample 比例统计](#sample-statistics)已接入，其余具名估算仍未移植，独立夹具的缓存证据不证明完整估算能力 |
| `LogicalPlanDistinctKeys.scala` / `DistinctKeyVisitor.scala` | [惰性组成](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_distinct_keys.hpp)与访客的两个[内部辅助函数](../../modules/query/catalyst/src/plans/logical/distinct_key_helpers.cpp)已迁移，详见[唯一键基础](#distinct-key-foundation) | Project/Filter、行数边界节点及 [Join](#join-statistics) 已接入唯一键分派；其余节点/完整规则尚未接入 |
| `QueryPlanConstraints.scala`：QueryPlanConstraints / ConstraintHelper | [query_plan_constraints.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/query_plan_constraints.hpp)、[实现](../../modules/query/catalyst/src/plans/logical/query_plan_constraints.cpp)已迁移惰性组成、等式替换、非空推导及输出过滤，见[约束合同](#query-plan-constraints) | 当前类型适配仅为原生整数域提供等式替换证明；正式节点 validConstraints、Analyzer/Optimizer 消费及其余类型域仍待接通 |
| `LogicalPlan.scala` 的 LeafNode/UnaryNode/BinaryNode、ExposesMetadataColumns；`basicLogicalOperators.scala` 的 OneRowRelation | 已使用固定 arity 组合正式 LP，迁入叶输出产生、默认统计拒绝、单子约束/别名辅助与元信息冲突处理，以及真实零参数叶 OneRowRelation | OrderPreservingUnaryNode 已接通别名排序；[LogicalQueryStage抽象及execution统计桥](spark-aqe.md)已接入独立合同，生产分析/优化/AQE接线仍未完成；不能以 resolved 代替这些验收 |
| `LogicalPlanVisitor.scala` 完整接口 | [logical_plan_visitor.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_visitor.hpp)保留全部 23 个节点分派及 default；[实现](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)已接入三个访客的原 default 分支 | Project/Filter/GlobalLimit/LocalLimit/Offset/Tail/Sort/Aggregate/Intersect/Except/Distinct 的唯一键分支已接入；Filter 仅字节、折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except 及 Distinct/Union 仅字节统计及 [Join 字节/唯一键分支](#join-statistics)已接入，其他具名统计及唯一键分支仍报未支持；不把它们降成统一 default 或空值 |

永久 LogicalPlan 已按原继承/组合职责使用 QueryPlan、AnalysisHelper、LogicalPlanStats、LogicalPlanDistinctKeys 和 QueryPlanConstraints。AnalysisHelper 的 C++ self-type 用计划家族模板表达，测试夹具可以实例化它；这不是另一套 LP 模型，不替代旧临时 LP，也不会让生产入口先消费缺少组成合同的框架。

当前 Filter/Project/SubqueryAlias 通过 NodeFactory 显式接收当前 Access，private prepare 先形成原 children vector、捕获 Origin、校验原 Unary children，再按原次序检查 condition/投影字段；private GCArgs 仅保存已准备的原生值与 Member。AnalysisHelper/LogicalPlan/Unary/OrderPreserving/AliasAware 的 noexcept 父链只消费这些字段，不在 GC 构造期间查询孩子或分配。Ptr/公开图 getter 使用当前帧 Borrow/view，真实持久字段与缓存用 PlanningFields/Member，未保留 shared 图桥。copy_with_children 仍保原 at(0) 失败，以及 child 身份改变时清除 empty-to-null 排序证明；clone/tag/canonical 继续作用于真实节点。这些节点已由[显式 Spark 读入口](../../modules/query/integration/src/native_read_planning.cpp)的限定查询域消费；旧 prepared 记录只证明对应历史制品，当前家族及生产组合的验证仍须核对匹配报告，不能从节点结构推导完整 LP 或整图验收。

## AnalysisHelper 的分析状态合同

`resolved` 表示表达式和关系绑定状态，`analyzed` 表示已经经过分析及验证，两者互不替代。生产流程只有 CheckAnalysis 在验收后调用 `set_analyzed`。标记先作用于当前节点，再递归普通 children，已标记节点停止递归；子查询不是普通孩子，需由分析流程分别处理，不能因外层标记而自动宣称子查询验收通过。

resolveOperators/resolveExpressions 及方向/pruning 变体跳过已 analyzed 子树。条件过滤与已知纯规则 ineffective 剪枝保留；未知规则不缓存。前序结构相等替换继续使用原根，后序保留规则实际返回的节点；改写和复制保持 Origin 与 tags 的上游时序。普通构造复制的分析标记默认为 false，未动的已分析子树保留原引用。clone 则显式保留原标记，包括“根未分析、部分孩子已分析”的情况。

`resolve_operators_up_with_new_output` 把 analyzed 作为 skip 条件，把 resolved 作为能否读取输出的条件；映射传递仍使用 [QueryPlan 的完整合同](catalyst-query-plan.md)，不另造输出身份逻辑。重写子查询外部引用时保留必要的 transform 许可。

## 作用域与覆盖点

源 AnalysisHelper companion 的 inAnalyzer 与 resolveOperatorDepth 分别映射为两个线程局部深度计数。RAII scope 在正常返回、嵌套和异常时恢复，允许分析规则递归触发另一轮分析。测试模式是进程级配置，对应上游 Utils.isTesting；测试夹具初始化它，不能把它当成查询语义开关或随查询并发切换。

只有在 testing、inAnalyzer>0 且 resolveOperatorDepth=0 时，普通 transformDown/Up 与 transformAllExpressions 的受控入口抛错，提示使用 resolve API。resolve 或显式 allowInvokingTransformsInAnalyzer 的作用域内可以执行必要的普通改写；生产模式不额外开启此测试断言。由 TreeNode/QueryPlan 基类引用调用也必须到达覆盖点，因此 clone、上下行 pruning、全表达式改写、新输出改写和外部引用更新保持上游对应的虚分派。

带子查询的分析 resolve 仅匹配 **SubqueryExpression**，不是所有 PlanExpression。SubqueryExpression 的 children 为 outerAttrs ++ joinCond，references 只来自 outerAttrs，resolved 同时要求孩子和内部计划已解析；joinCond 不会因此被错误归入外部引用。hint 使用可空、不可变的 HintInfo 引用表达 Option；实际值对象已移植，具体子查询与提示规则消费尚待接入。

SubqueryExpression 的 `has_subquery` / `has_correlated_subquery` 保持 companion 的普通表达式遍历：相关性由 outerAttrs 是否非空决定，joinCond 自身不建立相关性，但其中的子表达式仍参与搜索；不进入内部 plan，不凭传播出的 TreePattern 把普通 PlanExpression 当作 SubqueryExpression。`hasInOrCorrelatedExistsSubquery` 依赖尚未移植的 ListQuery/Exists，仍未实现。

[sub_expr_utils.hpp](../../modules/query/catalyst/include/lemo/catalyst/expressions/sub_expr_utils.hpp)移植 SubExprUtils 的 containsOuter、表达式/序列/计划 stripOuterReferences、wrapOuterReference 和 hasOuterReferences。表达式改写采用既有 transform，计划 strip 使用 OUTER_REFERENCE 剪枝；OuterReference 是叶，包装不会进入已有包装再次包裹。计划检查和改写仅走普通 children 及其表达式，不自动打开嵌套计划；子查询暴露的 outerAttrs/joinCond 仍是表达式孩子。C++ 返回 Expression::Ptr，避免原 Scala 泛型向下转换对根节点类型的假定；计划重写保留原计划族 Ptr。这些 helper 不执行计算，不选择分布、Gather 或 Task 数。

本增量实际核读固定 subquery.scala 的 companion 与上述 SubExprUtils 方法、basicLogicalOperators.scala 的 Filter 消费，以及 ResolveSubquerySuite 的 SPARK-36028、嵌套 lateral 和结构字段外部引用场景。`catalyst_analysis_helper` 以已有测试派生类验证普通包装、joinCond 区别、内部计划隔离、外部引用剥离/包装、序列顺序及重复、不可变性与无改写身份；没有运行上游 JVM suite。当前[ResolveSubquery](catalyst-rules.md#resolve-subquery)、具体[Scalar/List/Exists/Lateral 描述](#optimized-integrity)及[outer引用提取](catalyst-rules.md#resolve-subquery)、[相关性事实](catalyst-rules.md#subquery-correlation)已有；完整ValidateSubqueryExpression/CheckAnalysis及Filter物理执行不由本节组件证明完成。


<a id="statistics-foundation"></a>
## Statistics 值对象与估算辅助

已核读固定 Spark 的完整 Statistics.scala、EstimationUtils 的 updateStat/getOutputMap/getSizePerRow、LogicalPlanStats、BasicStatsPlanVisitor 与 BasicStatsEstimationSuite 的基础统计和缓存配置场景；SizeInBytesOnlyStatsPlanVisitor 与 LogicalPlanVisitor 已核读全文。当前迁移 Statistics/ColumnStat/Histogram/HistogramBin 值对象、updateCountStats、上述三项辅助函数、[getOutputSize](#unary-statistics)及诊断文本；统计缓存组成见下一节；LocalRelation 的原生类型宽度适配见下节；其他具名节点估算、完整 CBO 或 AQE 统计消费仍未闭合。

- `size_in_bytes`、可选 `row_count`、列 distinct/null 计数采用任意精度 BigInt；未知字段用 optional，定义为零不能视作未知。DUMMY 保持 Long.MaxValue 字节和未知行数。
- `min/max` 使用 DuckDB Value，包含其原生 LogicalType；相等比较保留类型和 NULL 区别。长度是可选 64 位值，Catalog 统计版本保持固定上游版本 2。Catalog 字符串/持久化适配尚未实现，不能直接宣称兼容 Spark metastore。
- 更新先选择 updatedColumnStat 或旧对象，再仅更新 distinct/null；行数减少且旧/新计数均已知、新计数大于 1 才缩放，分子使用**旧计数**。保留 Spark 中间 BigDecimal 的上下文舍入，而不是擅自改为精确有理数的最终 ceil。
- 额外核对 Spark pom 指定 Scala 2.13.16 的 [BigDecimal.scala](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/math/BigDecimal.scala)：BigInt 构造精度为 max(34, 左操作数十进制位数)，乘法与除法各按该精度 HALF_EVEN，然后 Spark CEILING 到整数。C++ 的私有整数辅助实现这一语言原语适配，不定义 SQL decimal 运算。诊断 rowCount 则是 Spark 明确指定的三位 HALF_UP。
- 输出统计按 AttributeMap 的完整 ExprId 查找，只保留已知输出列，并使用当前输出 Attribute 代表；Histogram 深比较 bins。C++ hash 保证相等对象相同 hash，不承诺 JVM 的数字 hash 值或持久化格式。

任意精度后端采用[固定 Boost 头文件](../../third_party/boost/README.md)；SQL 值、函数与类型仍由 DuckDB 提供。当前剩余范围仍含 toCatalogColumnStat、LZ4 HistogramSerializer 等目录/序列化边界；getAliasStats/getSizePerRow/getOutputSize 已有真实实现，并由 ProjectEstimation 与 size-only 访客消费，相关估算器见下文当前分节。不能将基础值对象测试扩大成统计全链路完成，也不能用占位实现宣称剩余项已迁。

[statistics_test.cpp](../../modules/query/catalyst/tests/statistics_test.cpp) 经 runner `catalyst_statistics` 验证大于 128 位的计数、未知/零、更新保留、0/1/未知不缩放、中间舍入先于 ceil、类型化边界、输出身份、Histogram 比较和诊断文本。它不是 BasicStatsEstimationSuite 全量移植；尚未运行 Spark JVM oracle、实际 LP 访客、SQL 或运行时统计链路。

<a id="statistics-cache"></a>
## LogicalPlanStats 缓存组成

[logical_plan_stats.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp) 直接对应固定上游 LogicalPlanStats.scala 的完整 trait。CRTP 表达 self: LogicalPlan，与 QueryPlan/AnalysisHelper 一致。`stats` 可由节点覆盖；`invalidate_stats_cache` 为 final，当前缓存是实际字段 tuple 中的 optional StatisticsStored；诊断后缀通过只读 cached_statistics 恢复本帧值，不因打印触发估算。StatisticsStored 的 attribute_stats 持真实 AttributeMapStored 图边，native 计数/列统计经过明确资格归一化。

C++ 通过 `StatisticsOptions` 显式传入调用时查询配置快照，与已有 RuleExecutor 的配置适配一致。缓存为空时按 `cbo_enabled` 选择 BasicStatsPlanVisitor 或 SizeInBytesOnlyStatsPlanVisitor；缓存非空时忽略新的选项。配置变更本身不触发重算，必须显式失效，不能悄悄变成按配置分别缓存。访客失败时当前节点仍为空；此前已计算的孩子缓存保持。返回 Statistics 值副本符合本模块值对象的 C++ 表达，调用方修改副本不能改写缓存。

失效先清当前节点，再递归所有普通 children，包括共享子树；不进入表达式所持的子查询计划，不计算新统计、不去重并改变遍历，也不把未知值改成零。保持 Spark 该可变缓存本身无并发同步的合同，不能把它当作同一计划上并发估算/失效的线程安全服务。

正式 LogicalPlan 的两个生产访客已提供 specialization 并使用完整访客接口，当前实现源码 default、下文 Filter 仅字节及 [CBO 估算](#filter-estimation)、折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except、Distinct/Union 仅字节及 [Join 字节分支](#join-statistics)；其他具名统计分支仍明确报未移植。其余具体估算器仍待接入，不提供临时空实现或将具名节点统一估算。测试 [logical_plan_stats_test.cpp](../../modules/query/catalyst/tests/logical_plan_stats_test.cpp) 通过 `catalyst_logical_plan_stats` 注册，使用测试计划及访客特化，验证首次配置/双向切换、缓存命中不遍历、普通孩子递归失效、共享孩子、异常重试、已成功孩子保留、子查询边界及 stats 覆盖的虚分派。它只证明缓存 trait；正式 LogicalPlan 及 default 访客的证据见下节，不能计作完整 BasicStatsPlanVisitor 已实现。

完整 SizeInBytesOnlyStatsPlanVisitor 的已核读依赖包括：UnaryNode 按行宽比例估算、全局无分组 Aggregate 单行、Global/LocalLimit 与 Offset/Tail 的差异、半/反 Join 及唯一键大小分支、Sample 比例、Union 求和、Repartition/Sort 透传及 [WithCTE 主查询透传](#cte-operators)。其余分支按这些节点和原始估算合同接入，不以一个“通用估算”覆盖这些分支。

<a id="distinct-key-foundation"></a>
## LogicalPlanDistinctKeys 与访客辅助

已核读固定 LogicalPlanDistinctKeys.scala、DistinctKeyVisitor.scala 及完整 DistinctKeyVisitorSuite.scala，并核对 SQLConf 中 `spark.sql.optimizer.propagateDistinctKeys.enabled` 默认 true。当前迁移惰性组成与访客私有的 addDistinctKey/projectDistinctKeys；全节点访客尚未实现；正式 LogicalPlan 的 specialization 当前实现源码 default、Project/Filter/行数边界及 [Join 分支](#join-statistics)，不能将夹具特化登记为其他节点的生产唯一性推导。

`DistinctKeys` 是以 ExpressionSet 语义相等/哈希为键的集合，不另用显示列名或输出位置作身份。空集合表示没有已知唯一键，包含一个空 ExpressionSet 则表示空键已唯一（全局聚合等最多一行的情况）。加入新键时，已有子集使新键冗余；否则删除现有超集再加入新键，空键因此支配任何非空键。这是上游最小集合维护机制，不遍历枚举所有可能的唯一列组合。

投影先构造输出 Attribute 的 ExpressionSet，再将确定性 Alias 按 child.canonicalized 建表。对每个已知键递归重写匹配表达式为别名 Attribute，保留改写后仍为输出子集的键，同时保留仍能直接输出的原键。丢失复合键中的一列不能继续证明唯一。相同表达式存在多个别名时保持上游 toMap 的最后一个代表，未扩展其源码 TODO；不凭非确定性 Alias 或同名异 ExprId 的列建立证明。两个私有函数通过 detail 边界供后续正式访客复用，没有增加第二套规划策略。

惰性组成使用 `std::call_once` 对应 Scala lazy val：首次成功读取捕获 `DistinctKeyOptions` 快照；关闭时返回空集合且不调用访客，之后改选项不会重算。失败不发布结果，下一次可以重试；并发读取共享一次成功计算。它没有统计缓存那样的失效 API，不能因 CBO 统计失效而擅自重置唯一键事实。配置通过显式快照适配，不引入进程全局 SQLConf。

[distinct_keys_test.cpp](../../modules/query/catalyst/tests/distinct_keys_test.cpp) 经 runner `catalyst_distinct_keys` 验证空键/无信息、最小集合、顺序无关哈希、复合键裁剪、原键/别名键并存、部分/重复别名、确定性表达式、同名异身份、非确定性拒绝、开关惰性、异常重试与 16 线程单次发布。对应上游 Aggregate/Project 测试中的集合行为；该集合用例未执行真实 Aggregate/Join 或 Spark JVM suite；正式 Project 分支另见下节。

剩余按 DistinctKeyVisitor 原分支接入：其他集合算子的键构造，半/反 Join 和匹配唯一等值键的内/外 Join，Sample 的有无放回区别，以及 Repartition/Window 的传播；[WithCTE](#cte-operators) 已按源接入主查询唯一键传播。禁止先用统一透传或全部空集合代替这些合同。

<a id="join-type-descriptors"></a>
## Join 类型描述

已核读固定 joinTypes.scala 全文和 JoinTypesTest.scala 全部测试，以及 DataFrameAsOfJoinSuite 的不支持方向错误场景。[join_types.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/join_types.hpp)保持 JoinType/InnerLike 的家族关系，C++ 构造权限与 final 类限制派生范围；Inner/Cross、外连接、LeftSemi/LeftAnti/LeftSingle、ExistenceJoin/NaturalJoin/UsingJoin 均为独立描述类型，不合并为会丢失字段的 enum。无负载 case object 的解析结果使用共享单例，结构相等和哈希不依赖调用者是否直接构造了同类描述。

- InnerLike 仅含 Inner/Cross，explicitCartesian 分别为 false/true。LeftSingle 保留内部类型，不加入用户类型解析器。
- ExistenceJoin 携带原生 Attribute，按其结构相等比较，保留完整身份；它只用于后期优化/物理规划，不支持生成 SQL。LeftExistence 提取 LeftSemi/LeftAnti/ExistenceJoin，LeftSemiOrAnti 仅提取前两者，均返回原对象。
- NaturalJoin 只允许 Inner/LeftOuter/RightOuter/FullOuter；UsingJoin 另允许 LeftSemi/LeftAnti/Cross。包装类型的嵌套不自动解包放行，usingColumns 保持顺序、重复、原名及空列表，不在描述层提前解析或去重。
- 普通 Join 和 Lateral 的描述字符串按上游做大小写与全部下划线规范化，不去空白。支持 token 为 ASCII，C++ 不依赖进程 locale。Lateral 仅允许 Inner/LeftOuter/Cross，拒绝时使用自己的较窄支持列表。
- AsOf 的 Forward/Backward/Nearest 为无负载的封闭值，只规范大小写，不去下划线或空白；这里只定义方向，不实现 AsOf 计算和 tolerance/匹配规则。

JoinTypeAnalysisError 是 AnalysisException 的 C++ 异常传输适配，保留 `UNSUPPORTED_JOIN_TYPE`/`0A000` 和 `AS_OF_JOIN.UNSUPPORTED_DIRECTION`/`42604`、原输入及顺序固定的 supported 参数，尚未接通前端错误交付。构造前置条件使用 invalid_argument，ExistenceJoin 的 SQL 生成拒绝使用 logic_error；未移植整个 Spark 异常格式化设施。C++ hash 只承诺结构相等的一致性，不承诺 JVM hash 数字或跨进程持久格式。Attribute 的诊断文字沿现有 C++ 树格式，SQL 标签保持上游原文。

[join_types_test.cpp](../../modules/query/catalyst/tests/join_types_test.cpp) 经 `catalyst_join_types` 覆盖 JoinTypesTest 的全部描述别名/错误场景，并补充大小写/下划线/空白、层级与 explicitCartesian、Natural/Using 许可及拒绝、列序与重复、Existence 字段/提取器/SQL 拒绝、Lateral 支持边界和 AsOf 错误参数。未运行 Spark JVM suite，未证明任何 Join 节点分析、SQL 执行、策略选择或分布式 Join 能力。

<a id="join-hints"></a>
## Join 提示值对象与合并

已核读固定 hints.scala 全文、ResolveHintsSuite 的别名/作用域测试、JoinHintSuite 的 hint merge/nested hint 与相关告警测试；Join 类型的实现范围见[Join 描述](#join-type-descriptors)。当前完成 HintInfo、JoinHint、七种 JoinStrategyHint、四种用户策略的集合、HintErrorHandler 五种回调及 AggregateHint/WindowHint/SortHint 抽象标记。UnresolvedHint/ResolvedHint 已随下文提示节点接入；ResolveHints 的匹配/分析和物理策略仍未接入。

Spark 的策略 case object 无负载，C++ 使用封闭值类型保存身份，保留 displayName、hintAliases 与 strategies 的职责；四种用户策略为 BROADCAST、SHUFFLE_MERGE、SHUFFLE_HASH、SHUFFLE_REPLICATE_NL，三个内部提示没有用户别名，也不加入用户集合。别名原文及大小写保持上游，识别/大小写规范化归分析规则。本类型不提前选择实际 Join 算法。

`HintInfo.merge` 在双方策略均存在且不同时先调用 `hint_overridden(other)`，再保留当前对象策略；当前未定义才采用 other。相同策略不回调，回调异常直接传播，两个输入不修改。这不同于物理规划阶段 Join 两侧的 BROADCAST/MERGE/HASH/REPLICATE 优先级，不能在 merge 中偷换成优先级比较。

JoinHint 的左右 Option 独立，NONE 两侧均不存在；`Some(HintInfo(None))` 仍是存在的提示，不能折叠成 NONE。字符串保留左右顺序和源格式。HintErrorHandler 为显式抽象回调，不在值对象内固定“忽略/告警/报错”策略。原 Seq[Any] 仅以 std::any 适配诊断参数，不是 SQL 值或行传输格式。

[hints_test.cpp](../../modules/query/catalyst/tests/hints_test.cpp) 通过 `catalyst_hints` 验证用户/内部策略和别名、合并优先方向、回调对象与异常、输入保留、Option 存在性及诊断。`catalyst_analysis_helper` 补充实际 HintInfo 在 SubqueryExpression 测试派生类中的存取/替换，保持 plan/exprId/outerAttrs/joinCond；表达式库继续仅前置声明 HintInfo，不反向依赖计划库。未运行 Spark JVM JoinHintSuite，没有提示解析、范围匹配、规则消除、具体子查询规范化或物理策略选择的生产证明。

## 验证与剩余接入

[analysis_helper_test.cpp](../../modules/query/catalyst/tests/analysis_helper_test.cpp) 通过 runner 的 `catalyst_analysis_helper` 注册。它使用生产 AnalysisHelper/SubqueryExpression 与测试计划族，覆盖 AnalysisHelperSuite 的普通/方向 resolve、完整和部分 analyzed 跳过、表达式递归、分析期 transform 拒绝及 resolve/显式许可，并补充：

- analyzed 与 resolved 区分、普通改写标记重置、全部及部分 clone 标记继承、标记不跨入子查询。
- 基类引用不能绕过分析断言；作用域异常恢复、嵌套深度及线程隔离；测试模式在各线程一致。
- Origin/tags、条件与 known/unknown RuleId 剪枝、空规则结果拒绝。
- 输出改写跳过已分析子树、未解析输出不强读、子查询 outerAttrs/joinCond 区分、只进入 SubqueryExpression、已分析子查询跳过和外部引用更新许可。

没有执行 Spark JVM suite，没有 SQL/PG、统计/CBO、约束推导、完整 CheckAnalysis 或 Task 运行证明。早期小型 LP 原型已退役，不计为本模块的实现或验证。下一步继续补齐其余节点及真实 Analyzer/CheckAnalysis 消费，不能用分析标记或接口测试通过宣布整个模块已完成。

<a id="query-plan-constraints"></a>
## QueryPlanConstraints 与 ConstraintHelper

已核读固定 QueryPlanConstraints.scala 全文，以及 ConstraintPropagationSuite 的推导、Cast、非确定性、非空和开关场景；InferFiltersFromConstraintsSuite 的 Cast 高/低类型方向用例也已核对。本节维护该 trait/helper；正式 Project/Filter/Join 的接入见各自节点小节，InferFiltersFromConstraints 规则及完整生产分析链路仍未接通。比较描述和原生事实归[表达式模块](catalyst-expressions.md#binaryoperator-与比较表达式)。

constraints 是独立惰性值，开启时依次合并 validConstraints、inferAdditionalConstraints(valid)、constructIsNotNullConstraints(valid,output)，最后仅保留非空引用、属于 outputSet 且 deterministic 的表达式。两个推导 helper 都以原 valid 集合作输入，不把前一步新条件投入下一步，也不在 helper 内建立另一个 fixed point。可关闭配置默认 true 来自固定 SQLConf；C++ 接收查询快照，首次成功读取决定缓存。关闭时不计算 validConstraints；后续改选项不重算。

Scala 的 validConstraints lazy val 也有自己的发布/重试状态。C++ 以受保护的惰性 accessor 加 `compute_valid_constraints` 覆盖点实现：若 valid 已成功而后续 constraints 计算失败，重试继续使用已有 valid；若 valid 自己失败，下次重新计算。两个缓存不提供统计式的失效 API；输出和表达式不可变，重写生成新节点时取得新缓存。规划图迁移分支中，首次读取及发布由单owner executor串行访问，两个缓存分别以受管字段保存实际表达式；外部并发调用通过显式Root在owner内借用，不跨线程携带Borrow。返回ExpressionSet的owner局部视图不泄漏可变缓存。主分支尚未合入全图迁移时仍保原call_once版本。

等式替换先排除 IsNotNull。Attribute = Attribute 双向替换；Cast(Attribute) = Attribute 或其反向书写，仅将未转换的那个 Attribute 替换为 Cast 表达式，不生成逆向 cast。每个等式的候选先去掉自身及同一对孩子的 EqualNullSafe，避免产生无用自反条件而破坏 Once 幂等性；使用当前等式的原生类型事实构造等价元描述。替换采用 semanticEquals 的普通下行表达式改写，最终去掉输入中已有的条件。后端未证明 substitution_safe 的域不触发该步骤；当前原生整数已接入，collation 字符串和浮点有实际反例，不能把未知域当作通用值身份。

非空推导对 IsNotNull 根扫描其 child，否则扫描整个条件。Attribute 直接产生对应 IsNotNull；纯 GetStructField/GetArrayStructFields 链保留最外层 ExtractValue，而不擅自强化为父对象非空；其他 nullIntolerant 节点递归孩子。普通 GetArrayItem 不属于 extract-only 链。随后加入 output 的已证明非 nullable 属性，最后减去原约束。EqualNullSafe、双层 IsNotNull 不产生错误的 child 非空证明；Cast 的 nullIntolerant 事实来自原生绑定，UNION 等特殊 NULL 处理不照抄 Spark 的 blanket true。

`catalyst_constraints` 使用测试计划夹具组合实际 trait，验证双向/单向/单轮推导、NULL-safe 自反排除、嵌套字段与数组索引、常量/输出范围/非确定性过滤、开关首次缓存、两层失败重试和并发发布；推导出的条件进入永久表达式编译，在含 NULL/重复/不匹配输入的真实原生批次上验证对所有源条件选中行成立。夹具不是正式 LogicalPlan 或 SQL Filter/Join 节点；其他节点的 validConstraints、跨类型域证明及实际优化规则仍待移植，不以本组通过代替整个约束传播能力完成。

原constraints注册夹具已迁移真实NodeFactory/Trace：输出、valid集合及两层缓存均在同一owner图内，错误计数与fail开关保原行为。原12线程并发检查通过同一Root向owner派发，每次仅返回bool/整数，仍要求12次成功且compute一次；不把串行owner访问声称为并行规划。原36处check、4处rejects与全部字符串预期保持；未改产品约束推导；首轮三目标编译通过，但Constraints/InSet链接失败，基础AnalysisException适配误归高层analysis实现库，已按原expressions owner拆回，Extended计划附件仍留analysis；无反向依赖或异常身份合同变化。首轮零测试执行；collector91eb600f9的约束/模式及错误合同六项记录六项构建及实际执行均通过，包含原生等价、12线程owner派发、两层失败重试、原异常类型/cause/计划身份及模块边界。新独立审查未执行，不扩大为完整约束传播/默认生产验收。

<a id="logical-plan-main"></a>
## 正式 LogicalPlan 主类与节点形状

已核读固定 LogicalPlan.scala 主类、三种形状、UnaryNode 别名辅助和 ExposesMetadataColumns，以及 LogicalPlanSuite 的普通改写、streaming、惰性表达式与 maxRows 场景。主类复用此前移植的组成，形成实际 `TreeNode<LogicalPlan>` 家族，不依赖已退役的小型 LP 原型；当前仍没有生产消费者。

resolved 是惰性的全部普通 expressions 已解析且全部普通 children 已解析；analyzed 继续由 AnalysisHelper 独立维护。resolved 不检查游离引用或聚合合法性，不能替代尚未完整迁入的 LogicalPlanIntegrity/CheckAnalysis。状态前缀先检查 unresolved（`'`），然后保留 QueryPlan 的非法输入标记（`!`），无祖先标记且普通孩子传播 streaming 时才显示 `~`。streaming 只保留源计划元信息，不增加流计算支持；表达式所持子查询不是普通孩子。

maxRows 默认未知，maxRowsPerPartition 默认调用实际节点的 maxRows；不将行数上界统一透传给所有 unary 节点。refresh 依普通 children 顺序调用，不去重共享孩子，不进入子查询，也不自动重置统计/约束等其他缓存；具体数据源刷新归各叶。sameOutput 按长度、顺序和 Attribute.semanticEquals 比较，而不是列名。诊断后缀只显示已缓存统计，不为打印执行估算。

四个 AttributeSeq 惰性快照分开维护 child 普通/metadata 与自身 output 普通/metadata。普通输出用 fromNormalOutput 解除元信息限定访问；metadata 输出保留限制。resolve/resolveChildren 先查普通输出，无候选才查 metadata；普通歧义直接传播。resolveQuoted 使用已迁入的反引号名称拆分，resolveSchema 只按名称解析 AttributeReference 并用请求字段 metadata 覆盖，未变为 schema 类型校验器。getMetadataAttributeByName 按逻辑名查 metadataOutput ++ output 的第一个候选，保留指定 resolver 参数方向；未找到时 distinct 逻辑名、最多五个建议以及 UNRESOLVED_COLUMN 的 42703 条件按源码交付。嵌套 schema 和缺失字段保留原 legacy 条件/参数；完整异常类别、Origin/PG 排版仍未迁移。

LeafNode 产生 outputSet，未覆盖 computeStats 的叶按源条件明确拒绝。UnaryNode 默认传播孩子 constraints；getAllValidConstraints 保留 literal Alias 的 NULL-safe 等式，以及确定性 Alias 的原约束、重写约束和表达式等式。这里不在 plans 库私下绑定引擎：C++ 显式传入类型化 NULL-safe EqualityFactory，工厂须返回已原生绑定且保持原操作数的描述；计划库依赖方向仍仅为 expressions。BinaryNode 只保留左右形状。ExposesMetadataColumns 在 output 已含元信息列时优先返回它们，否则按 resolver 对普通输出名逐次加下划线避冲突，或在禁止改名时抑制冲突；不额外消除 metadata 候选之间的重名，保留源码边界。 通用多态识别由ExposesMetadataColumnsBase提供，模板仍保留原节点族；输入传播消费见[AddMetadataColumns](catalyst-rules.md#add-metadata-columns)。

OneRowRelation 来自固定 basicLogicalOperators.scala：空 output、maxRows=1、computeStats 字节=1 且 rowCount 未知；没有从 maxRows 额外发明统计或唯一键。C++ 显式复制不依赖 Scala 反射，仍经通用 make_copy 保留 tags，clone 保留分析标记。PLAN_ID_TAG / IS_METADATA_COL 仅迁入标签身份，未接 Spark Connect。

## LogicalPlanVisitor 与当前默认分支

实际核读固定 LogicalPlanVisitor.scala 全文和三个访客的原 default 路径。C++ 以类型化双分派替代 Scala match，保留同一组 23 个具名 case 和 default；每次 visit 有独立结果槽，递归不会覆盖外层结果；未选 case 或多次选 case 明确拒绝。具名节点以后覆盖 dispatch 选择其对应 case，不能走通用估算来掩盖分支遗漏。

当前仅迁入这些源码默认策略：统计叶调用 computeStats；其他未知节点的 sizeInBytes 为正孩子字节的乘积，BasicStats 在孩子行数全已知时取正行数的乘积，否则未知，SizeInBytesOnly 不传播行数。按源码保留零值过滤，不擅改为另一个估算器。调用时的 CBO 快照仍传给孩子，访问 SizeInBytesOnly 的 fallback 不因 CBO=true 而携带行数。DistinctKeyVisitor.default 返回无已知键，不从 maxRows 或普通孩子猜测唯一性。Filter 的仅字节估算/未知行数 CBO 回退、折叠 INTEGER 的 LocalLimit、Sort、Repartition/RepartitionByExpression/RebalancePartitions、Intersect/Except 及 Distinct/Union 仅字节统计已接入，[Pivot 的两个 default 统计及默认唯一键分支](#pivot-node)也已接入；其余具名统计分支仍报未移植；唯一键除 Project/Filter/GlobalLimit/LocalLimit/Offset/Tail/Sort/Aggregate/Intersect/Except/Distinct/Union/Repartition/RepartitionByExpression/RebalancePartitions/Pivot 外的分支也未接通；它们的声明及错误不能登记为分支移植完成。AliasAware/OrderPreserving 已随 Project 接通；[LogicalQueryStage及统计交接](spark-aqe.md)已有独立实现；其AQE事件/重优化与其余完整性/生产PP组合仍待接通。

[catalyst_logical_plan](../../modules/query/catalyst/tests/logical_plan_test.cpp) 验证正式类组合、真实 OneRowRelation、零参数复制/tags/analysis、普通改写与 Analyzer 保护、resolved/非法/streaming 前缀、子查询及 refresh 边界、maxRows 未知和 sameOutput 顺序；解析验证普通/metadata 优先级、逻辑名/物理名、已合并输出、限定访问、引用名称、schema metadata 和错误；另验证默认估算、首次缓存/失效、suffix 无求值、副本/零值语义、约束传播、原生绑定 Alias 等式和无效工厂拒绝。该测试中的数据源、单/双子节点是夹具；正式 Project 另由 catalyst_project 覆盖。该组未运行具名访客分支、完整 SQL/PG/分布式或恢复路径，不以该组通过宣布完整 LogicalPlan 模块或规划框架完成。

<a id="project-alias-ordering"></a>
## Project 与别名排序投影

已核读固定 basicLogicalOperators.scala 的 Project 类、LogicalPlan.scala 的 OrderPreservingUnaryNode、AliasAwareOutputExpression.scala 全文，以及 ProjectedOrderingAndPartitioningSuite 的 SPARK-42049 多别名/多引用、0/1/2/5 候选限制和 SPARK-46609 爆炸限制场景；同时核对 ProjectEstimation 与 EstimationUtils 的依赖边界。当前迁移 [Project](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及其[实现](../../modules/query/catalyst/src/plans/logical/basic_logical_operators.cpp)、OrderPreservingUnaryNode 和[别名投影组成](../../modules/query/catalyst/include/lemo/catalyst/plans/alias_aware_output_expression.hpp)。没有继续扩展旧原型 LP。

Project/SubqueryAlias 当前的 managed 构造、字段和验证状态见本页开头；原 source→Project prepared 快照的语义证据保留为历史来源：source2 记录与ingress 补验记录，不作为本批 GC/Member 的运行证明。实际 native parser 与默认优化器消费者须在整图构造闭包中同步切换，不能由局部工厂改动宣称生产入口已经通过。AliasAware 共享组成将别名索引存为真实 Member map，惰性替代序列通过 PlanningClosure 的明确 Stored captures 保存 map/output set，并由 PlanningSequence 保留原 replay 与候选限制；没有将惰性候选计算改成 eager。

Project 保留 projectList/child 字段、输出身份、两个 maxRows 上界、PROJECT pattern、metadata 隐藏输出标签和 immutable copy。resolved 在普通表达式/孩子解析后排除当前表达式作用域内的 Aggregate/Generator/Window；Aggregate 使用正式 AggregateExpression 类型识别，Generator 同样检查真实类型；Window 同样检查真实 WindowExpression 类型；不能用混入子查询计划的 subtree bits 误拒绝外层 Project。canonicalization 只在列数/顺序不变且仅改名/ExprId 的情况下剥掉自身；显式 metadata（包括显式空 metadata）、qualifier 或不可继承键阻止 Alias 分支的剥离。其他情况沿 QueryPlan 的规范化。Project companion 的 [matchSchema/reconcile/reorderFields 源算法](#project-schema-source-contract)已具备 C++ 递归描述；flat 等类型和缺失 nullable 字段可直接构造，复杂重排/cast 缺少生产 AST/ANSI provider 时明确拒绝。普通投影执行能力不能外推为完整 schema 对齐执行能力。

validConstraints 消费查询级 ConstraintOptions.null_safe_equality 服务，通过原 UnaryNode 算法生成原生已绑定的别名等式；callback 在计算时同步使用，计划缓存只保留描述，不保存连接或函数指针。未提供服务时，确需生成别名等式的访问明确拒绝并允许重试；关闭约束传播不调用服务。Project 的 typed DistinctKeyVisitor 已接通原 projectDistinctKeys，保留输出裁剪及确定性别名规则。[ProjectEstimation及常量Alias统计](#project-aggregate-estimation)与[getSizePerRow/getOutputSize及native宽度适配](#unary-statistics)已有真实visitor消费者；缺失原生求值/类型资格时明确拒绝，完整配置环境与默认生产安装仍未闭合，不以限定估算器冒充完整CBO或用JVM大小常数代替native宽度。

AliasAwareOutputExpression 反序收集 Alias（后声明者优先），再在桶未满时加入直接输出 Attribute；每个桶按 SQLConf 固定 candidate limit（默认 100）截断。源码允许零/负数，仍保留空 alias 桶，不擅改成参数错误或无别名。projectExpression 经原 multiTransformDown 惰性枚举；映射非叶表达式时保留原表达式替代，遇到无法映射且非输出的 Attribute 剪枝。C++ lazy closure 拥有不可变 alias map/outputSet 快照，可在原计划对象销毁后继续消费，不保留悬空 this。

AliasAwareQueryOutputOrdering 按每个 SortOrder 的 primary ++ sameOrderExpressions 枚举投影，canonical 去重后取候选上限，保留方向与显式 NULL 顺序；第一个无法保留的排序键截断整个后缀。无 Alias 时只过滤引用不属于当前输出的孩子，仍保留等价键、重复与同一前缀规则。OrderPreservingUnaryNode 默认使用孩子 output 与 outputOrdering，Project 覆盖 outputExpressions 为 projectList。这是排序保证投影，不迁入物理排序或分区执行。

**必要后端适配：** Spark 的 strip 钩子会剥 Empty2Null。固定 DuckDB 下，原值按 ASC NULLS LAST 排序后再把空串转 NULL，可得到 NULL 在非空值之前的序列，因此不能无条件发布原顺序保证。钩子和原算法保留，但 AliasProjectionOptions.empty_to_null_ordering_compatible 默认 false；只有调用方证明具体排序域兼容时才允许剥离；孩子引用或表达式改写后清除旧证明，不能将旧排序域证明复用到新计划。未知域保留原计算描述，最多减少优化机会，不退成单 task。测试保留真实原生反例及已兼容域的钩子路径；该布尔快照不是已完成的全类型排序证明或 PG 公开开关。

[catalyst_project](../../modules/engine/duckdb/tests/project_test.cpp) 使用正式 Project 验证输出/复制/边界、纯改名剥离及 metadata 保护、内部子查询作用域、生成器拒绝、查询级约束绑定和首次失败重试、真实唯一键访客；验证多别名优先级、0/1/2/5/负候选限制、等价键、排序前缀、惰性笛卡尔积和计划销毁后的 lazy 生命周期。原生 Empty2Null 的值/NULL、字节空串、变长输入单次求值及排序反例也在同组执行。数据源是夹具，尚无正式 Scan、Project/Filter 物理实现或完整 Task lowering；未执行 Spark JVM、PG 或分布式排序/分区验收。


## Filter 逻辑节点

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)的 Filter 直接移植固定 basicLogicalOperators.scala：持有 condition/child，继承 OrderPreservingUnaryNode 与 PredicateHelper，输出字段身份来自孩子；只有精确 Boolean FALSE Literal 把 maxRows/maxRowsPerPartition 变为 0，NULL、可折叠 FALSE 表达式与整数 0 不扩大此特例。源类不在 resolved 中验证条件 Boolean，这由尚待移植的 CheckAnalysis 拥有；不能把描述已解析写成 SQL 条件已通过分析。

validConstraints 取孩子 constraints 与拆分后的 conjuncts 并集，排除包含相关子查询的整个 conjunct，再经公共 QueryPlanConstraints 的确定性/引用范围验收。Or 中包含相关子查询时不会只保留 Or 的另一半。DistinctKeyVisitor 的真实 Filter 分支透传孩子唯一键，保持传播开关的惰性快照；依据实际核读的 DistinctKeyVisitor.scala 与 DistinctKeyVisitorSuite 的 Filter 场景。Filter 统计已接入固定 SizeInBytesOnlyStatsPlanVisitor.visitUnaryNode 的规则：Filter.output 与 child.output 相同，输入/输出行宽比例精确为 1，因而只保留孩子字节数，零字节修正为 1；新建 Statistics 清除行数、列统计和运行时标志。这里采用源码公式的精确约简，不用 DuckDB TupleDataLayout 的固定槽位或 JVM UTF8String 常数替代可变数据宽度。BasicStatsPlanVisitor 在孩子行数未知时，按 FilterEstimation 返回 None 后的原 fallback 使用同一规则；孩子行数已知时，已接入[FilterEstimation 主估算器](#filter-estimation)的选择率与列统计更新。

[catalyst_filter](../../modules/engine/duckdb/tests/filter_test.cpp)使用真实 Filter 与测试数据源/子查询，验证输出/两个行数上界、FALSE/NULL/整数边界、约束开关/相关子查询排除、排序与唯一键传播、复制及条件重写、仅字节估算、零字节/大整数、丢弃列统计与 runtime 标志、未知行数 CBO 回退、已知行数 CBO 拒绝及重试。测试没有正式扫描/Filter lowering、PG、分布式 Task 或上游 JVM 运行证据。普通 Filter 不引入分区要求、Gather 或 task 数选择；后续仍须接入 Analyzer/CheckAnalysis、原统计估算机制与物理规划。


正式 Filter 已由[CombineFilters](catalyst-rules.md#combinefilters)消费，规则的逐 conjunct 确定性/异常门禁及原生选择向量对照见该 owner；完整谓词下推与 Task backend 尚未接通。

规划图迁移分支已适配原catalyst_filter注册夹具：Source输出与Statistics通过FieldCodec/Trace，相关Query保原SubqueryExpression的真实计划及outer attrs，Filter/Boolean/比较节点统一NodeFactory。原39处check、3处rejects和全部字符串预期保留，包括相关子查询排除、默认/关闭缓存、任意精度统计、Boolean/NULL原生真值表和抛错子项；未改产品规则；首轮旧weak_ptr立即过期断言不适用实际强Member originalRoot。已核固定Expression.scala:1309、1330–1365，将此处改为跨frame/GC保实际根身份及原返回类型的Root寿命检查；其余原断言保持，首轮零测试执行；collector370c1940f的Empty/Filter/Union集中记录三项构建及原场景执行通过，包括新增跨frame/GC实际根身份边界。新独立审查未执行，不作为完整默认分析/优化链验收。

## Join 逻辑节点

[Join 声明](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及[join.cpp](../../modules/query/catalyst/src/plans/logical/join.cpp)按固定 basicLogicalOperators.scala 的 Join companion 与 case class 移植，仍继承 BinaryNode/PredicateHelper，持有 left/right、独立 JoinType 描述、可选 condition 和 JoinHint。没有把 JoinType 压成局部执行枚举，亦不在 LP 选择 Join 算法、分布、Gather 或 task 数。

- computeOutput 保留原字段身份：普通内连接串接两侧；LeftOuter/LeftSingle 将右侧设可空，RightOuter 将左侧设可空，FullOuter 两侧设可空；semi/anti 仅左侧；ExistenceJoin 在左侧后加入原 exists 属性。metadataOutput 对左侧存在类仅保留左侧，其余按孩子顺序拼接，不把数据列的外连接 NULL 性变化套到元信息列。
- maxRows 仅在源类型分支有定义时计算。内/外连接使用 BigInt 乘积，并按保留侧或 full outer 两侧之和设下限；超出 int64 后返回未知，semi/anti 只需左侧上界；ExistenceJoin 和 Natural/Using 保持源未知分支。未覆写 maxRowsPerPartition，继续使用 LogicalPlan 默认调用实际 maxRows。
- resolvedExceptNatural 先检查孩子和条件已解析，再检查左右输出 ExprId 不相交及条件 Boolean；不因同名就冲突，也不在孩子未解析时强读类型。NaturalJoin/UsingJoin 在消除前仍 unresolved；模式按外层 JoinType 标识，不递归借用包装内部类型的模式。
- validConstraints 按原 join family 分支合并左右约束与 inner/semi 条件 conjuncts；anti、外连接和 existence 不把未匹配或不可见侧的条件误作事实。最终确定性/输出域过滤继续由公共 QueryPlanConstraints 拥有。规范化先执行通用孩子/表达式归一化，再仅清除 hint；原计划的提示和结构身份保持，普通描述省略完全缺失的提示。

本增量核读固定 Join/companion 全部实现、JoinType/HintInfo 既有描述，以及 ConstraintPropagationSuite 的 inner/semi/left/right/full outer 场景；输出/解析/溢出边界另按上述直接源码派生测试。[catalyst_join](../../modules/query/catalyst/tests/join_test.cpp)使用真实 Join 与测试叶节点，覆盖所有基本 join family 的字段与元信息、空侧与溢出、Natural/Using、重复身份/非 Boolean/未解析条件、约束开关与可见侧、提示归一化、复制和明确未支持访客。它不运行上游 JVM suite 或 DuckDB Join，不证明 PG、新物理 Join、JoinEstimation、ExtractEquiJoinKeys/唯一键推导或分布式实现已完成。


Join 全合同复核：实读固定 basicLogicalOperators.scala:611–756、joinTypes.scala、hints.scala 的 JoinHint/HintInfo、TreeNode.scala 的 Product JSON 分支，及上述约束用例；这些文件与固定源码索引的摘要一致。原继承、输出、解析、约束、copy、相等/hash 和 canonicalization 沿用；code/JSON 现在保留 JoinType 的完整嵌套描述。ExistenceJoin 携带实际 Attribute 的全部诊断字段，NaturalJoin 保 tpe，UsingJoin 保有序、重复、空白及带引号/逗号的列名，不以 display string 代替 Product。condition 保 absent/present，JoinHint 分别保两侧 None 与 Some(HintInfo(None))。这是计划元信息诊断，不是执行或 row/value serde；使用 native 短类名和完整字符串数组，不承诺 Spark JVM JSON 字节格式及其字符串序列显示截断。

native Analyzer 仍只接受实际已接入的普通七类 Join；Optimizer 准入还允许已有 ExistenceJoin/NullableMarkJoin/LeftSingle 产物，错误文字已按真实集合调整。Natural/Using 在分析降低前继续明确拒绝；没有新增 Join 算法或 PP 准入。NullableMarkJoin 是原有 native IN 三值语义适配，独立保其属性，不冒充 Spark ExistenceJoin。直接定义断言追加完整 Product、输出属性 nullable 区别、超过25个 using 列及 copy，真实三个准入阶段追加 ordinary Join/未降低 wrapper 的边界。当前只更新断言源码，按用户要求未编译、未运行测试；本次7文件范围由独立 agent 只读审查，未发现可操作问题，审前后内容和 diff hash 一致。审查采用共享 checkout，不是独立源码或机器隔离；具体基线归具名清单，历史测试结果不覆盖这些改动。


## Limit、Offset 与 Tail 行数边界

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[limits.cpp](../../modules/query/catalyst/src/plans/logical/limits.cpp)直接移植固定 basicLogicalOperators.scala 的 GlobalLimit、LocalLimit、Offset、Tail、Limit factory/extractor、OffsetAndLimit 和 LimitAndOffset。它们仍是原独立节点，未增加统一的临时 Limit 模型或自行选择 Gather。已核读全部对应源码、literals.scala 的 IntegerLiteral、DistinctKeyVisitor 相应分支/测试，以及 BasicStatsEstimationSuite 的 Local/GlobalLimit 与 Offset/Tail 场景。

GlobalLimit 继承 UnaryNode，输出字段身份与孩子相同；仅 IntegerLiteral 提供总行数上界，保留源字面量值，不擅取孩子上界的 min。GlobalLimit 不继承孩子的排序保证，因为物理协调/Shuffle 可破坏顺序。LocalLimit 继承 OrderPreservingUnaryNode，只提供每分区上界，总行数仍未知；Offset 由孩子总行数减去整数偏移并取非负，Tail 提供总行数上界，两者保留排序。Offset/Tail 没有 LIMIT 模式，Global/LocalLimit 才有。非负、可折叠及 SQL 类型合法性由尚未移植的 CheckAnalysis 拥有，构造描述或 resolved 不代表 SQL 已通过完整分析；Tail 的根节点使用限制仍待真实规划消费。

[IntegerLiteral](../../modules/query/catalyst/include/lemo/catalyst/expressions/literal.hpp)是精确结构提取器：只读取非 NULL 的原生 INTEGER Literal，不执行 Alias/Cast/函数，也不把 BIGINT 缩窄。此处移植 Spark 的 Int 字面量证明规则，不定义 DuckDB LIMIT 的最终支持类型；PG/DuckDB 原生宽整数适配及其上界证明尚待接入，未知证明不转换成 Gather。Offset 的 Long 减法和 OffsetAndLimit 的 Int 加法使用定义良好的无符号算术恢复源 JVM 环绕语义；负值等未分析描述仍须经过 CheckAnalysis 才能执行，不把元信息算术变成 SQL 求值器。

Limit.apply 保留 GlobalLimit(expr, LocalLimit(expr, child))；unapply 要求两层表达式结构相等。OffsetAndLimit 仅匹配 GlobalLimit -> Offset -> LocalLimit 且 local = global + offset，返回 offset/global/child；LimitAndOffset 匹配 Offset -> Limit，返回 limit/offset/child。没有把结构匹配改成任意语义等价或穿透其他节点。

唯一键访客按源分支：GlobalLimit/Offset 总上界 <= 1 时，每个输出列分别构成 singleton key，否则保留孩子键；空输出得到无 singleton keys。LocalLimit/Tail 只保留孩子键，LocalLimit(1) 不证明跨分区唯一；关闭传播继续由共同惰性组成处理。

[Local/GlobalLimit、Offset、Tail 统计](#unary-statistics)已接入原行数及输出宽度机制，CBO 对这些节点沿源 fallback。统计入口读取非 NULL INTEGER Literal，其他表达式通过显式原生 ConstantEvaluator 求值；这不扩展上方 IntegerLiteral/maxRows 的结构匹配域。LocalLimit 非零仍保留孩子总量，不将总行数压成单分区限制。

[catalyst_limits](../../modules/query/catalyst/tests/limits_test.cpp)通过真实节点与测试叶验证上述上界、未知/NULL/BIGINT/非字面量、元信息与排序、LIMIT 模式、组合匹配与溢出、不可变改写/复制、唯一键开关及局部/全局区别、零/非零 LocalLimit 统计和保留/清除字段。它没有执行 Spark JVM suite、DuckDB Limit、PG、物理协调/Shuffle 或跨分区 SQL，不证明完整 Limit/Offset 执行已经接通。


## Sort 逻辑节点

[Sort 声明](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[sort.cpp](../../modules/query/catalyst/src/plans/logical/sort.cpp)按固定 basicLogicalOperators.scala 保留 order/global/child/可选 SortHint，继承 UnaryNode；没有在 LP 插入物理排序、Gather 或分区实现。输出字段/元信息/约束来自孩子，maxRows 保留孩子总上界；global=true 的 maxRowsPerPartition 使用总上界，false 使用孩子分区上界。outputOrdering 为完整显式 order，空 order 保持源行为；节点模式为 SORT，表达式改写仍须全部为 SortOrder。

排序 key 的原生门禁见[排序描述](catalyst-expressions.md#排序描述与满足关系)。未绑定 key 使 Sort unresolved；只有受原生支持的绑定描述才可通过该解析步骤，不能据此省去完整 CheckAnalysis/输入范围校验。Stats 的两个访客和 DistinctKeyVisitor 均按原分支返回孩子事实，保留 bytes、rowCount、列统计、runtime 与已知唯一键，不引入新的估算。Sort 的规范化保留 hint，与 Join 的忽略 hint 规则不同；当前 SortHint 只有抽象标记，C++ 用不可变对象引用表达，尚无具体提示的协议或物理策略消费。

已核读固定 Sort 类全文、LogicalPlanSuite 的 SPARK-37961 local/global 边界、Basic/SizeOnly/DistinctKeyVisitor 的 Sort 分支及原 SortOrder 合同。catalyst_sort 使用正式 Sort 与测试数据源验证绑定门禁、输出/元信息、全局/局部边界、排序描述、约束/统计/唯一键透传、复制/提示保留、空 order、非法表达式替换及 Project 别名投影的绑定事实。原生复杂类型证据仅为能力分派，不是实际复杂数据排序验收；没有 Spark JVM、PG、分布式物理 Sort 或 Task 排序的运行证据。


规划图迁移分支已完成原catalyst_sort注册夹具适配：Source输出经FieldCodec/Trace，Sort/SortOrder及原生绑定节点均使用真实NodeFactory；SortHint同样以受管对象保原元数据身份。原18处check、4处rejects和全部字符串预期保持，未改产品排序机制或类型覆盖；collector2e89a208a的Range/Local/Sort首轮报告中本项构建及原场景执行通过；与Local后继修正无源依赖变化，复用本项证据，不代替完整排序族，新独立审查未执行。

## Aggregate 逻辑节点

[Aggregate 声明](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[aggregate.cpp](../../modules/query/catalyst/src/plans/logical/aggregate.cpp)移植固定 basicLogicalOperators.scala 的 case class，保留 groupingExpressions、aggregateExpressions（NamedExpression 投影列表）、child 与可选 AggregateHint，继承 UnaryNode；仍将分组列表和完整输出列表作为不同字段，不改成旧原型的 groups/calls 结构。实际聚合包装见[规划接口](catalyst-expressions.md#聚合规划接口与模式)。

output 来自完整 NamedExpression 列表，metadataOutput 为空；无分组时 maxRows=1，有分组时保留孩子总上界，maxRowsPerPartition 使用源默认调用实际 maxRows。resolved 验证普通表达式和孩子并排除当前表达式作用域中的窗口；它不代替 CheckAnalysis 的 GROUP BY/聚合嵌套/函数/过滤条件合法性检查。groupOnly 要求分组非空，输出解开一层 Alias 后均为 foldable 或与分组语义相同；分组非空、空投影仍按源码为 true。

validConstraints 排除任何含实际 AggregateExpression 的完整输出，再复用 UnaryNode.getAllValidConstraints；不为聚合结果生成普通别名等式。DistinctKeyVisitor 原分支先合入 grouping ExpressionSet，按原最小键规则处理孩子已有键，再通过完整输出投影；重复分组去重、裁剪复合键、已有更强键及 global Aggregate 的空键语义均保留。统计访客沿既有 [AggregateEstimation 与 fallback](#project-aggregate-estimation) 消费真实孩子统计；孩子或类型资格不足仍明确拒绝。Aggregate companion 的布局/binary-stability/TypedImperativeAggregate 判定控制流已补为下述显式原生事实适配，缺证据时抛异常，不能据抽象缓冲字段宣称已支持 HashAggregate。

本增量核读固定 Aggregate case class/companion、DistinctKeyVisitor 的 Aggregate 分支、DistinctKeyVisitorSuite 全部 Aggregate 场景，以及既有 UnaryNode 约束算法。[catalyst_aggregate](../../modules/query/catalyst/tests/aggregate_test.cpp)验证真实节点输出与隐藏元信息、全局/分组行界、groupOnly、真实聚合结果排除与 Project 拒绝、分组键/空键/已有键的传播、字段边界改写、提示与复制、孩子统计能力缺失的明确拒绝；使用测试函数与叶节点，没有具体 DuckDB 聚合函数提供者、PP、状态 Shuffle、原生 Task 或 PG 新链路验收。


Aggregate 全合同复核：实读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` basicLogicalOperators.scala:1126–1213 的完整节点/companion、hints.scala 的空 AggregateHint 抽象、UnsafeRow.java::isMutable、UnsafeRowUtils.scala::isBinaryStable 与 TypedImperativeAggregate 的继承声明。新增 is_aggregate_buffer_mutable、supports_hash_aggregate、supports_object_hash_aggregate，保留源空 forall/exists、buffer→grouping 的短路、分组先验检查和严格 Seq 的 eager function map 后 exists。native 参数为既有 owned strict vector，不模拟任意惰性 Scala collection。参数元信息读取/错误先于相应 provider 调用，真实 adapter 异常原样传播，不伪装为 false 或 Sort 资格。

[AggregateSupportAdapter](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/aggregate_support_adapter.hpp)仅在调用期间同步借用，提供 native buffer 可变性、键 binary-stability 和实际 AggregateFunction 对应 typed-imperative 角色的事实；LP 不保存 adapter、连接、状态或 buffer。不照搬 UnsafeRow 布局，不增加 C++ 聚合状态/hash/serde/evaluator。没有合格事实而确需判断非空输入时明确抛 UnsupportedMetadataOperation；空输入源谓词的 true/false 仅为描述逻辑，不是 PP 准入证明。原有 ScalarSubqueryAggregateSupport 是整个 Aggregate 方案的资格服务，继续归 MergeScalarSubqueries，不由本 helper 新选 Hash/ObjectHash/Sort，也不将缺服务改为 Sort。当前未安装新的生产 backend adapter，本次不补齐原生状态/对象聚合或跨状态传输。

code/JSON 保完整 groupingExpressions、aggregateExpressions、child 和 hint；表达式使用完整 as_code/to_json，不把 simpleString 当作构造描述。AggregateHint 仍按原 GC 对象身份保存、复制和相等/hash，诊断现在保独立 identity 而非所有实例共用字符串；固定源未定义具体 AggregateHint 子类，不推断任意外部子类的字段或自定义相等。人类显示遵循源空列表省略及 maxFields 截断，完整 Product 不被截断。native 类型、异常及诊断字节格式不冒充 JVM 反射格式。

对应 native Analyzer/Optimizer 保已有无 hint 的聚合资格；非空 opaque AggregateHint 缺实际消费者时显式拒绝，三个真实阶段补拒绝断言，不静默丢弃声明。实例断言补宽列表、提示身份/复制/hash、显示边界，companion 断言补空域、资格缺失、buffer/key 判定顺序、严格序列 eager 边界、短路与异常传播；fixture 只提供元信息事实，不实现任何聚合计算或 UnsafeRow 布局。上游 UnsafeRowUtilsSuite 的普通/嵌套非 binary collation 反例与 DistinctKeyVisitorSuite 的 Aggregate 例子只作取证，未运行；未找到或运行直接调用本三个 companion 的上游专用单测。按用户要求未编译、未运行任何测试。独立 agent 已对本项9文件（含新增 adapter 头）完成只读静态审查，未发现可操作问题，审前后文件 hash 一致；采用共享 checkout，不是独立源码或机器隔离，具体基线归具名清单。不扩展 PP、PG 或 streaming 能力，不以静态审查认证生产 adapter 或运行效果。


## SetOperation、Intersect 与 Except

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)和[set_operations.cpp](../../modules/query/catalyst/src/plans/logical/set_operations.cpp)按固定 basicLogicalOperators.scala 保留 SetOperation 二元基类及两个独立 isAll 节点。resolved 先验证孩子，再验证等列数、对应原生类型含 collation 一致及左右 ExprId 不相交；类型规则采用 DuckDB 描述，不复制 Spark 的第二套类型系统。需要转换的输入保留 unresolved，完整原生集合类型协调仍待 Analyzer 接入，不因此选择 Gather。

Intersect 输出取左侧身份并使用左右 nullable 的 AND，Except 完整保留左侧输出；两者均隐藏 metadataOutput。Intersect 需要双方上界且取 min，左方未知时保持源短路，不读取右方上界；Except 只用左上界。SetOperationOptions 默认 lazy_output=true，对应 LAZY_SET_OPERATOR_OUTPUT，作为构造时查询快照；false 分支每次重算，复制保留选择，不将配置作为 case-class 身份字段。

约束按源分支：Intersect 合并左约束与按序右输出 -> 左输出的 ExprId 重写结果，Except 只保留左约束；右约束映射遇到非法缺失/列数损坏明确失败。DistinctKeyVisitor 在非 ALL 时生成完整输出键，ALL 保持源码未知键默认，不额外推导孩子键。Except 的统计完整复制左 stats；Intersect 仅字节访客取较小字节且清除行/列/runtime，BasicStats 带上选中侧 rowCount、清除列/runtime，等字节时按源码选择右方。

本增量核读上述节点全文、SizeInBytesOnly/BasicStats/DistinctKeyVisitor 相应分支、既有集合唯一键测试与 JoinHintSuite 提示提取场景。[catalyst_hint_elimination](../../modules/query/catalyst/tests/hint_elimination_test.cpp)验证真实节点身份/NULL 性、边界、类型/重复身份拒绝、右约束重写、ALL/非 ALL、输出惰性开关、统计字段与提示提取。尚无集合类型 coercion、物理 lowering、多重集执行或 PG SQL 的新链路证明。

## UnresolvedHint 与 ResolvedHint 节点

[hint_nodes.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/hint_nodes.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/hint_nodes.cpp)保留固定 hints.scala 的两个 UnaryNode；原 HintInfo/JoinHint 值对象仍在 hints.hpp。UnresolvedHint 持有 name/parameters/child，resolved 只看孩子，让未解析的提示参数不阻止其余分析；模式为 UNRESOLVED_HINT。ResolvedHint 持有 child/HintInfo，规范化直接剥到孩子 canonicalized；不额外发明排序/行界透传。两者输出为孩子输出，普通表达式和子节点改写保留原字段。

消费规则归[EliminateResolvedHint](catalyst-rules.md#首个逻辑规则eliminateresolvedhint)。节点与规则均未接入生产 Analyzer/Optimizer，UnresolvedHint.resolved 的特殊规则不代表提示名称/作用域已匹配；完整 ResolveHints 与真实策略选择仍待完成。


## AliasIdentifier 与 SubqueryAlias

[identifiers.hpp](../../modules/query/catalyst/include/lemo/catalyst/identifiers.hpp)及[实现](../../modules/query/catalyst/src/identifiers.cpp)仅移植固定 identifiers.scala 的 AliasIdentifier：保留原 name、顺序化 qualifier 与结构身份；toString 按 CatalogV2Implicits.parts.quoted/QuotingUtils.quoteIfNeeded 对每个部分分别做 ASCII 标识符识别及反引号转义，不按点号拆分单个部分、不归一化大小写。TableIdentifier/FunctionIdentifier/完整 QuotingUtils 尚未移植，不以此值对象冒充目录解析。

[SubqueryAlias](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/subquery_alias.cpp)按固定 basicLogicalOperators.scala 保留 identifier/child 及 OrderPreservingUnaryNode 继承。输出属性仅替换 qualifier 为 identifier.qualifier :+ alias，ExprId/类型/NULL 性和原属性保持。metadataOutput 仅从 LeafNode 或 SubqueryAlias 孩子传递，过滤 qualifiedAccessOnly 后再替换 qualifier；其他孩子返回空，不透过任意 UnaryNode 猜测来源。maxRows 取孩子总界，maxRowsPerPartition 保持源默认，不改用孩子分区界。规范化剥至孩子，名字/数据库/multipart 构造和固定前缀的 generateSubqueryName helper 均保留。

实际核读 AliasIdentifier、CatalogV2Implicits 及 QuotingUtils 相关方法、SubqueryAlias 全文及[消除规则](catalyst-rules.md#别名消除与-distinct-替换)。catalyst_alias_distinct 验证限定属性真实解析、ExprId 保留、元信息隐藏/别名链/非叶边界、quoteIfNeeded、复制/规范化及分析期消除。限定名是规划描述，不将它当作 SQL Parser 或目录第二权威。

## Distinct 逻辑节点

Distinct 按固定 basicLogicalOperators.scala 保留 UnaryNode、原输出、孩子 maxRows、DISTINCT_LIKE 模式和复制；不增加排序保证，metadataOutput 仍用源默认孩子传播。DistinctKeyVisitor 生成完整输出的 ExpressionSet 键，包括空 schema 对应的空键。仅字节统计沿 visitUnaryNode 的相同输入/输出行宽约简，保留字节（零改 1），丢弃行/列/runtime；BasicStats 按原路径转交 Aggregate 估算；[AggregateEstimation](#project-aggregate-estimation)已接入，缺少行数/分组列事实时才惰性 fallback 到 size-only，不据此宣称其他 CBO 已完成。

[catalyst_alias_distinct](../../modules/query/catalyst/tests/alias_distinct_test.cpp)验证正式 Distinct 的字段/元信息/边界、排序缺省、完整键与空键、仅字节统计、CBO 委派拒绝及真实[替换规则](catalyst-rules.md#别名消除与-distinct-替换)。该测试的数据源是元信息夹具；没有新原生去重/聚合 lowering、完整统计或 PG SQL 执行证据。

<a id="union-node"></a>
## UnionBase 与 Union

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)和[union.cpp](../../modules/query/catalyst/src/plans/logical/union.cpp)直接移植固定 basicLogicalOperators.scala 的 UnionBase / Union 及 companion.mergeChildOutputs。UnionBase 是多子 LogicalPlan 的共同抽象，Union 保留任意数量 children、byName、allowMissingCol，后者只能在 byName=true 时启用。[UnionLoop/CTE 永久节点](#cte-operators)已接入；递归 CTE 分析与执行尚未闭合，不把普通 UNION ALL 当作递归执行策略。

输出按位置合并：保留首分支的 name、ExprId、qualifier、metadata 与类型，nullable 取各分支 OR；metadataOutput 为空，不提供 outputOrdering。SetOperationOptions.lazy_output 沿同一查询配置快照默认 true，关闭则重新读取孩子；异常不发布部分输出，后续可重试。DuckDB LogicalType 没有 Spark StructField/Array/Map 内嵌 NULL 性；现按固定 unionLikeMerge 的位置合同递归 OR struct 字段/数组元素/Map 值的 NULL 事实，保留首分支字段名字及 metadata；未知附件保守保留，未复制其计算类型表。类型或 collation 不一致等待显式分析定型；[WidenSetOperationTypes](catalyst-rules.md#widen-set-operation-types)已独立接入原生集合共同类型查询、Project/Cast 和父引用映射，完整 Analyzer 尚未接线。读取无法合并的输出仍拒绝，而不在节点 getter 隐式扩大类型、选择 Gather 或退回旧全局 Planner。按名重排/补 NULL 由 [ResolveUnion](catalyst-rules.md#resolve-union) 承担，已接入完整递归独立验证。

resolved 保持源码判断顺序：至少两个输入、byName/allowMissingCol 均关闭、所有孩子已解析、列数相同、对应原生类型含 collation 相同。duplicateResolved 是独立方法，比较各孩子 outputSet 大小之和与全集大小；相同 ExprId 出现在不同分支会返回 false，但不会直接使 Union.resolved=false；分支内部重复投影列不按原始列数重复计数。身份使用完整 ExprId，包含进程 UUID。maxRows 与 maxRowsPerPartition 分别按对应孩子上限求和，未知或超过 int64 范围时立即返回未知，避免继续读后续分支；分区界只是源码规划性质，尚无物理 Union 消费证明。

UnionBase.validConstraints 按源码把每个分支约束中的 Attribute 映射到首分支对应属性，然后顺序合并：公共 ExpressionSet 原样保留；其他约束仅对单引用属性分组，各分支同列条件先 And，再由 Or 放宽。不同列不会强造公共条件，非公共多引用条件被舍弃。孩子约束仍经公共 QueryPlanConstraints 的确定性/输出引用校验；配置关闭时整条推导不求值。空输入描述可以构造、output 为空、行界为 0，但 unresolved，约束 reduce 没有合法输入时明确报错，保留源码边界。

DistinctKeyVisitor.visitUnion 使用源 default，UNION ALL 不保留分支唯一键。SizeInBytesOnly.visitUnion 对所有孩子字节求和（BigInt，包括零分支为零），不携带行/列/runtime 统计。[BasicStats 的 UnionEstimation](#union-estimation)已按独立原模块接入行数汇总、按位置合并 min/max 与独立 nullCount；比较由 DuckDB 原生 Value 完成，size-only 路径仍保留独立合同。

实际核读固定 UnionBase / Union / companion、StructType.unionLikeMerge、三项访客分支、UnionEstimation 与其 row-size 测试；ConstraintPropagationSuite 的 union 全部场景及 ResolveUnionSuite 的按名重排/补列案例用于区分节点与分析规则责任。[catalyst_union](../../modules/engine/duckdb/tests/union_test.cpp)使用正式 Union/Filter 与真实原生绑定比较，覆盖三分支改写/遍历、输出身份/NULL/元信息、惰性及失败重试、两个解析判断、UUID、缺省/溢出/短路行界、字节统计/CBO 汇总与缓存/唯一键丢弃，以及公共/不同列/OR 放宽/同列多条件/多列条件的约束合并。数据源是元信息夹具；未运行 Spark JVM suite、Union PP/完整 Task、Shuffle 或 PG SQL 路径。

Union 的确定性 Project 下推已由正式[PushProjectionThroughUnion](catalyst-rules.md#union-投影下推)规则消费，输出属性身份和分支局部原生执行证据见规则 owner；ResolveUnion/CombineUnions 的默认批次安装及物理执行仍按上述边界待接入。

规划图迁移分支已适配原catalyst_union注册夹具：Source输出/Statistics及边界参数由FieldCodec/Trace保存，读取计数与失败门禁仍按原output/stats/bounds调用产生，结构比较不引入这些读取。原39处check、8处rejects及全部字符串预期保持，包含首分支ExprId/metadata、nullable合并、lazy开关/失败重试、重复输出、变长树、任意精度统计及逐列约束OR；未改产品Union机制；首轮夹具字段替换误改bounds_stats_and_keys函数名，已恢复原名及owner入口，首轮零测试执行；collector370c1940f的Empty/Filter/Union集中记录三项构建及原场景执行全部通过。新独立审查未执行，不等于Union分布式执行或全输入域验收。

## Deduplicate 批处理描述

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及[deduplicate.cpp](../../modules/query/catalyst/src/plans/logical/deduplicate.cpp)按固定 Spark 4.0.1 basicLogicalOperators.scala 保留 Deduplicate(keys: Seq[Attribute], child) 的 UnaryNode 结构、完整孩子输出、孩子 maxRows 和 DISTINCT_LIKE 标记。keys 是有序 Attribute 表达式字段，参与 references、结构相等/哈希及普通表达式改写；改写成非 Attribute 明确拒绝。空/子集 keys 均为合法节点形状；缺失输入仍由 missingInput 暴露，不能把 resolved 当作 CheckAnalysis 完成。

metadataOutput、maxRowsPerPartition、constraints、outputOrdering 和具名访客选择均保持固定源码继承行为：默认元信息和 Unary 约束传播；分区界沿 maxRows，不改为孩子分区界；不提供排序保证。LogicalPlanVisitor 的固定 23 个具名 case 没有 Deduplicate，当前仍走 source default，因此不捏造额外唯一键或套用 Distinct/Aggregate 的具名统计分支。批处理降为 Aggregate 的 ReplaceDeduplicateWithAggregate 及原生 First 聚合提供者尚未接入，节点本身不执行去重或增加物化。

实际核读 Deduplicate 与相邻 DeduplicateWithinWatermark 定义、LogicalPlanVisitor 和 DistinctKeyVisitor 的 default，以及 RemoveNoopUnionSuite 的全部批处理案例。[catalyst_noop_union](../../modules/query/catalyst/tests/noop_union_test.cpp)覆盖普通字段/改写/引用/空键/子集键/缺失输入、元信息/行界/约束、默认统计与唯一键、复制/哈希及[Union 简化规则](catalyst-rules.md#批处理-removenoopunion)。水印去重节点、事件时间引用和状态执行属于流处理范围外，未以普通 Deduplicate 替代。

## Repartition 家族与 HasPartitionExpressions

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)及[repartition.cpp](../../modules/query/catalyst/src/plans/logical/repartition.cpp)直接移植固定 basicLogicalOperators.scala 的 RepartitionOperation、Repartition、HasPartitionExpressions、RepartitionByExpression 和 RebalancePartitions。前两类与 RepartitionByExpression 维持 RepartitionOperation 的 UnaryNode 结构、final maxRows 和 REPARTITION_OPERATION；Rebalance 是独立 UnaryNode + HasPartitionExpressions，使用 REBALANCE_PARTITIONS，不能通过 RepartitionOperation 的类判断替代。

Repartition 要求正 numPartitions。shuffle=true 时，数量 1 对应 SinglePartition，其他数量对应 RoundRobinPartitioning；shuffle=false 表示 coalesce，partitioning() 按源 require 明确拒绝，不据目标数量承诺实际 shuffle 布局。输出与 maxRows 保留孩子，分区内排序无默认保证。

HasPartitionExpressions 捕获有效 numShufflePartitions，并要求最终数量为正。PartitionExpressionOptions.num_shuffle_partitions 默认 200，对应源 SQLConf 的默认值；真实 adapter 必须传入查询解析后的有效值，包括源 numShufflePartitions 在 AQE/coalesce 开启时采用 initial partition count 的逻辑，不能把原始默认配置当作完整 SQLConf 已移植。该值在节点构造后固定，普通表达式/孩子复制保留同一快照；快照不属于源 case-class 字段身份。

空表达式选 RoundRobin；全为实际 SortOrder 时选 Range；全非 SortOrder 时选 Hash。混合种类明确拒绝，不捕获类型/绑定错误转成 Single。RepartitionByExpression 的源特殊分支先检查有效数量是否为 1，是则直接选 Single，跳过表达式种类分派；这不是保护失败后的回退，也不能替代表达式 resolved/CheckAnalysis。Rebalance 直接采用 HasPartitionExpressions 的分派，即使数量 1，也保持对应 RoundRobin/Hash/Range 类。

两个表达式节点均保留 partitionExpressions、optNumPartitions、optAdvisoryPartitionSize，后两者不能同时存在；不另加源节点未要求的 advisory 正值检查，输入/hint 校验仍在分析层。partitioning 是构造时建立的不可变属性描述，复制或表达式改写会重新生成；表达式仍由永久 QueryPlan 路径遍历，未把属性缓存当作第二份表达式参数。它们消费[永久物理属性类](catalyst-physical-properties.md)，不生成 Task 或原生 hash。

三个具名统计访客按固定 BasicStats/SizeInBytesOnly 分支完整转交 child.stats，保留行/列/runtime 字段；三个 DistinctKeyVisitor 分支完整传递孩子键。元信息和约束沿 LogicalPlan/UnaryNode 默认传播；默认 maxRowsPerPartition 使用自身 maxRows，不改成孩子分区界。分区数不是行数，节点没有新增排序保证。

实际核读上述完整源类、SQLConf.defaultNumShufflePartitions/numShufflePartitions 与默认值、三项统计/唯一键访客分支、DistinctKeyVisitorSuite 的 Repartition 场景及 CollapseRepartitionSuite 全文。[catalyst_repartition](../../modules/query/catalyst/tests/repartition_test.cpp)覆盖单/多分区、coalesce 拒绝、配置快照、mixed SortOrder 拒绝/数量 1 原分支、Rebalance 差异、可选字段与复制/改写、三个统计/唯一键/约束消费路径；[合并规则](catalyst-rules.md#collapserepartition)在真实 RuleExecutor 中验证。测试使用元信息数据源，没有真实分区数据、原生 shuffle/Range 路由、AQE 激活、完整 Task 或 PG SQL；Spark JVM suite 未运行。


<a id="local-relation"></a>
## LocalRelation 与 MultiInstanceRelation

[LocalRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/local_relation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/local_relation.cpp)按固定 LocalRelation.scala 的批处理叶节点合同移植；[MultiInstanceRelation](../../modules/query/catalyst/include/lemo/catalyst/analysis/multi_instance_relation.hpp)对应固定 analysis/MultiInstanceRelation.scala，虽位于 analysis 命名目录，属于规划节点 trait，不依赖 Analyzer 规则库。实际核读两个源文件全文、LogicalPlanSuite 的 LocalRelation/isStreaming 场景，以及 StatisticsCollectionSuite 的 SPARK-43383 六行 VALUES 行数案例。本范围不把 SparkDataStream/withStream 或 JVM Row/Product 转换助手登记为已移植；源 toSQL 算法本批适配到[既有 native consumer 助手](../../modules/query/native_planning/include/lemo/native_planning/catalyst_local_relation_sql.hpp)，生产仍不依赖将 LP 再转 SQL 执行。

叶节点保存 resolved output、共享不可变 LocalRelationData 合同和源 isStreaming 标记；[上层适配器](../../modules/query/native_planning/include/lemo/native_planning/catalyst_local_relation.hpp)将[原生列集合](planning-kernel.md#native-local-relation-data)接入该合同，LP 本身不包含存储服务头、不执行扫描；空 data handle 表示源默认空集合，类型由 output 保留，构造空关系不要求建立引擎连接。非空 handle（包括有类型的零行存储）核对列数与完整原生类型，拒绝错误对齐。output 作为源 Product 的表达式字段参与遍历/复制/规范化，producedAttributes 消除其输入引用，不把字段藏在表达式机制之外。LOCAL_RELATION pattern、叶节点 default visitor 与 maxRows/maxRowsPerPartition 保留；未新增与源码不一致的具名访客分支。

new_instance 逐输出调用 Attribute.newInstance，保留 name/qualifier/type/nullability/metadata，重新分配完整 ExprId；原生 data 和标记共享，统计缓存不共享。普通 clone/mapExpressions 保留相应输出身份和原生 data。from_schema 对应 StructType 到属性的语言适配。C++ 计划相等核对输出、标记、行数及原生有序值；哈希按输出/行数/标记分桶，不含值指纹，碰撞仍执行完整数据比较，不作为跨进程身份。大集合的分桶性能尚未测量，不据此宣称具备 Spark 数据集合哈希成本。

compute_stats 保留源 getSizePerRow(output) × data.length，空数据 sizeInBytes 为 0（不改成其他估算函数的最小 1）；生产默认 rowCount 已知。StatisticsOptions 增加源测试环境两项配置快照：testing=true 且 local_relation_row_count_in_tests=false 时隐藏 rowCount；显式开启或非测试环境保留。stats 缓存仍按既有首次成功配置固定，invalidate 后才使用新配置。

[EstimationUtils.get_size_per_row](../../modules/query/catalyst/src/plans/logical/statistics.cpp)保留 8 字节通用行开销、逐字段优先 avgLen 否则 defaultSize 的公式。类型宽度仅读取固定 DuckDB SDK 的只读类型布局元信息：实际核读固定 DuckDB TupleDataLayout.Initialize/GetDataWidth、build_probe_side_optimizer.cpp 的原生布局用法；每个类型的默认宽度采用单列 TupleDataLayout 数据宽度，不调用 DuckDB 全局优化器。VARCHAR/BLOB 已知 avgLen 使用原生 string_t 描述符额外宽度，取代源 UTF8String 的 12 字节。这是必须的 DuckDB 布局域适配，不复制 Spark 类型 defaultSize 表，也不使用 Hash 表完整成本、已分配内存或文件字节冒充行宽。公式使用 BigInt 累加；这里的宽度不包含完整变长 payload 或实际 spill 内存。

本批补齐 output/data/isStreaming/stream 四字段 code/JSON，完整输出属性不截断25列；完成数据与 stream 仅用不透明元信息，普通诊断不扫描/导出行值。源 LocalRelation.scala:110–121 的显式 toSQL 另由 lemo_catalyst_duckdb 的 local_relation_to_sql 自由函数适配：先要求非空，认证已有 controlled native data，沿原生切片扫描顺序逐值调用 DuckDB Value.ToSQLString，并用 native type 的显式 CAST 保窄类型，再按源 VALUES/别名/原始列名拼接。此助手使用 native SQL 方言，不承诺 Spark SQL/JVM 字节格式；不在 LP 保存计算服务，也不用于 Task 传输或生产计划重执行。未知 provider 明确拒绝，未新增行/值 codec、PP、Stage、调度或提交。

实读固定 Spark LocalRelation.scala 全文、原生集合/adapter/BasicOperators/LocalTableScan 消费链，以及固定 DuckDB 2.0.0 value.cpp:1734–1820 的 ToSQLString 和 test_value_to_sql_string.cpp 的 MAP/STRUCT/BIT/UNION roundtrip 案例。DuckDB 归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 与下载清单匹配；未运行上游测试。新增27属性四字段、非空/未知 provider 拒绝，以及 NULL/重复/窄整数、切片、STRUCT/MAP/DECIMAL 的实际 native SQL 往返断言；真实 LP 三门对 controlled LocalRelation 的既有接纳单列验证。本批独立审查完成，`runs/test-runner/20261201T181729Z-eba093e9/report.json` 的完整描述、实际 SQL 往返及拒绝边界、真实三门接纳、模块与文档全部通过。

[catalyst_local_relation](../../modules/query/catalyst/tests/local_relation_test.cpp)使用真实原生集合验证未解析字段/类型与宽度拒绝、空/非空行界、schema 注释、新实例身份与自连接、输出表达式复制、规范化、同值不同存储/异值哈希碰撞、clone、流标记元信息，以及空统计、六行统计开关和缓存快照/CBO default visitor。源测试的 SQL 是测试夹具，由 DuckDB 生成数据，不是生产 LP adapter。未执行 JVM Spark suite；当前源码已有 BasicOperators→LocalTableScanExec→native LocalTableScan RDD/Task 消费者，本批不以 LP/诊断测试认证该 PP/Task 路径；完整 LocalRelation/ConvertToLocalRelation 批次、完整 Analyzer 或 PG 新链路验证也不由本批外推；[空关系传播基类及当前节点分支](catalyst-rules.md#propagate-empty)已另外接入，不能把本叶节点通过当成这些消费者已完成。

<a id="sample-expand"></a>
## Sample / Expand

[Sample/Expand](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/sample_expand.cpp)按固定 basicLogicalOperators.scala 的两个完整类定义接入正式 UnaryNode。实际核读两个类、RandomSampler.roundingEpsilon=1e-6、LogicalPlanSuite 的 Expand/Sample 总量/分区上界场景、DistinctKeyVisitor/DistinctKeyVisitorSuite 的 Sample 分支，以及 BasicStatsPlanVisitor/SizeInBytesOnlyStatsPlanVisitor 的对应方法。本节是 LP 描述及指定访客覆盖，不是 SampleExec/ExpandExec 或原生 Task 已执行。

Sample 保存 lowerBound/upperBound/withReplacement/seed/child，校验的对象是 fraction=upper-lower：有放回只要求 >= -epsilon，无放回再要求 <= 1+epsilon；不增加源未要求的独立 lower/upper 区间门禁。NaN 差值失败，有放回正 Infinity 差值在 LP 层仍接受。无放回的 maxRows/maxRowsPerPartition 保留孩子上界，不按比例缩放；有放回两者未知。output/metadata/Unary 约束按源保留，LP 不新增排序保证或 intrinsic pattern；复制保留种子和所有参数。唯一键访客只在无放回时继承，有放回取源 default 空集合。

Expand 保存按行分组的 projections、显式 output 和 child。表达式遍历/复制字段是 projections.flatten ++ output，仍保留嵌套行长；不在构造器补入源没有的 ragged shape 校验，必要分析仍待完整 CheckAnalysis 接入。references 只由投影表达式引用构成并惰性缓存，不把 output 当输入；producedAttributes 先按完整 Attribute 结构执行 Seq.diff 的多重集扣除，再转 AttributeSet，不能提前用 ExprId 集合差替代。改变同一 ExprId 的 nullability 仍可能使其成为 produced attribute。metadataOutput、validConstraints 和唯一键 default 为空，防止 rollup 产生的 NULL 继续携带孩子的非空/唯一事实。

Expand 两项上界以 BigInt 将孩子上界乘投影数量，超出有符号 Long 范围返回未知；分区上界未知时回退总上界。仅字节估算按源 visitUnaryNode 的 childBytes × outputRowWidth / childRowWidth 整数除法，先把 0 修为 1，再乘 projections.length，因此零投影可产生 sizeInBytes=0；rowCount/列统计/runtime 标记不透传。CBO 对该节点按源 fallback 使用同一分支，类型宽度沿既有 DuckDB 元信息适配。

[Sample 比例统计](#sample-statistics)已迁入原 BigDecimal 上下文、舍入和 ceil 机制，并将比例文字化适配到 DuckDB。真实采样算法、重试/种子域仍待相应执行层；Expand 的原生展开范围见[执行 owner](spark-plan.md#expand-basic-operators)。本 LP 不增加本地计算 kernel、行复制循环、Gather 或额外物化。C++ 诊断是有界元信息：Expand 同时限制外层投影和内层字段；Sample 的 Infinity 以 JSON 字符串表示，不输出非法数值 token，不作为计划 wire codec。

[catalyst_sample_expand](../../modules/query/catalyst/tests/sample_expand_test.cpp)使用正式节点和具有可控上界/事实的叶子夹具，覆盖源上界例子、epsilon/NaN/Infinity、负区间但合法差值、复制与种子、唯一键/约束、Expand references/output、结构 diff 重复项、ragged shape 复制、Long 溢出和分区回退、整数行宽统计及空关系传播。测试未执行真实采样或分组集数据计算，JVM suites 未运行。PropagateEmptyRelation 现已消费这两个真实类；其 Window/Generate/QueryStage 等剩余范围仍归[规则 owner](catalyst-rules.md#propagate-empty)。

<a id="window-node"></a>

<a id="grouping-expand-factory"></a>
### Expand 分组集合工厂

`Expand::from_grouping_sets`及[实现](../../modules/query/catalyst/src/plans/logical/grouping_expand.cpp)对应固定Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的basicLogicalOperators.scala:1239–1329完整Expand companion；原三参数构造器和LP类合同保持。输入为selected属性集合、groupByAliases、expanded groupByAttrs、gid和child。工厂按源添加下层Project(child.output ++ aliases)，再构造Expand projections/output，不改变Stage/Task边界，不执行逐行展开。

每个projection先保留child.output，随后对未选择的groupByAttrs生成原生类型NULL Literal，对选中属性保留原描述；最后放gid Literal。位图按结构Attribute→索引映射计算，缺席列位为1、最左key对应高位；内部仅构造计划常量，所有行数据/聚合计算仍归DuckDB。C++使用无符号移位和位模式拷贝保留JVM Long/Int掩码（含32/64位全1转为-1），避免signed shift溢出。gid原生INTEGER/BIGINT作为不可变类型事实，替代companion内读取全局SQLConf，必须与[GroupingID快照](catalyst-rules.md#grouping-markers)一致；无selected sets时保留空projection数组，不提前运行源buildBitmask守卫。

重复集合判定使用各集合的ExprId set，忽略列次序与内部重复；有重复时所有projection额外增加INTEGER位置Literal，并在output追加非NULL `_gen_grouping_pos`，防止相同gid把不同集合错误合并。选择属性是否存在以及attrMap索引则仍用源结构相等，不混用ExprId集合。Expand输出保留child.output及gid身份，groupByAttrs逐个newInstance；输入Project使用原Alias身份，与新的输出ID分离。属性未在map中时直接拒绝内部不一致，不生成兜底行或缩减集合。

[本批测试](../../modules/query/catalyst/tests/grouping_expand_test.cpp)验证projections的0/1/2/3掩码、有类型NULL、引用闭合/shape、Alias输入与fresh输出、空集合差异、排列不同但等价的重复集合及空重复集合、32/64位最高/最低位与全1、非法selected属性拒绝。实际核读ResolveGroupingAnalyticsSuite:69–156和grouping_set.sql:54–62；元信息与native编译拒绝测试不表示Expand行计算或完整SQL已执行。后续ResolveGroupingAnalytics需按源构造nullable expanded attrs、替换聚合/Grouping函数并恢复HAVING；本工厂不代替这些规则。

## Window 关系节点

[Window](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/window.cpp)对应固定 basicLogicalOperators.scala 的完整 Window 关系类。实际核读该类、BasicStatsPlanVisitor/SizeInBytesOnlyStatsPlanVisitor 的 Window fallback/visitUnaryNode、DistinctKeyVisitor 及其 Window 测试，读取 BasicStatsEstimationSuite 的 windows 场景和 PropagateEmptyRelationSuite 的 SPARK-39449。[WindowExpression/WindowSpecDefinition 与 Frame 描述及原生校验](catalyst-expressions.md#window-expressions)已独立接入；本节点测试中的通用 NamedExpression 夹具仍只验证 LP。[三类具体排名描述/native窗口表达式出口](catalyst-expressions.md#ranking-window-functions)已有真实分析/原生夹具；生产WindowExec/Task lowering尚未接，不能把本LP夹具当成窗口计算实现。

构造字段保持 windowExpressions、partitionSpec、orderSpec、child、hint；表达式遍历/复制按前三项的源字段顺序，输出必须仍是 NamedExpression，排序字段仍是 SortOrder，替换错类型明确拒绝。孩子复制保留完整 specs 和 hint 身份；WINDOW 为 intrinsic pattern。output 是原 child.output 后追加窗口字段的 toAttribute，producedAttributes 仅为 windowOutputSet。maxRows 透传孩子总界；源类没有覆盖 maxRowsPerPartition，沿 LogicalPlan 默认取总界，不能自行继承孩子分区界。metadata 和 Unary 约束保留，逻辑节点本身不新增 outputOrdering、分布策略、Gather 或 Task 数量。

唯一键访客按源保留孩子 key。统计在 CBO 开/关下都走 size-only fallback 的 visitUnaryNode：childBytes × outputRowWidth / childRowWidth，结果为 0 时置 1，并丢弃没有估算的行数/列/runtime 事实。该源辅助函数现与 Expand 共用，Expand 仍在其结果之后乘投影数量。类型宽度沿既有原生元信息适配。空 LocalRelation 孩子可按源规则转为保留全部输出身份的空 LocalRelation，不能把任意零字节或 maxRows=0 夹具当作等价空证明。

[catalyst_window](../../modules/query/catalyst/tests/window_test.cpp)使用真实原生排序绑定验证 LP 泛型解析状态、字段次序、输出/引用、总界/分区界差异、复制/hint、规范化、NamedExpression/SortOrder 拒绝、源统计比例和两个统计配置，以及空输入传播及流标记。测试中的 NamedExpression 是字段元信息夹具，未执行 count/rank/row_number/Frame 或任何窗口数据计算；SPARK-39449 的 C++ 场景只对应关系层转空和输出身份，不冒称运行了完整源 SQL。完整窗口语义绑定、CheckAnalysis、物理要求、分区/排序准备、DuckDB 全 Task 窗口执行与 spill 均仍待接入，JVM suite 未运行。

<a id="generate-node"></a>
## Generate 关系节点

[Generate](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/generate.cpp)按固定 basicLogicalOperators.scala 的完整 Generate 类接入正式 UnaryNode。实际核读该类全文、两个统计访客及 DistinctKeyVisitor 的 Generate default 分支、ColumnPruningSuite 的 Generate 输入/输出剪裁场景，并对照 PropagateEmptyRelation 对 Explode 与普通 UDTF 的区别。这里不移植 ColumnPruning 规则本身，也不把既有抽象 Generator 或测试夹具当作 Explode/UDTF 的原生实现。

字段为 generator、unrequiredChildIndex、outer、qualifier、generatorOutput、child。requiredChildOutput 以索引集合过滤孩子输出，忽略重复/负数/超界索引而不增加源没有的校验；此集合只限制哪些孩子字段出现在输出，不删除 generator 的输入引用。输出是 requiredChildOutput 后接 qualifiedGeneratorOutput；outer 只把生成字段改为 nullable，不改变孩子字段或存储的 generatorOutput。qualifier=None 保留原 qualifier；Some(q) 按实际源代码替换为 Seq(q)，不按“prepend”注释拼接旧 qualifier，空字符串也属于已定义值。producedAttributes 来自原始 generatorOutput，而非改过 nullable/qualifier 的副本。

表达式字段按源 Product 为 generator 后接 generatorOutput，复制分别保持 Generator/Attribute 类型，错类型拒绝；孩子替换重算 lazy requiredChildOutput，其他构造参数保持。GENERATE 为 intrinsic pattern。resolved 按源码顺序惰性检查 generator、children、elementSchema 列数、generatorOutput 各字段是否 resolved；前项失败不访问 schema。源返回类型 StructType 的静态合同在 C++ 中要求原生 element_schema 为 STRUCT/TUPLE，类型破坏显式失败；仅 schema 长度相等不证明输出类型、函数目录或可执行绑定一致，不能把此 resolved 当完整 CheckAnalysis/原生 Task 校验。

该类没有源 maxRows 覆盖，不透传孩子的行界。唯一键取 source default 空集合；统计也按各访客 source default：仅字节分支保留正孩子字节乘积，CBO 行数仅使用已知正孩子估计的乘积，丢弃列/runtime 事实。这是上游通用估算，不是已证明的真实 generator 膨胀基数、执行成本或内存界。没有独立排序/分布/Gather 策略或本地逐行计算。

[catalyst_generate](../../modules/query/catalyst/tests/generate_test.cpp)验证索引集合/全输出剪裁与输入引用分离、outer/qualifier、原始 produced attributes、schema arity、解析短路、类型不一致仍可能满足源的弱 resolved 条件、坏 schema 的合同错误、clone/字段复制、新孩子缓存、default 访客和普通 Generator 空输入不消除。GeneratorProbe 只有受控 schema/状态描述，没有 eval/close 或行产生；源 ColumnPruningSuite 的完整 SQL、Explode 原生展开、UDTF 注册、结束阶段产出、Task/取消/恢复均未执行。空传播仍只应对真实 Explode 类型开放，不能因为已经有 Generate 类，就把所有 Generator 都按空输入删除；[具体 Generator 表达式与完整 schema](catalyst-expressions.md#collection-generators) 已补齐，Generate(Explode) 空传播分支已按源匹配真实 Explode；原生行展开及 Task 接线继续待补，JVM suites 未运行。

<a id="scalar-integrity"></a>
## ScalarSubquery 与计划完整性辅助

[ScalarSubquery](../../modules/query/catalyst/include/lemo/catalyst/expressions/scalar_subquery.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/scalar_subquery.cpp)按固定 subquery.scala 的完整同名类/companion 规划合同接入，归 lemo_catalyst_plans 而非通用表达式库，防止表达式基础反向依赖 LP。实际核读该类、QueryCompilationErrors 的 subqueryReturnMoreThanOneColumn 及 error-conditions.json 对应条件；AnalysisSuite 的 ScalarSubquery 计划组合用于核对其所持作用域，未将该 suite 的其他规则或 SQL 执行登记为已迁移。固定 Catalyst 测试目录未找到直接覆盖其全部 canonicalization/flags 的独立 suite，相关 C++ 场景从实现推导。

构造字段保持 plan、outerAttrs、exprId、joinCond、hint、mayHaveCountBug、needSingleJoin；普通表达式孩子为 outerAttrs ++ joinCond，references 仍只由 outerAttrs 构成，所持 LP 是独立作用域。nullable 恒 true，Unevaluable 的 foldable 恒 false，不依据子计划常量/行界自行在规划器执行。三个 withNew 接口和普通孩子复制保留其他字段；规范化依源同时规范化 plan/outerAttrs/joinCond、exprId 重置为 0，hint 和两个可选策略标志回默认 None。None 与 Some(false) 在未规范化描述中仍不同。

data_type 只在 plan.schema 为空时抛出源 INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN，保留 number、SQLSTATE 42823 和 Origin；源方法对多列非空计划仍取第一列类型，精确一列检查属于尚未迁入的 CheckAnalysis。C++ 不在这个 getter 偷加另一套分析条件。has_correlated_scalar_subquery 仅遍历普通表达式孩子，不跨入嵌套 LP 计数。0/1/多行运行检查、去关联与 SingleJoin/COUNT 修正规则和 DuckDB Task lowering 均仍待完成。

[LogicalPlanIntegrity](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_integrity.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/logical_plan_integrity.cpp)已按固定 LogicalPlan.scala 的同名 object 接入 canGetOutputAttrs、hasUniqueExprIdsForOutput、checkIfSameExprIdNotReused、validateExprIdUniqueness、validateNoDanglingReferences、validateSchemaOutput。实际读取 LogicalPlanIntegritySuite 两个测试主题及 Optimizer 的 full/lightweight 调用位置。canGetOutputAttrs 保留真实 ScalarSubquery 的零列保护；输出类型检查按完整 ExprId 分组并忽略原生类型之外的 nullability 注释，resolved Union 输出 IDs 按源全局排除。已 resolved 的计划输出仍逐字段过滤 unresolved attribute，不把 resolved 当成每个输出属性都可读的证明。

别名复用检查只处理源 collectFirst 找到的第一个 resolved 普通计划节点及其顶层 Alias 字段；命中但得到 None 时停止，不扩大成递归扫描所有 Alias 或子查询。两项 ID 检查按源先 Alias 复用、后输出类型冲突；引用也先过滤 unresolved，再读取 ID。类型比较保留 DuckDB 完整原生类型/collation/alias 身份，C++ 私有哈希不代替完整 UUID 身份。这些 helper 不保证所有计划/子查询的全局正确性，不能以方法名扩大实际遍历范围。

validateNoDanglingReferences 同样保留 collectFirst[Option[String]].flatten 的首次匹配边界：Command/MultiInstanceRelation 直接匹配 None；否则先 canGetOutputAttrs，再读取 missingInput。已解析、没有缺失输入的根也是匹配 None，不再扫描孩子；未解析或零列 ScalarSubquery guard 不匹配，可以继续检查普通孩子。它不检查独立子查询计划，也不自行补列或插入 Gather。

validateSchemaOutput 按 DataTypeUtils.equalsIgnoreNullability 语义比较按序字段名和类型，不比较 ExprId、qualifier、字段 nullable 和 metadata；名字大小写变化、列顺序/数量及类型变化均失败。嵌套类型、alias 和 collation 身份由 DuckDB LogicalType.EqualsIncludingCollation 保留，并递归比较结构的有效逻辑名字；原生 TUPLE 的显式名字由 TypeAnnotations 按位置承接。metadata/NULL 性不参与这个 schema 校验，不能忽略 TUPLE 的逻辑名称变化；没有另建 Spark 计算类型系统。诊断使用原生类型打印并附前后计划，不承诺 Spark SQL 类型文本字节相同。读取失败继续抛出，不将损坏 schema 当作校验通过。实际核读 DataTypeUtils.scala 代理及 sql/api 的 DataType.equalsIgnoreNullability；固定 Catalyst 与 sql/api 测试目录未找到这两个校验方法的直接调用测试，C++ 场景从固定实现推导。

[command.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/command.hpp)按固定 Command.scala 接入 Command 与 LeafCommand/UnaryCommand/BinaryCommand。保留可覆盖的空 output、producedAttributes=outputSet、stats=Statistics.DUMMY 及 final COMMAND intrinsic pattern，固定 arity 复用正式树机制。stats 不估算孩子，CBO 两种配置相同。已读取 BasicStatsEstimationSuite 的 command DUMMY 场景；没有把其中具体 DDL 命令类登记为已支持。[AnalysisOnlyCommand/KeepAnalyzedQuery及Analyzer末端合同](catalyst-rules.md#handle-special-command)已接永久角色和真实内部消费者；具体命令上下文捕获、[SupervisingCommand原角色](#parameterized-query)已定义；其具体Explain/Describe、PG 命令映射及 eager command 执行仍待移植，不能仅凭这个逻辑家族宣称 DDL 或写表新链路已闭合。

四个v2命令描述ShowTables/ShowNamespaces/DescribeNamespace/ShowTableProperties已按固定源码接入[v2_commands.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_commands.hpp)，其默认属性、输出身份、复制和legacy输出规则归[KeepLegacyOutputs合同](catalyst-rules.md#keep-legacy-outputs)。这不补齐命令目标解析、PG命令执行或其他v2Commands节点。

[catalyst_scalar_integrity](../../modules/query/catalyst/tests/scalar_integrity_test.cpp)覆盖 flags/hint/普通孩子复制、规范化、nullable/foldable、首列/零列错误、相关性作用域、零列输出 guard、源 ExprId 类型冲突/别名主题、UUID 哈希碰撞、Union 忽略与 collectFirst 范围，并通过真实 RuleExecutor 的 ExprId-only 测试钩子验证错误交付。同一测试还覆盖真实 Filter 悬空引用、解析/首次匹配边界、MultiInstanceRelation/Command 豁免、Command 无需孩子统计，以及 schema 注释忽略/名称/顺序/数量/类型/嵌套类型/collation 变化。此 ExprId-only 钩子不是完整 Optimizer；[完整结构校验链](#optimized-integrity)已另行接入，仍不能用它冒充全量 CheckAnalysis。没有执行 JVM suites、标量值计算或多行错误的分布式验证，生产入口不消费这批节点/检查。

<a id="observation-lateral"></a>
## CollectMetrics 与 Lateral 描述

[basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/observation_lateral.cpp)按固定 basicLogicalOperators.scala 接入 CollectMetrics 和 LateralJoin；[LateralSubquery](../../modules/query/catalyst/include/lemo/catalyst/expressions/lateral_subquery.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/lateral_subquery.cpp)按固定 expressions/subquery.scala 接入完整同名表达式描述，归 lemo_catalyst_plans，避免通用表达式库反向依赖 LP。这些类为[PlanHelper 位置检查](#optimized-integrity)提供真实类型依赖，不以名称或 subtree pattern 代替类型识别。

CollectMetrics 保存 name、metrics、child、dataframeId。resolved 惰性检查名字非空、指标非空且全部已解析、普通孩子已解析；不在构造时拒绝空描述，也不在 resolved 里增加指标语义检查。输出、metadataOutput、两个 maxRows 边界来自孩子；指标只参与表达式遍历、输入引用、复制和规范化，不增加关系输出或 producedAttributes。先执行 QueryPlan 的正常规范化，再将 dataframeId 归零；name 保留。继承 UnaryNode 约束及 default stats/distinct-key 访客，无新增 intrinsic pattern 或 ordering 保证。仅字节 default 取普通孩子正字节乘积；Basic default 另按源规则计算普通孩子正行数乘积，清除列/runtime 信息，不因指标输出宽度修改关系估算。

LateralSubquery 保存 plan、outerAttrs、exprId、joinCond、hint；类型是所持计划输出的原生 STRUCT，允许零列，与 ScalarSubquery 的首列访问合同不同。nullable=true、foldable=false；普通孩子为 outerAttrs ++ joinCond，references 只取 outerAttrs。三个 withNew 与普通孩子复制保留其他字段。规范化 plan 和两个表达式序列，exprId=0 并清除 hint；保留 LATERAL_SUBQUERY 与 PLAN_EXPRESSION intrinsic patterns。

LateralJoin 的普通孩子只有 left；right 是 LateralSubquery 表达式，不是第二个普通孩子。仅允许 Inner/LeftOuter/Cross；LeftOuter 使右输出 nullable，但 allAttributes 仍提供原左右输入属性。right.plan.output 记为 producedAttributes，右输出不成为缺失的普通输入。resolveChildren 按左右正常输出（fromNormalOutput）解析，未命中再检查左右 metadata；歧义直接传播。metadataOutput 仍保持源 UnaryNode 普通孩子规则，仅默认透传左侧。childrenResolved 必须同时检查 left 和 right；resolved 再检查全部普通表达式、左右输出 ExprId 不重叠及可选条件为原生 BOOLEAN。无额外行界、排序或唯一键保证；source default 统计只消费普通左孩子，不能把这种估算当作实际 lateral 结果行数的证明。

为支持源 LateralJoin 的覆盖点，QueryPlan.all_attributes 和 LogicalPlan.children_resolved 已设为 virtual；默认实现不变。canonicalization 经 allAttributes 动态取得左右字段作用域。C++ 只适配类型安全复制、惰性缓存和诊断格式，没有将右侧改为普通二元 Join，或引入逐外行计算器。

实际核读 PlanHelper/ExprUtils 的相关调用、上述三个类、QueryPlan.allAttributes、LogicalPlan.childrenResolved，以及三个访客的 default 分支；AnalysisSuite 的 CollectMetrics resolved/canonicalization 场景、ResolveSubquerySuite 的 lateral 去重/歧义/限定名场景和 PullupCorrelatedPredicatesSuite 的 lateral 幂等组合用于核对边界。[catalyst_observation_lateral](../../modules/query/catalyst/tests/observation_lateral_test.cpp)验证描述、解析状态/作用域、输出身份与 NULL 性、复制、规范化、默认访客和基础 virtual 交接。未运行这些 JVM suites；本节不据 LP/独立规则证据推断完整 CheckAnalysis/Optimizer、指标采集或 lateral DuckDB Task 已完成，分析/优化各模块当前进展以对应 owner 为准。实际 native read 门禁已接纳限定 Lateral 输入的 Analyzer/Optimizer Before，After 对尚未降低的 LateralJoin 明确拒绝。

本次逐项复核 basicLogicalOperators.scala:2038–2093 与 subquery.scala:474–503 完整声明，以及 native read Analyzer/Optimizer 的实际 Lateral 分支。补 LateralJoin 的 left/right/joinType/condition 和 LateralSubquery 的 plan/outerAttrs/exprId/joinCond/hint 全量 code/JSON，不再用截断显示或计数替代 Product 字段。ExprId 保 id 与完整 process_id，hint 保原有 native 表示；不承诺 JVM 文本字节格式。PlanParserSuite:798–812 的条件/多 lateral 构造用例已读未运行。

新增超过 25 外部表达式、held plan/完整 ExprId/hint、clone/canonical 及真实门禁断言：无外部引用的独立 Range 右计划可被 Analyzer/Before 接纳，capture 元数据不匹配会拒绝，After 要求已降低。原有 observation_lateral suite 一并验证解析/metadata/GC 交接。本批独立审查未见产品问题。`runs/test-runner/20261201T172448Z-c51d650a/report.json` 的 admission/observation_lateral/module/documentation 已通过；formal 的 held-plan JSON 列名预期误依赖尚未逐项复核的 LocalRelation formatter，已改为同时检查完整 code 中列名和 JSON 中真实 plan/class。该历史 AsOf/Lateral 批次未修复 LocalRelation JSON；当前完整描述与后续验证归[LocalRelation owner](#localrelation-与-multiinstancerelation)。剩余 formal 由 `runs/test-runner/20261201T174707Z-388d962f/report.json` 通过覆盖，产品代码相同，复用前份 admission/observation 成功证据。

<a id="optimized-integrity"></a>
## 优化计划完整性校验链

[LogicalPlanIntegrity](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/logical_plan_integrity.hpp)已按固定 LogicalPlan.scala 接入 validateAggregateExpressions 与完整 validateOptimizedPlan 调用顺序，复用前述 ExprId/schema/no-dangling helper。[PlanHelper](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/plan_helper.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/plan_helper.cpp)对应固定 PlanHelper.scala；[ExprUtils.assert_valid_aggregation](../../modules/query/catalyst/include/lemo/catalyst/expressions/expr_utils.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/expr_utils.cpp)对应固定 expressions/ExprUtils.scala 的 assertValidAggregation。该 ExprUtils 实现归 lemo_catalyst_plans，通用表达式库不反向依赖 Aggregate；ExprUtils 的其他 schema/JSON/XML/求值方法仍未迁移。本批不建立简化 Optimizer，也没有把校验 helper 当作 CatalogManager、Analyzer、CheckAnalysis 或完整优化批次。

PlanHelper 对每个普通 plan.expressions 根按前序收集非法表达式，保留重复项与次序；不会进入表达式所持子查询计划。WindowExpression 仅允许在 Window，AggregateExpression 允许在 Aggregate/Window/CollectMetrics，Generator 允许在 Generate/原生 UDTF 基类。LateralJoin 的聚合例外只有在 condition 和 right.joinCond 均不含聚合时成立；任一谓词含聚合就撤销整个节点的这个例外，而不是仅拒绝谓词中的那一项。

[BaseEvalUDTF](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/udtf.hpp)适配 pythonLogicalOperators.scala 的 BaseEvalPythonUDTF 抽象：保留 udtf/requiredChildOutput/resultAttrs、output 拼接、producedAttributes 与固定模式；PythonUDTF 计算描述替换为原生 Generator 接口。源 EVAL_PYTHON_UDTF 模式名保留为框架标识，不能理解为支持 Python 计算。没有迁入 Python/Arrow evaluator、进程或具体 UDTF；后续 DuckDB UDTF 承接仍须单独绑定和执行验证。

assertValidAggregation 先按序校验 groupingExpressions，再校验 aggregateExpressions。分组表达式中有 AggregateExpression 时先报 GROUP_BY_AGGREGATE；然后检查原生分组类型，最后把未抽出的非确定性分组表达式作为 INTERNAL_ERROR 抛出。聚合参数按普通子树拒绝嵌套聚合，并检查每个参数的确定性；没有在这个 helper 增加聚合 filter 检查。普通 Attribute 在无分组时产生 MISSING_GROUP_BY，有分组但没有语义等价项时产生 MISSING_AGGREGATION，附 expression/诊断用 any_value 文本；不构造或执行 AnyValue 算子。ScalarSubquery 按源码检查 children 非空（不简化成 outerAttrs 非空）和是否为 grouping 项。完整匹配分组表达式后停止下钻；WindowExpression 的特殊分支检查 function.children 和 spec，不偷换为直接检查 function 本身。所有表达式搜索仅限普通孩子。

类型适配由查询语义上下文提供 ExprUtils::GroupingTypeCheck。非空 grouping 未提供 checker 时明确失败；不会跳过检查，也不会选择 Gather。原生实现通过[分组能力检查](../../modules/engine/duckdb/src/grouping.cpp)绑定 NOT DISTINCT FROM、准备原生 collation，并对类型及嵌套类型调用零行原生 hash dispatch；不读取数据或运行用户表达式。它代替 Spark VariantType 专有禁令，不复制第二套计算类型表。只有原生 INVALID_TYPE 被解释为类型不支持；事务、取消、内存、内部、目录等错误原样传播。零行检查证明类型入口可用，不等于所有值或实际聚合执行均已验证；本批另以 DuckDB 原生 SQL 验证 VARIANT 分组代表场景。

[AnalysisException/CatalystInternalError](../../modules/query/catalyst/include/lemo/catalyst/analysis/analysis_exception.hpp)是 C++ 错误传输，保留已迁入条件、SQLSTATE、named parameters 与 Origin，不是完整 JVM AnalysisException/error catalog 的移植。聚合完整性 helper 只捕获 AnalysisException 并转为校验原因；内部错误、原生错误、缺失语义绑定继续抛出。该 helper 的 collectFirst 在首个 Aggregate 检查成功时也停止，不扩大为全树逐聚合或跨子查询验证。

validateOptimizedPlan 的 lightweight 分支仅拒绝 previous.resolved=true 到 current.resolved=false；先前已经未解析的计划不会因这个分支被额外拒绝。full 分支依次检查 current.resolved、特殊表达式位置、ExprId、schema、悬空引用、聚合合法性，并在首个原因后补 previous schema/plan。它不吞读 schema/output 时的异常，不因错误打印而生成替代字段或合法计划。这些方法是完整结构校验合同，不等于已完成 CheckAnalysis 或当前生产链的 SQL 合法性验收。

实际核读 PlanHelper.scala、ExprUtils.assertValidAggregation、LogicalPlanIntegrity 全文、Optimizer full/lightweight 覆盖点、BaseEvalPythonUDTF 抽象、AnyValue 的诊断构造与 QueryCompilationErrors.columnNotInGroupByClauseError/error-conditions.json。对应测试依据为 LogicalPlanIntegritySuite 的身份主题、AnalysisErrorSuite 的嵌套聚合/相关标量主题和 AnalysisSuite 的 CollectMetrics 位置背景；C++ 其他次序/停止边界场景从实现推导，未运行 JVM suites。后端实际核读固定 DuckDB 2.0.0 的 bind_select_node.cpp 分组 collation 分支、VectorOperations.Hash/HashTypeSwitch 和既有比较绑定入口。

[catalyst_plan_integrity](../../modules/query/catalyst/tests/plan_integrity_test.cpp)覆盖分析条件/SQLSTATE/Origin、参数及分组合法性、错误优先级、源作用域与 collectFirst 边界、UDTF/Generate/Window/Lateral 位置、原生能力失败传播、实际 VARIANT 分组，并通过真实 RuleExecutor 测试 full/lightweight 输入及逐规则错误交付。聚合函数和 Generator 夹具仅提供描述，不声称执行这些函数。生产 Optimizer/catalog/规则批次及 CheckAnalysis 尚未接线，现有生产规划入口仍未切换。

<a id="unpivot-node"></a>
## Unpivot 与未解析节点基础

[Unpivot](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/unpivot.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/unpivot.cpp)对应固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 basicLogicalOperators.scala Unpivot 全类。[unresolved_plan.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_plan.hpp)对应 analysis/unresolved.scala 的 UnresolvedNode/UnresolvedLeafNode/UnresolvedUnaryNode：C++ 以形状基类模板和分类接口组合，保持单一 LogicalPlan/TreeNode 身份，output 为空、resolved 为 false。头文件归规划库，不要求通用表达式库反向依赖 LP。

字段按源保存 ids:Option[Seq[NamedExpression]]、values:Option[Seq[Seq[NamedExpression]]]、aliases:Option[Seq[Option[String]]]、variableColumnName、valueColumnNames、child。只要求 ids/values 至少一项定义；None、Some(empty)、嵌套行边界和可选 alias 均参与结构身份。普通表达式遍历按 ids 后接 values 的行顺序展开；改写保持布局并要求 NamedExpression，替换孩子保持全部参数。metadataOutput 明确为空，UNPIVOT 为 intrinsic pattern；固定 LogicalPlanVisitor 没有 Unpivot 专用 case，因此沿源 generic default，不新增访客类别。

`can_be_coercioned` 保留短路顺序：values 定义且非空、全部 value 已解析、ids 定义且全部 id 已解析；不额外要求孩子 resolved。`values_type_coercioned` 只在此前提下比较首组各位置与其余组相同位置的类型，不执行 Cast。Source DataTypeUtils.sameType 委托 DataType.sameType（忽略 NULL/metadata，字段名按分析配置比较）；本项目计算类型由 DuckDB 决定，适配为保留原生完整类型/collation/alias，并用 DuckDB Identifier 的字段名相等规则递归比较 Schema 附件。既有完整性 schema 比较仍默认精确名字，不因这个调用改成大小写不敏感。

保留源节点的阶段边界：空首组时谓词可能真、较短后组会越界拒绝、较长后组的额外列不由此谓词检查；值宽度/名字数量等 SQL 合法性属于后续 Analyzer/CheckAnalysis，不能在节点构造中提前增加另一套条件。实际读取 TypeCoercionBase.UnpivotCoercion 与 Analyzer.CleanupAliases 的调用点，两条独立规则已接入，见[UnpivotCoercion](catalyst-rules.md#unpivot-coercion)及[CleanupAliases](catalyst-rules.md#cleanup-aliases)，完整 Analyzer 尚未闭合。[ResolveUnpivot 的 Expand 降低](catalyst-rules.md#resolve-unpivot)已有独立规则与固定点验证；PG adapter、原生 Expand lowering 和完整 Task 执行仍待接通。

[catalyst_unpivot](../../modules/query/catalyst/tests/unpivot_test.cpp)验证上述 None/空/分组布局、解析短路、类型就绪与转换分离、原生字段名与 collation、普通表达式复制、metadata 输出边界、clone/hash/孩子替换。对应上游依据为 UnpivotParserSuite 的单值/多值/alias 节点形状及 DatasetUnpivotSuite 的缺列/无值/不兼容类型和非法参数主题；源码谓词未找到独立直接测试，C++ 阶段边界断言从固定实现推导。没有运行上游 parser/JVM suite，也不以该合同测试宣称 Unpivot SQL 已可执行。

<a id="object-plans"></a>
## ObjectProducer/ObjectConsumer 与对象 Schema 节点

[object.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/object.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/object.cpp)移植固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 logical/object.scala 中 ObjectProducer、ObjectConsumer、DeserializeToObject 和 SerializeFromObject 四项完整规划合同。C++ 通过 ObjectProducingNode<Base> 组合真实节点基类与类型接口；它可组合 UnaryNode 或 ObjectConsumer，保留一份 LogicalPlan/TreeNode。分类依靠实际类型，供 CleanupAliases 等规则消费，不能用节点名字或 pattern 假装接口成立。

ObjectProducer 的 output 是 outputObjAttr 单列，producedAttributes 仅含该属性。ObjectConsumer 保留 UnaryNode/ReferenceAllColumns，构造时要求 child.output 恰好一列；inputObjAttr 从孩子输出取得，references 由全部输入列决定，即使 serializer 为空或仅含常量也不能丢掉对象输入。两者的组合继续分别拥有输入引用与输出产出事实。

DeserializeToObject 的 Product 表达式顺序为 deserializer、outputObjAttr，复制要求第二项仍为 Attribute；替换孩子保留两项字段，DESERIALIZE_TO_OBJECT 为 intrinsic pattern。SerializeFromObject 保存 Seq[NamedExpression] serializer，输出按顺序取 toAttribute；表达式改写仍要求 NamedExpression，复制孩子重新检查单列输入，SERIALIZE_FROM_OBJECT 为 intrinsic pattern。它不继承 producer 的 producedAttributes，沿源默认合同。输出 Schema/metadata/身份复用既有 Attribute/QueryPlan；诊断 JSON 暴露构造字段，沿现有 C++ 树渲染规则，不充当传输或持久计划协议。节点不提前强制表达式与输出类型一致或补输入列，后续完整分析与原生绑定仍负责合法性。

此层的单一对象字段使用 DuckDB 原生类型描述，编码/解码计算由后续原生表达式和 Task backend 承担。本增量不提供 Java/Scala Class、Encoder、Any callable、JVM 对象执行或通用 C++ row/value serde。AppendColumns、[MapPartitions/MapElements](#object-mapping-description)及[AppendColumnsWithObject](#object-tail-contracts)已有各自 LP 描述；不能据同名节点或 PP 定义推断对象执行已接通。[CleanupAliases](catalyst-rules.md#cleanup-aliases)消费上述真实类型，分析链与实际执行准入仍归各自 owner。

实际读取固定 object.scala 的上述合同与 AppendColumns/AppendColumnsWithObject 的依赖，ObjectSerializerPruningSuite 的 SPARK-26619 提供 SerializeFromObject 剪裁的使用背景；未找到四项节点合同的独立直接 suite。[catalyst_object_plan](../../modules/query/catalyst/tests/object_plan_test.cpp)从固定实现推导单列输入拒绝、空/常量 serializer 引用、普通表达式顺序/形状、复制/hash/孩子替换、metadata、具体 pattern、未修补缺失输入和 producer+consumer 组合身份。该测试为 Schema/树合同 UT，没有运行对象序列化优化规则、JVM suite、PG SQL 或 Task 数据路径。


<a id="deserialize-object-source-contract"></a>
### DeserializeToObject 逐项源码合同

本目标重新完整核读固定 object.scala:36–88 的 CatalystSerde/Producer/DeserializeToObject，以及 QueryPlan 的 Product 表达式收集与 references、LogicalPlan/UnaryNode 默认行数、metadata 和约束。三 Product 字段为 deserializer/outputObjAttr/child；只有最后一项是逻辑 child，前两项按顺序参与表达式改写。ObjectProducer 保单列 output 和 produced 集合，节点不带 ObjectConsumer 的单列输入断言；允许未解析 deserializer，不能用构造时强制输出与表达式类型一致替代后续分析/消费者资格。code/JSON 继续完整保三字段，不以短诊断截断。

[既有 CatalystSerde adapter](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/map_partitions_description.hpp)使用显式 ObjectEncoderPlan 元描述。本轮将 generateObjAttr 调整为严格先取 deserializer/dataType，再取 runtimeClass/isPrimitive，最后读取原生 annotations 并构造 fresh `obj` 属性；每个 encoder accessor 在该 helper 中只读取一次。消除原先提前验证 class 与 C++ 参数未固定求值顺序的差异，缺类型和实际 class 元数据错误直接透传，不从 native 类型猜 primitive。共享 helper 的其他已存 companion 继承该顺序修正，但不因此重复登记其完整合同已复核。

已有 SparkStrategies::BasicOperators 可构造 DeserializeToObjectExec；该 PP 的代码生成 doConsume 仍显式拒绝，默认 SparkPlanRDDBackend::deserialize_to_object 仍抛缺后端错误，没有 native 实现安装。native Analyzer 与 Optimizer Before/After 在该 LP 节点处明确要求 qualified native expression/RDD physical consumer 后拒绝；本轮不增加对象行 serde、JVM Encoder、PP 或 Task 后端。

实读 EliminateSerializationSuite 的 back-to-back serialization/object-change 场景以及本地 EliminateSerialization、ColumnPruning 消费；native 规则保既有较严格的 identity/annotations/nullable 资格，未把纯同类型改写成任意 codec 互逆证明。新增断言源码覆盖 helper 的读取次数/失败顺序、primitive 与表达式 nullable 分离、嵌套 annotations/fresh 身份、UnresolvedDeserializer 默认绑定、三字段完整诊断和三阶段准入拒绝。固定 object/QueryPlan/LogicalPlan/optimizer objects/EliminateSerializationSuite 五文件 hash 与索引匹配；用户禁止编译和测试，本增量仅源码；十文件冻结差异经独立静态审查无可操作问题，审前后 HEAD 与差异 hash 一致。实际为独立上下文、共享 checkout，没有源码/机器隔离，不能复用历史对象合同通过报告证明当前制品。


<a id="serialize-object-source-contract"></a>
### SerializeFromObject 逐项源码合同

本目标完整重核固定 object.scala:42–44/67–107 的 serialize helper、ObjectConsumer 与两字段 SerializeFromObject。serializer 保有序 NamedExpression 列表（含重复及空列表），child 是唯一逻辑 child；output 逐项 toAttribute，保实际 ExprId/qualifier/metadata/nullable。表达式改写仍须 NamedExpression，child 替换重新检查恰一列输入；不要求 child 本身带 ObjectProducer 标记，不在节点构造时读取 serializer 类型或伪造 resolved。ReferenceAllColumns 只引用 child 全输出，常量/空/foreign serializer 不改变这条源码合同，不能把该引用集合视为表达式执行资格。

[节点实现](../../modules/query/catalyst/src/plans/logical/object.cpp)修正短诊断为源非空序列方括号和 `... N more fields`，零/负上限不产生多余逗号，空序列仍省略。完整 code/JSON 保 serializer 全列表与 child，不受短显示限制；表达式具体文本、JSON 与错误渲染沿 native 适配，不声明 JVM 反射格式逐字相同。既有[serialize adapter](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/map_partitions_description.hpp)只调用一次 encoder.namedExpressions 后构造节点，不访问 deserializer/Class/schema；新纯元信息夹具补该顺序、错误透传及默认 ObjectConsumer 拒绝的断言。

native Analyzer 与 Optimizer Before/After 对此 LP 明确抛缺 qualified native object serializer physical consumer 的异常，空 serializer 同样不绕过。已有 SerializeFromObjectExec::do_execute/do_consume 仍直接报 definition-only，未新增对象编码、行 serde、PP 或执行路径。实读 ObjectSerializerPruningSuite 的 SPARK-26619/嵌套 serializer 场景及现有 ObjectSerializerPruning、CleanupAliases、EliminateSerialization 消费，不将规则/对象计算一并计为本项翻译交付。

新增断言源码保列表重复与顺序、实际输出元信息、未解析 named serializer、ReferenceAllColumns 缓存重建、clone/tag、完整诊断和三阶段真实拒绝。固定 object、ReferenceAllColumns、QueryPlan、TreeNode、API StringUtils、optimizer objects 及 ObjectSerializerPruningSuite 七文件 hash 与索引匹配。用户禁止编译/测试，本增量十文件冻结快照经独立静态审查未发现可操作问题，审前后 HEAD/差异 hash 一致。审查采用独立上下文、共享 checkout，没有源码或机器隔离；保留历史报告但不作本制品运行通过证据。


<a id="append-columns-source-contract"></a>
### AppendColumns

同一 object.hpp/.cpp 按固定 object.scala 保留 AppendColumns 的 func、argumentClass、argumentSchema、deserializer、serializer、child：输出为 child.output ++ serializer.toAttribute，普通表达式序列为 deserializer 后接 serializer，默认 producedAttributes 保持空，pattern 为 APPEND_COLUMNS。复制、改写、结构身份保留非表达式字段，serializer 必须仍为 NamedExpression。没有加入 Gather、物化或 C++ 计算。

必要后端适配：source func/Class 保显式受管元描述，原 NativeScalarCallable/LogicalType 构造作为有界后端适配保留；StructType 使用 PlanSchema 与既有 native 类型/annotations。[不可变 native callable](catalyst-expressions.md#native-callable)不是 JVM Any=>Any 的普遍实现，opaque 对象不取得执行资格。func 不是普通表达式孩子；改写编码表达式不能改写它。QueryPlan.deterministic 与固定源码一样可覆盖；此节点额外承接原生 callable 的 volatile/consistent 事实，避免 backend 函数的不确定性被隐藏。没有持有连接、C++ 调用函数指针或复制引擎 kernel。

实际核读固定 logical/object.scala 的 AppendColumns/AppendColumnsWithObject 和 execution/objects.scala 中对应 Exec；本增量仅移植 AppendColumns 规划描述，不包含 Exec、对象 lowering、PG adapter 或完整 Task 执行。测试 [catalyst_callable_cleanup](../../modules/engine/duckdb/tests/callable_cleanup_test.cpp)核对字段布局、输出/引用、复制/hash、函数 callsite 身份、局部改写、实际类型清理跳过及后端确定性；并非对象执行 suite。


本目标逐项重核固定 object.scala:317–382 的三个 companion 入口及六字段 node。显式 ObjectEncoderPlan 入口保默认空 inputAttrs 与调用者有序绑定，覆盖源三种形状；本轮固定 class → schema → input deserializer → UnresolvedDeserializer(inputAttrs) → output namedExpressions 的观察顺序，每个 accessor 只读一次。input provider 或绑定校验失败不访问 output encoder，output provider 真实错误透传。没有从 child 派生默认 inputAttrs，没有在构造 unresolved AST 时读取 native function/deserializer 类型。

短诊断补齐 argumentSchema 与 serializer 列表：schema 按 StructType 继承 Seq 的实际 TreeNode 分派使用方括号/字段截断，空 schema 省略，StructField 文本不读取 metadata；非空 serializer 保方括号、零/负/正上限及精确省略数量，空序列省略。同文件 schema 纯文本 helper 同步纠正 TypedFilter 原先误按 StructType.toString 不截断的差异；两个节点均按字段序列独立应用 maxFields，code/JSON 继续保完整六字段，不随短显示截断。类型名/表达式文本及 full metadata formatter 限制仍按 native 差异记录。

native Analyzer 与 Optimizer Before/After 在 AppendColumns 节点处明确拒绝缺 qualified object-append physical consumer；已有 AppendColumnsExec::do_execute 仍直接报 definition-only。本次不新增 PP、对象函数求值、行 serde 或 PG/Task 接线。EliminateSerialization 仅在既有 identity codec/类型/annotations 证明成立时转为 AppendColumnsWithObject；不把 native 同类型当任意 encoder 互逆证明，后续节点的实际消费者资格仍独立检查。

新增断言源码保默认/显式绑定、跨 encoder 观察顺序/首失败、重复 serializer 追加与输出元信息、表达式字段角色、NamedExpression 拒绝、普通多列/零列 child 复制、身份/clone/tag 与完整及短诊断、三阶段真实拒绝。上游依据为固定 object、TreeNode/API StringUtils、StructType/StructField、optimizer objects、EliminateSerializationSuite 的同/异对象 AppendColumns 案例；未运行上游 suite。用户禁止编译/测试，九文件冻结快照经独立静态审查；schema 的 Seq 分派差异及受影响的空 serializer 断言已修正并完成复审，无剩余可操作问题。最终 HEAD/差异 hash 审前后相同；实际为独立上下文、共享 checkout，无源码/机器隔离，不复用历史 callable 测试证明本制品运行通过。


<a id="append-with-object-source-contract"></a>
### AppendColumnsWithObject 逐项源码合同

本目标完整重核固定 object.scala:385–398 与 ObjectConsumer/ReferenceAllColumns。四 Product 字段为 func/childSerializer/newColumnsSerializer/child；只有 child 是逻辑孩子。output 与普通 expressions 分别按原列表后接新列表，保重复及全部 Attribute 身份/metadata/qualifier/实际 nullable，但两个列表边界仍独立参与 equality、复制和诊断，不能用扁平输出替代 Product。节点只有 ObjectConsumer 身份，inputObjAttr/references 来自恰一列的 child，即使两组 serializer 为空或仅含常量也不丢对象输入；不要求孩子带 ObjectProducer marker，不添加 APPEND_COLUMNS intrinsic pattern 或默认行数证明。

[现有实现](../../modules/query/catalyst/src/plans/logical/object.cpp)已保上述字段/角色；本轮补短诊断遗漏的两组 serializer，按源 TreeNode.argString 各自省略空列表并独立截断，零/负上限保精确省略数量。full code/JSON 保函数身份、两个完整有序列表及 child，不随短诊断截断。相同扁平输出但不同列表分组仍不等价；human display 本身可以因源空列表省略而相同，不作为等价键。原生函数/文本渲染与错误类型保 native 差异，opaque function 不提供执行资格；无 JVM 函数调用或对象行 serde。

native Analyzer 与 Optimizer Before/After 在本节点明确抛缺 qualified native object-append physical consumer 的异常；已有 AppendColumnsWithObjectExec::do_execute 仍直接报 definition-only。实读 EliminateSerialization 的源同/异对象 AppendColumns 案例及本地 identity codec 证明：降低时原 serializer 与新增 serializer 分开传入，同一函数描述及 serialize.child 保留；该规则/PP 的运行正确性不由本 LP 静态复核推定。

新增断言源码保两组边界/重复输出/元信息、ReferenceAllColumns、单列输入拒绝、未解析 named serializer、复制/改写及 NamedExpression 角色、hash/clone/tag、各组零/负/正上限及空组诊断、三阶段真实拒绝。固定 object、ReferenceAllColumns、TreeNode/API StringUtils、optimizer objects 和 EliminateSerializationSuite 六文件 hash 与索引匹配。用户禁止编译/测试，九文件冻结快照经独立静态审查未发现可操作问题，审前后 HEAD/差异 hash 相同。实际为独立上下文、共享 checkout，无源码/机器隔离，不复用历史对象测试报告证明当前制品运行通过。


<a id="pivot-node"></a>
## Pivot 待降低描述

[Pivot](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/pivot.hpp)与[实现](../../modules/query/catalyst/src/plans/logical/pivot.cpp)按固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 basicLogicalOperators.scala 同名 case class 保留 groupByExprsOpt、pivotColumn、pivotValues、aggregates、child。None 与空 group 列表不同；表达式 product 按该字段顺序遍历，group 改写必须仍是 NamedExpression。resolved 恒 false，metadataOutput 为空，PIVOT 为 intrinsic pattern。未添加分析期 SQL 合法性检查、聚合计算、Gather 或物化。

输出先计算 pivotAgg，再拼 group.toAttribute：一个 aggregate 时列名取 value.toString，多 aggregate 时按 value-major 顺序取 value + "_" + aggregate.sql。每次 output getter 都按源创建新生成属性，不缓存或稳定化 ExprId；生成列 root nullable=true、metadata 为空，原生 aggregate 返回类型及嵌套 Schema 附件保留。C++ 诊断与字面量打印沿既有 Expression/native Value，不承诺 Spark 类型/SQL 字节完全相同。

实际核读固定 LogicalPlanVisitor、SizeInBytesOnlyStatsPlanVisitor、BasicStatsPlanVisitor 与 DistinctKeyVisitor 的 visitPivot：均选择对应 default，而非 BasicStats 的 size-only fallback。因此 CBO 保留孩子全已知的正行数乘积，未知则未知；size-only 不传播行数，二者不传播列统计；唯一键 default 为空。保留源正值过滤，包括零行孩子经该默认估算得到乘积 1 的行为，不在此加入特殊修正。

[catalyst_resolve_aliases](../../modules/query/catalyst/tests/resolve_aliases_test.cpp)覆盖 None/empty、output 顺序/命名/每次 fresh ExprId、原生复杂 Schema 注释、空列表、复制/hash、改写 Named 边界、真实访客、CBO 开关/未知行数及别名规则只改 group 字段。上游 DataFramePivotSuite 的 multiple aggregations、preserves aliases、groupby column definition 场景已读取，属于最终 SQL 行为目标；当前只是节点及分析合同验证，未运行该 suite、ResolvePivot、PG SQL 或原生 pivot 执行。


## ReturnAnswer 规划根标记

固定 basicLogicalOperators.scala 的 ReturnAnswer 已核读并按原结构接入 [return_answer.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/return_answer.hpp)：真实 UnaryNode，output 与 maxRows 委托 child，其他行为保持源继承合同；不额外保留 ordering 或发明新的消费/执行权限。它用于规划阶段识别 take/collect 的根，不能据该描述宣布结果收集 API 已完成。复制、表达式字段及诊断输出遵从永久 LP；默认 visitor 继续承接该节点，不人为赋予统计或唯一键特殊规则。

[spark_planner](../../modules/query/execution/tests/spark_planner_test.cpp)验证该节点及其在 [SparkStrategies 逻辑链接路径](spark-plan.md#sparkstrategyplanlater-与-sparkplanner-公共路径)中的作用；具体根 Limit/TopK 策略和生产 collect/take 尚未迁入。


<a id="join-statistics"></a>
## Join 的 size-only 统计与 distinct-key 传播

[正式访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SizeInBytesOnlyStatsPlanVisitor.scala:111–129` 与 `DistinctKeyVisitor.scala:102–123` 移植 Join 分派，复用永久 ExtractEquiJoinKeys/ExpressionSet/Statistics，不在 JoinSelection 增加估算公式。

size-only 的 LeftSemi/LeftAnti 直接返回完整 left.stats 值，保留 rowCount、attributeStats、isRuntime，也不读取右侧。具体 Inner、LeftOuter、RightOuter、FullOuter 的 equi Join，任一侧已知 distinct key 是该侧 extracted join keys 的子集时，新建仅含 size 的 Statistics，累加两侧中 sizeInBytes > 1 的项；两项都不满足时结果为 0，没有最小值钳制。其余路径保持原 default 的正大小乘积（空乘积 1）。Cross 不进入具体 Inner 分支。BigInt 计数不截断成 64 位；新建结果不保留输入的行数/列统计/runtime 事实。

distinct-key 的 Semi/Anti 返回左键；普通 equi 的 guard 按 left.nonEmpty || right.nonEmpty 短路。具体 Inner 两侧均在 join keys 上唯一时合并两侧证明；只有右侧满足唯一条件时，Inner/LeftOuter 保留左侧全部既有证明；只有左侧满足时，Inner/RightOuter 保留右侧证明；FullOuter/Cross 等回到空证明。判断方向始终为 distinct key ⊆ extracted join keys，不能反转，也不能只因存在某个联合唯一键就忽略缺失列。size-only 的 exists 只有访问到候选 distinct key 时才 canonicalize join keys；distinct visitor 则在 guard 成立后按源先构造 rightJoinKeySet、再构造 leftJoinKeySet，异常与读取次序不提前。

必要适配：[DefaultLiteralFactory](../../modules/query/catalyst/include/lemo/catalyst/expressions/default_literal_factory.hpp)是既有 ExtractEquiJoinKeys 原生 Literal.default 工厂类型的公共低层别名。原 extractor 的嵌套别名保持兼容，DistinctKeyOptions.default_literal 及 StatisticsOptions.distinct_keys 将同一依赖贯穿访客；没有新增 value evaluator。JoinSelection 捕获配置时将自身显式工厂复制到其统计快照，保障嵌套 NULL-safe Join 使用同一类型默认值语义。直接调用 stats/distinct_keys 的 owner 仍须在需要 NULL-safe keys 时提供工厂；缺失/类型错误/提供者异常沿原 extractor 明确传播。默认普通等值键不需要工厂。原生类型全集的默认值提供者尚未接入生产。

NULL-safe 的 extracted keys 是 Coalesce 与 IsNull 表达式，bare attribute 的唯一性不能凭数学等价自行当作这些表达式的子集；只有真实 extracted-key 证明才命中源分支。现有统计 optional 缓存及 distinctKeys lazy cache 的生命周期保持不变：配置/工厂不会刷新此前成功缓存；统计失效不重置唯一键缓存。失败后允许重试，调用方负责绑定环境与查询快照一致性。

实际核读固定 `DistinctKeyVisitorSuite.scala:116–150` 的 Semi/Anti、Inner 双侧、左右外、缺联合键及 Cross 断言，`BasicStatsEstimationSuite.scala:349–377` 的 SPARK-39851 CBO-off 大小求和断言。[catalyst_join_statistics](../../modules/query/catalyst/tests/join_statistics_test.cpp)覆盖这些主题及源码衍生的单侧/严格子集、0/1、BigInt、所有 size-only outer 分支、字段保留/丢弃、配置关闭、NULL-safe 工厂/精确证明、求值次序和错误传播；并通过真实 Distinct → 嵌套 Join 组合验证证明与估算交接。[spark_join_selection](../../modules/query/execution/tests/join_selection_test.cpp)验证无 hint 的嵌套 Join 自动选型、嵌套 NULL-safe 工厂贯穿及必要物理准备。不宣称运行了上游 JVM suites。

`BasicStatsPlanVisitor.scala:77–79` 已接入[JoinEstimation 主估算器](#join-estimation)；估算 None 时才以相同配置调用 size-only 访客，不用其结果冒充有行数的 CBO。[Aggregate/Project CBO](#project-aggregate-estimation)已接入；其他未迁统计分支、默认配置/类型能力服务、完整 Optimizer、生产安装及 AQE/Stage/恢复仍未闭合。本节只关闭 Join size-only/唯一键依赖，不等于完整统计/CBO 或端到端 SQL 已移植。


<a id="unary-statistics"></a>
## Project、Aggregate 与行数边界统计

[正式统计访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)按固定 Spark 4.0.1 `SizeInBytesOnlyStatsPlanVisitor.scala:34–48,61–71,84–101,131–145,149,178–185` 接入 Project/grouped Aggregate 的 unary 行宽比例、global Aggregate 单行，以及 GlobalLimit/LocalLimit/Offset/Tail 的独立分支。[EstimationUtils.get_output_size](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/statistics.cpp)对应固定 `EstimationUtils.scala:122–129`：rows>0 时乘原生行宽，否则返回 1；计数保持 BigInt，宽度继续使用既有 DuckDB 类型布局/avgLen 适配，不复制 Spark SQL 类型宽度表。

Project/grouped Aggregate 先取输入行宽，再取输出行宽，最后读孩子 stats，以 childBytes×outputWidth/inputWidth 做整数比值；结果 0 提升为 1，只返回 size，不传播 rowCount/列统计/runtime。global Aggregate 不读取 child.stats，固定 rows=1 并由输出字段计算大小，零列仍有 8 字节行开销。Distinct 继续调用同一 unary helper，而不是另设估算公式。

GlobalLimit/Tail 先原生求值边界、读孩子 stats，再取输出，known child rows 使用 min(childRows,limit)，unknown 使用 limit。Offset known 使用 max(childRows-offset,0)，unknown 使用 0。三者用 child.attributeStats 计算输出大小，但新建结果只含 size/rows，列统计与 runtime 不传播；不能因为孩子 bytes 与估算行数不匹配就复制 bytes。LocalLimit 同样先求值、再读取孩子 stats，即使 limit=0 也读取孩子；零时返回 size=1/rows=0，非零复制孩子的 bytes、总 rows、runtime，仅清除列统计。源 BasicStatsPlanVisitor 对这些行数边界直接 fallback，因此同一路径也适用于 CBO 配置；不等于其他 CBO 估算已完成。

必要适配：StatisticsOptions.constant_evaluator 使用 [ConstantEvaluator](../../modules/query/catalyst/include/lemo/catalyst/expressions/constant_evaluation.hpp)，与 ConstantFolding::Evaluator 保持同一类型及 ConstantEvaluation 的 evaluated/not_foldable/failed 结果，不新增计算回调协议。已折叠 INTEGER Literal 仅读取 DuckDB Value；非字面量必须由调用方提供原生 evaluator，失败原样抛出，not_foldable 或非 INTEGER/NULL 明确拒绝，不作 C++ 运算、强制转换或保守常量替代。实际 evaluator 可复用 CatalystExpressionCompiler.evaluate_for_folding，绑定及生命周期由完整 Task/查询 owner 拥有。配置仍只影响首次成功统计缓存；失败可以补齐原生 provider 后重试。

实际核读固定 `BasicStatsEstimationSuite.scala:205–248,415–436` 的 Offset、Local/GlobalLimit、Tail 已知行数及0边界，并确认测试会分别开关 CBO、失效缓存后比较完整 Statistics；`349–377` 的 grouped Aggregate 在 size-only Join 中的间接证据。没有把默认 CBO 的 ProjectEstimationSuite 或用 getOutputSize 生成期望值的调用冒充 size-only 专项验证；Project/global Aggregate、未知 rowCount 和错误次序由本地源码衍生夹具覆盖。未运行 Spark JVM suites。

[catalyst_unary_statistics](../../modules/query/catalyst/tests/unary_statistics_test.cpp)覆盖改变/清空输出行宽、零大小、全局及分组聚合、BigInt、已知/未知边界、avgLen 参与估算但不传播、runtime 与列统计、provider 缺失/失败/返回类型、缓存重试，以及 eval→child.stats→output 的错误次序。[catalyst_constant_folding](../../modules/engine/duckdb/tests/constant_folding_test.cpp)使用同一真实 DuckDB evaluator 将原生 Cast 作为统计 limit，并验证非法 Cast 错误传播。OneRowRelation 的 maxRows=1 不等于它的 Statistics 含 rowCount；行数未知时仍按源 limit 分支处理，不擅用另一个合同补值。

[ProjectEstimation/AggregateEstimation](#project-aggregate-estimation)已按原独立模块接入，仍保留事实不足时的 size-only fallback；[Sample 比例统计](#sample-statistics)已接入；[ScriptTransformation](#script-transformation) 已有永久节点与统计分派；[WithCTE/CTE 节点](#cte-operators)已接入主计划统计/唯一键分派；CTE 分析、内联/复用与执行规则仍待接通。默认 evaluator/session 安装、完整 Analyzer/Optimizer、实际 SQL/Stage/Worker 交接也未闭合，不以本节静态估算及原生常量夹具宣称完整统计或分布式执行已完成。


<a id="sample-statistics"></a>
## Sample 比例统计与十进制上下文

[visit_sample](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)按固定 Spark 4.0.1 `SizeInBytesOnlyStatsPlanVisitor.scala:157–165` 移植，`BasicStatsPlanVisitor.scala:27–28,95` 的 fallback 使用同一路径，保留传给 child 的 CBO 配置。先以 Double 计算 upperBound-lowerBound，再读取孩子 bytes、做十进制乘法和 ceil，仅在结果等于 0 时将 bytes 改为 1；随后再次读取 child.rowCount，已知才缩放，未知保持未知。结果只含 size/可选 rows，不传播列统计或 runtime。withReplacement 不另外影响公式，也不以 maxRows 为估算值封顶；源码允许的 epsilon 负比例和略大于1的比例不被重写或额外钳制。

[EstimationUtils.ceil_count_product](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/statistics.cpp)是原 `ceil(BigDecimal(count) * ratio)` 的语言/后端接缝，只处理规划计数。已实际核读 Spark `EstimationUtils.scala:72`，以及 Spark 所用 Scala 2.13.16 的 [BigDecimal.scala](https://github.com/scala/scala/blob/v2.13.16/src/library/scala/math/BigDecimal.scala) 的 exact(BigInt)、apply(BigInt)、Double decimal 构造和乘法：左侧计数按 max(34,计数十进制位数) 确定上下文精度，乘法 HALF_EVEN 舍入后才 CEILING 到整数；不能改成精确有理数的最终 ceil，也不能先将 count 转成 Double。

必要类型适配明确保留：Scala 的 Double 入口通过 JDK Double.toString 生成十进制文本，本后端按已确定的 DuckDB 类型职责使用固定 DuckDB Value::DOUBLE(ratio).ToString。C++ 对这个引擎生成的有限数文本仅读取符号、十进制位及科学指数，用既有 BigInt/私有 HALF_EVEN 辅助完成规划计数的上下文运算；不实现 SQL decimal 类型、值 codec 或用户表达式计算。这个入口不承诺与所有 JDK 版本的文字化结果逐字或中间十进制数值等价，比例文字化不同可能改变估算值；其余计数精度/乘法舍入/ceil 保持源机制。未用固定宽度 SQL DECIMAL 替代任意精度规划计数，也未增加运行时 JVM 依赖。

非有限比例没有十进制表示，明确报错；即使 count=0 也先拒绝非有限比例，不把 Infinity×0 伪装为零。调用顺序保持先 child.stats.sizeInBytes 再转换 ratio，因此孩子统计失败先传播；这不改变 Sample LP 对 replacement Infinity 的源构造域。科学指数与 subnormal、signed zero、负乘积的 ceil 均在同一接缝处理。Source 的 size==0 修正只作用于 bytes，不将未知或负 rows 改写为0。

实际核读固定 `BasicStatsEstimationSuite.scala:251–260` 的 120 bytes/10 rows×0.5→60/5，以及未知 rows×0.11→14/未知；其 `checkStats:415–436` 分别开关 CBO 并失效缓存。未找到0/1/>1、epsilon-negative、非有限、大计数和 HALF_EVEN 边界的源统计专项，这些由本地源码衍生夹具覆盖，不登记为已运行上游 suite。[catalyst_sample_statistics](../../modules/query/catalyst/tests/sample_statistics_test.cpp)覆盖上述边界、CBO 子配置/两次 stats 读取、列/runtime 丢弃、Double 边界相减、科学指数、subnormal、77位计数和正负 ceil；固定十进制夹具区分 HALF_EVEN 两种 tie，以及中间舍入使最终结果尾数为6、精确有理数直接 ceil 却为7的情况。参考整数期望值按独立 decimal 上下文计算固化，不调用被测 helper 生成断言。

[spark_join_selection](../../modules/query/execution/tests/join_selection_test.cpp)另验证采样估算改变自动广播的较小侧选择，同时保留待规划的 Sample LP。本节不证明真实 Sample 任务、随机数分区/重试语义、数据结果或分布式布局；SampleExec/Stage/Task 原生接线、其余 CBO、默认生产安装仍未闭合。统计只读元数据，不派发数据任务或执行原生采样。


<a id="project-aggregate-estimation"></a>
## ProjectEstimation、AggregateEstimation 与 Alias 列统计

[ProjectEstimation 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/project_estimation.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/project_estimation.cpp)与 [AggregateEstimation 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/aggregate_estimation.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/aggregate_estimation.cpp)分别对应固定 Spark 4.0.1 的 `ProjectEstimation.scala:23–40`、`AggregateEstimation.scala:24–75`。它们归既有 plans/statsEstimation，不把估算塞入 JoinSelection 或原生 Task。estimate 返回 optional<Statistics>；BasicStatsPlanVisitor 按原 `42–43,85–86` 在 None 时才惰性进入 size-only，传给孩子的查询配置保持不变，不将 CBO 全局关掉。

Project 先用 rowCountsExist 检查孩子 rowCount，再读取 childStats。共享 alias 统计追加到 child 列统计序列之后，AttributeMap 以 ExprId 做 last-wins 合并，再按 Project.output 过滤。结果复制 childStats，仅替换 bytes 与列统计，保留 rows/isRuntime；空输出/零行沿 getOutputSize 保持最小正字节。没有行数时返回 None，常量 alias 不因此提前求值。

Aggregate 先读取孩子统计、检查全部 grouping 都是 Attribute 且具有 distinctCount/nullCount，再执行 rowCountsExist。即使前者不足仍按源执行行数检查；不因 deterministic 函数或 Alias 可追到 Attribute 就扩大源 grouping 资格。合格时将每键 NDV 加上（nullCount>0 时的）一个 NULL 组，用 BigInt 相乘；有分组再以孩子 rows 封顶，无分组固定一行，包括空输入。输出列统计只取孩子已知统计和 shared alias 的映射，不缩放其 NDV/nullCount/histogram，也不凭聚合函数名生成 SUM/COUNT 等结果统计。结果新建 Statistics，runtime 为默认 false，与 Project 复制孩子不同。事实不足返回 None；异常不伪装成 None。

[EstimationUtils](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)的 row_counts_exist/get_alias_stats 对应 `EstimationUtils.scala:30–31,83–99`。前者顺序短路 forall，空列表为 true。后者仅扫描顶层 Alias：Attribute alias 且原列有事实时先复制完整 ColumnStat；否则只有 foldable 且 deterministic 的 child 才原生求值。NULL 常量给 NDV=0、无 min/max、nullCount=输出rows；非NULL 常量给 NDV=1、min=max=原生值、nullCount=0。即使 Project 输出 rows=0，非NULL常量仍按源保留 NDV=1。新常量统计无 histogram、version=2；Attribute alias 则保留原列全部字段/版本。重复 ExprId 的追加覆盖顺序由 AttributeMap 承接，不改成列名或结构身份。

必要类型适配：常量求值复用 StatisticsOptions.constant_evaluator/ConstantEvaluation；Literal 只读 DuckDB Value，其他常量由真实 CatalystExpressionCompiler.evaluate_for_folding 提供。缺失 provider、not_foldable、返回类型与原表达式不符或原生失败明确传播，不将这些能力/绑定错误当作普通事实缺失。常量求值后读取 DuckDB 单列 TupleDataLayout 的默认数据宽度填写 avgLen/maxLen，不用字符串实际 payload 长度替代 source defaultSize；固定 v2.0.0 的 VARCHAR 数据宽度为24字节（top-level heap-size字段8 + string descriptor16），已核读 `tuple_data_layout.cpp:82–112`，不误写为仅descriptor的16字节；行宽仍沿既有 VARCHAR/BLOB descriptor 适配。规划层只操作统计计数与原生只读值，不求用户表达式或建立另一套类型/UDF规则。

实际核读固定 `ProjectEstimationSuite.scala:30–62,134–163` 的 Attribute alias、空输入、NULL/非NULL常量统计，`AggregateEstimationSuite.scala:76–137` 的 NDV乘积/上界、global/empty 和 NULL组；独立源码核对还读取了两个完整 Suite。原 type-width 断言按 DuckDB 布局适配，不冒充 Spark 类型宽度相同。上游 JVM suites 未运行；这些 Suite 未覆盖的 None/fallback、runtime区别、配置/短路、常量错误、非确定性和重复 ExprId 由本地源码衍生夹具补证。

[catalyst_project_aggregate_estimation](../../modules/query/catalyst/tests/project_aggregate_estimation_test.cpp)验证这些合同、完整列字段/版本/histogram、grouping资格、BigInt、已知/未知行数、共享 alias 和错误边界。[catalyst_constant_folding](../../modules/engine/duckdb/tests/constant_folding_test.cpp)通过真实 DuckDB Cast 验证 CBO alias 的 min/max/NDV/长度及零行输入下的求值失败；不以受控 callback 夹具替代原生证据。原 Project/Aggregate/Distinct/单输入统计测试也消费正式 visitor。缓存/失效继续遵守 LogicalPlanStats 原合同，没有按配置另建并行缓存。

[UnionEstimation](#union-estimation)已独立接入；[FilterEstimation](#filter-estimation)已接入；[JoinEstimation](#join-estimation)已接入；仍未完成：其余统计辅助、完整配置/绑定环境和默认生产安装，以及完整 Optimizer/CBO join reorder、AQE/Stage/恢复。两个 estimator 的实现和局部验证不证明所有 native 类型/函数、完整 SQL 或生产规划器已经闭合。


<a id="union-estimation"></a>
## UnionEstimation 与原生边界比较

[UnionEstimation 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/union_estimation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/union_estimation.cpp)按固定 Spark 4.0.1 `UnionEstimation.scala:30–127` 迁入 plans/statsEstimation。BasicStatsPlanVisitor 沿固定 `BasicStatsPlanVisitor.scala:99–101` 调用该模块，保留 optional 返回与惰性 size-only fallback；原估算器在正常取事实成功后始终返回 Some，即使 rowCount 未知也不以 size-only 代替列统计计算。

先对所有孩子的 bytes 求和，再以 rowCountsExist 顺序检查全部 rowCount，全部已知时才逐项求行数和。行数缺失不阻止后续列统计；所有求和保持 BigInt，不把零大小提升为1、不按 ExprId 去重孩子。同一孩子出现三次仍计算三次。输出的名字/ExprId/元信息/合并 NULL 性由已有 Union.output 按首分支身份提供，不新建第二个输出模型。

min/max 和 nullCount 分别按 children.output.transpose 的列位置操作，名称或 byName 标记不改变该算法；按名规则必须事先将输入映射到位置。两类过程均先筛选所有合格位置，再计算所有选中位置，保留源取事实/异常次序。min/max 要求输出类型有资格且每个孩子的对应属性均具有完整边界；严格 lt 才替换，因此相等时保留先出现的值。没有增加 min<=max 检查，源 Suite 的 Double 输入本身包含反向区间。nullCount 完全独立：不要求 min/max 或相同类型资格，但该位置每个孩子都必须有 nullCount。缺失某类事实仅丢弃该类摘要，不补零、不仅合并已知孩子。

最终按属性合并 min/max 与 nullCount，新建 ColumnStat/Statistics，只保留这三项列事实与 bytes/可选 rows。输入的 distinctCount、avgLen/maxLen、histogram、ColumnStat版本及 runtime 不继承；列版本沿源新建对象为2。列估算完成前的事实或绑定错误直接传播，不能当作未知统计吞掉。空孩子/零列在构造域下分别遵从空和/空列；空 Union 仍 unresolved，这不证明合法 SQL/可执行 Union 已完成。

必要类型适配：Spark 的 numerical/date/timestamp/ANSI interval 白名单映射到固定 DuckDB 对应标量类型，包含原生 signed/unsigned 及128位整数、浮点、Decimal、Date、多精度 Timestamp/TZ 和 Interval；未扩到 VARCHAR/BOOLEAN/TIME/集合/未知自定义类型等 min/max 家族。这是统计摘要资格，不限制这些类型的查询执行，也不增加 Gather。nullCount 仍适用于不合格的 min/max 类型。

值排序直接调用固定 DuckDB Value::operator<，没有通过 Double、中间字符串或 C++ 自定义比较复制 SQL 运算。实际核读 DuckDB v2.0.0 `value.cpp:2106–2108`、`value_operations/comparison_operations.cpp:75–88,199–224`：原生比较遇到不同类型会尝试 force-cast，因此适配在实际比较前要求两值都与 Union 输出原生类型（含 collation）匹配，错误明确拒绝，不让列统计成为第二个类型转换入口。首个边界值按源直接赋值，单孩子不会调用比较器；该保护不是所有统计输入值的完整类型验证器。DATE/Timestamp/Decimal/Interval 均以原生带类型 Value 提供；不搬入 Spark PhysicalDataType/类型表。NaN、Infinity 和 signed zero 的排序由 native 比较拥有，不据此宣称所有 JVM/后端的排序等价或完整类型资格已经证明。

实际核读固定 `UnionEstimationSuite.scala:27–169` 的 size/rows、不同名字与 ExprId 的位置映射、12类边界和字段丢弃；独立源码核对另读取完整 Suite 的 `172–215` 缺 min/max、`218–261` 缺 nullCount。`BasicStatsEstimationSuite.scala:314–327` 的三次同输入及 CBO 开关断言已独立核对；上游 JVM suites 未运行。源统计 Suite 未覆盖的未知行数、缺整个列事实、非合格类型、runtime、空构造域、NaN/zero及错误次序由本地源码衍生夹具补证。

[catalyst_union_estimation](../../modules/query/catalyst/tests/union_estimation_test.cpp)验证上述机制、原生标量家族实际比较、uint64大值精度、NaN/首个相等 signed-zero、绑定错误不隐式转型、筛选/合并阶段次序、BigInt、空域和 CBO 配置；[catalyst_union](../../modules/engine/duckdb/tests/union_test.cpp)消费正式 visitor 与原生绑定表达式，验证既有节点/缓存合同。Union→Project→Aggregate 的组合夹具验证属性映射继续可用，而没有 NDV 时 Aggregate 仍按原路径 fallback。这里只计算规划统计，不执行真实 Union 数据、Shuffle、PG 或完整 Task；Filter/Join CBO、默认配置/Analyzer/Optimizer 安装、AQE/Stage/恢复仍未闭合。


<a id="filter-statistics-support"></a>
## FilterEstimation 依赖：ColumnStatsMap 与 ValueInterval

主估算器还依赖 In/InSet 永久表达式；两者的描述与原生编译已接入对应验证，[OptimizeIn 规则](catalyst-rules.md#optimize-in)已独立接入，[FilterEstimation 主消费者](#filter-estimation)已接入；固定源码、原始集合与执行集合合同、OptimizeIn 及原生绑定顺序见[表达式依赖核查](catalyst-expressions.md#in-expression-dependencies)。Like/Contains/StartsWith/EndsWith 在固定 FilterEstimation 的 unsupported 分支返回 None，不是本估算器必须先补齐的表达式家族。

[ColumnStatsMap 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/column_stats_map.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/column_stats_map.cpp)对应固定 Spark 4.0.1 `FilterEstimation.scala:875–927`；[ValueInterval 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/value_interval.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/value_interval.cpp)对应固定 `ValueInterval.scala:25–94`。两者属于 plans/statsEstimation 的永久依赖，未将它们当作完整 FilterEstimation；[直方图公共辅助](#histogram-estimation-support)已接入；[主估算器的谓词分派与更新标志](#filter-estimation)已接入对应验证，其他未迁统计仍待完成。

ColumnStatsMap 保存不可变 originalMap 与按 ExprId 更新的 mutable overlay。contains/get/at 和 hasCountStats/hasDistinctCount/hasMinMaxStats 优先读取更新，更新是整份 ColumnStat 覆盖，不逐字段补原值。output_column_stats 只遍历 originalMap，保留原 Attribute 代表；新增但不在原图中的 overlay 键可查询，却不新增到输出。调用原始 ColumnStat.update_count_stats(before,after,updated)，实际缩放分子使用旧计数，更新值决定门禁并提供其他字段；不能改为在 updated stat 上调用。输出不回写 overlay；row=0 时清空整图属于外层 FilterEstimation，helper 本身不抢该职责。这是每次估算的局部状态，不是共享统计权威。

ValueInterval 保留 Numeric/Default/Null 三类。工厂先处理 VARCHAR/BLOB 的 Default，再判断任一边界缺失而返回 Null，最后才转换 Numeric。Default.contains 恒真，Null.contains 恒假；Numeric 使用 toDouble 后的原始 min<=value && max>=value。is_intersected 先匹配 Default（包括 Default×Null 为真），再匹配 Null，最后 Numeric 使用 Double.compareTo。实际核对 [Java 17 Double 比较合同](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Double.html#compareTo(java.lang.Double))，保留 NaN 排在普通值之后、signed zero 有序的语言原语；不能用同一种 comparator 统一 contains 与 overlap。

intersect 的 Default 分支返回无 min/max；Numeric 用原始 <= 选择较大下界/较小上界，再按显式目标类型依次恢复。源注释要求调用方先保证重叠，本方法不新增重叠/区间顺序校验；Null/未知子类型等其他组合明确报 unsupported pair。Double 范围抽象有意近似，宽整数超过2^53可能丢失低位，不能把该规划估算当成精确数据过滤或约束证明。

[EstimationUtils.to_double/from_double](../../modules/query/catalyst/src/plans/logical/statistics.cpp)对应固定 `EstimationUtils.scala:131–155` 的语言/后端转换接缝。数值/Boolean 用 DuckDB Value::DefaultCastAs；Date 与 Timestamp 各精度/TZ 变体先用固定 SDK 的 DateValue/TimestampValue 等 getter 读取其自身 epoch 单位，恢复时由原生整数 cast 和 Value::Numeric 构造相同目标类型。已核读 DuckDB v2.0.0 `value.cpp:1444–1506,1966–1995` 及 `timestamp_base.hpp`，不混用秒、毫秒、微秒和纳秒。NULL/类型不匹配或未支持转换明确拒绝，没有新建 SQL 值计算/row codec。

必要差异明确保留：原生整数 cast 使用固定 `numeric_cast.hpp:79–86` 的 nearbyint，而 Scala 原码用 toInt/toLong 等截断；原生 Boolean 非零为真，而非 Scala 的 double.toInt==1；Decimal 恢复使用原生目标 precision/scale，而非不带目标域的 Decimal(double)。例如当前原生环境0.5→INTEGER为0，1.6→2；这些是 DuckDB 类型规则适配，不宣称逐值等价 Scala 转换。

合法原生大整数/Decimal 端点转 Double 可能近似到本类型域之外，例如 BIGINT 最大值近似为2^63。恢复时仅在 Double 等于该原生类型端点的 Double 近似时，使用 DuckDB MinimumValue/MaximumValue 恢复端点；类型极值由引擎提供，没有 C++ 类型宽度/数值范围表。时间戳的整数 epoch 沿同一端点恢复。其他越界值继续使用原生 cast 并报错，不把任意非法值钳制进类型域；这只是规划边界近似的恢复，不改变 SQL Cast 算子。特殊日期/Infinity、自定义类型 alias 及全原生类型全集未作通用验证。

实际核读固定 `FilterEstimationSuite.scala:860–884` 的三类列统计能力门禁；独立源码核对另登记顺序 AND/重叠/计数缩放的相邻 Filter 用例，未把它们当依赖模块已经接线的执行证明。未找到独立 ValueIntervalSuite，Default×Null、NaN/zero、非法 intersect、ExprId 覆盖及 old numerator 等边界由本地源码衍生夹具验证。上游 JVM suites 未运行。

[catalyst_filter_statistics_support](../../modules/query/catalyst/tests/filter_statistics_support_test.cpp)覆盖上述状态、缩放、区间和真实 SDK 转换，检查原始键与代表保留、新增 overlay 不输出、未知/小计数门禁、重复输出不修改状态、Numeric/Default/Null/未知分派、NaN和zero的两种比较、类型恢复与溢出，以及合法极值的 Double 往返。既有 Statistics 的任意精度舍入测试继续覆盖被复用的计数缩放。[Filter 主估算器](#filter-estimation)已消费这些依赖；本节的依赖测试仍不证明 Filter SQL、Task 或生产配置已闭合。


<a id="histogram-estimation-support"></a>
## 直方图区间占比、裁剪与重叠辅助

[EstimationUtils 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/statistics.hpp)的 num_bins_holding_range、trim_bin、get_overlapped_ranges 及嵌套六字段 OverlappedRange，与[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/estimation_utils_histogram.cpp)对应固定 Spark 4.0.1 `EstimationUtils.scala:158–423`。它们复用已有 Histogram/HistogramBin 值对象，属于 plans/statsEstimation，不另建直方图模型、synopsis 服务或 SQL 行计算器。

num_bins_holding_range 保留源搜索和断言顺序：范围在整体直方图内、同点不得两端均 exclusive、选中的 lower bin 不得在 upper bin 之后。upper inclusive 选最后覆盖 bin、exclusive 选首个；lower 规则相反。退化 bin 优先占比1，普通单点占比1/NDV，其他范围按宽度比例并以1封顶；跨 bin 由两个边界部分与中间完整 bin 数相加。没有新增 NDV>0 门禁或将 shared-edge 单点视为只属于一个 bin。

trim_bin 依次匹配 bin 包含请求范围、请求下界落在 bin 中、请求上界落在 bin 中、bin 被请求范围包含。单点结果为 NDV=1、height÷原NDV；非单点 NDV=ceil(原NDV×宽度比例) 后转 Long，height 乘比例。histogram_assert 以运行期 logic_error 表达源断言，Release 构建也不移除，不用 C++ assert 中止服务进程。空 bins 的 numBins 先由安全索引访问报错，源同样先读 bins.head；不将它登记为合法直方图接受条件。

这里的 Double→Long 是内部规划计数的源语言原语，保留 NaN→0 及越界饱和后才做安全 C++ cast；已核读 [JLS17 narrowing conversion](https://docs.oracle.com/javase/specs/jls/se17/html/jls-5.html#jls-5.1.3)。它不属于用户 SQL 类型转换，与上一节 DuckDB fromDouble 的职责不同；没有修改原生 SQL Cast 或在本地计算用户表达式。代码避免 Long最大值先转Double近似为2^63后产生未定义 C++ cast。零 NDV 及非有限比例继续遵从源 IEEE 运算/分支，不用未授权的统计清洗或概率钳制改写结果。

get_overlapped_ranges 先分别筛掉双方不与请求范围相交的 bin，再按左 bin 外层、右 bin 内层做原始配对；每对内部先裁剪左、再裁剪右，保留四个 overlap 分支的原顺序。左偏/右偏的端点接触显式给双方 NDV1、rows=各自height/NDV；普通重叠按双方宽度分别缩放。包含分支保留被包含一侧的完整 NDV/height。因此严格位于另一 bin 内的单点仍可能使另一侧 ratio=0，不能统一改成单点双方NDV1。结果按配对顺序追加，不排序或去重，重复退化 bin 产生的相同点范围全部保留。

OverlappedRange 的 lo/hi/leftNdv/rightNdv/leftNumRows/rightNumRows 均为 Double，C++ 只调整字段命名，不提前将 NDV 转回整数。Histogram.height 是等高 bin 的行数，并非在 helper 中再求总表行数；这组函数只消费统计元数据，不读取数据表、派发 Task 或搬运表数据。

实际核读固定 `JoinEstimationSuite.scala:133–272` 的五组完整有序 overlap 断言及直接 trim 断言：包含、裁剪点、重复倾斜点、不同倾斜点、同点请求四配对。独立源码核对登记 `FilterEstimationSuite` 的等值/开闭边界/连续范围直方图最终统计作为后续消费者依据，不能据此声称本项目 Filter/Join estimator 已接线；Filter 的实际消费者与验证见[主估算器](#filter-estimation)。未找到 EstimationUtilsSuite 或 numBins 的直接上游测试；零NDV、非法范围、内部单点ratio0、非整数ceil、NaN/Long边界由本地源码衍生夹具补证，JVM suites 未运行。

[catalyst_histogram_estimation](../../modules/query/catalyst/tests/histogram_estimation_test.cpp)覆盖这些原断言与边界，显式验证结果顺序/重复项、开闭端点、四重叠分支、点处理差别、assert失败及内部计数转换。既有 Statistics/ColumnStatsMap/Project/Union 测试继续验证 Histogram 值对象的复制、保留或丢弃。本节只关闭直方图公共辅助依赖；[FilterEstimation 主体](#filter-estimation)已接入，[JoinEstimation](#join-estimation)已接入；实际统计采集、完整 CBO/默认生产安装及 AQE/Stage/恢复仍未闭合。


<a id="filter-estimation"></a>
## FilterEstimation 主估算器

[接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/filter_estimation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/filter_estimation.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `FilterEstimation.scala:30–863` 接入既有 plans/statsEstimation；[BasicStats 访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)实际调用该估算器，None 时才使用原 size-only fallback。C++ 将每次估算的可变状态封装在内部 Estimator，公共静态 estimate 与已有 Project/AggregateEstimation 接口一致，不共享 overlay，不新增优化框架或全局状态权威。

构造时先取得 childStats 与 ColumnStatsMap；rowCount 缺失返回 None，已知时 unsupported 选择率默认100%。计算输出行数后，零行明确清空全部列统计，非零调用原 ColumnStatsMap 缩放；getOutputSize 使用原生输出宽度。成功结果复制 child Statistics，仅替换 size/rows/attributeStats，保留 runtime。CBO 关闭仍走原 size-only 估算，不保留无依据的行数/列统计/runtime，不因估算资格不足生成 Gather。

| 固定源码分支 | 采用的合同 |
|---|---|
| 82–119：AND/OR/NOT | AND 先左后右、不以零概率短路；OR/NOT 禁止写 overlay，但可读取此前更新；De Morgan 与双 NOT 使用 update=false；NOT NULL 为0；NOT 未知仍未知，不能先按1再求反；单条件最终概率边界保留 NaN |
| 133–224、361–368：谓词分派 | Literal、Attribute/Literal 等值/范围双方向、Literal-only In、InSet、leaf 的 NULL check、双列比较；不在统计模块计算任意 foldable 或解释 SQL 字符串 |
| 224–349：NULL/等值 | NULL 只对 LeafNode 孩子的直接 Attribute 估算；异常 nullCount 按源裁剪；等值先更新 overlay，再检查原 NDV/histogram，返回 None 也不撤销更新 |
| 383–441：IN | 数值先按 ValueInterval 筛选非 NULL，缺 min/max 为0；按源先 maxBy 再 minBy；String/Binary 直接使用原始 hset.size，保留其中 NULL 与 collation-equivalent 原值的计数，不拿运行时集合大小替代 |
| 454–637：数值范围/直方图 | no/complete overlap 不更新；partial 才更新边界、NDV/nullCount；开闭比较保存 Literal 本身，不±1；直方图先算当前整个有效范围，再算 datum/子范围，消费已迁入 numBinsHoldingRange |
| 653–856：两列 | count/minmax 门禁、NULL 限制 complete overlap、NULL-safe 特殊不相交条件；partial 固定1/3，保留 nullCount，先更新左再更新右；不把经验值重设计为另一套相关性模型 |

数值资格适配到 DuckDB numeric/Boolean/Date/Timestamp 各精度，转换继续使用既有 to_double 与原生类型规则；VARCHAR/BLOB 的区间/范围限制保留。未资格的额外原生类型不虚构数值选择率；已有数值资格中的真实转换错误不吞成 None。Like/Contains/StartsWith/EndsWith 属于原 unsupported 分支。源码依赖优化前置条件，例如 NULL-safe literal NULL 应由前序规则变成 IsNull；这里不冒充已接入完整默认规则批次/Analyzer。

共享 [ceil_count_product / decimal_ratio_to_double](../../modules/query/catalyst/src/plans/logical/statistics.cpp)维护规划计数的 Scala BigDecimal 左操作数上下文（max(34,数字位数)、HALF_EVEN）适配。原 Sample 专用名称改为通用名称，Sample 的算法不变。行数和两列 NDV 使用 BigInt count×Double 比例；单列范围先将 NDV 转 Double、做 Double 乘法，再把乘积转十进制 ceil，不能将两条顺序统一。NULL 比例保留整数分子/分母至上下文除法舍入后，再交原生 Double 转换，避免大计数先转成 Infinity/Infinity。有限 Double 文字化沿已声明的 DuckDB primitive 适配，不宣称全部字面值逐位等价 JDK；这些是统计元数据计算，不是 SQL 值内核或 row codec。

[估算器验证](../../modules/query/catalyst/tests/filter_estimation_test.cpp)使用真实原生比较绑定和受控统计叶，比较直接 estimate 与实际 stats 入口，覆盖源等值/反向比较、AND/OR/NOT/NULL、IN 上界、原始字符串集合、两列部分/完全/无重叠、leaf 限制、均匀/倾斜直方图、未知行数与列统计、runtime/零行清空，以及等值更新后 None、AND 零概率仍访问右侧。还覆盖 Boolean/Date/Decimal/毫秒 Timestamp、NaN 错误路径、400位计数、十进制上下文与二进制 halfway、单列 Double NDV 与行数十进制乘法的可观察差别，并让 AggregateEstimation 实际消费过滤后的行数/列统计。源基础和直方图断言来自实际核读的 FilterEstimationSuite（含零行用例不检查列统计的局限）；新增边界是本地源码衍生断言，JVM suites 未运行。

[Filter 合同](../../modules/engine/duckdb/tests/filter_test.cpp)同步验证已知行数的 conservative CBO 与既有缓存/size-only 行为，[Sample 统计](../../modules/query/catalyst/tests/sample_statistics_test.cpp)复验共享计数原语；已有区间/覆盖层/直方图测试仍分别承担依赖合同。静态独立复核不代替运行结果。这一增量是统计模块及既有访客接线，不是正式 SQL/统计采集或生产 CBO 验收；[JoinEstimation](#join-estimation)已接入；完整默认 Optimizer/BindingEnvironment/配置及生产入口、Stage/AQE/恢复仍未闭合。


<a id="join-estimation"></a>
## JoinEstimation 主估算器

[接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/join_estimation.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/stats_estimation/join_estimation.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `JoinEstimation.scala:31–359`；[BasicStats 接线](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)实际调用并在 None 时委托 size-only 访客，保留子树的同一配置，不用 Basic default 访客额外制造行数。公共静态 estimate 与其他估算器一致，每次内部实例持有独立左右快照及键统计，无第二份全局规划状态。

构造无条件先取左 stats、再取右 stats，包括 semi/anti 与不支持的 JoinType。支持 Inner/Cross/LeftOuter/RightOuter/FullOuter、LeftSemi/LeftAnti；其他 None。semi/anti 随后只要求左行数，再读取左统计、按原生输出宽度重建结果，保留左列统计但不继承 runtime；这与[既有 size-only semi/anti 直接返回左 Statistics](#join-statistics)的职责不同。rowCountsExist、ExtractEquiJoinKeys、完整键资格收集、左右 distinctKeys 查询、cardinality 计算按源顺序执行；不能因左唯一或初始零行跳过右侧唯一性。

仅两侧都是 AttributeReference 且各自有 NDV/nullCount 的键进入估算，表达式键、NULL-safe 生成的 Coalesce/IsNull 键不擅自当作普通属性键。初始 cardinality 上界由双方/单方唯一性决定，否则为行数乘积；每一对使用原左右统计，所有相交对都写 keyStats，行数取各对最小估算值，不除多个 NDV 的乘积。初始/中途 card=0 才停止后续 pair 估算。临时 keyStats 保留结构 Attribute 相等与哈希、左写后右写，结束后才转换 ExprId-keyed AttributeMap；不提前合并或改成只保留决定最小行数的一对。

| 固定源分支 | 采用的合同 |
|---|---|
| 227–252：NDV | ceil(BigDecimal(leftRows×rightRows)/maxNDV)，新键 NDV=minNDV、null0；maxLen 双方皆有才取min，avgLen 双方皆有才先 Long 加法再/2；新 ColumnStat 使用默认 version |
| 255–297：直方图 | 原有 overlap 顺序；仅当前 hi 与紧邻前一 hi 不同才增加 NDV，每一项都增加 card；每项先做 Double 乘除，再按 BigDecimal 初始0的34位 HALF_EVEN上下文累计，最后 ceil；左右分别保留原直方图 |
| 71–146：等值输出 | Outer 下界按源公式；零输出清空列统计；inner=0 时补相应 NULL；inner=乘积时传播完整输入 map；partial Outer 保留相应侧，FullOuter 传播原 map；普通更新只筛有 count stats 的输出属性，非键用所属侧原行数缩放 |
| 148–156：无 equi | 包括 Outer 都按笛卡尔积，不另套 Outer 下界；原列统计整体传播，零行也不借用 equi 的清空分支 |

共享 [ceil_count_ratio、DecimalSum、null_column_stat](../../modules/query/catalyst/src/plans/logical/statistics.cpp)是统计元数据语言/后端原语：商保持整数至上下文舍入，DecimalSum 每步加法保持34位精度后再最终ceil；不是 C++ SQL decimal 类型或数据计算内核。平均长度用定义良好的 unsigned 运算保留 JVM Long 溢出后除2的行为。NULL 列长度用 DuckDB TupleDataLayout 默认槽宽（例如 VARCHAR 为24），不搬 JVM 默认长度；直方图边界用既有 typed to_double 获取原生数值/epoch，避免把原生日期显示字符串误作数值。Double 文字化仍是已声明的 native primitive 适配，不宣称逐值等价 JDK。

[主体验证](../../modules/query/catalyst/tests/join_estimation_test.cpp)比较直接 estimate 与实际 stats 入口，覆盖普通 NDV、Outer 的零/部分重叠、semi/anti、五组完整直方图（行数1200/1410/1800/2000/48050，左右交换、各自 histogram 保留）、四种唯一性组合、NULL-safe/computed key 门禁、未知行数与不支持类型的严格 fallback、keyless Outer 零行传播、长度缺失/版本/Long溢出，以及构造/semi 读取事件。新增源码衍生用例还验证右侧唯一性必读、初始零行仍读唯一性、键估算早停、重复左键的最后覆盖与各pair读取原统计、12类单行等值键、400位商、直方图 decimal 而非 Double 累加及 HALF_EVEN 进位。

源依据实际核读 JoinEstimation.scala 全文、JoinEstimationSuite 的普通/直方图/类型与fallback断言、StatsEstimationTestBase 和 BasicStats 的唯一性场景。原 tests 对部分统计采用自身结果作期望或缺少NULL矩阵的限制没有当作独立证明。没有运行 JVM suites；非 AttributeReference 的其他 Attribute 实现、同 ExprId 不同结构键最后折叠顺序、所有扩展类型/alias 和任意浮点边界仍无通用运行认证。

[旧 Join 合同](../../modules/query/catalyst/tests/join_test.cpp)/[size-only 与唯一键](../../modules/query/catalyst/tests/join_statistics_test.cpp)同步验证其边界：没有叶统计仍传递原叶错误，缺行数才回退；CBO关闭不改原策略。该增量只闭合所列统计机制与现有访客接线，[CostBasedJoinReorder](catalyst-rules.md#cost-based-join-reorder)已迁入独立规则；完整统计采集、默认 Optimizer/前置批次、配置/BindingEnvironment、生产入口及 Stage/AQE/恢复仍未闭合，不能从估算 fixture 声称真实 Join SQL 或集群执行已迁移。


<a id="predicate-subqueries"></a>
## ListQuery 与 Exists

[ListQuery](../../modules/query/catalyst/include/lemo/catalyst/expressions/list_query.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/list_query.cpp)与[Exists](../../modules/query/catalyst/include/lemo/catalyst/expressions/exists.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/exists.cpp)对应固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `sql/catalyst/.../expressions/subquery.scala:517–563,591–620`。具体逻辑子查询继续归 `lemo_catalyst_plans`，复用现有 PlanExpression/SubqueryExpression；计划是独立作用域，不是普通表达式 child。普通 children 保持 outerAttrs 后接 joinCond，references 只来自 outerAttrs，deterministic 同时依赖子计划，两类均 Unevaluable。

ListQuery 保留 plan/outerAttrs/ExprId/numCols/joinCond/hint：child_outputs 按源 take(numCols)，负数取空、超过实际列数则截断；只有 numCols>1 才形成该前缀的结构类型，其余值（包括0和-1）仍读取计划第一列的类型。resolved 的额外限制只有 numCols!=-1，不加正数或 schema 上界限制。空计划在标量分支保留访问错误，在多列分支可形成空结构。nullable 默认明确拒绝独立访问；固定 `SQLConf.scala:5246–5254` 的 legacy 开关默认 false，开启后返回 false，不能按各列 nullable 猜测结果。Exists 的 Predicate 类型是 BOOLEAN，nullable 恒 false。

两类 with_new_plan/outer_attrs/hint 保留其余源字段；普通 child 替换保留原 outer/join 分割。沿既有树 API 校验固定 arity，不另定义可变形子查询 children。canonicalization 先规范计划，再规范 outer/join，ExprId归零并丢 hint；ListQuery 保留 numCols。查询级 legacy 配置以构造快照适配 SQLConf，复制和规范化时保留，但不作为源 case-class 的新结构字段；跨配置仍由既有 BindingEnvironment/缓存隔离合同负责。

四族 Scalar/List/Exists/Lateral 的 C++ hint 入口区分 raw 输入与内部认证快照：公开原构造输入和 `with_new_hint` 继续复制 HintInfo 的原生值，截断外来 shared control block；`hint()` 保持原 const shared 引用接口，重复读取同一内部对象。`owned_hint()` 按值返回既有 `QualifiedNative<shared_ptr<const HintInfo>>` 封闭 token，内部 withNewPlan/outerAttrs、普通孩子复制及 clone 直接复用该 token，保留同一 owned payload/control block。PullupCorrelatedPredicates、RewriteNonCorrelatedExists 与 NormalizePlan 的实际重建也传递 token；没有指针注册表或通用 shared-pointer 豁免，原 Origin、孩子和 plan 校验仍先于 raw hint 资格准备。固定 [Spark subquery.scala](https://raw.githubusercontent.com/apache/spark/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/subquery.scala) 的 case-class copy 保留现有 hint，专门 canonicalization 才清除 hint；普通 NormalizePlan 保留 hint，不能与 canonicalization 混同。[原直接夹具](../../modules/query/catalyst/tests/predicate_subquery_test.cpp)补严格内部身份、四族 copy/clone、外部 raw replacement 和 alias control block 持实际 PlanningRoot 的隔离断言。此配套已实现、未构建/未运行，不外推其他 native leaf 的身份或 SQL 执行能力。


多列结果沿现有 PlanSchema 的 DuckDB STRUCT/TUPLE 和 TypeAnnotations：按位置保留原名字、计算类型、nullable、metadata 及嵌套附件，不引入另一套类型系统。大小写冲突/重复及空名字沿已有位置类型政策，不因检测到重名而重命名或拒绝；这不是声称 DuckDB 类型构造器必然拒绝重名。仅访问前 numCols 列，不给去关联后额外输出附加原始 IN 查询类型。这里不计算 IN/EXISTS，不增加单任务/Gather 或数据序列化。

[直接验证](../../modules/query/catalyst/tests/predicate_subquery_test.cpp)覆盖字段/复制/hash/结构身份、各类 numCols、默认/legacy nullable、native 多列及重复名位置注释、模式位、canonical hint/ExprId/计划与表达式错误次序，并经已有通用 companion 方法确认相关/非相关子查询作用域。上游实际核读 `AnalysisSuite.scala:1721–1742`、`ResolveSubquerySuite.scala:34–57`、`BinaryComparisonSimplificationSuite.scala:234–263`、`ExpressionParserSuite.scala:139–143` 及相关 SubexpressionElimination 场景；它们是分析/优化/解析组合断言，不是上述所有 accessor 的直接测试，JVM suites 未运行。[InSubquery](#in-subquery) 永久节点及原生类型绑定已接入；子查询分析/去关联/物理 lowering 和 PG SQL 生产入口仍未接通；这些描述与门禁测试不构成 IN/EXISTS SQL 执行证明。

<a id="script-transformation"></a>
## ScriptTransformation

[节点/Schema](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/script_transformation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/script_transformation.cpp)对应固定 Spark 4.0.1 `ScriptTransformation.scala` 全文。保留 script、output、child、ioschema 四字段及 ScriptInputOutputSchema 的九字段：输入/输出 row format、serde class、serde props、record reader/writer class 与 schemaLess。属性序列保序且保留重复键，optional 的缺失与空值不混同。它是规划元信息，无脚本启动、行 serde 或第二个计算引擎。

按源 QueryPlan Product 字段提取，output Attributes 也属于 expressions；ReferenceAllColumns 使 references 仍为全部输入，输出改写要求保留 Attribute 形态。复制、结构比较/hash 与诊断 JSON 覆盖全部 schema 字段，JSON 仅是计划诊断。[访客](../../modules/query/catalyst/src/plans/logical/logical_plan_visitors.cpp)的 basic 与 size-only 分派均走各自 source default，不能混用；basic 已知零行孩子仍由源正值乘积给出 Some(1)，未知行数保持 None。distinct keys 回退为空。

实际核读节点、QueryPlan 表达式字段机制、两个 StatsPlanVisitor 的对应分派与 default，以及 DistinctKeyVisitor；源 PlanParserSuite 的 schemaLess/默认字符串/显式输出仅作为字段来源，不宣称已移植 parser。[catalyst_script_transformation](../../modules/query/catalyst/tests/script_transformation_test.cpp)验证所有字段身份、复制/表达式改写、完整输入引用、JSON 控制字符、统计正/零/未知与 distinct keys。[NonJoin 下推](catalyst-rules.md#push-predicate-through-non-join)已消费真实类型白名单。未接入脚本 Task 后端或 PG parser/SQL 路径。

<a id="cte-operators"></a>
## CTE 永久节点

[cte_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/cte_operators.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/cte_operators.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `plans/logical/cteOperators.scala` 全文建立六个节点及 CTEInChildren 组成机制。它们为 ColumnPruning、CTE 分析与优化提供永久结构，不是递归执行实现。

- UnionLoop 保留 id、anchor、recursion、可选 limit，沿已有 UnionBase 继承输出合并/约束，不获得具体 Union 的 UNION pattern。UnionLoopRef 保留 loopId、output、accumulated；new_instance 对每个位置独立分配属性身份。
- CTERelationDef 保留 child、原子生成的 id、originalPlanWithPredicates 和 underSubquery。resolved 时输出 child.output，否则为空。两种 self-reference 惰性查询仅查 ordinary child 树：CTERelationRef 须同时满足同 id 与 recursive；UnionLoopRef 只匹配同 loopId。复制重新建立惰性缓存。
- originalPlanWithPredicates 是完整 `(plan,predicates)` 可选 tuple，参与结构相等/hash；按固定 QueryPlan.scala 的 Product/Iterable 提取，它不属于 ordinary expressions/children，不随普通改写进入。不能为方便谓词优化而让历史快照变成第二棵可改写输入树。
- CTERelationRef 保留 cteId、显式 resolved、output、isStreaming、statsOpt、recursive。new_instance 先逐位置分配，再经按 ExprId 的 AttributeMap 最后写入映射；重复 ExprId 的位置最后共享同一个新属性代表，包括最后位置的属性元信息。此合同与 UnionLoopRef 的逐位置新身份不同。
- WithCTE 的 ordinary children 顺序为全部 cteDefs 后接主 plan；with_new_plan 保留定义。output、maxRows、maxRowsPerPartition、basic/size-only Statistics 和 distinct keys 均取主 plan；统计不能乘入定义，也不丢弃主计划已有 attribute/runtime 字段。CTEInChildren 用 C++ 基类组合沿原机制在每个普通孩子外放 WithCTE，不改变承接节点职责。
- UnresolvedWith 保留唯一 ordinary child、保序/可重复命名的 SubqueryAlias 定义和 allowRecursion。命名定义为 inner_children，仅参与诊断及结构身份，不被普通树遍历自动替换；simple_string 沿源显示 CTE aliases。不额外更改源继承的 resolved 行为。

逻辑 `Subquery(child, correlated)` 优化包装已按源basicLogicalOperators.scala:54–70定义，工厂、输出与基类合同见[InlineCTE依赖](catalyst-rules.md#inline-cte)；与SubqueryAlias、表达式子查询分别拥有职责。

CTERelationRef 缺少 statsOpt 及 UnionLoopRef 的默认统计只给出 defaultSizeInBytes，不臆造行数。[StatisticsOptions](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp)新增对应只读查询快照，默认 INT64_MAX，实际核读 SQLConf.scala 的 bytesConf/Long.MaxValue 定义；已知统计完整保留，with_new_stats 创建新节点而非修改已有缓存。配置安装仍待完整 session/Analyzer/Optimizer 链路。

实际核读 cteOperators.scala、MultiInstanceRelation、QueryPlan expressions 提取、AttributeMap 和三个访客对应分支；另读 ResolveRecursiveCTESuite 两个完整输入/预期树与 InlineCTESuite 的 SPARK-48307。它们是节点消费者与后续规则的测试依据，没有把 Analyzer/InlineCTE suite 的运行结果归给本节点移植。[catalyst_cte_operators](../../modules/query/catalyst/tests/cte_operators_test.cpp)验证重复 ExprId、两类 newInstance、全部字段复制/结构比较、历史 tuple 隔离、自引用检测、线程并发 id、WithCTE 孩子顺序/主查询统计与边界、非法孩子类型、UnresolvedWith 内外遍历以及 CTEInChildren 组合。

没有运行上游 JVM suite，[InlineCTE规则及检查准备](catalyst-rules.md#inline-cte)已接入独立合同验证；CTESubstitution及Substitution批次部件已有独立合同；[ResolveWithCTE独立规则](catalyst-rules.md#resolve-with-cte)已有，包括输出传播、四种递归计划降低及数量/位置检查；完整默认Analyzer与CheckAnalysis接线、CTE predicate pushdown、复用/Exchange和递归loop执行仍未完成，PG SQL链路尚未验证。节点存在不能作为这些机制已迁移的证明。


<a id="merge-rows"></a>
## MergeRows / Instruction 与 AttachDistributedSequence 元信息

[MergeRows 节点及指令](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/merge_rows.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/merge_rows.cpp)按固定 Spark 4.0.1 `plans/logical/MergeRows.scala` 全文接入，保留 isSourceRowPresent、isTargetRowPresent、三个有序 Instruction 序列、checkCardinality、output、child。Instruction 是真实 Unevaluable 表达式，nullable=false、dataType 为 native SQLNULL；Keep 的 children 为 condition+output，Discard 为 UnaryLike，Split 另保留 output/otherOutput 两段边界。相同平铺 children 不代表不同 Split 分组相等；三个序列的边界也参与节点身份。指令不执行 C++ 行计算。

producedAttributes 只含 output 中不属于 inputSet 的属性；references 合并普通表达式引用再减产出。当 checkCardinality=true 时，先按查询 resolver 从 child.output 找**首个** `__row_id`，缺失显式失败，并将其作为隐式必要输入。C++ Options 捕获既有 case-sensitive 配置；默认构造现读取当前 SQLConf，显式 Options 重载保留。源在首次 lazy references 求值读取 conf.resolver，C++ 采用查询构造时布尔快照、不持有配置对象；该适配不新增 Source Product 字段。缺完整 Java equalsIgnoreCase 资格时，不敏感查找遇到非 ASCII 名字显式拒绝；关闭 cardinality 不做该查找。修改孩子后重新计算引用缓存，不复用旧引用。该事实由 [ColumnPruning](catalyst-rules.md#column-pruning) 消费，避免误删 cardinality 判定列。源声明未在节点执行条件或行数检查，本实现也不借元信息补出 MERGE runtime。

本次再逐项核读 MergeRows.scala 全文、analysis/package.scala:40–41 的 resolver、RewriteMergeIntoTable.scala:205–236/345–374 与 DataSourceV2Strategy.scala:338–343 的真实消费者。补八个 LP Product 字段的完整 code/JSON，Keep/Discard/Split 补 condition/output/otherOutput；完整诊断不再复用 maxFields=25 的显示串，simpleString 仍按源只显示截断 output。Split 相同 flat children 不同输出边界和三个 instruction 组边界在完整诊断也保持可见。

新增 formal 断言覆盖超过 25 字段、全部 source Product、Split/三组边界、隐式 row ID/产生属性、默认 case-sensitive 配置、显式覆盖和 Unicode 拒绝/关闭 cardinality。已有 ColumnPruning 消费测试同时纳入本批，native Analyzer/Optimizer Before/After 对 MergeRows 明确拒绝。源码虽有 MergeRowsExec 声明，不据此开放实际 native read 规划或声称 MERGE 执行已支持。本批产品改动已独立审查无发现；既有 ColumnPruning 夹具先补 IsNotNull 直接 include，再补与独立 LP 准入夹具相同的 PRIVATE 现有实现/诊断库链接。准备失败报告为 `runs/test-runner/20261201T170950Z-a26db1df/report.json`、`runs/test-runner/20261201T171549Z-61c79d10/report.json`；均未进入测试。`runs/test-runner/20261201T171753Z-e5b32939/report.json` 中 formal/ColumnPruning/module/documentation 通过，准入夹具因缺 SQLConf runtime host 报错；已补与现有 analyzer/optimizer-read 测试相同的 planner_conf_fixture 初始化，产品代码未变，剩余准入/module/doc 已由 `runs/test-runner/20261201T171945Z-309a6922/report.json` 通过覆盖；产品代码相同，formal/消费者复用前份成功证据，独立审查均无发现。

[AttachDistributedSequence](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/attach_distributed_sequence.hpp)对应固定 `pythonLogicalOperators.scala:346–361` 的纯节点：sequenceAttr 放在 child.output 前，producedAttributes 为该列，普通 expressions 仅该属性；复制保留身份、孩子和诊断字段，不新增 intrinsic pattern。内部函数/API、序号计算、缓存及 RDD 机制均未实现。实际核对 FunctionRegistry、Dataset.withSequenceColumn、Scala dataframe 测试及 pandas 调用：它主要用于 pandas 默认索引，但存在 Scala internalFn 调用，不能简单称为“只有 Python 可到达”。

[catalyst_column_pruning](../../modules/engine/duckdb/tests/column_pruning_test.cpp)验证 instruction 克隆/分段、真实 Unevaluable 分类、三个指令序列顺序、普通及隐式引用、重复名字下首 row ID、大小写配置、关闭 cardinality、缺 row ID、复制类型错误，以及保留必要 row ID 的实际列剪裁。序号节点验证生成属性、复制、未引用删除及使用时的输入剪裁。固定归档未找到直接的 MergeRows 元信息单测；另核读 MergeIntoTableSuiteBase 条件 DELETE cardinality 的相关端到端场景作为消费者依据，没有运行它或将其结果归给本描述。

本节不证明 MERGE/行级写入、重复匹配 runtime 检测、internal sequence SQL/API、pandas/Python、序号/缓存 RDD 或完整 Task 执行已接入；当前仅永久元信息及优化交接闭合。


<a id="in-subquery"></a>
## InSubquery

[节点接口](../../modules/query/catalyst/include/lemo/catalyst/expressions/in_subquery.hpp)/[实现](../../modules/query/catalyst/src/plans/logical/in_subquery.cpp)按固定 Spark 4.0.1 提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/predicates.scala:359–420` 完整类核读并移植，具体定义归 lemo_catalyst_plans。它是 Unevaluable Predicate，不是普通 In 列表、字符串标记或可直接计算的子查询函数；复用 ListQuery、CreateNamedStruct、原生 SortOrder 资格及现有树合同。

children 始终为 values 后接唯一 ListQuery，普通复制重建 value 惰性缓存。标量 value 返回唯一输入，多列 value 按源构造 CreateNamedStruct，NamedExpression 用其 name，其他输入用 `_idx`；不在表达式 children 再加派生 value。零值列表在 value.head 对应访问处失败，不伪造空标量。默认 nullable 同时观察左值及 query.childOutputs；legacy 只看左值，不调用默认会拒绝的 ListQuery.nullable，也不把 numCols 之外的隐藏输出算入。

类型检查顺序保留长度、位置计算类型、原生排序资格。长度/类型不匹配保留 IN_SUBQUERY_LENGTH_MISMATCH/IN_SUBQUERY_DATA_TYPE_MISMATCH 及源参数键，显示类型为实际 DuckDB 类型。原生类型需由 adapter 先完成统一：比较每列的完整 native LogicalType（含 collation），忽略合成外层行的显示列名；嵌套 native STRUCT 名字仍属计算类型，未完成统一时明确不兼容，不在该节点另造 Spark 类型规则。该差异不应由 Gather 回退消除；输入统一/显式转换继续由原生绑定 adapter 负责。

[bind_in_subquery](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)以真实 native bind_named_struct/bind_order 生成 NativeInSubqueryBinding，保存左右列类型、可选 struct 绑定和排序家族事实，无 user 数据或子查询执行。缺证明时返回未绑定失败；左右类型变化、派生行名字变化使旧证明失效，须重新绑定。改 ExprId 而计算类型/名字不变时，复制后的派生行引用新输入，不能复用旧 value 树。结构身份/hash 包含完整原生签名及显式 legacy 配置，防 C++ 显式配置混用造成 nullable 错误等价；这是 SQLConf 查询快照的语言适配。

[catalyst_in_subquery](../../modules/engine/duckdb/tests/in_subquery_test.cpp)验证左右 nullable×legacy 矩阵、children/references、真实 Unevaluable/模式、scalar/multi value、clone/复制与原生证明失效重绑、长度/类型/缺绑定错误，以及 SimplifyBinaryComparisonSuite 的 SPARK-43413 对应真实 InSubquery Boolean literal 消费。重复逻辑字段名通过已支持的原生位置表示构造，实际 DuckDB 常量计算检查位置值及字段注释；这不是子查询计算测试。未降低 InSubquery 在已给出输入布局后仍由 native compiler 拒绝。

来源实际核读 predicates.scala 完整类、BinaryComparisonSimplificationSuite:234–263、OptimizeInSuite:124–160 及现有 ListQuery/CreateNamedStruct/SortOrder/native binder 调用链。源 IN 子查询 NULL 重写来自 NullPropagation；[规则本体](catalyst-rules.md#null-propagation)已迁入并作描述/组合验证，实际子查询 Task lowering 仍未完成；[AssertNotNull 描述](catalyst-expressions.md#assert-not-null)与[可信 Count/CountStar 身份](catalyst-expressions.md#native-aggregate-functions)已补齐，规则按源分支消费这些永久接口。源 Count(empty) 可折0、而合法 native count_star 必须是行计数，两者不能按名字或空参数混为一类。上游 JVM suites、IN/EXISTS Task lowering、PG SQL、Shuffle、多 Worker 和取消/恢复未运行，完整 Analyzer/默认 Optimizer 与生产切换仍未完成。

<a id="unresolved-relation-bridge"></a>
## UnresolvedRelation 与 AnalyzerBridgeState

[UnresolvedRelation](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_relation.hpp)及[实现](../../modules/query/catalyst/src/analysis/unresolved_relation.cpp)对应固定 Spark 4.0.1 `analysis/unresolved.scala:109–167`；[NamedRelation](../../modules/query/catalyst/include/lemo/catalyst/analysis/named_relation.hpp)对应 `analysis/NamedRelation.scala`，原文均已核读。保留UnresolvedLeafNode/NamedRelation职责、multipartIdentifier/options/isStreaming、空output/未resolved、内建UNRESOLVED_RELATION pattern、name/tableName及skipSchemaResolution默认false。补两个 TableIdentifier companion 构造入口，保持 nameParts 原顺序与 present-empty 分段；限定名不做目录扩展或大小写折叠。空序列可构造，仅访问 name/tableName 时按源 helper 抛 `_LEGACY_ERROR_TEMP_1186`（无 SQLstate/参数）。诊断名称按源 `CatalogV2Implicits.MultipartIdentifierHelper` 与 `QuotingUtils.quoteIfNeeded` 转义反引号。

require_write_privileges按源序列（包括重复）写入 `__required_write_privileges__`，非空时复制计划，空序列保持原对象；clear仅在存在该键时复制。复制options使用源delegate的规范键，不从original另造合并规则。TableWritePrivilege只表达INSERT/UPDATE/DELETE要求，不执行权限检查；PG/目录的实际权限权威未因此接通。C++普通叶子复制、结构hash/equality及完整 as_code/JSON 保留三个字段；显示名称沿现有本机样式，不承诺 JVM 文本字节一致。

[CaseInsensitiveStringMap](../../modules/query/catalyst/include/lemo/catalyst/util/case_insensitive_string_map.hpp)按固定 `sql/util/CaseInsensitiveStringMap.java` 保留原始键map与规范键delegate；查询、entries、key_set/values及equals使用delegate，as_case_sensitive_map保留构造输入。C++的hash也按delegate值生成，保留固定Java类 `Objects.hash(delegate)` 的等价键哈希一致合同；使用既有C++字符串hash，不承诺与JVM的数值一致。值不做折叠。put/remove/put_all/clear拒绝修改，C++视图仅提供const访问；不引入Java集合可变视图副作用。当前ASCII key折叠及Boolean/Int/Long getter/default已实现；重复规范键按本机有序map遍历最后写入，不承诺Java HashMap不确定的遍历顺序。非ASCII option key及已有值的Double getter明确抛UnsupportedMetadataOperation，而不是错误地按ASCII/宽松浮点规则接受。

[AnalyzerBridgeState](../../modules/query/catalyst/include/lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp)对应 `resolver/AnalyzerBridgeState.scala` 的真实可变relationsWithResolvedMetadata map。键是owned `UnresolvedRelation`，使用结构equals/hash，值是owned LogicalPlan；等价键覆盖，不同限定名、options值或streaming位区分，origin/tags不是结构键。它保留的是同一次元数据解析的结果，不是数据或计算缓存，不引入第二个目录。AnalysisContext现有typed桥接引用可以持有非空map，正常/异常退出沿原scope恢复。

实际读取：上述源码、`BridgedRelationMetadataProvider.scala`全文、`RelationMetadataProvider.scala`全文；后两者要求按扩展后的RelationId重建内部map且无额外blocking元数据查询，**当前已移植并接入Resolver的metadata入口**，机制及剩余边界见[metadata provider](catalyst-catalog.md#metadata-provider)；[Hybrid](catalyst-rules.md#hybrid-analyzer)生命周期及consumer已接，默认Analyzer的legacy发布点与完整View仍未完成。已读 `CaseInsensitiveStringMapSuite.scala`全文；`MetadataResolverSuite.scala:170–198/240–256` 的bridged/未bridged用例，以及HybridAnalyzerSuite嵌套bridge段。后两者为目录/分析组合测试，不是本地map的执行证明。[catalyst_analyzer_bridge](../../modules/query/catalyst/tests/analyzer_bridge_test.cpp)覆盖options值与原始键、整数边界/拒绝、关系复制/权限序列/结构身份、非空bridge map及嵌套context恢复；没有运行JVM、真实目录I/O或完整双路分析。

| 待办 / 所属模块 | 影响与完成条件 |
|---|---|
| Unicode option-key Locale.ROOT折叠、Double.parseDouble语法及Java结构化错误对应 / catalyst util | 当前明确拒绝未支持域；按固定源补对应特殊字符/数字语法与错误验证，不作为Hybrid模式结构的前置 |
| legacy发布点与完整View / analysis resolver | RelationId、限定名扩展及Bridged provider已按源接入；Hybrid已建立双路bridge并消费，默认Analyzer仍未发布真实metadata，View配置交接未接。保留source metadata authority与重新映射，不以空map、指针键或bridge miss后二次目录查询替代 |
| Hybrid bridge生命周期与路由 / analysis | 本轮只闭合永久map及context承载；仍需双路创建/非双路清空/finally恢复和源异常选择验证，不能宣称完整Hybrid已实现 |

本次逐项补验 TableIdentifier 两重载、None/Some(empty) 名称、非 ASCII 名称引用、完整 options 诊断、空名结构化错误、权限 helper、clone/hash 与 NamedRelation 默认角色；实际 Analyzer/Optimizer Before/After 均拒绝 UnresolvedRelation，未添加目录解析或 PP。已通过聚焦运行与独立审查（`runs/test-runner/20261201T164636Z-f4393087/report.json`）。

[WithWindowDefinition、序号及Lazy占位和Substitution六规则](catalyst-rules.md#substitution-batch)已接当前描述域；不表示Window完整分析或Task计算完成。


目录定位的UnresolvedNamespace/CurrentNamespace/UnresolvedIdentifier、LeafNodeWithoutStats、ResolvedNamespace/ResolvedIdentifier及FakeSystemCatalog，以及Create/DropVariable与DefaultValueExpression永久描述的固定源码和当前边界归[ResolveCatalogs合同](catalyst-catalog.md#resolve-catalogs)。变量描述用于保留父节点专用保护，不能据节点存在或qualify返回推导变量SQL/命令执行已支持。

DataSourceV2RelationBase/DataSourceV2Relation 已有 catalog 依赖的 batch 关系描述；源码对应、原生类型适配及 metadata 边界见[目录 owner](catalyst-catalog.md#data-source-v2-relation)。未据此宣称生产关系解析完成。


<a id="pipe-operator"></a>
## PipeOperator：分析作用域边界

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `expressions/pipeOperators.scala:45–61` 定义PipeOperator为普通UnaryNode，输出直接继承child，具有PIPE_OPERATOR pattern和不可变child复制。[C++描述](../../modules/query/catalyst/include/lemo/catalyst/expressions/pipe_operators.hpp)保留此结构，不添加排序、行数或执行实现。

边界的实际消费者为 `analysis/ColumnResolutionHelper.scala:44–66`：递归查找并补入缺失属性时，和Distinct/SubqueryAlias一起禁止越过PipeOperator；仍允许解析边界本身输出的属性。[当前helper](../../modules/query/catalyst/src/analysis/column_resolution_helper.cpp)已保留此门禁，[聚焦测试](../../modules/query/catalyst/tests/column_resolution_helper_test.cpp)覆盖隐藏列阻断及可见列正常解析。

源 `AstBuilder.scala:6194–6198,6213–6217`在WHERE和query-result clauses构造边界，不代表每种pipe语法都统一包裹。`sql-tests/inputs/pipe-operators.sql:560–569`及`analyzer-results/pipe-operators.sql.out:1622–1666`验证丢掉的列不能从更早输入找回，SELECT后加LIMIT也保持UNRESOLVED_COLUMN；`analyzer-results:1427–1447`显示分析结果仍保留PipeOperator。源码与这些golden已核读，上游测试未运行。

移除阶段是Optimizer的[EliminatePipeOperators](catalyst-rules.md#eliminate-pipe-operators)，不是Analyzer内部批次。PipeExpression与ValidateAndStripPipeExpressions尚未移植；PG adapter/SQL入口未接Pipe语法，不宣称Pipe SQL已可运行。完成条件为按原描述实现聚合/非聚合资格及Window屏障检查，接入相应分析批次并验证错误边界；这是analysis所属待办，不以此阻塞其他FinishAnalysis合同。


<a id="resolved-inline-table"></a>
## ResolvedInlineTable

按固定Spark 4.0.1 `analysis/unresolved.scala:183–195`保留LeafNode、表达式行、输出Attribute及INLINE_TABLE_EVAL模式，尚不是物化后的LocalRelation；行和输出均参与统一表达式遍历、结构相等及不可变复制。[求值规则、原生边界和剩余分析合同](catalyst-rules.md#eval-inline-tables)拥有实现/验证范围，不在节点中实现类型统一或计算。[UnresolvedInlineTable与独立fixed-point规则](catalyst-rules.md#resolve-inline-tables)已有；默认Analyzer与single-pass分派尚未接通。


<a id="unresolved-inline-table"></a>
## UnresolvedInlineTable

按固定Spark `analysis/unresolved.scala:175–180`保留names/表达式行及UnresolvedLeafNode身份，expressions_resolved检查所有单元，仍无已解析output。表达式改写保留行形状与names。具体维度校验、原生类型统一、early evaluation及剩余批次接入见[规则owner](catalyst-rules.md#resolve-inline-tables)，不在描述节点中计算。


## EmptyRelation保留原计划

固定`logical/EmptyRelation.scala`对应[EmptyRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/empty_relation.hpp)：保留logical的Leaf描述；output动态委托，streaming/ordering构造快照，行数上界与统计均0。保留字段不加入普通children或表达式，不能被当成需要重新分析/执行的输入。物理冻结schema、canonical、本地空结果及AQE生命周期限制统一见[EmptyRelation合同](spark-plan.md#empty-relation)，不宣称完整AQE推导已接通。


## Range元信息节点

[Range LP与PP合同](spark-plan.md#range-port-map)采用固定basicLogicalOperators的六字段Leaf/MultiInstance结构和BigInt元信息；代码为[Range](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/range.hpp)。Numeric构造、newInstance、属性、复制与统计已有；直方图开启域已按 [LP-BOUND-83](planning-kernel.md#bound-range-histogram) 补源码、未运行；表达式构造/原生转换见 [LP-BOUND-84](planning-kernel.md#bound-range-expression)，节点 SQL 重建/simpleString 见 [LP-BOUND-85](planning-kernel.md#bound-range-rendering)；registry/PG 与序列生成的完整范围未完成，不以规划元信息等同行计算。


<a id="event-time-watermark"></a>
## EventTimeWatermark / UpdateEventTimeWatermarkColumn

[永久节点与元数据接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/event_time_watermark.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/event_time_watermark.cpp)按固定 Spark 4.0.1 `EventTimeWatermark.scala` 全文保留 nodeId/eventTime/delay/child、两个不同 intrinsic TreePattern、属性表达式及复制、输出 metadata。`EventTimeWatermark` 在构造时缓存 output；UpdateEventTimeWatermarkColumn 在有 delay 时更新，无 delay 时直接转发原 output。目标列按 semanticEquals 识别，保留 ExprId、native 类型、nullable、qualifier、类型注释和其它 metadata；清除其它列旧的 `spark.watermarkDelayMs`，普通未标记列继续共享。替换 eventTime/child 时重建输出，不将 metadata 或 eventTime 字段丢出结构比较。None 与 Some(0)、不同 UUID、不同 interval 原始分量保持源结构身份差异。

nodeId 以16字节 UUID 元数据表示，delay 采用 DuckDB `interval_t` 的 months/days/micros 字段，不另造 SQL 类型。`get_delay_ms` 只移植固定 IntervalUtils.getDuration 的**水印规划策略**：31天/月、按源顺序 checked multiply/add、微秒到毫秒向零截断；不同分量的相同持续时间不意味着逻辑节点相同。该策略不改 DuckDB SQL interval 的比较/转换，也不是逐行 interval 计算器；没有移植 IntervalUtils 整个函数族、状态水印执行器、数据读写或 spill。溢出明确抛异常，不饱和、不wrap或返回0。

批查询移除规则、固定源码和运行证据归[Analyzer原末批 owner](catalyst-rules.md#eliminate-event-time-watermark)。[ResolveUpdateEventTimeWatermarkColumn原机制](catalyst-rules.md#resolve-update-event-time-watermark-column)已有独立真实规则/节点消费者；完整默认分析、流式状态传播/PP/Task、WatermarkPropagator、PG/API producer及执行语义仍待其原模块；新节点不表示支持流查询。统计/约束与默认分析/优化组合没有由本批认证为全部闭合。


<a id="commands-if-exists"></a>
## NoopCommand / UncacheTable / DropFunction / UnresolvedFunctionName

[v2_commands.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_commands.hpp)保留固定源三个具体命令：NoopCommand为LeafCommand，保存commandName/multipartIdentifier、空输出及DUMMY统计；DropFunction为UnaryCommand，保留child/ifExists；UncacheTable为AnalysisOnlyCommand，保留table/ifExists/isAnalyzed，分析前暴露table、分析后将同一table保留为innerChild。mark_as_analyzed不捕获额外Context。C++零普通孩子clone需要保留隐藏table字段；普通孩子变换不重新开放已分析命令。所有源标志与隐藏table仍参与结构身份，不能将is_analyzed与通用AnalysisHelper.analyzed混同。

[v2_resolution_plans.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_resolution_plans.hpp)中UnresolvedFunctionName为独立UnresolvedLeafNode：原五字段multipartIdentifier/commandName/requirePersistent/funcTypeMismatchHint/possibleQualifiedName和UNRESOLVED_FUNC；它是命令目标名字，不是UnresolvedFunction表达式或已绑定UDF。复制、JSON及结构相等保留全部字段，始终未解析，不提供计算或函数加载实现。

来源、原Post-Hoc批次、同owner校验消费者和验证统一见[规则owner](catalyst-rules.md#resolve-commands-with-if-exists)。这些节点没有直接缓存/目录副作用；PG入口、resolved函数目标及实际命令执行仍待对应模块。默认分析/QueryExecution不能因这些描述已存在而放行未实现路径。


<a id="parameterized-query"></a>
## ParameterizedQuery 与查询参数标记

固定Source `analysis/parameters.scala` 的Parameter/NamedParameter/PosParameter及ParameterizedQuery/NameParameterizedQuery/PosParameterizedQuery已迁入原Namespace。表达式Header为[parameter.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/parameter.hpp)，实现归expressions库；Parameter沿源sealed角色，仅允许两个final标记，resolved/foldable=false，data_type/nullable明确未绑定失败。name或int32 pos参与复制、JSON和身份；PosParameter.name为原offset前缀下划线，不混成PG参数序号。

[查询包装](../../modules/query/catalyst/include/lemo/catalyst/analysis/parameterized_query.hpp)沿既有UnresolvedUnaryNode，保留child、argNames/argValues或args；args是QueryPlan真实表达式字段，可由原表达式遍历改写，全部值/名字参与hash/结构相等。原nonempty断言保持；Name包装的长度一致性按源留Bind时检查，不以构造器提前改变等待/错误顺序。map入口先建立匹配的名字/值序列，绑定时最后重复名覆盖，规则不预先执行参数。

[SupervisingCommand](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/command.hpp)沿源LeafCommand，提供同步变换监督计划的原虚接口；隐藏计划的存储/复制/展示由具体命令负责，当前无真实Explain producer或执行器。框架规则通过此角色递归下移包装，不能直接把隐藏计划加入普通children。详细原绑定/停止边界、错误、待办及验证归[参数规则owner](catalyst-rules.md#query-parameters)，不以这些描述证明默认Analyzer/PG/Task已闭合。

### 视图与 DESCRIBE 描述

新增 [三个视图命令](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_view_commands.hpp)
AlterViewAs、AlterViewSchemaBinding、CreateView，以及
[DescribeRelation、DescribeColumn 与输出 schema helper](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_describe_commands.hpp)。
实读固定 v2Commands.scala:680–710/1328–1380、DescribeCommandSchema.scala、analysis/view.scala
五种 ViewSchemaMode，以及 ResolveSessionCatalog 的 describe/view 消费。
上游取证包括 DescribeTableParserSuite、DDLParserSuite 的 CREATE/ALTER VIEW 字段案例；
未发现直接构造 AlterViewSchemaBinding 的上游单测，不声称上游已验证本地实现。

两个二元视图命令保持真正 CTEInChildren 角色，withCTEDefs 仅给 query/right 包装
WithCTE，空定义也包装，目标 child/left 不变。CreateView 保全部十个声明字段、
重复列名、可选空串和 allowExisting/replace 原值，不额外引入构造校验或目录访问。
Describe 保显式 output，默认每次生成新属性，精确保留名称、VARCHAR、nullable、comment
元数据；DescribeColumn 表达式顺序为 column 后跟 output。复制、相等/hash、表达式替换、
CTE 包装与真实准入拒绝均扩展既有聚焦测试；本五项独立审查未发现可操作问题，实例合同与真实准入拒绝已通过聚焦运行验证，未接通 PP。

### 动态 SQL 与内部表达式宿主

新增 [ExecuteImmediateQuery](../../modules/query/catalyst/include/lemo/catalyst/analysis/execute_immediate_query.hpp)
与 [DummyExpressionHolder](../../modules/query/catalyst/include/lemo/catalyst/encoders/dummy_expression_holder.hpp)。
实读固定 executeImmediate.scala:38–215、ExpressionEncoder.scala:289–300/356–359 及
QueryPlan.scala:221–302。前者保 args、query 的 Either 分支、targetVariables、unresolved
叶角色与 EXECUTE_IMMEDIATE pattern；通用表达式遍历只处理 args/targets，不解包 Either。
后者与上游一致，即使持有未解析表达式也保持 resolved=true，空 output，不提供 encoder。
使用有类型的 PlanningBorrow 和 traced Member 保存引用，Either 用有类型 variant 出入，
堆内存储分支由可选文本与受追踪变量表示；JSON 是诊断表示，不增加公共 wire 协议。

实读 ExecuteImmediateEndToEndSuite 的会话变量与禁止脚本用例，以及 ExpressionEncoderSuite
的编码/解码案例；这些是消费者取证，不冒称直接覆盖两节点合同或已在本地运行。
新增断言核对隐藏 query、表达式顺序/重复/替换及 target 类型、分支、强制 resolved、
复制/hash/tag 和真实拒绝。本两项独立审查未发现可操作问题，实例合同及真实准入拒绝已通过聚焦运行验证；不移植解析、变量绑定或对象执行。

### 既有参数查询与未解析中间节点逐项复核

核对既有 NameParameterizedQuery、PosParameterizedQuery、UnresolvedHaving、
UnresolvedSubqueryColumnAliases、UnresolvedInlineTable、ResolvedInlineTable，
以及 ParameterizedQuery、UnresolvedNode/LeafNode/UnaryNode 四个抽象组成。
对应现有 analysis 描述头及 plans/analysis 实现，不为已有定义重复新增同名类。
实际核读固定 parameters.scala:68–112、unresolved.scala:47–56/175–197/993–1006/1094–1103、
QueryPlan 表达式收集、ResolveInlineTables、Analyzer 的别名与 HAVING 消费及 BindParameters。
上游 ParametersSuite 的命名/位置/大小写/CTE、ResolveInlineTablesSuite 的维度/可计算性/
未解析表达式、PlanParserSuite 的列别名用例均作源码取证，未在本地执行 Spark。

新增实例断言覆盖参数非空前置条件、独立 names/values 序列（不额外要求等长）、
map companion 名值关联、重复与大小写、unresolved 父角色、pattern、全部字段的
复制/hash/tag 和表达式改写。inline 描述保留 ragged/空行，形状与类型校验仍由分析器
负责；ResolvedInlineTable 以 rows 后跟 output 的顺序暴露表达式，不因为类名含 Resolved
就强制 resolved=true。此六项及抽象角色已通过独立审查与聚焦实例运行，六项在三个真实准入阶段均明确拒绝。
本次未迁移参数绑定、HAVING lowering 或 inline 求值，源码及运行状态分别记账。

### TVF 与窗口定义宿主逐项复核

核对既有 UnresolvedTableValuedFunction、UnresolvedTVFAliases、WithWindowDefinition。
实读固定 unresolved.scala:208–273、basicLogicalOperators.scala:860–868、
CatalogV2Implicits.FunctionIdentifierHelper、QueryPlan 的 Map 遍历，以及 Analyzer 的
ResolveFunctions/WindowsSubstitution。上游 PlanParserSuite 的 TVF 别名、query organization
和 window spec 用例作取证，未执行上游测试。

TVF 保 multipart/字符串/FunctionIdentifier 三种构造入口，后者按固定 helper 只取
数据库与函数名，不自行引入 catalog；保参数顺序、重复、batch 默认值、未解析角色与 pattern。
窗口定义 Map 的 value 不进入通用表达式遍历，按源合同只依据 child 判断 resolved，
保 forPipeSQL、大小写不同的键、复制/Trace/hash；不把 map 中的未解析 spec 当成节点自身
尚未解析。新增合同与真实准入拒绝断言，本三项独立审查未发现可操作问题，合同及真实准入拒绝已通过聚焦运行验证；不接入 TVF 解析、
窗口定义展开、PP 或 streaming 执行。

### 目录名字与命名空间逐项复核

核对既有 UnresolvedNamespace、CurrentNamespace、UnresolvedFunctionName、
UnresolvedIdentifier、ResolvedNamespace、ResolvedIdentifier 及 LeafNodeWithoutStats。
实读固定 v2ResolutionPlans.scala 的各定义、ResolveCatalogs 的 namespace/identifier
消费和 Analyzer.ResolveFunctions；DDLParserSuite 的 SHOW VIEWS、ANALYZE TABLES、
DESCRIBE/REFRESH FUNCTION 案例作上游取证，未运行 Spark。

构造保原名称片段、fetchMetadata/allowTemp 默认 false、函数名两种 Option 的空与缺失，
不在 LP 访问目录。resolved 叶保真实 CatalogPlugin 对象身份、Identifier 值相等、
完整 metadata，以及不触发估计的 DUMMY stats。CurrentNamespace 采用既有每 host
单例适配 JVM object，不共享跨 GC host 句柄；复制保持单例。新增字段、默认值、
Option/身份、单例、复制/hash/tag、空 output 与真实准入拒绝断言，已通过独立复审及聚焦运行。
ResolvedTable 的 create 工厂与本批限定域、独立验证状态见[当前 owner](catalyst-catalog.md#resolved-table-definition)，不由此处目录节点的历史验证外推。

本组运行准备发现：调用目录名字描述会将既有 v2_resolution_plans.cpp 静态库对象连入，
其中相邻 ResolvedTable 引用 Table/TableCatalog 的 RTTI/key methods；后两者现有实现
属于 lemo_catalyst_analysis，Table::columns 还依赖分析错误类型。实例测试目标因此
PRIVATE 链接现有 lemo_catalyst_analysis，保持产品编译归属与依赖方向不变；不移动这些
目录实现、不增加生产 plans→analysis 依赖，也不在描述测试中进行目录访问。
独立审查还纠正新增断言：Identifier 经过既有 native qualification 复制，比较完整值相等
并确认调用方地址已替换，不误要求原 shared_ptr 身份。

### 既有 SHOW、DESCRIBE 与 DROP 命令逐项复核

核对 DescribeNamespace、ShowNamespaces、ShowTables、ShowTableProperties、DropFunction、
DropVariable、NoopCommand。实读固定 v2Commands.scala 对应定义与 companion、
DataSourceV2Strategy 的目录命令消费、ResolveCatalogs/ResolveSessionCatalog 的降低边界；
上游 DescribeNamespaceParserSuite、ShowNamespacesParserSuite、ShowTablesParserSuite、
DropVariableParserSuite、DDLParserSuite 函数命令与 PlanResolutionSuite 的属性目录解析
用例作源码取证，未执行 Spark。

保留四个输出 schema 的名称、类型、可空性，DescribeNamespace 两列的 comment 元数据，
默认每次生成新 Attribute；显式输出可为空或非默认形状。可选 pattern/propertyKey 保
None 与 Some(空串) 差异，Noop 保命令及标识符，不触发任何目录动作。
新增字段、输出替换/类型拒绝、默认 schema 与身份、child/copy/hash/tag、Command stats
和真实准入断言。此七项已通过独立审查及聚焦合同/准入运行；只核对 LP，不将既有 PP 描述或上游策略
当成本地目录执行能力，不放宽 native read 准入。

### 缓存命令、变量与命令角色逐项复核

核对既有 CacheTable、CacheTableAsSelect、UncacheTable、CreateVariable，以及 Command、
LeafCommand、UnaryCommand、BinaryCommand、AnalysisOnlyCommand、SupportsSubquery 六个角色。
实读固定 v2Commands.scala:1422–1480/1585–1592、Command.scala、TreeNode.clone 的
containsChild 条件、Analyzer.HandleSpecialCommand 和本地 DataSourceV2Strategy 消费。
上游 DDLParserSuite CACHE TABLE、DeclareVariableParserSuite、CachedTableSuite 的
lazy 与临时函数用例作取证，未执行 Spark 或测试缓存执行。按源定义，两个 Cache 构造
入口的 options 为必填，移除既有 C++ 额外默认值；源码搜索未发现依赖省略 options 的调用。

保留缓存全部原字段、isAnalyzed/referredTempFunctions 默认值。分析完成后普通 children
为空，原查询留在 innerChildren/childrenToAnalyze；复制保持隐藏引用、相等/hash 与
GC tracing，不把隐藏子树交给普通 child 改写。markAsAnalyzed 只构造描述状态，
CacheTableAsSelect 从真实 AnalysisContext 复制临时函数集合，之后上下文修改不改变快照。
CreateVariable 保 DefaultValueExpression、有类型替换和 SupportsSubquery，不解析或求值。
新增状态、隐藏子树、字段/快照、复制/hash/tag 与四项准入拒绝断言，目前待独立审查及运行；
已有缓存策略/PP 的执行状态仍由执行 owner 单独维护，本轮不改变缓存实现或 native read 准入。

### 基本查询与规划边界逐项复核

核对既有 OneRowRelation、ReturnAnswer、Distinct、Subquery。实读固定
basicLogicalOperators.scala:47–75/1788–1796/1929–1941、SparkStrategies 的 ReturnAnswer
及 SpecialLimits、ReplaceDistinctWithAggregate、Subquery.fromExpression 与相关本地
策略/准入消费者。LogicalPlanSuite 的 OneRowRelation 场景、ReplaceOperatorSuite 和
既有 spark_planner_test 的边界断言作取证；新增聚焦运行不外推 PP 执行。

OneRowRelation 保空 output/单行上界/sizeInBytes=1，stats 不额外填 rowCount。
ReturnAnswer/Distinct 保原 output/maxRows，Subquery 保 correlated 与 companion，
只透传 ordering，不发明 maxRows。当前准入分阶段保持原行为：OneRowRelation
允许；Distinct 允许分析与优化前，优化后必须降低；Subquery 只允许优化器根边界，
分析入口拒绝；ReturnAnswer 已有内部 SparkPlanner 消费，但 native read 输入拒绝。
本四项已通过独立审查及聚焦合同/真实准入运行；本轮累计 261 项准入断言包含 254 项拒绝与 7 项接收，不再将支持节点记为统一拒绝。

相邻 Range 完整核对发现其 Expression 构造入口与 companion 的 toLong/toInt/castAndEval
尚缺（固定 basicLogicalOperators.scala:892–920/980–997）。现有 long 字段、统计等候选
不能因此记为 1:1 完成；清单保留这一已确认合同缺口，后续仍需沿既有 DuckDB 表达式
求值边界补齐或明确拒绝对应入口，不在 LP 新写第二个表达式解释器。

### 批处理 Python group/cogroup 描述

新增 [FlatMapGroupsInArrow、FlatMapCoGroupsInPandas、FlatMapCoGroupsInArrow](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/python_group_descriptions.hpp)，
并复核既有 FlatMapGroupsInPandas。实读固定 pythonLogicalOperators.scala:31–132/232–255、
SparkStrategies PythonEvals 的对应消费，以及本地既有 Python 描述与准入检查。
上游 test_arrow_grouped_map.py 的 applyInArrow、test_arrow_cogrouped_map.py 的左右表及
key/schema、test_pandas_cogrouped_map.py 的空侧/不同 schema 用例作源码取证，未执行 Python。

保全部 grouping/function/output/child 或两个 groupingLen/function/output/left/right 字段，
不要求 function 在构造时已是某种具体 PythonUDF。group map producedAttributes 只取输出；
cogroup references 按左右 grouping 前缀加函数引用，再减输出。Seq.take 对负值取空、
超长截断，保留源构造域，不额外发明 count 校验。复制、字段替换、Attribute 类型约束、
相等/hash/Trace 及引用边界均扩展聚焦测试；本四项已通过独立审查及聚焦合同/真实准入运行。
后续逐项复核确认两个 group 节点 code 仅打印函数，遗漏源 Product 的 grouping/output/child，Pandas JSON 也为空；本批按固定 TreeNode.asCode:1089–1097 补齐，保短显示函数原有 maxFields 限制。新增相同函数逐字段变化、27属性及 clone 完整诊断断言，独立审查完成，`runs/test-runner/20261201T180746Z-d4e46fb3/report.json` 的完整诊断/实例、真实准入、模块与文档通过；早先实例/准入通过不证明这处诊断合同。

Python 进程、Arrow/Pandas 批数据、PP 与 streaming/stateful 节点均未新增；真实 read
Analyzer/Optimizer 准入应继续拒绝。MapInPandas/MapInArrow 的后续受管描述与未接执行范围见下节，未因本组完成而把整个 Python 家族记为已支持。

### 既有 Python UDF、UDTF 与序列描述逐项复核

核对 BatchEvalPython、ArrowEvalPython、BatchEvalPythonUDTF、ArrowEvalPythonUDTF、
AttachDistributedSequence 与 BaseEvalPython/BaseEvalPythonUDTF 两角色。实际核读固定
pythonLogicalOperators.scala:255–370 及本地 python_logical_operators.hpp/.cpp、
udtf.hpp、attach_distributed_sequence.hpp 和 SparkStrategies 消费。上游
ExtractPythonUDFsSuite 的 LocalLimit、PythonUDTFSuite 的函数声明、ColumnPruningSuite
的分布式序列输出删除案例作消费者取证，未执行 Python、优化器家族回归或 PP。

保原 UDF/UDTF 字段、evalType 原 Int、requiredChildOutput/resultAttrs 有序序列；
scalar eval 追加结果列，table eval 只拼接显式 required 列与结果，producedAttributes
仅为结果列。序列描述前置 sequenceAttr，完整保 child 输出，使用源 simpleString 形状。
新增默认父合同、pattern、引用/produced、类型替换拒绝、复制/hash/tag 与五项真实准入
断言；表达式夹具只保存既有原生描述，不安装可执行函数。本五项及两角色已通过独立审查与聚焦合同/准入运行。

### SQL scripting 基础描述

新增 [CompoundPlanStatement、SingleStatement、LeaveStatement、IterateStatement、ErrorCondition](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/sql_scripting_descriptions.hpp)。
实读固定 SqlScriptingLogicalPlans.scala:32–64/197–222/366–377、TreeNode.clone 的
containsChild 条件及 SqlScriptingInterpreter:272–289；SqlScriptingParserSuite 的 multi-select
文本提取案例作上游取证，未运行脚本解析器或解释器。

SingleStatement 保 parsedPlan 非普通 child，公开其 children 与 output；通用 expressions
不展开 parsedPlan，自身 resolved 依其公开 children 与自身表达式计算，不强制继承
parsedPlan.resolved。普通 child 替换转交 parsedPlan.withNewChildren；clone 按上游
product/containsChild 逻辑保留隐藏 parsedPlan，完整保 Origin/tag。getText 采用现有
UTF-16 Origin，保 inclusive stop、空区间及 surrogate code unit，不把索引当 UTF-8 字节。
三个叶描述保 literal label/conditionName/sqlState，不提前规范化或运行控制流。
本四项及父角色已通过独立审查与聚焦合同/实际拒绝运行；
其余复合体/条件/循环/handler 尚未实现，不把本组写成 SQL scripting 执行支持。

### 对象转换与 hint 描述逐项复核

核对 DeserializeToObject、SerializeFromObject、UnresolvedHint、ResolvedHint，及
ObjectProducer/ObjectConsumer 两角色。实读固定 object.scala:58–107、hints.scala:28–60、
ReferenceAllColumns.scala、EliminateResolvedHint、SparkStrategies 对象转换消费及现有
object/hint_nodes 实现。上游 EliminateSerializationSuite 的相邻转换与 PlanParserSuite
hint 参数案例作取证，未执行对象转换、hint 规则或 PP。

ObjectProducer 保单 outputObjAttr 与 produced 集合；ObjectConsumer 要求 child 恰一列，
ReferenceAllColumns 引用来自完整 child output，不能误用 serializer 普通表达式引用。
序列化保有序 NamedExpression 列表及 toAttribute 输出，反序列化保 expression/object
两种字段角色。UnresolvedHint 按 child 判断 resolved，即使参数未解析也不强制 false；
ResolvedHint 的 canonicalized 直接取 child，不保留建议。新增字段、角色、输出/引用、
参数/输出类型替换、canonical、复制/hash/tag 与真实准入断言，已通过独立审查及聚焦运行。
CatalystSerde/Encoder 生成、AppendColumns/TypedFilter 及 hint 规则不因本组而记为完成。

### 资源命令 LP 描述与执行拒绝

新增 [AddJarsCommand、AddFilesCommand、AddArchivesCommand、ListFilesCommand、ListJarsCommand、ListArchivesCommand](../../modules/query/execution/include/lemo/execution/command/resource_descriptions.hpp)，
复核既有 RunnableCommand/LeafRunnableCommand 的 LP 组成。实际核读固定 resources.scala:30–133、
commands.scala:43–61、SparkSqlParserSuite:558–579，以及既有本地 RunnableCommand、
ExecutedCommandExec 和 native read 准入链。按照本次 LP-only 范围，源 run 中的 loader、
SparkContext 文件/归档/JAR 列表、URI canonicalization 不迁移；这部分是明确保留的执行差异。

六项保精确路径序列、顺序/重复/空值，三个 List 默认空序列。List 的 Results VARCHAR
NOT NULL 是构造体 body val，单实例输出身份稳定；复制时新建属性，不计入 case-class
相等/hash 或通用 expressions，不能误套用前述 output 构造字段的合同。ADD 输出为空。
真实 native read Analyzer/Optimizer 三阶段保持拒绝；若绕过该入口直接调用 run，也在
触碰 session/资源前明确报 no enabled resource consumer，不伪装执行成功。

不添加资源 registry、PP 路由、加载器或 I/O。已有通用 ExecutedCommandExec 壳不代表
这些命令执行已实现。实例测试为消费原 execution-owned LP 头 PRIVATE 链接现有
lemo_spark_execution，产品模块依赖与源归属不变。新增字段、body output、clone/hash/tag、
默认 metrics、拒绝与 run guard 断言，本六项及两角色已通过独立审查和聚焦合同/准入运行。

### 目录控制与清缓存命令 LP 描述

新增 [SetCatalogCommand、SetNamespaceCommand、ShowCatalogsCommand、ShowCurrentNamespaceCommand、UnsetNamespacePropertiesCommand、ClearCacheCommand](../../modules/query/execution/include/lemo/execution/command/catalog_control_descriptions.hpp)，
复核 UnaryRunnableCommand 与 IgnoreCachedData 组成。实读对应固定源独立命令文件、
cache.scala、IgnoreCachedData.scala 和 commands.scala；上游 core DDLParserSuite 的
SHOW CURRENT NAMESPACE/SET CATALOG/SHOW CATALOGS 与 SparkSqlParser 的 namespace
属性清理入口作取证，未运行会话或缓存操作。

保 catalogName、namespace 片段、pattern 的 None/空串区别、ident 与 propKeys。
两个 SHOW 的 body output 单实例稳定、复制新建且不计 Product expressions/相等/hash；
CURRENT NAMESPACE 是零参 case class，ClearCache 是持有真实 IgnoreCachedData 角色的
per-host 单例。属性命令保 UnaryRunnableCommand 的单 child，字符串不提前规范化。
与资源命令相同，源 run 的目录/缓存副作用未迁移；LP 三阶段拒绝，直接 run 也在访问
session 前明确拒绝。无新增目录或缓存状态权威，测试不改变运行环境。
本六项及两角色已通过独立审查与聚焦合同/准入及 run guard 验证。

### Session catalog 函数命令 LP 描述

新增 [CreateFunctionCommand、DescribeFunctionCommand、DropFunctionCommand、ShowFunctionsCommand、RefreshFunctionCommand](../../modules/query/execution/include/lemo/execution/command/legacy_function_descriptions.hpp)。
实读固定 functions.scala:49–236、identifiers.scala:142–158、functionResources.scala、
ExpressionInfo.java 与 ResolveSessionCatalog:456–496；core DDLParserSuite 的临时函数
CREATE/DROP 与 Catalyst DDLParserSuite 的 DESCRIBE/SHOW/REFRESH 字段案例作取证，
未运行函数注册、资源加载、目录查找或刷新。

FunctionIdentifier 保 funcName/database/catalog 三值和 Option presence，堆内分解为
closed owned tuple，getter 重建不可共享的原生值；资源同已有 v2 节点保类型与完整 UTF-16
URI（含 unpaired surrogate）。Describe 持有真实 GC ExpressionInfo 身份，其 function_desc
VARCHAR NOT NULL 为 body val，复制生成新属性；Show 的显式 output 则是必填构造字段，
保属性身份并参与 expressions/相等/hash，不擅自替换为默认 schema。原 bool 组合与原始
字符串保留，运行期目录限制不提前放进构造器。新增字段、option/身份、类型替换、
复制/hash/tag、诊断 URI 与真实准入/run guard 断言，本五项已通过独立静态审查与聚焦实例/真实准入验证。

按 LP-only 范围保留执行差异：源 run 的注册、DROP/REFRESH、格式化查询和会话访问不迁移；
真实 LP gate 拒绝，直接 run 在访问 session 之前报 no enabled function consumer。
没有新 registry、类加载器、PP 或函数执行路径。


### 数据库与资源刷新命令 LP 描述

新增 [数据库与资源命令描述](../../modules/query/execution/include/lemo/execution/command/database_descriptions.hpp)：
CreateDatabaseCommand、DropDatabaseCommand、AlterDatabasePropertiesCommand、
AlterDatabaseSetLocationCommand、DescribeDatabaseCommand、AnalyzeTablesCommand，及原
execution.datasources 命名空间的 RefreshResource。逐项实读固定 ddl.scala:73–209、
AnalyzeTablesCommand.scala:30–51、datasources/ddl.scala:146–154；相关测试取证为
SparkSqlParserSuite 的 database/schema token 与 refresh resource 用例（源测试未执行）。
前四项没有额外的构造期执行检查；保留大小写、Option 的 absent/present empty、原始路径
与属性映射。AnalyzeTablesCommand 的 databaseName/noScan 都是必传字段。
DescribeDatabaseCommand 的 output 是必传构造参数，参与表达式遍历、相等/hash、
属性替换，clone 保留 ExprId；不能套用其他 SHOW 节点的构造体内新建输出模式。
RefreshResource 保持原始 path，不访问文件或刷新缓存。

该组验收条件包括七个节点的字段、LeafRunnableCommand 角色、空 children、
输出/表达式、复制与真实三阶段准入拒绝合同。run 全部在使用 session 前明确拒绝；
数据库目录操作、统计收集、默认路径解析与资源缓存刷新后续补消费者，未在本轮实现。
实例测试检查值所有权、Option 差异、大小写属性、路径原值、显式 output 的属性身份
及替换；准入测试逐项调用 Analyzer/Optimizer Before/After。当前已通过独立静态审查与聚焦实例/准入验证，
不将 LP 描述算作 DDL、统计或缓存执行支持。


### 既有 Slice 与 DomainJoin 逐项合同核对

实读固定 basicLogicalOperators.scala:1377–1389、1550–1678、2016–2033，
逐项对照本地 GlobalLimit、LocalLimit、Offset、Tail、DomainJoin 及 limits.cpp/domain_join.cpp；
Limit、LimitAndOffset、OffsetAndLimit 的伴随辅助合同也纳入。上游相关取证为
LimitPushdownSuite:43–94 与 DecorrelateInnerQuerySuite:154–166（未执行）。
GlobalLimit/Tail 仅匹配 IntegerLiteral 的 maxRows；LocalLimit 只声明分区上界，
Offset 以 child 上界减 Int 再取 max(0)，保持 JVM Long 环绕；负数先保留给分析校验。
BIGINT literal 不伪装成 IntegerLiteral。OffsetAndLimit 的 Int 加法同样保持环绕语义。
本地原实现已具备这些合同，本批补边界断言，不重写正确实现。

DomainJoin 只允许 Inner/LeftOuter，默认 Inner/None；LeftOuter 仅将 child output
改为 nullable，保留 domain 与 child ExprId；domainAttrs 是 produced attributes，
condition 是直接表达式，构造期不提前执行优化器的 BOOLEAN 检查。
已有 OrderPreservingUnaryNode 通过 AliasProjectionOptions 保存原生排序适配信息；
本批没有改变该公共机制。三种已接线 slice 的实际准入用合法 INTEGER/Range 组合验证，
Tail 在三阶段均拒绝；DomainJoin root 在 Analyzer 拒绝、Optimizer 要求 recursive Subquery，
只在内部 Subquery 根下允许优化占位，后续必须消去，不能直接物理执行。
本五项及配套辅助合同已通过独立静态审查与聚焦实例/准入验证。


### Session catalog 表控制命令 LP 描述

新增 [九个表命令描述](../../modules/query/execution/include/lemo/execution/command/table_descriptions.hpp)：
AnalyzeTableCommand、AnalyzeColumnCommand、AnalyzePartitionCommand、DropTableCommand、
AlterTableSetPropertiesCommand、AlterTableUnsetPropertiesCommand、AlterTableRenameCommand、
TruncateTableCommand、RefreshTableCommand。逐项实读固定 AnalyzeTableCommand.scala:27–36、
AnalyzeColumnCommand.scala:36–70、AnalyzePartitionCommand.scala:43–114、ddl.scala:220–267/299–350、
tables.scala:187–219/460–478/1433–1442，以及 identifiers.scala:99–108；相关取证为
PlanResolutionSuite:778–826 的 v1/v2 表与视图属性命令（未运行）。

全部继承 LeafRunnableCommand，没有构造期目录访问。TableIdentifier 拆为 owned
(table,database,catalog) tuple 并重建 getter 值，保持 catalog 必须伴 database 的原值合同；
不保存共享可变结构。AnalyzeTable/AnalyzePartition 的 noScan 默认 true；Column 的
columnNames Option 保 None/空序列/重复顺序，allColumns 原值保留，互斥检查在源 run
内，不能移到 LP 构造器。分区值 Option 保 absent/present empty，表属性保大小写；
UNSET keys 不去重。Rename 的 old/new 两个标识符不混同，Truncate 保 None/Some(emptyMap)。

该组验收条件包括九项全字段与默认值、输出/表达式、复制/hash、值所有权及真实三阶段
准入拒绝；新增对应实例断言与 gate 场景。统计收集、分区规范化、目录修改、缓存失效、
表清理与表刷新仍缺消费者，run 在使用 session 前拒绝，不迁移这些执行逻辑。
当前已通过独立静态审查与聚焦实例/准入验证。


### 已解析函数占位与 EmptyRelation 逐项核对

本批核对既有 ResolvedPersistentFunc、ResolvedNonPersistentFunc、EmptyRelation，
实读固定 v2ResolutionPlans.scala:149–152/232–248、internal/connector/V1Function.scala:26–34、
EmptyRelation.scala:23–37 与 AQEPropagateEmptyRelation.scala:43 的构造消费点。
相关上游测试取证为 LookupFunctionsSuite 的 V1 catalog adapter:146–160；
PropagateEmptyRelationSuite 只作为相关优化用例，不能声称它直接测了 EmptyRelation 的全部实例合同。
本地 resolved_function_plans.cpp/empty_relation.cpp 已有相应合同，本批不改产品实现。

两个函数占位保持空输出/children/expressions、LeafNodeWithoutStats 的 dummy stats；
目录和普通 UnboundFunction 保对象身份，Identifier 按已有 NativeQualification 独立复制值；
V1Function 是 case class，其相等/hash 根据所持 ExpressionInfo 身份而非 wrapper 分配地址。
实例夹具禁止 initialize/load/bind，确保描述测试不暗中使用消费者。
EmptyRelation 的 logical 是隐藏 Product 字段而非 child，clone 保该字段共享，output
从其转发，构造时保存 ordering/isStreaming，统计与两个行数上界为零；普通 leaf resolved
不追随隐藏 logical 的未解析状态。公共 streaming 标志原字段保留，验证范围限于批处理。
三项均纳入真实 Analyzer/Optimizer Before/After 的节点族拒绝，已通过独立静态审查与聚焦实例/准入验证。


### Pipe、OrderedJoin 与脚本描述的逐项核对

本批核对既有 PipeOperator、OrderedJoin、ScriptTransformation，实读固定
pipeOperators.scala:50–54、CostBasedJoinReorder.scala:105–116、ScriptTransformation.scala
全部定义及 ReferenceAllColumns.scala:30–34。前两者分别是分析边界与 join reorder
内部 mimic，不等同于可直接执行的物理算子。OrderedJoin 直接拼接原 output，
即使保存 LeftOuter 也不套用普通 Join 的 nullable 扩展；不把规则产生条件搬到构造器。
Pipe 没有 maxRows 承诺。实读 JoinReorderSuite:118–135 和 BaseScriptTransformationSuite
脚本执行用例作为消费背景，未执行这些上游 suites，也未发现直接点名 PipeOperator
全部实例字段的专门上游 suite。

ScriptTransformation 的 schema 九个字段沿现有 owned 值类型保留，含 Option presence
与有序重复属性，类名只作元信息。output 是 Product 属性序列，参与表达式遍历和
类型替换；ReferenceAllColumns 引用完整 child outputSet，不把脚本输出当输入。
独立审查发现既有 OrderedJoin JSON 丢 condition，已按固定 TreeNode.scala:1116–1156
的 Product/Option/TreeNode 字段规则补 condition（None→null），并补相同 child/joinType
下 None/Some/不同条件的诊断区分断言。本批复用 catalyst_pipe_operators/catalyst_script_transformation 的已有完整实例/GC测试，
新增主实例合同与三项真实三阶段 gate 拒绝。没有启动脚本进程、加载 serde 或新增 PP。
本地显式 schema 值对象的 C++ aggregate 初始化是语言适配，不能解读为新增 Spark
默认参数。修正后已通过独立静态复审与聚焦实例/准入验证。


### Session catalog 表/视图展示 LP 描述

新增 [六个表/视图展示节点](../../modules/query/execution/include/lemo/execution/command/table_listing_descriptions.hpp)：
DescribeColumnCommand、ShowTablesCommand、ShowTablePropertiesCommand、ShowColumnsCommand、
ShowPartitionsCommand、ShowViewsCommand。逐项实读固定 tables.scala:796–832/907–1065
与 views.scala:395–419；实读 PlanResolutionSuite:1560–1587 的目录类型分流用例，
未发现上述六项全部字段的直接实例上游测试，不把 SQL parser/解析测试算作完整合同覆盖。

所有 output 都是必传构造字段，参与 expressions、相等/hash/属性替换，复制保留 ExprId；
不能用新建默认 schema 覆盖显式空/自定义输出。ShowTables 的尾部 isExtended=false、
partitionSpec=None 保持源默认值；pattern None 与 Some(empty) 分开，partition None
与 Some(emptyMap) 分开；源 run 的 pattern/目录/字段解析/分区限制不提前执行。
ShowColumns 保留显式 databaseName 与 TableIdentifier 原值，不在构造覆盖标识符。
DescribeColumn 保多段列名原顺序，ShowViews 的 databaseName 是必传 string。

该组验收条件包括六项全字段与默认值、Product output、复制/hash/类型替换与真实三阶段
LP 准入拒绝；run 在访问 session 前统一拒绝。目录展示、属性脱敏、列解析、分区查找、
结果格式化与 PP 留待消费者工作。本批已通过独立静态审查与聚焦实例/准入验证。

逐项核对还确认原同名扫描的 Call 候选只是 transport/grpc.hpp 的局部 RPC 请求宿主，
不继承 LogicalPlan，不能充抵 v2Commands.scala:1620 的 Call。清单已将它恢复为缺定义，
故总缺项数量有相应校正，不把名称误匹配算作完成进度。


### Session catalog 分区与加载命令 LP 描述

新增 [七个分区/加载命令](../../modules/query/execution/include/lemo/execution/command/partition_command_descriptions.hpp)：
AlterTableSerDePropertiesCommand、AlterTableAddPartitionCommand、AlterTableRenamePartitionCommand、
AlterTableDropPartitionCommand、RepairTableCommand、AlterTableSetLocationCommand、LoadDataCommand。
逐项实读固定 ddl.scala:479–558/585–658/676–714/924–951 与 tables.scala:320–361；
相关取证为 PlanResolutionSuite:893–910 的 v1/v2 SET LOCATION 分流（未执行），
没有把它外推成其余六项完整实例测试。

Serde 保留源构造期 require：className/properties 至少一个 Option present，
空 string/空 map 仍算 present；其余目录/分区约束属于禁用的 run，不提前执行。
AddPartition 持有有序重复 (spec,location Option) 对，Rename 的 old/new 角色分开；
Drop 保 specs 顺序/重复与 ifExists/purge/retainData 三个独立字段。
Repair 默认 cmd 为 MSCK REPAIR TABLE，保三个统计键常量与两个 bool 原值；
Location/Load 保原始路径与 Option spec，不做 URI 资格化或文件读取。

该组验收条件包括七项全字段、默认值/构造检查、owned 值、复制/hash 与三阶段真实
LP gate 拒绝；实例断言覆盖 None/present empty、大小写/重复、原始路径和 run guard。
目录服务、分区规范化/创建/删除、数据加载/移动、HDFS 扫描及统计更新不在本次迁移，
run 在 session 访问前明确拒绝。当前已通过独立静态审查与聚焦实例/准入验证。


### Sort、Sample、分布与观察节点逐项核对

逐项核对既有 Sort、Sample、Repartition、RepartitionByExpression、RebalancePartitions、
Deduplicate、CollectMetrics 及 RepartitionOperation 抽象角色；实读固定
basicLogicalOperators.scala:876–890/1751–1779/1795–1930/1943–1952/1989–2011，
RandomSampler.scala:85 的 epsilon 与本地 sort.cpp/sample_expand.cpp/repartition.cpp/
deduplicate.cpp/observation_lateral.cpp 的相应实现。相关上游取证为 DatasetSuite
173–190（分区）、981–1002（batch observation）、1078–1097（采样）；未运行其 JVM suites。

Sort 保排序、global、hint 与全局/分区上界。Sample 按 upper-lower 与 epsilon 验证，
不擅自限制单独端点；replacement 可增加行数，原始 seed/端点保留。Repartition 要正数，
仅 shuffle 可取 partitioning；RepartitionByExpression count=1 时为 SinglePartition，
Rebalance count=1 仍依表达式产生 Hash/Range/RoundRobin。两 Option count/advisory 互斥。
HasPartitionExpressions 的 SQLConf 是现有 C++ 显式 PartitionExpressionOptions 快照适配：
调用者须传当前查询配置，未传时默认 200；复制保留快照，不新引入进程全局 conf 或自动
声明与 Spark 环境配置已接线。Deduplicate 保 key 顺序/重复，仅保批处理合同。
CollectMetrics 保 name/metrics/child/dataframeId、空名/空指标 unresolved、canonical ID=0。
核对发现既有 JSON 只存 metricCount，丢失实际 metrics，已按固定 TreeNode Product
字段规则补表达式数组，并验证相同名称/数量下的不同指标可区分。

独立审查另确认两个分区节点的 as_code 使用 size_t 最大值传入 int32_t 截断上限，
目标平台窄化为 -1 后把所有 key 打印为空序列。已改用 int32_t 最大值，按固定
TreeNode.scala:1089–1095 的完整 Product 字段原则补相同 child/options、不同 key
的区分断言；该修正仅影响计划诊断，不增加物理分区能力。

最初的描述节点交付核对了字段、复制、辅助行为和当时的准入边界，并通过独立静态复审及聚焦验证。
现行逻辑准入测试分别核对合法和未绑定的 Sort、合法和非法的 Rebalance 键，以及
Deduplicate 的拒绝边界。Sample 的固定扫描输入及参数限制见[原生采样合同](spark-plan.md#sample-native-execution)，
Analyzer 及优化前后的 Optimizer 校验接纳合格的 CollectMetrics，物理交接见[指标包合同](spark-aqe.md#collect-metrics-translation-design)。
准入验证只覆盖对应的逻辑阶段。


### 配置与元数据 JSON 命令描述

新增 [SetCommand/ResetCommand](../../modules/query/execution/include/lemo/execution/command/configuration_descriptions.hpp)
和 [DescribeRelationJsonCommand](../../modules/query/execution/include/lemo/execution/command/describe_relation_json_command.hpp)。
实读固定 SetCommand.scala:41–235（含输出分支和 VariableName regex）、
DescribeRelationJsonCommand.scala:45–60/342–344；相关取证为 SparkSqlParserSuite:57–83 的
SET/RESET 与 v1 DescribeTableSuite:215–240 的 json_metadata 输出用例（未运行上游 suites）。

SetCommand 的 kv Option(pair(key,Option(value))) 原值保留，只有 Some(-v,None)
输出四列，其他输出 key/value；所有列 VARCHAR NOT NULL。output 是构造体 body val，
每实例稳定、clone 新建属性、排除 Product expressions/相等/hash。固定 hivevar:([^=]+)
全匹配用前缀/非空/无等号的等价字符判定，不新增 regex 引擎；函数只解析固定模式。
源 runFunc 的配置读取/写入/脱敏/环境查找不迁移，构造不解析 reducer 数字。
Reset 保 config Option presence、空输出与真实 IgnoreCachedData 角色。

DescribeRelationJsonCommand 继承 UnaryRunnableCommand，child 是其唯一孩子。
output 是构造字段：默认新建 json_metadata VARCHAR NOT NULL，保 comment 元信息
JSON metadata of the table；显式空/自定义输出原样保留，表达式替换/clone 保属性身份。
partitionSpec 与 isExtended 都保原值。源 run 的 JSON 结果组装、目录访问和 lazy
时间格式化器后续随消费者实现，本次不创建相应服务。
该组验收条件包括三项全字段/输出/复制/辅助模式合同及真实三阶段准入拒绝；
测试补模式、Option、两种输出身份、metadata、类型替换和 run guard。
已通过独立静态审查与聚焦实例/准入验证，不声明 SET/RESET 或 DESCRIBE JSON 可以运行。


### CTE 引用、定义与包装的逐项核对

本批核对既有 UnionLoopRef、CTERelationDef、CTERelationRef、WithCTE、UnresolvedWith
及 CTEInChildren 抽象角色，实读固定 cteOperators.scala:61–239、TreeNode.scala:1089–1156、
本地 cte_operators.hpp/.cpp 全部对应实现。相关上游测试取证为
ResolveRecursiveCTESuite:40–96 的替换形状与 TreeNodeSuite:367–415 的 Product JSON
规则；未运行 JVM suites。复用 catalyst_cte_operators 的完整引用身份、历史 tuple、
统计、复制、CTE ID 线程唯一性、包装和内层遍历场景，并补主实例与真实三阶段拒绝。

CTERelationRef 的 newInstance 保重复 ExprId 的等价关系并使用最后代表属性；
UnionLoopRef 每槽独立 freshen。引用 output 是 Product expression，统计由 source
statsOpt/显式 StatisticsOptions 快照提供。CTERelationDef 原历史 (plan,predicates)
只被 GC/相等/hash 保留，不进入普通 child/expression 遍历；两种递归自引用搜索分别
匹配 id 与 recursive 标记。原生既有 materialized bool 是 PG 语义 fence 扩展，默认 false，
不是 Spark 新字段，本批保持原行为。WithCTE children 顺序为 defs 后接主 plan；
UnresolvedWith 的命名定义是 innerChildren，保别名重复及顺序，普通孩子仍只有 query。
CTEInChildren 对每个普通孩子包装 WithCTE，空 defs 也不跳过。

核对发现上述五项 as_code 忽略输出/历史/主查询等字段，WithCTE 更是空参数；已补完整
构造字段，WithCTE JSON 另按固定 Product children 规则记录 plan/cteDefs 的子节点索引。
子节点索引使用首次结构相等匹配，不能直接按字段位置编号；合法的重复 definition
或 main 与 definition 相等时，按源 children.indexOf 生成 0/[0,0]。
测试覆盖该反例及相同 id/flags、不同 output/child 的诊断。当前五项及抽象角色已通过独立静态复审与
聚焦实例/准入验证；没有接入 CTE 的新分析规则、递归执行、共享物化或 PP。

UnionLoop 与 UnionBase **本批不标 1:1 完成**：实读固定 basicLogicalOperators.scala:
465–546、本地 union.cpp:18–181 后确认当前输出只接受事先对齐的 native 类型，而
Spark unionLikeMerge 还会按位置合并嵌套字段名称/可空性；C++ 现有守卫是保守前提，
不能当成完整等价迁移。UnionLoop 的 code_arguments 也仍遗漏 anchor/recursion。
清单在相应候选上保留 confirmed-gap，后续沿当前类型/注解 owner 继续处理，
不为本轮诊断修正新增另一套计算类型体系。


### 临时视图删除与 CREATE TABLE LIKE 描述

新增 [DropTempViewCommand/CreateTableLikeCommand](../../modules/query/execution/include/lemo/execution/command/legacy_table_metadata_descriptions.hpp)，
实读固定 ddl.scala:270–289、tables.scala:83–142；相关上游取证为
PlanResolutionSuite:746–762 的 temp view 分流与 DDLParserSuite:726–749 的 LIKE 字段
解析（未执行）。两项都是 LeafRunnableCommand，没有 Product 表达式或输出。
DropTempView 的 Identifier 沿既有 NativeQualification 拷贝成固定不可共享外来 owner
的值对象，按 namespace/name 相等；源 run 的 namespace 长度检查不放到构造器。

CREATE LIKE 的 target/source 分开保留，fileFormat 六个 owned 声明字段全部保存，
provider 保 None/present empty、properties 为默认空 map，ifNotExists 仍必传。
Scala 命名默认参数通过 C++ 五参数（省 properties）/六参数重载表达；不推断 provider、
不解析/读取原始 location，不加载 input/output/serde 类或访问源表目录。
实例断言覆盖值所有权、默认值/Option、存储格式全部字段、角色/复制/hash 与 run guard；
两项加入真实 Analyzer/Optimizer Before/After 拒绝列表，已通过独立静态审查与聚焦实例/准入验证，
目录/缓存删除与表创建均没有执行消费者。


### 旧式 DESCRIBE 与 SHOW CREATE 描述

新增 [DescribeTableCommand、DescribeQueryCommand、ShowCreateTableCommand、ShowCreateTableAsSerdeCommand](../../modules/query/execution/include/lemo/execution/command/legacy_describe_commands.hpp)
及 DescribeCommandBase 的 LP 组成角色，核对既有 SupervisingCommand。
实读固定 tables.scala:597–634/766–789/1080–1195/1314–1337、Command.scala:71–76、
parameters.scala:118–143；相关上游取证为 SparkSqlParserSuite:508–512 与
PlanResolutionSuite:915–935（未运行）。DescribeTable/两个 ShowCreate 的 output 是必传
Product 字段，参与表达式遍历/相等/hash/类型替换，clone 保持属性身份。

DescribeQuery 的 plan 是隐藏监督字段，ordinary children/innerChildren/expressions 均空；
其 output 为 DescribeCommandSchema 的 body val，构造/复制时新建、每实例稳定、排除
Product 相等/hash。simpleString 保原文并按 JVM trim 去末尾 <= U+0020 的字符。
withCTEDefs 必须显式将隐藏 plan 包成 WithCTE（即使 defs 为空），监督变换只调用一次
transformer 并 copy 新实例。C++ 通过既有 SupervisingCommandRole/CTEInChildrenMarker
组成 self-type，实读 parameters.cpp 的实际消费者使用 Role；测试直接调用原
MoveParameterizedQueriesDown，验证参数宿主确实移入监督计划。

保留 LP-only 执行边界：DescribeCommandBase 的源 protected Row-buffer append/
describeSchema、ShowCreateTableCommandBase 的 DDL/location/comment/properties/view
格式化方法属于 run 的结果消费，当前未迁移；后者只保留持有 table 的
ShowCreateTableCommandBaseRole，不宣称格式化 helper 已完成。四个 run 全部先于
session/目录访问拒绝，不引入 C++ Row 或另一个结果引擎。
该组验收条件包括四项构造/输出/监督/CTE/复制/实际参数规则与真实三阶段 gate 拒绝，
新增对应断言；已通过独立静态审查与聚焦运行，不声明 DESCRIBE/SHOW CREATE 可执行。


### 目录数据源写命令描述

新增 [InsertIntoDataSourceDirCommand](../../modules/query/execution/include/lemo/execution/command/insert_into_data_source_dir_command.hpp)，
实读固定 Spark 4.0.1 InsertIntoDataSourceDirCommand.scala 全文件（43–88 的 LP/执行边界）与
DDLParserSuite:49–88 的相关语法取证（未执行，解析产物是前置 InsertIntoDir，并非本命令运行测试）。
保留 storage 六个 owned 值字段、必传 provider/query/overwrite，LeafRunnableCommand 与 CTE
角色；query 是 innerChildren，不参与 ordinary children/expressions 或 leaf resolved 判定。
clone 保 query 身份，结构相等/hash/诊断仍包含它，withCTEDefs 显式 copy 包装 WithCTE，空 defs
也不能省略。目录/provider 的断言属于源 run，不提前放到构造器；本地 run 在任何 session、
数据源加载或目录访问前直接拒绝。无目录写入/PP 消费者实现。
新增实例合同与真实三阶段 LP gate 拒绝断言，已通过聚焦运行与独立静态审查。


### Filter 与 SubqueryAlias 既有合同核对

逐项实读固定 basicLogicalOperators.scala:333–360/1683–1749、LogicalPlan.scala:294–299
以及本地 Filter/SubqueryAlias 全部实现。相关上游取证包含 LogicalPlanSuite:166–171
的 false literal 行数边界（未执行）。Filter 保 child 输出/ordering，只有精确 false literal
令两个 maxRows 为零，NULL literal 仍沿源上界；constraints 拆 conjunct，去掉含相关子查询
的项后合并 child constraints。SubqueryAlias 仅加限定名而保持 Attribute 身份；metadata 只穿
leaf/alias 链，过滤 qualifiedAccessOnly，遇到 Filter 等非 leaf 则停止。构造重载、自动名称、
无表达式 Product、canonicalized 直接转 child 均沿既有实现核对并加入实例断言。

沿实际 Analyzer/Optimizer 读合同取证：Boolean Filter 可通过三个阶段，非 Boolean 明确拒绝；
SubqueryAlias 可通过 Analyzer/Optimizer Before，After 必须被 FinishAnalysis 消除，否则拒绝。
本批没有改写计算消费者；既有 AliasProjectionOptions 是 DuckDB ordering 兼容配置，并非 Spark
Product 字段，保留在原 owner。本轮两项已通过聚焦运行及独立审查，不外推为完整 SQL/PP 验证。


### SQL 函数创建命令描述

新增 [CreateSQLFunctionCommand](../../modules/query/execution/include/lemo/execution/command/create_sql_function_command.hpp)
与 CreateUserDefinedFunctionCommand 的 LP 组成角色；实读固定 CreateSQLFunctionCommand.scala:
50–68、285–486 的声明/私有消费边界，CreateUserDefinedFunctionCommand.scala:33–98 的基类及
SQL-language factory；相关上游取证为 CreateSQLFunctionParserSuite:68–106（未执行）。
保留全部 12 个必传 Product 字段，函数标识符三个分量 owned，Option text/Boolean 的 None、
Some(empty)/Some(false) 不合并；没有表达式或 child，输出空，保 IgnoreCachedData 角色。
factory 沿现有闭合 RoutineLanguage::SQL 生成相同声明，C++ 枚举不能表达源 null language。

只迁移 LP 构造及 SQL factory；基类 companion 的配置捕获、参数重复/NOT NULL/default/return
检查，以及 concrete 的 body analysis/签名/临时对象/循环引用和函数属性生成，均属于 disabled
注册消费者，当前不迁移、不声明已完成。源 run 才校验的缺失 body/不合法返回类型文本或 flags
不放到 LP 构造器；本地 run 在 parser/catalog/session 访问前明确拒绝。没有创建、注册、持久化
或执行 SQL UDF。本轮实例、角色、factory、clone/hash/诊断及真实三阶段 gate 拒绝已通过聚焦与独立审查。


### V2 字段删除与重命名描述

新增 [DropColumns/RenameColumn](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_column_identity_commands.hpp)，
配套 [FieldName/UnresolvedFieldName/ResolvedFieldName](../../modules/query/catalyst/include/lemo/catalyst/analysis/field_name.hpp)
仅为这两项 LP 的元数据表达式依赖。实读固定 v2AlterTableCommands.scala:175–215、
v2ResolutionPlans.scala:94–104/196–198、AstBuilder.scala:5051–5064/5228–5244，
以及 TableChange.java:152–162/240–250/484–523/737–768；相关上游取证为
AlterTableDropColumnParserSuite、AlterTableRenameColumnParserSuite 全文件（未执行）。

保有 UnaryCommand/AlterTableCommand、空输出、顺序与重复 FieldName Product expressions；
changes 只接受 resolved 字段，构造不提前拒绝。每次每槽分配新的 StringArray，drop 的 Boolean
使用既有 Java boxed Boolean singleton 描述，不能把数组共享回 LP 或将 None/null 混成 false。
ResolvedFieldName 的 path/完整 StructField 按既有 qualification owned，计算类型与 nullable
访问按源抛 INTERNAL_ERROR，不能把字段自身 dataType 当作此元数据表达式的计算类型。
其诊断使用 native 类型名称，metadata JSON 按 Spark TreeNode 的 empty metadata 规则显示；
完整 Metadata/type annotations 仍参加 owned 字段相等/hash，未引入类型运算或执行器。
实例断言覆盖隐藏元数据、未解析拒绝、替换类型守卫、空列表/重复、数组隔离、clone/hash；
两项实际 Analyzer/Optimizer 三阶段拒绝已通过聚焦与独立审查。无表修改消费者。


### 旧式字段 schema 修改描述

新增 [AlterTableAddColumnsCommand/AlterTableChangeColumnCommand](../../modules/query/execution/include/lemo/execution/command/legacy_column_schema_descriptions.hpp)，
实读固定 tables.scala:230–318、ddl.scala:363–466、ResolveSessionCatalog.scala:53–67；
相关上游取证为 AlterTableAddColumnsSuiteBase:38–54 及其 V1 宿主、
PlanResolutionSuite:1507–1538（后者验证 V2 前置 AlterColumns，并非本旧式命令执行；均未运行）。
保持 LeafRunnableCommand，表标识符 owned；add 的 colsToAdd 是 Seq[StructField]，保顺序/
重复/空列表；change 的 lookup columnName 与 newColumn.name 是独立字段，构造不提前做
运行期兼容性或默认表达式分析。StructField/schema 使用既有 NativeQualification，完整 metadata/
嵌套注解参与相等/hash/复制，不在 LP 中运行默认值、collation/type evolution 或 catalog 修改。
诊断沿 native 类型名字及 Spark empty metadata JSON 的既有适配；没有 Product expressions。
run 在任何 session/catalog/provider/default 分析前拒绝。实例/三 gate 拒绝已通过聚焦与独立审查。


### 旧式建表与数据源建表命令描述

新增 [CreateTableCommand/CreateDataSourceTableCommand](../../modules/query/execution/include/lemo/execution/command/table_creation_descriptions.hpp)，
实读固定 tables.scala:167–175、createDataSourceTables.scala:51–128，补充读取
ReplaceCharWithVarchar.scala:51–59 的元数据 copy 消费；相关上游取证为
PlanResolutionSuite:278–300 的前置 CreateTableV1 schema/provider 测试（未执行，
不是这两个命令的执行证据）。两项都是 LeafRunnableCommand，必传 CatalogTable/
ignoreIfExists，没有 Product expressions/child，空输出。

CatalogTable 沿既有 owner 的 21 字段及 schema NativeQualification 完整 owned，保持 owner/
时间/统计/忽略属性等原值，不从会话或时钟补值。克隆、相等/hash 保全部 catalog 字段。
诊断为 native JSON（非 Spark JVM 字节格式/非 wire 协议），含完整顶层 catalog/storage/
bucket/schema/stat 字段；schema 类型用 native 名称、metadata JSON 按既有空 metadata
规则，完整 metadata/嵌套注解仍保在声明；histogram double 用最大往返精度的字符串表示，
避免非有限浮点生成非法 JSON。这是规划诊断，不是值/行传输编解码。
数据源命令源 run 的 VIEW/provider 断言、目录存在判断、schema/provider 解析与 metastore
写入均不移入构造器；两个 run 在访问 session/文件/目录前明确拒绝。
实例/clone/hash/三 gate 拒绝已通过聚焦与独立审查，没有创建表或探测数据源。


### 数据源 CTAS 命令描述

新增 [CreateDataSourceTableAsSelectCommand](../../modules/query/execution/include/lemo/execution/command/create_data_source_table_as_select_command.hpp)，
实读固定 createDataSourceTables.scala:144–250 的完整声明、run 与 CTE helper；相关上游取证为
PlanResolutionSuite:2898–2911 的 CTAS 前置语法限制（未运行，不作为本命令执行证据）。
保 CatalogTable、SaveMode、query、outputColumnNames 四个必传字段；源构造 assert(query.resolved)
直接保留，不能因为 run 被禁用而省略。四种 SaveMode 原样保留，table schema/provider/type/
位置检查仍留 run，输出列名保空列表/重复/空串，不在构造补齐或做 arity 验证。
query 是 innerChildren，普通 children/expressions 为空，clone 共享 hidden query 身份；
withCTEDefs 显式复制包装查询，空 definitions 也要包装，未解析定义令新 query unresolved
时仍按构造不变量拒绝。native CatalogTable 诊断复用前一节同一 owner，无新 wire 协议。
run 先于任何目录/provider/session 访问抛错。实例、clone/CTE/全部 modes/真实三阶段拒绝
已通过聚焦运行与独立审查，未实现 CTAS 写入或表元信息提交。


### V1 数据源插入命令描述

新增 [InsertIntoDataSourceCommand](../../modules/query/execution/include/lemo/execution/datasources/insert_into_data_source_command.hpp)，
实读固定同名 Scala 全文件；相关上游取证为 InsertSuite:935–960 的真实插入 schema/NOT NULL
消费失败边界（未运行；本批不迁移该执行行为）。复用现有强类型 LogicalRelation GC 指针，
另保 query/overwrite：两张 plan 均为隐藏 Product 字段，但 innerChildren 只有 query，
普通 children/expressions 空，leaf resolved 不检查隐藏 query；不能把 relation 加入 innerChildren
或把 query 偷改成 Unary child。默认 clone 保两字段身份，显式 CTE 方法只包装 query，空 defs
同样包装。结构相等/hash 保两张 plan 与覆盖标志，diagnostics 沿各自既有 native 定义，
该实例批本身不认证 LogicalRelation 的完整合同；后续逐项核对及未运行状态见 [V1 关系 owner](spark-plan.md#logical-relation-source-contract)。

实例夹具使用已有 BaseRelation/LogicalRelation，schema/session 接口一旦访问即失败；没有加载
provider、Dataset、InsertableRelation 或 recache。run 在上述消费者访问前直接拒绝；真实三阶段
LP gate 拒绝与复制/遍历/CTE/身份断言已通过聚焦及独立审查，不新增 V1 写入或缓存能力。


### CREATE INDEX 元数据描述

新增 [CreateIndex](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/create_index.hpp)，
实读固定 v2Commands.scala:1487–1500、Analyzer.scala:3950–3959 的字段解析消费，
对应上游取证为 catalyst DDLParserSuite:2515–2531（未运行）。保 UnaryCommand/table child
与六个必传字段；columns 为有序 Seq[(FieldName, Map)]，不能压成按 FieldName 去重的 map。
各槽属性与全局 properties 分开 owned，空/重复列、空 indexType、原始大小写均不改写。
resolved 恰为 table resolved 且所有 FieldName resolved，不读取元数据表达式的 dataType/nullable。
补读固定 QueryPlan.scala:221–251/280–302 后，独立审查纠正了最初实现的 tuple 展开错误：
源通用表达式遍历/mapExpressions 不递归 Tuple2，故 expressions 应为空；Analyzer 通过显式
columns.map/copy 解析字段。测试验证通用 transform 的 callback 调用数为零、节点保持原身份，
另用显式 columns copy 构造已解析声明，不把 tuple 头暴露给通用改写。GC 沿既有 vector/pair
traits trace，不增加非托管引用；读取 property map 使用已拥有值直接复制，不扩展通用 FieldRead。
完整构造字段进入结构相等/hash/native 诊断。实例、空/重复/属性隔离、解析前后/clone 及真实
三 gate 拒绝已通过修正后的聚焦与独立复审。
不迁移字段解析规则、目录索引 API 或索引构建消费者。


### Window、WindowGroupLimit 与 Expand 既有合同核对

逐项实读固定 basicLogicalOperators.scala:1199–1236/1240–1369，hints.scala:202，
本地 window.cpp、sample_expand.cpp 的 Expand 部分与 grouping_expand.cpp 全部；上游相关
取证为 LogicalPlanSuite:154–171、ResolveGroupingAnalyticsSuite:69–91、
InferWindowGroupLimitSuite:49–73（未运行）。Window 保全部 named/partition/order/hint 字段，
child 输出后接结果、windowOutputSet/produced、仅 maxRows 显式传播；
maxRowsPerPartition 按 LogicalPlan.scala:98 的基类默认返回自身 maxRows，不沿 child 分区界或返回 None。WindowHint 在固定源为
无实现的抽象类，本地维持实际受管 hint 对象身份，None/不同实例仍有区别。
WindowGroupLimit 只构造期检查 nonempty order/positive limit，rankLikeFunction 仍为
通用 Expression，计算类型/真实 bound ranking 的检查属于准入；两种行数上界沿 child，
不擅自按 limit 截断。

Expand 保 nested projections 与 Product output、仅 projections.references、结构多重集
output diff child.output、清空 metadata/constraints、BigInt 乘法溢出与分区上界回退。
GroupingSets companion 的重复 ExprId 集合、附加 grouping position、fresh 输出、位掩码
与 32/64 位 JVM shift 已沿既有实现核对。C++ 将源 GroupingID 的配置类型显式随 gid
Attribute 注入，factory 只接受已确定的 native INTEGER/BIGINT，不新增全局 GroupingID
或第二套类型运算；既有 grouping_expand 测试覆盖两宽度、重复/空集合及溢宽反例。

核对发现三项 code/JSON 只记计数或受显示上限截断，遗漏真实数组/输出/rank/hint，现补齐
完整构造字段；hint 的 native 诊断用 heap-local identity token，native 类型仍沿既有打印，
不声称 JVM 字节格式或可持久化 wire。未改计算/PP 或执行阶段。
实际 read owner 已有 qualified Native Window/WindowGroupLimit/Expand 消费，不能误写成
“PP 全无”：补直接 bound RowNumber/order/ROWS-frame 的三阶段接受，以及 generic rank
LP 可表示但准入必须拒绝的反例；普通未 bound/非法输入仍沿原守卫。
本轮选 formal LP、实际 admission，并复用/运行直接相关 window、sample_expand、
grouping_expand、infer_window_group_limit 既有测试，文档和模块边界单列。
本轮已通过聚焦与独立复审：主轮其余六项通过，formal 的错误分区上界断言按基类修正后单项补跑通过，复用未变产品的其余证据。不将描述核对外推为全部窗口、GroupingSets SQL 或运行域完整支持。


### V2 CreateTable / ReplaceTable 与列定义依赖

新增 [CreateTable/ReplaceTable 与 V2CreateTablePlan 角色](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_create_table_commands.hpp)，
配套 [ColumnDefinition](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/column_definition.hpp)、
[OptionList/UnresolvedTableSpec](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/table_specification.hpp)
和 [IdentityColumnSpec](../../modules/query/catalyst/include/lemo/catalyst/catalog/identity_column_spec.hpp) 的必要纯元数据依赖。
实读固定 v2Commands.scala:469–516/551–578/1514–1581、ColumnDefinition.scala:37–135/197–215、
IdentityColumnSpec.java 全文件、ColumnImpl.scala:23–32、DataTypeErrorsBase.scala:27–41、
QueryCompilationErrors.scala:3654–3665 及 error-conditions.json 的 INVALID_DEFAULT_VALUE/3113；
对应上游取证为 catalyst DDLParserSuite:2695–2722/2871–2889/2920–2947（未运行）。

两个 LP 保 UnaryCommand 与 C++ self-type 角色，所有列/partitioning/spec/存在标志是必传字段；
columns 是表达式，只有表达式形态的 UnresolvedTableSpec 才进入普通表达式遍历。
固定源 TableSpecBase 的两种实现用受管指针的闭合 tagged 组合保存，不存不受 GC 跟踪的
接口裸指针；原 TableSpecBase/TableSpec 无需改继承或增加另一个 LogicalPlan 根。
tableName 先要求 name resolved 且为 ResolvedIdentifier；tableSchema 按列的 toV1Column
生成并缓存 owned 元数据，cache 排除 Product 相等/hash，复制重新建立 cache。
withPartitioning 原样复制完整字段，不把不同 slot 或重复 transform 合并。

V1 comment/CURRENT_DEFAULT/EXISTS_DEFAULT 按 StructField 的 Option(null)→None 语义读取；
任一 default 为 null 都不调用 parser，保留键清理行为。GeneratedColumn 的 Some(null)
与 None 不同，本地 optional<string> 无法表示时显式拒绝，不能静默抹除生成列标记。

ColumnDefinition 保八字段和可选 DefaultValueExpression 唯一 child；只在构造拒绝 generation
与 identity 同时存在（present-empty generation 也算存在）。toV1Column 保原注解并覆盖源保留
键，literal 的 EXISTS_DEFAULT 沿既有 native Literal.sql；toV2Column 只把已有 literal 转成
既有 connector LiteralValue/ColumnDefaultValue，不运行常量求值。非 literal 即使可折叠也按
INVALID_DEFAULT_VALUE.NOT_CONSTANT/42623 拒绝；相关 SQL 诊断沿现有 DataTypeErrorsBase。
fromV1Column 只调用显式传入、未持久化的 frontend ParserInterface，解析 CURRENT_DEFAULT
而非 EXISTS_DEFAULT，并清除固定保留键。未接 CheckAnalysis 的默认值配置/冲突分析规则。
identity 是三个不可变 scalar 的 closed native 快照；源构造允许 step=0，不能提前施加生成器
运行期限制。不增加身份值生成、sequence 服务或表写入。

OptionList 保 tuple key 的顺序/重复，显式 children 是 value 表达式，保持 MAP(VARCHAR,VARCHAR)
描述，不在构造把这些表达式强制求值/转换。UnresolvedTableSpec 的 dataType 路径保 3113
条件；simpleString 的 properties 红线实读 Utils.scala:2718–2739/2757–2800 和 config/package.scala:
1260–1268：Map overload 从本 map 的 spark.redaction.regex 取模式，匹配 key 或 value 后只
替换 value，不读取全局 SQLConf。本地已限定默认 ASCII 模式及空模式；其他 Java regex 在
诊断处显式拒绝，原属性仍完整保留，不假冒完整 Java regex 移植。

列元数据 JSON 是既有 Column.metadataInJSON 的专用注解格式，非 Row/value/Shuffle 编解码。
有限数值/数组/嵌套 metadata 通过既有 CatalogV2Util parser 做往返，整数形 double 保留小数
标记以免误读为 long；非有限 double 格式化尚未核实，明确拒绝，不偷偷转成字符串或丢值。
完整 metadata/类型注解仍保在 LP 声明与 toV1Column 中。native 类型与 Literal.sql 打印、
现有 connector Transform 的所有权/equals/hash 原样保留，本批不宣称重新移植完整 transform
类型家族或 JVM 格式。上述适配与拒绝边界计入当前描述的范围，不外推 SQL/PP 支持。

本轮补实例/角色/schema/default/identity/typed rewrite/GC/clone/hash/真实三阶段拒绝断言，
更新原 resolve_catalogs 测试的旧 toV2-stub 预期，并选 table_metadata 复用验证旧描述。
已通过 聚焦报告 `runs/test-runner/20261201T151358Z-853cd798/report.json` 和独立快照 68 审查；没有接入 V2 建表/替表消费者、分析阶段或公开 wire 协议。


### SQL 函数包装 LP 与数据源 CreateTable

逐项实读固定 analysis/SQLFunctionNode.scala:33–67 与 core/plans/logical/SQLFunctionNode.scala:
32–44；两个包的 SQLFunctionNode 合同相同，分别在清单核对后复用同一
[本地定义](../../modules/query/catalyst/include/lemo/catalyst/analysis/sql_function_node.hpp)。
SQLFunctionNode 是单子容器，output 透传、function 不进入表达式遍历；stringArgs 只显示
函数名，但 code/JSON 保留声明与 child。SQLTableFunction 保 name/function/inputs/output，
是带 SQL_TABLE_FUNCTION pattern 的叶节点；inputs 后接 output 为普通表达式槽，替换输出
仍须 Attribute。两者构造按源拒绝 TABLE 参数 pattern；错误 functionName 复用 DataTypeErrorsBase 的
toSQLId(String)，先 parseAttributeName 再逐段引用，保留 dotted/backtick 名称而不是整段
FunctionIdentifier quoting；两个 native 构造重载分别覆盖。本次补齐完整诊断字段，不改变
函数展开、目录注册、函数求值或状态权威。SQLFunction.scala:50–85 的十二字段声明已核读；
既有 closed native declaration/immutable rewrites 保持，类型显示及 TreeNode metadata={}
沿本地诊断约定，不声明 JVM 字节格式一致。

实读 EliminateSQLFunctionNode.scala:30–48 的后分析剥离/未展开失败路径，并复核已有
[SQL 函数包装测试](../../modules/query/catalyst/tests/sql_function_wrappers_test.cpp)。
上游 SQLFunctionSuite.scala:34–79 的 scalar/subquery/table 调用场景已阅读、未运行；
本地只验证 wrapper 合同、实际 native constant cleanup 和边界拒绝，不宣称这些 SQL 调用已支持。
新增 >25 参数/输出诊断、完整声明区分、clone/hash、typed rewrite 及三阶段准入拒绝断言。

另补 [execution.datasources.CreateTable](../../modules/query/execution/include/lemo/execution/datasources/create_table.hpp)，
对应固定 core/execution/datasources/ddl.scala:43–70，不能与 V2 CreateTable 或 runnable
CreateTableCommand 混计。保 CatalogTable/SaveMode/optional query 三字段；query 是普通 child，
output 空且 resolved 恒 false。provider 必须 present（空字符串仍为 present）；无 query
时仅 ErrorIfExists/Ignore，可带 query 时四种 SaveMode 都保留，未提前施加运行期 schema
或 provider 检查。locationQualifiedOrAbsent 在 valid URI text 域沿
[Java 17 URI.isAbsolute](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/net/URI.html#isAbsolute())
的 scheme 语义，/absolute/path 不等于 absolute URI，opaque urn 仍算 absolute；未引入通用
URI parser。实读 rules.scala:140–166/658–678 的预处理/位置归一化消费者，均未接入。
DDLParserSuite.scala:49–79 的 URI 元数据夹具已阅读，未找到该 LP helper 的直接源单测；
本地断言由上述固定类与 Java URI 合同推导，覆盖 optional child、构造拒绝、复制及位置域。

本组四个清单条目已通过独立快照 71 审查；70 的 formal/admission/module checks 通过，
71 修正 TABLE diagnostic 后 wrapper/documentation 通过。报告分别为
`runs/test-runner/20261201T152423Z-8e7193e8/report.json` 与
`runs/test-runner/20261201T152621Z-fff43685/report.json`。实际三个准入 gate 仍拒绝，不扩展 PP/执行。


### V2 CTAS / RTAS 的 AnalysisOnly 描述

新增 [CreateTableAsSelect/ReplaceTableAsSelect/V2CreateTableAsSelectPlan](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_create_table_as_select.hpp)，
实读固定 v2Commands.scala:410–467/521–538/568–591、Command.scala:58–65 与
TreeNode.scala:789–829。节点保七字段、必传 writeOptions/存在标志及默认 isAnalyzed=false；
以单一 AnalysisOnlyCommand GC 根组合 V2CreateTablePlan 和 CTE 角色。分析前 name/query
是普通 children，分析后两者都转为 inner children；markAsAnalyzed 不捕获会话或执行环境。
clone 沿源 Product makeCopy，分析后保留 hidden name/query；本地通用 TreeNode clone
经 zero-child copy 的适配保留隐藏字段，仍由通用 wrapper 保存 Origin/tags，不另行绕过。
native 公开 child arity 拒绝沿现有异常惯例，不声明 JVM throwable
类或错误消息字节一致。

tableSchema 缓存 query.schema 的 owned 快照；columns 每次从 query.schema 新建
ColumnDefinition，comment 来自 field.getComment，default/generation/identity 均 None，
原 metadata 保留，即使含这些保留键也不在此解析。derived columns 不是构造参数，不作为
本节点独立 Product 表达式；只有 UnresolvedTableSpec 才进入普通表达式槽。
withCTEDefs 始终只包装 saved query，空 defs 也包装；withPartitioning/name-query copy 保留
其余字段与 analyzed 状态。

resolved 按源只检查当前 childrenResolved 和所有 partitioning reference 是否存在于 query
schema；不额外检查 tableSpec 表达式。源默认 StructType.findNestedField 是大小写敏感、
includeCollections=false；实读 StructType.scala:324–379、DataTypeErrors.scala:161–167/
216–225，error-conditions.json 的 INVALID_FIELD_NAME/AMBIGUOUS_COLUMN_OR_FIELD，
以及 connector Expression.java:55–63/NamedReference.java:40 的默认 references 递归。
本地专用 helper 保 struct 路径与重复列歧义，不启用数组/map 穿透；TUPLE 缺 logical field
annotations 时显式拒绝，不猜名称。没有增加通用类型推导、Java connector 实现或计算 kernel；
现有 transform ownership/equality 与 V2 CreateTable 同样保留。

上游 DDLParserSuite:1044–1063/2581–2607 的 CTAS/RTAS 字段对照及 StructTypeSuite:
299–369 的精确名字/缺失/非 struct/歧义边界已读、未运行。本地补两种命令的真实角色、
分析显隐、fresh columns/schema ownership、CTE、clone/hash、特殊 resolved 短路、nested
字段和 typed spec rewrite 断言；before/after-analysis 两态均在三个实际 LP gate 拒绝。
本批两个具体描述及角色已通过独立快照 73 审查及四项聚焦检查，报告为
`runs/test-runner/20261201T153246Z-96fddf5c/report.json`；不增加 V2 写入 PP/执行或分析批次。


### InsertIntoStatement 与 ParsedStatement 角色

新增 [InsertIntoStatement/ParsedStatement/UnaryParsedStatement/LeafParsedStatement](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/insert_into_statement.hpp)，
实读固定 statements.scala:43–56/171–191、TreeNode.scala:201/789–829、LogicalPlan.scala:49。
ParsedStatement 保空 output、final resolved=false 与 CTEInChildren；单子/叶形状保实际继承。
INSERT 保七字段及 byName=false 默认，只有 query 为普通 child，table 是强引用 Product
字段，不属于 children/innerChildren/expressions。metadataOutput 仍沿普通 query child；
不因 output 为空抹除源 metadata 传递。三个 require 依源顺序检查 overwrite+IF NOT EXISTS、
static partition Option 存在性及 BY NAME/指定列互斥；Some(empty) 是静态分区，空 map
的 forall 为 true，列名重复或 present-empty 不在此归一化。

withCTEDefs 通过单子 copy 只包装 query，空 defs 也包装；普通 child rewrite 保 table 原身份。
clone 则实读源 Product 的 containsChild 结构相等 set：若 hidden table 与 query 结构相等，
两者各自 clone；不等时 table 保原身份。专门 clone 包装保根 Origin/tags，避免与普通 child
替换混用。typed native Product 不提供任意 Scala Any iterator；本具体节点的 partition map
值为 Option[String]。实读 SQLConf.scala:6742–6757、Utils.scala:2757–2785：redact 只匹配
String 值，不能因为 key 为 PASSWORD 就把 Option[String] 错当 String 替换，诊断保留
None/Some(empty)/Some(value) 的区分。没有新增通用 metadata/value codec 或 JVM 正则依赖。

上游 PlanParserSuite:426–454 及 DDLParserSuite:1545–1585 的 insert/overwrite/partition/
指定列形状已阅读、未运行；实读 Analyzer.scala:1144–1160/1273–1298 的显式 table 解析和
V2 写入转换，均未接入。新增本地正常/拒绝、hidden Product clone 的同指针与结构相等反例、
Origin/tag、CTE 与实际三阶段拒绝断言，另用纯描述夹具核对 LeafParsedStatement。
本批一个具体节点及三个角色已通过独立快照 74 审查与四项聚焦检查，报告为
`runs/test-runner/20261201T153731Z-488a72f4/report.json`；不扩展写入分析或 PP/执行。


### Generate 既有合同核对与旧式视图绑定命令

逐项核对既有 [Generate](../../modules/query/catalyst/src/plans/logical/generate.cpp)，
实读固定 basicLogicalOperators.scala:289–333 完整类与 GenerateOptimizationSuite.scala:
41–79 的字段裁剪形状，复核现有 [Generate 合同测试](../../modules/query/catalyst/tests/generate_test.cpp)。
六字段/父角色/pattern、unrequired index 的 set 过滤、generator-only输入可见性、element
schema/output 宽度与延迟 resolved、raw producedAttributes、outer nullable、qualifier
替换、copy/clone/hash 和 cache 重建沿既有实现。没有修改计算或扩展 generic generator
执行。本批补 full code/JSON：generator/indices/outer/qualifier/generatorOutput/child 均完整，
不再用短 argString 或 outputCount 替代 Product；短诊断补 generated output 并保 maxFields
截断，>25 索引/输出与 None/Some(empty) qualifier 有独立断言。

实读 native analyzer:709–719、optimizer:791–821、catalyst_query.cpp:206–226 及
spark_strategies.cpp:280–289。Generate 家族已有 integer-series 特化与 optimizer-after 的
ReplicateRows→ReplicateRowsExec 路径，不能宣称整个家族无 PP。本批实际准入断言覆盖
合法 set ReplicateRows after 接受、analyzer/before 拒绝，以及合法 LP 的 generic Explode
在三阶段拒绝；integer-series 专有路由仅经静态复核，运行覆盖尚未核实。

另补 [AlterViewSchemaBindingCommand](../../modules/query/execution/include/lemo/execution/command/alter_view_schema_binding_command.hpp)，
对应固定 views.scala:352–385/ResolveSessionCatalog.scala:420–421：实际 LeafRunnableCommand，
必传 name/schemaMode 两字段，保所有五种既有 ViewSchemaMode，构造不提前执行临时视图
检查。run 在 session/catalog 访问之前拒绝，未接 view properties 更新、uncache 或目录写入。
源 view-schema-binding.sql:38–53 和 view-schema-evolution.sql:139–150 的 ALTER VIEW 流程
已阅读、未运行；本地只验证描述/clone/所有模式及实际三个 gate 拒绝，不声明这些 SQL 行为。
本批两项已通过独立快照 76 审查及五项聚焦检查，报告为
`runs/test-runner/20261201T160926Z-55270eff/report.json`。


### 旧式建视图 / ALTER VIEW AS / 数据源临时视图

补 [CreateViewCommand/AlterViewAsCommand](../../modules/query/execution/include/lemo/execution/command/create_view_command.hpp)
与 [CreateTempViewUsing](../../modules/query/execution/include/lemo/execution/datasources/create_temp_view_using.hpp)。
实读固定 core/command/views.scala:65–240/254–341 完整两个类，以及 datasources/ddl.scala:
76–148、SparkSqlParser.scala:395–407、ResolveSessionCatalog.scala:420–433、
catalyst/analysis/view.scala:90–116 的三个 ViewType；未实现其目录/分析执行/别名生成 helper。
这些行为只会从已拒绝的 run 进入，不把 helper/SQL 能力记为完成。

两个带查询的视图命令同时实现 Source RunnableCommand 与 AnalysisOnlyCommand。
[RunnableCommandRole](../../modules/query/execution/include/lemo/execution/command/runnable_command.hpp)
是无状态 C++ self-type 接口，原 RunnableCommand 继承该接口、原 children/metrics/run 合同
保持；新 [AnalysisOnlyRunnableCommand](../../modules/query/execution/include/lemo/execution/command/analysis_only_runnable_command.hpp)
只保留一个 AnalysisOnlyCommand GC 根并组合 runnable/CTE 角色，不能多继承两个 Command
根。接口不存 GC/会话指针；实际执行消费者仍只处理既有形态，新节点在三个准入 gate 拒绝。
临时视图 collation 元数据沿 v2Commands.scala:1382–1384 的 CreateTempView 纯角色；
[ViewType](../../modules/query/catalyst/include/lemo/catalyst/analysis/view_type.hpp)是三个闭合 native enum，
没有 JVM 对象或新增生命周期权威。

CreateViewCommand 保十三字段，SchemaUnsupported/false/空 referredTempFunctions 默认；
AlterViewAsCommand 保五字段及相同分析默认。查询分析前为普通 child，分析后为 inner child。
markAsAnalyzed 读取显式传入 AnalysisContext.values().referred_temp_function_names 的既有
集合快照，替换而非合并构造时序列；后续集合变更不影响已捕获向量，手工构造的重复/空函数
名仍保顺序。未增加 AnalysisContext 接口或模块依赖，沿现有 execution→optimizer→analysis
依赖与 CacheTableAsSelect 的相同读取接口；不捕获上下文对象。clone 使用通用 Origin/tags
包装，分析后零 child copy 保 hidden query；CTE override 两态始终包装 saved query，空 defs
也包装。构造不提前执行列数/临时对象/循环引用/SchemaEvolution 与指定列等 run 校验。

CreateTempViewUsing 保六字段、None 与 Some(empty) schema 区别及原 options；构造仅做源
present database 拒绝，保 _LEGACY_ERROR_TEMP_1292（无 SQLstate）与 TableIdentifier 的
逐段 quoted toString，Some(empty database) 也拒绝。不提前拒绝 Hive/空 provider，run 在
lookup、分析和目录写入之前拒绝。argString 实读 SQLConf.scala:3612–3620/6742–6757、
Utils.scala:2757–2785 和 config/package.scala:1260–1268：从实际当前 SQLConf 读取 URL
与 secret 两个模式，依序匹配 key/value 并只替换 value。本地支持固定默认模式和空模式；
其他 Java regex 显式拒绝，声明值保留，未声称完整 Java 正则或 JVM 诊断字节相同。

源 core DDLParserSuite:533–577 的 global view /注释/collation/字段对照及已读 view-schema
SQL 资源提供上游取证，未运行 Spark suite。本地补三种 ViewType、十三/五/六字段、两态
children/innerChildren、context snapshot、重复序列、Origin/tag clone、CTE、Schema/default
与真实三阶段拒绝断言，同时核旧 runnable 叶的接口/metrics/run 边界；本批三项已通过独立快照 78 审查和四项
聚焦检查，报告为 `runs/test-runner/20261201T161956Z-9490eb7d/report.json`。


### SQL scripting 控制节点的剩余描述

补 [CompoundBody/IfElse/While/Repeat/SearchedCase/SimpleCase/Loop/For/ExceptionHandler](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/sql_scripting_control_descriptions.hpp)
九个具体 LP。实读固定 SqlScriptingLogicalPlans.scala 全文件、SqlScriptingErrors.scala:
192–206、SqlScriptingException.scala 全文件、error-conditions.json 的 INVALID_HANDLER_DECLARATION，
TreeNode.scala:201/789–829，以及现有 DataTypeErrorsBase 的 ROOT uppercase 适配。
CompoundPlanStatement 用无状态 self-type 接口组合，普通语句保 LogicalPlan 根，CompoundBody
保实际 Command 根；已有 SingleStatement/Leave/Iterate/Error 四节点仍有相同语句角色，
不引入两个 GC 根或替代脚本执行阶段。

CompoundBody collection 是唯一普通 children；handlers/conditions 是强引用 Product 元数据。
withNewChildren 按固定源仅重建 collection/label/isScope，故 handlers/conditions 回默认值；
clone 按 Product 保存完整字段与 Origin/tags，hidden handler 与当前 child 结构相等时才独立
clone。native condition-map clone 复制逻辑键值到受管 map，适配源 JVM 反射 Map 容器表示，
不移植 JVM 反射器。可变 map/set 由专用受管对象唯一持有，可在多个描述间显式共享；
trigger 对象本身按引用身份比较，不能把相同集合内容误判为同一触发器。

While/Repeat children 均为 condition 后 body；Loop 仅 body；For 为 query 后 body，label/
variableName 的 None 与 Some(empty) 分别保留。IF/SEARCHED CASE 保三字段和条件/分支
计数；其 withNewChildren 的固定源实际顺序是先 dropRight 再取剩余 last 作为 else，本地
原样保留，并覆盖零条件时取空 last 的拒绝边界；Product clone 直接复制字段，不调用这个
分支重选逻辑。SIMPLE CASE 仅 conditionalBodies 为 children，caseVariable/conditions 为
普通表达式，elseBody 是隐藏 plan；clone 仍按 containsChild 的结构相等 membership 判断
隐藏 else 是否需要 clone，不将它强行增列为 child 或 inner child。

ExceptionHandler 保 trigger/body/type，EXIT/CONTINUE 两种源模式；trigger 支持两种共享
可变集合、两个布尔量和四个 addUnique helper，构造不提前执行组合/SQLstate 格式校验。
重复声明错误保具体 condition、42K0Q、condition/sqlState 参数及 Origin/line；native
SqlScriptingException 只适配此处需要的两个声明错误，payload 自有且无任意 Throwable cause。
uppercase 重用已存在 DataTypeErrorsBase 的 ASCII ROOT 域；Unicode ROOT 转换未移植时
显式拒绝，原始 Unicode 集合元数据仍可持有，不伪称完整 Unicode 规范化。

上游 SqlScriptingParserSuite:740–765/2318–2338/2998–3028 的条件/嵌套循环/handler 结构已读，
未运行 JVM parser/执行 suite。本地补字段/角色、共享元数据、结构相等隐藏字段 clone、
Origin/tag、两个 copy 特殊顺序、typed children/expressions、错误 helper 与九节点三阶段
拒绝断言；复用同个 formal suite 重跑已有四个脚本叶合同。本批九项已通过聚焦验证与独立审查（`runs/test-runner/20261201T164245Z-44bc660b/report.json`），
没有循环、异常处理器、SQL statement interpreter 或 Row 计算实现。

### ExplainCommand 与 ExternalCommandExecutor 描述

逐项核读固定 Spark 4.0.1 commands.scala:145–248、ExplainMode.scala 全文、
Command.scala:71–76 及 ExternalCommandRunner.java 全文，对照现有两个命令的 prepare、
run、copy、结构身份与参数下推的 SupervisingCommandRole 消费链。
[ExplainCommand](../../modules/query/execution/include/lemo/execution/command/explain_command.hpp)
现在可以仅以 logicalPlan/mode 构造描述；隐藏计划不是 children/innerChildren/expressions，
因此其未解析状态不改变命令本身 resolved。五个模式保留源名字；固定 output 为单个可空
VARCHAR plan 属性，复制重建输出身份，hidden plan 沿普通叶 clone 保持同一引用。
Product code/JSON 补齐隐藏计划和 mode（JSON 为字符串）。监督改写仅替换 logicalPlan。

[ExternalCommandExecutor](../../modules/query/execution/include/lemo/execution/command/external_command_executor.hpp)
保 runner/command/原始大小写 options 三字段，output 每次读取产生新的 command_output 属性。
runner 是现有受管 native plugin 身份，不承诺 JVM 自定义 equals；code/JSON 显示 owner 内的
opaque identity hash、完整 command/options，不输出地址或引入 JVM 类加载。
现有 create(session,registry,...) adapter 与已安装文本后端的执行体保留；描述构造不再要求
结果后端。两节点缺结果后端时，在访问 Session、formatter 或 external runner 前显式拒绝 run，
不是空结果或假成功。当前真正 native Analyzer/Optimizer Before/After 都拒绝这两节点，
未增加 PP 选择、SQL EXPLAIN、外部引擎或脚本执行接线。

源 ExplainSuite:40–115 和 ExternalCommandRunnerSuite:20–38 只作格式/外部调用消费者取证，
未运行 JVM suite；后者验证 eager side effect，不能用 LP 测试宣称已验证真实插件执行。
本批新增五模式 LP 构造、输出身份、隐藏字段 clone/Origin/tag、监督改写、完整诊断、
runner 身份/原始 options、无后端拒绝及两节点真实三阶段门禁断言。
仅运行节点/准入、模块边界和文档聚焦检查；既有带后端的完整 QueryExecution/command_exec
路径未在本批执行，完整 SQL ingress 宿主已有独立编译缺口仍见上节。聚焦与独立审查已完成（`runs/test-runner/20261201T165134Z-0bd29d9c/report.json`）。

### UnresolvedDataSource 批处理描述

新增 [UnresolvedDataSource](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/unresolved_data_source.hpp)，
固定依据为 sql/core 的 UnresolvedDataSource.scala:25–40 完整声明；实读 UnresolvedLeafNode、
CaseInsensitiveMap.scala 全文与 ResolveDataSource.scala 的 batch 消费分支。保留 format、
Option[StructType]、case-insensitive options、isStreaming、保序 paths 五字段；None schema
与 Some(empty schema) 区分，format/path 可空、paths 可重复，永远 unresolved、空 output、
children/innerChildren/expressions。simpleString 忽略 maxFields，按源只报 format、streaming 位
与路径数量；完整 native Product code/JSON 保留 schema 字段/嵌套注释、原始 options 与 paths。

本任务不纳入 streaming 路径，新构造器明确拒绝 streaming=true。原始 schema 以既有 owned
PlanSchema/DuckDB 计算类型及 TypeAnnotations 保存；Scala CaseInsensitiveMap[String] 字段
使用已有只读 CaseInsensitiveStringMap 值适配，不另造 options 执行状态。保留原始键和规范键
相等性，非 ASCII key 的 ROOT 折叠仍显式拒绝；不宣称 Scala immutable map 的全套更新 helper
已经移植。原始重复规范键的有序 map 选值与 JVM 不确定迭代差异沿已有合同；完整 schema
诊断只渲染编译期注释，复用已有 metadata formatter 的可表示域/显式拒绝，不是 Task row codec。

构造时不检查 hive provider、path/paths option 冲突，不查文件、不推断 schema；这些是源
ResolveDataSource 的规则行为。本机三阶段门禁继续拒绝此节点，未添加分析规则/PP。
源 CaseInsensitiveMapSuite:20–65 与 DataFrameReaderWriterSuite:1289–1305 已读，未运行；
它们说明 options/解析消费者，不能冒称直接覆盖 LP clone。聚焦断言新增 schema None/empty、
类型/元数据脱离调用方、重复路径、完整身份/clone/Origin/tag、源 simpleString、构造延迟校验、
streaming 拒绝和真实三阶段门禁；独立审查无发现。`runs/test-runner/20261201T165424Z-921d451b/report.json` 的准入/模块/文档通过，formal 的 JSON 换行转义预期修正后由 `runs/test-runner/20261201T165618Z-73192a2c/report.json` 的 formal/文档通过覆盖；生产代码未变。

### V2PartitionCommand 与六个分区描述

新增 [V2PartitionCommand/ShowTablePartition/AddPartitions/DropPartitions/RenamePartitions/TruncatePartition/ShowPartitions](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_partition_commands.hpp)，
实读固定 v2Commands.scala:90–94/965–972/1170–1209/1277–1301 六个完整声明。
全部继承真实 UnaryCommand，唯一 table 为 ordinary child；spec/parts/from/to/pattern 是表达式
Product，Show 两节点的 output 属性排在相应 spec/pattern 之后参与表达式改写。
TruncatePartition、ShowPartitions 的 allowPartialPartitionSpec=true，其余 false；空 parts、重复
spec、None pattern、自定义空 output 都保持源构造域，不提前做分区管理/名称解析要求。
ShowTablePartition 复用 ShowTablesUtils 四输出；ShowPartitions 默认单个非空 VARCHAR partition。
child/expression copy、结构身份、clone、Command 统计/模式和解析状态沿既有真实树框架。

[PartitionSpec/UnresolvedPartitionSpec/ResolvedPartitionSpec](../../modules/query/catalyst/include/lemo/catalyst/analysis/partition_spec.hpp)
按 v2ResolutionPlans.scala:81–93/191–194 保 unevaluable leaf expression、两项 type/nullable
internalError、未解析 spec map/location、已解析 names/ident/location。None location 与
Some(empty) 区分；不引入 names 与值数量相等的构造要求。

源 ident 为 InternalRow。本项目复用已有受管、不可变 LocalRelationData/native batch 存储，
限定为一条 identity record（表示域适配校验），不引入 InternalRow 类、逐值封装、转换、
通用 serde 或 Task 协议。ident 的真实相等沿已有原生有序 comparator；hash 采用已有
LocalRelation 的 shape-bucket 方式，碰撞后仍逐值判断，不用 fingerprint 当等价。
clone 共享该不可变数据身份；诊断只显示 opaque native storage identity，不渲染行值，
不承诺 source InternalRow.toString/hashCode 字节/数值一致。这是已声明 native 数据域的
LP 字段适配，不能据此声称 JVM Generic/Unsafe/InternalRow API 已迁移。

实际核读 ResolvePartitionSpec.scala 全文与 rows.scala:84–195 的 GenericInternalRow 相等/hash；
规则负责 normalize/exact-or-partial/cast 后产出标识，本批不执行这些分析阶段，未将 cast/eval
搬到构造器。上游 Add/Drop/Rename/ShowPartitions/TruncateTable parser suites 的对应构造用例及
ShowTablesParserSuite:65–81 已读未运行。直接 native Analyzer/Optimizer Before/After 对六节点
均拒绝，未新增分区 PP/目录执行。

本地新增两类 spec 的字段/错误/clone、真实受控 DuckDB identity（NULL、相等/不等、hash 碰撞、
错误 batch 行数）与所有六 LP 的输出、解析、允许域、Product 顺序、复制/表达式改写、门禁
断言。真实 DuckDB VALUES 仅用于生成现有原生存储夹具，不是分区 SQL/PP 执行验证。
本批六项与一个抽象角色已通过聚焦及独立审查（`runs/test-runner/20261201T170158Z-314154aa/report.json`）。

### AsOfJoin 逐项描述

实读固定 basicLogicalOperators.scala:2098–2209 的节点及 companion 全文；
[AsOfJoin](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/as_of_join.hpp)
保七个 source Product 字段、Inner/LeftOuter 资格、双方输出/重复身份、表达式顺序及 AS_OF_JOIN。
本次补源 lazy resolved：首次结果缓存，clone/children 或表达式复制创建新缓存；失败输入不被后续
读取重新解释。源码 stringArgs 只取前五字段，显示不暴露 order/assertion；完整 code/JSON 包含
七字段，不把显示截断当字段定义。

Source resolved 中 assertion.eval 继续交给现有 query-owned native binding/constant folding，
LP 自身只读取已折叠 Boolean Literal；没有新增 C++ 求值器。默认容差仍受既有 numeric 原生域
限制，interval 等显式拒绝；完整 factory、CheckAnalysis、DeduplicateRelations、关联改写和
数据类型差异归 [AsOf owner](catalyst-rules.md#rewrite-as-of-join)，不在本节复写或宣称全类型完成。
实际核读 NativeAsOfJoinBackend::bind 的比较绑定/折叠/新 LP 发布链；新增断言要求原始缓存
false 后 native bind 返回另一个 resolved LP，原对象维持 false。

本轮源证据补 RewriteAsOfJoinSuite:29–100、DataFrameAsOfJoinSuite:91–181 的端点/常量/负值/
方向/非精确案例，未运行 JVM。沿现有 catalyst_as_of_join suite 验证真实原生 factory 与相关
规则交接，formal 补缓存/完整字段；native Analyzer/Optimizer Before/After 当前均拒绝 AsOfJoin，
未接入默认 AsOf 分析/优化或 PP 执行。独立审查未见产品问题；首轮 AsOf fixture 因缺 SQLConf host 初始化报错（同上报告），已补复用 planner_conf_fixture，产品实现未变，剩余 AsOf/formal/module/doc 由 `runs/test-runner/20261201T174707Z-388d962f/report.json` 通过覆盖。

ScanBuilderHolder 的三字段 Product 与七个非 Product 可变字段逐项复核、复制及执行门禁状态见[现有扫描规则 owner](spark-plan.md#v2-scan-pushdown-driver)。

### WriteToDataSourceV2 批处理旧写入描述

固定 WriteToDataSourceV2Exec.scala:47–57 的四字段 relation: Option[DataSourceV2Relation]、batchWrite、query、customMetrics 在[原执行包描述](../../modules/query/execution/include/lemo/execution/datasources/v2/write_to_data_source_v2.hpp)逐项翻译。query 是唯一 child，output/自身 expressions 为空；可选 relation 不是普通/inner child，None 与 Some 空关系不同；metrics 保顺序和重复。沿现有受管 BatchWrite/CustomMetric 服务身份，不调用 writer factory、commit/abort、metric name/description/aggregate 或 provider columns。C++ 明确拒绝 null writer/metric；不模拟 JVM provider 自定义 equals 或插件反射。

复制更换 query，通用解析性沿 query；clone 按源 TreeNode.scala:789–817 的结构 containsChild 判断，隐藏 Some(relation) 若结构等于 query，也单独 clone；Origin/tag 保留。完整四字段 code/JSON 用 provider 身份作不透明元描述，没有 row/value codec。正式 Analyzer/Optimizer 三处拒绝此节点，物理写出/提交、cache invalidation 及源弃用替代路线都未接。本批聚焦与独立审查已完成，`runs/test-runner/20261201T180546Z-c21ba948/report.json` 的完整实例、provider 零回调、实际三门拒绝、模块与文档全部通过。

实读固定 LP 类、DataSourceV2Strategy.scala:179–184 选择分支、BatchWrite.java 与 CustomMetric.java 接口和 DataSourceV2Suite 的 simple counter/onDataWriterCommit 六分区案例；未运行 Spark，不以该上游用例证明本项目 writer 实现。当前 native strategy 无该写入分支，也无 WriteToDataSourceV2Exec 定义。

### Inline/TVF/transpose 完整 Product 诊断补验

逐项复读固定 unresolved.scala:175–258/1148–1156 与 TreeNode.asCode:1089–1097/jsonFields:1116–1140，确认原 inline code/JSON 只有行数、TVF code 复用短函数描述并缺 batch 标记、TVF aliases code 字段顺序与源不同、transpose code 截断 index 表达式。本批分别补 names/rows、rows/output、name/functionArgs/isStreaming、name/child/outputNames、indices/child，保源字段顺序和所有元素，不改短显示、分析/求值或准入行为。inline rows 是已有 LP Expression 结构，不是运行时行数据 codec；JSON 沿既有 native 诊断形式，不宣称 JVM 反射字节一致。源 TreeNodeSuite.toJSON 与 ResolveInlineTablesSuite 的维度/可求值边界案例已实读，未运行 Spark。

新断言覆盖27列/参数/index、同样行数而不同名称/表达式/输出、TVF aliases 字段顺序、clone，以及零行和一个空表达式行的区别；现有实例与实际准入回归同跑。五项独立审查完成，`runs/test-runner/20261201T181039Z-5d4d8cc7/report.json` 的完整诊断/实例、真实准入、模块与文档通过，旧运行证据仍仅证明旧断言边界。

### V2 relation、scan relation 与 Base 完整合同

实读固定 DataSourceV2Relation.scala 的 Base/批处理 Relation/ScanRelation、companion create/transformV2Stats 与本地元信息/统计/扫描准入、策略及 BatchScan 边界。Base 与 Relation 保 table/output/catalog/identifier/options，ScanRelation 保 relation/scan/output/keyGroupedPartitioning/ordering。完整 code/JSON 包含27输出和分段 identifier，provider 用真实 managed 身份作不透明元描述；simpleString 恢复源 RelationV2 前缀。新实例仅刷新输出 ExprId，metadata 缓存/复制及现有原生统计事实转换保留；create 沿已有 columns 元信息转换，并共享 ResolvedTable 的未合格 CHAR 长度元信息拒绝，不能把 native CHAR 当 String 冒充源转换。

ScanRelation 构造按源只保存描述，不调用 readSchema；output 仍要求 AttributeReference，null 元素拒绝。非空 keyGroupedPartitioning/ordering 现在能保存在 LP，作为 output 之后的表达式字段参与遍历/复制/相等/hash/Trace；None/Some(empty)/Some(nonempty) 各自保留。现有 native optimizer Before/After 仍认证真实固定 scan、核对输出/schema 并拒绝非空报告，BatchScanExec 也保留相同 PP 拒绝；Analyzer 对扫描准备后的节点族仍拒绝。不新增分区、排序或存储分区 Join 执行。

新聚焦入口 native_optimizer_scan_description 复用原 optimizer_read fixture 的实际固定来源、两个 ANSI 配置和60秒/resource_1，验证普通 scan 接纳、非空 key/order 与不匹配 schema 拒绝、外来/过期 scan 身份拒绝且 splits=0；原 default 入口仍调用此函数。旧实例中 schema 负例改为直接验证实际边界 helper，构造不再提前调用 provider。新增输出27列、完整字段和无 readSchema 构造/clone 的反例。测试目标只补同类既有 PRIVATE DuckDB planning/transport 链接，产品依赖不变。首轮 `runs/test-runner/20261201T182719Z-916bbde3/report.json` 的两个 relation 实例、现有 scan consumer、模块与文档已通过，新增门禁断言误用 UnsupportedOptimizerPath 而实际 require 分支为 invalid_argument，断言已据现有源分支修正；门禁未放松。独立审查指出 scan stats 仍提前读取/耦合 schema，已按源 computeStats 只转报告与当前 output 名称，不读取 scan schema；新补空输出、schema 不可读、有/无 columnStats 及名称不匹配的反例。该修订已独立复审，`runs/test-runner/20261201T183400Z-a23a8341/report.json` 的 scan stats/描述、实际门禁、scan consumer、文档全部通过，raw relation/模块沿前份不变源码复用。真实扫描/七阶段 consumer 不外推完整 PP 矩阵。上游 DataSourceV2Suite 的 canonical output/列裁剪/不同 pushed filters 与 CatalogV2UtilSuite loadRelation 标识保留场景已实读，未运行 Spark。

### MapInPandas / MapInArrow 批处理描述

按固定 pythonLogicalOperators.scala:77–105 在[批处理描述](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp)保留 functionExpr/output/child/isBarrier/profile 五字段。child 为唯一普通 child，function/output 按源顺序参与 expressions，producedAttributes 为输出集合；不在构造时强制 function 为 PythonUDF，保 source unresolved 元描述域。复制与 clone 保 profile 引用、输出身份及树元信息，完整 code/JSON 不截断27输出；Source ResourceProfile.equals/hash 的类/ID/资源请求语义由受管只读 view 的 same_profile/profile_hash 合同承接，不能用 view 指针或 hash 碰撞替代等价性。

ResourceProfileDescription 只有 LP 元信息比较合同，没有 ID 分配、资源快照、调度状态或 native RDD profile 桥接；已有 ResourceProfile 状态权威不变。LP 能保 Some/None 的受管引用，诊断使用不透明 view 身份，不宣称 JVM toString 格式。Python/Arrow执行、barrier Task、跨语言数据和真实 ResourceProfile producer/PP 接线均未新增，三个正式 LP 门禁对两节点仍先拒绝且不调用 profile metadata。

已实读固定两类、ResourceProfile.scala:254–274 的 equality/hash、SparkStrategies PythonEvals 消费分支，以及 test_pandas_map.py/test_arrow_map.py 的 barrier/non-barrier TaskContext 案例；未运行 Python/Spark。新增五字段、27输出、函数替换/引用、profile 同值不同 view、hash 碰撞、clone/tag、未解析 child 及实际拒绝断言。独立快照107审查无 findings，`runs/test-runner/20261201T183839Z-dfd472c9/report.json` 四项聚焦通过。


<a id="object-mapping-description"></a>
### MapPartitions / MapElements 对象映射描述

本轮沿固定 Spark 4.0.1 SparkStrategies.BasicOperators 的 MapPartitions/MapElements/MapGroups/CoGroup 分支核对原函数的直接交接。当前本地四种描述角色没有调用方法，仓库内构造者只见描述/准入夹具；现有 PP 的四种函数接口则要求真实回调。最小可独立扩展是让一个实际 LP producer 持有可追踪的现有 PP callable，并让策略以同一函数引用完成交接；按对象、迭代器、分组和双分组四种签名分别接入。不从元描述推断回调，不通过通用行编解码补齐。此扩展涉及 producer/函数绑定合同，待确认；它只解决规划交接，PP 执行由现有 owner 独立负责。未编译或运行。

逐项读取固定 object.scala:32–78/99–125/205–230，在[对象映射描述](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/map_partitions_description.hpp)保留 MapPartitions 三字段、MapElements 五字段及对应 ObjectConsumer/ObjectProducer 合同。迭代器函数与单对象函数是不同受管引用角色；Class 保引用身份，PlanSchema 保原生计算类型及注释。字段完整参与 code/JSON、等价/hash、expressions、复制与 clone，未借用 NativeScalarCallable 表示迭代器函数。

CatalystSerde 和两个 companion 的逻辑组合保留为 DeserializeToObject → mapping → SerializeFromObject。Scala implicit Encoder 适配为显式 [ObjectEncoderPlan](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/object_description_roles.hpp) AST 元描述，只提供 deserializer/namedExpressions/runtimeClass/schema，无 encode/decode 或对象行传输。generateObjAttr 保 fresh ExprId、`obj` 名称、primitive class 控制 nullable；类型使用既有 DuckDB 计算类型及附属注释，不引入 JVM Class 加载或 Spark ObjectType 运行时。

配套 [UnresolvedDeserializer](../../modules/query/catalyst/include/lemo/catalyst/analysis/unresolved_deserializer.hpp) 按 unresolved.scala:1014–1031：绑定输入属性须 resolved，普通 child 只有 deserializer，resolved 永为 false，dataType/nullable 拒绝读取，隐藏输入属性不进入表达式遍历；TreeNode.clone 的 structural containsChild 规则单独保留。沿用 native unresolved 的 logic_error 适配。

已实读 ColumnPruningSuite 的 MapPartitions 裁剪案例、DatasetSuite SPARK-31854 的 MapElements NULL 案例及 SparkStrategies 的对象算子消费分支；本批验证只覆盖描述、工厂图、引用身份/完整注释、对象宽度、表达式改写、clone/tag、未解析属性与三个真实 LP 门禁。PP/对象执行及相关 NULL 计算并未新增，两个映射节点仍在 LP 准入拒绝。快照109独立审查已关闭 hash 与测试 API 问题，`runs/test-runner/20261201T185807Z-b54cdd03/report.json` 四项聚焦通过。MapElements schema 诊断复用既有 native metadata formatter，非有限浮点 metadata 的 code/JSON 仍明确拒绝；构造、等价、hash 和 clone 保留其合法值域，Infinity 反例已验证，不宣称 JVM 诊断字节一致。


### MapGroups / CoGroup 对象分组描述

[对象分组描述](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/object_group_descriptions.hpp)逐项对应固定 object.scala:438–449/754–807。MapGroups 八字段、CoGroup 十三字段保留独立 key/left/right deserializer、group/data attributes、左右 SortOrder 与 outputObjAttr。普通 children 分别为一个/两个；ObjectProducer 输出与 producedAttributes 保留，expressions 按 Product 顺序收集，引用从真实表达式扣除 produced，序列分界参与等价性，函数保不透明引用身份。

CoGroup companion 保左右 grouping schema 精确相等前置（名称、native 类型、nullable、metadata、annotations；不比较 ExprId），各 UnresolvedDeserializer 分别绑定 key 的 leftGroup、leftAttr、rightAttr，再组合 SerializeFromObject。Encoder 仍为显式 AST metadata，未添加对象求值或迭代器执行。实读 AnalysisSuite SPARK-38591 的左右排序独立解析案例以及 SparkStrategies MapGroups/CoGroup 分支；正式三个 LP 门禁仍拒绝。本批增加27列完整字段、左右排序和属性域、复制/clone/tag、表达式重写、工厂图与名称不匹配拒绝的断言。快照110独立审查无 findings，`runs/test-runner/20261201T185957Z-c927eac2/report.json` 四项聚焦通过。未运行上游 Spark Analyzer/执行案例。


### 四个 R 对象 LP 描述与工厂选择

逐项读取固定 object.scala:127–203/662–751 的 MapPartitionsInR、MapPartitionsInRWithArrow、FlatMapGroupsInR、FlatMapGroupsInRWithArrow。对应[四个 R 描述](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/r_object_descriptions.hpp)分别保留7、6、11、8个 Product 字段；字节数组和广播数组为受管引用对象，保 source 引用相等/hash、clone 共享及数组元素可变性，不改成 std::vector 值相等。广播仅保受管引用，无 broadcast value 读取、RPC、ID 分配或 runtime 状态。

非 Arrow 两节点按源覆写 schema=outputSchema：QueryPlan 的内部 compute_schema 改为 virtual，默认字段推导、现有公共 schema 缓存及 native qualification 不变；覆写对通用 LogicalPlan 引用生效。MapPartitionsInR 保 ObjectConsumer 单列前置，FlatMapGroupsInR 的普通 child 不强制单列。两个 Arrow 节点 references 恒为 child.outputSet、produced 为声明输出；其余 expressions 按 Product 顺序收集，code/JSON 保完整字段及不透明数组身份，stringArgs 隐去 func/package/broadcast。

两个 companion 读取既有 SQLConf 权威的新注册 `spark.sql.execution.arrow.sparkr.enabled` 布尔键（固定 SQLConf.scala:3364–3377/6337，默认 false）。true 构造 Arrow 描述及 schema 的新属性；false 保 DeserializeToObject/Map/Serialize 或 key/value UnresolvedDeserializer 组合。Spark ExpressionEncoder(schema) 的构造适配为显式、schema 精确匹配的 output encoder AST；Arrow 分支不要求未用的 output/value encoder。这只是描述图选择，未增加 R、Arrow、广播或对象执行，三个正式 LP 门禁对四个节点继续拒绝。

输入域差异沿 native 计算类型/PlanSchema/GC 合同：非空数组容器/描述引用受构造校验，数组元素允许空广播引用；schema 诊断对非有限浮点 metadata 明确拒绝，不宣称 JVM 字节格式一致。已实读固定 R test_sparkSQL_arrow.R 的 dapply/gapply 两种配置对照和 SparkStrategies 四个分支；本批验证数组身份/共享、27列字段、基类 schema、重写/clone/tag、两个工厂配置选择和真实拒绝，不运行 R/Spark。快照112独立审查无 findings，`runs/test-runner/20261201T194114Z-e43ccac8/report.json` 六项聚焦通过；前轮中断编译及 R 头 SQLConf include 缺失均有原报告，已补直接依赖并完成最终制品验证。


### ResolvedProcedure / Call 描述

[过程描述](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/procedure_descriptions.hpp)逐项对应 v2ResolutionPlans.scala:202–207、v2Commands.scala:1620–1683。ResolvedProcedure 保 catalog/segmented Identifier/procedure 三字段、LeafNodeWithoutStats 的 stats=DUMMY（不调用底层 computeStats）、空输出；Call 保 procedure/args/execute 三字段、普通 procedure child、ExecutableDuringAnalysis 的 stageForExplain 仅关闭 execute。bound 依实际 BoundProcedure 元描述角色判断；checkArgTypes 保 resolved+bound、参数个数前置与第一个不匹配的 UNEXPECTED_INPUT_TYPE 参数。

固定 DataType.scala:424–447 的 equalsIgnoreCompatibleNullability 适配为既有 native 类型及 TypeAnnotations 上的方向性 NULL 注释检查，递归 STRUCT/LIST/ARRAY/MAP，不生成第二套类型转换/计算系统；结构名称精确匹配、metadata 忽略、允许更宽 nullable 目标。未知 native NULL 注释沿已有 native_empty 的保守 nullable 事实。错误类型/SQL 文本使用 native 渲染，不宣称 JVM 字节一致。

实读 Procedure/BoundProcedure/ProcedureParameter 接口、InvokeProcedures 的分析期执行入口、ProcedureSuite 的类型/struct 错误以及 DataTypeSuite 的兼容 nullable 案例。LP 实现覆盖参数检查和描述，不新增过程 bind/call、LocalScan 结果、内部行求值或分析期执行；实际三个 LP 门禁仍拒绝且不读取 provider 参数或 catalog 名称。已验证27参数、引用身份、复制/clone/tag、名称 quoting、解释阶段、嵌套 NULL 和实际拒绝；实例合同与真实准入已通过快照124聚焦运行，独立审查无 findings（`runs/test-runner/20261201T200846Z-7aaf258a/report.json`）。

### ExternalRDD / LogicalRDD 来源描述

[既有 RDD 来源描述](../../modules/query/execution/include/lemo/execution/existing_rdd_descriptions.hpp)对应 ExistingRDD.scala:37–66/97–275。ExternalRDD 保 outputObjAttr/rdd Product 和 session otherCopyArgs、ObjectProducer/MultiInstanceRelation、fresh 输出属性与 session SQLConf 默认大小；companion 接受显式 encoder AST 并组合 SerializeFromObject。LogicalRDD 保 output/rdd/partitioning/ordering/isStreaming/stream 六 Product，session/originStats/originConstraints 为非 Product 的 secondary copy args，不进入 expressions、等价/hash 或 code/JSON。

LogicalRDD newInstance 使用属性完整结构相等的映射而非只按 ExprId，重复 source 属性保最后生成的替换属性并保重复输出槽共享；同步重写表达式分区、排序、统计属性和约束，未知统计键保持。constraints 按源仅过滤包含 SubqueryExpression 的 origin 约束，不借普通 constraints 推导改变其集合。buildOutputAssocForRewrite 仅匹配顶层名称及类型，保忽略顶层 nullability/metadata/ExprId 的源规则；不匹配时不继承统计/约束。fromDataset 适配为提供实际 logical/optimized/executed/session 的受管只读 view，沿 supplied PP 的 PartitioningCollection 取首个叶，未构造/执行 Dataset。

RDD 字段为不透明受管来源引用，不分配 RDD ID、不复制 partitions/dependencies/cache/调度状态，未提供 arbitrary native RDD bridge。session 复用实际 QueryExecutionSession 角色，不另建会话/SQLConf 权威。Native 非表达式 Partitioning 无通用值 hash，保类 hash 的合法碰撞；诊断为不透明身份。现有 RDDScanExec 仅 OneRowRelation 路径，不能据同名 PP 宣称任意 RDD 支持；两个新 LP 在三个正式门禁仍拒绝。共享 streaming 字段只保元信息，未新增 streaming 算子或执行。

实读固定两个类全部 LP 方法/companion、SparkStrategies 两个消费分支、DataFrameSuite SPARK-11633/39834/46794 的复制、约束和排除子查询案例。已验证真实统计/约束 helper、身份/重复槽、partition/order、secondary args、Dataset view、clone/tag 与入口拒绝；未运行 RDD/Task/Spark。实例合同与真实准入已通过快照124聚焦运行，独立审查无 findings（`runs/test-runner/20261201T200846Z-7aaf258a/report.json`）。

### SaveIntoDataSourceCommand / Hive 写入描述

[Save 描述](../../modules/query/execution/include/lemo/execution/datasources/save_into_data_source_command.hpp)按固定 SaveIntoDataSourceCommand.scala:42–102 保 query/provider/options/mode 四字段。query 是 inner child、不是普通 child/expression，CTE 只包隐藏 query；自定义 clone 克隆 query 并保 case-insensitive map 容器种类，按源直接构造、不复制父标签。native options 支持 plain map 与 qualified CaseInsensitiveStringMap 两类不可变值，等价/hash 按可见 canonical entries；不声称复刻任意 Scala Map 子类。

simpleString 沿 SQLConf.scala:6742–6758 和 Utils.scala:2734–2797 对 key/value 依次使用 SQL options 的 `(?i)url` 与全局 `(?i)secret|password|token|access[.]?key` 脱敏，不修改原 options；保 source 空 regex 匹配全部语义，其余自定义 Java regex 明确拒绝。未新增 provider.createRelation、写入、异常包装或 cache recache 执行，run 与三个 LP 门禁先拒绝。实读 SaveIntoDataSourceCommandSuite 的 redaction/39952 recache、ExplainSuite SPARK-34970 及 CaseInsensitiveMap 源码；验证覆盖描述、默认脱敏、容器和隐藏查询的 clone/CTE 及拒绝。Recache 执行尚未实现。

[Hive 描述](../../modules/query/execution/include/lemo/execution/hive/hive_write_descriptions.hpp)逐项保 CreateHiveTableAsSelectCommand 四字段（resolved query 前置、leaf+inner query）、InsertIntoHiveDirCommand 五字段（普通 query child）、InsertIntoHiveTable 十一字段（普通 query child、partitionColumns 表达式）。SaveAsHiveFile 的 LP 角色按 DataWritingCommand 组合至 V1WriteCommand，protected helper 保 native 元描述签名并拒绝缺失的 Hive FileFormatWriter/commit/staging backend；Source Hadoop/Hive API 不导入生产 JVM。

Hive partition 用两层 optional 保 None/Some(null)/Some(empty)；getPartitionSpec 按源把静态 null 转 `__HIVE_DEFAULT_PARTITION__`、动态 None 转空串。native V1 static string map 不能保 null，staticPartitions 访问显式拒绝 Some(null)，不把它静默并成动态/空值。requiredOrdering 复用既有 V1WritesUtils；BY_CTAS 为 unit tag。原始十一字段可保已有 fileFormat/path 的不透明受管引用；六参数 companion 涉及未迁移 Hive/Hadoop/临时目录准备，明确拒绝，不创建另一个暂存目录或提交权威。

已实读三个 Hive 类的描述、companion、run/finally 路径，以及 SaveAsHiveFile/V1WritesHiveUtils 与既有 native DataWritingCommand/V1WritesUtils/FileFormat 调用链。Hive write、目录复制/rename、暂存清理、catalog publish/rollback/cache 更新均未接入，三个门禁和 run 先拒绝。已验证27输出、原生元描述字段、trait、三态 partition、复制/clone/CTE、requiredOrdering 与回调零次拒绝；实例合同与真实准入已通过快照124聚焦运行，独立审查无 findings（`runs/test-runner/20261201T200846Z-7aaf258a/report.json`）。上游 Hive 执行测试未运行。


### 列变更与 ClusterBySpec 描述

[四个列变更 LP](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_column_commands.hpp)逐项对应固定 v2AlterTableCommands.scala:105–163/201–285。AddColumns/ReplaceColumns 保 table child、columnsToAdd、隐藏 QualifiedColType 的 resolved 检查；QualifiedColType 为普通 Product，不能把其 path/position 当 QueryPlan 普通 expressions。Replace 先按现有 schema 顺序生成删除，再添加列，并拒绝嵌套 path/position。AlterColumns 保 AlterColumnSpec 顺序与 type/nullability/comment/position/default 的 TableChange 顺序；空 default SQL 表示删除，绕过分析。

[FieldPosition](../../modules/query/catalyst/include/lemo/catalyst/analysis/field_position.hpp)为实际 leaf expression，dataType/nullable 均报内部错误；Unresolved/Resolved 保各自解析合同。AlterColumnSpec 普通 children 含 column/position，但源 withNewChildrenInternal 只替换 column；专用 clone 按源 Product clone 同时克隆两者，保 origin/tag。[QualifiedColType](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/qualified_column_type.hpp)保七字段及值相等/hash；default 分析、foldability、求值通过显式受管 native provider 传递，没有 provider 时明确拒绝。测试 provider 只返回预建 AST/literal，不是实际 SQL/default 运行证据。

[ClusterBySpec](../../modules/query/catalyst/include/lemo/catalyst/catalog/cluster_by_spec.hpp)保有序 multipart NamedReference、clusteringColumns 属性、规范化和 transform helpers；schema 空时原样返回且跳过重复检查，否则先规范化全部路径，再查重复。沿固定 SchemaUtils 保 STRUCT/ARRAY-of-STRUCT 路径；不额外插 element 或允许 MAP 路径。cluster_by extractor 按 transform 名称及 NamedReference 参数匹配，复用既有 ApplyTransform；fromColumnNames 显式调用前端提供的 multipart parser，缺 parser 拒绝，不另建 SQL parser。

保留差异：native 类型及 TypeAnnotations 是唯一类型事实。DuckDB INTERVAL 无法区分 Spark CalendarInterval 与 ANSI interval，ADD/REPLACE 对该未限定输入域显式拒绝，而非误报兼容；不另建计算类型体系。Cluster JSON 沿既有 yyjson 接受完整、非空值字符串数组域，不声称 Jackson 对数值/null/尾随 token 的强制转换相同；名称 resolver 复用 native 调用方，诊断字节不等同 JVM。所有四节点在真实 Analyzer/Optimizer Before/After 门禁继续拒绝，没有 ALTER 执行、catalog 更新或 PP 新接线。

实读固定 statements.scala QualifiedColType、v2ResolutionPlans FieldPosition、TreeNode clone/QueryPlan expressions、catalog/interface.scala ClusterBySpec、SchemaUtils 路径/重复检查及 DDLParserSuite ADD/position/ALTER/REPLACE 案例。已验证实际 TableChange、默认分析拒绝与调用顺序、隐藏表达式边界、clone/重写差异、27列完整字段、cluster JSON/规范化/重复/transform 与正式准入；聚焦及独立审查待完成，上游 Spark SQL 未运行。


### Pivot / Unpivot / Transpose / UnionLoop 核对增量

逐项实读固定 basicLogicalOperators.scala:1401–1559 与 cteOperators.scala:39–49、native 对应完整实现，以及 DataFramePivotSuite 单/多聚合、DatasetUnpivotSuite 类型案例、DataFrameTransposeSuite 参数/类型案例和 ResolveRecursiveCTESuite 的锚点/递归描述。上游 SQL 测试只作源码依据，未运行 Spark。

Pivot 保五字段、始终 unresolved、group 输出身份、每次 output 新建 nullable 属性及单/多聚合命名；修正 code/JSON 被 argString 的25字段显示截断替代和 JSON 只记数量的问题。Unpivot 保六字段、None/Some(empty)/嵌套别名边界、coercion 前置与 ragged rows 的越界拒绝；valuesTypeCoercioned 现在按当前 SQLConf 的 caseSensitive 处理嵌套名称，code/JSON 保全部有序字段。Transpose 的完成态 data 复用 LocalRelationData 的 native batch 元描述，JSON 补 output；保留与 LocalRelation 一致的 completed-row-count 诊断差异，不额外逐行编码数据。UnionLoop 补 id/anchor/recursion/limit 的完整 code/JSON，两分支继承 UnionBase 合同；UnionBase 的类型合并及配置差距仍待后续核完，不能仅凭本次诊断补齐就关闭 UnionLoop 全部合同。

四节点真实三门禁仍拒绝；未增加 Pivot/Unpivot 分析降低、transpose 收集计算或递归执行。已验证27字段、输出身份/nullable、配置切换、隐藏数据描述、clone/tag 和准入拒绝；本增量实例合同与真实准入已通过快照124聚焦运行，独立审查无 findings（`runs/test-runner/20261201T200846Z-7aaf258a/report.json`）。


### 集合类型、输出缓存与基础 LP 元列诊断

逐项完整核读固定 basicLogicalOperators.scala:359–631（SetOperation、Intersect、Except、UnionBase、Union 及 companion）、cteOperators.scala:39–49、DataType.scala:489–594 与 StructType.scala:573–695。[集合比较 helper](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/set_operation_type_comparison.hpp)只递归比较现有 native 类型/注释：SetOperation 保名称并使用当前大小写配置，Union 忽略名称/NULL 注释但叶类型仍精确匹配，不能误用只查名称形状的较弱 helper。

Union.mergeChildOutputs 现在递归合并 STRUCT/LIST/ARRAY/MAP 的 NULL 注释与同 scale DECIMAL precision，保首分支字段名、metadata、ExprId/qualifier；不执行值转换。未知注释仍保守，不新增独立类型代数；固定 ARRAY 大小与 native alias 须已有匹配资格。Spark interval 子域／JVM UDT 未在 native 类型中建立等价表示，不宣称迁移这些外部类型域。native 物理准入继续要求实际分支类型/注释对齐，LP structural resolved 不绕过该门禁。Union JSON 补 Product children 首次结构匹配索引，重复分支仍保完整树序。

既有 SQLConf 新注册源 `spark.sql.lazySetOperatorOutput.enabled`（4.0.0，默认 true）。默认 SetOperationOptions 在每次 output 读取当前 SQLConf，缓存仅在启用时使用；显式 native bool override 独立保留并随 clone/规则复制，不作为 Product equality/hash 字段。两种策略都保正确输出，不新增优化阶段。

完整实读 LogicalPlan.scala 中 LogicalPlan/Leaf/Unary/Binary/OrderPreserving/ExposesMetadataColumns，以及 SupportsNonDeterministicExpression、KeepAnalyzedQuery、ExecutableDuringAnalysis 接口；继承的统计/约束/分析角色仍按已有 owner 与先前核对记录，未据此宣称整个优化/执行机制迁移完成。元列缺失错误沿仓库既有无状态派生 formatter 调用 toSQLId(String)，处理 multipart 名称及自动子查询前缀隐藏，异常保存 plan.origin，并通过 prepare_origin 持有独立 owned SQL/stack 元信息，不误用当前线程位置。

本增量拟验证名字策略/原生叶类型反例、嵌套 schema/DECIMAL 合并、首分支身份、配置切换与显式策略、规则复制、JSON 重复 child 索引、元列错误来源、正式消费者的额外拒绝。四具体及11抽象已在快照131完成独立复审，`runs/test-runner/20261201T210337Z-9caeb541/report.json` 所选13项通过；未拼成全量通过。

集合阶段验证更正：实读 native catalyst_analyzer_read / catalyst_optimizer_read 的 Intersect/Except 分支，已有独立输入 occurrence 与 actual grouping key 资格检查，Analyzer 与优化前允许合格形状，优化后拒绝尚未经过原 Replace Operators lowering 的节点；不能笼统记为 node-family 拒绝。UnionLoop 仍无执行 consumer。本轮129集成运行6项通过、7项失败，报告 `runs/test-runner/20261201T205924Z-e85a8130/report.json`；基础 LP 契约通过不代表集合规则及全部实际入口已通过，失败项继续逐个按源码核实。


<a id="object-tail-contracts"></a>
### TypedFilter / AppendColumns / AppendColumnsWithObject 与 serde 复核

逐项实读固定 object.scala:193–396、optimizer/objects.scala:50–123 和 EliminateSerializationSuite 的 AppendColumns 相邻转换场景。三个对象节点保 source 的 opaque function 与 Class 元描述引用，原 NativeScalarCallable/LogicalType 构造签名作为有界原生适配保留；不再在构造 unresolved deserializer 时读取 native function/deserializer 类型。Class 的 primitive 事实来自已有 ObjectEncoderPlan；仅计算类型不能推断 boxed/primitive，访问时明确拒绝。TypedFilter typedCondition 仍需实际 Boolean callable/input 绑定，无 JVM 反射或调用。

AppendColumns 三种 companion 形状保输入 encoder deserializer、输出 namedExpressions/schema 和显式或缺省 inputAttrs；两个 serializer 列表的边界与 child 保留。完整 code/JSON、类身份/equality/hash、复制/clone 与现有 ObjectConsumer/ObjectProducer 组合补齐。既有 DeserializeToObject/SerializeFromObject 的 asCode 漏 child/截断问题随同一族重开修复。CombineTypedFilters 仅在原生 callable、已解析 deserializer、实际参数注释、Boolean result 均合格时组合，opaque/未解析/不同参数形状保原两层 LP；不吞真正绑定异常。四个实际准入阶段节点测试仍拒绝未接入的对象消费，不实现对象 PP 或行 serde。

<a id="typed-filter-source-contract"></a>
### TypedFilter 逐项源码合同

本目标完整重核固定 object.scala:233–315 的 companion、TypedFilter 和 FunctionUtils 调用路径。五 Product 字段是 func/argumentClass/argumentSchema/deserializer/child；只把 deserializer 作为普通表达式、child 作为逻辑孩子，output 保 child 原列序/身份，producedAttributes 默认空，行数/排序不擅自沿 Filter 或 Project 转发。节点不混入 ObjectConsumer/ObjectProducer，不额外限制普通 child 列数；resolved 不代替函数/后端资格检查。

[companion](../../modules/query/catalyst/src/plans/logical/object.cpp)修正为源 class → schema → deserializer 顺序，每个 encoder accessor 各读取一次，再构造默认空 inputAttrs 的 UnresolvedDeserializer。原来先读 deserializer 及在 C++ 参数里混合读取 class/schema 的错误顺序已消除，真实 provider 错误在首个失败处透传。短诊断补齐 class/schema；本次共享 helper 复核更正：StructType 继承 Seq，TreeNode 对它走字段序列分派，空 schema 省略、非空方括号并按 maxFields 截断；StructField 文本保字段名称/native 类型/nullable，不读取 metadata。full code/JSON 继续保全部五字段和 metadata；表达式/类型字符串及 full metadata formatter 的原有限制沿 native 适配，不声称 JVM 逐字一致。

withObjectProducerChild 仅要求供给计划恰一列，不要求 ObjectProducer marker；成功时构造标准 Filter(typedCondition(output.head), obj)。typedCondition 的 JVM FilterFunction.call、Scala Function1.apply/专门化方法路径已实际阅读，但本项目不加载/调用 JVM Class；当前保留的有界 native 适配只构造现有 ApplyFunctionExpression，要求实际 NativeScalarCallable、Boolean result、相同 native 输入类型及 annotations。opaque 描述、非 Boolean、异型/注释不符及无输入明确拒绝，不生成假 Invoke、原生求值器或对象 row serde。该 AST 的实际 native 定义恢复/执行仍须原消费者认证。

native Analyzer/Optimizer Before/After 对未降低的 TypedFilter 明确抛缺 qualified object-filter lowering/physical consumer 的异常。CombineTypedFilters 在 callable、resolved、Boolean result 或输入类型/注释资格不符时保留原两层 LP。EliminateSerialization 的 identity serde/类型/注释条件不满足时不改写；条件满足后调用 withObjectProducerChild，缺 native callable 或不兼容绑定会从 typedCondition 明确抛异常，不承诺 opaque 函数总能保留原 LP。两条规则的真实绑定错误都不吞，不借本项扩大对象规则或 PP。源 TypedFilterOptimizationSuite 的同/异对象类型、FilterFunction/Scala 混合与前后序列化案例已读；没有运行 JVM suite。

新增断言源码覆盖 encoder 读取顺序/首失败、五字段身份、deserializer 替换和 child 复制、输出/引用及 clone/tag、schema 诊断对非有限 metadata 不求值、native typedCondition 的单参数绑定形状/拒绝及 one-output Filter wrapper。固定 object、StructType/StructField、QueryPlan、optimizer objects、TypedFilterOptimizationSuite 六文件 hash 与索引匹配；用户禁止编译与测试，原 TypedFilter 读取顺序与规则边界曾经独立静态审查；本次 schema 序列修正及受影响断言已随 AppendColumns 完成独立静态复审，无剩余可操作问题，原快照不替代本制品证据。审查采用独立上下文、共享 checkout，无源码/机器隔离；不据此新增任何运行通过计数。

<a id="project-schema-source-contract"></a>
### Project.matchSchema 的源算法

实读 basicLogicalOperators.scala:72–253、DataFrameToSchemaSuite 的默认 NULL、缺列、歧义、nullable、metadata 与嵌套场景，以及同归档 error-conditions.json。原 [Project](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp) 补 companion 的目标字段顺序、当前 resolver、nullable 收窄检查、缺失 nullable 字段 typed NULL、Attribute ExprId 保留及目标优先 metadata 合并；递归 STRUCT/ARRAY/MAP、lambda 路径和 ANSI store-assignment/cast 顺序保留于 [schema 算法](../../modules/query/catalyst/src/plans/logical/project_schema_match.cpp)。错误 condition/parameters 保来源，缺列/字段42703、歧义42702、nullable/type42000；类型显示适配为 native computational names。

复杂重排和 cast 使用 [原生 AST 元描述边界](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/project_schema_expression_description.hpp)，只要求现有引擎构造/绑定 AST，不引入 evaluator、SparkType 或计算状态。尚无合格 provider 时明确拒绝该输入域；case-insensitive 非 ASCII 异名同样不假装等同 Java resolver。flat 等类型/缺省 NULL 可独立描述。此 helper 不扩大实际 Project 执行域；不声称 native 复杂类型/cast 后端完整迁移。

本目标逐项重核 Project：固定 `basicLogicalOperators.scala:72–253` 的两 Product 字段、OrderPreservingUnaryNode、输出/元列 tag、特殊表达式 resolved 限制、行数转发、canonicalize 与复制/约束链均沿现有 owner；本次修正 `argString` 的空序列省略及 `... N more fields`（含零/负上限），完整 code/JSON 不随短显示截断。上游 basicLogicalOperators、Cast、TreeNode、API StringUtils 与 DataFrameToSchemaSuite 五文件 SHA256 均与固定索引匹配。

[adapter 接口](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/project_schema_expression_description.hpp) 明确同步借用、只返回 AST、KnownNotNull/NULL guard 的准确形状和真实 backend 错误透传；ANSI store-assignment permission 不等于 native cast 已绑定。保留缺 provider 的显式拒绝及真实 Analyzer/Optimizer Before/After 的 cast 绑定门禁。本次没有安装生产 provider，不实现新的类型转换或 PP。

新增测试源码以[纯 AST 夹具](../../modules/query/catalyst/tests/project_schema_description_fixture.hpp) 检查 nullable/non-null STRUCT 的重排/metadata/typed NULL、ARRAY lambda 身份与 NULL 事实、MAP 两个独立参数及 key/value 调用顺序、当前时区透传、NULL 收窄/缺字段/赋值拒绝与 provider 异常；夹具只构造现有未绑定表达式，不能提供执行资格。native 准入断言分别覆盖 flat 等类型投影和未绑定 schema cast 的三阶段拒绝。用户明确禁止编译与运行，以上仅是断言源码；独立静态审查及 owner 旧结论修订复审已完成，无剩余可操作问题。审查为独立上下文、共享冻结 checkout，十一文件与 HEAD 的审前后 hash 已核对；没有源码/机器隔离或运行验证，不更新历史运行通过数量。

<a id="insert-hadoop-lp-source-contract"></a>
### InsertIntoHadoopFsRelationCommand

固定源十二字段、V1/Unary/query 与分区表达式域、lazy dynamic overwrite/requiredOrdering、copy 身份及完整/短诊断已逐项核对；native host 缺失仍明确拒绝。固定证据、实际写入与原生诊断适配、adapter 门禁及未运行边界统一见 [V1 写命令 owner](spark-plan.md#insert-hadoop-lp-source-contract)。

<a id="logical-relation-source-contract"></a>
### LogicalRelation 五字段与 batch helper

固定 LogicalRelation.scala 的五字段、Leaf/输出表达式、统计配置、metadata lazy/扩展/refresh、newInstance/clone/canonical/两 factory/pattern 已逐项核对。修正配置来源、newInstance tag 和 Relation 显示，补完整 Product 诊断；详细来源、native schema/lookup/诊断适配、准入与未运行边界统一在 [V1 关系 owner](spark-plan.md#logical-relation-source-contract)，不据此开放 V1 扫描执行。

<a id="write-files-lp-source-contract"></a>
### WriteFiles 六字段

固定 WriteFiles.scala:48–59 的 UnaryNode/输出/表达式/复制逐项核对；补空短 argString、六字段完整 code 和源 opaque/Map/字符串序列 JSON 规则。详细来源、原生诊断适配、既有 native 三阶段拒绝和未编译/未运行边界统一见 [V1 owner](spark-plan.md#write-files-lp-source-contract)，不扩展 WriteFilesExec 或 writer/Task/提交执行。

<a id="v1-write-command-source-contract"></a>
### V1WriteCommand 六接口

固定 V1Writes.scala:31–62 的六个纯元数据方法及 DataWritingCommand 继承合同已逐项对照，原生定义对应，保留而不引入默认排序/新执行。实际子类经抽象角色的接口/复制断言、native 既有 Command 门禁和未运行边界统一见 [V1 owner](spark-plan.md#v1-write-command-source-contract)。具体文件 LP 和 writer/provider/commit 状态仍分别记录。

<a id="data-writing-command-source-contract"></a>
### DataWritingCommand 抽象合同

固定 Spark DataWritingCommand 的 UnaryCommand/CTEInChildren、query/child、输出列名/重命名、惰性 metrics 和 companion helpers 逐项核对及 native 三阶段明确拒绝，统一记录在 [命令 owner](spark-plan.md#data-writing-command-source-contract)。既有骨架保留，源与原生 Session/存储适配差别、断言源码及未编译/未运行状态分别列明；不把此抽象或其 helper 当完整具体写入完成。

<a id="logical-query-stage-source-contract"></a>
### LogicalQueryStage 抽象与 execution 实例

本轮逐项核对 Catalyst LogicalPlan.scala:236–258 与 execution LogicalQueryStage.scala:38–85 的两个清单项：抽象四方法/模式及具体双字段叶、隐藏计划身份、输出/排序、统计/物化 helper 和复制。补双字段短诊断，普通 native read 三阶段明确拒绝非 qualified AQE scope。详细源码、断言与本轮未编译/未运行限制统一记录在 [AQE owner](spark-aqe.md#logical-query-stage-source-contract)，不将 LP 描述、静态审查或已有专用 Stage strategy 外推为新增 AQE 执行认证。

<a id="merge-into-table-source-contract"></a>
### MergeIntoTable 七字段与 sealed MergeAction

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:763–873、AssignmentUtils.aligned、Expression 的 flatArguments/simpleString、TreeNode/AnalysisHelper，以及 AstBuilder.getWritePrivileges 调用和 RewriteMergeIntoTable 前提。[节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/row_level_predicate_commands.hpp)保 targetTable/sourceTable/mergeCondition/matchedActions/notMatchedActions/notMatchedBySourceActions/withSchemaEvolution 七字段。左右普通 child 固定为 target/source，表达式域是 mergeCondition 后接三组 actions，顺序和分组边界不因 flatten 表达式视图而丢失；withSchemaEvolution 是独立 Product 位，不由它直接执行 schema 演进。保 BinaryCommand/SupportsSubquery/空输出与普通输入引用。

补 aligned/rewritable 的 source lazy true/false cache、异常不发布及新节点重建。aligned 依 matched→notMatched→bySource 顺序，DeleteAction 直接 true 且不读 target.output；每个到达的 UpdateAction/InsertAction 分别读取 target.output 后调用既有共享 assignment 检查；Star action 返回 false，第一失败停止后续 action/组，空动作集 true。不能预先只取一次 target.output 或把 Star 当成已展开的赋值。rewritable 消除目标根全部 alias 后检查实际 SupportsRowLevelOperations；skipSchemaResolution 是普通方法，仅检查直接 NamedRelation/一层 alias，沿 [UpdateTable](#update-table-source-contract) 的独立规则。duplicateResolved 是普通 outputSet ExprId 交集检查，不混入继承 resolved 或新的缓存。

补 companion get_write_privileges，跨三组去重收集 Delete→DELETE、Update/UpdateStar→UPDATE、Insert/InsertStar→INSERT；不读取条件/类型或要求 Star resolved，不执行 ACL/授予权限。源 HashSet.toSeq 不承诺顺序，原生返回按已有 enum 排序的确定性 vector，保 set 含义；非法空动作明确拒绝。实际源 AstBuilder 将该需求交目标关系解析，当前不安装 PG MERGE parser/权限路由或完整重写阶段。

必要 MergeAction 恢复 sealed 构造边界，仅五个既有独立 C++ action 实例类型可构造；template 非法 kind 编译期拒绝。保 nullable=false/dataType 未解析异常、可选 condition 与有赋值 action 的 child 顺序、Star resolved=false、withCondition/copy/equality/hash；未在 AST 描述阶段强加分析器的各组 action-kind 限制。argString 排除所有 children，simpleString 按 Expression 当前 SQLConf 限额显示 condition 的 Option 和展开 assignments；完整 code/JSON 保每种 action 真实的 condition/assignments 构造字段。native child 描述及 unresolved 异常类沿现有适配，不假装与任意 JVM 对象诊断字节互通。

补 Merge 的三组独立短显示/余量、完整七字段 code/JSON；hash 按各组长度/顺序及条件/schema 位结构化计算，不调用格式器，派生 cache 不参与 Product。普通 table/表达式复制保所有未替换字段；继承 TreeNode/AnalysisHelper LP clone 独立克隆两个 plan，保非 LP-child action/mergeCondition 对象与 origin/tags/analyzed、重建 cache；action 作为 Expression 自身 clone 时按其 expression children 克隆，不混淆这两个树域。原生空 condition/action 等 malformed descriptor 仍明确拒绝。

实读 DDLParserSuite 的三组基本 MERGE 与 Star 期望、AlignMergeAssignmentsSuite 的完整赋值/AssertNotNull 场景，既有 replace-null 测试的五种 action 条件改写与分组保持；本项只检查对齐，不实现 assignment 对齐/断言注入或 Star 展开算法。新增断言源码覆盖七字段/组边界/schema 位、duplicate 与 resolved 分离、五种 action/限额/异常/复制、每 action target 输出次数、Delete/Star/首失败短路、缓存/重试/copy、alias helper 差别、权限 set 与 Star、完整/短诊断、LP 与 expression clone 的身份/状态区别及 native 拒绝。成功 rewritable cache、sealed 编译边界、GC/ABI、全组合 schema/null/collation 和源 privilege 序列排序不作运行认证。

native Analyzer/Optimizer Before/After 对原节点/clone 明确拒绝缺 qualified action resolution/row-level rewrite/physical consumer，不将 helpers 的 true 当可执行资格，不扩展 PG MERGE/PP/provider/提交。实现与断言源码已补；独立上下文对固定 scoped diff 和三个未跟踪依赖作共享 checkout 只读审查，审前后哈希一致，未发现本项可操作问题。仅审查状态文档随后更新，未作源码或机器隔离；按用户要求未编译、未运行测试或模块/runner 检查，实际解析/对齐/表操作/GC/ABI 与最终集成运行未经认证，不增加历史通过数量。无 streaming、公共 wire、执行职责或状态权威扩展。

<a id="update-table-source-contract"></a>
### UpdateTable 三字段及 Assignment 合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:735–758/875–884、AssignmentUtils.aligned:214–233、DataType.equalsIgnoreCompatibleNullability、CharVarcharUtils.getRawType、Expression/TreeNode/AnalysisHelper，以及 RewriteUpdateTable 的 resolved/rewritable/aligned 前提。[节点定义](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/row_level_predicate_commands.hpp)保 table/assignments/condition 三字段，table 唯一普通 child；assignments 后接可选 condition 为普通表达式域，保 UnaryCommand/SupportsSubquery、空输出、原 table 输入和命令引用规则。None 与 Some(false/其他表达式) 不合并，非法原生空 Assignment/Some(null) 明确拒绝。

[实现](../../modules/query/catalyst/src/plans/logical/row_level_predicate_commands.cpp)补源 aligned/rewritable 的 lazy true/false cache；异常不发布值、新节点/copy/clone 重置缓存，派生状态不参与 Product equality/hash。aligned 先读取 table.output；宽度不符直接 false，然后按位置读取目标原始类型、检查 key 实际 Attribute/SQLConf resolver 名称，再检查 value 的类型与定向 nested/top-level NULL。key ExprId 不代替名称对齐，不进行重排、补赋值、cast 或计算；skipSchemaResolution 不重定义本谓词。共享 [native 类型兼容 helper](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/write_schema_compatibility.hpp)统一供 Update 与既有 V2WriteCommand 使用，后者调用入口改为委派；保 native alias/collation/nested 名称/NULL 规则，不复制第二套类型代数或增加 engine。nested 名称仍精确匹配，只有顶层 assignment key 使用配置 resolver。

源 raw CHAR/VARCHAR metadata 先调用原始类型 parser 再匹配 key；当前没有 qualified 原始类型解析桥，因此非空 raw key 字符串先校验类型再明确抛 UnsupportedMetadataOperation，即使 key 随后不匹配也不能假装解析。宽度错误仍先返回 false；普通 metadata 不替代类型，value dataType 在 key 不匹配时不读取。该边界沿 V2 write 既有资格决策，不安装新 parser/赋值执行器。

rewritable 只按源消除根部全部 SubqueryAlias 后检查 DataSourceV2Relation 的实际 SupportsRowLevelOperations 角色，不调用 builder/schema 或证明实际写能力。skipSchemaResolution 是不缓存的普通方法，仅匹配直接 NamedRelation 或一层 SubqueryAlias→NamedRelation，不能误写成递归消除所有 aliases；它与 rewritable/aligned 各保独立合同。源 RewriteUpdateTable 是另一个分析阶段，本项不安装该规则或创建 ReplaceData/WriteDelta 执行链。

必要 Assignment 保实际 key/value 的 BinaryLike/Unevaluable、nullable=false、sql 的 key = value、children/equality/hash/clone；补完整 key/value JSON 与 copy 两 child 资格。argString 按源排除两 children；simpleString 走 Expression 的 prettyName 与当前 SQLConf.maxToStringFields，忽略调用方的 maxFields，保 native child 描述/别名 tag 及 truncate 个数。dataType 沿原生 unresolved 异常惯例，保固定源 UnresolvedException("nullable") 的异常标签，不引入新 JVM exception 层。普通 expression clone 克隆 key/value；LP clone 则保非 LP child 的 Assignment/condition 对象，重建表子树并恢复 origin/tags/analyzed。

补 UpdateTable 的 assignments 序列短诊断、完整 table/assignments/optional condition code/JSON；native compiler 拼写与子表达式描述沿既有适配，不是执行/传输协议。新增 cpp 已登记同一 Catalyst plans 源清单；没有模块职责或运行依赖迁移。实读 DDLParserSuite 的 UPDATE/alias/optional WHERE 期望、AlignUpdateAssignmentsSuite 的完整目标赋值序列及原字段补齐案例，和现有 ReplaceNullWithFalseInPredicate 的只改 condition 配套断言；未把 assignment alignment predicate 当成上述完整重写算法。

新增本地断言源码覆盖三字段/表达式域/输入、必要 Assignment 诊断/SQL/异常、宽度/名字/标量类型/nested NULL/顶层 NULL/key 短路、SQLConf resolver/缓存/新实例/失败重试、raw-type 资格、rewritable 与单/多 alias skip 的区别、copy/clone/tags/analyzed、完整诊断/空条件及非法空描述。成功 rewritable cache/GC/ABI 与全部 ARRAY/MAP/alias/collation 组合仅静态检查共享 helper，未由新断言逐一证明。

native Analyzer/Optimizer Before/After 对原节点/clone 新增准确的 missing assignment-resolution/row-rewrite/physical-consumer 拒绝，保原 PG DML 路径；未新增 UPDATE rewrite、value 执行或 PP。实现与断言源码已补，独立静态审查未发现可操作问题；审前后 HEAD、三十 tracked 文件差异及三份既存/新增 untracked 内容 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。实现者核对十份实读源/测试与固定索引 SHA256；共享 helper 相对 HEAD 含此前候选的类型比较修订，没有独立中间源码快照证明“逐字提取”，本次核对当前 Update/V2 共享实现及固定源合同，不据此声称历史 diff 等价。按用户要求未编译、未运行测试，也未执行模块/runner 检查，CMake 源归属与 include 仅静态核对。实际解析/赋值/表操作/GC/ABI 与最终集成运行未经认证，不增加历史通过数量；无 streaming、公共 wire 或提交/恢复权威扩展。

<a id="delete-filters-source-contract"></a>
### DeleteFromTableWithFilters 叶节点合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:728–731、Command/LeafCommand、TreeNode 的 Product/argString/asCode/JSON/clone，以及 Predicate/GeneralScalarExpression 的 equals/hash 和描述链。[实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)保 table:LogicalPlan 与 condition:Seq[Predicate] 两字段。table 是非 child Product 字段，条件是实际 connector Predicate 受管序列，不是 Catalyst Expression；children/expressions/inputSet/references 为空，继承空 Command 输出/dummy stats/COMMAND pattern，不组合 SupportsSubquery。继承 leaf resolved 不读取隐藏 table，所以即使 table 尚未 resolved，本节点自身也可 resolved；这不是 table/provider/filter 执行资格证明，构造不重新调用 canDeleteWhere。

修正原仅按 Predicate 指针比较的 equality，改为委派实际 Predicate.equals；hash 委派相应 Predicate.hash_code，保序列顺序/重复和 table 的结构参数，不以 describe 字符串或身份替代已存在的值语义。既有 PredicateValue 的 name/children/getClass 合同与 GeneralScalarExpression 对齐，native opaque provider 则保其自有 equals/hash 合同。普通 LP/表达式改写不访问两个隐藏字段；继承 TreeNode/AnalysisHelper leaf clone 重新构造节点，保 table/Predicate 对象引用、root tags/analyzed，不对隐藏 table 设置分析标记。无需新增 clone override 或把 table 挪入 child 域。

补短 argString 的非空条件序列及独立 maxFields 截断/余量，空序列省略；先打印 table，再格式化严格 native vector 的全部 Predicate 描述，随后截断，超过显示限额的描述错误仍传播。完整 code 保全部条件而不按短显示截断，source Seq/Java Predicate 的 toString 通过现有 native describe 适配；其 constructor-style/字段引用拼写与 JVM ToStringSQLBuilder 的 SQL 排版不同，未在本 LP 中新造 SQL formatter、parser 或行计算器。描述回调只用于人类/code 诊断，不混入 equals/hash/clone。

JSON 按实读 TreeNode.parseToJson 保源例外：空条件 Seq 编为 []；非空的原生 Java-style Predicate Seq 非 TreeNode/Partitioning/DataType/Product，condition 字段为 null，不触发描述器。table 字段保非 child 的完整 LP JSON；不把该诊断 JSON 当作 Predicate 传输/恢复协议或字段数据已丢失的节点状态，实际 condition 仍完整保存在受管序列与公开 getter。原生空 table/null Predicate 明确拒绝，native vector 是本项目的 Seq 表示，不模拟 JVM/Scala 集合对象或自定义 Product 混入。

实读 V2PredicateSuite 的独立 value-equivalent Predicate/AlwaysTrue 及引用/描述用例，及 metadata-only optimizer 在全部 predicates 转换且 canDeleteWhere 后才构造该节点的源调用链。新增断言源码覆盖 leaf/隐藏字段/自身 resolved、改写域、不同 Predicate 实例的值 equality/hash、顺序/重复/table 区分、负/零/正限额、空与非空 JSON、30 条完整 code、超限描述失败、诊断与 hash/clone/JSON 分离、root tags/analyzed 与非法空描述。未运行这些本地或上游测试。

C++ metadata-only optimizer 保已有构造入口，当前 DataSourceV2Strategy 仍无该命令的 PP 分支，DeleteFromTableExec.run 仍 definition-only 抛异常。native Analyzer/Optimizer Before/After 为实际 DeleteFromTableWithFilters 增专用 missing metadata-delete consumer 拒绝，覆盖空/非空条件及原节点/clone；不能因 leaf resolved 而放行，不新增 filter 转换/provider/PP/提交能力。实现与断言源码已补，独立静态审查未发现可操作问题；审前后 HEAD、二十三 tracked 文件差异及既存 untracked compiler metadata helper 内容 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。实现者核对十二份实读源/测试与固定索引 SHA256 相符；按用户要求未编译、未运行测试，GC/ABI、实际数据源删除及最终集成运行未经认证，不增加历史通过数量。无 streaming、公共 wire 或执行职责扩展。

<a id="delete-from-table-source-contract"></a>
### DeleteFromTable 两字段合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:714–720、Command/UnaryCommand/SupportsSubquery、TreeNode/AnalysisHelper 的复制/诊断；并核对 RewriteDeleteFromTable、OptimizeMetadataOnlyDeleteFromTable 和 DataSourceV2Strategy 的对应消费者。[节点](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_write_commands.hpp)保 table:LogicalPlan/condition:Expression 两字段，table 是唯一普通 child，不强加 NamedRelation 域；condition 是唯一普通表达式。实际组合 UnaryCommand 与 SupportsSubquery，继承空输出/producedAttributes、dummy stats、COMMAND pattern、child output 输入域及普通条件引用/解析规则，不属于 V2WriteCommand，也没有 source 的 by-name/write/analyzed-query helpers。

既有 withNewChild/copyExpressions 分别只替换 table 或 condition，保原字段而不按名字重绑 ExprId。保 structural equality/hash；短 argString 省略 table child、仅显示 condition，code 保两字段，本项补完整 JSON 的 table/condition。沿既有 TreeNode/AnalysisHelper clone 克隆普通 table、保非 child condition 表达式身份与 origin/tags/analyzed，无需新增 override；ScalarSubquery 条件仍留在表达式域，普通 LP transform/clone 不将其 plan 当作 table child，不因此宣称子查询删除已可执行。原生 table/condition 为空指针明确拒绝是 malformed descriptor 资格边界。

实际读取 DDLParserSuite 的无 WHERE/带 alias 两字段期望、ReplaceNullWithFalseInPredicateSuite 的 delete condition 包装与 PullupCorrelatedPredicatesSuite 的相关子查询删除用例；未移植 SQL parser 或完整优化规则。新增本地断言源码覆盖两字段/角色/输入引用、同名不同 ExprId 的 missingInput、未解析条件/表、child/表达式改写、完整/短诊断、equality/hash/clone/tags/analyzed、实际 ScalarSubquery 条件的普通树域及空描述拒绝。

当前 C++ DataSourceV2Strategy 无 DELETE 物理规划分支，DeleteFromTableExec.run 仍明确 definition-only 抛异常；已有 metadata-only optimizer 的 truncate 退回可构造本节点，但不提供其执行资格。native Analyzer/Optimizer Before/After 新增准确的 DeleteFromTable gate，明确拒绝缺 qualified delete-command lowering/physical consumer，原节点和 clone 均有拒绝断言；该节点不继承 V2WriteCommand，不能误以为被前一组写角色 gate 涵盖。不新增 DELETE rewrite/过滤器转换/PP/提交路径，不改变原 PG DML 或读执行职责。

实现与断言源码已补，独立静态审查未发现可操作问题；审前后 HEAD、十八 tracked 文件差异及既存 untracked compiler metadata helper 内容 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。实现者已核对十一份实读源/测试与固定索引 SHA256；origin、dummy stats 和不同 table 不等的具体断言未独立覆盖，结论仅来自继承源码核对。按用户要求未编译、未运行测试，实际 Analyzer/相关子查询优化/数据源删除/GC/ABI 与最终集成运行未经认证，不增加历史通过数量。原生 compiler code/JSON 拼写与异常类型保既有适配边界；无 streaming 或公共 wire/执行阶段扩展。

<a id="write-delta-source-contract"></a>
### WriteDelta 六字段合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:326–410、WriteDeltaProjections/ProjectingInternalRow、SupportsDelta/DeltaWrite、MetadataAttribute/MetadataColumn 与 V2Writes 的 delta builder/copy 链。[实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)保 table/condition/query/originalTable/projections/write 六字段；write 必须为实际 DeltaWrite 角色，isByName=false 是派生常量，query 为唯一普通 child，condition 为唯一普通表达式，references 来自 query.outputSet，空 Command 输出。storeAnalyzedQuery 返回 this，无 V1 fallback；不增加 groupFilterCondition/analyzedQuery 或额外构造模式字段。

outputResolved 先要求 table/query resolved，再按 operation 首列→row→row-id→metadata 顺序短路。恢复源 rowAttrsResolved 的求值次序：先读取 operation.command/必要 table.output，再生成可选 row schema 的新属性，最后读 skipSchemaResolution 决定兼容；DELETE 的期望 row attrs 是空，其余命令为 table.output。row-id 每次先取得 operation.rowId，再读 originalTable/解析原属性，最后生成输入 schema 属性并比较；row skip 不跳过 row-id/metadata。SupportsDelta 的 typed lazy cache 与 [RowLevelWrite](#row-level-write-source-contract) 保持，错误类型/无法提取的表操作明确抛异常，失败不发布 typed cache。

metadata 对每个属性只读取一次 command，再按源 match/guard 顺序取策略：DELETE 使用 preserve-on-delete；非拆分 UPDATE 使用 preserve-on-update；非拆分 MERGE 使用 delete && update；拆分 UPDATE/MERGE 使用 delete && reinsert，保持 && 短路。默认 delete/update=true、reinsert=false，DELETE 不读取拆分更新开关。未保留的属性只放宽 expected nullable，不修改原属性或求值；row/id/metadata 继续沿现有 native schema 兼容及 raw-type 资格边界，非法原生命令枚举在对应 match 边界显式拒绝，不制造额外操作模式。

补完整 code/JSON 的六字段及三个投影的 schema/ordinals，保 rowProjection/metadataProjection 的 None 与 Some(empty) 区别；rowIdProjection 始终为必要描述。结构化 hash 使用现有 StructField::hash_code、ordinals 和 optional presence，合法 signed-zero/非有限 metadata 的 equality/hash/clone 不依赖受限诊断；完整诊断沿共享 formatter 对非有限 metadata 明确拒绝。原生 compiler 拼写、Table/DeltaWrite opaque identity、typed delta accessor 为 C++ 适配边界，不模拟任意 JVM 对象。源 stringArgs 仍仅 table/query/write，短诊断按身份省略 query，不能把完整条件/投影插入该显示域。

withNewQuery/Table/Child、mapExpressions、CTE 和 native withWriteAndQuery 保未替换字段；clone 按结构 containsChild 对 table/query/originalTable 出现分别克隆，保其余表达式/投影/DeltaWrite 身份语义、origin/tags/analyzed，新实例重建缓存。所有投影只保 qualified native schema/ordinal 元描述，实际逐行访问、DeltaBatchWrite/DataWriter 及写入提交未接。

实读 DeltaBasedDelete/Update/UpdateAsDeleteAndInsert suites 的 row-id/metadata NULL schema 与 split 日志断言、InMemoryRowLevelOperationTable 的 delta provider 和共享写 schema 断言；没有运行这些上游测试。新增纯元描述 SupportsDelta/DeltaWrite 探针复用受管 RowLevelOperationTable，scan/write builder 和 DeltaWrite.description 均抛异常。断言覆盖六字段/表达式/引用/无 fallback、复制/CTE、typed 拒绝、clone/隐藏 original/analyzed/tags、三投影/optional/ordinals/完整诊断、signed-zero/infinity、各命令 NULL 策略/command 与 split 读取次数/标记短路，以及 row/row-id mismatch 在下一阶段之前拒绝。fresh schema 属性分配与 table/output 的精确次序、成功 cache/GC 生命周期仅做源码核对，不由探针当作运行认证。

V2Writes 保 row/row-id/metadata schema→DeltaWriteBuilder→typed build→prepareQuery→copy；native Analyzer/Optimizer Before/After 对原节点/clone 继续通过真实 V2WriteCommand 角色明确拒绝缺 qualified write physical consumer。实现与断言源码已补，独立静态审查未发现可操作问题；审前后 HEAD、二十七 tracked 文件差异及既存 untracked compiler schema helper 内容 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。实现者核对十六份实读源/测试与固定索引 SHA256 相符；审查者实读相关源，但未独立重做这十六份索引 hash 核对。按用户要求未编译、未运行测试，实际 provider/GC/ABI、投影值计算、delta写入/提交和最终集成运行未经认证，不增加历史通过数量；无 streaming、公共 wire 或提交/恢复权威扩展。

<a id="replace-data-source-contract"></a>
### ReplaceData 七字段合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:243–310、DataTypeUtils.toAttributes、ReplaceDataProjections/ProjectingInternalRow 构造字段、MetadataAttribute/MetadataColumn 的保留标记、RowLevelOperationTable 与 V2Writes Replace 分支，以及 TreeNode/AnalysisHelper 的诊断和 clone。[实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)保 table/condition/query/originalTable/projections/groupFilterCondition/write 七字段；isByName=false 为派生常量，query 唯一普通 child，condition 和已存在的 groupFilterCondition 按源顺序暴露普通表达式，references 来自 query.outputSet，输出为空。storeAnalyzedQuery 返回 this，无 V1 fallback。原生 Some(null) groupFilterCondition 明确拒绝，避免静默变成 None。

既有 outputResolved 先要求 table/query 均 resolved，再按 operation 首列、row projection、metadata projection 顺序短路。row schema 先生成鲜活属性，再按 table.skipSchemaResolution 决定是否比较；metadata 不因 row skip 而跳过。在 originalTable 上解析 requiredMetadataAttrs，保名称/类型/metadata/NULL 事实：DELETE 不读取 preserve-on-update 标记而保原 nullable；UPDATE/MERGE 在该标记为 false 时放宽为 nullable，缺省值沿源为 true。可选 metadata projection 的 None 映射空输入，但与 Some(empty projection) 在 Product/诊断中仍有区别。schema 兼容沿 [V2WriteCommand](#v2-write-command-source-contract) 的精确名称/定向 NULL/raw-type 资格边界，不新增 cast、字段对齐或行操作执行。

补完整 code/JSON 的七字段和投影中的 schema（含 nested annotations/metadata/nullability）与 colOrdinals；复用现有 compiler catalog schema 描述 helper，不串行化任何数据行。完整元描述不受短显示字段数限制；沿共享 formatter 的资格边界，非有限 metadata 诊断显式抛异常，但有效 LP 的 equality/hash/clone 仍可使用。源 stringArgs 只有 table/query/write，短诊断按身份省略实际 query child，只展示其余 table 和 opaque write，不额外打印 condition、originalTable、projections、groupFilterCondition 或派生模式。原生有序 schema/JSON/compiler 拼写及 Table/Write provider 的原生身份是适配边界，不移植 JVM 任意对象诊断；完整诊断不能当成脱敏界面。

withNewQuery/Table/Child、mapExpressions 与 native withWriteAndQuery 保未替换字段；code/JSON 与 equality/hash 保可选值、投影 schema/ordinals 和 Write 身份，惰性 operation/resolved/references 状态不纳入 Product。投影 hash 委派已有 StructField::hash_code 并合并 ordinals/optional presence，不调用诊断 formatter。clone 按源结构 containsChild 分别复制 table/query/originalTable 出现，其余非 child 表达式/投影描述/Write 保原有语义，恢复 origin/tags/analyzed，重建 operation 与 resolved 缓存。ProjectingInternalRow 的私有当前 row 与逐值访问/project/copy 不进入 LP；C++ 投影只保 schema/ordinal 描述，实际值计算仍需 qualified DuckDB 消费者。

实读 GroupBasedDeleteFromTableSuite 的 carried-over metadata 与 GroupBasedUpdateTableSuite 的 nullable INDEX 元数据断言，以及 RowLevelOperationSuiteBase 的写入 schema 检查和 InMemoryRowLevelOperationTable 的 provider 定义；这不是本地数据写入证据。新增探针只构造实际 RowLevelOperationTable/DataSourceV2Relation 元描述，允许明确配置的 command/metadata 访问，scan/write/operation builder 均抛异常。断言涵盖字段复制/CTE/无 fallback、表达式顺序/query 引用域、operation 获取、各命令 NULL 规则、默认标记/DELETE 标记访问短路、操作列/row mismatch 短路、row skip/空 metadata、None/Some(empty) 区别、完整诊断与三十字段投影、身份/hash/clone/tags/analyzed、未解析输入和非法空 groupFilter。cache/GC 的完整运行行为没有由这些探针认证。

V2Writes 的 row/metadata schema→builder→prepareQuery→copy 调用链无需新阶段；native Analyzer/Optimizer Before/After 对原节点与 clone 均保实际 V2WriteCommand 角色的明确拒绝，不将 LP 元描述登记为可执行 Spark 写链。初轮独立静态审查发现投影 hash 使用 JSON formatter 会使合法非有限 metadata 抛异常，并破坏等价 signed-zero 的 hash 一致性；已改为 StructField/ordinals/optional 的结构化 hash，补 +0.0/-0.0、infinity 的 equality/hash/clone 与诊断拒绝断言，最终独立静态复审未发现剩余可操作问题。审前后 HEAD、二十六 tracked 文件差异及既存 untracked compiler schema helper 的内容 hash 一致；实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。十四份实读源/测试与固定索引 SHA256 相符。按用户要求未编译、未运行测试。实际 provider/GC/ABI、metadata 计算、组替换/写入/提交和最终集成运行未经认证，不增加历史运行通过数量。无 streaming 或公共协议、执行职责/提交恢复权威扩展。

<a id="row-level-write-source-contract"></a>
### RowLevelWrite 抽象合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:213–229、ReplaceData/WriteDelta 的 operation/references 定义及 V2ExpressionUtils.scala:46–59。[抽象实现](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/v2_write_commands.hpp)组合 V2WriteCommand/SupportsSubquery，operation 恢复为实际 virtual 抽象接口，condition/originalTable 是可覆盖的原生受管字段访问器；没有把某一种 RowLevelOperationTable 提取规则或 query.outputSet references 强加给整个抽象。RowLevelWrite 本身不固定 isByName=false，原生共用 prepare 保可选模式，两个现有具体节点仍明确用 false。普通 child 域仍只有 query，table/originalTable 为非 child 字段，condition 是具体节点表达式域的一部分。

operationResolved 每次只读 query.output 的首列，按源顺序判断名称精确等于 __row_operation、native INTEGER、非 nullable；不搜索后续列、不验证逐行 operation 值，也不读取 operation.command 或启动 scan/write。空 output 保原生 head 越界异常，不能默默返回 false。projectedMetadataAttrs 每次先调用实际 operation.requiredMetadataAttributes，再读取 originalTable，委派现有 Catalyst resolve_connector_references；SQLConf resolver/限定名/ExprId 及解析异常沿已有 owner，不新增 execution 反向依赖、解析器或行计算。顺序、重复引用、原属性身份/metadata/nullability 保留；缺引用/歧义透传，非法空引用或不符合 AttributeReference 域的结果明确按 native 资格拒绝。

为保现有消费者，ReplaceData/WriteDelta 分别实现 operation 惰性缓存与 query.outputSet references；共用的纯表操作解析 helper 保根 alias 消除/RowLevelOperationTable 匹配和错误，但不在抽象角色缓存操作。两个具体缓存单独受 GC 跟踪、copy 重建，WriteDelta 先确认 SupportsDelta 再发布 typed cache，失败不把未合格对象存进成功缓存；其 base 返回类型用 RowLevelOperation::Ptr、typed 访问器保 SupportsDelta::Ptr，适配 C++ 智能借用类型不支持 JVM 协变返回。本抽象项不代替两个具体节点的完整字段/投影/诊断核对，结果按各自清单和对应分节记录。

实读 RowLevelOperation.java 的默认空 requiredMetadataAttributes、上游 InMemoryRowLevelOperationTable 的 partition/index 元数据引用（group/delta 两种 provider）及 RowLevelOperationSuiteBase 的 metadata schema 断言。V2ExpressionUtilsSuite 实际只测 ordering 翻译失败，不能作为本 helper 的直接上游断言；本次补本地纯元描述探针覆盖 abstract operation 分派、引用域/模式、首列条件/空列异常、原表解析/顺序/重复/身份、调用失败次序、大小写配置、缺引用/歧义/非法空引用和具体节点引用规则保留。探针 scan/write/command 一律抛异常；未触发真实数据源。native Analyzer/Optimizer 三阶段继续通过实际 V2WriteCommand 角色拒绝无 qualified write physical consumer 的 row-level 节点，增加实际 ReplaceData 元描述作为 role gate 的断言，不登记该具体节点完成。

实现与断言源码已补，独立静态审查未发现可操作问题；审前后 HEAD 与十六文件差异 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。六份实读源/测试与固定索引 SHA256 相符。缓存/GC/copy 属静态源码核对，探针没有完整覆盖这些运行行为。按用户要求未编译、未运行测试，实际 provider/GC/ABI、投影值计算、行级写入/提交和最终集成运行未经认证，不增加历史运行通过数量。无 streaming、执行阶段、公共 wire、提交或恢复权威扩展。

<a id="overwrite-dynamic-source-contract"></a>
### OverwritePartitionsDynamic 五字段合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 v2Commands.scala:177–212、TreeNode.clone/argString、V2WriteAnalysisSuite 的 Dynamic ANSI/Strict factories 与共享 byName/byPosition 分析用例，以及 V2Writes 的 SupportsDynamicOverwrite→overwriteDynamicPartitions→build→prepareQuery→copy 链。[实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)保 table/query/writeOptions/isByName/write 五字段；Command 空输出、query 唯一普通 child、无普通表达式，继承 V2WriteCommand schema/惰性 resolved 与 CTE 角色。byName/byPosition 只选模式，不在 LP 内重排或计算。

源明确无 V1 fallback，storeAnalyzedQuery 原样返回 this；已有实现保留这个身份合同，不能按另两个 batch 命令创建分析快照。共享 batch 内部存储的 analyzed-query 槽在本节点始终为空，不是本节点新增的第六 Product 字段；构造不接受该参数、copy/CTE/write 准备均不生成该值，完整 code/JSON 仅输出五个源字段，也不添加 deleteExpr。既有 adapter 的 withWriteAndQuery 只替换 query/write，保 table/options/模式；不自动扩大到实际 provider 能力。

补短诊断中的 options/模式/write，复用已核读的纯 batch 元描述 formatter，沿 [AppendData](#append-data-source-contract) 的 SQLConf 脱敏/字段截断资格；完整 code/JSON 不截断原始元数据，原生有序 map、compiler 拼写与 opaque Write 身份为明确适配差异，不能把它们当作已脱敏的人类展示。clone 按源结构 containsChild 分别克隆 table/query 出现：table 若不是 query 的结构相等 child 就保共享，相等则独立克隆；保 write 身份、origin/tags，重建 lazy 缓存。短诊断按身份省略实际 child，与 clone 的结构判定不同。不调用 Write.description/toBatch/metrics。

新增断言源码覆盖五字段/default/mode、query/CTE、storeAnalyzedQuery 身份、query/table/write 复制、无多余字段、结构与身份 clone、tags/hash、短/完整诊断及继承 cache 新实例重置。native Analyzer/Optimizer Before/After 在 V2WriteCommand 角色边界明确拒绝缺 qualified write physical consumer；新增具体 Dynamic + no-op store 准入断言。PP、SupportsDynamicOverwrite provider、实际分区覆盖/写出/提交与 streaming 不扩展。

初轮独立静态审查发现本项及 AppendData/OverwriteByExpression 的新增 clone 绕过 AnalysisHelper.clone，遗漏已分析根标记；已按固定 AnalysisHelper.scala:387–390 为三处恢复 if(this->analyzed()) cloned.setAnalyzed，并补未分析/已分析根与 query 状态断言。首轮修订的两处 analyzed_query 局部变量遮蔽已用显式 this->analyzed() 消除，最终独立静态复审未发现剩余可操作问题。审前后 HEAD 与十二文件差异 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档；八份实读源/测试与固定索引 SHA256 相符。该修正不改变普通 copy 的状态重置。按用户要求未编译、未运行测试，实际 Analyzer 对齐策略、provider/分区覆盖与最终集成运行未经认证，不增加历史通过数量。

<a id="overwrite-expression-source-contract"></a>
### OverwriteByExpression 七字段合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e v2Commands.scala:132–177、TreeNode clone/argString、V2WriteAnalysisSuite 的 Overwrite ANSI/Strict factories 与 :1355–1415 table 字段解析/拒绝 query 字段场景，并对照 V2Writes 的过滤器、truncate/overwrite builder 和 query 准备后 copy 链。[实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)保 table/deleteExpr/query/writeOptions/isByName/write/analyzedQuery 七字段；query 为唯一普通 child，deleteExpr 为唯一普通表达式，inputSet 来自 table.outputSet。表达式的 resolved 并不代替 CheckAnalysis 的绑定域检查，query 中同名但不同 ExprId 的引用仍属 missingInput；未新增自动绑定或赋值策略。

resolved 按源缓存完整 table.resolved && query.resolved && outputResolved && deleteExpr.resolved 的 true/false；删除表达式失败时不发布结果，重试从完整表达式开头执行，copy/clone 重新初始化缓存，不能保留先前仅缓存 V2WriteCommand 部分的实现。outputResolved 的共享读取次序显式固定为先 query.output、后 table.output，避免 C++ 未指定实参次序改变访问器异常；skipSchemaResolution 仍在两者之前短路，不跳过 deleteExpr.resolved。本兼容性修正同样适用于已核读基类，不改变 schema 规则或放开写执行。

withNewQuery/Table/Child、mapExpressions、storeAnalyzedQuery 和 native withWriteAndQuery 保未替换的所有字段；store 捕获当前 query，后续查询改写保留分析快照。clone 与 AppendData 一样按结构 containsChild 分别复制 table/query/analyzedQuery 的相应出现、保 origin/tags；deleteExpr 是 LogicalPlan 树的非 child Product 字段，clone 保表达式身份，不擅自深拷贝表达式。write 保原生身份，不调用 provider。

补短诊断中的 deleteExpr、脱敏/截断 options、模式与可选字段；与 AppendData 共享纯元描述 formatter，后者行为不变。完整 code/JSON 保七字段，不受短显示限制；有序 map/原生拼写/opaque Write identity 和自定义 Java redaction regex 拒绝等适配差异沿 [AppendData 合同](#append-data-source-contract)。native Analyzer/Optimizer Before/After 继续在真实 V2WriteCommand 角色边界明确抛缺 qualified write physical consumer；新增具体 Overwrite + analyzedQuery 准入断言，不将 V2Writes 定义调用链或已有 PG 写入底座写成该 Spark LP 已可执行。无新执行阶段、协议、提交/恢复权威或 streaming。

新增断言源码覆盖七字段复制、table 输入域与 query 引用拒绝、快照/CTE、identity/hash/clone/tags、诊断、完整 resolved true/false 缓存/首失败重试/新实例重置、schema/predicate 短路及访问器失败顺序。独立静态审查未发现可操作问题，包含共享 schema 读取次序与 AppendData formatter 的交互；审前后 HEAD 和十一文件差异 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离，审后仅更新审查状态文档。七份实读源/测试文件与固定索引 SHA256 相符。按用户要求未编译、未运行测试，Analyzer 实际解析/重排、DataSource filter 翻译、builder 和写入/提交运行未经认证，不增加历史运行通过数量。

<a id="append-data-source-contract"></a>
### AppendData 六字段合同

逐项核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 v2Commands.scala:97–129、TreeNode.argString/clone、Analyzer.HandleSpecialCommand、V2WriteAnalysisSuite 的 Append ANSI/Strict factories 与共享按名/按位置分析场景。[实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)保 table/query/writeOptions/isByName/write/analyzedQuery 六字段；byName/byPosition 只选择模式，列重排/赋值分析仍由已有 Analyzer 负责，不在 LP helper 中计算。Command 输出为空，query 唯一普通 child，table 必须实际组合 NamedRelation；CTE 与普通改写只处理 query。storeAnalyzedQuery 显式捕获当前 query，后续 withNewQuery/withNewTable/withWriteAndQuery 保留已存快照，重复 store 会捕获新 query。共享 batch 存储对原生 optional 包含空指针明确拒绝，避免悄悄变成 None；不据此登记另两个 batch 节点已完成。

补齐完整 code/JSON 六字段及短 argString：短诊断省略身份等于 query 的 table/analyzedQuery，非空 options 经 SQLConf URL/secret 两轮脱敏后独立截断、保剩余数量，isByName 始终显示，write 只显示原生对象身份。复用既有 native 脱敏资格规则，默认/空模式支持，任意 Java regex 明确抛异常；不把 native regex 宣称为 Java regex 兼容。完整 compiler code/JSON 保留原始 map 和所有可选字段，不受短显示限制；这是受管元描述诊断，不能当作已脱敏展示。map 有序遍历、原生 code/JSON 拼写、write 的 identity token 保留为 C++ 适配差异，不调用 Write.description/toBatch/metrics/provider。

clone 按源 TreeNode 的结构 containsChild 对各 Product 出现分别克隆；table/analyzedQuery 若结构等于 query 也分别克隆，其他非 child 保共享，write 保身份，origin/tags 保留。该规则与短诊断的身份省略不同，不把 saved plan 永远共享误写成完整 Spark clone 语义。新增纯元描述断言涵盖模式/六字段复制/快照/CTE/可选项/identity/hash、结构相等但身份不同、table alias、tags、脱敏与截断及完整字段。既有 HandleSpecialCommand 和 V2Writes 调用链无需新阶段；native Analyzer/Optimizer Before/After 的真实 V2WriteCommand gate 继续明确拒绝缺 qualified write physical consumer，增加 byName + stored-query 准入断言。PP、V1 fallback、BatchWrite、提交和 streaming 不扩展。

实现与断言源码已补，独立静态审查未发现可操作问题；七份实读源/测试文件与固定索引 SHA256 相符。审前后 HEAD 与十一文件差异 hash 一致，实际为独立上下文、共享冻结 checkout，无源码/机器隔离；审后仅更新审查状态文档。按用户要求未编译、未运行测试，Analyzer 重排/赋值策略、provider/runtime 和最终集成未经运行验证，不增加历史通过数量。

<a id="v2-write-command-source-contract"></a>
### V2WriteCommand 抽象合同

本目标逐项完整核读固定 v2Commands.scala:58–89。V2WriteCommand 组合 UnaryCommand/KeepAnalyzedQuery/CTEInChildren，query 是唯一普通 child，table 是 NamedRelation 元描述字段，isByName 保模式但不改变最终 schema 兼容检查；输出/统计沿 Command，withNewQuery/withNewTable/storeAnalyzedQuery 仍由具体节点提供。CTE 包装只作用 query，不把 table/保留 analyzedQuery 混入优化器 child 域；本项不宣称具体写命令及完整分析/执行一并完成。

[基类实现](../../modules/query/catalyst/src/plans/logical/v2_write_commands.cpp)补 source lazy resolved 的 true/false 缓存，失败不发布缓存且可重试，copy/新节点在 prepare_write 中重新初始化缓存；该派生状态不参与 Product equality/hash。outputResolved 仍是普通方法，先断言 table/query 都 resolved，然后才可按 table.skipSchemaResolution 跳过 schema 读取。query 未 resolved 时不能以 skip 标志提前放行。

areCompatible 对齐 DataType.scala:424–449：宽度、顶层名称和嵌套逻辑字段名精确匹配，不受 SQLConf resolver/by-name 模式改变；STRUCT/原生 TUPLE 的字段 nullable、LIST/ARRAY 元素及 MAP value/键内结构使用单向兼容规则。复用[现有元类型比较](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/set_operation_type_comparison.hpp)保证 native 类型/alias/collation/嵌套名称形状，普通 metadata 不参与兼容；不进行 cast、字段重排或值计算。

源 CharVarcharUtils.getRawType 读取 metadata 后调用 CatalystSqlParser.parseDataType，并不是比较 raw 字符串。当前没有合格的原始 CHAR/VARCHAR 类型解析桥；本轮移除原字符串相等/存在性判断，任何带该 raw key 的匹配字段都明确抛 UnsupportedMetadataOperation（即使两个字符串相同），不假装已解析，也不把缺资格降为 false。metadata 字符串类型错误继续透传。未新增 SQL parser、SparkType 代数或写入后端；这部分输入域保留为未接入的 native 资格边界。

native Analyzer/Optimizer Before/After 对未降低的真实 V2WriteCommand 角色明确拒绝缺 qualified write physical consumer。该角色涵盖后继 batch/row-level 节点，具体类的字段/表达式/helper 仍按清单逐项推进；本项用 AppendData 仅检验实际基类拒绝，不将其六字段合同登记完成。既有 RowLevelWrite 共享兼容 helper 的影响已纳入静态检查，实际 Delta/BatchWrite/commit 消费不开放。

新增纯 schema 断言源码保基类角色/query child、两种缓存值/首失败重试、新实例重置、skip schema 短路、CTE、精确名称、定向复杂 nullable、tuple 逻辑名、普通 metadata 及 raw key 明确拒绝。实读 V2WriteAnalysisSuite SPARK-33136 的复杂类型与 skipSchemaResolution/unresolved query 场景；四份固定 v2Commands/DataType/CharVarcharUtils/suite hash 与索引匹配。用户禁止编译/测试，十文件冻结快照经独立静态审查未发现可操作问题，审前后 HEAD/差异 hash 相同。实际为独立上下文、共享 checkout，无源码/机器隔离；ARRAY 长度、alias/collation、畸形 metadata 路径仅有静态核对，新增断言未逐一覆盖，不以断言存在宣称运行通过。

<a id="in-memory-relation-source-contract"></a>
### InMemoryRelation 与 PartitionStatistics 元描述

实读 InMemoryRelation.scala:306–末尾、ColumnStats.scala:24–41、InMemoryRelationSuite 的 sameResult/innerChildren 场景及已有 native builder/runtime/counter 链。[缓存关系](../../modules/query/execution/include/lemo/execution/columnar/in_memory_relation.hpp) 保三 Product 字段与独立可变统计；三参数允许未初始化统计，clone/withOutput/newInstance 复制该状态，canonicalize 清除统计，读取未初始化统计显式报 native qualification 错误。派生 [PartitionStatistics](../../modules/query/execution/include/lemo/execution/columnar/partition_statistics_description.hpp) 按源先分配 upper 后 lower、schema 列出 lower/upper/nullCount/count/sizeInBytes，fresh IDs 与重复属性 map 最后值保留；无逐数据行统计采集。

code/JSON 补完整 cacheBuilder 五个源构造字段；Session/runtime/counters 不参与 Product 诊断/等价。现有缓存执行权威不变，本 LP 实际 read admission 仍拒绝。新增共享测试夹具仅构造元描述，任何 encode/decode/persist/scan/RDD 执行均抛错，不能将其作为缓存执行证据。这是前序快照的元描述实现；后续逐项源码与独立静态审查见下文。对象/Project/cache 的编译、运行及最终集成运行仍未验证。

本目标逐项完整重核固定 InMemoryRelation.scala:306–末尾、CachedRDDBuilder 构造字段及 ColumnStats.scala:24–41。LP 三 Product 字段为 output/cacheBuilder/outputOrdering，统计为独立可变状态，PartitionStatistics 为每次构造重新派生的 schema；逻辑 children 空，innerChildren 只暴露 builder.cachedPlan。源 clone 特别复制统计，withOutput/newInstance 同样保该统计值与 builder，canonicalize 归一化输出并重新置为未初始化统计；未初始化值在 C++ typed API 中明确抛异常，不伪造零统计。已有字段、复制、identity/hash、统计合并和 native 计数权威不变。

本次[实现](../../modules/query/execution/src/columnar/in_memory_relation.cpp)将 simpleString 与源 stringArgs/argString 分开：前者始终保 output 方括号及 storage、不含 ordering，后者分别省略空 output/ordering，独立按 maxFields 截断并保精确省略数量。full code/JSON 继续保 output、builder 五个源构造字段与 ordering，不包含统计、Session/runtime/counter 运行状态。

[companion](../../modules/query/execution/include/lemo/execution/columnar/in_memory_relation.hpp)补真实 convertToColumnarIfPossible 类型分支：WholeStage → ColumnarToRowTransition → InputAdapter 才剥到 adapter.child；不完整嵌套仍保整个 WholeStage；直接 transition 取 child；Adaptive 仍由已有 copy helper 设置 supportsColumnar，其他计划原样返回。此前把已有 C++ 包装一概当 JVM 专属而跳过的假设已移除。这里只改描述树，不执行包装、不新增本地转换 kernel 或执行阶段。

两个 QueryExecution 工厂现在先问 serializer.supportsColumnarInput，再获取 executedPlan，保源失败/惰性读取顺序。builder 构造先取得 cachedName，再读取 supportsColumnar 事实；computeStats 先读 builder 完成状态再取计划统计。锁、累加器、持久化/恢复、CacheManager 与 Session 权威沿原实现，本次不改数据路径。serializer 选择仍由现有 Session 原生服务提供，缺服务明确拒绝；不照搬 JVM 静态 Class 装载注册表。cachedName 的匿名显示仍采用已有 native plan simpleString/UTF-8 字节缩写，与 JVM full toString/UTF-16 缩写有保留差异；它不是 LP Product/等价键，本项不宣称整个 CachedRDDBuilder/JVM cache 运行机制迁移完成。

实际 read admission 仍在 native Analyzer 与 Optimizer Before/After 的通用 node-family 门禁拒绝。InMemoryRelation 归 execution，未为细化异常文案向 native_planning 引入反向类型/实现依赖；原节点、clone 与零输出 withOutput 的三阶段拒绝断言源码均保留。InMemoryScans/CacheRuntime 等定义存在不构成 native 缓存查询已可运行。

新增断言源码保 source simple/arg 两种布局与零/负/正截断、排序、空输出、updateStats 的属性覆盖/其他事实保留、clone 的独立统计、withOutput/canonical身份、匹配/不匹配 wrapper 树及 builder display/mode 首失败顺序。测试 marker 只构造真实 transition 角色，执行方法抛异常，不提供转换/RDD 假实现。已实读 InMemoryRelationSuite SPARK-46779/47177 的同结果/inner AQE child 案例，未运行；新增断言不模拟 AQE 的行计算。固定 InMemoryRelation、ColumnStats、suite 三文件 hash 与索引匹配。用户禁止编译/测试，九文件冻结快照经独立静态审查未发现可操作问题，审前后 HEAD/差异 hash 相同。实际为独立上下文、共享 checkout，无源码/机器隔离。工厂惰性顺序和 Adaptive 分支仅有源码核对，新增断言未直接运行或覆盖其完整入口；本项不更新运行通过数量。

### 历史发布快照（2026-12-02）

以下四段保留该次发布的范围、计划与中断证据，不是当前待办或执行指令；当前源码完成度和未运行增量以页首及具名清单为准。

当时收尾范围：该次只闭合已经落入源码的七项具体增量与此前各批描述，未应用的后续草稿不进入交付；18个具体候选与5个抽象组成仍保待核对状态。Project 追加 primitive native DataType 判等修复：复杂结构已先递归处理，scalar 的空注释容器与未知容器不应触发cast；两个方向都必须保原ExprId与实际nullable。本批首次集成 `runs/test-runner/20261201T210656Z-d0c6b8c5/report.json` 在谓词下推测试链接时缺既有规划库符号，尚未执行测试；已补与既有同类测试相同的规划/transport依赖，最终集成证据待补。

当时最终验证选择：包含该次全部20个受改测试文件对应的23个正式入口，以及对象 callable/optimizer 交接、集合 projection、属性解析、SQLConf、module_boundaries 和 documentation，共32项；测试映射按当前 CMake 注册核对。保留此前各批聚焦证据，不把不同制品拼成全仓通过。当时计划合入远端 Lemo 命名整理后运行该集合，范围不含 nightly、远端部署或新 PP；随后按下段用户指令中止，未执行，不作为本目标的运行计划。

用户最终交付指令：停止编译并直接发布。32项最终集合在准备/编译阶段由用户要求中断，报告 `runs/test-runner/20261202T052830Z-a8f4c847/report.json` 为 interrupted，测试未执行；未将本批7项改成已验证，也未将历史聚焦结果外推为合并后制品通过。独立静态审查快照133无可操作问题，403项文件hash及12项删除核对通过，但不是运行证据。该发布时保留268个具体/46个抽象的历史已闭合证据、本批7项验证缺口及当时18具体/5抽象未完成状态。后续本目标已完成这些剩余项的源码翻译与静态审查，当前状态以页首及具名清单为准；25具体/5抽象仍未运行认证，复杂Project provider未集成的限制继续保留。

发布时另合入远端 `fb8008454`（shared CTE/Q2验收修复）；两个测试选择/注册冲突保留双方的scan-description与cte-boundary入口及所需链接依赖。按用户“不编译、直接push”的明确要求，没有为该整合重启构建或测试，不声明整合后运行验证通过。


### Range 表达式 companion 与 adapter

固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicLogicalOperators.scala:892–1114 Range companion/完整节点，以及 QueryCompilationErrors 的 nonFoldableArgumentError/unexpectedInputDataTypeError；DataFrameRangeSuite 的 SPARK-7150 数值/默认参数/极值及 SPARK-20430 driver 参数初始化用例仅作源码取证，未运行。源码文件摘要与固定清单核对。

[Range](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/range.hpp)提供 to_long/to_int 和 from_expressions，统一一至四参的默认值、从左到右求值、最后检查 step=0、非 foldable/NULL/不可隐式转换的结构化错误；显式 numSlices 保完整 INTEGER 域，不在 LP 构造时套入执行并行度要求。普通 copy 保输出 ExprId，newInstance 生成新属性；code/JSON 诊断保六个 Product 字段，含真实 output。保留原 LeafNode/MultiInstanceRelation、BigInt 计数、统计及排序合同。

RangeExpressionAdapter 是只在构造调用栈借用的转换/常量求值接口，Range 不保存 adapter、参数表达式或连接。无 adapter 时只接受目标类型的原生 Literal，其他输入明确抛 UnsupportedMetadataOperation。[现有 native 入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)改为调用该 companion，DuckDB 的 literal-aware implicit cast、原生 Cast 与 evaluate_constant 继续拥有实际类型策略和计算；这保留既有 LP-BOUND-84 适配，不宣称 Spark ANSI/non-ANSI 的所有转换域已等价。真实求值/溢出异常透传，不以转换不适用吞掉异常。

直接定义断言与已有 ingress 断言已调整，覆盖默认值、错误身份、顺序、输出身份及诊断。按本次授权未编译、未运行任何测试；本次8文件差异经独立 agent 只读审查未发现可操作问题，审前后差异 hash 一致；共享 checkout 不等于独立源码或机器隔离，清单记录具体基线。没有新增 PP、PG FROM 入口、执行阶段或 streaming 能力；原 native Analyzer/Optimizer/物理消费者资格检查仍独立生效。源码翻译与运行验证分开，不能将该节点计入已有运行闭合数量。


### HiveTableRelation 完整 LP 合同

[HiveTableRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/hive_table_relation.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/hive_table_relation.cpp)逐项对应固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 catalog/interface.scala:1079–1153。保留 LeafNode/MultiInstanceRelation、tableMeta/dataCols/partitionCols/tableStats/prunedPartitions 五字段；构造先检查 database presence，再按源先分区、后数据 schema 校验。字段类型仍为真实 native AttributeReference，按当前 SqlApiConf 校验顶层及嵌套名字并忽略 NULL/metadata 差异，不再只比类型而漏列名。复用已有结构类型比较 helper，叶计算类型仍精确检查；不增加另一套类型或值计算。

output 按 data 后 partition 排列；computeStats 优先取 catalog stats，受当前 CBO/planStats 配置控制，再取 tableStats，没有二者时按源报内部错误。copy/clone 保字段及输出身份，newInstance 仅刷新属性；canonicalization 先归一化 CatalogTable，按 data 后 partition 编号 ExprId，清空 tableStats、保留 prunedPartitions。原实现的统计、相等/hash、复制和规范化保持，不新增 Hive 文件扫描、metastore 或行计算。

[目录元信息诊断](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/catalog_metadata_description.hpp)只为该 LP 的完整 Product 描述提供固定字段渲染：CatalogTable 的21个现有字段、storage/schema/bucket/catalog stats、属性、fallback stats 和 pruned partition 描述均保实际值；None 与空集合分别保留。code/JSON 不再只输出表名或产生未加引号的无效值。该 helper 不含解析器、传输协议、通用 Task/row codec 或外部调用，native 计算类型/统计 bound 只用既有诊断字符串；原生 metadata formatter 的不支持域仍明确拒绝。JSON 使用 native 字段/类/类型显示及完整元信息，不承诺 Spark JVM 的反射字节格式、其部分字段的 null 表示或字符串显示截断。

simpleString 现在同时遵守列、分区和外层 metadata 的 maxFields，零/负 maxFields 不产生前导逗号；maxMetadataStringLength 按 UTF-16 单元缩略值。依据为固定 Spark StringUtils.scala::truncatedString、SQLConf.scala 的 >3 约束，以及 [Spark 固定 POM](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/pom.xml)指定的 [Commons Lang 3.17.0 StringUtils.abbreviate](https://github.com/apache/commons-lang/blob/rel/commons-lang-3.17.0/src/main/java/org/apache/commons/lang3/StringUtils.java)。native UTF-8 无法表示的 surrogate 切断明确拒绝；大小写不敏感的非 ASCII 异名缺 source-compatible resolver 时明确拒绝，不冒称 Java Unicode 域已等价；map 顺序及 JVM 日志副作用不作为 native 诊断保证。

实读上述完整节点、CatalogTable 的 schema/normalize、DataTypeUtils.sameType/DataType.sameType 与 TreeNode Product 分支；已读 Hive StatisticsSuite 的实际 HiveTableRelation 元信息/统计消费者，未运行上游 Hive 测试，也未将上游外部文件场景计入本地覆盖。直接断言补五字段、21字段元信息、schema/nullable/大小写/嵌套反例、统计优先级及缺失、clone/newInstance/canonical、None/empty pruning 和显示截断；native Analyzer 与 Optimizer Before/After 为该叶节点显式拒绝缺失的 qualified Hive scan physical consumer，并补真实拒绝断言。按用户要求未编译、未运行任何测试；独立 agent 已对本项9文件（包括新增诊断头）完成只读静态审查，未发现可操作问题，审前后文件 hash 一致。审查采用共享 checkout，不是独立源码或机器隔离，完整基线归具名清单；本项不计作运行闭合。


<a id="view-logical-plan-definition"></a>
### View 完整 LP 合同

[View 定义](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/view.hpp)及[实现](../../modules/query/catalyst/src/plans/logical/view.cpp)逐项核对固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` basicLogicalOperators.scala:795–866。保留 UnaryNode、desc/isTempView/child 三字段、child 输出和空 metadataOutput；已存 analyzed plan 的临时视图依据属性 key presence 要求 child 已 resolved，普通/永久视图不额外加此构造限制。普通复制、结构相等/hash、表达式字段为空、children/origin/tag 继续沿已有树合同。

code/JSON 复用现有[目录元信息诊断](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/catalog_metadata_description.hpp)保 desc 的21个实际 CatalogTable 字段、isTempView 与完整 child；simpleString 保源 `View (identifier, [output])` 与 maxFields 的零/负/宽输出边界，不以人类显示截断 Product 描述。native 类型/元信息/JSON 渲染限制沿该 helper，诊断不是 wire 版本或 JVM 反射字节格式，不执行 View、目录或任意 SQL。

canonicalization 总是去掉 View wrapper；额外去 Project 仍只接受已 resolved、位置/宽度对应、同名 Alias(Cast(AttributeReference))、实际源字段身份相等且 DataType 相等的形状。类型比较现在递归使用既有 native type/TypeAnnotations 的事实，缺失注释按现有 native_empty 的默认可空/空 metadata 解释；不再把缺失容器与显式相同默认值误判为类型变化。STRUCT 字段名、NULL、metadata 及 ARRAY/LIST/MAP 的 NULL/嵌套事实仍须严格相等，不能把此次表示归一化扩成忽略实际类型差异。该 helper 仅用于 View 的源类型比较，不创建新类型/求值系统，也不放宽 Cast 的真实 native binding/resolved 要求。依据包括固定 StructType.scala::equals 与 StructField.scala 四字段 Product，普通类型差异反例仍保 Project canonical form。

companion effectiveSQLConf 已有实现逐项复核，继续位于 analysis/view_resolution.cpp，避免 plans→analysis 依赖。永久 View 在源 legacy 配置允许时返回同一个 active SQLConf；其余创建独立 captured 配置，保留源 analysis/catalog flags，再按源创建版本前缀和显式 ANSI presence 决定缺省。context/SQLConf 恢复与真正 ViewResolution 的生命周期仍归[原 owner](catalyst-catalog.md#view-resolution)，本次不改写、不扩大该机制，也不声明 per-view native provider 配置资格已闭合。

实读固定 View/companion、Analyzer.retainResolutionConfigsForAnalysis/trySetAnsiValue、StructType/StructField、StringUtils.truncatedString；已读 SQLViewTestSuite 的 caseSensitive/ANSI captured 配置消费用例，这些是上游 SQL 行为取证，不是本地视图执行证据。现有 [view_contract_test](../../modules/query/catalyst/tests/view_contract_test.cpp)追加完整三字段、宽输出/显示、默认注释等价与真实字段/NULL/metadata 反例、配置快照及显式/缺省 ANSI 断言；三个真实 native 准入边界追加对原始 View 的明确拒绝，要求 qualified view resolution 和 EliminateView lowering，不绕过捕获配置屏障直接执行 child。按用户要求未编译、未运行任何测试。独立 agent 已对本项10文件完成只读静态审查；首次指出的缺失注释夹具证据缺口，已通过显式 engaged optional 空指针、绑定后 presence 前置断言、双向及嵌套缺失场景修正并复审关闭，未发现其他可操作问题。最终审前后10文件 hash 一致；采用共享 checkout，不是独立源码或机器隔离，具体基线见具名清单。没有新增 PG View、PP、目录查询或 streaming 支持，节点静态审查不认证完整 ViewResolution 生命周期或运行效果。
