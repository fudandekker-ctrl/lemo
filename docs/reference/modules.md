# 当前源码与构建模块

本页定位源码职责和构建依赖。角色及交接契约见[标准架构](../design/README.md)，目录、构建库和进程可以有不同的边界。

模块 include 检查同时覆盖 `.cpp/.c/.hpp/.h/.inc`，识别双引号和 `<lemo/...>` 项目头文件；公共 include 按实际头文件索引解析并拒绝重复拼写，不将命名空间等同于物理模块；外部系统头文件不按项目目录推断所有者；frontend 与 Shuffle 无引擎依赖闭包也沿私有相对 include 继续核对。CLI 原生区域解码/重组另有归属约束。该检查与 CMake 传递依赖限制共同约束代码归属；链接检查同时遍历普通库、INTERFACE 头文件目标和 LINK_ONLY 静态链接边，不证明运行时正确性。

## 模块构建声明的组织

查询语义环境的捕获、连接固定及 SESSION 安装归 `lemo_duckdb_types`；表达式快照归 `lemo_duckdb_semantics`，Task 原生载荷交接归 query/native_fragment，查询级后续编译连接继承归 query/spark_task。公共 Task 值仍不包含 DuckDB 对象，frontend 无引擎依赖闭包不变；详细合同见[规划内核参考](planning-kernel.md#查询语义环境的固定与执行交接)。

主工程的库声明按能力归属集中在 `modules/`；实现、公共头和模块测试按原代码归属迁入对应模块，公共 include 名继续使用 `lemo/...`。跨模块测试夹具继续由根 `tests/` 提供。兼容入口的库名与产物路径继续保留；独立职责通过显式子库及依赖约束拆开。目录是能力分组，不自动生成聚合库。

| 模块 | 源码与声明 | 职责 |
|---|---|---|
| 公共基础 | `modules/foundation/` | common、通用配置、通信、指纹和规划内存设施 |
| 存储 | `modules/storage/` | 文件/对象存储、格式访问及 FileIO；DuckDB 文件系统适配保留显式引擎依赖 |
| 目录与事务 | `modules/catalog/` | metastore、第三方元信息、快照、表事务；独立服务仍由 modules/catalog/service 构建 |
| 前端 | `modules/frontend/` | 当前 PostgreSQL 协议、绑定、权限、Portal 和网关 |
| 单机引擎 | `modules/engine/` | DuckDB 类型、语义、局部片段执行和原生批次适配 |
| 分布式查询 | `modules/query/` | 查询契约、规划、RDD/Stage/Task、查询调度、Shuffle 控制、AQE 与引擎/目录适配 |
| 集群 | `modules/cluster/` | 成员、容量与预留、任务协议/客户端、Worker 执行承载 |
| 产品应用 | `modules/application/` | 统一命令、产品配置、角色组装及启动关闭；不拥有查询规划或 AQE 算法 |

各 `.cmake` 文件由根工程通过 `include()` 加载，构建声明中的源码路径相对根工程解析；不能直接以子工程配置。根 CMake 保留依赖准备、加载顺序、跨模块依赖检查及测试注册调度；模块测试声明归各 modules/<模块>/tests/registration，跨模块夹具归 tests/registration；`cmake/Foundations.cmake`、`cmake/Frontend.cmake` 分别组装基础与前端选择并保留各自闭包检查。同一模块内客户端和服务实现保持独立链接入口，例如 [Worker 客户端](../../modules/cluster/worker/client.cmake)与[服务实现](../../modules/cluster/worker/server.cmake)。

应用管理命令由可执行目标 `lemo` 编译，入口声明收在 `modules/application/src/admin_commands.hpp`。查询编译、读会话、AQE、指标完成及数据接入适配归 `modules/query/integration/`；现有 `lemo/cli/...` 公共 include 拼写继续兼容，头文件目标为 `lemo_query_integration_headers`。产品入口只创建依赖、选择配置并注入固定来源、授权、读取租约与表提交回调。

`lemo_master` 保留既有查询运行库名，源码归 query/runtime/master：Coordinator、DAGScheduler、TaskScheduler、TaskSetManager、OutputTracker 和 ShuffleManager 均是查询执行职责。`lemo_cluster_membership` 独立编译 Registry，公开消费 `lemo_cluster_contracts` 的成员/容量合同；查询运行侧消费该能力，Registry 不链接查询运行实现。TaskScheduler 继续跨查询统一推进 TaskSet 并选择 Attempt；Registry 仍唯一裁决成员与容量，不新增调度循环或状态权威。现有查询 RPC 与注册心跳继续共用服务端入口并委派 Registry，不改变进程、endpoint 或 wire。

Worker 的 `result_lease_protocol` 随 Registry 已核验的 incarnation/registration，经 `SchedulingWorker`、成员快照/发现和 `SchedulingNode` 交到 Coordinator。派发消费这一能力，不再建立 Query 私有能力缓存或在占槽后重复 Inventory；未知能力仍明确拒绝远端结果，本地交付保持原合同。该字段已有 Worker Inventory 编码，本次只补进程内描述，详见[目标绑定与注册能力交接](../design/master.md#target-binding-reservation)。

Worker 整体归 cluster/worker，仅链接共享 lemo_native_fragment 而不链接完整 lemo_duckdb_planning，封装 DuckDB 执行固定任务，负责注册、接纳、取消、候选输出发布及资源退出；不选择全局计划或有效 Attempt。Worker 侧 Shuffle 输入输出实现仍在该节点宿主，Exchange 布局与有效输出控制归 query。

表访问按实际依赖分开：`lemo_storage_base` 拥有纯 FileIO 契约及 LocalFileIO 实现，`lemo_file_io_binding` 只适配显式原生扫描能力，`lemo_storage` 拥有 S3/HDFS FileIO 及 DuckDB 文件系统适配；`lemo_internal_metadata` 拥有 Catalog 内部快照/manifest 的原编解码与基于 FileIO 的引用读取，仅依赖 catalog_model/common/storage_base；`lemo_iceberg_references` 拥有 JSON/Avro 的保守引用遍历，实际 DuckDBExecutor 依赖为 PRIVATE；原混合目标 lemo_table_metadata 已拆除。`lemo_table` 拥有 query/table_access 的扫描规划、文件元信息到 TableDefinition 的适配和 InternalTableFormat，内部消费 CatalogClient，不公开包含 RPC 服务。Parquet Schema/页脚/行组/列统计算法仍归 storage 的 `storage/parquet.hpp` 与 `modules/storage/formats/src/parquet.cpp`，返回 ParquetSourceMetadata。旧事务显式链接 internal_metadata、Task 协议与 endpoint，并私有消费 CatalogClient、Storage 和 Executor；实际文件/NULL 校验保留原引擎依赖，不依赖 lemo_table 或 lemo_plan。异常、大小限制、固定读取及提交语义不变。

基础设施的实现与公共头保持同一物理归属：指纹实现及 SHA-256 helper 位于 foundation/common；规划线程 owner 与规划堆分别位于 foundation/planning_memory/owner、heap，仅导出各自所需公共头，不再通过整个 query/execution include 目录提供基础接口。保留 `lemo/execution/planning_*` 拼写是源码兼容，不引入 query 依赖。

查询读取上下文、结果批次、QueryStatus 和 WriteResult 的公共头与 wire 适配位于 query/api/protocol；`lemo_query_protocol` 仅导出该目录。集群 Task、资源和 Worker 值契约及原文本编码/校验位于 cluster/protocol，由 `lemo_protocol` 编译，单向依赖 lemo_query_protocol 和轻量 lemo_endpoint；protobuf 适配的头与实现位于 cluster/protocol_wire，由 `lemo_task_wire` 显式链接 lemo_protocol 和 lemo_transport。成员/容量契约只依赖值库，RPC 实现和使用 wire 夹具的测试显式消费适配库。原 `lemo/protocol/worker_wire.hpp` 拼写保留，字段、版本、序列化和校验正文不变。frontend 的头文件闭包不因兼容 `lemo/protocol/...` 命名空间而获得 Task/Worker 协议目录。

独立 metadata 服务仍由 `modules/catalog/service/CMakeLists.txt` 拥有，不与主工程跨工具链共享库对象。源码唯一归属检查扫描模块声明；runner 的源码指纹和 nightly 已准备制品校验均将 `modules/` 纳入构建输入。runner 通过 scripts/cmake_test_sources.py 递归读取项目内显式 include 的注册源，选择和构建目标发现共用该来源。cmake/ModuleTests.cmake 按原顺序调用各模块宏，宏保留原调用作用域、条件、资源预算、RUN_SERIAL 与超时。特殊 frontend/foundation 模式由其各自注册文件拥有。

V1 文件写入源码归 `lemo_spark_execution`：`V1Writes`、`InsertIntoHadoopFsRelationCommand`、`WriteFiles`、`FileFormatWriter`、`FileFormatDataWriter` 与 `WriteJobDescription`；通用 `connector::WriterCommitMessage` 观察接口归 Catalyst。V1 原生 recipe、候选引用本身不依赖协议；execution → protocol 的新增依赖来自独立指标完成 adapter，具体 V1 Worker/提交适配尚未安装，见[写入 owner](spark-plan.md#v1-file-writes)。

V2 扫描报告的 connector descriptors/traits 归 Catalyst，`TransformExpression` 与纯 `BoundFunction` 默认实现归 `lemo_catalyst_expressions`，resolved LP 转换及 `V2ScanPartitioningAndOrdering` 归 `lemo_spark_execution`；不新增 expressions → plans/analyzer 依赖，见[报告属性 owner](spark-plan.md#v2-scan-reported-properties)。

V2 写入分布配置的 connector 描述归 Catalyst；`V2ExpressionUtils` 与 `DistributionAndOrderingUtils` 归 `lemo_spark_execution`，共享 resolved 转换并保实际类型规则提供边界，见[写入准备 owner](spark-plan.md#v2-write-distribution-preparation)。

V1 `LogicalRelation/HadoopFsRelation/FileIndex/BaseRelation/FileRelation` 源角色归 `lemo_spark_execution`；BaseRelation 保 `sql::sources` namespace，但 header 位于 execution 域，避免 SQL 配置库反向依赖执行模块。文件 metadata markers 仍归 Catalyst expressions，目录与统计边界见[文件关系 owner](spark-plan.md#v1-file-relation)。

DPP 逻辑 `PartitionPruning/CleanupDynamicPruningFilters` 归 `lemo_spark_execution`；HiveTableRelation 与 plan-aware lineage 归 Catalyst plans，表达式选择性分类归 expressions，V2 runtime-filter trait 只报告元信息，见[DPP owner](spark-aqe.md#logical-partition-pruning)。

`ElementAt` 源 AST 归 Catalyst expressions，`catalyst_element_at` 原生适配归 `lemo_catalyst_duckdb`，计算交 DuckDB 并保 operand 求值顺序，见[表达式 owner](catalyst-expressions.md#element-at-native)。

嵌套裁剪的 `SchemaPruning/SelectedField/ProjectionOverSchema` 纯表达式帮助归 `lemo_catalyst_expressions`，ScanOperation/LogicalRelation 的执行规则归 `lemo_spark_execution`；Subquery marker不引入反向依赖，见[嵌套裁剪 owner](spark-plan.md#nested-schema-pruning)。

元信息查询优化规则归 `lemo_spark_execution`，具体 NativeMetadataOnlyQueryHost 归 `lemo_spark_read_adapters`（cli 路径），builtin 聚合资格 helper 仍归纯 native 适配；不让 native_planning 反向依赖 execution，见[元信息查询 owner](optimizer-framework.md#metadata-only-query)。

V2 connector predicate/scalar 描述与 typed V2ExpressionBuilder 归 Catalyst expressions；DataSourceUtils 的计划字段归一/分区拆分及 Strategy 委派归 execution，DPP 保同一公共 Predicate，见[转换 owner](catalyst-expressions.md#v2-expression-builder)。

V2 batch/row-level LP、投影元信息、WriteBuilder 默认委托与纯 connector 引用解析归 Catalyst plans；execution 转换工具委派 pure resolver，无 plans → execution 反链，见[模型 owner](spark-plan.md#v2-batch-write-model)。

V2Writes batch 域与 metadata-delete 逻辑规则归 `lemo_spark_execution`，通过 Session 的受管类型规则服务接写分布准备；无新 Task/wire/提交能力，见[写准备 owner](spark-plan.md#v2-batch-write-preparation)。

静态文件裁剪及 Catalog/InMemory/PartitioningAware 索引、FileStatusCache、路径/分区元信息算法归 `lemo_spark_execution`；原目录统计逆向映射仍归 Catalyst plans，文件 IO/native 运算由明确provider承担，见[静态裁剪 owner](spark-plan.md#static-file-partition-pruning)。

V2 可选下推角色归 Catalyst connector；PushDownUtils 的分派/重建/裁剪归 `lemo_spark_execution`，纯类型/字段算法仍归 expressions，不反向依赖 execution，见[下推 owner](spark-plan.md#v2-push-down-utils)。

GroupBasedRowLevelOperation 纯 extractor 归 `lemo_catalyst_plans`；依赖 PhysicalOperation/PushDownUtils 的 scan rule 归 `lemo_spark_execution`，见[row-level 扫描 owner](spark-plan.md#group-based-row-level-scan)。

RowLevelOperationRuntimeGroupFiltering 归 `lemo_spark_execution`，纯引用解析复用 plans；SQLConf 角色归 core，实际物化/scan callback 仍由运行时承担，见[runtime group filtering owner](spark-aqe.md#row-level-runtime-group-filtering)。

V2 connector 聚合描述、对象比较及 SupportsPushDownAggregates 归 `lemo_catalyst_expressions` 的纯元信息角色，不依赖 plans/execution/native binding，见[聚合描述 owner](catalyst-expressions.md#v2-connector-aggregates)。

WriteToDataSourceV2 的纯 LP 描述同样归既有 `lemo_spark_execution`，仅组合 plans 与现有 BatchWrite/CustomMetric，未增模块依赖或写入阶段。

MapInPandas/MapInArrow 与 ResourceProfileDescription 的纯受管元描述归 `lemo_catalyst_plans`；该 view 不导入 RDD 运行时 profile、不复制其 ID/调度状态，也无 native bridge 或 PP 执行接线，未新增模块依赖。
MapPartitions/MapElements/MapGroups/CoGroup、四个 R 对象描述、UnresolvedDeserializer 及其函数/Class/Encoder AST 元描述归 Catalyst；仅复用既有对象计划组合，无对象 runtime、行编解码、新 PP 或跨模块依赖。R 非 Arrow 的 outputSchema 覆写通过 QueryPlan 内部 virtual compute_schema 保留；SparkR Arrow 描述选择键仍归原 lemo_sql_configuration 注册与验证。
ResolvedProcedure/Call 的 provider metadata 归 Catalyst plans；ExternalRDD/LogicalRDD、SaveIntoDataSourceCommand 与 Hive 三个写入/SaveAsHiveFile 描述归 lemo_spark_execution，复用实际 QueryExecutionSession、V1WriteCommand 与元描述 provider，不新增 RDD/Session/暂存目录/提交状态权威或模块边。

LocalRelation 的显式 SQL 诊断助手 `catalyst_local_relation_sql.hpp`/原 `catalyst_local_relation.cpp` 归既有 `lemo_catalyst_duckdb`，只消费已认证原生集合与 DuckDB literal 格式化；纯 plans 不增加引擎依赖或新传输协议。

V2 七阶段扫描规则、ScanBuilderHolder、PushedDownOperators、V1ScanWrapper 及 Session 适配服务归 `lemo_spark_execution`；纯 V2AggregateTranslation 归 expressions，实际 DuckDB 函数绑定保留在 native 边界，未安装的 provider 不反向链接 execution，见[扫描规则 owner](spark-plan.md#v2-scan-pushdown-driver)。

VariantGet AST/VariantPathParser 归 `lemo_catalyst_expressions`；VariantMetadata/VariantInRelation/PushVariantIntoScan 归 `lemo_spark_execution`，原生 Parquet/default/path 求值通过 Session host 适配，无 plans/expressions → execution 反链，见[variant owner](spark-plan.md#variant-scan-pushdown)。

InjectRuntimeFilter 与 RuntimeFilterBackend 规划绑定角色归 `lemo_catalyst_optimizer`；SparkOptimizer 的批次和 Session 注入归 execution，实际 hash/Bloom 状态与内核归 DuckDB 原生边界，见[运行时过滤 owner](optimizer-framework.md#runtime-filter-injection)。

ScalarSubqueryReference 纯临时表达式归 expressions，MergeScalarSubqueries/聚合实现分类角色归 `lemo_catalyst_optimizer`；CTE 复用 plans，struct 绑定复用既有 native 服务，Session 注入及批次归 execution，无 optimizer → execution 反链，见[标量合并 owner](optimizer-framework.md#scalar-subquery-merging)。

CollectMetricsExec、AggregatingAccumulator 的源生命周期归 `lemo_spark_execution`，Task 指标完成适配归应用侧 `lemo_metrics_completion`；Task103/metric receipt 的结构归 `lemo_protocol`，编译资格归 `lemo_spark_task`，DuckDB 状态和 runtime tap 归 `lemo_duckdb_planning`。后者依赖 `lemo_rdd` 的实际 TaskContext；关闭的 immutable batch owner 实现在 `lemo_duckdb_types`，RDD 仅持有 common 声明，不反向依赖 DuckDB。master 只调用 entry 注入的完成准备函数，不链接 execution 聚合实现，见[指标 owner](spark-aqe.md#collect-metrics-translation-design)。 数组/Map Explode/PosExplode、Inline 与 Stack 的输出行数沿相同边界扩展：SQLMetric 只持不可变 abstract kernel 解码接缝与原数值，Generate native view 的原指标引用沿现有 Member/Trace；指标编译归 spark_task，COUNT 状态仍归原 DuckDB adapter，完成适配仍归 integration。没有新增模块依赖、wire 或运行状态权威；具体源码与未运行范围见[输出行数指标](spark-plan.md#generate-output-rows-metric)。

## 跨模块接口与实现隔离

Catalog 元信息值、错误、限制和原文本编解码归 `modules/catalog/model` 的 `metadata_model.hpp/.cpp` 与 `lemo_metadata_model`；原 `metadata_client.hpp` 兼容包含模型，仅再声明客户端，具体 RPC/错误映射归 `lemo_metadata_client`。模型不含 Endpoint、客户端或 transport；需要客户端的实现显式包含客户端头，按引用声明的头可前置声明客户端。独立 C++23 metadata 服务重新编译同一份模型源码，不与主工程跨工具链共享对象。

持久视图命令的目录 RPC 适配归 `lemo_metadata_view_command_host`。入口向它提供写入授权与解析作用域，具体 RPC 由 `lemo_metadata_client` 承担。原生读取 Session 持有命令宿主角色及独立授权的持久视图查找闭包。

旧自有 Catalog 与独立 Iceberg metadata 模型分别维护。[catalog_model.hpp](../../modules/catalog/model/include/lemo/catalog/catalog_model.hpp) 和 `lemo_catalog_model` 只提供原 CatalogSnapshot/CatalogCommit/PublishedFile/ReferenceIndex/WriteState 及冲突类型；[catalog.hpp](../../modules/catalog/metastore/include/lemo/catalog/catalog.hpp) 兼容包含模型并声明 SQLite CatalogStore，原 `lemo_catalog` 仅编译 store。CatalogClient 由 [catalog_client.hpp](../../modules/catalog/metastore/include/lemo/catalog/catalog_client.hpp) 和 `lemo_catalog_client` 提供，公开依赖模型和 endpoint；[catalog_rpc_service.hpp](../../modules/catalog/metastore/include/lemo/catalog/catalog_rpc_service.hpp) 只声明 RPC 宿主，`lemo_catalog_rpc` 私有链接 store 和 transport。二者共用一份私有 catalog_wire.cpp 中的原 protobuf 转换；客户端调用、服务处理、状态/异常映射及字段均未改变。旧 catalog_service.hpp 保留兼容聚合包含，生产消费者和夹具改为显式消费实际角色；只使用客户端不再连带 SQLite store 或服务实现。

[internal_metadata.hpp](../../modules/catalog/metastore/include/lemo/catalog/internal_metadata.hpp) 只消费值模型和 FileIO/指纹契约，不再包含 catalog_service.hpp；编解码与 manifest 校验正文保持。Iceberg 引用遍历仍保留固定 DuckDB 版本检查、Avro 加载、边界限制及原失败行为，未重写为通用解析器。FileIO 的文件访问与原生扫描配置已分离，见下文；旧事务文件校验及独立 C++23 metadata 服务仍保留各自实现。

`catalog_contracts`、`internal_metadata_contracts` 与 `catalog_client_api` 分别只链接值、原编解码、客户端入口。夹具检查完整类型隔离、固定 v2 文本及原符号消费；CMake 拒绝模型/编解码引入 store/RPC/引擎，客户端夹具拒绝引入服务或 SQLite。原 catalog/catalog_gc 两个 store 夹具只链接 CatalogStore 与 SQLite，不再经旧事务或读应用带入客户端和引擎；HDFS 扫描夹具移除旧聚合 Catalog 依赖。源码门禁沿归一化的相对 include 检查窄头闭包。上述夹具及门禁已登记；本次未配置、编译、运行测试或执行门禁，不能据此宣称文件恢复或真实 RPC 已验证。

### FileIO 文件访问与原生扫描接缝

[file_io.hpp](../../modules/storage/files/include/lemo/storage/file_io.hpp) 只声明 FileIO 的 read_metadata / canonical_uri / scan_location 及 LocalFileIO，不声明执行器或配置钩子。[file_io.cpp](../../modules/storage/files/src/file_io.cpp) 的本地路径、读取和 8 MiB 限制正文原样归 `lemo_storage_base`；本地访问不再通过 S3 元信息实现连带链接引擎。

[file_io_engine.hpp](../../modules/storage/files/include/lemo/storage/file_io_engine.hpp) 定义独立 `DuckDBFileIO` 原生扫描契约及 S3FileIO/HdfsFileIO。实际读取算法、DuckDB/httpfs 配置、S3 临时执行器与 HDFS Impl/ReadSession 仍归原 `lemo_storage`；未替换客户端或格式解析算法。[file_io_binding.cpp](../../modules/storage/files/src/file_io_binding.cpp) 独立编入 `lemo_file_io_binding`，只依赖 storage_base：LocalFileIO 保留原无配置行为，显式 DuckDBFileIO 委派原 configure，其他纯元信息实现进入原生扫描时拒绝，而不默默跳过配置。适配不创建或持有 FileIO/执行器，不更改 HDFS 停止检查、命名空间、能力关闭和 callback drain 权威。

Parquet 对象发现、IcebergTableFormat 及 Catalog 引用遍历在原 configure 位置调用 `configure_file_io_engine`，查询和引用接口继续消费原 FileIO 引用。需要 S3/HDFS 具体类的生产调用方显式包含引擎接缝头；纯元信息消费者保留纯头。自定义原生扫描 provider 从 DuckDBFileIO 继承并实现原配置钩子；纯文件/元信息 provider 只需实现 FileIO 的三项操作。未新增格式、读取路径、wire 或配置默认值。

`file_io_contracts` 只链接 storage_base，检查纯头不含完整引擎适配、无 configure，并消费 LocalFileIO 的实际读取/URI/限制符号；`file_io_binding_api` 只链接绑定库并取适配入口地址，不构造执行器。原 scan 夹具补充精确 provider 配置一次、配置失败不读 manifest 和纯元信息包装不继承别人的扫描能力；HDFS 夹具沿新入口保留原重复配置及停止后的拒绝断言。源码 include 闭包和 CMake 实际依赖限制分别防止纯契约回引适配，以及绑定库回引执行器/完整存储库。上述夹具/门禁仅登记并静态核对，本轮未配置、编译、链接、运行测试或执行项目门禁。

`task_contracts` 与 `metadata_model` 各自只链接对应值库，覆盖公开契约和原有符号消费；CMake 拒绝其传递引入 RPC/wire，源码检查覆盖模型及 Endpoint 的 include 闭包。这些夹具和门禁已登记，本轮仅静态审查，未配置、编译或运行测试。

普通编译入口 `lemo_query_compilation` 和读应用 `lemo_spark_read_application` 的公开依赖只传播契约头和公开值类型所需基础库；静态物理编译 `lemo_physical_compilation`、`lemo_duckdb_planning` 与读会话实现通过 PRIVATE 链接；原生候选与统计由各自消费方显式链接 `lemo_native_adaptive_planning` / `lemo_stage_statistics`，静态库最终链接仍保留这些实现。`native_read_contracts.hpp` 拥有原诊断及配置值定义，`fixed_split_provider.hpp` 拥有原纯分区策略别名及其值资格；原会话/扫描头继续兼容包含。字段顺序、Stored 元组、所有权、工厂及回调签名均不变。只需要读应用配置的调用方不再包含 `NativeReadSession` 或固定扫描实现，实际构造这些对象的源码显式包含对应头。

`lemo_native_rdd_service_contracts` 只传播既有 services/lease/attachment 声明所需的头与 Catalyst 基础契约，不链接 Task 实现。Task 实现及读应用分别消费此契约；公开依赖检查拒绝该契约反向链接角色/Task/完整规划库。`query_compilation_api`、`native_read_api` 各自只包含一个公开头、只链接一个入口，分别核对头文件完整性及入口符号链接，并拒绝重新暴露原生规划 Session、读 Session 和固定扫描完整类型。

`SqlExecutionDomain`归既有`lemo_master`的Coordinator运行时，复用原StageOutputTracker与TaskSchedulerQuery；`NativeJobStageIds`归既有integration的native Job捕获/下沉，只有编译期编号职责，不持有运行选择或GC根。没有新增模块、Worker协议版本或缓存服务。各Job的动作与SQL域的寿命边界见[SQL Job物化域](rdd-core.md#sql-job-shuffle-domain)。

### 产品读取环境的创建入口

产品侧通过 [native_read_application.hpp](../../modules/query/integration/include/lemo/cli/native_read_application.hpp) 的 `make_native_read_application` 创建原读取应用。该头只包含 memory，并前置声明 NativePlanningRuntime / NativeReadPlanningApplication；产品继续在原位置创建同一 runtime，只在原 Spark 条件分支中调用工厂，再把同一 shared_ptr 交给 ScopedQueryCompiler。

[native_read_application.cpp](../../modules/query/integration/src/native_read_application.cpp) 属于 `lemo_native_read_environment`，组合实际 native stack capture、NativeSparkContext::create_native_safe、false / NoExternalDriverRegistration / 空 cleaner 选项及 NativeReadPlanningApplication 构造。高级 Session/configure callback、catalog/hints/experimental/diagnostics roots 和 source AQE 协作者继续归 [native_read_planning.hpp](../../modules/query/integration/include/lemo/cli/native_read_planning.hpp) 及原 `lemo_spark_read_application`；默认查询级heap/owner的创建也归后者，产品创建工厂不增加第二套配置或生命周期权威。

工厂没有额外缓存或长寿命持有；runtime 参数按 const shared_ptr 引用借用，Context 和应用构造异常照原路径传播。NativeReadPlanningApplication默认持共享原生Runtime/Context及planning services，每次compile创建独立受管规划域；显式Host/Roots高级组装保留指定域。域内根、异步保活及退出边界见[查询间规划隔离](spark-aqe.md#query-planning-owner-isolation)，配置回调和读取租约仍沿原编译交接流程。

`lemo_native_read_environment` 公开只传播 integration 头搜索路径，PRIVATE 链接原读取应用和 RDD 实现；产品不再直接链接原高级读取应用来取得编译头。实际二进制仍需要完整读取管线，PRIVATE 不等于取消实现依赖。`native_read_environment_api` 只链接创建入口、取实际工厂符号并拒绝完整 runtime/Context/应用/Session/roots/配置/proof 类型。原 read planning 夹具另补默认工厂的空 runtime 拒绝、runtime 保活及无执行附件时的释放断言，原高级构造和 observer 退出断言保留。

CMake 公开依赖限制和源码检查分别阻止实现重新导出、产品通过相对 include 引入高级读取配置，且禁止产品重新组装 native Context；负向 `.inc` 夹具已登记。本轮只做源码/依赖/注册静态核对，未配置、编译、链接、运行测试或项目门禁，不宣称工厂运行、Observer 退出或链接已经通过。

公开编译结果由 [native_read_result.hpp](../../modules/query/integration/include/lemo/cli/native_read_result.hpp) 的 `NativeReadCompilationResult` 提供，保留 CompiledQuery、ResultContract、公开 PlanSchema 和输出 ExprId；这是编译元信息，不是结果数据批次，也不是与引擎类型无关的 wire 模型。`lemo_native_read_result_headers` 只传播这些值声明所需的契约和基础库，不传播完整 execution、Task、图编译或 AQE 实现。PlanSchema 的值声明归 Catalyst [plan_schema.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/plan_schema.hpp)；原 query_plan.hpp 兼容包含它并继续拥有规划堆值资格，data_type 实现仍归原 Catalyst plans 库。

内部 lowering 契约归 [detail/native_rdd_lowering.hpp](../../modules/query/integration/include/lemo/cli/detail/native_rdd_lowering.hpp)：NativeRDDExecution 以非多态值继承包含一份公开结果，并保留 NativeResultPlanBinding、NativeRDDPath 和 lower_native_rdd_execution。ResultStage、AQE 及来源重规划消费内部产物；binding 继续用原 plan/occurrence 身份和 validation 校验，不持有规划图，不进入 sealed RDD core 或 Task。原 native_rdd_execution.hpp 已删除，内部调用方及夹具显式包含 detail 契约，产品层不能包含此内部入口。

[读应用](../../modules/query/integration/src/native_read_planning.cpp)在原 owner 上完成 lowering、ResultActionFactory 构造与最后一次取消检查，再移动公开结果返回。factory 仍在挂回 query 前保存内部产物，避免自引用；其原显式 roots、请求上下文和控制器持有方式不变。编译局部的 proof 随内部产物在原 owner 上退出，factory 的原内部副本继续保留；公开结果只保留既有执行附件；读取 scope 仍由 query_preparation 的原交接流程附加，不由 lowering 新建或结束。

RDD 图编译入口 [native_rdd_execution.cpp](../../modules/query/integration/src/native_rdd_execution.cpp) 只保留 owner/实际 SQLExecutionRDD 认证、captured SQL 配置作用域和原顺序编排。私有 `src/rdd_graph` 分工如下：

| 职责 | 实现及依赖方向 |
|---|---|
| 输入分析 | [input_analysis.cpp](../../modules/query/integration/src/rdd_graph/input_analysis.cpp) 的 `lemo_native_rdd_analysis` 读取既有 SQLConf、分析 lineage、来源 occurrence 和 keyed/Window 继承事实 |
| 计算描述 | [computations.cpp](../../modules/query/integration/src/rdd_graph/computations.cpp) 的 `lemo_native_rdd_computations` 保存原列事实、身份计数器和单次 region 遍历，调用读取域绑定 |
| 读取域绑定 | [read_domains.cpp](../../modules/query/integration/src/rdd_graph/read_domains.cpp) 的 `lemo_native_rdd_read_domains` 在原遍历位置登记 Exchange、绑定 Task 输入；最终 occurrence 证明仍由原 friend 类 `NativeRDDGraphCompiler` 的私有方法签发 |
| 最终附件组装 | [attachments.cpp](../../modules/query/integration/src/rdd_graph/attachments.cpp) 与入口同属 `lemo_native_rdd_graph`，执行原静态物理编译、结果及 policy 校验、observer 构造、RDD export、Job capture、capture 交接和最终证明组装 |

私有记录按消费者拆开：

- [input_analysis.hpp](../../modules/query/integration/src/rdd_graph/input_analysis.hpp) 只拥有输入分析结果，经 [region_records.hpp](../../modules/query/integration/src/rdd_graph/region_records.hpp) 复用原 lineage/occurrence 记录；不包含计算记录、编码选择、聚合状态定义或 Job/observer 附件。
- [computation_records.hpp](../../modules/query/integration/src/rdd_graph/computation_records.hpp) 只供计算描述和最终组装使用；[encoding_records.hpp](../../modules/query/integration/src/rdd_graph/encoding_records.hpp) 保存原编码选择。
- [read_domains.hpp](../../modules/query/integration/src/rdd_graph/read_domains.hpp) 只声明读取域操作、引用和计数器借用，不包含完整输入、计算或列事实记录。
- [column_facts.hpp](../../modules/query/integration/src/rdd_graph/column_facts.hpp) 保存原 Hash/排序/状态/Alias 四组事实及其原相对顺序；状态绑定继续是原 PlanningBorrow，仅前置声明完整类型。[column_binding.hpp](../../modules/query/integration/src/rdd_graph/column_binding.hpp) 声明列描述、匹配、投影来源和继承判断，不包含输入分析或计算/附件记录。原 records.hpp 聚合头已移除。

列事实收集归 [column_facts.cpp](../../modules/query/integration/src/rdd_graph/column_facts.cpp)，来源认证及列继承判断归 [column_binding.cpp](../../modules/query/integration/src/rdd_graph/column_binding.cpp)，独立编入 `lemo_native_rdd_columns`；两者没有身份计数器，不分配 ValueId，也不组装图或执行附件。计算描述在原位置收集事实，按原调用位置消费语义判断；所有计数器仍留在图遍历，只有继承失败才分配原下一个 ValueId。storage 槽位、RowWitness/carrier 的组装和编号仍在原 layout_columns 位置，不提前校验或分配。列事实保存在原编译局部 ComputationDescription 内，覆盖最终编码/附件结束，嵌套成员保留原相对析构顺序。

原 node/dataset/value/region/source/computation/exchange 计数器仍从原值开始、按原遍历递增。读取域登记与计算描述交错的调用位置保持，不增加四次重遍历；最终 read proof 仍在 observer/policy 校验、真实 RDD export、Job capture 和 capture 交接之后签发。配置作用域和原规划 owner 保留在入口，无新读取租约、任务阶段或 Worker 协议。

计算描述单向依赖列语义和读取域绑定；列语义、输入分析与读取域绑定不反向依赖计算描述，四者不依赖最终图组装、物理编译实现、Job capture、observer 实现、读写应用或 Master/Worker。原 compile_headers 聚合目标已替换为 `lemo_native_rdd_input_headers`、`lemo_native_rdd_column_headers`、`lemo_native_rdd_computation_headers` 和 `lemo_native_rdd_read_headers`，分别传播各自的既有编译需求，不导出私有 src 路径；graph 的公开依赖不传播这些协作者。

四个 `rdd_*_api` 夹具分别只链接对应协作者并取实际入口地址；输入与读取域夹具拒绝无关完整记录；matches 证明读取符号由计算描述夹具沿读取域依赖取地址，避免将完整证明引入读取域声明头。列夹具额外检查精确继承、grouping 可空性放宽与不能继承时保留未分配身份。公开结果夹具继续拒绝完整私有记录。CMake 传递边与源码 include 闭包门禁阻止反向耦合、私有头外泄及输入/列协作者重新吸入计算/附件记录，另有相对 `.inc` 负向夹具。本轮只核对源码文本、依赖声明及夹具注册，未配置、编译、链接、运行测试或执行项目门禁，独立链接及行为断言待授权验证。

`lemo_native_rdd_lowering` 独立编译 [native_rdd_lowering.cpp](../../modules/query/integration/src/native_rdd_lowering.cpp)，只组合图编译器和原 observer builder，二者均 PRIVATE；graph、observer 和底层角色不得反向依赖此组装目标。图编译器仍接收原 ObserverBuilder，不选择新策略。调用 lowering 的生产实现及夹具显式链接此入口，不再从 observer 库间接取得符号。`native_read_result_api` 单独包含结果头并链接值声明目标，检查结果不暴露完整 SparkPlan、PlanningRDD、lowering 产物或 proof；`native_read_api` 检查应用返回公开结果且隐藏 proof，并通过实际读应用入口消费 PlanSchema、ExprId、Metadata 的原非 inline 方法符号；仅链接值声明目标的结构夹具不宣称独立提供这些方法实现。源码闭包门禁同时拒绝结果头重新包含 QueryPlan/PlanningRDD，及读应用头重新包含内部 lowering。夹具和门禁已更新，本次仅做静态审查，未配置、编译、运行测试或执行门禁。

`query_preparation.hpp/.cpp` 的 `describe_source_bindings`、`FixedQuerySources` 和 `ScopedQueryCompiler` 归 `lemo_query_preparation`，拥有原 application 的只读来源描述、固定来源准备和带 read scope 的编译流程。描述适配沿原 resolver 传递取消，不建立执行读取持有或新增依赖。application 只在原构造位置注入 resolver、授权、已解析选项及原 runtime/read manager，按值复制具名 callable；它们内部保留独立的原闭包副本，不引入共享回调状态。公开头只声明编译协作者，完整读应用和数据接入实现通过 PRIVATE 链接，master/Worker 及底层编译库不能反向依赖该组合目标。写入准备与 DDL/回执适配由下述独立组合目标承接。 只读回执查询的取消由原 QueryWriteReceiptLookup 组合适配传给 lemo_metadata_client，Master 只持带 PlanningCheck 的内部回调；不增加 Master→Catalog实现依赖、持久状态权威或 wire。

读取交接保留原顺序：Describe 调用不创建 execution scope；编译在 try 外创建 scope，在 try 内固定来源、限制 rewrite 输入、设置选项、检查取消及选择编译路径，成功后把同一 scope 挂到 CompiledQuery.lifecycle。固定版本准备 Job 的绑定及局部对象销毁顺序保留；try 内异常仍调用 finish(false)，忽略其次生异常并重抛原错误。scope 创建失败仍直接传播；没有新增析构结束或提前释放。Manager 激活、StopReads 和后续写入失败处理仍位于原产品组装位置；实际释放仍由既有本地 drained 与 Worker 关闭证明控制。

`query_preparation` 聚焦夹具登记取消先于授权、可调用对象复制后回调状态独立、来源异常身份保留，并检查公开头不暴露完整读应用。夹具不创建读 manager 或执行 SQL；真实读取租约交接的本轮依据是原流程正文与独立静态审查，不将这些断言当作远端释放验证。本次尚未配置、编译或运行测试。

[query_write_preparation.hpp/.cpp](../../modules/query/integration/include/lemo/cli/query_write_preparation.hpp) 的 QueryWritePreparer、QuerySchemaControl、QueryWriteReceiptLookup 归 `lemo_query_write_preparation`。application 在原服务回调构造位置注入同一编译器、runtime、授权、目标解析、Catalog 配置和清理宿主；具名 callable 按值复制原闭包，完整客户端、事务和规划实现留在 PRIVATE 依赖中。master、Worker、读准备、Catalog 及事务库不能反向依赖这一组合目标。

写入流程保留取消→授权→statement 校验的顺序；受管路径按原 operation 查回执、准备目标、编译，再设置 table output 和持久写入交接，原 lifecycle 失败补偿仍只包围同一段。旧自有路径保留固定目标核对、原文件规划、选中文件指纹/行数检查、原 commit 未知重放及错误映射；未新增或转移事务状态权威。DDL 保留解析先于授权、名称绑定/返回身份复核及原错误映射；回执查询仍先授权。读取 manager 激活、StopReads、维护线程及服务销毁顺序仍归产品组装。三个流程的迁移依据是原正文和静态审查，不宣称新增事务或恢复能力。

QueryWritePreparer 消费组装层已解析的同一个 QueryPlanningEngine，默认 Spark、显式 DuckDB；不单独选择写入规划器。ClusterWriteResolver 接收 QueryService 当前的 PlanningJobExecutor，写入输入的子查询与 Range 准备复用原准备 Job owner。bind_table_write_output 绑定完整末端写出合同并重新验证 native Job 的定义，不改变实际 Stage provenance。NetworkCoordinator 接收完整 QueryExecutionDefinition，native 表 action 与查询结果 action 分开完成；协议与事务归属均不变，详见[表 action 合同](../design/managed-tables.md#与前端计算的交接)。

`query_write_preparation` 聚焦夹具覆盖取消先于授权/校验、授权异常身份保留、复制回执 callable 后授权状态独立、DDL 解析与元信息可用性检查顺序；不发 RPC、不创建事务或实际编译，不能替代受管/旧自有写入及真实租约释放验证。本次未配置、编译或运行测试。

本轮生命周期核查沿原实现读取：MetadataReadScope 的 finish 只记录结束意图，实际释放要求本地 drained 和全部 Worker 关闭证明，Catalog 客户端执行原 read commit/cancel；Manager.stop 停止轮询并保留未完成日志，不把停止等同于远端已释放。Result action observer 经原 publication fence 结算实际 Outcome，保留原错误身份；失败无法表示时不制造成功或第二份终态。这里是限定源码核查，不是完整并发/恢复认证；本轮不修改这些状态机或对象持有/销毁顺序，已知 FullOuter/Expand 运行问题仍沿原证据记录。

跨顶层模块的生产代码不得包含其他模块 `src/` 下的私有头；模块边界检查覆盖这一约束。跨模块确实共用的能力由其 owner 的 `include/lemo/...` 契约提供，测试访问私有实现仍按原夹具范围保留。foundation 的持久元信息、运行日志和会话工具，以及 storage 的 HDFS backend 是既有共享能力，不在调用方复制实现。

纯值合同与网络适配分开构建：`lemo_query_protocol` 只实现 read context/write result，`lemo_query_result_wire` 实现结果 protobuf 适配；`lemo_query_plan` 拥有 bound query/statement，`lemo_query_plan_wire` 实现 Query protobuf 适配。纯模型不链接 gRPC 或 transport；网络调用方显式组合 wire target。adapter 公开头保留原 wire 命名和转换行为，未改变协议。transport 的 `detail/` 头仅供已有 RPC adapter 协作，仍属于基础传输实现支持，不是业务模型接口。

Worker 的资源配置契约归 `executor/resources.hpp`，`worker.hpp` 只声明执行器类型，不再通过资源配置带入 DuckDB 执行器定义；真正执行任务的调用方显式包含执行器头。固定来源解析的公开契约不再引入完整 CompiledQuery 或 native planner options。

`cli/metadata_maintenance.hpp` / `metadata_maintenance.cpp` 的 `MetadataMaintenanceService` 拥有原自动 rewrite 协调流程，独立 target `lemo_metadata_maintenance` 组合 query service 与 catalog handoff。application 只配置、创建和销毁服务。原线程退出顺序、`auto-rewrite.pending` 日志、操作身份、限速、提交/恢复及 read-drain 判断保持；catalog 仍拥有表提交，query 仍拥有维护查询状态，未新增状态权威。实现藏在 Pimpl 中，产品启动文件不再编译该恢复流程。

上一轮兼容结构调整已有主程序、PG 前端和独立 metadata 服务构建通过的记录；限定运行验证仍有两项未通过，见[实际证据及待恢复入口](../testing/README.md#module-decoupling-20261127)，不宣称运行验收通过。query/cluster 已有 SchedulingHooks/SchedulerBackend 接缝继续保留；成员容量、Attempt 选择和取消恢复不为解耦增加第二套实现。进一步剥离这些状态需要完整失败路径依据，不能仅凭库依赖认定职责冲突。


### 共享编译契约与静态物理编译

`modules/query/compilation` 拥有进程内窄契约：`adaptive_plan.hpp` 是静态模板及读取许可，`adaptive_revision.hpp` 是修订描述，`adaptive_observer.hpp` 是观察者接口，另有 options/diagnostics、execution_regions、table_output 和编译入口声明。修订中的 `Materialization` 与 `NativeJobCompilation` 保留不完整类型引用；静态模板只保存原编码闭包和不透明 observer 工厂，不包含观察者完整接口。这些不是新的 wire 协议或通用值序列化层。

`modules/query/lowering/physical` 的 `lemo_physical_compilation` 独立拥有 prepare、RDD/Stage 展开、片段/Region 构造、table output 及 AQE 编译模板登记。私有编译记录和两组原物理合同夹具一并迁入该目录；实现正文只迁移及调整 include，读取许可校验原样移到 `lemo_compilation_contracts`，供编译与运行时共同消费。静态编译通过 plan 仍使用既有 DuckDB 类型库和 storage_base，不宣称脱离所有引擎类型或存储基础依赖。

原混合目标 `lemo_master_planning` 已移除；其实现分属 `lemo_adaptive_contracts`、`lemo_stage_statistics` 和 `lemo_native_adaptive_planning`。Master 不依赖静态物理编译库，公开接口也不传播候选/统计实现库。旧 `master/planning.hpp`、adaptive_planning、materialization、stage_statistics、plan_comparison 及编译兼容头继续转发原声明；调用方按实际使用显式链接新目标。`CompiledQuery` 仍是原执行交接对象，`AdaptivePlanState`、`MaterializationState`、`OutputTracker`、验证凭证签发与 Coordinator 的取消/失败/安装/释放顺序均留在运行时。

`physical_compilation_api` 只链接静态编译，消费各入口符号并检查不暴露运行时完整类型；`compilation_contracts_api` 只链接共享契约，检查修订复制性质及强制校验符号。原 `native_physical_contract` 夹具也只链接静态编译。CMake 实际链接闭包与源码 include 闭包门禁禁止重新引入 Master/Worker/执行器等实现依赖。这些夹具和门禁已登记，本轮仅做源码与独立静态审查，尚未配置、编译、链接或运行。

### AQE 事实、统计、候选与运行控制

`query/adaptive/contracts` 拥有 `StageStatistics`、`Materialization`、`MaterializedBlocks`、`EmptyShuffleBuckets` 和原 `ValidatedAdaptivePlan` 的窄声明。物化快照继续共享原选中 manifest；空桶写权限只给原 OutputTracker，凭证构造仍只 friend AdaptivePlanState / MaterializationState。窄声明可被读取不等于允许签发或安装；generation、ready 缓存、失效和版本演进均留在 Master，未新增状态或输出权威。`Materialization` 保留原值结构，生产交接继续使用 `shared_ptr<const Materialization>`；没有为了拆分强制重造不可变对象或复制输出。

`query/adaptive/statistics` 独立完成原校验/汇总。`query/adaptive/native` 的 `coalesce_sizing.cpp`、`shuffle_reads.cpp`、`selection.cpp`、`physical_candidates.cpp` 分别承接原 Dataset 的数值计算、读取域变换/重放、选择及物理候选。规则正文、拒绝/异常身份、顺序、容量和快照构造保持原实现。原 `query/execution/adaptive` 的 Spark 规则及工具不迁移、不合并；integration 继续把 source 的选择降成 EP，native 算法不包含 SparkPlan/RDD 或 Master 实现。

Coordinator 继续在 `source_controls_replanning` 分支内处理 source 候选，无候选即返回，不落入 native 策略。Worker 准入、原计划/来源 generation 的前后复核、PreparedRevision、未启动域安装及 source 采用回执仍归原 runtime/integration。此轮不新增策略、代价模型、执行阶段、协议、线程或恢复语义。

边界依据为固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 MapOutputStatistics、QueryStageExec、CoalesceShufflePartitions、ShufflePartitionsUtil 与 AdaptiveSparkPlanExec：参考统计值、规则/数值工具、事件发布及计划采用的分工，不复制 JVM Future/线程或 Scala 目录。Spark 的大小统计可能为近似值；本项目保留 query/plan/Attempt/generation、原完整输出及空桶证明，不能用大小数组替代有效性依据。实读 AdaptiveQueryExecSuite 中空 Stage 保留一个读取分区、不能 coalesce 时保留原计划、物化失败/取消相关片段；未运行上游套件，未审全部恢复行为。完整来源及现有差异见 [AQE owner](spark-aqe.md)。

`adaptive_statistics_api` 只链接统计库；`native_adaptive_api` 只链接 native 候选库并保留原 sizing 边界样例。两者检查符号消费及运行时类型隔离；原 stage_statistics/dataset/typed_execution/shared_shuffle 继续检查实际 runtime 交接；受影响的物理 pipeline 辅助夹具同步修正旧私有头路径，不把这些集成夹具改成伪造凭证。include 闭包与 CMake 实际/公开依赖门禁禁止事实、统计和候选重新获得 Master、Worker、执行器或 Spark 执行对象依赖。本轮只做静态审查，未配置、编译、链接、运行测试或执行项目门禁；不宣称 AQE 能力或性能提升。

### 共享执行交接与读写适配

`modules/query/api/execution` 的 `lemo_query_execution_contracts` 是进程内交接声明目标：`compiled_query.hpp` 拥有原 CompiledQuery / QueryExecutionDefinition、结果动作接口和子查询准备凭证；`execution_lifecycle.hpp` 拥有原生命周期回调；`native_job.hpp` 拥有编译 Stage/Job 描述、原 observer 工厂与 publication/partition receipt；`query_result.hpp` 拥有本地/远程结果描述；`write_execution.hpp` 拥有原 TableAttemptObserver / PreparedClusterWrite；`query_error.hpp` 保留原异常身份。字段顺序、类型、继承、工厂、私有凭证签发和移动交接正文保持原实现，不将带工厂/回调的进程内描述称为纯 wire 值。

`NetworkCoordinator`、`NativeJobExecution`、`ClusterQueryService` 和 OptionalPreparation 状态仍由 runtime/master 拥有。准备接口直接使用 `PreparationClock` / `PreparationTime`（原 steady_clock / time_point），期限状态继续用同一类型；runtime_filter 只消费窄接口，不再导入期限状态或 Master 头。旧 compiled_query/execution_preparation 头保留转发，旧 native_job/coordinator/query_service 头导入新声明并保留原运行类。普通编译、公开结果、读取/写入准备不再公开传播 `lemo_master_headers`；实际执行的源码继续显式消费 Master 实现。

原 `lemo_query_data_adapter` 已移除。`query/integration/src/read` 的 fixed_sources / metadata_read_scope 归 `lemo_query_read_adapter`，服务固定来源与原读取租约生命周期；`src/write/metadata_execution.cpp` 归 `lemo_query_write_adapter`，拥有原写目标准备、持久交接和恢复调用。读取适配不链接写入适配或完整原生规划库；写入适配不反向链接读取适配。读取实际需要的表扫描、storage/engine IO 和 DuckDB 类型依赖继续保留，不宣称整个读取库无引擎依赖。写入准备和 maintenance 按实际职责组合两者，普通读取准备只消费读取适配；Catalog/TM 的提交权威和 query 的取消/派发权威不转移。

源码迁移只改变 include 与构建归属，原 read journal、pin、drain、锁、未知提交重试、错误映射和补偿顺序不变。`query_handoff_api` 只依赖交接声明目标，核对字段可用、时钟类型、凭证私有构造及运行类不完整；`read_adapter_api` / `write_adapter_api` 分别只链接对应入口并消费原函数符号，检查读写依赖隔离。原行为/租约夹具继续保留，不用 API 结构检查代替真实释放验证。本轮尚未配置、编译、链接、运行测试或执行项目门禁；仅完成源码与静态审查。

### 普通与 source AQE observer 的实现边界

原单文件 observer 已拆入 `query/integration/src/aqe_observer`。`internal.hpp` 仅供该目录内部使用，保存原 Submission、Factory、Generation/Runtime 和 native qualification 定义；`common.cpp` 编译原完整物化认证、溢出检查与零 map/普通 map 统计转换。它们不是另一份 OutputTracker，也不替换原选中 Attempt/generation 或有效性证据。

`observer.cpp` 拥有原 ObserverState、普通 factory/owner observer、每次执行的外部 envelope；`source_observer.cpp` 在同一编译单元保留原 registry State、版本/绑定安装和 SourceObserverEnvelope/SourceOwnerObserver。保留同一 TU 是为了沿用原 private friend、同一 owner 的访问和关闭顺序，没有为拆文件新增公共状态访问口。原 private 类/字段、Root/Member/weak witness、claim、重入围栏、失败传播及 close/析构正文保持原实现；共享类仍是同一个类型，不按路径复制状态。

`task_plan.cpp` 独立实现原 `native_adaptive_task_plan`，声明归 `cli/native_aqe_task_plan.hpp`，旧 native_adaptive_spark_plan.hpp 兼容包含它。该函数仅规范化原 source Stage/read 外壳，不选择候选、派发、安装或更换计算。普通/source observer 不再链接整图 graph/lowering；普通与 source 实现互不依赖，只消费共同认证和既有读取适配。source controller、候选重放和 Result 组装显式链接自己的 source observer/规范化入口，lowering 继续注入原普通 observer 工厂。

`ordinary_observer_api`、`source_observer_api`、`aqe_task_plan_api` 分别只链接对应入口并消费原符号，CMake 实际闭包约束防止重新依赖对侧 observer、graph/lowering/replanning 或 Master。源码门禁拒绝普通/共享 observer 间接包含 source controller 头，并禁止其他生产文件导入 private internal.hpp。原 typed_execution 与 native_aqe_rdd_execution 仍保留两种真实行为及失败/释放夹具，新增夹具只证明预期的头/链接边界，不替代运行证据。本轮未配置、编译、链接、运行测试或执行项目门禁；源码迁移不增加 AQE 能力、线程、调度状态或性能承诺。

## 服务、运行管理与协议源码

| 原入口 | 当前实现归属 | 边界 |
|---|---|---|
| services/catalog | modules/catalog/service | 独立 C++23 服务入口、工具链与依赖包；不与 C++17 执行库合并对象 |
| services/hudi | modules/catalog/adapters/hudi | 原 Hudi metadata/commit/recovery 适配；oracle 归 catalog/tests/oracle |
| services/frontend | modules/frontend/postgres/service | 复用正式源码的独立 frontend 构建入口 |
| tools/console | modules/application/console | 产品 Console、静态资源和诊断展示 |
| pg_frontend / start_role / deploy_cluster / parameter_names | frontend/postgres/runtime、application/runtime、application/deployment | 前端管理和产品角色组装；旧 scripts 命令仅为薄兼容入口 |
| tools/catalog.py | frontend/postgres/runtime/catalog_binding.py + catalog/adapters/python/source_resolution.py | PG 映射资格归 frontend；固定第三方/内部目录解析归 catalog |
| grpc_transport / descriptor proxy | application/runtime/grpc_transport.py + tests/support/rpc_proxy.py | 产品调用与测试故障代理分开；发布包不包含测试代理 |

发布包保持与仓库相同的模块相对布局，同时保留正式命令兼容入口。开发准备与测试仍只从 scripts/prepare_dev.py、scripts/run_tests.py 进入，构建、依赖材料、通用验证工具不迁入产品模块。

原两份 protobuf schema 的源定义按 foundation/query/cluster/catalog/application 归属拆为 `.proto.inc`，唯一组装顺序归 `cmake/protocol_sources.json`。`scripts/assemble_protocols.py` 只按顺序连接原始文本，生成 build 内的 values.proto / transport.proto 后交固定 protoc；包名、服务名、方法、字段号、声明顺序和生成接口保持。现有 Cluster 同时承载 query/member RPC，因此服务定义归 application 的组合契约，消息分别归各 owner；本次不新增或拆分网络服务。生成文件不回写源码目录。

## 查询执行源码导航

| 交接 | 源码入口 |
|---|---|
| PG 绑定与执行 | [plan_adapter.c](../../modules/frontend/postgres/src/pg/plan_adapter.c) 适配绑定后的计划，[runtime.c](../../modules/frontend/postgres/src/pg/runtime.c) 管理执行句柄，[pg_gateway.cpp](../../modules/frontend/postgres/src/pg_gateway.cpp) 的 `Session::refresh/execute` 刷新固定读取上下文并提交查询 |
| 来源解析与物理规划 | [cluster.cpp](../../modules/application/src/cluster.cpp) 组装配置及查询协作者，[query_preparation.cpp](../../modules/query/integration/src/query_preparation.cpp) 的 `FixedQuerySources/ScopedQueryCompiler` 固定来源并交接编译读取租约，[sql_execution.cpp](../../modules/query/integration/src/sql_execution.cpp) 固定来源，[query_planning.cpp](../../modules/query/integration/src/query_planning.cpp) 的 `compile_native_query` 组织 LP→PP→物理准备→RDD/Stage 和编译附件，[physical_rdd.cpp](../../modules/query/lowering/physical/src/physical_rdd.cpp) 的 `lower_physical_partitions` 落实物理分区。实例归属见[共享规划实例](planning-kernel.md#master-共享规划实例) |
| 计划校验与比较 | [typed_execution.cpp](../../modules/query/plan/src/typed_execution.cpp) 维护不可变校验记录和依赖失效传播，[plan_codec.cpp](../../modules/query/plan/src/plan_codec.cpp) 构造快照。[plan/comparison.hpp](../../modules/query/plan/include/lemo/plan/comparison.hpp) 比较执行定义，[master/plan_comparison.hpp](../../modules/query/runtime/master/include/lemo/master/plan_comparison.hpp) 补充 AQE 版本身份 |
| 查询接纳与终态 | [query_service.cpp](../../modules/query/runtime/master/src/query/query_service.cpp) 管理提交、执行、取消和释放 |
| 调度、资源与 AQE | [dag_scheduler.cpp](../../modules/query/runtime/master/src/query/dag_scheduler.cpp) 推进 Stage，[task_scheduler.cpp](../../modules/query/runtime/master/src/scheduling/task_scheduler.cpp) 推进跨查询调度，[task_set_manager.cpp](../../modules/query/runtime/master/src/scheduling/task_set_manager.cpp) 验收并选择 Attempt，[registry.cpp](../../modules/cluster/membership/src/registry.cpp) 管理资源预留，[coordinator.cpp](../../modules/query/runtime/master/src/query/coordinator.cpp) 核验并安装 AQE 修订 |
| Worker 任务与资源退出 | [task_runtime.cpp](../../modules/cluster/worker/src/task_runtime.cpp) 管理接纳与 Attempt 状态，[worker.cpp](../../modules/cluster/worker/src/worker.cpp) 打开任务连接，[task_execution.cpp](../../modules/cluster/worker/src/task_execution.cpp) 验收本地输出，[server.cpp](../../modules/cluster/worker/src/server.cpp) 发布 artifact，[staging_cleanup.hpp](../../modules/cluster/worker/src/staging_cleanup.hpp) 处理文件删除与额度归还 |
| Shuffle 交接 | [output_tracker.cpp](../../modules/query/runtime/master/src/query/output_tracker.cpp) 登记有效输出，[shuffle_manager.cpp](../../modules/query/runtime/master/src/query/shuffle_manager.cpp) 解析布局，[shuffle_io.cpp](../../modules/cluster/worker/src/shuffle_io.cpp) 管理读取及暂存许可 |
| 类型与原生批次 | [schema.cpp](../../modules/foundation/common/src/schema.cpp) 校验公共 Schema，[native_plan.cpp](../../modules/engine/executor/src/native_plan.cpp) 提交原生片段，[result_stream.cpp](../../modules/engine/executor/src/result_stream.cpp) 适配结果读取，[output_writer.cpp](../../modules/engine/executor/src/output_writer.cpp) 适配批次写出 |
| 结果消费 | [result_store.cpp](../../modules/cluster/worker/src/result_store.cpp) 管理结果文件及租约，[cursor.cpp](../../modules/query/result/src/cursor.cpp) 的 `fetch_batch_shared/close` 管理批次重放和读者退出 |
| 写入准备、DDL 与回执 | [query_write_preparation.cpp](../../modules/query/integration/src/query_write_preparation.cpp) 的 QueryWritePreparer/QuerySchemaControl/QueryWriteReceiptLookup 协调编译与表提交交接；[metadata_execution.cpp](../../modules/query/integration/src/write/metadata_execution.cpp) 维护受管写入持久交接，实际表提交仍归 Catalog |
| 自有内部表提交 | [internal.cpp](../../modules/catalog/transaction/src/internal.cpp) 的 `seal/commit/status` 处理持久操作，[catalog.cpp](../../modules/catalog/metastore/src/catalog.cpp) 维护条件提交与回执 |

<a id="跨模块主链路核对"></a>

2026-10-30 的主链路和生命周期静态核查以源码 `f710057aa22a` 为基线。原记录可用 `git show bb3b2600:docs/reference/modules.md` 查看，证据范围为源码与测试断言阅读。

基础目标 `lemo_configuration`、`lemo_rdd`、`lemo_sql_configuration`、`lemo_planning_owner`、`lemo_planning_heap`、`lemo_catalyst` 的同一份源码与链接定义归 `cmake/Foundations.cmake`；完整构建和 runner 的基础测试配置共用，后者不加载 frontend/引擎配置，具体选择归 [runner](../testing/runner.md)。这只是构建配置隔离，运行时职责不变。

`duckdb/planning_connection.hpp` 声明 Connection 所有权封装及编译私有取消作用域；作用域只保留原生中断订阅，attachment 弱引用取消检查，不增加状态权威或模块依赖。构造与取值检查归 `lemo_duckdb_types` 的 `modules/engine/duckdb/src/planning_connection.cpp`；Connection 完整类型留在实现。`NativeLocalRelationData` 保留原 Pimpl，公开头只消费原生 LogicalType 和前置声明。`execution/query_execution_errors.hpp` 拥有原 UnsupportedQueryExecutionPath 类型及其原生异常资格，QueryExecution 保留包含兼容，Planner backend 可直接消费窄头；异常身份、消息和捕获语义不变。

## 共享原生片段与完整规划的构建边界

`modules/query/native_planning/src/` 按现有目标组织实现。完整查询规划在 `query/`，Catalyst 绑定与入口分别在 `catalyst_binding/` 和 `catalyst_ingress/`，聚合状态绑定和固定来源分别在 `state_binding/` 和 `fixed_source/`。固定来源的内部实现契约仍位于 `shared/fixed_source.hpp`；完整规划和片段层共用的行域、窗口边界及运行时函数声明归 `query/native_fragment/include/lemo/native_planning/detail/`，使用方显式包含 owner 的头。公共头继续使用 `lemo/native_planning/...`。 闭合区域的标量子查询证明和聚合证明分别位于 `query/physical_closed_scalar.cpp` 和 `query/physical_closed_aggregate.cpp`，区域装配仍由 `query/physical_closed.cpp` 负责。任务文件输入的 Parquet 绑定、范围校验和私有载体读取位于 `modules/query/native_fragment/src/task_file_inputs.cpp`，任务图恢复由同目录 `task.cpp` 负责。 片段来源注册与扫描回调、片段准入校验、计划复制与重绑定分别位于 `fragment_sources.cpp`、`fragment_admission.cpp`、`fragment_plan_copy.cpp`。 原生查询的固定来源注册和投影归 `query/query_sources.cpp`，分区覆盖字面量绑定和编码归 `query/query_partition_values.cpp`，DISTINCT 聚合准入归 `catalyst_binding/catalyst_distinct_qualification.cpp`，Catalyst 类型转换证明归 `catalyst_binding/catalyst_cast_proofs.cpp`，COUNT 分组集转换归 `catalyst_ingress/catalyst_grouping_sets.cpp`。 Catalyst 接入的共享构造状态由私有 `catalyst_query_builder.hpp` 持有。普通 SELECT 与集合查询共用的查询块装配、输出对齐、排序和分页归 `catalyst_query_blocks.cpp`；来源输入、窗口聚合槽位及标量表达式转换分别归对应实现。 分区执行与片段请求的校验分别在 `query/physical_partition_validation.cpp` 和 `query/physical_session_fragment_checks.cpp`；窗口排名与 NTILE、有界窗口、累计聚合状态分别由 `physical_session_window_rank.cpp`、`physical_session_window_bounded.cpp`、`physical_session_window_state.cpp` 实现。

`lemo_native_fragment` 的共享公开头归 query/native_fragment，完整查询与 Catalyst 接入头归 query/native_planning；共享实现和私有头统一位于 query/native_fragment/src，由同一独立目标唯一编译；对应共享库测试位于 query/native_fragment/tests。共享头经 lemo_native_fragment_headers 导出；完整规划头经 lemo_native_planning_headers 组合共享头，不能反向导出给 Worker。该共享库拥有两条规划路径共用的原生片段编译/恢复、Task 封装与文件输入适配、状态/分布事实、Range/Offset/Rank 适配及引擎实例初始化。它公开依赖既有 `lemo_plan` 与 `lemo_duckdb_semantics`，不依赖完整规划桥、Spark Task、Catalyst 或入口实现。`lemo_spark_task` 消费该共享库；`lemo_duckdb_planning` 单向消费它，继续拥有完整查询绑定、分析、NativePlanningSession、物理区域构造、物理过滤证明和原生 AQE/Exchange 复用。持有 Catalyst 受管图引用的 `aggregate_state_binding.cpp` 单独归 `lemo_native_state_binding`，公开依赖 `lemo_catalyst_duckdb` 与 `lemo_native_fragment`；Spark Task 和完整规划侧共用该上层证书适配，纯原生共享层不反向依赖它。入口仍可组装两条规划路径，完整产品不会因拆库而省掉其实际需要的实现。

纯 DuckDB NthValue/LastValue/Lead/Lag 内核身份校验归 engine 的 `duckdb/semantic.hpp` 与 `semantic.cpp`。Catalyst 绑定和 Worker 片段准入调用同一份引擎校验；共享片段层不包含 Catalyst 窗口绑定头，不重复实现内核身份规则。

共享 `fragment_compilation.hpp` 不声明全局查询规划；该声明归 `query_binding.hpp`，实现归 `query_binding.cpp`，沿用共享片段的同一版本和图校验。旧 `fragment.hpp` 保留兼容包含。共享 Runtime 的函数注册与私有绑定回调归 `runtime_functions.cpp`，不再从 query.cpp 取得初始化实现；原 Hash/比较事实归 `hash_contract.cpp`，不再从完整物理 builder 取得实现。函数名、校验顺序、格式字节、实例配置及状态所有权保持原合同。

CMake 检查纯原生共享层、证书适配与 Spark Task 都不能反向链接完整规划库。`native_fragment_shared` 仅链接共享库，覆盖实际引擎初始化/注册、原有参数拒绝、Hash 合同和 Task 位置 Schema，并直接引用三个窗口校验符号以约束其独立链接；其注册不代表已运行。本次结构调整尚待统一编译、运行验证与独立审查，未宣称编译耗时改善。目录、构建库、类职责三者分别核对，不能以拆文件代替依赖隔离。

## 原生规划大文件的职责拆分

同一构建库内按职责分开实现，保持原运行入口和状态所有者：

| 原入口 | 分出的实现职责 | 状态归属 |
|---|---|---|
| `native_planning/physical.cpp` | Session 的区域与列身份、规范化、键准备、物理节点构造、关系改写、Offset/Generator/全局 Window、片段编码与校验 | 同一个 `NativePlanningSession::Impl`；私有 `physical_session_internal.hpp` 保留原字段及顺序，方法体在 `physical_session_*.cpp`，原类内 `.inc` 已移出 |
| `native_planning/fragment.cpp` | 图资格、列血缘、分区证明、Expand/WindowLimit/Offset/Rank、序列化与恢复 | 源函数注册状态仍只归原回调实现；`fragment_internal.hpp` 只共享本库私有声明与原载荷记录 |
| `native_planning/task.cpp` | Task 信封编译、MapJoin 扫描过滤、区域计划恢复 | 原输入绑定、缓存与注册 owner；不新增 Task 协议或恢复阶段 |
| `spark_task/native_rdd_planning_compile.cpp` | 输入与窄链编译、Limit、Window、辅助校验与封存 | 原 PlanningRDD、编译 Session 及输出布局 |
| `integration/src/native_rdd_execution.cpp`、`src/rdd_graph/*` | 输入分析、计算描述、读取域绑定与附件组装 | 原入口保留作用域及顺序；region/encode 实现继续归 `lemo_native_rdd_regions`，私有编码记录只读传给适配函数 |

直接使用的实现类型由对应 `.cpp` 包含；公共头只在合法的指针/引用声明处前置声明。行内模板、按值成员及实际需要完整类型的原生合同保留定义。拆出的 `.cpp` 均显式登记到职责对应的 CMake 目标。RDD 图编译入口、输入分析、计算描述、读取域绑定及最终附件组装已分工；计算描述仍保留原单次遍历和局部回调，不按行数继续切分算子分支。以上为候选源码组织，尚未完成最终编译、链接、运行或耗时对照，不能据文件大小宣称收益。

## NativeRead Session 的编译单元

`modules/query/integration/src/native_read_session.cpp` 负责原 Session 组合、激活和协作者交接；Planner backend 的原生 key/aggregate 准入与构造实现位于 `modules/query/integration/src/native_read_planner_backend.cpp`，经同目录私有头的工厂调用。两者仍归 `lemo_spark_read_application`，复用原 owner、GC 字段和构造顺序，不新增规划阶段或公开接口；按职责分开 include 与模板实例化，避免 Session 组合文件直接包含只为 backend 使用的原生编译器及聚合实现头。编译收益需在相同制品和构建条件下测量。

## Spark批扫描接缝

Catalyst connector/read角色及DataSourceV2ScanRelation沿现有lemo_catalyst_analysis拥有，纯描述构造不调用 provider readSchema；既有 native read/BatchScan 边界继续消费原 validate_scan_output，无新增模块依赖或 PP 能力；V2ScanRelationPushDown、DataSourceV2Strategy、BatchScanExec归lemo_spark_execution。NativeQueryTable的ReadBuilder由entry注入固定BoundRelation语义，不让execution反向依赖native。lemo_spark_task/scan同时消费物理边界和既有native metadata代理；其对lemo_native_fragment共享库的依赖只复用源注册/绑定与原Task信封，不能授权调用旧全局关系规划器。分片策略、运行图、Attempt/输出选择和Worker文件输入仍归原owner；当前实现/未接边界归[SparkPlan参考](spark-plan.md#v2-batch-scan)。

`execution/joins/native_broadcast_join.hpp` 归现有 Spark execution 模块，只拥有 BHJ/BNLJ 共用的准入和逻辑侧索引值；QE、Spark Task 和 CLI 沿已有 execution 依赖读取。它不拥有 RDD 数据、Task 协议或广播物化状态。当前行为及固定源码依据归 [广播 Join 合同](spark-plan.md#native-broadcast-join-rdd)。

## 规划寿命基础模块

`lemo_planning_owner` 单独拥有 foundation/planning_memory/owner 下的 `execution/planning_owner_executor.hpp` 与对应实现，仅依赖标准库与 Threads；`lemo_spark_execution` 链接该基础库，保留原调用入口。该模块不依赖 Catalyst、RDD 或执行算子，公共 include 的旧命名空间不改变基础设施归属。

`lemo_planning_heap` 的头与实现，以及独立通用 `execution/planning_member_view.hpp`，按精确文件归 `planning_heap`，仅允许依赖 `lemo_planning_owner` 及外部 standalone cppgc。它不通过 `lemo_spark_execution` 获得 owner，避免未来 Catalyst 树消费 heap 后形成反向库环。`lemo_spark_read_application` 公开链接该宿主：NativeRead 编译及其 AQE observer 共用同一 Control，observer 仅拿无关闭权的 dispatcher/native lease；宿主不反向依赖 entry 或 Catalyst。collector 配方、独立包与 ABI 的准备入口见[runner](../testing/runner.md)；该依赖与宿主接入不证明 TreeNode/LP/PP 全图迁移完成，具体边界与待验证范围归[规划 owner](spark-aqe.md#planning-owner-executor-decision)。

## 可选执行准备模块

`query/execution_preparation.hpp` 拥有无输出选择权和派发权的准备接口，`master/optional_preparation.hpp` 继续维护不可续期的提交期限。DAG 仍是 Stage 转移所有者；Coordinator 仅派生有界选中域并调用附件。`runtime_filter` 是该接口的独立使用者，依赖只读计划与 query 执行交接契约，不链接 master 执行实现；`optimizer/runtime_filter.cpp` 拥有候选选择，`native_planning/filter_proof.cpp` 拥有原生语义证明，`native_planning/scan_preparation.cpp` 拥有原生键域消费适配，`worker/scan_preparation.cpp` 组合既有缓存/读取预算。默认开启、显式关闭、准入、成本与上游差异统一见[可选扫描准备](../design/distributed-execution.md#可选扫描准备与-runtime-filter)。新增 module 的 include 依赖由 `check_module_boundaries.py` 约束，不放宽原角色的反向依赖。

## 现有角色

| 归属 | 源码及接口 | 当前负责什么 |
|---|---|---|
| frontend | `modules/frontend/postgres/src/`、`modules/frontend/postgres/include/lemo/frontend/` | 常驻 PG 扩展、原生协议/权限/Portal、窄 C ABI、自有计划与异步网关 |
| compute-master：集群 | `modules/cluster/membership/src/`、`cluster/registry.hpp` | Worker 成员、租约、容量与跨查询预留 |
| compute-master：规划 | `modules/query/runtime/master/src/planning/`、`master/planning.hpp` | 入口组合层编译 NativeQuery，master 负责显式 PhysicalPlan 的必要属性准备、固定来源分区域和 Stage/Task 展开；不在 Stage 临时选择 Join/聚合策略；已有 Exchange 的代表引用由物理准备层独立选择并验证 |
| compute-master：调度 | `modules/query/runtime/master/src/scheduling/` | TaskSchedulerImpl 唯一推进宿主、TaskSetManager、SchedulerBackend 与共享 FIFO；无独立查询轮询调度模式 |
| compute-master：查询 | `modules/query/runtime/master/src/query/`、`master/{query_service,coordinator,stage_outputs,materialization,stage_statistics}.hpp` | 常驻查询服务、DAGScheduler 正常阶段推进与事件式依赖恢复、单查询协调与输出失效交接、输出验收与物化、统计与结果交付 |
| compute-master：恢复 | `modules/query/runtime/master/src/recovery/`、`master/adaptive_plan_state.hpp` | 内存 AQE 计划状态；查询取消和表输出交接由 Coordinator 内存终态裁决，持久表提交归 transaction/Catalog |
| compute-worker | `modules/cluster/worker/src/`、`modules/cluster/worker/include/lemo/worker/` | 注册心跳、任务服务、输入准备、固定/共享资源策略、DuckDB 实例与任务连接、输出发布和清理 |
| Catalog | `modules/catalog/metastore/src/`、`modules/catalog/metastore/include/lemo/catalog/` | 当前 SQLite 元信息及条件提交服务，保留已有写入状态和引用记录 |
| 现有事务实现 | `modules/catalog/transaction/src/`、`modules/catalog/transaction/include/lemo/transaction/` | 自有内部表事务、既有 append/overwrite、提交确认、恢复、回收及文件发布；独立 Iceberg 服务见下文 |
| 查询集成 | `modules/query/integration/` | 编译、lowering、AQE 与查询输出/表提交适配 |
| 产品应用 | `modules/application/src/` | 命令、配置、角色组装与管理入口 |

长线 Spark SQL/分布式/AQE 能力在上述 C++ master/worker 中持续迁移，目标计划分层见[标准设计](../design/README.md#plan-evolution)；本页仍只映射现有实现，不把目标优化器、CTE 或通用 AQE 记为已完成，也不引入 JVM Spark/Catalyst/JNI 生产链路。

`scheduler_test` 的子进程宿主只注入异常退出、信号和损坏清单；成功与失败的计算均调用生产任务执行适配。

`modules/query/runtime/master/src/query/result_retention.hpp` 是查询协调层的私有事件准入工具，持有短期请求窗口及续租期限；复用 `worker/client.hpp` 的异步结果租约调用与 transport 取消通知，不增加模块、线程或状态权威。结果选择仍归原 master，上传、未知写入和回收额度仍归 Worker ResultStore。

Shuffle 批量获取仍由 `worker/shuffle_io.cpp` 的原 Executor 准入与计账；`transport/client.hpp` 只提供有界多 key 字节流和逐槽位事实，`transport/server.cpp` 仍拥有 artifact reader/文件工作池。摘要、输入安装及主备策略不下沉到 transport，DAG 的输出选择/失效权威不变，无新模块或线程。

`protocol/task_replay.hpp` 仅描述原canonical元数据字节的分段所有权和精确比较，task.cpp/remote_task.cpp沿同一字段writer输出旧文本或分段凭据；不是计算行值serde。Worker沿私有缓存模板拥有注册/Query内的可选共享字节，TaskRuntime仍拥有接纳回执。见 [精确重放凭据](../design/worker.md#worker-精确重放凭据共享)。

[Worker 私有缓存模板](../../modules/cluster/worker/src/task_definition_cache.hpp) 持有受检的不可变计算定义和 Broadcast 元信息，两类缓存分别计费。protocol 负责指纹及完整请求恢复，[Worker 客户端](../../modules/cluster/worker/src/client.cpp) 的 `TaskDefinitionState` 为 Backend 协调首发等待和驻留提示。缓存与接纳边界见 [Worker 缓存设计](../design/worker.md#worker-definition-cache)和 [Task 协议](protocols/task.md#worker-公共计算定义复用)。

`worker/task_result_metadata.hpp` 是 Worker 私有的有界成功信封构造，复用 protocol 转换和 transport 消息上限；ArtifactLifecycle 保留元数据读者及文件校验。TaskSetManager 的新读取仍在原结果池/额度中执行，Coordinator 做原输出校验，原选择/注册/取消围栏不变，无新模块或线程。

Worker 服务通过 PRIVATE `lemo_rdd` 依赖复用原 TaskContext 监听器/TLS 生命周期；Context 内的 NativeExecutionIdentity 仅含标准库值，由 Worker 从本次规范 TaskIdentity 逐字段投影，rdd 不依赖 protocol、Worker 或 transport。身份域、原取消观察及错误附件边界归[TaskContext 生产贯穿](spark-scheduler.md#worker-task-context-proposal)。

`WorkerNode` 是节点内执行核心，`WorkerServer` 才是完整任务服务。`worker/client.hpp` 是远程调用接口，其构建库不链接 Worker 服务或 DuckDB。master 使用这个客户端，不依赖 Worker 实现。

`modules/application/src/open_table_execution.cpp` 仅提供文件表及 Hudi 管理入口，`modules/catalog/adapters/hudi/` 独立使用 JDK 17/Hudi 1.0.2；固定读准备和 Hudi 原生事务状态仍在 Java 适配器中。历史操作确认、abort 和 `LegacyWriteFence` 写者封口保留。Hudi 的 Spark oracle 仅用于互操作测试。原型边界与运行条件见[使用说明](../guides/tables/open-tables.md)。

生产查询服务直接接收 ExecutionPlan，不传递反馈对象，也不写空的 `optimizer-feedback.txt`；实际选中输出统计仍归 master。测试模型契约见[优化器反馈](optimizer-framework.md#预计与实际反馈关联)。

## 公共基础

`common/cancelled.hpp`独立拥有既有lemo::Cancelled异常身份（类型、继承和消息不变），`common/cancellation.hpp`继续包含该头并拥有取消状态/回调。Catalyst和execution只可引用该异常leaf，以适配Hybrid及QueryExecution NonFatal的中断透传；模块检查器仍拒绝这两层引用完整取消模块，并限制leaf只包含stdexcept。没有新增common运行库依赖或取消状态权威。

统计事实与估算实现的现有模块归属：`common/statistics.hpp` 和 `modules/foundation/common/src/statistics.cpp` 归 `lemo_common`，不依赖引擎/存储/计划；`modules/storage/formats/src/parquet.cpp` 归 `lemo_storage`，拥有格式解码；`modules/query/plan/src/physical_estimates.cpp` 归 `lemo_plan`，拥有现有估算公式，与计划容器分开。查询层经原有兼容 API 消费格式元数据；纯格式值头由 lemo_storage_headers 导出，不链接引擎或存储运行库。详细契约见[统计边界](optimizer-statistics.md#格式统计与估算的扩展边界)。

V2 connector 的可选统计值快照归原 Catalyst connector/read 描述；DataSourceV2Relation/ScanRelation 的统一转换仍在原 `lemo_catalyst_analysis`，只依赖已有 plans/expressions，固定来源 producer 归 `lemo_catalyst_ingress/fixed_scan.cpp`。不让通用 statistics 反向依赖引擎，不新增库/链接依赖或运行时统计权威；见[列统计交接](optimizer-statistics.md#catalyst-v2-source-statistics)。

2026-10-29 新增独立的 `native_planning/` / `lemo_duckdb_planning`，
普通 NativeQuery 编译组合由 `cli/query_planning.hpp/.cpp` 的 `compile_native_query` 提供，属于 `lemo_query_compilation`；统一拥有策略注入、必要物理准备、RDD/Stage 展开、AQE/可选执行准备附件装配及既有编译回退。普通完整编译的调用方包含不引入原生物理对象的 `cli/query_compilation.hpp`，需要分层构造的调用方包含 `cli/query_planning.hpp`（兼容包含完整编译声明）；`cli/sql_execution.hpp/.cpp` 只提供来源解析和入口选项适配，不再转导编译或 master 规划接口。组合层向原生桥接注入独立优化库的 Join 选择回调。`cli/query_planning.hpp/.cpp` 的 `build_native_physical_query` 显式调用 `build_native_logical_query` 取得拥有会话和优化后树的 `NativeLogicalBuild`，再由 `build_native_physical_plan` 消费为 Draft PP，并拥有有限候选的编译及选中对象。底层 LP 便利入口也由组合层适配 `NativeJoinConstruction`，原生 `bind_native_logical_query` 只接收已接线的选择回调及键准备要求，不解释 JoinStrategy 或默认 build 侧。桥接提供 `join_order_statistics()` 的资格与估计事实，`optimizer/join_order.cpp` 拥有原等值边候选、代价公式和严格优胜比较。随后进入 query 静态物理编译的 prepare/RDD/Stage，以回调编码片段。native bridge 只持有原生对象和编码，不调用角色服务。来源绑定只返回 NativeTaskSource。

AQE 编译上下文按三方职责交接：`native_planning/adaptive.cpp` 识别原生 Join/RowLocal 区域资格、映射外部输入键，并返回持有查询局部 session/区域封装的重编码能力；`plan/physical_lowering.hpp::AdaptiveFragmentTemplate` 是不含 DuckDB 对象的编译期回调合同，不编码进 Task。`lowering/physical/src/adaptive_compilation.cpp` 按 Stage、lowering trace 和计算身份匹配唯一 Hash Join 请求，核对原样重编码后才登记模板；CLI 只注入桥接与广播策略回调并组合流水线，不解码或重组原生区域。可选规则关闭、候选不合格和重编码不一致仍保留原计划，运行时物化选择与安装围栏不变。

该职责整理对照 Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `AdaptiveSparkPlanExec.scala::createQueryStages/createNonResultQueryStages` 及 `AdaptiveQueryExecSuite.scala::runAdaptiveAndVerifyResult`、SPARK-30291/47148；保留规划、物化和失败取消的边界，不迁移 JVM Stage 对象或新增 AQE 算法，未执行上游测试。

`native_planning/exchange_reuse.cpp` 在同一原生桥接模块内产生 owned Exchange 等价候选及字段映射；入口层独立开关调用；`optimizer/exchange_reuse.cpp` 经 plan 合同校验后选择代表引用，强制校验归 `plan/physical_reuse.cpp`，Stage 展开沿选中引用裁剪重复独占分支，不增加桥接层到角色库的依赖，见[候选证明](optimizer-framework.md#exchange-复用候选证明)。

分支/兼容输入 coalesce 由 `physical_stages.cpp` 的执行区域结果统一声明读取域、`adaptive/native/src/shuffle_reads.cpp` 形成连续桶修订，Coordinator 按独立开关核验安装，边界见[物理读取修订](../design/planning/adaptive.md#单输入-shuffle-coalesce-的物理读取修订)；扫描分区使用固定范围 provider。独立任务仅保留原生片段/ExecutionPlan 编解码和执行合同。详见[物理计划当前边界](../design/physical-plan.md)。

现行 coalesce 的分区/源身份、选中 Attempt、generation 和 live 安装围栏保持原合同。 单输入与多输入 coalesce 统一处理已声明 shuffle_reads 的原生图；分区字节核对和连续边界构造继续在当前物理读取路径完成。
它依赖 `lemo_plan` 及值协议、基础辅助库，
不依赖角色服务、`lemo_storage` 或 `lemo_executor`。
`native_planning/range.cpp` 持有无状态的原生列批次范围路由适配，供 Worker 的
`DuckDBShuffleWriter::append_range` 在计算输出边界调用；不注册标量函数、不构造桶表达式。
当前采样边界由 `range_sample.cpp` 构造和核验原生采样、加权边界及比较键；`physical_range.cpp` 连接 Partial/Final、广播和路由。原生本地排序及旧 MIN/MAX 协议的兼容证明分别保留。
桥接仍不依赖 executor 或角色服务，Worker 使用已有桥接依赖；不增加反向依赖。
当前范围合同见[顺序与范围辅助](../design/planning/operators.md#364-顺序窗口与范围辅助)，早期实现过程见 [RangeSort 工作项](../work-items/native-range-sort.md)。全局窗口分解由私有 `physical_session_window_aggregate.cpp`、`physical_session_window_coordinates.cpp`、`physical_session_window_frames.cpp` 分别负责聚合/排名、坐标和区间帧构造，固定排名摘要计划与实际树证明归 `rank.cpp`/`fragment_rank.cpp`，同源物化输入上的内部重写辅助归私有 `physical_session_rewrite.cpp`，原生状态 Window 的能力/类型证明归 `fragment.cpp`；均在现有 bridge 中，不改变 DuckDB 内核或模块依赖，见[全局窗口合同](../work-items/native-global-window.md)。

`spark_task/unary.hpp`的`NativeLimitBounds`只归Task适配，绑定与kernel共用原slice规范化；EP的SliceSpec仍归plan/entry，不让Task反向依赖plan或新增计算/分布权威。

`native_planning/row_domains.hpp` 是桥接模块的私有行域构造，保留零列行袋的内部载体；同owner的公开窄接口`native_planning/row_domain_binding.hpp`由`fragment.cpp`复用该构造并颁发同步借用root的native证明，`spark_task`不能相对路径包含私有实现。一次闭合求值标记由 PP 校验和 RDD 展开，不新增 Worker 协议或模块依赖，见[行域合同](../design/planning/compilation.md#零列空输入与一次求值的行域)。
普通 PG/CLI 编译由 `lemo_query_compilation` 统一走 owned Query→原生 LogicalPlan→分布式 PhysicalPlan→RDD→Stage/Task；原生 bridge 不直接决定 Stage 或调用 master。物理节点模板包含同目录的 `physical_*.inc` 私有实现片段，编入同一个 `lemo_duckdb_planning`。物理计划合同与实现边界见[分布式物理计划设计](../design/physical-plan.md)。`state.cpp`、`distribution.cpp` 和 codec 归上述共享片段库，保留原生状态与分布合同检查，不构成另一条规划策略后备。
`task.cpp` 的 `restore_native_task_plan` 仅供规划桥接重建代理输入图，不解析物理来源。原生 payload 的固定 I/O 类型和图归同一桥接库；`state.cpp` 只适配输入输出批次及文件级原生类型签名，不注册计算函数。Task 内私有输入的文件读取源由 `task.cpp` 组装，`worker/fragment_execution.cpp` 在消费 DuckDB 输出后引用标量列或调用无损编码，并向既有 Parquet Writer 传入不透明 footer 元数据；executor/Writer 继续核验公开 wire Schema，不解析状态签名，不增加模块依赖。

格式 5 / Task v11 显式保留状态 codec；不放宽 RowLocal/Single，也不增加调度状态权威。
新普通构建只接受当前 owned scoped Query；历史模板编译分支已退出。query.cpp 保留 scoped Query→DuckDB 查询节点、来源布局和来源签名核对，unsupported 形状在新物理工厂明确拒绝。

`plan/native_analysis.hpp` 与 `modules/query/plan/src/native_analysis.cpp` 归 `lemo_query_plan`，
拥有 metadata-only request/result、analysis-only purpose 校验及独立 codec；
opaque kernel type 和可选 public DataType 都是值，不链接 DuckDB 或角色实现。
`native_planning/semantic.hpp` 仅兼容 include；表达式定义快照/恢复、[原生 lambda 槽位/捕获/索引适配](catalyst-expressions.md#array-transform-native)、局部函数/聚合/转换绑定及[LocalRelation 原生列数据](planning-kernel.md#native-local-relation-data)归独立 lemo_duckdb_semantics，不依赖 Catalyst。早期小型 LP 原型已退役，当前入口见[规划内核](planning-kernel.md#自有-lp-的首条执行链)。
`native_planning/analysis.hpp` / `analysis.cpp` 归 `lemo_duckdb_planning`，
复用内部 `query_internal.hpp` 的来源绑定与 QueryNode builder，只调用原生 Planner 取得类型；
实例内观察器在绑定后移除，不形成 Stage、Worker 调用或执行状态。
`master/query/query_service.cpp` 的 `describe_native` 仅分派到单独注入的 Describe resolver；
CLI 组合层授权/固定来源后调用桥接库，未把 DuckDB 依赖引入 PG/frontend。
`pg_adapter.cpp` 拥有分析模板与结果 C ABI handle，`pg_gateway.cpp` 只做有界异步 RPC。
`pg/resident.c::lemo_pg_describe_native` 在 PG 侧持有请求/异步 RPC/结果生命周期，
`plan_adapter.c::native_prepare_scope` 在含 VALUES、Query19 关系特征或 Query20 SubLinks 的 scope 树中消费结果，自底向上装配 PG
OID/typmod/coercion、派生 Var 与缓存结果签名；不在 frontend 复制通用类型推导。
Query18 分析与生产共用 builder 的 Binder 定型规则，内部 LogicalExpressionGet 跨 Worker
能力用格式14/Task21 隔离，原有调度/输出权威不变。
详细合同见[原生分析协议](protocols/frontend-master.md#共享原生类型分析-v1)和[VALUES 交接](protocols/frontend-master.md#原生-values-与-pg-类型交接)。
Query19/Composition11 的 DISTINCT ON 键及版本校验归 plan，CROSS/comma 和 USING/NATURAL/alias
适配归 frontend；桥接库构造既有 DistinctModifier/JoinRef，Worker 不新增算子/协议。
完整域与普通 HashDistinct 资格保持分离，见[关系语法协议](protocols/frontend-master.md#原生关系语法与-distinct-on)。
Query20/Composition12 的词法 parent、子查询槽和私有外引用值由 plan 编解码/校验，
PG 导出及完整 root/current-scope 观察装配由 frontend 拥有；桥接库构造 SubqueryExpression，
统一交 DuckDB Binder 去关联。实际特殊子查询闭合图由桥接切分器整体降低，格式15/Task22
及 Worker 重验不引入新的 Apply 或相关域执行权威，普通已去关联图保留既有资格。
详见[SubLinks 协议](protocols/frontend-master.md#原生-sublinks-与词法作用域)。
`plan/native_subquery.hpp` 提供无 DuckDB 依赖的直接量化形态判别，owned 校验和桥接 builder 共用；
PG adapter 保留相同单列/单比较/RHS 参数位置门槛，直接形态的构造路线不变。
复杂 owner test 的分阶段 Parsed QueryNode 与隐列由桥接 `query.cpp` 拥有，
只捕获 Column/精确 group/原生 aggregate/GROUPING 并分离 HAVING、window、最终消费；
构造期 RAII 词法 resolver 处理 RHS 外引用，不给 plan/PG 增加另一套运行图或状态权威。
透明分析观察器不改变业务形态，仍由分析实例记录与去除，不形成运行时算子。
Query21/Composition13 的 cell-native VALUES 定型仍由同一桥接 builder 拥有，PG 的
`native_binder_values` 按完整 DAG 中任意 VALUES 选择交接语义（含普通 VALUES/mini-analysis）；
全 NULL 的显式 typed 值归既有 PG 值导出，列共同类型归 Binder。VALUES 列 probe 仅进入独立 analysis 请求，
不增加生产输出或在 frontend 引入通用 common-type 推导，Task22 与运行状态归属不变。
这些实现仍由桥接库拥有，不增加 frontend/基础库到 DuckDB 的反向依赖。
见[聚合记录](../work-items/pg-native-aggregate-gather.md)、
[分组 Hash 记录](../work-items/pg-native-grouped-hash.md)及
[分段聚合记录](../work-items/pg-native-partial-aggregate.md)。
PG 首片范围和证据见[接入记录](frontend.md)。

| 模块 | 构建库 | 边界 |
|---|---|---|
| `catalyst/` | `lemo_catalyst` | 固定 Spark 规划机制的 C++ 移植；当前为[通用树](catalyst-trees.md)和[规则执行/指标/Tracker](catalyst-rules.md)、AliasIdentifier 值对象及 [LazyTry 执行缓存前置](catalyst-trees.md#lazy-try)，依赖基础配置/RDD与规划 heap（standalone cppgc）；Hybrid只额外引用[Cancelled异常身份](../../modules/foundation/common/include/lemo/common/cancelled.hpp)这个纯标准库头，不引入取消源/回调或common运行库；不接触 DuckDB、角色实现或数据传输；尚未接入生产规划 |
| `catalyst/expressions/`、`catalyst/analysis/unresolved_*.hpp` 与 `name_resolution_error.hpp` / `analysis_exception.hpp`及其`analysis_exception.cpp` / `cast_support.hpp`、`catalyst/analysis/alias_resolution.hpp/.cpp` 与 `catalyst/util/attribute_name_parser.hpp` / `pretty_expression.hpp/.cpp` | `lemo_catalyst_expressions` | [表达式、原生常量、身份、别名与名称解析](catalyst-expressions.md)及[Window/frame 描述与绑定事实](catalyst-expressions.md#window-expressions)、与原生类型校验的递归 StructField/TypeAnnotations 规划注释、CreateNamedStruct 与 AliasHelper.trim、[Lambda 基础节点和词法引用](catalyst-expressions.md#lambda-primitives)、[HigherOrderFunction/ArrayTransform 规划机制](catalyst-expressions.md#higher-order-functions)、[AliasResolution/PrettyAttribute/GeneratorOuter/RuntimeReplaceable 及当前 pretty SQL 分支](catalyst-expressions.md#alias-resolution)，依赖通用树和既有 DuckDB 类型库；不执行本地计算、不链接角色实现；仍未接入生产 LP/PP |
| `catalyst/plans/logical/stats_estimation/join_estimation.hpp/.cpp` | `lemo_catalyst_plans` | [JoinEstimation 行数/键统计与 BasicStats 接线](catalyst-logical-plan.md#join-estimation)，消费永久键/唯一性/区间/直方图及统计十进制原语，不决定执行算法或数据移动 |
| `catalyst/plans/logical/stats_estimation/filter_estimation.hpp/.cpp` | `lemo_catalyst_plans` | [FilterEstimation 主估算器与 BasicStats 接线](catalyst-logical-plan.md#filter-estimation)，每次估算独立 overlay、原谓词/范围/直方图机制及共享十进制计数；不负责值计算或统计采集 |
| `catalyst/expressions/map_sort.hpp/.cpp`、`native_planning/catalyst_map.hpp/.cpp` | `lemo_catalyst_expressions` / `lemo_catalyst_duckdb` | [正式Map表达式、冻结原生绑定及顺序语义资格](catalyst-expressions.md#map-sort-native)；native后端只依赖表达式/LP及原生语义层，不依赖optimizer |
| `catalyst/optimizer/insert_map_sort_expression.hpp/.cpp` | `lemo_catalyst_optimizer` | [Map分组/重分区源改写结构](catalyst-rules.md#insert-map-sort)，消费query-owned类型语义与表达式工厂；不实现数据排序，不导入native规划器；原生provider与正式Map表达式见[表达式合同](catalyst-expressions.md#map-sort-native) |
| `catalyst/optimizer/optimize_in.hpp/.cpp` | `lemo_catalyst_optimizer` | [OptimizeIn 原分支与两层裁剪](catalyst-rules.md#optimize-in)，消费永久 In/InSet/ExpressionSet；查询级回调只完成原生绑定，不导入后端规划器或值计算 |
| `catalyst/expressions/in_set.hpp/.cpp` | `lemo_catalyst_expressions` | [InSet 一元节点与原始常量描述集合](catalyst-expressions.md#in-set-native)，复用原生常量身份、共享不可变后备；运行时 IN/collation/hash 仍归 DuckDB，不持有执行索引 |
| `catalyst/expressions/in.hpp/.cpp` | `lemo_catalyst_expressions` | [In 永久描述与原生绑定合同](catalyst-expressions.md#in-native)，精确原生绑定事实及失效检查；实际绑定归既有语义库/编译适配，不引入计算内核或 Gather |
| `catalyst/expressions/ranking_window_functions.hpp/.cpp`；`native_planning/catalyst_ranking_window.hpp/.cpp` | 前者`lemo_catalyst_expressions`，后者`lemo_catalyst_duckdb` | [RowNumber/Rank/DenseRank永久身份与native window出口](catalyst-expressions.md#ranking-window-functions)；原生窗口状态/计算仍由DuckDB拥有，表达式库不依赖连接/执行器；尚未接生产WindowExec/Task |
| `native_planning/catalyst_expression.hpp/.cpp` 、`catalyst_callable.hpp/.cpp` 与 `catalyst_local_relation.hpp/.cpp` | `lemo_catalyst_duckdb` | [永久表达式到 DuckDB 的局部编译](planning-kernel.md#永久表达式的局部原生编译)；依赖永久表达式/规划库与独立语义库，LocalRelationData 通过上层适配交接原生集合，规划库不反向依赖服务；不依赖旧 planner、executor 或角色；当前支持常量/槽位/别名/NULL 检查/Coalesce/If/CaseWhen/GetStructField/GetArrayStructFields/[ArrayTransform 原生闭包](catalyst-expressions.md#array-transform-native)/GetMapValue/GetArrayItem/Cast/EqualTo/EqualNullSafe/LessThan/LessThanOrEqual/GreaterThan/GreaterThanOrEqual/Not/Empty2Null/CreateNamedStruct（具名绑定限制见表达式参考），并提供排序描述的原生键准备、Window/frame 校验与原生分组类型能力检查；[原生 unary callable 定义](catalyst-expressions.md#native-callable)支持独立绑定/跨实例恢复，尚未接入完整 Task |
| `catalyst/plans/` 与 `catalyst/analysis/multi_instance_relation.hpp` / `unresolved_plan.hpp`、`catalyst/expressions/scalar_subquery.hpp`、`catalyst/expressions/lateral_subquery.hpp`、`catalyst/expressions/expr_utils.hpp`及 AliasHelper 的 LP 重载 | `lemo_catalyst_plans` | [QueryPlan 基础](catalyst-query-plan.md)、字段复制辅助与 [正式 LogicalPlan 主类、节点形状、默认访客、Project/别名排序、UnionBase/Union 多子结构及分析/统计/唯一键/约束与 Join 描述组成](catalyst-logical-plan.md)，[Sample/Expand](catalyst-logical-plan.md#sample-expand)、[Unpivot/未解析节点](catalyst-logical-plan.md#unpivot-node)、[Pivot 待降低描述](catalyst-logical-plan.md#pivot-node)、[ObjectProducer/ObjectConsumer/Schema 节点](catalyst-logical-plan.md#object-plans)、[Window](catalyst-logical-plan.md#window-node)及 [Generate](catalyst-logical-plan.md#generate-node)的正式描述及已覆盖访客、[ScalarSubquery/Command 家族及 ExprId/schema/no-dangling 校验辅助](catalyst-logical-plan.md#scalar-integrity)、[CollectMetrics/Lateral 描述](catalyst-logical-plan.md#observation-lateral)、[PlanHelper/UDTF/聚合合法性及完整结构校验链](catalyst-logical-plan.md#optimized-integrity)、[永久 Distribution/Partitioning/ShuffleSpec 属性](catalyst-physical-properties.md)与逻辑树同属该规划库；依赖表达式库及固定 standalone Boost.Multiprecision/Config 头文件（仅规划计数）；不链接旧原生 planner、executor 或角色实现，尚无生产消费者 |
| `rdd/partition.hpp/.cpp`、`rdd/partitioner.hpp/.cpp`、`rdd/range_partitioner.hpp`、`rdd/partition_pruning_rdd.hpp`、`rdd/shuffle_handle.hpp`、`rdd/dependency.hpp`、`rdd/rdd_base.hpp` / `rdd.hpp` / `checkpoint.hpp` 与 `rdd/rdd.cpp`、`rdd/task_context.hpp/.cpp`、`rdd/iterator.hpp` | `lemo_rdd` | [Partition/窄依赖、RDD 元数据、检查点与 TaskContext 生命周期](rdd-core.md)；标准库核心，不依赖 Catalyst、旧图或角色；可中断 lease 迭代器、Partitioner基础/直通/常量与抽象ShuffleHandle及RDD可选描述已接入；ShuffleDependency控制注册及运行角色接口已接入；非缓存/已物化检查点iterator选择及[TaskMetrics结构/default reporter](rdd-core.md#task-metrics)已接；实际指标采集/回传、Task runner、native注册backend、Hash/defaultPartitioner、native cache/块移除后端及通用生产compute/Task接线仍待实现；RangePartitioner与PartitionPruningRDD控制定义已接入，限定来源的构造期Job与Shuffle接线、未运行验证范围见[普通全局Sort](rdd-core.md#native-ordinary-global-sort) |
| `execution/basic_physical_operators.hpp/.cpp`、`execution/sort_exec.hpp/.cpp` | `lemo_spark_execution` | [Project/Filter/Sort 永久物理合同](spark-plan.md#native-unary-operators)，保留别名属性、NULL 推导和局部/全局排序要求；不拥有引擎计算 |
| `spark_task/region.hpp/.cpp` | `lemo_spark_task` | [显式输入边界内的永久 PP→单棵原生 Task 树](spark-plan.md#native-task-region)；组合已支持算子、复用要求校验及索引域，不选择分布或回退旧 Planner |
| `spark_task/unary.hpp/.cpp` | `lemo_spark_task` | [连续原生 Project/Filter/Sort 编译](spark-plan.md#native-unary-operators)及[Limit/Offset](spark-plan.md#limit-offset)，依赖永久物理树和原生标量服务，不计划 Exchange 或增加普通算子数据边界 |
| `catalyst/expressions/default_literal_factory.hpp` | `lemo_catalyst_expressions`（仅头文件） | [原生类型 Literal.default 工厂类型](catalyst-logical-plan.md#join-statistics)，供等值提取及统计/唯一键共同消费，不计算值 |
| `catalyst/plans/logical/stats_estimation/estimation_utils_histogram.cpp` / `catalyst/plans/logical/statistics.hpp` | `lemo_catalyst_plans` | [源直方图区间占比、trim、重叠配对和六字段记录](catalyst-logical-plan.md#histogram-estimation-support)，仅处理规划元数据 |
| `catalyst/plans/logical/stats_estimation/{column_stats_map,value_interval}.hpp/.cpp` | `lemo_catalyst_plans` | [Filter 统计的可变覆盖层、值区间及原生边界转换](catalyst-logical-plan.md#filter-statistics-support)，不是完整 FilterEstimation |
| `catalyst/plans/logical/stats_estimation/union_estimation.hpp/.cpp` | `lemo_catalyst_plans` | [原 Union CBO 字节/行数、位置列统计及原生比较适配](catalyst-logical-plan.md#union-estimation)，不计算 Union 数据 |
| `catalyst/plans/logical/stats_estimation/{project,aggregate}_estimation.hpp/.cpp` | `lemo_catalyst_plans` | [源 Project/Aggregate CBO 估算器](catalyst-logical-plan.md#project-aggregate-estimation)，复用 EstimationUtils 的 alias/rowCount 辅助及原生常量接缝 |
| `catalyst/plans/logical/logical_plan_visitors.cpp` | `lemo_catalyst_plans` | [Join size-only/唯一键](catalyst-logical-plan.md#join-statistics)、[Project/Aggregate/行数边界](catalyst-logical-plan.md#unary-statistics)及 [Sample 比例统计](catalyst-logical-plan.md#sample-statistics)原分派；[Project/Aggregate CBO](catalyst-logical-plan.md#project-aggregate-estimation)已接入，其他未迁估算仍明确拒绝 |
| `execution/join_selection.cpp` / `execution/spark_strategies.hpp` | `lemo_spark_execution` | [JoinSelection 的源 hint/普通/NAAJ 选型与诊断](spark-plan.md#join-selection)，后端资格和配置快照显式传入；默认生产安装未完成 |
| `execution/joins/hashed_relation_broadcast_mode.hpp` | `lemo_spark_execution` | [绑定键与 NULL-aware 广播身份](spark-plan.md#broadcast-hash-join)，不包含 native 哈希状态或广播传输 |
| `execution/joins/broadcast_hash_join_exec.hpp/.cpp` | `lemo_spark_execution` | [BHJ 八字段、分布要求及有界分区展开](spark-plan.md#broadcast-hash-join)，局部计算由 spark_task/DuckDB 承接 |
| `execution/joins/broadcast_nested_loop_join_exec.hpp/.cpp` | `lemo_spark_execution` | [BNLJ 五字段、广播要求与输出属性](spark-plan.md#broadcast-nested-loop)，局部执行资格在 spark_task；全局 build-match 分支未接入 |
| `execution/joins/cartesian_product_exec.hpp/.cpp` | `lemo_spark_execution` | [Cartesian 永久三字段和 Unspecified/Unknown 合同](spark-plan.md#cartesian-product)，不包含 M×N RDD/Stage 输入域或 C++ 计算 |
| `execution/joins/sort_merge_join_exec.hpp/.cpp` | `lemo_spark_execution` | [SMJ 永久字段、双侧排序等价和准备接线](spark-plan.md#concrete-shuffled-joins)，不包含本地 merge join 计算 |
| `execution/joins/shuffled_hash_join_exec.hpp/.cpp` | `lemo_spark_execution` | [SHJ 继承选择、外连接顺序和准备接线](spark-plan.md#concrete-shuffled-joins)，不包含哈希关系或本地 join 计算 |
| `execution/exchange/ensure_requirements.hpp/.cpp` | `lemo_spark_execution` | [普通分布/共同分区/排序准备与用户重分区处理](spark-plan.md#ensure-requirements)，未包含 KeyGrouped/V2、具体 Join 键重排及生产 preparation 接线 |
| `execution/exchange/broadcast_exchange_exec.hpp/.cpp` | `lemo_spark_execution` | [Broadcast mode/child 永久描述与专用 canonicalization](spark-plan.md#ensure-requirements)，不包含广播提交/collect/超时/取消和 payload |
| `execution/exchange/shuffle_exchange_exec.hpp/.cpp` | `lemo_spark_execution` | [ShuffleExchange 四字段/来源身份及表达式合同](spark-plan.md#shuffle-exchange-plan)，不包含 Shuffle 提交/统计/取消或数据执行 |
| `execution/expand_exec.hpp/.cpp` | `lemo_spark_execution` | [Expand 永久投影组/输出/引用及未知分布合同](spark-plan.md#expand-basic-operators)，由 BasicOperators 关系分支消费；不计算行值 |
| `spark_task/join.hpp/.cpp` | `lemo_spark_task` | [SMJ/SHJ 普通 Join 的完整原生树编译](spark-plan.md#native-shuffled-join)及[Existence/Single 资格路径](spark-plan.md#native-existence-single)，含 ON 匹配域和输出排序，不含 Shuffle 或 C++ Join 内核 |
| `spark_task/expand.hpp/.cpp` | `lemo_spark_task` | [原生 list/struct/UNNEST 的 Expand 编译](spark-plan.md#expand-basic-operators)，接入封闭区域及 Task 索引域，不增加数据 codec 或物化 |
| `execution/aggregate/hash_aggregate_exec.hpp/.cpp` | `lemo_spark_execution` | [HashAggregate 九字段、全部属性及冻结原生资格](spark-plan.md#hash-aggregate-exec)，不声明排序、不持有原生上下文或计算状态；资格服务归 lemo_spark_task 适配层 |
| `spark_task/aggregate.hpp/.cpp` | `lemo_spark_task` | [已规划 batch 聚合阶段的原生 Task 树编译](spark-plan.md#native-aggregate-phase)；单向依赖 lemo_spark_execution、lemo_catalyst_duckdb，不反向挂到规划基础、旧 Planner 或角色，不拥有分布/调度/计算 kernel |
| `execution/spark_plan.hpp/.cpp`、`execution/spark_planner.hpp/.cpp` / `spark_strategies.hpp/.cpp`、`execution/alias_aware_output_expression.hpp`、`execution/subquery.hpp`、`execution/exchange/exchange.hpp/.cpp` / `validate_requirements.hpp/.cpp` 与 `execution/joins/base_join_exec.hpp/.cpp` / `shuffled_join.hpp/.cpp` / `hash_join.hpp` | `lemo_spark_execution` | [SparkPlan 永久物理树、准备/执行缓存、逻辑链接、子查询基础、Exchange/复用包装、Join 规划合同、别名属性传播与物理要求校验](spark-plan.md)；单向依赖 lemo_catalyst_plans、lemo_catalyst_optimizer（BuildSide）与 lemo_rdd，不依赖旧 planner/executor/角色；[Aggregation 批处理策略](spark-plan.md#aggregation-strategy)已交接 AggUtils，RDD 元数据已接入，Broadcast/写入仍为前置角色，尚无数据执行或生产消费者 |
| `catalyst/planning/` | `lemo_catalyst_plans` | [GenericStrategy/QueryPlanner](catalyst-query-planner.md) 永久模板及[源码规划模式](catalyst-query-planner.md#planning-patterns)/[等值键提取](catalyst-query-planner.md#extractequijoinkeys等值键与剩余谓词)，单向依赖正式 LP/TreeNode 与单次 Iterator；SparkStrategy/PlanLater/规划公共钩子已消费模板，默认策略与生产消费者尚未接入 |
| `catalyst/expressions/update_fields.hpp/.cpp` / `analysis/unresolved_extract_value.hpp` | `lemo_catalyst_expressions` | [UpdateFields 与字段操作](catalyst-expressions.md#updatefields-and-field-operations) 的元数据改写、真实树孩子、惰性组成与未解析路径描述；原生结构类型绑定/CASE 降低仍由既有 lemo_catalyst_duckdb 拥有 |
| `catalyst/expressions/generators.hpp/.cpp` 及 `expression.hpp::Generator` | `lemo_catalyst_expressions` | [CollectionGenerator/四类生成器/完整元素 schema](catalyst-expressions.md#collection-generators)，仅规划描述；Stack 原生控制绑定归既有 lemo_catalyst_duckdb，无连接或行计算依赖 |
| `catalyst/expressions/complex_type_creator.hpp` / `collection_creators.cpp` / `collection_operations.hpp/.cpp` | `lemo_catalyst_expressions` | [集合构造与 Size](catalyst-expressions.md#collection-constructors-and-size)、[MapKeys/MapValues](catalyst-expressions.md#map-keys-values)、[Concat](catalyst-expressions.md#concat) 的永久节点、原生类型/注解和复制合同；DuckDB 编译归既有 lemo_catalyst_duckdb，描述库不依赖引擎连接或旧 planner |
| `duckdb/semantic.hpp/.cpp::native_aggregate_properties` | `lemo_duckdb_semantics` | [绑定后聚合事实与原生状态恢复边界](planning-kernel.md#native-aggregate-facts)，仅依赖固定 DuckDB；不反向链接 Catalyst 或承担 Hash/分布选择 |
| `catalyst/expressions/apply_function_expression.hpp/.cpp`、`native_callable.hpp` | `lemo_catalyst_expressions` | [ApplyFunctionExpression 与通用标量定义元信息](catalyst-expressions.md#apply-function-expression)，保留 unary callable 特化；不计算函数值 |
| `catalyst/expressions/aggregate/native_aggregate.hpp/.cpp` | `lemo_catalyst_expressions` | [永久原生 AggregateFunction 描述、计算定义和状态列身份](catalyst-expressions.md#native-aggregate-functions)；不计算行或聚合值 |
| `catalyst/expressions/non_sql_expression.hpp` / `objects/assert_not_null.hpp/.cpp` | `lemo_catalyst_expressions` | [NonSQL 诊断与 AssertNotNull](catalyst-expressions.md#assert-not-null) 永久描述、路径与模式；实际 assertion 计算仍待 native lowering |
| `native_planning/catalyst_aggregate.hpp/.cpp` | `lemo_catalyst_duckdb` | [原生 Max/First/Count/Sum typed-slot 绑定及定义恢复](catalyst-expressions.md#native-aggregate-functions)，保留派生键与原生状态类型；仅依赖永久表达式和独立语义服务，不反向依赖全局 planner/角色 |
| `native_planning/aggregate_state_binding.hpp/.cpp` | `lemo_duckdb_planning` | [不可变状态资格](catalyst-expressions.md#native-aggregate-state-binding)：高层组合原Definition身份签发/restore与既有state carrier/codec；新增高层→`lemo_catalyst_duckdb`的单向静态依赖，低层语义库不调用高层state/IO helper，未放宽include guard或新增运行时状态权威 |
| `catalyst/optimizer/rewrite_distinct_aggregates.hpp/.cpp` | `lemo_catalyst_optimizer` | [DISTINCT 多集合/FILTER/全常量的 Expand 与两层 Aggregate 重写](catalyst-rules.md#rewrite-distinct-aggregates)，原生 Max/First/EqualTo 通过绑定接缝提供；不链接执行角色或实现计算 |
| `execution/aggregate/agg_utils.hpp/.cpp` | `lemo_spark_execution` | [AggUtils 批处理两层/四层编排](spark-plan.md#agg-utils-batch)；直接消费永久聚合/物理描述，显式 NodeFactory 只承接后端实现选择，未提供默认本地算法或数据执行 |
| `execution/aggregate/base_aggregate_exec.hpp` / `sort_aggregate_exec.hpp/.cpp` | `lemo_spark_execution` | [聚合公共字段、状态列身份、分布及 Sort 规划合同](spark-plan.md#aggregate-exec)；不链接本地聚合内核，实际 Task backend 尚待接入 |
| `catalyst/expressions/equivalent_expressions.hpp/.cpp` | `lemo_catalyst_expressions` | [等价表达式分组、使用计数与条件交集](catalyst-expressions.md#equivalent-expressions)；上下文 predicate 不增加 RDD/运行时依赖 |
| `catalyst/planning/patterns.hpp/.cpp::PhysicalAggregation` | `lemo_catalyst_plans` | [聚合提取、命名与结果属性改写](catalyst-query-planner.md#physicalaggregation)，消费 EquivalentExpressions 和正式 AggregateExpression；不执行聚合计算 |
| `catalyst/planning/operation_patterns.hpp/.cpp` | `lemo_catalyst_optimizer` | [OperationHelper/PhysicalOperation/ScanOperation](catalyst-query-planner.md#operationhelperphysicaloperation-与-scanoperation) 直接消费 CollapseProject 内联策略、永久 LP/别名/谓词；独立 planning/patterns.hpp/.cpp 仍属 lemo_catalyst_plans，后者不反向依赖 optimizer |
| `catalyst/expressions/list_query.hpp` / `exists.hpp`、`catalyst/plans/logical/list_query.cpp` / `exists.cpp` / `predicate_helper.cpp` | `lemo_catalyst_plans` | [谓词子查询描述](catalyst-logical-plan.md#predicate-subqueries)与[计划感知 Join 谓词门禁](catalyst-expressions.md#join-predicate-eligibility)；通用 trait/声明仍归表达式库，不反向链接计划库 |
| `catalyst/expressions/in_subquery.hpp` / `catalyst/plans/logical/in_subquery.cpp` | `lemo_catalyst_plans` | [InSubquery](catalyst-logical-plan.md#in-subquery) 永久 Unevaluable 描述、nullable/legacy、派生行及 native 类型资格；计算绑定归 lemo_catalyst_duckdb，子查询 Task lowering 未接通 |
| `catalyst/plans/logical/merge_rows.hpp/.cpp`、`attach_distributed_sequence.hpp` | `lemo_catalyst_plans` | [行级操作 Instruction/ROW_ID 与内部序号元信息](catalyst-logical-plan.md#merge-rows)，含查询大小写快照及完整 Product 诊断，不实现 MERGE 或序号执行/缓存 |
| `catalyst/util/schema_utils.hpp/.cpp::restore_original_output_names` | `lemo_catalyst_expressions` | [输出名恢复](catalyst-rules.md#remove-noop-operators)，只依赖永久 NamedExpression，无 LogicalPlan/执行器依赖；其余 SchemaUtils 未迁 |
| `catalyst/optimizer/remove_noop_operators.hpp/.cpp` | `lemo_catalyst_optimizer` | [RemoveNoopOperators](catalyst-rules.md#remove-noop-operators) 保留 source sameOutput、名字恢复与上行模式剪枝；完整默认批次未安装 |
| `catalyst/optimizer/combine_unions.hpp/.cpp` | `lemo_catalyst_optimizer` | [CombineUnions](catalyst-rules.md#combine-unions) 保留栈顺序、去重作用域、标志屏障及共享投影 helper；集合执行后端与完整默认批次未接通 |
| `catalyst/optimizer/prune_filters.hpp/.cpp` | `lemo_catalyst_optimizer` | [PruneFilters](catalyst-rules.md#prune-filters) 保留 literal/constraints 顺序、流式空化保护及原组合批次；完整默认 Optimizer 未安装 |
| `catalyst/optimizer/infer_filters_from_constraints.hpp/.cpp` | `lemo_catalyst_optimizer` | [InferFiltersFromConstraints](catalyst-rules.md#infer-filters-from-constraints) 保留 Filter 差集、Join 方向与新非空推导；完整源简化批次和默认 Optimizer 未安装 |
| `catalyst/optimizer/simplify_binary_comparison.hpp/.cpp` | `lemo_catalyst_optimizer` | [SimplifyBinaryComparison](catalyst-rules.md#simplify-binary-comparison) 保留源自反/Boolean literal 顺序及 Filter 局部非空证明；原生绑定与 eager 错误资格守护 |
| `catalyst/optimizer/boolean_simplification.hpp/.cpp` | `lemo_catalyst_analysis`（共享编译归属） | [BooleanSimplification](catalyst-rules.md#boolean-simplification) 保留三值逻辑、语义公共因子、nullable 吸收及 native 比较取反，消费 expression 库的原 PredicateHelper 平衡构造 |
| `catalyst/optimizer/null_propagation.hpp/.cpp` | `lemo_catalyst_optimizer` | [NullPropagation](catalyst-rules.md#null-propagation) 原模式剪枝/向上表达式改写，可信 native Count 与 Cast 服务、查询配置快照；不拥有计算或子查询执行 |
| `catalyst/optimizer/null_down_propagation.hpp/.cpp` | `lemo_catalyst_optimizer` | [NullDownPropagation](catalyst-rules.md#null-down-propagation) 源 Not/四种比较 NULL 检查下推，消费 native 反向 NULL 事实与异常资格，不拥有类型规则 |
| `catalyst/optimizer/foldable_propagation.hpp/.cpp` | `lemo_catalyst_optimizer` | [FoldablePropagation](catalyst-rules.md#foldable-propagation) 源递归/作用域/外连接 map 隔离；新增单向依赖 `lemo_catalyst_analysis` 调用 CleanupAliases，analysis 仍只依赖 plans，无反向依赖或计算职责 |
| `catalyst/optimizer/simplify_casts.hpp/.cpp` | `lemo_catalyst_optimizer` | [SimplifyCasts](catalyst-rules.md#simplify-casts) 源分支/遍历，消费 identity/数值资格及先检查后重绑定接口；原生 CanOverrideDefaultCast/CastIsInvertible 证明归 compiler，规则不持有转换内核 |
| `catalyst/expressions/string_expressions.hpp/.cpp` / `native_planning/catalyst_case_conversion.hpp/.cpp` | `lemo_catalyst_expressions` / `lemo_catalyst_duckdb` | [Upper/Lower](catalyst-expressions.md#upper-lower) 永久节点与不可变 native provider；绑定/快照/计算交接归 adapter，表达式库不依赖 native planner |
| `catalyst/optimizer/simplify_case_conversion_expressions.hpp/.cpp` | `lemo_catalyst_optimizer` | [大小写转换简化](catalyst-rules.md#simplify-case-conversion) 源四模式/遍历，消费 native 资格；不实现字符映射或 Unicode 表 |
| `native_planning/catalyst_concat.hpp/.cpp` | `lemo_catalyst_duckdb` | [Concat 原生绑定](catalyst-rules.md#combine-concats)、显式类型准备、快照及展平资格；拼接/转换内核归 DuckDB |
| `catalyst/optimizer/combine_concats.hpp/.cpp` | `lemo_catalyst_optimizer` | [CombineConcats](catalyst-rules.md#combine-concats) 源遍历/栈顺序及重绑定合同，不持有引擎连接或数据计算 |
| `catalyst/optimizer/update_fields.hpp/.cpp` | `lemo_catalyst_analysis`；optimizer经PUBLIC依赖复用 | [UpdateFields 两规则](catalyst-rules.md#optimize-update-fields) 的去重/有序链合并及 evalExpr 替换；消费冻结名字模式和 native binder，不持有计算内核 |
| `catalyst/expressions/arithmetic.hpp/.cpp` / `native_planning/catalyst_arithmetic.hpp/.cpp` | `lemo_catalyst_expressions` / `lemo_catalyst_duckdb` | [UnaryMinus/UnaryPositive/Abs](catalyst-expressions.md#unary-arithmetic)、[BinaryArithmetic/Add/Subtract/Multiply](catalyst-expressions.md#binary-arithmetic)及[Divide/IntegralDivide](catalyst-rules.md#division-type-coercion) 永久描述、显式 native 类型准备、不可变函数定义及恢复；所有数值计算归 DuckDB |
| `catalyst/expressions/string_expressions.hpp/.cpp` / `native_planning/catalyst_string_predicate.hpp/.cpp` | `lemo_catalyst_expressions` / `lemo_catalyst_duckdb` | [StringPredicate/Contains/StartsWith/EndsWith](catalyst-expressions.md#string-predicates)，原生字符串输入、collation准备和私有定义恢复；不实现C++字符串搜索内核 |
| `catalyst/expressions/string_expressions.hpp/.cpp` / `native_planning/catalyst_string_unary.hpp/.cpp` | `lemo_catalyst_expressions` / `lemo_catalyst_duckdb` | [Length/BitLength/OctetLength/Ascii/Chr](catalyst-expressions.md#string-unary)，独立源节点、原生输入域/结果与完整Task恢复；C++不实现字符/字节内核 |
| `catalyst/expressions/default_string_producing_expression.hpp` | `lemo_catalyst_expressions` | [DefaultStringProducingExpression](catalyst-expressions.md#bin-hex)，固定 Expression.scala 的字符串结果 trait 与原生默认类型；具体表达式可由原生绑定覆盖结果事实 |
| `catalyst/expressions/math_expressions.hpp/.cpp` / `native_planning/catalyst_math.hpp/.cpp` | `lemo_catalyst_expressions` / `lemo_catalyst_duckdb` | [UnaryMath/UnaryLog 与29具体节点](catalyst-expressions.md#unary-math)、[BinaryMath/LeafMath 与6具体节点](catalyst-expressions.md#binary-leaf-math)、独立 [Factorial](catalyst-expressions.md#factorial)、[Bin/Hex](catalyst-expressions.md#bin-hex)、[RoundBase/Round/BRound](catalyst-expressions.md#round-base)，native 类型/函数定义与 IEEE 环境身份；数学内核和组合执行归 DuckDB |
| `catalyst/optimizer/column_pruning.hpp/.cpp` | `lemo_catalyst_optimizer` | [ColumnPruning](catalyst-rules.md#column-pruning) 在已迁 native 批处理域保留源分支与双向遍历；不反向依赖执行器，默认 Optimizer 尚未安装 |
| `catalyst/plans/logical/cte_operators.hpp/.cpp` | `lemo_catalyst_plans` | [CTE/WithCTE/UnionLoop 永久节点](catalyst-logical-plan.md#cte-operators)、重复身份/历史快照及主查询访客；不实现 CTE 规则或递归执行 |
| `catalyst/plans/logical/script_transformation.hpp/.cpp` | `lemo_catalyst_plans` | [ScriptTransformation](catalyst-logical-plan.md#script-transformation) 及完整 IO schema、ReferenceAllColumns 与访客；仅描述，不实现脚本或 serde |
| `catalyst/optimizer/push_predicate_through_non_join.hpp/.cpp`、`push_down_predicates.hpp/.cpp` | `lemo_catalyst_optimizer` | [NonJoin 及组合规则](catalyst-rules.md#push-predicate-through-non-join) 保留 alias/引用/确定性和 partial-function 短路；不链接 Task backend |
| `catalyst/optimizer/nested_column_aliasing.hpp/.cpp` | `lemo_catalyst_optimizer` | [两个嵌套字段 alias helper](catalyst-rules.md#nested-column-aliasing)，结构/语义/ExprId 分层及 Generate schema 重建；不依赖执行器，由 ColumnPruning 消费 |
| `catalyst/optimizer/push_predicate_through_join.hpp/.cpp` | `lemo_catalyst_optimizer` | [PushPredicateThroughJoin](catalyst-rules.md#push-predicate-through-join) 保留 WHERE/ON 方向和原生确定性/异常门禁；apply_locally 供源组合规则使用，无数据执行或物化职责 |
| `catalyst/optimizer/cost_based_join_reorder.hpp/.cpp` | `lemo_catalyst_optimizer` | [CostBasedJoinReorder/JoinReorderDP、OrderedJoin、Cost 与星型过滤](catalyst-rules.md#cost-based-join-reorder)；保序 memo 和统计成本只服务长期 LP 改写，无运行角色/计算内核依赖，未安装完整默认 Optimizer |
| `catalyst/optimizer/reorder_join.hpp/.cpp` | `lemo_catalyst_optimizer` | [ReorderJoin](catalyst-rules.md#reorder-join)消费既有提取器、StarSchemaDetection 和 Join 谓词门禁；只改写长期 LP，未默认安装或生成运行图 |
| `catalyst/optimizer/star_schema_detection.hpp/.cpp` | `lemo_catalyst_optimizer` | [StarSchemaDetection](catalyst-rules.md#star-schema-detection) 消费已有统计、永久 LP 与 Operation patterns；只返回原输入的星型序列，不创建 Join、执行数据或安装优化器规则 |
| `catalyst/optimizer/join_selection_helper.hpp/.cpp` | `lemo_catalyst_optimizer` | [BuildSide/JoinSelectionHelper](catalyst-query-planner.md#joinselectionhelper-与构建侧选择) 使用源 Hint、JoinType、Statistics/BigInt 与显式后端能力事实；不构造物理 Join 或反向依赖 execution/角色库，生产能力工厂和 JoinSelection 仍待接线 |
| `catalyst/analysis/resolver/hybrid_analyzer.hpp/.cpp`、`catalyst/errors/query_compilation_errors.hpp/.cpp` | `lemo_catalyst_analysis` | [双路分析协调](catalyst-rules.md#hybrid-analyzer)：源单双路选择、bridge恢复、完整schema/NormalizePlan比较与失败仲裁；默认Analyzer/QueryExecution尚未装配，不是新计算引擎 |
| `catalyst/analysis/resolver/resolver_guard.hpp/.cpp` | `lemo_catalyst_analysis` | [ResolverGuard](catalyst-rules.md#resolver-guard)：源配置/变量短路和当前节点形状白名单，不绑定、不读取表或改写；已由Hybrid消费，不代表解析能力认证 |
| `catalyst/analysis/resolver/resolver_runner.hpp/.cpp` | `lemo_catalyst_analysis` | [完成单次解析](catalyst-rules.md#resolver-runner)：新context、原Resolver metadata入口、可选独立validator、真实Once/CleanupAliases与有序extended checks；不标记analyzed，不代替默认Analyzer/Hybrid |
| `catalyst/analysis/relation_resolution.hpp/.cpp`、`analysis/resolver/relation_id.hpp`、`relation_metadata_provider.hpp/.cpp`、`bridged_relation_metadata_provider.hpp`、`metadata_resolver.hpp/.cpp`、`prohibited_resolver.hpp` | `lemo_catalyst_analysis` | [metadata身份/预遍历/bridge](catalyst-catalog.md#metadata-provider)：源RelationId、Plan/Expression栈、成功缓存与禁重入，Resolver先metadata再分析；Runner已接当前节点域，永久V2 batch加载/cache已有组件合同，生产目录仍未绑定，Hybrid已接，PG未接 |
| `catalyst/catalog/variable_manager.hpp/.cpp`、`catalyst/sql_scripting_local_variable_manager.hpp` | `lemo_catalyst_analysis` | [SQL变量状态与词法context](catalyst-catalog.md#variable-manager)：源原子会话变量状态、CatalogManager唯一实例和局部变量Handle恢复；qualify返回真实system/session定位，不执行变量表达式或脚本，完整变量命令仍拒绝 |
| `catalyst/catalog/catalog_plugin.hpp`、`supports_namespaces.hpp`、`catalog_errors.hpp`、`catalogs.hpp`、`catalog_manager.hpp/.cpp`、`session_catalog.hpp`、`lookup_catalog.hpp/.cpp` | `lemo_catalyst_analysis` | [目录身份与namespace](catalyst-catalog.md)：固定源插件加载/cache、命名空间状态和Locator优先级；PG/session/metadata provider未接，不属于既有metadata服务或计算内核 |
| `catalyst/analysis/windows_substitution.hpp/.cpp`、`eliminate_unions.hpp/.cpp`、`substitute_unresolved_ordinals.hpp/.cpp`、`eliminate_lazy_expression.hpp/.cpp` | `lemo_catalyst_analysis` | [Substitution六规则](catalyst-rules.md#substitution-batch)；Analyzer提供真实受保护批次部件，未构造完整默认Analyzer |
| `catalyst/function_identifier.hpp`、`catalyst/analysis/unresolved_function.hpp/.cpp`、`catalyst/expressions/expression_info.hpp/.cpp` | `lemo_catalyst_expressions`（FunctionIdentifier为header值描述） | [函数描述与元信息](catalyst-rules.md#function-registry)：owned身份/七字段未解析节点/说明元信息，不查目录、不计算 |
| `catalyst/catalog/function_catalog.hpp`、`catalog/functions/function.hpp`、`modules/query/catalyst/src/catalog/function_catalog.cpp` | `lemo_catalyst_analysis` | [永久函数目录协议](catalyst-catalog.md#function-catalog)、unbound/bound原生类型描述与typed缺失过滤；无行计算 |
| `catalyst/analysis/lookup_functions.hpp/.cpp` | `lemo_catalyst_analysis` | [LookupFunctions及early批次](catalyst-rules.md#lookup-functions)，元信息预查/查询内成功缓存，不绑定参数 |
| `catalyst/plans/logical/v2_resolution_plans.hpp/.cpp`、`catalog/identifier.hpp/.cpp`、`column_definition.hpp`、`supports_subquery.hpp` | `lemo_catalyst_plans` | [目录定位叶节点/变量父描述](catalyst-catalog.md#resolve-catalogs)，复用纯CatalogPlugin/Identifier接口；不依赖analysis实现，不执行默认值 |
| `catalyst/analysis/resolve_catalogs.hpp/.cpp` | `lemo_catalyst_analysis` | 真实generic catalog/namespace解析；缺变量专用分支时在typed父节点拒绝，生产temp-view lookup仍拒绝 |
| `catalyst/catalog/session_catalog.hpp/.cpp`、`catalyst/analysis/function_resolution.hpp/.cpp`、`modules/query/catalyst/src/analysis/function_registry.cpp` | `lemo_catalyst_analysis` | [builtin/temp函数元信息](catalyst-catalog.md#function-metadata)、原view context和internal分流；virtual operator说明，不执行builder/计算 |
| `catalyst/analysis/function_registry.hpp` | `lemo_catalyst_analysis` | 源泛型注册表、锁外builder、clone和Empty合同；不作为永久FunctionCatalog权威，不装载Spark计算实现 |
| `catalyst/plans/logical/v2_commands.hpp`、`modules/query/catalyst/src/plans/logical/v2_commands.cpp` | `lemo_catalyst_plans` | 四个show/describe输出描述与Create/DropVariable父节点描述；无命令执行/目录查询 |
| `catalyst/analysis/keep_legacy_outputs.hpp`、`modules/query/catalyst/src/analysis/keep_legacy_outputs.cpp` | `lemo_catalyst_analysis` | [KeepLegacyOutputs](catalyst-rules.md#keep-legacy-outputs)及Once批次部件；仅规划属性改写 |
| `catalyst/analysis/resolve_hints.hpp`、`modules/query/catalyst/src/analysis/resolve_hints.cpp` | `lemo_catalyst_analysis` | Spark ResolveHints规则与Analyzer批次部件；消费plans节点/HintErrorHandler，不依赖optimizer/runtime |
| `catalyst/plans/logical/with_window_definition.hpp/.cpp`；`analysis/unresolved_ordinal.hpp`、`analysis/lazy_expression.hpp` | 前者`lemo_catalyst_plans`；后两者`lemo_catalyst_expressions` header-only | 源窗口定义opaque map、序号和lazy永久描述，见[Substitution](catalyst-rules.md#substitution-batch)；不增加求值或执行职责 |
| `catalyst/analysis/cte_substitution.hpp/.cpp`、`catalyst/internal/legacy_behavior_policy.hpp` | `lemo_catalyst_analysis`（枚举header-only） | [CTESubstitution](catalyst-rules.md#cte-substitution)：原优先级/Def与Ref身份/放置/Command和子查询边界；不做绑定或递归执行，未安装完整默认批次 |
| `catalyst/analysis/analyzer.hpp/.cpp`、`check_analysis.hpp/.cpp` 与 `catalyst/extended_analysis_exception.hpp` / `analysis/extended_analysis_exception.cpp` | `lemo_catalyst_analysis` | [Analyzer执行基类/检查生命周期](catalyst-rules.md#analyzer-check-lifecycle)：[默认批次组装与抽象检查接口](catalyst-rules.md#analyzer-default-batches)、成功标记、延迟错误优先级和plan附带；真实InlineCTE准备、未引用定义保留；已接[Hybrid入口](catalyst-rules.md#analyzer-hybrid-entry)，仍不是完整默认Analyzer |
| [deduplicate_relations.hpp](../../modules/query/catalyst/include/lemo/catalyst/analysis/deduplicate_relations.hpp) / [实现](../../modules/query/catalyst/src/analysis/deduplicate_relations.cpp) | `lemo_catalyst_analysis` | [DeduplicateRelations](catalyst-rules.md#deduplicate-relations)：重复输出身份更新与作用域引用映射，属于 lemo_catalyst_analysis；当前永久节点域，不等于完整 Analyzer |
| `catalyst/analysis/unresolved_relation.hpp/.cpp`、`named_relation.hpp`、`catalyst/util/case_insensitive_string_map.hpp/.cpp` | `lemo_catalyst_plans` | [未解析关系与options](catalyst-logical-plan.md#unresolved-relation-bridge)：永久LP/结构身份与只读元信息，不做目录读取或权限执行 |
| `catalyst/analysis/resolver/cte_scope.hpp/.cpp`、`identifier_map.hpp`、`key_transforming_map.hpp`、`resolves_operator_children.hpp` | `lemo_catalyst_analysis` | [CTE registry及子节点解析](catalyst-rules.md#cte-scope-registry)：源可见性/收集/finally和模板helper，已接Resolver.resolveWith，View/表达式子查询调用点仍待接线 |
| `catalyst/analysis/resolver/resolver.hpp/.cpp`、`expression_resolver.hpp/.cpp`、`alias_resolver.hpp/.cpp`、`project_resolver.hpp/.cpp`、`resolver_extension.hpp`、`delegates_resolution_to_extensions.hpp/.cpp`、`plan_logger.hpp/.cpp`、`explicitly_unsupported_resolver_feature.hpp` | `lemo_catalyst_analysis` | [真实解析器组合](catalyst-rules.md#single-pass-resolver)：共享scope/唯一assigner、命名表达式、LCA投影与扩展歧义；metadata入口和native类型准备明确拒绝，不是生产SQL入口 |
| `catalyst/analysis/resolver/tree_node_resolver.hpp`、`expression_resolution_context.hpp`、`resolved_project_list.hpp`、`resolves_expression_children.hpp`、`produces_unresolved_subtree.hpp`、`expression_resolver_tags.hpp` | `lemo_catalyst_analysis` | [表达式解析共享合同](catalyst-rules.md#expression-resolution-support)：类型化解析、上下文/project结果、子节点复制与子树单次解析标签；已由真实ExpressionResolver消费，不包含SQL类型推导或计算 |
| `catalyst/analysis/resolver/name_scope.hpp/.cpp`、`name_target.hpp/.cpp` | `lemo_catalyst_analysis` | [名称scope与候选选择](catalyst-rules.md#name-scope)：AttributeSeq两阶段、LCA优先/许可、不可变scope替换及源诊断；Star明确拒绝，metadata/Runner已接当前节点域，Hybrid已接，PG未接 |
| `catalyst/util/string_utils.hpp/.cpp` | `lemo_catalyst_expressions` | [建议标识符排序](catalyst-rules.md#name-scope)：固定StringUtils对应函数，元信息诊断用UTF-16距离/保序排序，不是SQL计算内核；未声明整个StringUtils对象完成 |
| `catalyst/analysis/resolver/lateral_column_alias_registry.hpp`、`lateral_column_alias_registry_impl.hpp`、`lateral_column_alias_prohibited_registry.hpp` / `lateral_column_alias_registry.cpp` | `lemo_catalyst_analysis` | [横向列别名registry](catalyst-rules.md#lateral-alias-registry)：依赖层级、结构引用标记和禁用路径；已由NameScope/ProjectResolver消费，Runner已接，native元信息/Hybrid已接，PG未接，不做计算或插入物化 |
| `catalyst/analysis/resolver/resolution_validator.hpp/.cpp`、`expression_resolution_validator.hpp/.cpp`、`attribute_scope_stack.hpp`、`expression_id_assigner.hpp/.cpp` | `lemo_catalyst_analysis` | [单次解析校验与身份管理](catalyst-rules.md#resolution-validator)：源后序作用域/分支映射/输出冲突，不执行计算、不标记analyzed；已由ResolverRunner逐次创建并消费，非完整Analyzer |
| `catalyst/analysis/resolver/analyzer_bridge_state.hpp` | `lemo_catalyst_analysis` 接口 | [真实bridge map](catalyst-logical-plan.md#unresolved-relation-bridge)：owned未解析关系到元数据LP的结构键映射，已接Hybrid/provider，真实legacy发布点仍缺 |
| `catalyst/plans/normalize_plan.hpp/.cpp`、`catalyst/optimizer/replace_expressions.hpp/.cpp` | `lemo_catalyst_plans` | [NormalizePlan](catalyst-query-plan.md#normalize-plan)及共享RuntimeReplaceable降低；已由Hybrid比较消费，不等同canonicalized；非空LocalRelation明确拒绝 |
| `catalyst/optimizer/inline_cte.hpp/.cpp` | `lemo_catalyst_analysis` | [InlineCTE](catalyst-rules.md#inline-cte)供CheckAnalysis与优化阶段共用，随analysis构建以保持无环依赖，源Rule身份不变；不复制另一份实现 |
| `catalyst/plans/logical/subquery.hpp` | `lemo_catalyst_plans` | [逻辑Subquery](catalyst-rules.md#inline-cte)优化边界及关联标记，继承OrderPreservingUnaryNode；不等同SubqueryExpression或执行器 |
| `catalyst/analysis/analysis_context.hpp/.cpp` 与 `time_travel_spec.hpp` | `lemo_catalyst_analysis` | [分析上下文](catalyst-rules.md#analysis-context)：线程局部查询状态、原scope共享/隔离及恢复，冻结relation-cache spec；不做catalog I/O、时间表达式计算或分析检查 |
| `catalyst/analysis/` 的 LP 分析规则 | `lemo_catalyst_analysis` | [EliminateSubqueryAliases](catalyst-rules.md#别名消除与-distinct-替换)、[PullOutNondeterministic](catalyst-rules.md#pull-out-nondeterministic)、[ResolveUnpivot](catalyst-rules.md#resolve-unpivot)、[UnpivotCoercion](catalyst-rules.md#unpivot-coercion)、[CleanupAliases](catalyst-rules.md#cleanup-aliases)、[ResolveAliases/CollationRulesRunner 次序](catalyst-rules.md#resolve-aliases)、[TypeCoercionRule/Combined/CollationTypeCasts](catalyst-rules.md#type-coercion-rule)、[WidenSetOperationTypes](catalyst-rules.md#widen-set-operation-types)、[ResolveUnion](catalyst-rules.md#resolve-union)及[ResolveLambdaVariables](catalyst-rules.md#resolve-lambda-variables) 分析规则；只依赖永久规划库和通用规则，规划库禁止反向依赖，沿 foundation 限制禁止角色/旧 planner/executor 依赖；未接入完整 Analyzer。未解析表达式形状仍归上述表达式库 |
| `catalyst/optimizer/` | `lemo_catalyst_optimizer` | [固定逻辑规则](catalyst-rules.md#首个逻辑规则eliminateresolvedhint)，当前为 EliminateResolvedHint/ReplaceDistinctWithAggregate/PushProjectionThroughUnion/CombineFilters/SimplifyConditionals/ConstantFolding/SimplifyExtractValueOps/CollapseProject/CollapseRepartition/CheckCartesianProducts、[PropagateEmptyRelation 的当前节点分支与基类](catalyst-rules.md#propagate-empty) 与 RemoveNoopUnion 的批处理分支；只依赖永久规划库与通用规则，规划库禁止反向依赖此库，沿既有 foundation 限制禁止角色/旧 planner/executor 依赖；尚无完整 Optimizer 或生产消费者 |
| `common/` | `lemo_common` | 接入/协议/持久类型、Schema、表达式；公共取消异常位于 `common/cancellation.hpp`，有界文本字段读取见 `common/wire_text.hpp` |
| `protocol/` | `lemo_query_protocol` | 类型化局部计划、结果 descriptor/批次、QueryStatus/ReadContext 值编码；无角色运行状态或存储依赖 |
| `cluster/protocol/` | `lemo_protocol` | Task/资源/远程任务值与原文本编码、校验；不链接 protobuf/RPC |
| `cluster/protocol_wire/` | `lemo_task_wire` | 原 protobuf 转换、共享 broadcast/definition wire 适配；显式消费值库与 transport |
| `plan/` | `lemo_query_plan` | NativeQuery、SourceBinding、查询编解码及语义校验；不依赖执行计划、任务协议或角色实现 |
| `duckdb/` | `lemo_duckdb_types` | 固定 DuckDB 类型值与稳定类型编码的唯一无损转换；仅依赖 common 和现有 DuckDB。旧表达式推导实现已从生产库移除，fixture 构造归测试专用库；不持有角色运行状态 |
| `duckdb/semantic.hpp`、`modules/engine/duckdb/src/semantic.cpp`、`array_item.cpp`、`order.cpp`、`grouping.cpp` 、`local_relation_data.cpp` 与 `expression_definition.hpp/.cpp` | `lemo_duckdb_semantics` | [局部语义绑定服务](planning-kernel.md#自有-lp-的局部语义绑定基础)：原生函数/CAST/聚合绑定、数组索引原生表达式组装、原生排序类型/键准备、原生分组类型能力探测、位置集合运算的原生共同类型查询、引擎属性与常量求值、本地只读列集合及引擎表达式定义快照/恢复；只依赖 DuckDB 类型库，不依赖 Catalyst 树、旧 planner、executor 或角色；永久表达式适配已消费该服务，完整 Task 与生产 LP 入口仍待接通 |
| `optimizer/` | `lemo_physical_optimizer` | 分布式 PP 广播、Hash 分区利用、WindowGroupLimit 及已有 Exchange 代表选择；只依赖 plan，不链接 master、Worker、native_planning 或执行器；必要准备和复用合同校验不依赖优化库 |
| `plan/` | `lemo_plan` | Dataset 数据图、RDD 分区图、ExecutionPlan、Stage/Exchange/端口校验与编解码；`physical_*` 为生产链使用的 owned 物理节点/图合同，见[设计](../design/physical-plan.md)；保存 DuckDB LogicalType 值，不持有连接/算子对象、物理工作生成策略或物化状态 |
| `transport/endpoint.hpp/.cpp` | `lemo_endpoint` | Endpoint 值及原解析/格式化，不依赖 RPC 实现 |
| `transport/` | `lemo_transport` | 消费 Endpoint；gRPC unary/文件流、共享 channel 缓存、独立有界控制/文件工作池及文件对象登记/传输；不执行任务。连接生命周期见[传输契约](protocols/transport.md) |
| `common/fingerprint.hpp`、`storage/fingerprint.cpp` | `lemo_fingerprint` | 稳定文件/区间和有序字节流 SHA256；transport 与 storage 共用，前端构建可用，不依赖存储访问或执行引擎 |
| `storage/` | `lemo_storage_base` | URI 校验、文件指纹、不可变发布、LocalFileIO、S3 写入和 WebHDFS 访问；不链接 DuckDB |
| `storage/` | `lemo_file_io_binding` | 原生扫描配置能力委派与 LocalFileIO 无配置分支，仅链接 storage_base，不包含引擎实现 |
| `storage/` | `lemo_storage` | DuckDB 扫描会话（本地/S3/HDFS 配置、地址、取消及生命周期）、HDFS bridge、原生 FileSystem、固定 HDFS 扩展字节写适配、私有 `HdfsReadBackend`（WebHDFS/可选 libhdfspp）与状态校验；依赖存储基础与执行器，SDK 只作 PRIVATE 依赖 |
| `executor/` | `lemo_executor` | 通过 storage_base 复用有序字节流 SHA256（无 DuckDB 反向依赖）；DuckDBInstance（含在线资源 SET）、DuckDBExecutor、连接取消、Worker 原生局部计划入口及 master 结果流适配器；PG 不链接此模块 |
| `table/` | `lemo_table` | 现有 TableFormat、固定快照扫描、FileIO 适配及受限 Iceberg 编解码；内部细分留待后续讨论 |

表达式只保留 owned 描述及 DuckDB 绑定/构图入口；自动广播选择统一归 `optimizer/broadcast.cpp::select_broadcast_join`；当前合同见[优化器参考](optimizer-framework.md#初始自动广播的选择合同)。

`plan/physical_optimization.hpp` 维护 Hash 复用选择与已证明窗口候选的值合同。`optimizer/hash_partitioning.cpp` 和 `optimizer/window_group_limit.cpp` 拥有选择规则；`plan/physical_optimization.cpp` 的身份/候选来源校验、master 准备中的真实属性推导及桥接中的窗口语义证明仍独立。Hash 选择只控制额外 Exchange 的省略，不清空算子属性；Inner Broadcast 探测侧证明范围见[PP 属性合同](../design/physical-plan.md#pp-职责与-spark-对照审视)。生产入口显式传 Hash 记录及窗口选择器，native_planning 不链接优化库，未注入时采用保守方案。

`native_planning/fragment_expand.cpp` 为既有 `fragment.cpp` 私有实现，拥有 [Expand format82](spark-plan.md#native-expand-codec-decision) 的精确原生树/builtin/绑定资格及恢复证明；不依赖 Catalyst 或 master。Expand 的 PP/backend、`native_expand_input` 的实际 P/F 窄依赖与 ordinal/NULL 性资格、原 native Region direct 组合仍归 execution/spark_task，EP 的 Generator/PartitionLocal 组合归 entry，公共 codec/Task93 准入归 protocol；不新增库或角色依赖。

`execution/replicate_rows_exec.*`拥有集合ALL专用物理描述及typed backend调用；`spark_task/replicate_rows.cpp`拥有DuckDB流式range构图，复用原OneToOne RDD和Region计算组合。`native_fragment/src/fragment_replicate_rows.cpp`只拥有格式94的原生树/函数身份/槽位证明，无Catalyst或master依赖；格式92/93的SMJ证明继续归fragment_partition，Task104/105纯结构与Worker资格归protocol；query/integration/src/rdd_graph/computations.cpp保留实际生成body/cutoff，plan校验专用spark_replicate_rows的鲜明值身份及非零business输出，master编码校验它与格式94严格对应。不新增模块依赖或Stage类型，当前仅静态实现，见[消费者owner](catalyst-rules.md#optimizer-basic-sql-closure)。

Sample 的永久 LP/PP 与准入归 Catalyst/execution，实际输入/分区资格归 spark_task，独立采样信封值及 format98/Task109 校验归 cluster/protocol，DuckDB LogicalSample 的恢复归 native_fragment；integration 只组装既有完整父输出切点及独立 LocalSampleSpec。未新增模块依赖或 C++ 随机/行采样内核，范围与未验证项见 [Sample 原生接线](spark-plan.md#sample-native-execution)。

`execution/joins/full_outer_stage_exec.*` 拥有 Full BNLJ 的两个限定完整输入描述，`spark_task/full_outer_join.cpp` 拥有实际 build 方向的组合 PP 与原生 Window/去NULL分组构图；`native_fragment/src/fragment_full_outer_join.cpp` 独立重证格式95/96的原生树。application 按实际编号 RDD 共享 producer 并登记完整域，plan 的 Window/Distinct 专用角色与 master 精确编码对应，Task106资格归 protocol；计算/内存/spill 仍归 DuckDB，不新增模块依赖或 Stage 类型。状态及边界见[消费者owner](catalyst-rules.md#optimizer-basic-sql-closure)。


`native_planning/physical.hpp` / `physical.cpp` 在既有 `lemo_duckdb_planning` 中定义独占会话、原生区域、字段绑定以及已准入算子族的 Draft 构建与编码入口；生产编译已接通 PhysicalPlan→RDD→Stage/Task。公共模型与纯属性合同归 `lemo_plan`；`lowering/physical/src/physical.cpp` 在 `lemo_physical_compilation` 中统一满足输入要求并产生 Prepared；通过后端类型库使用 DuckDB 类型值，不调用执行器。frontend 使用的 query_plan/query_protocol 继续无 DuckDB 依赖，具体编码边界见[类型设计](../design/types.md)。源码边界、当前实现与验证限制见[物理计划设计](../design/physical-plan.md)。

PP 的 `NativeEvaluationDependency` 只表达须保持同一原生求值区域的生产者/消费者路径；由 native_planning 生成，plan 的 clone/替换与 master 的 Exchange 准备保留，master 的 region 选择在编码/派发前校验。入口只对专用可选证明拒绝重建保守候选；该证明不引入 DuckDB→master 依赖、Worker 字段或新的运行状态权威。合同见[闭合子查询](../design/planning/operators.md#闭合子查询的外层分区域执行)。

`plan/rdd.hpp` 定义 `physical::PhysicalRDDGraph` / `PartitionedPhysicalPlan` 和物理端口读取描述。`lowering/physical/src/physical_rdd.cpp` 把 Prepared 的已选节点具体化为分区及窄宽依赖；`plan/physical_rdd.cpp` 校验固定源出现次数、范围覆盖、物理来源与分区域。ExecutionPlan/Stage/Task 用于派发和固定任务夹具，合同见[物理计划设计](../design/physical-plan.md)。

`plan/physical_lowering.hpp` 保存 owned 编码请求/返回及物理输出到任务坐标映射。静态物理编译私有 `lowering/physical/src/physical_compilation.hpp` 定义计算/分区记录与 ExecutionRegionPlan；`physical_stages.cpp` 具体化已选计算及 Exchange 输出布局，`physical_fragment.cpp` 构造原生请求并校验返回合同，`physical_regions.cpp` 先选 Region、再编译模板并展开最终 Stage/Task。编译记录不进入调度或 wire，最终图由 typed_execution 完整校验。Union 的 BranchProjection/Concatenate 保留独立分支 Schema、出现次数和 read-group。`native_planning/physical.cpp::encode_native_region` 仍负责复制/重绑/编码，不调用 master；Range、聚合状态阶段与闭合域构建分别由 `physical_range.cpp`、`physical_aggregate.cpp`、`physical_closed.cpp` 通过私有受限能力接口实现；共享 CTE 的单一生产者/读取 occurrence 归 `physical_shared.cpp` 的不可复制组件，WindowGroupLimit 的只读选择及未冻结 Region 编辑归 `physical_window.cpp`。Session 保留身份与冻结 Region 的唯一所有权；公共类型、角色依赖、Worker 协议与运行权威不变。合同与源码依据归[物理计划设计](../design/planning/compilation.md#执行编译的内部边界)。

共享类型与校验不承担服务决策。物化输出的选择、generation 和失效状态属于 master/query；任务执行函数声明归 Worker。


## 构建依赖与组装

箭头表示“依赖”，下列为主要直接依赖，具体以 `CMakeLists.txt` 为准：

```text
lemo_pg → frontend_runtime → query_plan / query_protocol / transport / common
plan ──────────────────→ protocol → common / storage_base / transport
duckdb_planning ────────→ plan / pinned DuckDB
adaptive_contracts ────→ plan
stage_statistics ──────→ adaptive_contracts
native_adaptive_planning → stage_statistics / compilation_contracts
physical_compilation ──→ compilation_contracts / common
worker_client ─────────→ protocol / transport
master ────────────────→ native_adaptive_planning / stage_statistics / worker_client / executor
worker ────────────────→ worker_client / storage → storage_base / executor
catalog ───────────────→ common / storage_base / transport / SQLite
table ─────────────────→ catalog / plan / storage
transaction ───────────→ table
entry ─────────────────→ frontend / master / transaction
lemo 可执行程序 ──────→ entry / worker
```

CMake 检查传递依赖：engine-free 公共/查询协议库不依赖角色或 DuckDB；后端 lemo_plan 经 lemo_duckdb_types 复用类型值；frontend 及 PG 模块不依赖 master/worker/Catalog 实现或 DuckDB；master 不链接 Worker 服务；Catalog 不依赖执行、规划、master 或 worker；事务库不反向依赖 master。`scripts/check_module_boundaries.py` 检查源码及公共头的 include 方向，以及每个实现文件恰有一个构建归属，并作为 `module_boundaries` 加入 CTest。

`PUBLIC` 只传播公共头实际需要的编译依赖，角色实现或编码适配所需依赖使用 `PRIVATE`。主要接口边界如下；静态库的私有依赖仍通过 CMake 的 link-only 机制参与最终链接，不表示删除运行依赖。

| 构建库 | 公开编译依赖 | 私有实现依赖 |
|---|---|---|
| `lemo_query_protocol` | common | 无 RPC 实现依赖 |
| `lemo_query_plan` | query_protocol、storage_headers | 无 RPC 实现依赖 |
| `lemo_query_result_wire` | query_protocol、transport | 结果 protobuf 转换 |
| `lemo_query_plan_wire` | query_plan、transport | Query protobuf 转换 |
| `lemo_frontend_runtime` | 公共 C ABI 不要求角色库 | cluster_client |
| `lemo_metadata_maintenance` | 应用契约头、metadata_client | master、query_read_adapter、query_write_adapter |
| `lemo_compilation_contracts` | plan | 既有读取许可的强制校验实现；无 Master 运行时 |
| `lemo_physical_compilation` | compilation_contracts | common；无 Master、执行器、Worker 或完整原生规划库 |
| `lemo_adaptive_contracts` | adaptive_contract_headers、plan | 原空桶及物化块只读查询/布局校验，无缓存 owner |
| `lemo_stage_statistics` | stage_statistics_headers、adaptive_contracts | 选中输出校验与汇总，无 Master 依赖 |
| `lemo_native_adaptive_planning` | native_adaptive_headers、stage_statistics | native EP sizing、读取域变换、选择与物理候选，无 Master 依赖 |
| `lemo_query_compilation` | 应用、query_execution_contracts、原生规划契约头、plan、configuration | physical_compilation、duckdb_planning、SQL 配置、物理优化和运行时过滤 |
| `lemo_native_read_environment` | integration 头搜索路径 | spark_read_application、rdd；不公开传播实现编译需求 |
| `lemo_spark_read_application` | 应用、query_execution_contracts、原生规划及 RDD services 契约头、plan、RDD、SQL 配置、Spark 执行模型、规划堆 | 读会话、DuckDB 规划、AQE 观察与自适应结果装配、RDD 编译和普通结果阶段 |
| `lemo_planning_request_context` | 应用契约头、RDD、SQL 配置 | 规划请求作用域 |
| `lemo_native_job_capture` | 应用契约头 | query_execution_contracts、调度模型、Spark 任务编译 |
| `lemo_aqe_shuffle_read` | 应用契约头、query_execution_contracts、compilation_contracts、Spark 任务编译 | 通过已认证物化读取原 Shuffle 分区范围 |
| `lemo_spark_read_adapters` | 应用契约头、Spark 执行模型、DuckDB 类型 | Catalyst 绑定、原生片段和 Spark 任务编译 |
| `lemo_spark_read_session` | 应用契约头、Spark 执行模型、DuckDB 类型、SQL 配置 | 读规划协作者与端口绑定 |
| `lemo_metadata_view_command_host` | 持久视图命令的授权目标与目录 RPC 适配，元信息客户端只在该宿主内链接。 |
| `lemo_native_rdd_graph` | 公开编译结果契约、Spark 执行模型 | 输入分析、计算描述、读取域绑定、静态物理编译、Spark 任务编译、region、Job capture、SQL 配置 |
| `lemo_native_rdd_input_headers` | 公开结果值、编译契约、Spark 执行头 | 输入分析头需求，不传播 Spark 任务头搜索路径或完整计算记录 |
| `lemo_native_rdd_column_headers` | planning_heap、Spark 执行头、plan | 列事实/来源声明头需求 |
| `lemo_native_rdd_computation_headers` | 列声明、原生规划头、公开结果值、编译契约、Spark 执行头及 Spark 任务头搜索路径 | 完整计算/编码记录需求 |
| `lemo_native_rdd_read_headers` | planning_heap | 仅读取域操作声明需求 |
| `lemo_native_rdd_columns` | 列声明头需求 | Spark 任务、region、编译契约 |
| `lemo_native_rdd_analysis` | 输入分析头需求 | Spark 任务、region、SQL 配置 |
| `lemo_native_rdd_computations` | 计算记录编译需求 | 列语义、读取域绑定、Spark 任务、region、SQL 配置 |
| `lemo_native_rdd_read_domains` | 读取域操作声明需求 | Spark 任务、region、SQL 配置 |
| `lemo_aqe_controller_context` | 应用契约头、query_execution_contracts、compilation_contracts、Spark 执行模型 | 同一编译定义的 Stage ID 上下文 |
| `lemo_native_result_stage` | 结果动作、读会话、请求上下文 | 普通结果 Stage 接入 Coordinator |
| `lemo_native_rdd_regions` | 通过编排层消费 | query_execution_contracts、compilation_contracts、Spark 任务编译、SQL 配置 |
| `lemo_native_result_action` | 应用契约头、query_execution_contracts、compilation_contracts、Spark 执行模型 | Master Coordinator、调度模型和物化失败转换 |
| `lemo_native_aqe_observer_common` | integration、query_execution_contracts、compilation_contracts、Spark 执行模型 | adaptive_contracts、Shuffle 读取适配；私有 Submission/Factory 与完整选中事实认证 |
| `lemo_native_aqe_observer` | integration、query_execution_contracts、compilation_contracts、Spark 执行模型 | observer_common、controller context、Shuffle 读取适配、失败转换；普通 observer |
| `lemo_native_source_aqe_observer` | integration、query_execution_contracts、compilation_contracts、Spark 执行模型 | observer_common、task_plan、Shuffle 读取适配、失败转换；source registry/observer |
| `lemo_native_aqe_task_plan` | integration、Spark 执行模型 | 原 Stage/read 外壳规范化，无 observer/Task 实现依赖 |
| `lemo_native_adaptive_plan` | source AQE 观察者 | task_plan、RDD 图与任务编译；自适应物理计划状态 |
| `lemo_native_aqe_replanning` | 自适应物理计划、读会话 | native_adaptive_planning、source observer、task_plan、编译候选修订并重放读取约束 |
| `lemo_native_adaptive_result` | 自适应计划、重规划、读会话、普通结果 Stage | 通过 Master Coordinator 提交并交付自适应结果 |
| `lemo_metrics_completion` | 指标累加器和任务协议值 | 指标回执校验及完成合并 |
| `lemo_materialization_failure` | 应用契约头、Catalyst 分析 | query_execution_contracts、Worker 客户端、执行器和传输错误类型 |
| `lemo_query_execution_contracts` | plan、cluster_contracts | 仅进程内声明，无角色或 RPC 实现 |
| `lemo_query_read_adapter` | integration、query_execution_contracts、metadata_model、table | catalog_client、metadata_client、storage_base、duckdb_types |
| `lemo_query_write_adapter` | integration、query_execution_contracts、metadata_model | metadata_client、storage_base、duckdb_planning |
| `lemo_master` | master_headers、cluster_contracts | native_adaptive_planning、stage_statistics、cluster_membership、result、worker_client、executor、storage_base |
| `lemo_cluster_membership` | cluster_contracts | worker_client |
| `lemo_catalog_model` | common 值合同 | 无 |
| `lemo_catalog` | catalog_model | storage_base、SQLite |
| `lemo_catalog_client` | catalog_model、endpoint | catalog_wire、transport |
| `lemo_catalog_rpc` | catalog_model | catalog store、catalog_wire、transport |
| `lemo_catalog_wire` | 无公开使用要求 | catalog_model、transport |
| `lemo_internal_metadata` | catalog_model、storage_base | 无 |
| `lemo_iceberg_references` | storage_base | executor、file_io_binding |
| `lemo_query_preparation` | integration/query_execution_contracts、plan、metadata_model | query_read_adapter、query_compilation、读应用 |
| `lemo_query_write_preparation` | integration/query_execution_contracts、plan、metadata_model、endpoint | 读准备、读取适配、写入交接适配、Catalog/metadata 客户端、事务、表访问、静态物理编译、transport |
| `lemo_worker` | worker_client、executor | result、storage、native_fragment、cluster_client、rdd |

公共头确实暴露的原生 DuckDB 类型和 gRPC 模板仍保留相应依赖；不以隐藏依赖为由改变接口。各模块的公共头保留 `lemo/...` 路径，由所属 CMake target 导出 include 目录。只需准备契约或声明的调用方可以依赖相应的头文件接口目标，例如 `lemo_master_headers`。独立 Catalog 构建也通过目标声明模块头目录。源码 include 规则继续检查归属。CMake 分别检查实际链接闭包和公开编译依赖闭包，公开检查跳过静态库的 `$<LINK_ONLY:...>`，实际链接检查仍遍历私有依赖，不能靠改成 `PRIVATE` 绕过角色隔离。

生产 PG 模块与 lemo_frontend_runtime 负责前端接入。native_entry_options 传递物理构建选项，入口调用统一物理链的 compile_native_query；transaction/internal.hpp 维护现行内部表提交；transaction/file_publication.hpp 维护共享发布、确认核对及 Catalog 请求级 S3 回收。旧 Iceberg 日志恢复实现、append.hpp 和手写编码 API 已退役；原生 Iceberg TM 保持独立边界。

## iceberg-cpp 独立构建

`modules/catalog/service/CMakeLists.txt` 分别拥有 `modules/catalog/metastore/src/iceberg/sqlite_store.cpp`、`modules/catalog/metastore/src/catalog_manager.cpp`、内部/外部目录提供者和 `modules/catalog/transaction/src/iceberg/service.cpp`，构建 C++23 的 `lemo_iceberg_store`、`lemo_iceberg_service` 与常驻 `lemo-metadata`。Catalog 管理名称/身份、Namespace 属性和原子管理回执；TM 服务拥有读写生命周期并直接调用 iceberg-cpp。C03 的表列举/存在性与无扫描描述复用同一服务，描述不创建读 pin；管理和读取/提交接口分别保持边界。`catalog/metadata_model.hpp` 提供独立值模型，`catalog/metadata_client.hpp` 是 RPC 客户端接口，`cli/metadata_execution.cpp` 组合 frontend、master 和客户端；master/Worker 不链接 Catalog/TM 实现。

`transaction/iceberg/service.cpp` 还拥有内表维护任务的后台执行和原生 GC 规划适配；SQLite store 拥有任务、候选代次、版本失效与删除围栏。固定依赖的无删除规划接缝由 `modules/catalog/service/iceberg_gc_patch.py` 纳入来源及包身份校验，不增加执行引擎依赖。

`cli/metadata_read_scope.hpp` / `integration/src/read/metadata_read_scope.cpp` 属于 `lemo_query_read_adapter`，拥有读取身份日志及 TM 收尾适配；`MetadataReadPlanningJobs` 为已固定单来源的采样 Job 组装独立现有 scope，不改变日志、pin 或 drain 权威，见[固定来源排序](rdd-core.md#native-fixed-source-global-sort)。Master 只持有通用 `ExecutionLifecycle` 附件并由 Registry 提供精确 Worker/query 的关闭观察，不包含元信息事务身份或链接 TM。`PreparedClusterWrite` 保留完整 `CompiledQuery`，附件不参与计划或 Task 编码。

主构建和独立构建共用的 common Schema、元信息客户端、文件指纹/不可变发布及 transport 源码分别在两套工具链编译，库对象不跨 C++ 标准库边界。源码归属检查只对这些明确列出的基础源码允许两个工具链构建，其他实现仍要求唯一构建归属。实际能力和验证限制见 [iceberg-cpp 接入](../guides/tables/internal.md)。

## master 基础接口

- `master/resources.hpp`：现有 `SchedulingWorker` 与 `SchedulingHooks` 的唯一值定义；注册表提供发现、预留、释放、注册有效性、围栏验收与查询结束回调。调用方须保证注册表生命周期覆盖这些回调的使用。
- `master/dispatch_budget.hpp`：调度子系统的本地准备/发送条目及字节额度，不拥有 Registry 资源或 Attempt 状态。
- `master/scheduling.hpp`：统一已有本地 Task/Attempt 报告及网络 `RemoteAttempt` 定义；提供 `validate_task_set` 与 `reserve_worker`，网络调度器直接使用。候选节点占用属于查询局部视图，全局预留仍由注册表原子裁决。返回节点索引时已取得预留；调用者继续负责原有释放及未知结果核对。
- `master/planning.hpp` 与公共 `plan/{plan,dataset}.hpp`：保留当前计划生成接口和值定义，工作定义不引入 Worker 运行状态。来源适配经 `table/parquet.hpp` 读取 Parquet footer 的逐文件/行组元数据（`table/table.hpp` 保留兼容包含），统计值与合并归 `common/statistics.hpp` / `modules/foundation/common/src/statistics.cpp`，公共 `plan/logical.hpp` 只承载计划及固定来源组合值；master 规划使用原生类型值，不直接调用 DuckDB 执行器。
- Parquet 源范围值由公共 `protocol/task.hpp` 承载，`plan/plan.hpp` 引用；规划生成与恢复核对属于 master，固定 DuckDB 的范围关系绑定属于 Worker。范围保存计划 v5/Task v3，节点 inventory 与 Registry 准入要求 task_protocol 5，避免旧节点忽略范围。
- 小分区合并候选生成位于 master/planning，消费 master 的完整 Materialization 值并输出计划/输入映射及 generation/Attempt 来源；不进行输出选择或绕过查询协调激活计划。
- 消费合并由 Coordinator 的 DAG 准备回调激活，AdaptivePlanState 在内存安装修订；原 execution.plan 仅作诊断保留。Tracker/lifecycle 仅在整条修改链无尝试/输出时接纳新任务集合。当前规划器复用冻结物理规格及原生区域，提供兼容输入组 coalesce、动态广播、热点分区配对及消费者引用展开；旧 Join inspector、旧 scope9/格式18等兼容路线仍删除并拒绝输入；普通 SQL 当前接入范围以[物理读取修订](../design/planning/adaptive.md#单输入-shuffle-coalesce-的物理读取修订)为准，内存保存有界决策链。新固定图不因 Join 后聚合额外切 Stage；任务专属片段未建立改写证明时保持原图，历史独立物化布局的 AQE 契约保留，具体适用条件见规划校验和[当前进展](../development/README.md)。
- 双侧 Join 规划同属 master/planning，Coordinator 按局部 Join 子树输入端口取得左右 Materialization；内存决策分别核对两侧 generation/Attempt，不从旧回执重放查询。
- 所有 Exchange 保留独立输入摘要；Remote9 的 BroadcastObject 由 Coordinator 从 OutputTracker 固定快照派生，protocol 拥有对象/版本及完整端口校验，恢复仍核对原计划读取种类与选中回执。worker/shuffle_io 的 BroadcastInputCache 拥有对象加载、内存/磁盘驻留、消费租约及 unpersist/destroy；shuffle_inputs 只提供共享字节预算与 Task 私有路由。WorkerServer/client 提供 incarnation 围栏下的对象生命周期 RPC，沿既有查询/注册围栏最终回收；通用 transport 不解释广播或输出权威。合同见[通用 Broadcast](../design/execution/shuffle.md#通用-broadcast-对象共享与生命周期)。
- `master/{query_service,coordinator}.hpp`：保留查询接纳、执行、取消及结果接口；`materialization.hpp` 保留已选择输出的有效性与引用状态。

- `master/dag_scheduler.hpp` / `query/dag_scheduler.cpp`：固定执行图的正常与 FetchFailed 路径，按 Spark DAGScheduler 的 submitStage / submitWaitingChildStages / handleTaskCompletion 分工提交就绪 Stage、处理输入丢失并推进必要依赖。完成/失败事件按 TaskSet 身份及内存 Stage 轮次校验；旧事件不能完成新轮次。StagePlanner 继续拥有固定计划。DAGScheduler 根据 StageOutputTracker 的缺失集合生成任务子集，在唯一 Stage 记录中分配轮次并校验完成/失败/失效及 AQE 替换；Coordinator 回调提供单任务请求适配和输出失效交接，不再判断 Stage 完成。
- `master/task_scheduler.hpp` / `scheduling/task_scheduler.cpp`：常驻 QueryService 拥有一个 `TaskSchedulerImpl`，控制线程统一推进所有查询上下文中的活跃 TaskSetManager。`TaskSchedulerQuery` 隔离查询身份、Attempt 编号预算、历史和事件邮箱，但不拥有独立调度锁；这些状态及完整资源分配轮次由 `TaskSchedulerImpl` 的共享状态锁串行。DAG 准备/事件处理通过显式 `DagAccess` 在锁外交接，只暂停当前查询的推进/派发；短时能力与容量访问返回锁内快照，不把调度锁带入 AQE/Stage 准备或排空等待。生产 `wait_events` 阻塞消费事件，取消/失败/停服主动唤醒；`poll` 为无等待观察并提示一次宿主推进，不派发任务。TaskSet 接纳即登记 pending 摘要；控制线程先处理完成/失败，再按查询优先级及 Stage ID 分配共享 offers，ClusterRegistry 原子预留。Query ID 与完整 Attempt 身份分别索引查询、当前任务和历史。测试 fixture 通过同一上下文的 `submit_tasks/poll` 事件接口验证边界；生产 Coordinator 仍通过 `DAGScheduler::run` 驱动首次执行及输出丢失后的修复。调用方直接使用 `TaskSchedulerQuery`。查询从空 Attempt 历史初始化，不接收落盘任务目录，不提供历史注入或重启恢复模式；生产 Backend 仅接受 Registry 成员视图，允许等待注册成员加入。
- `master/task_set_manager.hpp` / `scheduling/task_set_manager.cpp`：TaskSetManager 独立持有一个 Stage 轮次内的任务、运行 Attempt、截止时间和已选结果；advance 处理任务状态与基础设施重试，FetchFailed 后成为退役 TaskSet。只取消/核对本任务集在途工作，迟到成功不能进入输出验收；无法确认终止时保留全局预留。
- `FetchFailureNotice` 是既有进程内事件交接中的失效事实，不是第二次 TaskSet 终态；TaskSetManager 在退役中保留完整失败 Status，DAGScheduler 按原 TaskSet/消费轮次验证并汇聚到 200ms 恢复窗口，OutputTracker 继续裁决精确输入失效，详见[FetchFailed 汇聚](../design/master.md#fetch-failure-coalescing)。
- Task 与 Stage 预算分别由 TaskSetManager/TaskScheduler 和 DAGScheduler 的原记录维护，SQL 单调轮次不作为预算；配置、默认值、Spark 依据和未运行验收见[独立重试预算](../design/master.md#stage-retry-budgets)。
- `master/scheduler_backend.hpp` / `scheduling/scheduler_backend.cpp`：SchedulerBackend 隔离成员刷新、容量视图、submit/status/cancel；NetworkSchedulerBackend 接现有 Worker RPC。托管且具备能力的 Worker 主动上报状态，TaskScheduler 按 Attempt/注册关系收取，终态后经既有 Backend 取一次元信息；旧能力及静态入口保留状态读取。通知不选择输出，也不拥有资源账本。查询关闭通过 TaskScheduler 的查询级委托调用 Backend::close_query；true/false/异常分别表示已关闭/draining/未知。Coordinator 保留重试和 Registry 核对，不再直接发送 close_query RPC。
- 托管TaskSet保留main的事件邮箱、去重runnable队列和截止索引，Query每轮256步、状态推进单TaskSet64步轮转；接纳阶段依TaskSet FIFO消费剩余预算。结果回调统一为必填的 `read_result` 与 `confirm_result`，测试复用同一接口。独立准备/结果读取各最多2项，有状态准备/确认仍串行；发送future最多2项、准备至发送确认管线最多4项，缺少工作额度不提前预留远端槽位。
- `master/scheduling_signal.hpp`：Master内部共享的代次唤醒、订阅令牌与解锁通知，只承载唤醒提示，不持有任务、成员或容量权威。Registry与Coordinator在原锁释放后通知调度，查询状态仍由原控制线程推进。
- `master/dispatch_fence.hpp`：Coordinator在原终态锁下登记本地派发许可，锁外发送；取消关闭入口再排空全部许可，不能据本地额度释放未知远端资源。
- `master/async_work.hpp`：master 内部有界工作池，不依赖 Worker 实现。通信池和结果池分别处理准备/派发/状态/取消与结果验收/诊断，回复经 future 交回控制线程。NetworkSchedulerBackend 的异步传输闭包捕获完整启动实例，不在后台读取可变节点列表。
- QueryService 的 dispatcher 接纳有界查询调用上下文，负责规划、DAG 事件消费及最终交付；不再由固定两个线程同步承担所有查询的任务推进。取消等待不持有查询登记锁；内部 publication 接纳前等待在途取消裁决。Coordinator detach 后才关闭远端查询和销毁输出，构造失败及销毁也停止回调。
- `NetworkSchedulingCallbacks`：同步交接取消检查、与取消串行化的提交、写入目标准备、输出验收准备、状态事件与诊断。PreparedTaskResult 的摘要和选中回调继续在注册围栏内配合原检查点格式使用。
- `master/stage_outputs.hpp` / `query/stage_outputs.cpp` 只保留轮次交接暂存及诊断适配，有效分区/位置/物化/统计统一委托 OutputTracker；StageOutputTracker 核对 FetchFailed 的精确生产者身份，DAGScheduler 决定失效和必要重算。
- 有效分区记录保留可用输出，新的 Stage Attempt 只提交缺失工作。生产者已经在修复时去重，迟报旧输入不能失效替换结果；修复中又丢失其他分区时，当前子集完成后继续提交剩余缺失分区。最终结果丢失也复用同一 DAG 事件泵。
- `TaskFailureReason` 区分 TaskError、ExecutorLost、FetchFailed、Cancelled、InvalidResult。现有 Worker failed 仍是永久 SQL/输入错误，ExecutorLost 可重试，FetchFailed 交 DAG，取消和结果契约错误终止。任务失败计数与原有 query/stage/task 总 Attempt 上限分开；保留总上限，不宣称已完整移植 Spark ExceptionFailure 类型体系。

调度状态转移与线协议、检查点及 AQE 物理修订分层。任务集校验允许依赖恢复提交 Stage 新轮次的缺失任务子集，禁止一次提交混合查询、Stage 或同一物理 Task 的多个 Attempt。调度器按提交顺序返回所选清单，协调器按完整 Attempt 身份读取已验收的 Worker 输出或表交接。查询终止后，Worker close 与全局资源核对继续由协调器组织。master 级 `FifoTaskQueue` 只维护 Query 接纳优先级、TaskSet pending 摘要及派发诊断，不保存每个 Task 的候选 Worker，也不单独裁决跨查询顺序。TaskSchedulerImpl 统一按查询优先级、Stage ID 提供资源，TaskSetManager 的 pending 下标集合选择任务。没有就绪工作或无可用资源的 TaskSet 不占用容量，取消/退役清除其摘要；未知执行的资源仍由注册表和 Worker close 核对。

DAGScheduler 的单一 Stage 记录按固定计划验证依赖与任务子集，分配并校验执行轮次及运行状态。轮次只在当前查询内分配，master 退出后查询失败并重新提交。调度器历史关联 `stage_round`；Task/Attempt 线协议仍沿用现有身份和单调 Attempt 编号，没有新增 AQE 计划版本或 Worker 端 Stage 执行协议；RemoteTask 的可选 log_context 仅把已有 round 和请求/session 作为诊断旁路交给 Worker，不进入规范文本或运行裁决。

共享调度诊断见 `cluster-diagnostics`、服务目录 `scheduling.log` 和查询目录 `events.log`；运行事件共用 `common/log_record.hpp` 的 JSON Lines 编码及 `common/log_context.hpp` 的纯值身份；`protocol/log_context.hpp` 只从已有 TaskIdentity 构造诊断值，范围及兼容读取见 [运行事件日志格式](runtime-observability.md)；终态查询可显式 `cluster-release`。旧 Join AQE inspector、广播/skew 辅助修订器及其专属测试保持移除；当前物理规则由保留的物理规格及原生编码形成候选，coalesce 沿已有读取组实现。受限AQE范围见本页规划接口及能力入口；公平池、推测执行、自动扩缩容与master HA未实现。

## 当前保留的实现形态

- 常驻 PG frontend 与默认计划型 Coordinator 已接通；Coordinator 从 CLI 注入固定来源解析器，不重新编译自有计划。旧 SQL 回调仅显式兼容模式安装，历史私有 PG 仅 debug fixture。
- master Query 管理幂等计划提交、消费租约、类型化结果游标与清理；结果读取使用 master 独立 DuckDB 连接，frontend 仅消费有界批次。
- 正常阶段推进在 `master/query/dag_scheduler.cpp`，资源竞争在 `master/scheduling/task_scheduler.cpp`，TaskSet 内运行处理在 `task_set_manager.cpp`，RPC 在 `scheduler_backend.cpp`。依赖恢复决策在 DAGScheduler，StageOutputTracker 管理输出事实，Coordinator 衔接 Worker 元信息恢复核验及最终文件交付；没有新增独立服务进程。
- 中间输出由 Worker 直传，Coordinator 保存原 Worker、Manifest 和摘要；输出丢失交 DAG 重算，不创建 Master 中间镜像。普通 PG 结果走远端分区保留、按需完整分区暂存及 DuckDB 有界读取；普通合并 Parquet 导出入口保留。`NetworkServer` 提供通用文件服务，尚无独立 Shuffle 服务。
- 业务来源由 Worker 直接读取存储 URI；lowering 将本地元信息路径规范化为 file:/// URI。PlanInput 不持有 master 文件来源，Coordinator 不创建输入 depot；Worker 仅保留选中 Exchange 的下载/广播缓存。常驻入口保留显式 --shared-table 及 Catalog/表格式来源，元信息读取、结果返回和 Shuffle 各自保持原职责。
- Catalog 中已有 Prepared/Committed/Aborted 写入状态、文件回执和引用记录保留；现有事务和 Iceberg 逻辑保留，不据目录整理宣称完成目标 TM。
- TableFormat/Scan 归 query/table_access；FileIO 契约与 LocalFileIO 归 storage_base，原生扫描能力委派归 file_io_binding，S3/HDFS 及 DuckDB 文件系统适配归 storage；现有格式算法与生命周期不改写。

## PG 常驻入口与运行状态

`modules/frontend/postgres/src/pg/resident.c` 管理 PG hook、FDW 映射、权限及能力门禁；`pg/plan_adapter.c` 在执行准备入口导出计划，`pg/runtime.c` 管理独立 Portal 引擎、结果及失败清理；本地 PG 对象/回调与 C++ 会话分开，缓存计划只含执行标记和可复制表结构描述，运行句柄归 Portal。`pg_adapter.cpp` 将类型化描述转为共享自有计划，`pg_gateway.cpp` 在线程内执行短 RPC 与消费续租，不调用 PG API。`pg_bridge.h` 是异常安全 C ABI。PG 模块以独立 CMake target 构建，边界检查包含 C 源与头。

PG Portal 经 gateway 取批和关闭消费。PG 错误、事务和子事务回调及上下文回调负责清理本地句柄。批次重放归 `lemo_result`，Worker 的 `ResultStore` 管理结果文件与租约。源码归属见[共用结果读取适配](#共用结果读取适配)，当前能力与验证见[常驻 frontend](../guides/deployment/frontend.md)。

Registry 的 `offers` 提供已扣除上报/预留并集占用的资源快照，`resource_domain` 仅作为一轮共享快照的身份，不被解引用。TaskScheduler 共享并递减 offers；Registry 的 `reserve` 再原子核对当前代次、状态和真实容量，不使用前序 Task 证明或 `can_reserve` 探测。`occupied_count` 由 inventory、预留、释放和 Query 关闭增量维护，不在每次容量检查重建集合。TaskSetManager 通过独立 `completed` 回执确认终止，及时清除旧活动占用；普通 `release` 保留未知终止语义。inventory 快照序号及短期终止屏蔽防止迟到活动复活，见[集群合同](protocols/cluster.md#task-status-updates)。成员替换与未知终止规则保持原契约。

P06 将公共构建拆为 `lemo_query_plan` / `lemo_query_protocol` 和执行侧 `lemo_plan` / `lemo_protocol`；固定来源引用在 `common/source_snapshot.hpp`。根构建和独立前端构建复用 `cmake/Frontend.cmake`，边界检查同时扫描该清单。详细职责及保留的 TableDefinition 兼容字段见[前端设计](../design/frontend.md)。

QueryService 的 `cancel_execution` 统一显式取消、消费过期和停服交接：仅 Coordinator 接受时保存 `cancel_accepted`；成功发布或失败后的取消返回 terminal。`expired` 仅表达消费终止，正常执行返回仍登记 succeeded，取消异常单独识别。清理未结束时可暂报 running，release 仍等待执行退出。设计见[终态交接](../design/master.md#432-queryservice-与-coordinator-的执行终态交接)，对应制品回归及未验证项见[交付记录](../work-items/query-terminal-handoff.md)。


## 元信息服务的目录与对象访问

独立 C++23 构建中，`lemo_catalog_management` 拥有 `modules/catalog/metastore/src/catalog_manager.cpp`；类型化 RPC 方法在既有 Service 中委托来源无关 provider；`lemo_internal_catalog` 拥有 Iceberg 描述加载和对象提供者。公共接口 `catalog/provider.hpp` 不依赖 transaction；具体 Service 注入已有文件 IO 并委托管理/描述，事务处理继续保留。客户端和描述编码仍由 `lemo_metadata_client` / 独立 metadata_foundations 各自在对应工具链编译。兼容与数据处理见[元信息服务](metadata-service.md)。


外部目录由 `modules/catalog/metastore/src/external_catalog.*` 的 CatalogRouter 管理挂接、路由及本地来源加载，属于独立服务的 lemo_internal_catalog 构建目标。Schema/表头不复制到挂接表；Iceberg 使用原生文件解码，Hudi 调用现有独立 Java bridge 的 metadata-only describe。公共 provider 接口不包含业务事务，外部执行请求在 dispatcher 围栏。测试专用 Java Iceberg oracle 与生产服务依赖分开，详见[外部目录](../guides/tables/external-catalog.md)。

`transaction/iceberg/validated_files.*` 属于独立服务，使用原生 Iceberg Avro 持久化可重建的 Seal 校验材料及精确身份绑定；依据 SqliteStore 已持久化终态清理材料，失败可在重放/重启重试，不拥有表头或事务状态。`transaction/iceberg/warehouse.*` 属于独立 `lemo_iceberg_service`，拥有受管 warehouse URI、持久配置围栏、HDFS 原子不覆盖发布、读取/回收摘要校验与本地暂存；不拥有另一份表头或编解码器。`storage/hdfs.cpp` 的无引擎 WebHDFS 字节客户端分别在 C++17 storage_base 和 C++23 metadata_foundations 编译，独立服务链接自己的对象及 libcurl，不链接主工程运行库。原生 Iceberg FileIO 继续通过 OwnedIO 预留/确认文件，自动删除仍关闭。边界及限制见[HDFS 内表](../guides/tables/internal.md#hdfs-内表-warehouse)。

## 内部表自有 transaction

`table/internal.hpp` / `modules/catalog/metastore/src/internal_metadata.cpp` 拥有 `LEMO_INTERNAL_TABLE 2` 快照、`LEMO_INTERNAL_MANIFEST 1` 清单编解码、manifest 复用描述、校验展开与固定读取，数据格式目前只接受 Parquet。`transaction/internal.hpp` / `modules/catalog/transaction/src/internal.cpp` 拥有选定 Attempt、不可变操作日志、文件发布、快照构造、提交协调与恢复。二者在主 C++17 构建中，不链接 iceberg-cpp；复用既有 CatalogClient/SQLite 的条件提交、持久回执、引用索引及回收围栏，未另建表头权威。

`cli/internal_execution.cpp` 保留旧自有格式管理；`cli/cluster.cpp` 按注册格式组合写入，`cli/metadata_execution.cpp` 拥有 Iceberg 选中输出的不可变本地交接记录、文件锁及原身份恢复调用，不构造 Iceberg 快照。`transaction/iceberg` 与独立 C++23 服务复用原生库执行标准内表事务。计算角色不依赖 transaction；两条格式路径不双写。职责见[元信息设计](../design/managed-tables.md#内部事务与-catalog)，旧格式见[兼容合同](../design/compatibility/internal-tables.md)。

## 常驻 PG 内部表写入

`plan/statement.*` 是查询侧公共逻辑 Statement（输入 NativeQuery 与单一可选 SourceBinding INSERT 目标），`protocol/write_result.*` 是提交结果编码；二者属于 frontend-only 构建闭包，不依赖 DuckDB 或角色实现。`pg/plan_adapter.c` 保存 SELECT 输入与目标权限，`runtime.c` 运行无行描述的写 Portal，`pg_gateway.cpp` 刷新输入/目标上下文、传入独立 operation ID、单次提交并等待事务回执。

master 的 ClusterWriteResolver 只返回执行计划和有效结果发布回调；CLI cluster 负责内部表注册、Writer sink 及 transaction 组合。master 在 Query 锁下裁决取消与 publication，在锁外执行发布，不链接 Catalog/TX 实现。常驻 master 的入口组合层直接调用 `plan_table_output` 配置表输出。PG core 补丁只允许非 RETURNING INSERT 走既有外部 Portal 策略，不引入 PG ModifyTable/业务 Executor。

T05 Catalog 在原持久化后端中维护不可变 URI 引用组及操作/快照关联，提供封存、原子提交与可达性围栏；不解析 manifest 或依赖 table/transaction 实现。内部 transaction 解析/验证 manifest 并登记成员，复用已登记旧组。平铺存储、seal、历史回填、提交与 GC 保留；旧平铺只读查询已退役，查询入口和拒绝契约见[Catalog 接口](compatibility/catalog.md#两层引用索引t05)，角色依赖不变。

## Worker 直接输出交接

Task 的输入由 WorkerServer 准备文件或固定 URI，`TaskInputBinding` 按端口交给 Worker adapter，adapter 负责 DuckDB 本地扫描及原生计划绑定。`master/planning/output.cpp` 在已有末端任务中检查原生输出与目标契约，不增加 Stage；`fragment_execution.cpp` 拥有原生片段的 Writer、取消回调和收尾，保持原生输出资格校验，按端口与 Single/Hash 布局写出正常片段和表候选文件；所有测试使用同一生产 Worker，表输出沿 NativeFragment 的 table_output 合同执行；`task_execution.cpp` 统一拥有候选目录、完整 Manifest、取消和原子发布；`worker/duckdb_shuffle_writer.hpp` / `duckdb_shuffle_writer.cpp` 是 Task 输出与 DuckDB 批次的明确适配层；`executor/output_writer.hpp` / `output_writer.cpp` 通过 storage_base 的增量指纹 API 在最终字节写出时生成 SHA256；该单一头文件依赖受模块检查白名单约束，不开放 executor 到 storage 执行适配层的依赖。Writer 只接收 Schema、目标路径和可选 Hash 列，以 DuckDB 批次 Hash、公共行索引工具和 Parquet copy 回调完成写出与统计；可选受管分区缓冲留在该适配内，按实例预算 spill 和逐批排空，不依赖任务协议或角色实现。任务取消衔接计算连接、Writer 连接及存储扫描会话；HDFS Task、结果消费与表 FileIO/元数据复用 storage 的 HdfsReadSession，executor 仅提供实例内文件系统注册入口；旧显式 HTTP bridge 接口已退役；WebHDFS/libhdfspp 读取后端与独立结果写入继续保留。S3 查询结果通过固定 DuckDB/httpfs 文件接口原样上传已选 Parquet，storage 提供隔离发布头及完整性校验，ResultStore 保持发布、租约、取消和回收额度权威。文件完整验收、目录提交及远程发布继续由原任务路径负责。实现与验证见[直接输出切片](../work-items/worker-direct-output.md)。

## S03 查询级输出跟踪

[OutputTracker](../../modules/query/runtime/master/src/query/output_tracker.cpp) 在内存中维护每个逻辑任务当前有效的选中输出，并提供块位置、摘要和派生统计。[StageOutputTracker](../../modules/query/runtime/master/src/query/stage_outputs.cpp) 将调度器选中的 Attempt 登记到 Tracker，供后续任务绑定输入。选中、失效与补算的职责见 [Master 状态归属](../design/master.md#master-内部状态归属)。

## 批次行分区工具

`common/partition_rows.hpp` / `modules/foundation/common/src/partition_rows.cpp` 属于 `lemo_common`，只接收 plain C++ Hash/桶号与行数，返回借用的桶内行索引。executor 编码适配消费它，不引入 Worker、计划或 DuckDB 类型依赖；`partition_rows` 测试仅链接公共基础库。它与 master 的 RDD Partition/Split 分层，完整语义、固定上游依据及未迁移范围见[分区边界](../design/execution/shuffle.md#shuffle-partition-boundaries)。

## S04 Shuffle 文件实现交接

- [ShuffleManager 与 BlockResolver](../../modules/query/runtime/master/src/query/shuffle_manager.cpp) 管理查询级 Exchange 布局，并通过 OutputTracker 解析选中的逻辑块。布局、读取和发布的职责见 [Shuffle 架构](../design/execution/shuffle.md#shuffle-架构与端到端交接)。
- [Worker Writer](../../modules/cluster/worker/src/duckdb_shuffle_writer.cpp) 与 [Parquet Writer](../../modules/engine/executor/src/output_writer.cpp) 写出候选块。Direct 保留桶文件，Consolidated 在写出多桶 Hash/Range 输出时将各桶字节流追加到端口容器。[shuffle_io.cpp](../../modules/cluster/worker/src/shuffle_io.cpp) 负责读取，并在发布前校验 Writer 提供的块回执。段索引与发布顺序见 [Shuffle 物化设计](../design/execution/shuffle.md#shuffle-materialization)。

### Worker 失联与输出失效

[Coordinator](../../modules/query/runtime/master/src/query/coordinator.cpp) 查询失联 Worker 上的选中输出，将对应生产者身份交给 [DAGScheduler](../../modules/query/runtime/master/src/query/dag_scheduler.cpp)。DAG 基于内存中的有效输出裁决失效与补算。共享生产者的下游回滚规则见 [Master 状态归属](../design/master.md#master-内部状态归属)。

## Dataset/RDD 与原生规划

物理节点目录仅维护 kind、名称及输入元数。实际构造、校验、展开和编码继续由各自节点实现裁决，不以静态列表代替能力检查或运行证据。

`plan/rdd.hpp` 定义 PhysicalRDDGraph、固定来源切片、逐端口读取及依赖域；DatasetId 是物理输出身份。PG 导出 NativeQuery，经 DuckDB LP、PhysicalPlan，由 master 展开 PhysicalRDD/Stage/Task；SourceBinding 承载来源元数据。

原生片段经固定输入重绑定后交 DuckDB 执行；`task_execution.cpp` 负责完整输出和原子发布。`PlanInputPort::read_group`保留，Task 派发继续通过 `plan_task_spec`，不另建执行协议或恢复权威。

生产固定范围 provider 归 `physical_rdd.cpp`；运行中 AQE 变换归 `adaptive/native/src/shuffle_reads.cpp`，ExecutionPlan 校验归 `plan/typed_execution.cpp`。见[物理计划设计](../design/physical-plan.md)。
已有 Exchange 的代表选择与强制校验归属见[公共基础](#公共基础)，任务展开沿选中引用裁剪重复独占分支。

table 层的显式 Parquet 列统计采集复用现有 DuckDB 依赖，不取得成本或 AQE 决策权。契约见[来源统计](../design/data-description.md#来源统计与中间关系估计)。

`query/compiled_query.hpp` 保存非 wire 的查询编译附件；`adaptive/native/src/physical_candidates.cpp` 使用冻结物理节点、既有编码/组合回调和当前物化生成候选，不保存输出选择。

`compilation/adaptive_options.hpp`（旧 master 头兼容转发）仅维护规则提交策略，NetworkOptions 携带它；`adaptive/native/src/selection.cpp::select_adaptive_plan` 组合原有纯 AQE 候选。Coordinator 继续拥有触发和持久激活交接，不在配置层、统计层或 Worker 新建计划/输出权威。当前 Join 策略由原生规划器选择，来源统计层不决策。见[优化器边界](../design/planning.md)。

当前 NativeQuery 的 Join 策略入口见 `master/planning.hpp` 与 `native_planning/query.hpp`。

`master/adaptive_diagnostics.hpp`定义有界Query-local候选/生命周期观察类型；planning纯选择器只填写候选结果，Coordinator在内存候选核验及安装位置记录结果，AdaptivePlanState持有codec校验后的独立快照；AQE telemetry 与控制计时也只保留现行记录阶段。诊断文件由Coordinator收尾尽力导出，不参与恢复读取，不增加角色/公共wire依赖。见[运行时契约](../design/master.md#aqe-候选核验和激活诊断)。

阶段统计实现归 `modules/query/adaptive/statistics/src/stage_statistics.cpp`，由 `lemo_stage_statistics` 编译，供 native 候选与运行时共同使用。原 `MaterializationState::summarize_selected` 适配已回到 master/materialization.cpp：它通过仅 friend 原缓存 owner 的 `MaterializationStatistics` 私有入口复用固定 snapshot，不能由外部 bool 或裸指针跳过完整验证。公开入口继续校验计划/凭证、完整选中 Attempt、输出布局、compact 空桶、重复路径和溢出；统计文本格式保持不变。

`lemo_cluster_client` 拥有无角色实现依赖的类型化查询/成员客户端；`plan/query_wire` / `protocol/local_plan_wire` / `protocol/worker_wire` / `transport/value_wire` 在原 owned 值与生成消息间转换。统一 gRPC channel 缓存和按端点/类别准入 `modules/foundation/transport/src/rpc_pool.cpp`、RPC 拦截与上下文 `modules/foundation/transport/src/rpc_trace.cpp` 与 transport client/server 在主C++17和独立metadata C++23各自编译，不能跨工具链链接同一对象；独立 metadata 的第三方库由 C++23 独立依赖包导入，不链接主工程的 C++17 包；准备/构建阶段及校验归属见[统一入口](../testing/runner.md)。独立metadata foundations同步补齐该源码，模块边界清单按两个工具链拥有者核对。

原生窗口帧扩展沿 frontend 的 v11 owned 值、plan codec、native_planning 原生 WindowExpression
与完整分区域证明接入，格式9/Task15 由实际图推导；无新增库依赖，见[帧扩展](sql-foundations.md)。

`plan/native_scalar.hpp` 为原生owned值的公开scalar名字/元数门禁，依赖common已有合同；
不含DuckDB类。native_planning按族构造原生表达式，私有语义占位符仍由拥有阶段控制，
见[标量接入](sql-semantics.md)。

原生集合扩展的v12查询块仍由plan/frontend拥有，native_planning将其构造为固定DuckDB
SetOperationNode并保留INTERSECT/EXCEPT闭合区域，完整Gather复用现有source producer。
format11/Task18与实际图set_operations能力归protocol，不新增角色依赖，见[集合记录](../design/planning/operators.md)。

`plan/native_aggregate.hpp`为聚合描述的公开名字/元数合同，无DuckDB依赖。
v13描述与作用域引用归plan/frontend，native_planning仅构造固定FunctionExpression；
既有Worker BoundAggregate codec/分布与partial证明保持，见[聚合记录](aggregation.md)。

原生v14 grouping_sets值与GROUPING引用继续归plan/frontend，native_planning构造原生GroupByNode
及GROUPING_FUNCTION操作符，不重写本地Expand内核。现有LogicalAggregate codec和普通组资格门禁复用，
见[分组集合记录](optimizer-framework.md#分布式-grouping-sets-与-in-表达式)。

### 查询载体与测试边界

生产查询载体为 NativeQuery，来源元数据为 SourceBinding，Worker 执行 NativeTaskFragment。Schema 的演示工厂位于 `tests/schema_fixture.hpp`；测试表达式构造器位于 `tests/expression_builders.cpp`，由 BUILD_TESTING 下的 `lemo_test_expression_builders` 提供。生产 `lemo_duckdb_types` 负责类型适配及从新建受管实例捕获的固定内置函数只读身份，NativeQuery 由原生规划链绑定和检查。

`worker/task_input.hpp` 的 TaskInputBinding 拥有端口、位置、空输入和范围描述。Task 派发通过 `plan_task_spec`，Worker 执行原生能力核对；版本、保留字段和历史载荷拒绝规则由[Task 协议](protocols/task.md)维护。

Describe、Explain 和 Fetch 使用 protobuf 错误字段及 `ResultFetchError`。StageOutputTracker 与 OutputTracker 读取 MaterializationState 独立持有并经 codec 校验的当前计划。生产 QueryService 消费 live Coordinator 返回的选中文件列表；保存计划和远端结果清单的磁盘解析分别位于 `tests/saved_artifact_fixture.hpp` 与 `tests/remote_result_fixture.hpp`。诊断文件不参与查询恢复。

### 查询提交与执行

ClusterQueryService 接收 NativeQuery 并分配服务端查询 ID，INSERT 使用 SourceBinding 目标和独立 operation ID。CLI 的 cluster-submit/cluster-sql 要求 `--native-query` 和 `--principal`；业务 SQL 的解析、权限及绑定由常驻 PG 完成。Query 持有有效原生计划，消费租约和结果 Schema 沿类型化路径处理。

LogicalPlan 保存全局来源描述；查询结果 Schema 由根 NativeQueryBlock 拥有。查询载荷使用单一当前布局，始终校验全部字段且不读取旧布局；native_analysis_only 禁止分析模板进入执行，PlanHandle 直接读取其查询的分析标志。

Coordinator 交付选中的末端结果；表写入通过 execute_table 返回选中集合交给 QueryService。WriteResult 的 operation ID 承担事务与幂等职责。查询不支持重启恢复；活查询的依赖修复归 DAGScheduler。表事务的历史日志恢复、提交和回收按其独立契约核对。

Worker 客户端与 Coordinator 通过 WorkerAttemptTimings 传递单次 Attempt 计时；日志只在诊断输出边界编码。调度服务 fixture 提交有效 NativeQuery，以测试身份选择慢任务、门闩与任务数场景。故障注入位于测试宿主，复用生产 Worker。

SchedulerBackend 提供异步任务传输；阻塞式测试 Worker 适配位于 `tests/scheduler_backend_fixture.hpp`。整结果临时表的比较实现仅位于 `modules/engine/executor/tests/output_benchmark.cpp`。

## 共用结果读取适配

`modules/query/result/src/`、`modules/query/result/include/lemo/result/` 与 `lemo_result` 拥有批次大小、最近序号重放、粘性错误和关闭取消，不拥有查询调度、Worker 注册或结果保留账本。依赖 executor、protocol 和 transport；Master 与 Worker 分别组合远端批次与本地文件读取。`modules/foundation/common/include/lemo/common/runtime_sessions.hpp` 只在调用方持有根目录进程独占锁时回收生成临时会话；持久配置、日志及表存储不在其扫描范围。

Worker 的 `modules/cluster/worker/src/shuffle_inputs.{hpp,cpp}` 拥有进程内只读输入路由及共享缓冲额度，按 artifact 读者保护同进程数据；其中 `shuffle_inputs.hpp` 保持无引擎依赖，DuckDB 文件系统工厂声明单独归 `shuffle_input_filesystem.hpp`，仅由执行适配和实现消费；transport 仅提供不强制落盘的有界块回调与本地 artifact 借用（可携带闭合不可变文件的摘要回执，身份变更拒绝复用），不理解 Task 或选择 Attempt。运行时输入绑定只在 Worker 内交接，不扩展 Task wire 或共享给 frontend。

`common/async_log.hpp` 与 `modules/foundation/common/src/async_log.cpp` 属于 `lemo_common`，只依赖标准 C++ 和已有 Threads；拥有有界诊断队列、文件句柄及输出线程，不读取调度或 Worker 状态。

QueryService 的 `.query-logs` 仅由诊断队列持有至归档/回收完成，与 Query 数据、结果配额和执行状态分离；硬链接读取入口、回收拒收和故障语义见[日志设计](runtime-observability.md)。物化的共享只读快照仅延长观察寿命，OutputTracker 的选中/失效权威不变。

内部 Task 嵌套存储描述仍归 common/schema，DuckDB 类型适配归 duckdb/types，Task/Broadcast 文本与 Protobuf 编码各沿原协议模块维护；没有引入新的模块依赖。`validate_schema` 保持公共标量边界，`validate_storage_schema` 只用于内部中间产物。STRUCT 的递归向量适配及父 NULL 路由规范化归 native_planning/state，Parquet 嵌套读写和本地计算归固定 DuckDB。详见 [Task41](protocols/task.md#task41-internal-struct)。

`common/file_segments.hpp` 只描述不可变逻辑字节到物理区间的索引与范围遍历，供输出文件适配、transport 和 Shuffle 读取复用；不含引擎、文件系统 I/O 或 Attempt 选择。实际物理读写、摘要及 reader 租约由各自原所有者承担。

`worker/shuffle_window.cpp` 管理 Task 私有 Shuffle 磁盘窗口，使用原 ShuffleReader、地址/摘要和 Worker 额度；`shuffle_inputs.cpp` 的逻辑句柄通过物理 Read 回调取得临时读者，不让 DuckDB 缓存句柄永久钉住暂存文件。窗口不持有新的 Attempt 账本或引擎计算对象。

Worker 的 `modules/cluster/worker/src/resource_configuration.{hpp,cpp}` 属于 `lemo_worker`，独立拥有资源配置状态、持久化回执与更新线程；借用 Worker 原状态锁和条件变量，通过排空、线程增长和实例配置入口连接 Task 运行时与 WorkerNode。只读快照用于原子准入和 inventory；生命周期及锁顺序见 [Worker 资源配置边界](../design/worker.md#资源配置控制器的实现边界)。

Worker 的 `modules/cluster/worker/src/task_runtime.{hpp,cpp}` 拥有回执、准入账本、队列、状态转换及取消标记，归 `lemo_worker`；`attempt_artifacts.hpp` 描述独立普通产物持有。Worker 服务通过只读账本视图及清理确认接口交接，普通文件 I/O 交给 ArtifactLifecycle；CleanupClaim 的获取和现有执行/维护线程仍在组合层。锁、通知和产物退出边界见 [Task/Attempt 运行时](../design/worker.md#taskattempt-运行时与普通产物的交接)。

Worker 的 `modules/cluster/worker/src/artifact_lifecycle.{hpp,cpp}` 归 `lemo_worker`，拥有 `AttemptArtifacts` 的私有元信息读者、暂存持有、发布与删除重试状态，以及执行作用域的 InputCleanup。TaskRuntime 提出清理需求并等待句柄退出，ResultStore 源读取通过 MetadataRead 保护；消费租约独立。原维护线程、CleanupClaim 与查询/注册协调入口不变，详见 [普通产物生命周期](../design/worker.md#普通产物生命周期与清理交接)。

`native_planning/task.hpp::NativeFilePreparation` 是 Task 内的成功元信息复用与量测容器，由 Worker 持有并沿固定输入传入；物理共享身份由 Worker 已验证块提供，绑定计划、逻辑错误归属与扫描状态不进入该缓存。详细合同见[输入准备复用](../design/worker.md#多文件输入准备与元信息复用)。

`NativeBoundaryEncoder` 与 decoder 的局部输出包装归 native_planning/state；Worker 各输出及扫描局部状态分别持有，复用描述不复用仍被引用的转换缓冲。`ShuffleReadWindow` 的空闲 LRU/有界句柄缓存仍归 Worker 私有实现；transport 的有界读缓冲不进入引擎资源治理，也不改线协议。见[执行边界开销](../design/execution/shuffle.md#执行边界开销收敛)。

`common/managed_buffer.hpp`、`common/block_sink.hpp`只拥有不可变逻辑字节的size/read、共享持有和append/seal接口，不依赖DuckDB、Task或文件。`modules/cluster/worker/src/block_store.cpp`属于`lemo_worker`，拥有输出页/磁盘预算、后台迁移、封存文件句柄与删除重试；生产spill放入原Attempt清理目录，ArtifactLifecycle在状态锁外释放块；它不管理DuckDB计算内存或选中Attempt。executor的`OutputFingerprintFileSystem`将固定DuckDB Parquet回调交给注入的sink，保留SHA256；transport持有读取接口，Worker ArtifactLifecycle仍负责发布/撤销，ResultStore仍负责独立结果保留。实际合同见[Shuffle块存储](../design/execution/shuffle.md#shuffle-block-storage)。


`modules/application/console/retention.py` 只管理本地Web会话目录的进程租约、命名范围和无主目录回收；`server.py`继续拥有查询记录、到期与HTTP读者状态及后台触发，不取得Master/Worker/业务表的结果或事务权威。文件删除在查询状态锁和namespace锁外执行，生命周期与升级条件见[控制台生命周期](../guides/deployment/console.md#console-result-lifecycle)。

Worker Shuffle 的进程内取消与代次事件由 [common/cancellation.hpp](../../modules/foundation/common/include/lemo/common/cancellation.hpp) 提供，不持有角色状态或负责资源准入。Worker 的 Attempt/loader 持有取消源，Shuffle 等待者登记通知，transport 的单次 Download 订阅 TryCancel 并排空回调；职责和锁边界见 [Worker 取消交接](../design/worker.md#shuffle-等待的取消交接)。不新增公共线协议或运行时依赖。

结果消费完成通知由frontend Session拥有，客户端沿transport的可取消unary/异步调用传递完成；ResultCursor只持有游标关闭的本地取消源，Master远端读取回调将其传到Worker客户端，不接管Worker计算。前端不链接result/Worker实现，PG backend继续独占PG API调用；见[消费事件合同](../design/frontend.md#完成通知消费背压与取消)。

### HDFS 查询结果候选边界

`storage/hdfs_writer.cpp` / `storage/hdfs_writer.hpp` 只拥有原生字节客户端、调用排空与原始读取适配；不接收 Query 身份、选择、额度和删除策略。`worker/hdfs_results.cpp` / `worker/hdfs_results.hpp` 属于 `lemo_worker`，拥有候选登记、字节计费、持有、选中结果交接和后台删除重试；ResultStore 继续拥有交付租约、游标与保留额度。未选中候选影响 Query draining，已交付租约独立。无 storage→worker 或 frontend→storage 运行库依赖；前端仅消费不含执行器的格式值头。

`modules/foundation/common/include/lemo/common/durable_metadata.hpp` 为 master/Worker 的结果元信息提供有界、带摘要的原子文件与目录同步，不保存计算 payload。master 的 `result-history` 固定成功与期限；Worker 的 `retained-results` / `hdfs-candidates` 保留已确认文件及创建意图，原维护线程执行物理删除。protocol 拥有 `ArchiveResult` 的纯元信息交接，未增加计算阶段、服务进程或 master 对 Worker 实现的依赖。

结果根的纯配置校验 `query_result_storage_root` 由 `storage/uri.cpp` 的 `lemo_storage_base` 拥有，master 不因此依赖 Worker 实现或完整远端引擎适配。

`frontend/pg/ddl.c` 归 `lemo_pg`：PG Utility、原生目录应用、投影回执、固定内部 SPI 控制目录和一个原生后台恢复进程。`frontend/pg_gateway.cpp` 通过既有异常安全 ABI/异步 RPC 交接 owned Schema 控制值；不链接 Catalog 或 Iceberg。Master 的 Schema resolver 由 CLI 入口注入，只解析来源/授权并连接元信息服务；Metadata 持有原生操作和派生客户端信封。无 Worker、Task 协议或数据计算新增边界，详见[DDL 恢复](../design/managed-tables.md#sql-新增可空列与-pg-映射恢复)。

### 共享 Shuffle 元数据归属

`plan/shared_shuffle.hpp` 维护无运行状态的生产 map 域和读取区间覆盖证明；不选择 Attempt。`master/shuffle_metadata.hpp` 从 `OutputTracker` 接纳的输出派生不可变 lease，Coordinator 控制回合发布，Cluster服务仅分页读取，注册表弱引用不延长消费者生命周期。`worker/shuffle_metadata_cache.hpp` 是1 MiB有界派生页缓存；Worker将选中位置绑定到当前 Task 的 `ShuffleTaskInputs` 逻辑集合，再交给原下载窗口/广播缓存和 `TaskInputBinding`。payload、quota、失败重算权威不迁入这些元数据组件，合同见[共享 Shuffle 依赖](../design/execution/shuffle.md#shared-shuffle-dependencies)。

计划诊断文本由`plan.cpp::describe_plan`负责Stage/Exchange汇总、有限Task样例和构造期字节预算；`query_service.cpp`分别传入EXPLAIN/查询上下文的展示预算，保留自身512 KiB回复校验。文本不提供执行状态、不会改写快照，完整Plan/Task校验仍沿原所有者。输出合同见[EXPLAIN展示](protocols/execution-plan.md#explain-display-boundary)。

`modules/application/console/diagnostics.py`消费Stage摘要的真实任务数和父依赖，旧平铺日志解析只用于历史文本兼容；`modules/application/console/plan_description.py`供PG/AQE测试共享读取摘要，完整性断言不从Task样例推断。控制台对缺失计数显示未知，查询总计读取头部`summary`并随服务响应交付，不将截断后的子集当完整任务数。

Table/Column connector 元数据接口归 Catalyst catalog（`catalog/table.hpp`、`catalog/column.hpp`、`catalog/table.cpp`），不承担数据读取或类型计算；当前实现及拒绝/待办边界见[表元数据合同](catalyst-catalog.md#table-metadata)。

TableCatalog 与 CatalogV2Util 的目录加载分派归 Catalyst catalog（`catalog/table_catalog.hpp`、`catalog/catalog_v2_util.hpp` 及对应 `.cpp`），只返回表描述；真实存储读写归 DuckDB/既有目录适配。默认异常、未接生产和DDL待办见[表加载合同](catalyst-catalog.md#table-catalog)。

DataSourceV2RelationBase/DataSourceV2Relation 为 catalog 依赖的逻辑关系节点（`catalyst/plans/logical/data_source_v2_relation.hpp/.cpp`），编译归 lemo_catalyst_analysis；不增加基础 plans 到 catalog 加载库的反向依赖，不承担 Scan 或数据计算。详见[关系描述与待办](catalyst-catalog.md#data-source-v2-relation)。

RelationResolution 的永久 V2 batch 加载/cache、TimeTravelSpec version options 与 SessionCatalog typed raw-temp 查询接缝归 lemo_catalyst_analysis；共享 TableWritePrivilege 归 Catalyst connector 描述。完整状态/未绑定目录和拒绝分支见[关系加载 owner](catalyst-catalog.md#relation-resolution)，不增加生产读取权威。

`catalyst/analysis/resolve_relations.hpp/.cpp` 归 lemo_catalyst_analysis，移植 Analyzer$ResolveRelations 的查询关系分支与 bridge 发布；不引入 Resolver 到具体数据源的特例，不安装不完整默认 Resolution 批次。当前覆盖及剩余源码分支见[规则 owner](catalyst-rules.md#resolve-relations)。

`catalyst/analysis/column_resolution_helper.hpp/.cpp` 归 lemo_catalyst_analysis，复用LogicalPlan/AttributeSeq做fixed-point共享属性解析和缺列恢复；不接管DuckDB绑定/计算，不复制single-pass NameScope状态。当前基础路径、拒绝分支和源码覆盖见[共享属性解析 owner](catalyst-rules.md#column-resolution-helper)。

`catalyst/analysis/resolve_references.hpp/.cpp` 归 lemo_catalyst_analysis，沿ColumnResolutionHelper分派引用解析，必须保留collation前置与孩子/ExprId冲突等待；`analysis/star.hpp`承载对应unresolved.scala的Star/ResolvedStar元信息描述，不引入数据执行依赖。当前覆盖及专用规则待办见[属性解析 owner](catalyst-rules.md#resolve-references)。

`catalyst/analysis/resolve_references_in_aggregate.hpp/.cpp` 归 lemo_catalyst_analysis，由ResolveReferences持有的virtual rule复用ColumnResolutionHelper/AliasHelper做分组引用与ALL推断，不构造执行状态或独立批次；错误、覆盖与剩余边界见[分组引用 owner](catalyst-rules.md#resolve-references-in-aggregate)。

Sort专用引用解析归`lemo_catalyst_analysis`，源码与待办见[ResolveReferencesInSort](catalyst-rules.md#resolve-references-in-sort)；不引入plans到analysis的反向依赖。

Analyzer默认17批顺序及具名组装工厂归`lemo_catalyst_analysis`；[完整顺序与未迁移批次门禁](catalyst-rules.md#analyzer-default-batches)由规则owner维护。类型/UDF可计算性仍归原生语义适配，不增加规则provider或第二种Batch模型。

[ResolveFunctions/FunctionResolution与SessionCatalog表达式构造](catalyst-rules.md#resolve-functions)归`lemo_catalyst_analysis`；SupportsOrderingWithinGroup为`lemo_catalyst_expressions`的header-only聚合trait，原生builder由DuckDB适配提供，analysis不依赖native编译库。

[LCA两阶段](catalyst-rules.md#resolve-lateral-column-alias-reference)：LateralColumnAliasReference为`lemo_catalyst_expressions`的header-only隐藏引用；UnresolvedHaving为`lemo_catalyst_plans`的header-only未解析LP；ColumnResolutionHelper及ResolveLateralColumnAliasReference归`lemo_catalyst_analysis`。

[聚合候选解析](catalyst-rules.md#resolve-aggregate-functions)：TempResolvedColumn为`lemo_catalyst_expressions`的header-only unary标记；ResolveAggregateFunctions/RemoveTempResolvedColumn及Analyzer清理批次归`lemo_catalyst_analysis`。原生计算、类型和排序资格仍由DuckDB适配提供。

[全局聚合入口](catalyst-rules.md#global-aggregates)：`catalyst/analysis/global_aggregates.hpp/.cpp`归`lemo_catalyst_analysis`，只将非窗口聚合 Project 提升为 Aggregate，保留源结构集合判定；不拥有函数、类型或聚合计算，默认 Resolution 尚未完成。

[位置引用解析](catalyst-rules.md#resolve-ordinals)：`catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp/.cpp`及三个位置错误工厂归`lemo_catalyst_analysis`；`analysis/unresolved_pipe_aggregate_ordinal.hpp`为`lemo_catalyst_expressions`的header-only描述。规则消费LP/表达式，不读取数据；[Grouping Sets描述](catalyst-rules.md#grouping-descriptors)已有，完整默认Resolution仍待完成。

[生成器分析](catalyst-rules.md#generator-resolution)：`catalyst/analysis/extract_generator.hpp/.cpp`、`resolve_generate.hpp/.cpp`及对应错误工厂归`lemo_catalyst_analysis`，消费既有`lemo_catalyst_expressions`的Generator元信息和`lemo_catalyst_plans`的Generate节点。只提取LP和构造输出身份，不实现UDTF计算；特殊Star/TVF节点和完整默认Analyzer待闭合。

[窗口frame与排序分析](catalyst-rules.md#window-frame-order)：`catalyst/expressions/window_functions.hpp`为`lemo_catalyst_expressions`的header-only分类/必需frame描述接口；`analysis/resolve_window_frame.hpp/.cpp`和`resolve_window_order.hpp/.cpp`及源错误工厂归`lemo_catalyst_analysis`。具体函数类型、排序与边界比较资格、计算和state由DuckDB适配拥有；具体builder、Python分类和完整默认链仍待闭合。

[窗口表达式提取](catalyst-rules.md#extract-window-expressions)：`catalyst/analysis/extract_window_expressions.hpp/.cpp`和六个源错误工厂归`lemo_catalyst_analysis`；`expressions/named_argument_expression.hpp`及WindowFunctionType为`lemo_catalyst_expressions`的header-only描述。规则消费Window LP与原生类型事实，只提取表达式/恢复输出，不拥有计算或状态；Python分类、命名签名绑定和完整默认链仍待完成。

[自然/USING连接分析](catalyst-rules.md#resolve-natural-using-join)：`catalyst/analysis/resolve_natural_and_using_join.hpp/.cpp`及USING缺列错误工厂归`lemo_catalyst_analysis`。规则消费Join/Project、resolver和metadata列扩展，保留源公共/隐藏输出；不拥有原生比较、Coalesce类型转换或Join计算，完整默认链仍待完成。

[分组集合描述](catalyst-rules.md#grouping-descriptors)：`catalyst/expressions/grouping.hpp/.cpp`归`lemo_catalyst_expressions`，持有源BaseGroupingSets/Cube/Rollup/GroupingSets及GroupingAnalytics元信息；Substitution/ResolveOrdinal消费者仍归`lemo_catalyst_analysis`。描述始终unresolved/拒绝执行，不拥有数据行生成或聚合计算；[分组展开规则主体](catalyst-rules.md#resolve-grouping-analytics)已有；位运算和生产配置接线待完成；子查询规则须显式组装。

[Grouping标记](catalyst-rules.md#grouping-markers)及`expressions/virtual_column.hpp`归`lemo_catalyst_expressions`；[Expand分组工厂](catalyst-logical-plan.md#grouping-expand-factory)的`plans/logical/grouping_expand.cpp`归`lemo_catalyst_plans`，只生成LP常量/投影元信息，不读取数据、展开行或计算聚合。gid类型来自owned属性快照，[ResolveGroupingAnalytics主体](catalyst-rules.md#resolve-grouping-analytics)已有；生产会话配置及位运算仍待闭合；子查询接缝见[递归分析](catalyst-rules.md#resolve-subquery)。

[分组展开分析](catalyst-rules.md#resolve-grouping-analytics)：`analysis/resolve_grouping_analytics.hpp/.cpp`及五个源错误工厂归`lemo_catalyst_analysis`，复用plans的Expand工厂与列/聚合解析；未迁移位运算及未配置子查询规则明确拒绝，不引入Task计算或新的状态权威。

[子查询递归分析](catalyst-rules.md#resolve-subquery)：`analysis/resolve_subquery.hpp/.cpp`归`lemo_catalyst_analysis`，只经同一Analyzer的ExecuteSameContext递归并恢复AnalysisContext；`expressions/sub_expr_utils.cpp`归`lemo_catalyst_expressions`，拥有外层引用收集与聚合混合引用拒绝，不依赖analysis链接库。Grouping HAVING消费该规则，具体子查询计算与去关联不在此模块。

[子查询输出合同](catalyst-rules.md#subquery-outputs)：`analysis/unresolved_subquery_column_aliases.hpp`为plans拥有的header-only永久描述；`analysis/resolve_subquery_column_aliases.hpp/.cpp`、`update_outer_references.hpp/.cpp`及arity错误工厂归`lemo_catalyst_analysis`。Analyzer Subquery/Once消费真实UpdateOuterReferences；single-pass分派仍未开放，不引入子查询执行或计算状态。

[ResolveWithCTE](catalyst-rules.md#resolve-with-cte)的`analysis/resolve_with_cte.hpp/.cpp`归`lemo_catalyst_analysis`，消费已有plans的WithCTE/Def/Ref/UnionLoop及列别名节点，只传播身份和降低计划；本次调用map不是运行状态或跨请求cache。递归执行归后续PP/Task机制，未新增行计算或循环调度权威。

[子查询相关性事实](catalyst-rules.md#subquery-correlation)：`expressions/sub_expr_utils.hpp`的plan-aware声明仍由`lemo_catalyst_plans`的`plans/logical/sub_expr_utils.cpp`实现；原outer-reference表达式收集实现仍在expressions库。只提取谓词/semantic分组事实，不建立第二个类型系统、子查询执行器或检查接受权威。

[子查询合法性检查](catalyst-rules.md#validate-subquery-expression)：`analysis/validate_subquery_expression.hpp/.cpp`、CheckAnalysis子查询入口及`optimizer/decorrelate_inner_query.hpp/.cpp`的canPullUpOverAgg辅助归`lemo_catalyst_analysis`。BooleanSimplification共享实现同样编入analysis，optimizer通过既有依赖复用，避免analysis反向链接optimizer；源码职责仍对应Spark同名对象，没有复制规则或引入执行依赖。完整DecorrelateInnerQuery重写仍未迁移。


[CheckAnalysis主体](catalyst-rules.md#check-analysis-body)：`analysis/check_analysis_validation.cpp`归`lemo_catalyst_analysis`，拥有固定源的有序检查和错误接受门禁；`CheckAnalysisSettings`仅借用查询级原生能力，不拥有计算/类型内核。`SupportsNonDeterministicExpression`归plans的logical_plan.hpp；GROUP BY ALL共享检查留在analysis原owner，不增加目录占位实现或模块依赖。


[CheckAnalysis检查主体](catalyst-rules.md#check-analysis-body)：`analysis/check_analysis_validation.cpp`归`lemo_catalyst_analysis`，与原生命周期实现共同拥有检查顺序、错误优先级及接受门禁。`CheckAnalysisSettings`只借用query-scoped原生能力，Analyzer透传；不链接DuckDB执行适配库或持有行计算状态。`logical_plan.hpp`的SupportsNonDeterministicExpression是plans拥有的源trait描述。GROUP BY ALL无状态检查由既有ResolveReferencesInAggregate共享，不新增目录实例。


[隐藏列输入传播](catalyst-rules.md#add-metadata-columns)：`analysis/add_metadata_columns.hpp/.cpp`归`lemo_catalyst_analysis`；`logical_plan.hpp`中的ExposesMetadataColumnsBase与既有模板共同归`lemo_catalyst_plans`，只描述通用源trait能力及节点族组合。规则消费metadata属性/ExprId/Project，不依赖V2具体实现或原生执行库；真实连接器metadata列生成仍归目录/表适配，不由规则接管。


[Optimizer主干控制](catalyst-rules.md#optimizer-framework)：`optimizer/optimizer.hpp/.cpp`、`optimizer/default_batches.cpp`及`optimizer_services.hpp`归`lemo_catalyst_optimizer`，复用原RuleExecutor与plans的LogicalPlanIntegrity，消费查询级native grouping回调；CatalogManager沿既有optimizer→analysis单向依赖持有typed身份。类内UpdateCTERelationStats复用LP统计接口，只更新编译期CTE引用统计；默认批次装配结构及14个真实规则组已接入，缺失组在装配时拒绝，完整默认执行仍待闭合；FinishAnalysis见[完整组合](catalyst-rules.md#finish-analysis-pipeline)；OptimizeSubqueries当前节点域见下节，不新增执行或AQE状态权威。


[OptimizeSubqueries](catalyst-rules.md#optimize-subqueries)：`optimizer/optimize_subqueries.cpp`归`lemo_catalyst_optimizer`，通过其所属Optimizer.execute递归，复用同库PhysicalOperation、plans Subquery包装及表达式with_new_plan。只拥有LP改写/COUNT保护与ExprId恢复，不拥有执行状态、数据计算或新的全局优化器。默认编排和DPP具体域仍待接通。


[FinishAnalysis两条前置规则](catalyst-rules.md#finish-analysis-dependencies)：`optimizer/rewrite_non_correlated_exists.hpp/.cpp`与`optimizer/pull_out_grouping_expressions.hpp/.cpp`归`lemo_catalyst_optimizer`，复用plans/expressions的正式节点、canonical identity和Rule遍历，只拥有LP改写；不拥有DuckDB计算、物化或运行状态。FinishAnalysis已接入[完整组合](catalyst-rules.md#finish-analysis-pipeline)，Task lowering仍待接入。


[PipeOperator与移除规则](catalyst-logical-plan.md#pipe-operator)：`expressions/pipe_operators.hpp`沿固定源文件提供正式LP边界及Rule声明；节点以内联UnaryNode实现复用plans，`expressions/pipe_operators.cpp`归`lemo_catalyst_analysis`，供同库ColumnResolutionHelper门禁和上层optimizer消费。保持plans/expressions基础库不反向依赖analysis；不加入本地执行后端。FinishAnalysis已有[完整组合](catalyst-rules.md#finish-analysis-pipeline)，PipeExpression分析仍待闭合。


[内联表原生求值](catalyst-rules.md#eval-inline-tables)：`analysis/resolved_inline_table.hpp/.cpp`的LP描述归`lemo_catalyst_plans`，表达式`eval_helper.hpp`仅拥有源runtime-replacement准备。`optimizer/eval_inline_tables.hpp/.cpp`归`lemo_catalyst_optimizer`，InlineTableEvaluator（声明归analysis/inline_table_backend.hpp）为整个正式表到既有LocalRelationData的共享原生边界；具体`native_planning/catalyst_inline_table.hpp/.cpp`归`lemo_catalyst_duckdb`，消费现有compiler、NativeLocalRelationData与DuckDB连接/集合。具体原生适配不反向进入Catalyst基础库，不改变服务库依赖；没有新的行codec或执行状态权威。[unresolved表独立分析规则](catalyst-rules.md#resolve-inline-tables)已有，默认Resolution组合与PG/Task仍待接入；FinishAnalysis已有[完整组合](catalyst-rules.md#finish-analysis-pipeline)。


[ResolveInlineTables](catalyst-rules.md#resolve-inline-tables)：UnresolvedInlineTable声明/实现归plans；resolve_inline_tables.hpp/.cpp中的源helper与规则归analysis。inline_table_backend.hpp拥有前/后期共享原生物化和类型适配接口；NativeInlineTableEvaluator在上层lemo_catalyst_duckdb实现二者，类型折叠与cast调用DuckDB而非C++计算。analysis不链接optimizer；EvalInlineTables只委托相同物化入口。默认Analyzer和single-pass分派仍未接入。


[查询时钟](catalyst-rules.md#compute-current-time)：expressions/current_time.hpp、time_zone_aware_expression.hpp拥有正式表达式/trait，无本地计算。analysis/resolve_time_zone.hpp/.cpp及resolver的时区验证归analysis；optimizer/compute_current_time.hpp/.cpp拥有一次快照与Literal替换/缓存规则。native_planning/catalyst_current_time.hpp/.cpp归lemo_catalyst_duckdb，读取已有DuckDB事务时间及设置、执行timezone/cast；不新增时钟状态权威或反向库链接。默认Analyzer/Optimizer和PG函数映射仍待接通。



[ReplaceCurrentLike与当前用户上下文](catalyst-rules.md#replace-current-like)：expressions/current_context.hpp、function_alias.hpp归表达式层，FunctionRegistry::func_alias引用同一tag；不新增expressions→analysis依赖。current_user_context.hpp只拥有规划线程局部元数据作用域与显式快照传递，不拥有认证/权限策略。optimizer/replace_current_like.hpp/.cpp归lemo_catalyst_optimizer，读取既有CatalogManager和当前scope并固化原生Literal；namespace格式化复用既有Identifier。PG producer、函数/adapter映射仍待接入；FinishAnalysis已有[完整组合](catalyst-rules.md#finish-analysis-pipeline)。


[SpecialDatetimeValues](catalyst-rules.md#special-datetime-values)：optimizer/special_datetime_values.hpp/.cpp归lemo_catalyst_optimizer，拥有源规则及转换器合同；native_planning/catalyst_special_datetime.hpp/.cpp归lemo_catalyst_duckdb，调用原生parser识别及原生Cast求值。规划层不做日期计算，不新增数据codec或时钟权威。Spark相对字符串兼容与额外精度仍为明确待办；FinishAnalysis见[完整组合](catalyst-rules.md#finish-analysis-pipeline)。

SQL 函数的完整元数据描述与四类正式包装节点由 `lemo_catalyst_plans` 编译（源位置保留 `catalog/`、`analysis/`），清理规则归 `lemo_catalyst_optimizer`；`lemo_catalyst_analysis` 只消费正式节点做子查询校验。TABLE 参数错误工厂为无运行依赖的结构化异常构造，不新增 plans 到 analysis 的链接边。机制与剩余范围见 [SQL 函数包装合同](catalyst-rules.md#eliminate-sql-function-node)。

View及完整CatalogTable/直接描述类型归 `lemo_catalyst_plans`；EliminateView、hint屏障和未解析View拒绝归 `lemo_catalyst_analysis`，不新增反向链接依赖。结构、适配与待办见 [View合同](catalyst-rules.md#eliminate-view)。

Transpose正式完成结果描述归 `lemo_catalyst_plans`，复用已有LocalRelationData合同；ReplaceTranspose归 `lemo_catalyst_optimizer`。无新增模块依赖边或native I/O层，原生存储仍在既有DuckDB适配器。范围与剩余生产链见 [Transpose合同](catalyst-rules.md#replace-transpose)。

AsOfJoin及query-owned表达式构造服务合同归 `lemo_catalyst_plans`；RewriteAsOfJoin归 `lemo_catalyst_optimizer`；CheckAnalysis/DeduplicateRelations分支归analysis。具体算术/比较、struct、MinBy定义/状态及容差求值归既有 `lemo_catalyst_duckdb`，不引入反向链接或计划内engine上下文，见 [AsOf合同](catalyst-rules.md#rewrite-as-of-join)。

CollationKey描述与纯语义构造接口归 `lemo_catalyst_expressions`，RewriteCollationJoin归 `lemo_catalyst_analysis`，native key准备/快照及表达式编译归既有 `lemo_catalyst_duckdb`。未新增反向链接或排序规则引擎，详见 [Collation Join合同](catalyst-rules.md#rewrite-collation-join)。

[FinishAnalysis完整组合](catalyst-rules.md#finish-analysis-pipeline)：`optimizer/finish_analysis.hpp/.cpp`归`lemo_catalyst_optimizer`，按源17步构造真实规则并显式递归Subquery；query-owned服务及HintErrorHandler生命周期留在组合层，不新增对native_planning或执行角色的反向依赖。默认Optimizer全部批次仍未组装。

[With公共表达式及改写](catalyst-rules.md#rewrite-with-expression)：`expressions/with.hpp/.cpp`归`lemo_catalyst_expressions`，只拥有作用域身份/类型附件/Unevaluable树；`optimizer/rewrite_with_expression.hpp/.cpp`归`lemo_catalyst_optimizer`，复用PhysicalAggregation、CollapseProject.is_cheap和PlanHelper，仅产生合法LP投影，不增加执行或物化职责。

[聚合规范化三规则](catalyst-rules.md#aggregate-normalization)：optimizer/eliminate_distinct、remove_literal_from_group_expressions、remove_repetition_from_group_expressions的.hpp/.cpp归lemo_catalyst_optimizer，消费plans的distinctKeys和expressions的ExpressionSet/聚合语义事实；native_planning/catalyst_aggregate在原lemo_catalyst_duckdb中提供冻结的重复敏感性，不新增反向依赖或数据计算。

[LocalRelation优化组](catalyst-rules.md#local-relation-optimizer)：analysis/update_attribute_nullability.hpp/.cpp归lemo_catalyst_analysis；optimizer/convert_to_local_relation.hpp/.cpp归lemo_catalyst_optimizer。LocalRelationEvaluator接口归plans/logical/local_relation.hpp；native_planning/catalyst_local_relation及catalyst_local_relation_eval实现归lemo_catalyst_duckdb，调用既有duckdb/local_relation_data只读批次接口（可选前缀），不增加native→optimizer依赖或新行编码。

集合运算降低的模块交接见[唯一合同](catalyst-rules.md#set-operation-lowering)：plans 定义 SetOperationBackend，optimizer 消费，既有 native 适配实现绑定；ReplicateRows 描述归 expressions，Task 内行生成仍待 execution/native 补齐。

CTE 定义谓词/裁列规则及 CleanUpTempCTEInfo 归 lemo_catalyst_optimizer，消费现有 plans 的 CTE 节点与 PhysicalOperation；不新增后端依赖或执行状态。源码和待办见[唯一合同](catalyst-rules.md#cte-predicate-column-pushdown)。

DomainJoin 描述归 lemo_catalyst_plans；DecorrelateInnerQuery 域还原与既有分析辅助共同归 lemo_catalyst_analysis，原生比较绑定通过 query-owned 回调注入，不引入 analysis→optimizer 反向链接。接口及边界见[唯一合同](catalyst-rules.md#domain-join-lowering)。

DecorrelateInnerQuery.apply 与 RewriteCorrelatedScalarSubquery 空输入共享 helper 归 lemo_catalyst_analysis，沿既有 analysis 共用 optimizer helper 的链接边界；完整 scalar Rule 见[独立合同](catalyst-rules.md#rewrite-correlated-scalar-subquery)，原生计算用 query-owned 语义服务，见[唯一合同](catalyst-rules.md#decorrelate-inner-query-apply)。

PullupCorrelatedPredicates、RewriteLateralSubquery 归 lemo_catalyst_optimizer；共享 splitSubquery helper 与空输入 helper 共同归 lemo_catalyst_analysis。消费既有 SupportsSubquery marker，不引入新的命令或后端依赖，见[唯一合同](catalyst-rules.md#pullup-lateral-consumers)。

RewriteCorrelatedScalarSubquery 规则主体归 lemo_catalyst_optimizer；evalAggregateOnZeroTups/splitSubquery 仍归 lemo_catalyst_analysis 以供既有去关联/Pullup 共用。所有空输入值由原生 evaluator 提供，不新增表达式计算层，见[唯一合同](catalyst-rules.md#rewrite-correlated-scalar-subquery)。

RewritePredicateSubquery 归 lemo_catalyst_optimizer；SubqueryExpression 的 LogicalPlan 检测 helper 定义归 lemo_catalyst_plans，通用表达式头仅声明，不建立反向链接。原生比较/First 由 query-owned 服务注入，NULL 值域资格与后续接口见[唯一合同](catalyst-rules.md#rewrite-predicate-subquery)。


[QueryExecution阶段合同](spark-plan.md#query-execution)：`execution/query_execution.hpp/.cpp`归既有`lemo_spark_execution`，复用其原有optimizer→analysis、plans及RDD依赖，不增加库或逆向边。QueryExecutionSession仅为PG会话/查询配置、cache/checker及事件所有者的typed组合接口；阶段顺序和惰性结果权威留在QueryExecution，不委托旧全局planner。SQLExecutionRDD限定配置交接已接；普通preparations静态组装与eager命令结果已加入源码，完整准备/真实会话和运行验收范围见阶段owner。


[物理准备三规则](spark-plan.md#physical-preparation-rules)：`execution/remove_redundant_projects.hpp/.cpp`、`replace_hash_with_sort_agg.hpp/.cpp`与`remove_redundant_sorts.hpp/.cpp`归`lemo_spark_execution`，只消费既有LP/PP属性和聚合描述；SortAggregateExec两字段copy留在其原类，不增加库或依赖边。计算/输出排序继续由既有`lemo_spark_task`原生区域负责；完整默认准备、未迁移节点族与生产交接见同一owner待办。


[AQE阶段与统计桥](spark-aqe.md)：`catalyst/plans/logical/logical_query_stage.hpp`及`plans/query_plan.hpp`的QueryPlanNode视图归原Catalyst plans；`execution/adaptive/query_stage_exec.hpp/.cpp`、`logical_query_stage.hpp/.cpp`归`lemo_spark_execution`。只复用原plans/optimizer/RDD依赖，Catalyst不引用execution，execution不引用master/worker。QueryStage完成通知不接管既有DAGScheduler/OutputTracker/Materialization的round、Attempt、generation及输出有效性；具体Shuffle execution-local runtime/typed completion及入口observer已接入且限定验证通过，完整Spark事件owner/context仍未接线。`rdd/map_output_statistics.hpp`归`lemo_rdd`纯metadata；`cli/native_aqe_observer.hpp`与`aqe_observer/observer.cpp`归`lemo_native_aqe_observer`，source registry/observer归`lemo_native_source_aqe_observer`，共同认证归`lemo_native_aqe_observer_common`；它们组合actual PP与既有query只读observer接口，master不反向引用Spark execution，execution不引用master；合同见[原生observer](spark-aqe.md#native-shuffle-query-stage-observer)。

首[NativeRDD AQE read-policy](spark-aqe.md#native-rdd-read-coalesce)的typed配置沿原lemo_sql_configuration，由 `lemo_native_rdd_analysis` 读取；实际PP/RDD Origin到query内ExchangeId的登记归 `lemo_native_rdd_read_domains`，最终 policy 及冻结权限的组合归 `lemo_native_rdd_graph`。AdaptiveShuffleReadPolicy/初始许可校验归 `lemo_compilation_contracts`，Coordinator仍归lemo_master；二者只消费plan纯值，不反向依赖Spark类。execution_plan_matches_validation归lemo_plan的opaque proof owner，只比较已有header/唯一Stage完整定义，不复制或序列化图，也不以缓存统计作身份。既有模块边保持，无新运行依赖、wire或状态权威。


[主计划/子查询统一复用](spark-plan.md#reuse-exchange-and-subquery)：`execution/reuse/reuse_exchange_and_subquery.hpp/.cpp`与`execution/reused_subquery_exec.hpp/.cpp`归既有`lemo_spark_execution`。只使用本库Exchange/Subquery角色及原Catalyst树/规则；apply局部canonical表没有增加跨查询runtime状态或依赖边。原生子查询结果收集、默认preparations及AQE生命周期见该owner待办。


[Limit/Offset物理节点与排序准备](spark-plan.md#limit-offset)：`execution/limit.hpp/.cpp`、`insert_sort_for_limit_and_offset.hpp/.cpp`归`lemo_spark_execution`；Project两字段copy留在basic_physical_operators原类。原生LogicalLimit lowering及region分派归既有`lemo_spark_task`的unary/region，不新增模块依赖、数据边界或C++计算内核；BasicOperators五类中间Limit/Offset选择留在既有spark_strategies；SpecialLimits与Collect/Tail/TopK永久规划描述也留在原execution模块，实际Stage/Task收集与候选合并仍见该owner待办。

[Window物理主干](spark-plan.md#window-planning)：`execution/window/{window_exec_base,window_exec,window_group_limit_exec}.hpp`及对应cpp、`execution/remove_redundant_window_group_limits.hpp/.cpp`归`lemo_spark_execution`；Window/WindowGroupLimit策略仍在SparkStrategies。WindowGroupLimit LP及PhysicalWindow提取器归`lemo_catalyst_plans`，复用header-only AnalysisException错误载体，不新增到analysis实现库的反向链接。global排名WindowExec的[首actual RDD/Task适配](rdd-core.md#native-window-rdd)已限定验证/复审，typed upper与PG global验收各归原owner；后继[Hash域兼容增量](rdd-core.md#native-hash-window-rdd)已接入且限定网络/独立复审完成：新增`spark_task/native_window_rdd.hpp/.cpp`归lemo_spark_task，typedbackend角色沿原execution接口，region.cpp复用既有native ranking bridge/Window codec；Hash body保actual inner Sort和outer Order并直接cut原HashShuffle，Binding只持原immutable Hash binding，不新增hash authority；入口WindowNode组合仍归lemo_entry，Analyzer/Optimizer read verifier归lemo_catalyst_ingress，QE保持execution层无native_planning反向链接。无新模块边或运行依赖，完整窗口域/WindowGroupLimit仍待后继。

普通聚合窗口沿既有模块边接入：`native_planning/src/catalyst_binding/catalyst_aggregate_window.cpp`及对应头归`lemo_catalyst_duckdb`，只复用已有聚合定义和原生表达式绑定；Builder/Before/After归原ingress，metadata/重绑定/完整父域证明归spark_task，QE只消费既有Catalyst类型，正式WindowSpec仍归query integration/plan。无新模块依赖、Stage类型或Worker协议；最小frame与输入范围、静态/运行证据分列于[收口owner](catalyst-rules.md#optimizer-basic-sql-closure)。 同块不同规格的稳定分组及Master WindowSpec可选routing_keys沿这些原模块承接，Worker完整逻辑分组/原协议不变，见[分组合同](rdd-core.md#native-window-spec-grouping)。 Window→上层聚合的Master AggregateSpec可选routing_keys及Single Complete沿原plan/spark_task/integration消费者承接，无新模块依赖或Worker协议，见[聚合消费者合同](rdd-core.md#native-window-aggregate-consumers)。

WGL Final → Window的父级重绑定修复仍归`spark_task/native_rdd_planning_bindings.cpp`，阶段与函数身份/预算校验归原`native_rdd_planning.cpp`；原WindowExec/候选策略、EP、Task和Worker所有权不变，无新模块依赖。源码与未运行边界见[候选owner](spark-plan.md#native-window-group-limit)。

[Window结构规则](catalyst-rules.md#window-structure-rules)：`catalyst/optimizer/{collapse_window,transpose_window,eliminate_window_partitions,limit_push_down_through_window}.hpp/.cpp`归`lemo_catalyst_optimizer`，仅消费现有Window/Project/WindowSpec和查询别名属性快照；无新模块边、数据计算或原生执行状态。

[Union与显式重分区](spark-plan.md#union-repartition)：UnionExec/CoalesceExec继续归`execution/basic_physical_operators.hpp/.cpp`的`lemo_spark_execution`，四类LP及shuffle分支选择归既有SparkStrategies；复用`lemo_catalyst_plans`的Union输出类型适配和既有ShuffleExchange描述。ordinary Union 的实际RangeDependency/NativeUnionRDD/native编译归既有lemo_spark_task，RDD→EP组合归lemo_entry，复用原UnionAll/TaskVariants而无新依赖边，限定执行见[RDD owner](rdd-core.md#native-union-rdd)；其[上方确定性P/F](rdd-core.md#native-union-consumers)兼容增量沿lemo_spark_task的actual cut/helper及原native编译、lemo_entry的LocalUnary组合与原融合，已接入且限定运行通过，无新依赖边；Coalesce正分区/no-locality Source/确定性P/F的[兼容实现](rdd-core.md#native-coalesced-rdd)沿同一lemo_spark_task拥有actual多父窄依赖及native编译、lemo_entry组合原固定输入slices，不新增依赖边、Stage或状态权威，已接入正式源码并通过限定构建/运行，审查证据及未闭合范围见原owner。

[LocalTableScan合同](spark-plan.md#local-table-scan)：`execution/local_table_scan_exec.hpp/.cpp`与`execution/stream_source_aware_spark_plan.hpp`归`lemo_spark_execution`；`catalyst/plans/logical/stream_source_aware_logical_plan.hpp`及LocalRelation第四字段归`lemo_catalyst_plans`，只携带原stream类型身份，非流式实现。`spark_task/local_table_scan.hpp/.cpp`归`lemo_spark_task`，消费既有catalyst_duckdb/NativeLocalRelationData，明确Task切片到原生输入树，不新增规划/执行反向边或数据codec。

[EmptyRelation合同](spark-plan.md#empty-relation)：`catalyst/plans/logical/empty_relation.hpp/.cpp`归`lemo_catalyst_plans`；`execution/empty_relation_exec.hpp/.cpp`及BasicOperators分支归`lemo_spark_execution`；`spark_task/empty_relation.hpp/.cpp`归`lemo_spark_task`。前两层仅保留原LP/schema/身份与保护，后者构造DuckDB原生空结果；无新反向依赖、数据codec或Stage/RDD权威。

[Range实施前对应](spark-plan.md#range-port-map)固定源LP/RangeExec/分区与native生成的原职责及测试。Range LP的`logical/range.hpp/.cpp`归lemo_catalyst_plans，`execution/range_exec.hpp/.cpp`与策略归lemo_spark_execution；显式分片原生输入接口见下项；RDD展开尚未接通，旧排序Range Shuffle不是该算子的实现。无新依赖边，session/context/scheduler仍拥有缺省并行度来源。

[Range原生Task输入](spark-plan.md#range-port-map)：`spark_task/range.hpp/.cpp`归`lemo_spark_task`，消费已选RangeExec分片及共享Task index域，构造原生参数/生成/顺序树，不新增依赖边、Task分区权威或C++生成内核。

[Partitioner控制合同](rdd-core.md#partitioner-control)：`rdd/partitioner.hpp/.cpp`和`rdd/shuffle_handle.hpp`归`lemo_rdd`；ShuffleHandle保留源shuffle命名空间，RDDNode增加源可选partitioner getter，无新模块依赖。控制key只供源接口适配，不是数据行模型或生产逐行Shuffle路由。

[PartitionPruningRDD lineage](rdd-core.md#partition-pruning-lineage)仍归标准库 lemo_rdd；分区/compute 从基类实际依赖快照读取，子类不保第二份强 dependency。Range entry 只消费原 parentSplit/依赖，未加 checkpoint provider、角色依赖或运行状态权威；源码未运行验收。

[ShuffleDependency控制注册](rdd-core.md#shuffle-dependency-registration)：`rdd/shuffle_dependency.hpp`及`rdd/shuffle_services.hpp`归lemo_rdd，SparkContext角色getter留在rdd_base.hpp。仅迁入源控制对象/角色接口，不反向依赖master、worker、DuckDB或旧Shuffle；真实provider和Stage/IO消费者仍待接线。

[原生Task与Shuffle批次交接IT](spark-plan.md#native-task-shuffle-handoff)：`modules/engine/duckdb/tests/spark_shuffle_output_test.cpp`仅测试制品组合lemo_spark_task与lemo_worker/executor，无新增生产模块依赖；Worker仍不消费新全局PP，不能把测试链接当成生产接线。

Executor的NativeQueryStream归`executor/native_plan.hpp`与`modules/engine/executor/src/native_plan.cpp`，只拥有本地查询及原生批次租约，不依赖RDD/全局规划；合同和待接消费方见[原生拉取接口](spark-plan.md#native-query-stream)。

`rdd/shuffle_writer.hpp`、`shuffle_metrics.hpp`、`map_status.hpp`及`shuffle_write_processor.hpp/.cpp`归标准库`lemo_rdd`，分别对应源writer、reporter、输出状态抽象和processor生命周期；IteratorNode为typed Iterator的擦除视图，无批次编码或后端依赖。默认metrics已接同一TaskMetrics对象；实际采集/push/native backend未接范围见[writer合同](rdd-core.md#shuffle-write-processor)。

`task_backend/native_iterator.hpp/.cpp`归`lemo_task_backend`：完整native Task结果流到标准Iterator<DataChunk>及TaskContext资源清理的后端适配，仅依赖`lemo_rdd`、`lemo_executor`。源include和CMake传递依赖检查禁止全局规划/角色库进入该适配；Worker生产入口未切换。数据所有权、中断与未接主干见[原生Task迭代合同](spark-plan.md#native-task-iterator)。

`rdd/storage_level.hpp/.cpp`归标准库`lemo_rdd`，对应源StorageLevel/Mapper/MemoryMode元信息与intern身份；`rdd/rdd.hpp`的非缓存/检查点iterator选择不拥有计算内核。缓存后端/persist未接边界见[RDD选择合同](rdd-core.md#rdd-iterator-selection)。

RDD<T>的persist/cache/unpersist及SparkContext/ContextCleaner注册角色仍归`lemo_rdd`，只标记存储意图和委托注册/解除；源顺序与未安装provider的拒绝见[持久化控制](rdd-core.md#rdd-persistence-control)。本批不新增数据缓存或实际块移除实现。

`scheduler/stage_info.hpp/.cpp`和`task_location.hpp/.cpp`归标准库`lemo_scheduler_core`，只依赖`lemo_rdd`；`rdd/rdd_info.hpp/.cpp`及`deterministic_level.hpp`归`lemo_rdd`。来源、字段与未接Stage/RDD工厂边界见[Stage结构与元数据](spark-scheduler.md)。这些记录不存Stage/Job回指，也不是第二份输出选择事实。

`rdd/rdd_base.hpp`与`rdd/rdd.cpp`的barrier/确定性lazy派生归`lemo_rdd`，仅依赖既有ShuffleDependency擦除视图和Partitioner元数据，不承担计算、调度或恢复接纳；[资格合同与未接特例](rdd-core.md#rdd-properties)。

`rdd/accumulator.hpp`、`rdd/accumulable_info.hpp`与`rdd/accumulator.cpp`归标准库`lemo_rdd`，分别保留util与scheduler源命名空间。后者是低层累加器返回的观察值，`lemo_scheduler_core`继续单向依赖rdd；不引入scheduler执行反向依赖。typed/erased metric身份与原对象弱表见[累加器合同](rdd-core.md#accumulator-core)，不用于业务行或Task传输codec。

`rdd/task_metrics.hpp`、`rdd/internal_accumulator.hpp`与`rdd/task_metrics.cpp`归`lemo_rdd`标准库leaf，保留源executor/根命名空间类型。TaskContext与默认Shuffle reporter直接委托同一指标对象；[指标注册/重建与未接边界](rdd-core.md#task-metrics)为唯一owner，不引入独立指标事实或业务数据表示。

`native_planning/catalyst_query.hpp/.cpp`归独立`lemo_catalyst_ingress` backend adapter，依赖永久Catalyst analysis/duckdb语义库和owned query描述库；核心Catalyst不反向依赖ingress，PG frontend不链接此库。禁止旧全局planner、executor或角色依赖。其[直接LP交接及Table元数据边界](planning-kernel.md#catalyst-query-ingress)不代表Scan provider或生产入口已完成。

`rdd/event_loop.hpp`保留源`lemo::util`命名空间，归标准库`lemo_rdd`；单事件线程、源stop语义和新增native退出围栏见[EventLoop合同](spark-scheduler.md#event-loop)。只围栏本工具的start/post/stop/事件回调，不替代运行scheduler对RPC/future/Task的退出接线；不新增引擎或角色依赖。

`rdd/call_site.hpp`和`rdd/operation_scope.hpp/.cpp`归标准库`lemo_rdd`，分别保留util与rdd源命名空间；[创建来源值合同及未接入口](rdd-core.md#rdd-provenance)不新增JSON/引擎依赖，RDDInfo.scope持真实永久类型。

`rdd/local_properties.hpp`与`rdd/spark_context.cpp`归标准库`lemo_rdd`；TaskContext的旧嵌套类型保留为同一属性类的别名。SparkContext只新增源读写/CallSite helpers和宿主角色，不新增线程属性provider、引擎或角色依赖；[边界与未接主干](rdd-core.md#context-properties)。

`rdd/spark_env.cpp`和`rdd/rdd_info.cpp`归标准库`lemo_rdd`；源进程环境slot、RDD构造来源、擦除storage getter与观察工厂见[创建捕获/工厂](rdd-core.md#rdd-info-factory)。不依赖角色库、不复制输出/存储权威；生产环境安装、scope JSON及native来源/类名绑定仍待接。

`scheduler/stage.hpp`、`result_stage.hpp`、`shuffle_map_stage.hpp`、`active_job.hpp`、`job_listener.hpp`和`stage.cpp`归`lemo_scheduler_core`；`rdd/map_output_tracker.hpp`为`lemo_rdd`标准库读角色。永久节点/attempt、构造语言适配及尚未启用的生产回链入口见[Stage core](spark-scheduler.md#stage-core)，不新增输出事实或旧master反向依赖。

`rdd/executor_resource_request.hpp`、`task_resource_request.hpp`、`resource_profile.hpp/.cpp`及`resource_profile_manager.hpp`归标准库`lemo_rdd`，保留源`lemo::resource`命名空间。RDD持资源描述原对象并委托Context登记角色；[源身份/发布顺序及未接manager](rdd-core.md#resource-profile)为唯一合同owner。它们不新增资源接纳/输出选择权威，不依赖旧master、角色库或DuckDB内存管理器。

`configuration/spark_conf.hpp/.cpp`归标准库`lemo_configuration`，保留源`lemo::ReadOnlySparkConf/SparkConf`层次与settings所有权；只链接Threads，不反向依赖RDD、Catalyst、引擎或服务角色。include与CMake约束均限制该leaf；[固定配置合同](rdd-core.md#spark-conf)及[Reader/Entry与未接主干](rdd-core.md#config-reader-entry)为唯一owner。当前未安装生产消费者，不将测试装配等同会话或资源配置接线。

`configuration/config_provider.hpp/.cpp`、`config_reader.hpp/.cpp`和`config_entry.hpp/.cpp`同归`lemo_configuration`。Provider、prefix绑定和全局Entry registry只保存配置元数据，lazy reader由原SparkConf拥有；ReadOnly typed读取桥不引入行值codec或运行状态。注册/构造的必要C++适配、全局强根及生产消费者限制归[同一owner](rdd-core.md#config-reader-entry)。

`configuration/config_builder.hpp/.cpp`和`config_helpers.hpp`归同一标准库`lemo_configuration`，构造既有typed Entry、持原Builder父对象并保留源默认/校验/onCreate顺序；[装配合同、首批类型域和未接分支](rdd-core.md#config-builder)为唯一owner。它们不拥有另一个配置registry，也不引入DuckDB、RDD或服务角色依赖。

`configuration/byte_unit.hpp/.cpp`、`java_utils.hpp/.cpp`（仅字节解析）和 `number_format_error.hpp` 同归 `lemo_configuration`。它们保留源单位转换与错误类别，由 ConfigHelpers/Builder 消费；不引入 RDD、网络数据面或 DuckDB 内存治理职责，详细边界归[配置 owner](rdd-core.md#config-builder)。

`rdd/task_resource_requests.hpp`、`executor_resource_requests.hpp`与`resource_requests.cpp`归`lemo_rdd`，保存请求元数据/快照，单向链接`lemo_configuration`复用固定JavaUtils字节解析。configuration仍禁止反向依赖RDD，RDD仍不链接DuckDB或角色实现；这不是Task内存治理或第二份资源准入状态。源ConcurrentHashMap的native锁/快照适配、真实profile夹具及未接默认工厂见[资源 owner](rdd-core.md#resource-profile)。

`configuration/java_number_parsing.hpp/.cpp`与`spark_exception.hpp`归`lemo_configuration`，分别作为Scala Java原语的native解析接缝与message/cause异常角色；不引入JVM依赖或第二份registry。`rdd/resource_utils.hpp/.cpp`归`lemo_rdd`，仅迁入配置元数据/需求转换，复用同一SparkConf及请求容器；不接管发现脚本、集群分配或DuckDB内存。正确性边界与待办归[资源配置 owner](rdd-core.md#resource-configuration)。

`configuration/internal_config.hpp/.cpp`与`python_config.hpp`归`lemo_configuration`，分别保留原package/Python singleton、当前已迁移typed声明、一次初始化及唯一registry身份；不引入第二个默认配置模型。`rdd/default_resource_profile.cpp`与`utils.hpp/.cpp`归`lemo_rdd`，SparkContext的原生环境回退保留在`spark_context.cpp`。默认summary/profile缓存、源失败窗口、monitor与生命周期适配归[原owner](rdd-core.md#default-resource-profile)；它们不依赖角色库或DuckDB内存治理。

`configuration/tests_config.hpp`及原`internal_config.cpp`中的Tests singleton归`lemo_configuration`，Package动态声明沿原模块扩充。`rdd/resource_profile`的slots/cache与`modules/query/rdd/src/resource_arithmetic.hpp`内部JVM运算接缝、ResourceUtils浪费校验仍归`lemo_rdd`；SparkEnv新增只读conf角色无provider即拒绝。native monitor/缓存失败与生命周期合同归[slots owner](rdd-core.md#resource-slots)，未新增集群准入权威或DuckDB内存职责。

`configuration/spark_env_utils.hpp`归`lemo_configuration`，复用原SystemProvider表达进程属性绑定；Utils保留源trait继承。`rdd/resource_profile_manager.hpp/.cpp`归`lemo_rdd`，拥有源profile ID索引/门禁与锁外limiting/post；`rdd/spark_listener.hpp`承载低层事件描述，`live_listener_bus.hpp/.cpp`已实现完整内部buffer/COW多队列组合，保留scheduler命名空间而不反向依赖scheduler-core。真实MetricsSystem/Context宿主安装和退出围栏仍未接；manager原角色夹具与当前真实bus消费者分别见[资源owner](rdd-core.md#resource-profile-manager)和[bus owner](spark-scheduler.md#live-listener-bus)。


`configuration/time_unit.hpp/.cpp`归既有`lemo_configuration`，仅表达时间单位转换；`rdd/listener_bus.hpp`、`spark_listener_bus.hpp`、`listener_timer.hpp`与`thread_interruption.hpp`归`lemo_rdd`低层事件/分发与指标角色。SparkListener签名保留scheduler命名空间，不引入rdd反向依赖scheduler-core。EventLoop与ListenerBus共享原中断异常身份；当前线程中断不提供另一个调度取消权威。完整异步bus、metrics/Context装配及未实现事件域见[分发owner](spark-scheduler.md#listener-bus)，不以接口存在表示生产接入。


`rdd/{metric,clock,counter,ewma,moving_averages,exponential_moving_averages,meter}.hpp`与`modules/query/rdd/src/metrics.cpp`归既有`lemo_rdd`指标依赖层，仅依赖标准库与已有configuration/TimeUnit；其源为Spark固定的Metrics4.2.30。没有新增服务、状态权威或DuckDB Task内内存管理。当前真实内部组合与未接异步bus/宿主边界见[原owner](spark-scheduler.md#listener-metrics-foundation)，不把源码接口或测试实例当作生产装配。


`rdd/{snapshot,weighted_snapshot,sampling,reservoir,exponentially_decaying_reservoir,histogram}.hpp`及原`listener_timer.hpp`归`lemo_rdd`；对应四个实现文件与私有`modules/query/rdd/src/metric_primitives.hpp`仅服务框架指标，不参与DuckDB业务计算/Task内spill。Timer对原Meter/Histogram/Clock及Context的强持有、原采样重标定与并发map的native表达见[同一指标owner](spark-scheduler.md#listener-metrics-foundation)。指标registry已按原源码迁入且只拥有该Source的诊断事实，不拥有Task输出或资源选择权威；这些源码不表示完整异步bus已装配。


`rdd/{metric_set,metric_filter,metric_registry_listener,metric_registry,gauge,metrics_source,live_listener_bus_metrics}.hpp`及两个对应cpp归既有`lemo_rdd`，仅向下依赖configuration/std；新增原maxListenerClassesTimed声明归`lemo_configuration`。MetricMapView是同一registry存储的只读语言接缝，Source的live镜像/强持有及尚未接入的异步宿主归[原owner](spark-scheduler.md#listener-metrics-registry)；不新增服务、SQL类型系统或输出权威。

`rdd/{thread_context,dynamic_variable,native_daemon_thread}.hpp`、对应cpp及`live_listener_bus.cpp`归既有`lemo_rdd`，仅依赖std和既有rdd角色；不依赖执行引擎，不增加SQL数据层serde。Scala与native线程适配范围和未安装宿主见[scheduler owner](spark-scheduler.md#listener-thread-context)。

`rdd/async_event_queue.hpp/.cpp`、`rdd/control_throwable.hpp`归既有`lemo_rdd`；queue向下复用configuration、ListenerBus/metrics/native thread，不依赖引擎/旧scheduler。原容量/exitTimeout声明归`lemo_configuration`；Utils错误出口及Context/LiveListenerBus原角色接缝留同模块，生产宿主未装配。合同与适配见[AsyncEventQueue owner](spark-scheduler.md#async-event-queue)。

`rdd/live_listener_bus.hpp/.cpp`为实际COW多队列/启动前缓冲组合，`rdd/metrics_system.hpp`现含原来源登记/命名/查询类（原启停内部机制已接、生产宿主尚缺），`rdd/timeout_exception.hpp`为超时类别语言桥，均归`lemo_rdd`。不新增引擎依赖或第二指标/队列索引；MetricsSystem完整类与Context生产安装尚未迁完，见[bus owner](spark-scheduler.md#live-listener-bus)。

`rdd_base.hpp`的SparkContext原stopInNewThread由`rdd/spark_context.cpp`实现，同模块复用NativeDaemonThread并强持同一Context；Logging桥不增加执行层依赖或第二关闭权威。完整stop主体/marker guard与应用宿主仍未接，见[Context退出owner](spark-scheduler.md#context-stop-thread)。

`lemo/scheduler/dag_scheduler_event.hpp`归既有`lemo_scheduler_core`，只依赖同模块Stage/Job引用与`lemo_rdd`类型；Task等未迁peer保持forward引用，不链接旧master/引擎，不创建第二调度协议或输出事实。原节点字段/生命周期范围及未接processor见[事件owner](spark-scheduler.md#dag-events)。

`scheduler/task_info.hpp/.cpp`、`task_locality.hpp`、`task_state.hpp`和`executor_loss_reason.hpp/.cpp`归既有`lemo_scheduler_core`；`rdd/executor_exit_code.hpp`、`spark_exit_code.hpp`归标准库`lemo_rdd`低层常量，不改变源命名空间，不建立到执行引擎/旧master的依赖。元数据身份、语言适配及未接真实Task/handler范围见[调度owner](spark-scheduler.md#task-metadata)。

`scheduler/task_set.hpp`归既有`lemo_scheduler_core`，仅持有Task前置类型、原LocalProperties与阶段/资源/Shuffle标识；DAGEvent消费同一描述，不建立运行状态或wire协议。Task运行前置与日志辅助待办归[调度owner](spark-scheduler.md#task-set)。

`rdd/metrics_system.hpp/.cpp`、`metrics_config.hpp/.cpp`归既有`lemo_rdd`，只依赖原MetricRegistry、Source、配置和字符串Properties；原Package新增三个声明归`lemo_configuration`。TaskContextImpl只委托同一MetricsSystem查来源，不增加调度、执行内核或另一注册事实。来源域与未支持应用生命周期归[调度owner](spark-scheduler.md#metrics-system-sources)。

`rdd/metrics_sink.hpp`、`static_metrics_sources.hpp/.cpp`归既有`lemo_rdd`，typed native类构造只代替反射入口，不掌握来源/sink列表。MetricsSystem原列表、running与report/stop顺序仍为唯一控制，默认servlet/宿主未安装。合同与验证域归[生命周期owner](spark-scheduler.md#metrics-system-lifecycle)。

`scheduler/task.hpp/.cpp`归既有lemo_scheduler_core，单向消费rdd TaskContext/TaskMetrics/Accumulator及同模块TaskLocation；TaskSet/Event只持同一原Task引用，不链接引擎/旧master或产生新Task wire协议。run和metrics恢复仍拒绝未装的宿主，合同与待办见[原Task owner](spark-scheduler.md#task-core)。

[ReplaceNullWithFalseInPredicate](catalyst-rules.md#replace-null-predicate-qualification)：`catalyst/optimizer/replace_null_with_false_in_predicate.hpp/.cpp`归`lemo_catalyst_optimizer`，消费既有LP/原生表达式元信息，仅改写描述，无新增模块边或计算状态；DML/高阶谓词待原永久节点接入。

[SQLConf注册/实例核心](catalyst-catalog.md#sqlconf-core-port-map)：`sql/internal/sql_conf.hpp/.cpp`与私有metadata.inc归独立`lemo_sql_configuration`，初批仅链接configuration，本批按Task配置合同单向链接`lemo_rdd`；configuration/RDD禁止反向包含SQL/Catalyst，Catalyst为SQLConfHelper公开链接SQL配置角色。ConfigEntry两个泛型擦除virtual仍归configuration，无另一默认值/解析权威。TaskContext/provider与SQLConfHelper已有真实框架夹具；生产Task/Session与Analyzer等仍未接入，不把模块定义当集成证明。

[SQLConf Task/作用域](catalyst-catalog.md#sqlconf-core-port-map)：`sql/internal/read_only_sql_conf.hpp/.cpp`与`sql_conf_scope.cpp`归lemo_sql_configuration；`catalyst/sql_conf_helper.hpp`归lemo_catalyst。TaskContext的shared所有权能力仍归lemo_rdd，只支撑原引用生命周期，不新增SQL配置状态或执行权威。

[SQLExecutionRDD](spark-plan.md#sql-execution-rdd)：`execution/sql_execution_rdd.hpp/.cpp`、`sql_execution.hpp/.cpp`及`execution/ui/sql_execution_events.hpp`归lemo_spark_execution；QueryExecution的typed SQLConf、Context与活动Session仍在同一QueryExecutionSession。SQLExecution借现有host service保存query-owned登记、沿同一LiveListenerBus发布事件，捕获线程上下文经宿主executor交接；不增加线程池、Task/Shuffle/提交权威或lemo_rdd到SQL的反向边。生命周期已加入源码，生产装配和验证限制见[阶段owner](spark-plan.md#query-execution)。

[SQL API配置层次](catalyst-catalog.md#sql-api-配置层次与-typed-声明)：`sql/internal/sql_api_conf.hpp`、`sql_api_conf_helper.hpp`、`sql_conf_module.hpp`及对应两个cpp、canonical `sql/internal/legacy_behavior_policy.hpp`归`lemo_sql_configuration`；SQLConf继承API，原Catalyst枚举头仅类型别名。配置层仍只单向依赖configuration/RDD，以前置声明持有真实DuckDB类型引用，不导入SDK/引擎依赖。API getter与17项typed声明已有真实SQLConf/Task配置夹具，真实PG/session/native语义接线仍待原owner。

[SparkOptimizer与ExperimentalMethods](catalyst-rules.md#spark-optimizer)：`execution/spark_optimizer.hpp/.cpp`、`execution/experimental_methods.hpp/.cpp`归`lemo_spark_execution`，复用原Catalyst Optimizer、OptimizerServices与规则；ExperimentalMethods保留源sql命名空间但属于上层组合角色，不放入低层SQL configuration目录。不新增CMake依赖边；core默认批次仍在必要规则缺失处明确拒绝。

[InferWindowGroupLimit及原五规则组](catalyst-rules.md#infer-window-group-limit)：`catalyst/optimizer/infer_window_group_limit.hpp/.cpp`归`lemo_catalyst_optimizer`，SizeBased/RankLike/RowNumberLike分类归`lemo_catalyst_expressions`，原批次仍由`execution/spark_optimizer.cpp`归`lemo_spark_execution`组装。OptimizerServices增加同一查询的阈值与native evaluator/Least binder，父Optimizer只暴露其已有Count折叠保护的只读访问，不新增配置权威、CMake依赖边或计算职责。

[CTE原收尾降低](catalyst-rules.md#replace-cte-ref-with-repartition)：`catalyst/optimizer/replace_cte_ref_with_repartition.hpp/.cpp`归`lemo_catalyst_optimizer`，复用既有analysis DeduplicateRelations；原末尾Once批次仍由`lemo_spark_execution`的SparkOptimizer组装。使用现有PartitionExpressionOptions及LP/PP Exchange/reuse角色，无新增CMake依赖或CTE调度/数据状态权威。


[First→NthValue 窗口改写](catalyst-rules.md#optimize-window-functions)：`catalyst/optimizer/optimize_window_functions.hpp/.cpp` 归 `lemo_catalyst_optimizer`；`catalyst/expressions/nth_value.hpp/.cpp` 及 WindowFunction virtual trait 合同归 `lemo_catalyst_expressions`；`native_planning/catalyst_value_window.hpp/.cpp` 与原 aggregate owner 的 `native_first_ignore_nulls` 归 `lemo_catalyst_duckdb`。服务由 OptimizerServices 查询快照注入，不新增模块或反向依赖；DuckDB 继续独占窗口计算、状态及 spill。


[PushFoldableIntoBranches/SupportedBinaryExpr](catalyst-rules.md#push-foldable-into-branches)：`catalyst/optimizer/push_foldable_into_branches.hpp/.cpp`归`lemo_catalyst_optimizer`，消费原 If/CaseWhen、函数分类及 with_new_children；当前为右侧求值资格待决定的候选，不能视为已验证安全规则；不新增模块或原生反向依赖，无 C++ 计算或状态职责。


[HandleSpecialCommand命令分析边界](catalyst-rules.md#handle-special-command)：`plans/logical/command.hpp` 的 AnalysisOnlyCommand 与 `v2_commands.hpp` 的 KeepAnalyzedQuery 为 `lemo_catalyst_plans` 永久角色；`analysis/handle_special_command.cpp` 为 `lemo_catalyst_analysis` 的私有 Analyzer 同owner规则和原Once批次。plans只前向声明AnalysisContext，无实现反向依赖、第二校验权威或执行职责；既有`plans/normalize_plan.cpp`同步消费KeepAnalyzedQuery的固定源store分支，刷新归一后的保存查询。


[EventTimeWatermark两节点及原批清理](catalyst-rules.md#eliminate-event-time-watermark)：`plans/logical/event_time_watermark.hpp/.cpp`归`lemo_catalyst_plans`，只拥有逻辑身份、输出列注释及固定水印delay规划策略，采用原生interval字段，无SQL逐行计算；`analysis/eliminate_event_time_watermark.hpp/.cpp`归`lemo_catalyst_analysis`，原Analyzer Once工厂真实消费。无新模块、反向依赖或流式运行设施。


[ResolveUpdateEventTimeWatermarkColumn](catalyst-rules.md#resolve-update-event-time-watermark-column)：`analysis/resolve_update_event_time_watermark_column.hpp/.cpp`归`lemo_catalyst_analysis`，复用既有plans水印节点、collect与同库QueryCompilationErrors错误工厂，无新模块/反向依赖/原生执行职责。


[IF EXISTS命令与Post-Hoc组](catalyst-rules.md#resolve-commands-with-if-exists)：NoopCommand/UncacheTable/DropFunction及UnresolvedFunctionName在既有v2_commands、v2_resolution_plans头/实现中归`lemo_catalyst_plans`；`analysis/resolve_commands_with_if_exists.hpp/.cpp`、原Analyzer工厂和同CatalogManager的CheckAnalysis诊断归`lemo_catalyst_analysis`。不新增模块、第二目录状态或命令执行器；plans仍仅前向声明AnalysisContext。


[字段名称占位解析](catalyst-rules.md#resolve-expressions-with-name-placeholders)：NamePlaceholder/CreateStruct在既有`expressions/complex_type_creator.hpp/.cpp`归`lemo_catalyst_expressions`，只构造长期描述；`analysis/resolve_expressions_with_name_placeholders.hpp/.cpp`归`lemo_catalyst_analysis`。原生名称/结果类型绑定和计算仍由既有`lemo_catalyst_duckdb`负责，无新模块或反向依赖。ArraysZip描述/绑定与生产registry入口仍留原owner。


[UpCast原描述与解析](catalyst-rules.md#resolve-up-cast)：UpCast在既有`expressions/cast.hpp/.cpp`归`lemo_catalyst_expressions`；`analysis/up_cast_resolution.hpp/.cpp`与`resolve_up_cast.hpp/.cpp`归`lemo_catalyst_analysis`，原错误工厂继续归同库。Native资格`qualify_up_cast`及绑定复用`lemo_catalyst_duckdb`的CatalystExpressionCompiler；analysis仅接收查询能力，不反向链接engine或复制类型优先级。无新模块/执行阶段/数据协议。


[随机种子规划与比较](catalyst-rules.md#resolve-random-seed)：`expressions/random_expressions.hpp/.cpp`与源命名`analysis/unresolved_seed.hpp`的UnresolvedSeed实现归`lemo_catalyst_expressions`，提供单Expression基类的RDG/UnaryLike及seed复制身份；`analysis/resolve_random_seed.hpp/.cpp`和Analyzer所持规则归`lemo_catalyst_analysis`；NormalizePlan的三分支仍在既有plans库，不反向链接analysis或native。规划生成器只分配计划seed，不承担DuckDB随机值/Task状态。无新模块、执行阶段或数据协议。


[查询参数模块](catalyst-rules.md#query-parameters)：源单文件parameters.scala按既有C++库职责拆分，`analysis/parameter.hpp`及`expressions/parameters.cpp`归`lemo_catalyst_expressions`；`analysis/parameterized_query.hpp`及`plans/logical/parameterized_query.cpp`、Command中的SupervisingCommand归`lemo_catalyst_plans`；`analysis/parameters.hpp/.cpp`及CheckAnalysis原错误分支归`lemo_catalyst_analysis`。plans只存值表达式/参数元信息，不反向链接分析执行、native连接或引入新模块；真实计算沿既有DuckDB适配。


DateAdd/DateSub 永久描述归 `lemo_catalyst_expressions`；ResolveBinaryArithmetic 与 BinaryArithmeticWithDatetimeResolver 原分派归 `lemo_catalyst_analysis`；DATE 天数原生组合扩展既有 `catalyst_arithmetic.cpp` / `lemo_catalyst_duckdb`。依赖方向不变，合同与待办见[日期节点 owner](catalyst-expressions.md#date-days)及[分析规则 owner](catalyst-rules.md#resolve-binary-arithmetic)。


DateTimeOperations / AnsiDateTimeOperations 及 TypeCoercionHelper 对应日期 helper 归 `lemo_catalyst_analysis`，复用现有 TypeCoercionRule、CombinedTypeCoercionRule 与 CastSupport；native Cast 绑定仍由调用方提供，不新增引擎依赖方向或计算模块。[合同/剩余分支 owner](catalyst-rules.md#datetime-operations-coercion)。


ImplicitTypeCasts/ImplicitTypeCoercion 归 `lemo_catalyst_analysis`；`native_planning/catalyst_type_coercion.hpp/.cpp` 是 `lemo_catalyst_duckdb` 的查询原生provider，消费规划侧header定义的服务合同，复用既有Cast绑定，不使analysis依赖连接/引擎执行器。输入约束alternatives是只读元信息；详细合同与待办见[原类型规则owner](catalyst-rules.md#implicit-type-coercion)。


CaseWhenCoercion/IfCoercion及各自helper归 `lemo_catalyst_analysis`，继续复用TypeCoercionRule/Combined/CastSupport。`catalyst_type_coercion.cpp`在 `lemo_catalyst_duckdb` 提供原生条件类型绑定服务，source helper不依赖引擎连接/执行器。[合同、literal上下文与剩余资格](catalyst-rules.md#conditional-type-coercion)。


InConversion/InTypeCoercion 归 `lemo_catalyst_analysis`，沿 TypeCoercionRule/Combined；native IN 列表与子查询的公共类型和 Cast 服务归既有 `lemo_catalyst_duckdb`，只返回绑定服务而不反向链接 analysis 实现。已有 bind_in/bind_in_subquery 与 RewritePredicateSubquery 是显式准备及后继消费者。[合同、证据与未闭合边界](catalyst-rules.md#in-type-coercion)。


WindowFrameCoercion/WindowFrameTypeCoercion归 `lemo_catalyst_analysis`，沿TypeCoercionRule/Combined/CastSupport；原生Cast资格由既有 `lemo_catalyst_duckdb` 返回服务，frame/order/RANGE证明仍由既有compiler准备，不反向链接analysis实现。[原单排序键RANGE合同、附件失效及未验证执行边界](catalyst-rules.md#window-frame-type-coercion)。


FunctionArgumentConversion/FunctionArgumentTypeCoercion归 `lemo_catalyst_analysis`；查询native公共类型/Cast服务归既有 `lemo_catalyst_duckdb`，保留原TypeCoercionRule/Combined以及一般common和Least无字符串提升两种职责。数组/Map/Coalesce沿既有compiler，Least/Concat沿各自原生准备，不新增反向依赖。[五类源分支、真实消费者及完整helper待办](catalyst-rules.md#function-argument-type-coercion)。


ConcatCoercion/ConcatTypeCoercion归 `lemo_catalyst_analysis`；CONCAT特定字符串转换资格归既有 `lemo_catalyst_duckdb`，使用固定原生类型callback与Cast binder而非通用implicit cost或C++格式化。kind/签名及计算仍由原Concat binder/compiler拥有。[原配置/逐项None合同及未验证边界](catalyst-rules.md#concat-type-coercion)。


StackCoercion/StackTypeCoercion归 `lemo_catalyst_analysis`，沿原TypeCoercionRule/Combined；typed Binder借用既有 `lemo_catalyst_duckdb` 的Stack控制求值，只有命中SQLNULL Literal才准备。新描述不保存binder/连接，真实schema消费者为ResolveGenerate。[正行数NULL规则、懒求值及未迁诊断/行执行](catalyst-rules.md#stack-type-coercion)。

`DivisionTypeCoercion/Division`及`IntegralDivisionTypeCoercion/IntegralDivision`归`lemo_catalyst_analysis`，沿原CastSupport/Combined接缝；`DivModLike/Divide/IntegralDivide`及Decimal NativeInputType归永久表达式模块，原生整除定义仍归`native_planning/catalyst_arithmetic`，编译器消费既有BinaryArithmetic通道，不反向依赖analysis。[整除合同](catalyst-rules.md#integral-division-type-coercion)、[Division分析前置/源合同/待办](catalyst-rules.md#division-type-coercion)及[表达式范围](catalyst-expressions.md#integral-divide)由原owner维护。

`StringPromotionTypeCoercion/PromoteStrings`归`lemo_catalyst_analysis`；普通comparison资格/原次序归原helper，literal-aware native目标和Cast服务扩展既有`native_planning/catalyst_type_coercion`，compiler继续消费永久算术/比较描述。测试直接依赖analysis而不把此依赖加到Task运行模块。[源码/类型适配/剩余范围](catalyst-rules.md#string-promotion-type-coercion)由原owner维护。

`AnsiStringPromotionTypeCoercion/AnsiPromoteStrings`归analysis；外部type-only与operator-context服务归既有native type bridge，`native_binary_arithmetic_input_types`复用arithmetic原intrinsic binder提供参数事实，不改变真正执行/恢复资格，也不新增Task阶段。共享probe服务继续由conditional/IN/函数参数等消费者使用。[原合同/公开接口/剩余节点及验证](catalyst-rules.md#ansi-string-promotion-type-coercion)由原owner维护。

[StringLiteralTypeCoercion/StringLiteralCoercion](../../modules/query/catalyst/include/lemo/catalyst/analysis/string_literal_type_coercion.hpp)归既有lemo_catalyst_analysis，拥有原匹配、分析期求值时机和Literal替换；[native查询服务](../../modules/query/native_planning/include/lemo/native_planning/catalyst_type_coercion.hpp)仍归lemo_catalyst_duckdb，消费原生Cast/常量求值及错误分类，LP不保存连接。未新增库或反向依赖；[资格/待办/验证](catalyst-rules.md#string-literal-type-coercion)只在原owner维护。

[RuleIdNotFoundError](../../modules/query/catalyst/include/lemo/catalyst/rules/rule_id_error.hpp)归既有lemo_catalyst基础模块，仅为源规则登记失败的结构化异常；RuleId/TreeNode不反向包含错误头。Once错误复用现有RuleExecutor的PlanValidationError和对照生成器，不新增库或协议；[核心错误、消费者与待办](catalyst-rules.md#rule-executor-core-contracts)在原owner维护。

[rule_executor_settings.cpp](../../modules/query/catalyst/src/rules/rule_executor_settings.cpp)归既有lemo_catalyst，单向消费SQLConf typed声明/原宿主事实；SQL内部配置不反向依赖Catalyst。轻量校验provider属于查询执行入口配置，不进入LP或Task数据面。[metering](../../modules/query/catalyst/include/lemo/catalyst/rules/query_execution_metering.hpp)仍持有唯一计数与presence，不新增库/协议；详细合同见[规则owner](catalyst-rules.md#rule-executor-sql-conf)。

Native read Analyzer settings factory位于lemo_catalyst_ingress，显式单向消费lemo_sql_configuration公共低层配置，并与同一CatalogManager/Connection组合；native_planning的允许include边增加sql，不允许反向依赖execution或服务。fixed Scan builder在同库消费独立lemo_native_source纯基础库的固定源检查与source domain策略；旧lemo_duckdb_planning共同依赖该库，ingress仍禁止依赖整个旧规划桥；没有catalyst/execution→native的反向边。

Native read Optimizer factory复用configuration::ConfigHelpers解析现显式排除配置，native_planning允许直接消费configuration纯低层头；lemo_catalyst_ingress显式依赖lemo_configuration。没有新增配置registry/配置副本，不允许反向依赖execution。SparkOptimizer原执行层调用已迁V2策略，native proof/factory不包含execution头。

原region computation描述由master私有头移至master/execution_regions.hpp供entry读取；其数据仍属编译期master规划，低层plan/Catalyst/execution不反向包含master。PreparedPP旧入口和后续真实RDD入口共享相同region selector/compiler/expander，不引入另一Stage或调度权威。

SparkPlanRDDBackend只在execution定义typed节点/RDD角色；具体NativeBatchRDD归spark_task，新增单向消费task_backend/NativeTaskIterator和executor/DuckDBExecutor纯引擎生命周期，仍禁止Worker/Master/Storage服务依赖。selected URI的pure phase wrapper归native_planning/fixed_input（lemo_catalyst_ingress），只复用plan/source_inputs元数据，不引入文件发现/reader。实际StorageScanSession lease由entry实现mandatory服务后注入。

`cli/native_read_session.hpp/.cpp` 归 `lemo_spark_read_session`，只组合 [NativeReadSession角色](catalyst-catalog.md#nativereadsession-的真实角色组合)。公开头文件暴露纯execution值，PUBLIC依赖lemo_spark_execution；Task与ingress服务在实现中以PRIVATE依赖组合，不让execution/rdd反向依赖entry。`rdd/native_spark_context` 与 `inheritable_local_properties` 归lemo_rdd，沿原ThreadContext且无引擎/服务依赖；合同归 [Context属性owner](rdd-core.md#context-properties)。

`cli/native_rdd_execution` 实现归 `lemo_native_rdd_graph`，只消费真实SQLExecutionRDD与Source/Narrow/Sort/Shuffle/Inner-Join/Partial-Final-Aggregate依赖DAG并装配原master computation图；`spark_task/native_rdd`同一compile helper校验真实cutoff owner并绑定单/多输入Task信封，显式Source计算输出角色保持实际parent/full positional schema，聚合phase绑定实际buffer/state身份；自有port映射不依赖plan/entry/master。Hash家族与比较事实归`native_planning/NativeHashContract`，CLI只在EP组装时导出只读物理描述。SQLExecutionRDD的captured配置scope归纯execution；合同见 [真实RDD到EP](spark-plan.md#真实-sqlexecutionrdd--ep)。Planning/Task services分层保留Master编译与Worker计算边界。

`cli/native_read_planning` 归lemo_entry，应用级组合既有native runtime、真实Context/受限Catalog与Session/QE/RDD到EP；PRIVATE链接系统`${CMAKE_DL_LIBS}`仅支持实际stack诊断，不引入新引擎。`native_planning/compilation_identity.hpp`只公开原唯一allocator声明，原builder沿同一函数，不另建运行ID权威。合同归[应用级入口](catalyst-catalog.md#应用级固定-native-read-规划入口)。

`rdd/shuffle_dependency` 的native Carrier参数与 `ShuffleRegistration` / `SparkContext::shuffle_registration` 仍归lemo_rdd标准库核心；不新增DuckDB头或服务依赖，完整ShuffleManager IO角色保留。合同及源码差异见[RDD注册owner](rdd-core.md#native-carrier-与窄-shuffle-注册能力)。

`rdd/native_shuffle_host` 与native Context宿主均归lemo_rdd标准库核心；私有typed identity/weak dependency只描述原注册，不含引擎、codec、执行布局或输出权威。source optional driver hook与完整driver能力分开，见[声明host合同](rdd-core.md#native-context-的-shuffle-声明宿主)。

Native Result Job（B）新增私有依赖 lemo_master→lemo_scheduler_core；scheduler/native_stage_input.hpp、Stage/StageInfo双输入归scheduler_core，仅依赖rdd。`cli/native_job_compilation.{hpp,cpp}` 的 actual RDD Job 附件捕获归 `lemo_native_job_capture`，RDD 图装配归 `lemo_native_rdd_graph`，普通观察者工厂由 `lemo_native_aqe_observer` 接入，source 工厂由 `lemo_native_source_aqe_observer` 提供；master/native_job.hpp与query/native_job.cpp及Coordinator/DAG接缝归master。头引用边界允许master消费scheduler，未增加scheduler→master/entry反向依赖；Source Stage写口只friend原query owner的NativeJobExecution，不新增调度/输出权威。纯C++编译附件随CompiledQuery/bind_execution传递，不改wire/version。当前实现待集中module与运行验证，合同归[调度owner](spark-scheduler.md#native-result-job-handoff)。

[通用 Range 输入](rdd-core.md#native-general-range-input)沿原 entry 的 lower/capture 导出构造期 NativeJobCaptures；仅保实际 RDD core 的 Shuffle/Broadcast 声明，用后随构造释放，不进入 sealed artifact。spark_task 保 Range binding，protocol/typed proof/native restore 保版本化 sample/map 和内部输入认证，master 只扩既有准备 Job 校验；无新模块依赖边或调度/物化权威。源码已写入，未运行 module/编译/测试。

[Range writer 收尾](rdd-core.md#native-range-writer-finalization)由 entry 在原 PhysicalComputation 中提供冻结 NativeRangeMapSpec，沿 master 的同一编译记录保留至窄 Region 完成，再由原协议工厂封装并清除构造元数据。键/边界策略仍来自 actual Range binding；不扩模块依赖、执行阶段或运行权威。零 Task 窄区域仅保真实根的 checked 输出声明，零 map Range 限原空边界一 reducer，均未运行验收。


全图迁移隔离分支的构建登记：Catalyst公开消费planning_heap，规划相关execution/native_planning/spark_task可直接消费同一heap基础；heap/member-view本身不依赖Catalyst或执行角色。低层planning_failure.cpp归现lemo_catalyst，具体analysis错误重放仍归原analysis层，不新建失败权威或库。新增deferred、managed_rules、planning_sql_conf、failure_record与native_materialization_failure测试沿现UT/plan/resource_1/30秒登记；本登记尚未集中构建验证，不代表完整图生产交接已闭合。

`spark_task/native_rdd_compute.hpp`归`lemo_spark_task`，通过显式 PUBLIC `lemo_protocol` 依赖消费既有 `TaskComputationBase`。封闭计算描述沿原 Task 协议交给 DuckDB，不新增 wire 字段、调度或输出状态权威。


全图迁移隔离分支的catalyst_rules夹具显式PRIVATE链接既有lemo_catalyst_expressions：夹具with_sql_conf静态配置拒绝路径实际构造并捕获AnalysisException，其运行实现已归expressions owner。基础lemo_catalyst及SQL配置/RDD不增加反向依赖；此为原测试实际错误消费者的直接链接补齐，未移动错误实现或新增权威。collector 5706834fb集中构建发现缺符号，本修正尚未重验。
`common/query_trace.cpp` 保存无业务状态的线程采样决定，通过 C ABI 供 PG GUC 和 C++ RPC 作用域使用；主工程 common 与独立 metadata foundations 各自以所属工具链编译此源文件，不互相链接 C++ 对象。RPC 父关联的所有权和生命周期仍归 transport。

`NativeBroadcastBuild` / `NativeBroadcastJoinRDD` 及其 owner-local planning view 归 `lemo_spark_task`，只关联既有原生 RDD/Schema，不存 managed plan 于 native value。`SparkPlanRDDBackend` 的进程内广播入口归 execution，具体 provider 在 spark_task；execution 不反向依赖 Task/Worker。entry 的 `NativeJobBroadcastCapture` 将实际 build 与 EP Broadcast Exchange 映射成纯元数据附件，master 在原 DAG 回调复用 scheduler 的 ResultStage/ActiveJob 表达 collection Job；没有新 wire 字段、Stage 推进或输出权威。当前源码接通、未编译/测试，合同与差异归 [BHJ](spark-plan.md#native-broadcast-join-rdd)及[collection Job](spark-scheduler.md#native-broadcast-collection-job)。 普通 Inner/LeftOuter/LeftSemi/LeftAnti BuildRight BNLJ 沿同一库/接口复用广播对象、Identity 模式与 collection Job，EP 使用既有 PartitionedNestedLoopJoin；未新增链接边或 wire，源码/未验证边界见[BNLJ owner](spark-plan.md#native-broadcast-nested-loop-rdd)。

零域兼容实现沿原库归属：`NativeEmptyRDD/NativeEmptyPlanningRDD` 在原 `spark_task/native_rdd_core` / `native_rdd_planning` 中，承接 EmptyRelation 的零 partition 和 CollectLimit 的原单空 partition 分支；`SparkPlanRDDBackend.empty_relation` 仍是 execution 定义、spark_task 实现、entry 组合。没有新增链接边。EP/SharedShuffle 校验、原 DAG/OutputTracker 完成权威保持；QueryService 的空结果资格及历史/QueryArtifact 字段见[结果 owner](result-storage.md#sealed-empty-result)。构建配方只对齐现有 LEMO gRPC 参数名，PG 沿最新 Lemo-only 交付合同保留 `lemo_pg` 目标和正式 `lemo_*` 入口，删除同名 target/自指 symlink 及重复兼容包装；物理节点 `.inc` 清单与调用处统一 `LEMO_PHYSICAL_NODE` 宏名，节点编号不变；ResultCursor/WorkerClient 的 protobuf 前置声明归实际 `lemo::wire`，保留 `lemo::wire` 别名及稳定协议包。未升级依赖。

OneRowRelation 的受限 `RDDScanExec` 位于 execution，沿原 `SparkPlanRDDBackend` 交给 spark_task 的 `NativeOneRowPlanningRDD/NativeOneRowRDD`。原生树编译和私有 row-domain layout 仍归现有 spark_task/native_planning，EP 组合沿原 entry/master planning；没有新增链接边。行为和未运行验证状态归[OneRow 合同](spark-plan.md#one-row-native-input)。


普通 Inner/LeftOuter/LeftSemi/LeftAnti SMJ 沿原 execution→spark_task→entry→Task 合同接入：`NativeJoinRDD` 的实际父节点扩为原生 BatchRDD，以保留两侧真实局部 Sort 窄依赖；planning view 单独回溯原 Hash Shuffle，core 不持有 PP。未新增库或链接边，PG 与 DuckDB 内核未改；Inner format65/Task86、LeftOuter format72/Task88、Semi/Anti format76/74及Task90 合同归[SMJ owner](spark-plan.md#ordered-hash-join-codec-decision)，当前未编译/测试。

`execution/subquery_adaptive_broadcast_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，沿 BaseSubqueryExec 和永久逻辑/物理树保存 [DPP 不可执行中间节点](spark-aqe.md#adaptive-broadcast-subquery-placeholder)；不新增到 master/Worker 的依赖边，完整 DPP 规划规则及具体 Subquery 节点现归同一模块，见[阶段优化组](spark-aqe.md#adaptive-stage-optimizer-dpp)；实际广播键收集 backend 仍未安装。

`catalyst/expressions/dynamic_pruning.hpp` 归 `lemo_catalyst_expressions`，只定义 [planned DPP marker](spark-aqe.md#dynamic-pruning-expression-marker)；`native_planning/catalyst_expression.cpp` 在既有桥接模块中直接委托 DuckDB child 编译，不新增依赖边或子查询结果权威。

`execution/collected_subquery_result.hpp` 及 BaseSubqueryExec.execute_collect/ReusedSubqueryExec 委托归既有 `lemo_spark_execution`；只保留既有 plans 层 LocalRelationData 抽象，不链接 DuckDB backend。`cli/native_subquery_result.hpp` 是上层组合适配头，复用 `lemo_catalyst_duckdb` 既有 native snapshot；不将 execution 依赖放进后者。详见[结果接口边界](spark-aqe.md#collected-subquery-result-interface)。

`execution/in_subquery_exec.hpp/.cpp` 归 `lemo_spark_execution`，按源保存 InSubqueryExec 状态与受管 native/broadcast 依赖角色；`cli/native_in_subquery_runtime.hpp` 只在上层组合既有 execution 和 native DuckDB 接口，不向 `lemo_catalyst_duckdb` 加 execution 反向依赖。详见[状态与原生边界](spark-aqe.md#in-subquery-exec-state)，生产广播/默认安装未接。

`execution/scalar_subquery.hpp/.cpp` 同属 `lemo_spark_execution`，负责物理标量子查询的单列/基数、更新状态、身份和生命周期；`cli/native_scalar_subquery_runtime.hpp` 仅在 entry 组合既有原生 collection 与 Literal。完成结果经显式 `to_literal()` 交接，不令原生表达式编译器依赖 execution，不新增类型或取值权威。详见[ScalarSubquery 合同及未安装边界](spark-plan.md#scalar-subquery-execution)。

`execution/plan_subqueries.hpp/.cpp`、`execution/adaptive/plan_adaptive_subqueries.hpp/.cpp` 与 `execution/dynamicpruning/plan_dynamic_pruning_filters.hpp/.cpp` 归 `lemo_spark_execution`，保留固定源普通准备、AQE 已编译 map 改写及 DPP 三条关系规划职责。`catalyst/expressions/dynamic_pruning_subquery.hpp` / `catalyst/plans/logical/dynamic_pruning_subquery.cpp` 定义正式 LP 子查询节点，归 `lemo_catalyst_plans`；原 generic `dynamic_pruning.hpp` marker 仍留表达式库，不反向引入 LP。默认装配、原生后端和完整 AQE 各自验证，见[子查询模块](spark-plan.md#scalar-subquery-execution)及 [AQE 子查询改写](spark-aqe.md#plan-adaptive-subqueries)。

`execution/adaptive/cost_evaluator.hpp/.cpp`、`invalid_aqe_plan_exception.hpp/.cpp` 及 AdaptiveSparkPlanExec 核心重规划方法组归 `lemo_spark_execution`，复用原 plans/optimizer/Stage 与 planning owner。InvalidAQE 的结构化字段/actual plan 由原 planning failure 记录保存；SparkPlan 私有同frame回链scope不增加native长期图字段。详见[核心重规划合同](spark-aqe.md#adaptive-replanning-core-translation)。

`execution/adaptive/stage_materialization_event.hpp/.cpp`、`stage_materialization_exception.hpp/.cpp` 归原 `lemo_spark_execution`；阶段完成队列沿 planning owner 的 Member/Trace 保存，复用原 PlanningFailure 的 cause/suppressed 记录，不新增 wire 或执行权威。真实回调/生产安装尚未接，见[阶段事件推进](spark-aqe.md#adaptive-stage-event-processing)。

`native_planning/catalyst_query.cpp` 的 `lower_native_count_grouping_sets` 归现有 native 规划桥接，接收 owned Catalyst 节点并输出普通 Aggregate/Union；entry 的 NativeReadSession 调用它后沿原分析链。原始来源/分布/计算权威不变，限定范围见[GroupingSets COUNT](spark-plan.md#native-count-grouping-sets)。

`execution/subquery_exec.hpp/.cpp`、`execution/adaptive/plan_adaptive_dynamic_pruning_filters.hpp/.cpp` 归原 `lemo_spark_execution`，沿既有 Session/SparkPlanRDDBackend 组合规划/完成结果适配；不链接原生引擎实现，不新增执行阶段、wire 或选中输出权威。默认阶段优化组及缺失生产 provider 见[唯一 owner](spark-aqe.md#adaptive-stage-optimizer-dpp)。

`cli/native_source_aqe_observer.hpp` 及 `integration/src/aqe_observer/source_observer.cpp` 的显式 source registry/observer 归 `lemo_native_source_aqe_observer`，沿原 selected Materialization 认证、原 source Submission 队列和同一规划 owner；不在 execution/rdd 底层引入 master 或 entry 依赖。仅已有 typed_execution 测试目标新增 lemo_spark_read_application 以消费实际适配，合同与未安装边界见[同实例投递](spark-aqe.md#source-shuffle-stage-registry)。 零 map Hash 的共同认证和数字 DTO 计算归 `aqe_observer/common.cpp`，typed-null 完成及原 registry 状态仍由 source observer 承担，见[零 map source 交接](spark-aqe.md#native-zero-map-shuffle)；未新增底层角色依赖或 wire，源码待验收。

`cli/native_adaptive_spark_plan.hpp/.cpp` 的 concrete controller/factory 归 `lemo_native_adaptive_plan`，通过 managed services 适配 preprocessing/post-stage、广播和非 Shuffle 提交；完整默认规则和成本采用仍由 `lemo_spark_execution` 的 AdaptiveSparkPlanExec 拥有。execution 层仅增加提交钩子、同 action 的失效 Stage 退休和 context cache eviction，不反向依赖 entry。实际组合与恢复限制见[controller factory](spark-aqe.md#native-source-controller-factory)。

`cli/native_adaptive_result_action.hpp/.cpp` 归 `lemo_native_adaptive_result`，沿原 ResultActionFactory/Coordinator/execute_native_result_handler 组合非阻塞 source action 驱动。managed DriverServices 仅保留原 services 的 Member 和经签发的 native signal outbox；外部 action 持有 Root/ProducerGuard/候选适配器，不进入 native RDD 或 execution 底层。实际生命周期及未安装边界见[source Result driver](spark-aqe.md#native-source-result-driver)。

## 命令执行与完成结果归属

`execution/command/`、`datasources/v2/v2_command_exec`、`command_result`及`command_result_exec`归既有lemo_spark_execution。逻辑CommandResult虽使用catalyst命名空间，其固定Spark来源也位于sql/core；保留在execution桥接，避免plans反向依赖物理SparkPlan。命令逻辑标记及ExecutableDuringAnalysis归plans；SaveMode/CTAS getter沿原SQL配置边界。监督命令用独立typed role消除C++双LogicalPlan基类，原参数监督消费者直接消费该role。

`execution/collected_plan_result`为完成结果描述，旧CollectedSubqueryResult是其兼容别名；`common/native_batch_iterator`只交接DuckDB原生批次。实际完成数据与切片、迭代器归`duckdb/local_relation_data`，沿既有lemo_catalyst_duckdb；`spark_task/completed_result`归lemo_spark_task，通过closed native data lease构造真实分区计算，不保存规划Root或添加row/value编码。入口适配`cli/native_plan_result`及外部命令文本适配沿lemo_entry；普通runJob收集与完整执行组合仍见[阶段owner](spark-plan.md)。

普通非相关子查询准备沿 `cli/native_read_planning`（`lemo_spark_read_application`）驱动真实 SubqueryExec/CollectLimit 的既有 Job，owner 外执行并装配原生完成结果；`spark_task/native_rdd` 在 owner 内持有受管登记与完成结果，`spark_task/completed_subquery` 只将已完成执行表达式转换为原 Literal/InSet。`query/compiled_query` 的 `NativeSubqueryPreparation` 是绑定实际 validation/result Stage 的进程内凭据，由入口认证工厂签发；Master 只核对凭据并沿原准备 Job 生命周期执行，不依赖 execution 规划节点。不增加 Worker wire、阶段类型或模块依赖边；范围和运行证据见 [B01 owner](catalyst-rules.md#optimizer-basic-sql-closure)。

`execution/metric/sql_metrics`、`datasources/basic_write_job_stats_tracker`归lemo_spark_execution，复用既有Accumulator和同一Context事件总线。SQLMetricMapLease剥离调用方shared_ptr控制块，只保留封闭工厂原生metric handle；Task使用注册副本，不直接更新driver状态。文件大小查询由只读provider供给，未安装provider明确拒绝，不建立第二套表提交或远端文件系统权威。本批新增源与测试已登记，运行验收另记。

`cli/native_aqe_shuffle_read.hpp/.cpp` 归 `lemo_aqe_shuffle_read`，组合已有 planning/native Shuffle lineage 和 Master 已认证物化。native RDD 仅持原依赖及 graph-free 分区/选中输入 DTO，planning 视图持 Member；不把 master/entry 引入 spark_task/rdd 底层，不增加 Worker 数据路径或 wire。消费 Task lowering 与未验证范围见[PartitionSpec reader owner](spark-aqe.md#native-partition-spec-reader)。

`cli/native_coalesced_revision.cpp` 归 `lemo_native_aqe_replanning`，在 source PP/原 native reader 与现有 Master SourceAdaptiveRevision 之间适配普通完整 reducer 区间，并提供复用同一门控/精确原域校验的保守模式及[逐 Stage 普通 row-local、PartialAggregate 与普通 grouped Hash/Sort Final consumer](spark-aqe.md#native-intermediate-coalescing)的回执接线，以及多个中间域和末端的独立顺序准入；普通 Hash 分支图及兄弟回执交接见[Hash DAG 工作包](spark-aqe.md#native-hash-dag-stage-handoff)。`adaptive/native/src/shuffle_reads.cpp` 提供不选择策略的精确边界 Task 输入组装与同次候选必要的下游 mapper 输入域修正；`lemo_spark_execution` 保留可选 Result/中间 Shuffle 提交屏障，不反向依赖 entry/master。lowering 身份凭据和 installed/rejected 生命周期见[普通 coalesced 准入](spark-aqe.md#native-coalesced-revision)，串联链末端合并/保守入口见[两级 Hash Result](spark-aqe.md#native-chained-hash-result)，不新增 Worker wire、行 reader 或执行阶段。

`cli/native_adaptive_plan_services.cpp` 归 `lemo_native_adaptive_result`，提供实际 NativeReadSession 的显式单 Hash coalesced/普通 Hash DAG 末端 coalesced source 入口（保留 chained 方法名）、PlanAdaptiveSubqueries preprocessing 与 row Task post-stage 校验；application 的 Hash opt-in 配置沿既有 NativeReadConstruction 传递，共用 Session 入口按实际签发 reader/lowering 身份认证完整 Hash 图及冻结 Result，不再要求 grouped Final 根；显式单 Hash/legacy chained 方法保留专用形态，legacy chained 复用通用图校验，见[Hash DAG 根结果交接](spark-aqe.md#native-hash-dag-stage-handoff)；source reuse 开启时，独立 lowering cut 的 canonical 冲突在入口拒绝，真实共享 cut 仍按签发身份认证。source 默认并行度 hook 留在 `lemo_spark_execution`，实际容量由原 Coordinator/TaskSchedulerQuery 只读提供，entry 仅传整数快照，不向底层引入 master/entry 依赖。接口、原生/JVM 差异和未验证边界见[row AQE services](spark-aqe.md#native-row-aqe-services)及[两级 Hash Result](spark-aqe.md#native-chained-hash-result)。

普通 coalesced 与串联 Hash 末端 coalesced/保守 Result 的读取恢复沿原 entry driver/registry 与 source controller 接线：`lemo_spark_execution` 只维护 pending Result 的旧 outcome/cache/晚事件退休，不创建 native Attempt；`lemo_spark_read_application` 认证唯一 Result record，以 installed exact Result 见证限定末端合并，并递归认证普通 Hash DAG 各实际 Stage 的父域与根前沿或一个普通完整读域，再消费替换物化；提交前历史上游仅保留经认证的弱替换见证，在下游确需重建时沿原队列填充新 cell，不重写旧统计或 Future。实际补算、失败限制与选中输出仍归原 master DAG/OutputTracker/TaskScheduler；无新 wire、执行阶段、数据通道或输出账本。状态和未验证范围见[Result 读取恢复](spark-aqe.md#native-result-read-recovery)及[Hash DAG 后继源码](spark-aqe.md#native-hash-dag-stage-handoff)。

## SQL 共享缓存模块归属

[缓存生命周期](spark-plan.md#sql-cache-lifecycle)的 `execution/cache_manager`、`execution/columnar/`、`datasources/v2/cache_table_exec`、缓存命令 host 和 TableCacheQueryStageExec 均归既有 lemo_spark_execution。CacheManager 是同应用 PlanningHeapHost 的 managed service；Session 只组合真实 provider。Builder/Relation/Scan/阶段以 Member/Trace 保存实际规划边，Task 只接封闭 native counters/批次，不将规划 Root 放进缓存载荷。StorageLevel 长期字段保存 flags/replication 后重建，避免保留调用方 shared_ptr 控制块。生产缓存存储/持有/输入和异步 submit provider 仍未安装，未增加数据 wire 或独立 Attempt 权威。

`catalyst/plans/logical/cache_table.hpp` 的两个 AnalysisOnlyCommand 公开头只消费 plans 合同；其 `plans/logical/cache_table.cpp` 与 `analysis/cache_table_analysis.cpp` 都登记在 lemo_catalyst_analysis，因为具体节点的分析转换实际读取 AnalysisContext。不通过拆分 vtable 引入隐式 plans→analysis 符号边。IgnoreCachedData 是纯 logical marker；AnalysisFunctionNames 仅增加源集合快照读取。SQLConf 缓存 typed 声明沿原 lemo_sql_configuration；默认 InMemoryScans 和 DataSourceV2 命令分支沿原 planner。此为源码归属与交接说明；本轮仅验证其中 LP 描述、AnalysisOnlyCommand 状态及准入拒绝，执行能力不由此推断，具体范围见 [LP owner](catalyst-logical-plan.md)。


PythonUDF scalar 描述与 PythonFuncExpression 元数据角色归表达式模块，复用 NativeScalarFunction，不依赖执行库；ExtractPythonUDFFromJoinCondition 归 optimizer，PredicateHelper 的延后提取分支归 logical-plan，SparkOptimizer 仅按源排序装配。描述符不拥有 Python 进程、计算内核或 Task 协议；实现/未接边界见[提取 owner](optimizer-framework.md#python-join-condition-extraction)。


`execution/python/extract_python_udfs.hpp/.cpp` 中 Aggregate/Grouping 提取保固定上游 execution 层归属，归 `lemo_spark_execution`，只依赖现有 Catalyst 规则/逻辑图/表达式库；不把 Catalyst optimizer 反向连接到 execution。两条完整规则及剩余批次边界归[Aggregate 提取 owner](optimizer-framework.md#python-aggregate-extraction)。


BaseEvalPython/BatchEvalPython/ArrowEvalPython 的永久逻辑描述归 `lemo_catalyst_plans`；通用 ExtractPythonUDFs 与 PythonUDFTypeSupport 接缝归 `lemo_spark_execution`，Session 仅注入只读类型分类服务。既有 optimizer 消费逻辑描述完成 Limit/谓词下推，不反向依赖 execution 或计算内核。所有权及未接的类型/物理边界归[scalar 提取 owner](optimizer-framework.md#python-scalar-udf-extraction)。


NativeFunctionDefinition（身份 equals/hash）、PythonUDTF/NativeTableFunction 描述及 trait 组合归表达式模块；BaseEvalPythonUDTF/BatchEvalPythonUDTF/ArrowEvalPythonUDTF 复用既有 BaseEvalUDTF，归逻辑计划模块；ExtractPythonUDTFs 及完整 Once 批次归 Spark execution。新身份基类不引入执行库、计算器、元信息权威或协议；已解析描述/未接的分析和物理计算边界见[UDTF owner](optimizer-framework.md#python-udtf-extraction)。


`execution/python/eval_python_exec.hpp/.cpp` 与 `python_evals.cpp` 归 Spark execution：前者拥有四类 PP 描述及 frame-local 参数/函数链布局，后者仅做 logical→physical 策略映射。SparkPlanRDDBackend 增加两个 typed 原生接缝，不依赖 Spark Task 实现或导入 Python runner。实际 native provider/Task lowering 仍属原 Spark Task/原生编译模块且未接，见[物理 owner](spark-plan.md#python-evals)。


`spark_task/scalar_eval.hpp/.cpp` 拥有 scalar Eval 的原生投影视图与参数/函数链/最终输出编译，归 Spark Task；既有 native_planning/catalyst_callable 只核对真实 scalar 定义的类型/确定性/实参资格。执行模块不反向依赖 Spark Task；Scalar NativeRDD→Task 仍封存原物理 Eval，CLI 只消费既有 Task/列来源边界，不生成第二份计算或状态 authority。边界和未验收范围归[原生 scalar owner](spark-plan.md#native-scalar-eval)。


PythonUDTFSelectedExpression 只含 Expression/alias，归表达式模块；FunctionTableSubqueryArgumentExpression 与 PythonUDTFAnalyzeResult 含逻辑 plan/重分区/排序改写，虽沿源表达式命名空间/header 路径，实施归 `lemo_catalyst_plans`（源文件明确列入该 target）。ResolveSubquery 是 analysis 的原消费者，单向依赖 plans；可选 STRUCT binder 不导入 DuckDB/执行库反向依赖。字段、缓存及未接边界归[TABLE 参数 owner](catalyst-rules.md#function-table-argument)。


`analysis/table_function_registry.hpp` 的 Table/Simple/Empty 三类与原 FunctionRegistry 共同基座归 Catalyst analysis；SessionCatalog 只持有真实 scalar/table 注册表引用并复用源会话/视图查找，不拥有函数计算或另一份 temp 名字权威。Builder 返回 LP 但不反向依赖 execution/native Task；原生种子/provider 填充仍在原边界。来源及未接范围见[表函数注册表 owner](catalyst-catalog.md#table-function-registry)。


TVF 未解析叶子/一元节点（`analysis/unresolved_table_valued_function.hpp`、`plans/logical/unresolved_table_valued_function.cpp`）归 `lemo_catalyst_plans`，沿用既有 UnresolvedPlanNode 基座，无目录/运行依赖。`expressions/unresolved_polymorphic_python_udtf.hpp` 的实现同归 plans：其 typed metadata callback 连接 plan-owned PythonUDTFAnalyzeResult；不会让 expressions target 反向依赖 plans。ResolveFunctions/ResolveSubquery/ExtractGenerator 在 analysis 单向消费。机制及未接边界归[TVF 分析 owner](catalyst-rules.md#unresolved-tvf-analysis)。


`analysis/unresolved_generator.hpp` 为 expressions 依赖内的纯永久表达式描述；`analysis/unresolved_star.hpp` 的实现 `plans/logical/unresolved_star.cpp` 消费 LogicalPlan/schema，因此归 `lemo_catalyst_plans`。`plans/logical/resolved_function_plans.hpp/.cpp` 同归 plans；`sql/catalog/functions/v1_function.hpp` 为复用 ExpressionInfo/UnboundFunction 的无运行依赖 metadata wrapper，供 plans 和 analysis 直接使用，不链接 sql/core 执行库。ResolveFunctions 与 CatalogV2Util.load_function/SessionCatalog.lookup_function/persistent table 路由归 analysis；新增 TVF 配置沿原 lemo_sql_configuration。所有者与未实现 loader 边界见[整组规则 owner](catalyst-rules.md#resolve-functions-tvf-routing)。


SQL routine 元数据包沿原 `lemo_catalyst_plans`：`catalog/function_resources.cpp`、`function_properties.cpp`、`user_defined_function.cpp` 与原 `sql_function.cpp` 成组登记；声明 header 在 catalog，PG ParserInterface 在 catalyst/parser，RoutineTypeRenderer 为调用期 native DDL 角色。JSON 读取只新增固定 DuckDB yyjson 源 header 的 PRIVATE include，链接继续沿原 expressions→DuckDB 公共依赖，不增加分析/角色库反向链接。CatalogFunction/资源均 owned native 值；parser 结果只在当前 owner 帧返回，不把 parser/renderer 留在声明或 PlanningSQLFunctionValue。流程与未安装 provider 边界见[目录 owner](catalyst-catalog.md#sql-function-catalog)。


普通 Star 消费成组归 `lemo_catalyst_analysis`：ResolveReferences 的表达式/Project/Aggregate/Unpivot、NameScope.expand_star 沿现有永久 Star 与 frame-local AttributeSeq；不新增 metadata 权威或跨 scope fallback。CheckAnalysis 原 trailing-comma helper 变为无实例状态的 protected static，friend 复用同一实现；新增 COUNT(table.*) legacy 配置仍归 lemo_sql_configuration。STRUCT/IN 新布局清除旧 native 绑定，后续由原 native provider 重新绑定，见[Star 消费 owner](catalyst-rules.md#resolve-references-star)。


ViewResolution 与 Analyzer retained-config/ANSI companion 归 `lemo_catalyst_analysis`，同一 `analysis/view_resolution.cpp` 实现源 View.effectiveSQLConf 静态接口。View vtable/描述仍在 plans，不因 static companion 定义引入 plans→analysis 链接。CatalogTable 的 View 上下文/引用 JSON 读取复用 plans 的现有 yyjson metadata adapter。SQLConf 窄 friend 只允许原 Analyzer/View 所有者按源写入捕获 raw settings，仍复用原 ExistingScope；ResolveRelations 的两个 traced callback 保同一 Analyzer/heap authority。来源、保护门禁和未完成 native 配置资格见[ViewResolution owner](catalyst-catalog.md#view-resolution)。

ColumnResolutionHelper 的 DataFrame plan ID 递归实现与零基/视图 ordinal、DataFrame star 三个永久 leaf 沿原 `lemo_catalyst_analysis`；现有 plans/expressions 的 output/metadata/AttributeSet 供其消费，不新增反向依赖或状态表，见[定向列 owner](catalyst-rules.md#column-resolution-directed)。

ViewResolver、来源/context 栈、Guard 当前 SQLConf 取值及 View/视图列/Validator 消费归 `lemo_catalyst_analysis`，沿原 Resolver/CTE/metadata 唯一实例。ViewSchemaMode 纯 metadata getter 仍归 plans 并显式接收配置开关，SQLConf 四配置归原 configuration；不新增 plans→analysis/configuration 链接，见[ViewResolver owner](catalyst-catalog.md#single-pass-view-resolver)。

UnionResolver 的原分支 scope/mapping、两层 ExprId 去重与 pairwise widening 调度归 `lemo_catalyst_analysis`；ResolverSettings 的 wider/Cast typed closure 沿原 query 适配注入，实际类型/值计算仍归 DuckDB。原 Union.merge_child_outputs/metadata/nullable 合并留 plans，不反向链接 resolver，见[UnionResolver owner](catalyst-rules.md#union-resolver)。

LimitExpressionResolver、Resolver 的 inline/列别名/Limit 分派及配套 Guard/Validator/Project Star 仍归 `lemo_catalyst_analysis`；native 工厂沿原 ConstantEvaluator 和 NativeInlineTableEvaluator 注入能力，analysis 不反向链接 native_planning，也不新增计算或物化权威，见[算子解析 owner](catalyst-rules.md#resolver-operator-dispatch)。

TimezoneAwareExpressionResolver、TypeCoercionResolver、[UnaryMinusResolver/ConditionalExpressionResolver](catalyst-rules.md#single-pass-specialized-type-resolvers)及 ExpressionTypeSettings 沿原 `lemo_catalyst_analysis`，只组织源 children/两遍 transformation/timezone 流程。native 工厂继续由原 CatalystExpressionCompiler/连接环境提供 Cast 与 struct 绑定，actual Cast 与内核留既有 owner，见[类型/时区流程](catalyst-rules.md#single-pass-expression-type-flow)。

已绑定 PG 查询的 Aggregate 输入/输出接续仍由原 native_planning/catalyst_query.cpp 拥有；原生聚合定义与参数/defaultResult 绑定归 catalyst_aggregate.hpp/.cpp，由原 Analyzer/Optimizer read check 逐项认证；完整键/状态 producer 及 First singleton 证明仍归原 spark_task RDD 绑定，不新增模块依赖或 frontend resolver 前置。阶段和 native RDD/Task 状态布局仍归原 owner，见[绑定后作用域](catalyst-catalog.md#bound-count-input-output-scope)。

已绑定多查询块/FROM/set 的递归结构适配及 occurrence 字段隔离仍归原 `native_planning/catalyst_query.hpp/.cpp` / ingress 库，复用永久 LP 与既有 native Cast 服务；不引入 PG/frontend 解析依赖或新的运行时共享/cache 权威。结构可构造与 read check/Planner/backend 可执行分开记录，见[绑定块 owner](planning-kernel.md#bound-query-block-ingress)。 同一 ingress 还经显式受控 Connection 接[绑定 VALUES](planning-kernel.md#bound-values-input)，复用原 NativeInlineTableEvaluator/native collection 与 LocalRelation/LocalTableScan；不改核心模块依赖或 Task 协议。 [固定整数序列](planning-kernel.md#bound-integer-range-input)同样沿该 adapter，基数只复用 lemo_common 的整数域 admission，值计算仍交原 Range/LocalTable/Union，不引入旧全局 binder。 entry/cluster 仅把原 native query 分区预算映射到 Session 的叶子 planner 快照，不把调度器引入 ingress。

DISTINCT/read grouping-only 资格归原 catalyst_aggregate.hpp/.cpp 并由 Analyzer/Optimizer 的 native read check 共享；原不可排除的 ReplaceDistinctWithAggregate/AggUtils 仍拥有降低与阶段请求。entry 的 NativeReadPlannerBackend 只补完整键域后的公开 Project；NativeAggregatePhaseBinding 沿既有 LocalKeys/GlobalKeys 与真实 Shuffle/Single，不新增状态或模块依赖，见[无状态分组 owner](spark-plan.md#native-key-only-distinct)。

无状态 SortAggregate 阶段/ordering-only 输入证明仍归原 spark_task/native_rdd_planning_bindings.cpp，CLI 只扩经过绑定的 Complete 空状态元组准入。替换与排序仍由原 execution 规则/SortAggregate 和原 native core→output Sort 承担，未新增模块/协议/状态权威，见[排序阶段 owner](spark-plan.md#native-key-only-sort-aggregate)。

`execution/adaptive/insert_adaptive_spark_plan.hpp/.cpp` 与 `adaptive_spark_plan_helper.hpp/.cpp` 归 `lemo_spark_execution`。前者保留 Spark 的配置、命令、子查询准备和不支持回退分支，通过受管构造工厂消费既有 Session/context；后者只扩展显式 AQE 遍历，不改变普通 TreeNode 的叶子语义。两者不反向依赖 entry/master，不安装生产 controller 或改变物化输出权威。`AQEShuffleReadExec` 的驱动指标使用既有 SQLMetrics/实际 Session SparkContext；`SQLConf` 的 internal `adaptive_force_apply` 仍归原配置模块。源码覆盖和保留依赖见 [AQE 全类核对](spark-aqe.md#aqe-class-translation-audit)。

`master/recovery/execution_context.cpp` 的 source-replan 候选证明及 `master/query/dag_scheduler.cpp`、`output_tracker.cpp`、`stage_outputs.cpp`、`materialization.cpp` 的未启动后缀安装内核仍归 `lemo_master`。退休域/graph 标记是 Master 内版本证据，不是新 Worker wire；DAG 持轮次/就绪，原 OutputTracker/Shuffle 持选中输出及注册，无第二状态权威。候选编译已有 provisional 模块，NativeJob/Coordinator 已有同版本安装交接；真实前缀合并已有编译期模块；普通 reducer 重放已有编译模块；mapper/split 域仍待补齐；源两次缓存选择已接原 pending_replan 的不同 cut 准入，尚待验收；共用 compiler/prefix、prepared registry 与 source 回执已接入生产 driver，尚未验证，见[原 owner](spark-aqe.md#native-source-replan-graph)，不据内核接口存在宣称生产启用。

`cli/native_source_replan.hpp/.cpp` 、`native_source_replan_graph.cpp` 与 `native_source_replan_reads.cpp` 归 `lemo_native_aqe_replanning`，通过原 registry 认证实际 QueryStage 输入，以位置 Alias 保输出身份，复用原 SQLPlanningRDD/native lowerer 构造临时候选定义。原 PP/Session/reader 仅由外部编译对象的显式 Root 持有；native Stage 元数据/Task/RDD core 不获得受管图。输入 read specs、真实结构路径、normalized 节点与 RDD 身份单列；原 lowerer 按实际 Region 位置签发到最终 Task 输入的 source_read 证明；前缀合并器已裁临时 producer 上游，保冻结域/恢复祖先并分配新后缀 EP/Exchange/Job ID，输出验证过的 baseline 与 Job metadata。merge_prefix 返回前已按签发位置重放普通 reducer 规格，沿原 adaptive/native/src/shuffle_reads 的数值边界重放器更新 Task 与后续 mapper 域/typed definition；重放后也已生成最终 cut 的 canonical/source alias/reader Root 见证和 Result 依赖闭包标记；候选编译已从实际 AdaptiveExecutionContext 做 raw Exchange 前置缓存预探测，命中经 registry 认证后截断历史子树，并在原输入复核入口重核命中/未命中与 reuse 开关；仅外部 Roots 持观察，不写缓存或分配源 Stage ID。共用生产 driver 已消费 compiler/prefix、prepared registry 和安装回执；共享实际 Exchange 的 cut 见证按节点身份收集一次，各分支读取路径独立保留。源创建点两次缓存选择已接现有 source graph 准入；仍须 mapper/split 输入域及集中验收；无新 Worker wire 或默认切换，见[唯一 owner](spark-aqe.md#native-source-replan-graph)。

`plan/physical_lowering.hpp` 的 ComputationInputOrigin/PhysicalTaskInputTrace 是原编译器暂存元数据，仍归 `lemo_plan`；`lowering/physical/src/physical_regions.cpp` 及 multi-output 合成沿既有端口重排生成/传递，归 `lemo_physical_compilation`。entry 消费它签发 exact lowering 的 source_read，不进入 Task wire/状态或反向引用 entry，见[原候选图 owner](spark-aqe.md#native-source-replan-graph)。

`aqe_observer/source_observer.cpp` 的 source registry 版本安装归 `lemo_native_source_aqe_observer`。重规划侧从私有 Prefix 提供已安装的编译快照、原 NativeJob 父域与实际 cut/alias/reader 见证；仅更新当前绑定与 Result required 闭包，原 State/output digest/runtime/outcome/registration/历史 cell 不替换。旧 Factory 以 Member 保活，未完成 cell 仍由原 observer close 收尾；新单桶 Hash 仅扩 source Factory，legacy coalesce 资格不变。无新下层依赖或 Worker wire；生产 driver 已接安装回执与 source 采用，运行验收仍未完成，见[唯一 owner](spark-aqe.md#native-source-replan-graph)。

`execution/shuffle_partition_spec.hpp` 的 `shuffle_partition_range` 归 `lemo_spark_execution`，是四种 Spark 读取规格的共用区间转换；native reader 与候选 compiler 共同消费。`plan/shuffle_read_layout.hpp` 归原 `lemo_plan`，只提供数值矩形／配对覆盖证明，无运行时对象或 Worker wire；entry compiler 持原 mapper 基数并在围栏复核，普通 reducer replay 已消费覆盖证明。mapper/split Task 重放及 Join 配对到实际计算的签发尚未接通，见[输入域 owner](spark-aqe.md#native-source-replan-graph)。

Source 两次缓存选择的 Reuse/Create/Defer hook 归 `lemo_spark_execution`，默认复用行为不变；不同 cut 的完整 PP 提案、精确选择复核和拒绝回执归 `lemo_native_adaptive_plan`，沿原 pending_replan/Coordinator 安装。原 source cache 可认证未提交但已签发同一 runtime/outcome/reader 的实际 Stage，不能凭 canonical 相等导入外来 producer。 截断缓存 producer 时仍由原 compiler 签发消费位置 Exchange 的 alias 见证；cache-only PP 准入保原 LP 的 Stage 替换记录，不增加 source graph authority。Source 准入等待的队列屏障归 `lemo_spark_execution` 的 AdaptiveSparkPlanExec；具体 native 三类 pending 判定归 `lemo_native_adaptive_plan`，回执后原队列续接归 `lemo_native_adaptive_result`。`lemo_master` 的 observer 只接收 source_revision_pending 数字 Stage 观察并在原 Coordinator 未启动 Stage 围栏继续准备；新图仍由原 DAG generation 重启，无新反向依赖、Worker wire、输出或 Attempt 权威。范围与未验证状态见[准入事件续接](spark-aqe.md#native-source-replan-graph)。

生产 source 换图的 `prepare_revision` 由 entry 消费最终 `NativeJobCompilation` 的只读父域/角色证据，复用 registry 现有依赖校验，独立于 EP Task 可达性维护 source required 闭包。driver 保留真实 Job 与 EP 双侧祖先；EP historical_stages wire 分类不变，零 Task 不伪造 Task 输入。没有新增模块依赖或受管 Job 字段，未验证范围归[source 换图 owner](spark-aqe.md#native-source-replan-graph)。

`NativeSourceReplanIds` 归 `lemo_native_aqe_replanning`，生产 revision driver 和 Prefix compiler 共同消费其按查询持有的数字身份预算实现；driver 不再拥有另一套窄整数计数器。预算只由外部 execution owner 持有，无规划图/回调/运行时状态，不进入 NativeJob 或 Task wire；source QueryStage ID 创建点不变，见[source 换图 owner](spark-aqe.md#native-source-replan-graph)。

CollectMetrics 的 `with_native_input` 视图及 traced 原 observation 引用归 `lemo_spark_execution`；实际 RDD 输入来源认证仍归 spark_task backend，初次/source 换图 lineage 重连归 `lemo_native_aqe_replanning`。普通 Spark copy 不共享该观测；封闭 RDD/Task 仍只接原 sealed native accumulator，不持规划图。三个实际对齐消费者与未验证范围归[source 观测身份 owner](spark-aqe.md#native-source-replan-graph)。

候选编译器的 CollectMetrics 归一化与 source/Task observation Roots 复核归 `lemo_native_aqe_replanning`；prefix Job metadata 和原 `lemo_master` NativeJob 安装保活仅共享既有指标 factory 的原生句柄，不重新创建运行中完成账本或导入规划图。prefix historical_stages 按最终 EP Task 可达性重算，source Job 父域认证不替代该字段。实现与未验证范围归[指标配方/寿命 owner](spark-aqe.md#native-source-replan-graph)。

生产 SourceReplan 与候选 API 现共用 entry 的 NativeSourceReplanCompilation/prefix/read replay；sealed prefix 是 prepared registry 的公开输入，raw cut/Job 准备仅是私有实现。原 master observer 的 validate_source_revision 只转交 source 输入观察，Worker 准入后与采用回执处的复核不接管安装/选中输出。固定外部 PlanInput 对账迁入原合并器；无新反向依赖、Worker wire 或执行阶段，见[共用生产准备链](spark-aqe.md#native-source-replan-graph)。

查询编译诊断的 `common/compilation_diagnostic_scope.hpp` 是纯标准库栈帧/观察叶接口，
Catalyst/Execution 只允许引用该头，不依赖 common 日志后端。边界检查约束其标准头白名单；
common/compilation_diagnostic.hpp 在原生适配与角色组装层连接已有 JSON 日志。
跨线程只交接 LogContext 的原有值身份，范围与限制见[运行诊断](runtime-observability.md#查询编译失败诊断)。

PythonUDAF 所需 `catalyst/expressions/python_udaf.hpp/.cpp`、UnevaluableAggregateFunc/PrettyPythonUDF 和 NonSQL 诊断分派归既有 `lemo_catalyst_expressions`；具体 PP `execution/python/aggregate_in_pandas_exec.hpp/.cpp` 归 `lemo_spark_execution`，仅依赖既有 Catalyst/SQLConf/PythonSQLMetrics。没有新模块或反向依赖；定义、mock 与验证边界见 [表达式 owner](catalyst-expressions.md#python-udaf-definition) 和 [PP owner](spark-plan.md#aggregate-in-pandas-definition)。

V1 fallback 所需 `catalyst/connector/write/v1_write.hpp` 与 `connector/metric/custom_metric.hpp`、`custom_task_metric.hpp` 归 Catalyst 既有描述层；具体 `execution/datasources/v2/v1_fallback_writers`、`append_data_exec_v1`、`overwrite_by_expression_exec_v1` 和 SQLMetrics 的显式 custom factory mock 归 `lemo_spark_execution`。仅沿原 Catalyst/Accumulator/Session 依赖，无新模块、数据 codec 或提交权威；见 [接口 owner](catalyst-catalog.md#v1-write-definition) 和 [PP owner](spark-plan.md#append-data-v1-definition)。

StagingTableCatalog 默认重载实现 `catalyst/catalog/staging_table_catalog.cpp` 与原 TableCatalog/CatalogV2Util 同归 `lemo_catalyst_analysis`；StagedTable/TransformArray 描述头沿原 Catalyst 受管目录类型。`execution/datasources/v2/atomic_replace_table_exec` 与 DataSourceV2Utils 的单个 commitMetrics 方法归 `lemo_spark_execution`，只沿原 Session/SQLMetrics/Catalyst 依赖，无新库、表提交权威或数据 codec；见 [目录 owner](catalyst-catalog.md#staging-table-definition) 与 [PP owner](spark-plan.md#atomic-replace-table-definition)。

`execution/datasources/v2/v2_create_table_as_select_base_exec`、`create_table_as_select_exec` 归既有 `lemo_spark_execution`，仅沿原 LeafV2Command/Session/Catalyst 目录与受管 LogicalPlan 依赖；父 helper 仍 mock，无新模块或提交职责。源字段、签名和未实现执行边界见 [CTAS owner](spark-plan.md#create-table-as-select-definition)。

`execution/datasources/v2/atomic_create_table_as_select_exec` 归 `lemo_spark_execution`，复用既有 CTAS 基类和 commitMetrics helper；`catalyst/catalog/table.hpp` 的 Ptr 仅命名原受管 Table 引用域，供既有 callback/夹具使用，无布局/依赖变化。定义、eager 顺序和执行缺口见 [原子 CTAS owner](spark-plan.md#atomic-create-table-as-select-definition)。

`execution/datasources/v2/replace_table_as_select_exec` 归既有 `lemo_spark_execution`，复用 CTAS 父类及 InvalidateTableCacheFunction3，只有原 Catalyst/Session/目录依赖；无新提交阶段或回滚权威。字段、普通替换失败边界与 mock 范围见 [RTAS owner](spark-plan.md#replace-table-as-select-definition)。

`execution/datasources/v2/atomic_replace_table_as_select_exec` 归既有 `lemo_spark_execution`，只复用 CTAS 父类、staging 目录、commitMetrics 与 InvalidateTableCacheFunction3；无新库、协议或提交权威。八字段、eager 指标及运行 mock 范围见 [原子 RTAS owner](spark-plan.md#atomic-replace-table-as-select-definition)。


`catalyst/connector/write/physical_write_info.hpp` 与 `physical_write_info_impl.hpp` 沿 LogicalWriteInfo 同归 Catalyst 描述层，复用 PlanningHeapObject/PlanningFields，无新增依赖；它们是写入 PP 的必要元数据抽象，见[接口 owner](catalyst-catalog.md#physical-write-info-definition)。未引入 Task 数据类型、codec 或提交权威。


`execution/base_script_transformation_exec.hpp`、`spark_script_transformation_exec.hpp/.cpp` 与既有 ScriptTransformationIOSchema 同归 `lemo_spark_execution`，只沿 SparkPlan/Catalyst 元数据依赖。运行进程、流、Hadoop/iterator/thread 仅是不透明签名域，未引入 JVM/外部库、Task codec 或实际执行；见[PP owner](spark-plan.md#script-transformation-definition)。


`execution/codegen_support.hpp/.cpp` 属于 `lemo_spark_execution`，只沿原 SparkPlan/规划堆与既有 sql 配置公共接口读取 SQLConfRuntime 的 testing 观察；不直接包含 configuration 实现头，无新增库/模块。封闭 trait mixin 的唯一 parent Member 由组合树根 Trace，CodegenContext/ExprCode 为临时不透明名义域，未引入 JVM、SQL 值 codec 或 Task 执行；见[抽象 owner](spark-plan.md#codegen-support-definition)。


`execution/sample_exec.hpp/.cpp` 归 `lemo_spark_execution`，复用既有 CodegenSupport/unary 单根、QueryExecutionSession 和 SQLMetricsMapLease；child 与指标 Session 均由原规划堆 Trace，原生 accumulator 沿现有 qualification 持有。无新库、Task 计算、RNG、codec 或提交权威；见[PP owner](spark-plan.md#sample-definition)。


`execution/input_rdd_codegen.hpp/.cpp` 归 `lemo_spark_execution`，复用原 CodegenSupport/SparkPlan/规划堆及原生批次 PlanningRDD。CodegenSupport 的 private friend 只为固定源子 trait 的封闭构造，原 parent 字段/Trace/公开方法/布局不变；无新库、数据执行、codec 或状态权威。见[抽象 owner](spark-plan.md#input-rdd-codegen-definition)。

`execution/input_adapter.hpp/.cpp` 同归 `lemo_spark_execution`，复用原 UnaryExecNode、InputRDDCodegen 与 TreeNode 展示覆盖点。child 和 codegen parent 沿原单根 Trace；SparkPlan 的确切 InputAdapter 友元只适配源 sql 包 raw broadcast 访问，没有新增公开 hook、载荷 qualification、RDD/Task 阶段、codec 或状态权威；见[节点 owner](spark-plan.md#input-adapter-definition)。

`execution/whole_stage_codegen_exec.hpp/.cpp` 同归 `lemo_spark_execution`，复用原 Unary/Codegen、Session copy hook、SQLMetricsMapLease、TreeNode 展示与 CodeAndComment 元信息。三个已用配置 getter 归 `lemo_sql_configuration`；DuckDB 类型桥只读取既有描述访问器，未引入内核计算、广播资格、wire、Task 或第二 Session/执行权威。静态 timer 对应源 companion，不分配 stage ID；见[节点 owner](spark-plan.md#whole-stage-codegen-definition)。


`execution/blocking_operator_with_codegen.hpp` 是 `lemo_spark_execution` 的 header-only 描述抽象，沿既有 CodegenSupport 组合/Trace 与 private 固定子 trait 构造；无新源库、buffer、计算、Task codec 或状态权威。见[抽象 owner](spark-plan.md#blocking-codegen-definition)。


`execution/serialize_from_object_exec.hpp/.cpp` 归 `lemo_spark_execution`，沿既有 ObjectConsumer/ReferenceAllColumns/CodegenSupport 和 Catalyst NamedExpression 受管字段依赖，无新库、RDD/Task 执行、值 codec 或状态权威；见[PP owner](spark-plan.md#serialize-from-object-definition)。


现有 `execution/objects.hpp/.cpp` 的 DeserializeToObjectExec 组合原 CodegenSupport，仍归 `lemo_spark_execution`；旧 unary/producer 根与 native backend 函数体保留，parent Member 只由组合 Trace 纳入原规划堆。没有新依赖、数据路径或执行阶段；见[定义补齐 owner](spark-plan.md#deserialize-codegen-definition)。


现有 `execution/sort_exec.hpp/.cpp` 组合原 BlockingOperatorWithCodegen，仍归 `lemo_spark_execution`，原四字段与 backend 函数体保留；parent Member 只由原规划堆根 Trace，无新增库/内核/数据路径。其余 Sort 配置/指标/sorter 接口缺口见[节点 owner](spark-plan.md#sort-codegen-definition)。

`modules/query/execution/include/lemo/execution/hive/hive_script_transformation_exec.hpp` 与 `src/hive/hive_script_transformation_exec.cpp` 仍归既有 `lemo_spark_execution`，通过 BaseScriptTransformationExec/ScriptTransformationIOSchema 共用同一 PP/GC 根；新 namespace 不新增模块或 Hive/JVM 依赖。只定义四字段及不透明瞬态 helper 签名，运行边界见 [Hive PP owner](spark-plan.md#hive-script-transformation-definition)。

`execution/debug/set_accumulator.hpp` 属既有 `lemo_spark_execution`：源 SQL debug helper 复用 `lemo::util::AccumulatorV2`，header-only 容器引用适配不新增模块、执行阶段、规划 native qualification 或 codec；定义边界与 DebugExec 剩余范围见 [PP owner](spark-plan.md#debug-set-accumulator-definition)。

`execution/debug/debug_metric_lease.hpp` 属既有 `lemo_spark_execution`，仅对精确的普通 Long/nullable-string Set counter 所有权类型提供封闭 NativeQualification；不修改 RDD accumulator、全局 registry、Context 或 Task 协议，不放行任意 shared_ptr。实际 source 依据与剩余 DebugExec 定义见 [PP owner](spark-plan.md#debug-metric-lease-definition)。

`execution/debug/debug_column_metrics.hpp` 属既有 `lemo_spark_execution`，依赖已有 Session、planning heap 与闭合指标 lease；仅为 ColumnMetrics 的隐式外部身份及特定 fixed-length 引用数组提供 native 定义，不新增 PP、模块、Task/collector 入口或通用对象桥。源依据、表示差异及未组装 DebugExec 的范围见 [PP owner](spark-plan.md#debug-column-metrics-definition)。

`execution/debug/debug_exec.hpp` 与 `src/debug/debug_exec.cpp` 属既有 `lemo_spark_execution`，只组合原 Unary/Codegen 角色及三个已审查的 Debug 前置类型；scope 读取的 Session 供原复制 hook 使用，没有新建 Session 栈、Stage/Task 或业务 I/O。自身定义、接口委托与运行 mock 见 [PP owner](spark-plan.md#debug-exec-definition)。


`execution/datasources/v2/v2_command_exec.hpp/.cpp` 的 V2 角色与单根组合模板、SetVariable 的 UnaryLike 适配以及 InsertAdaptiveSparkPlan 的同计划视图识别均归既有 `lemo_spark_execution`。LeafV2 继续是 LeafLike[SparkPlan]；公共模板可组合真实 LeafExecNode/UnaryExecNode，不增加模块、计划包装、执行阶段或 wire 合同。Session/完成结果仍沿原 managed Member/Trace 与原 DuckDB backend，采用已确认的显式角色→计划视图；字段、缓存、失败/复制及未编译边界见 [V2 公共组合 owner](spark-plan.md#v2-command-composition)。


`catalyst/plans/logical/v2_resolution_plans.hpp/.cpp` 的 ResolvedTable 继续归 `lemo_catalyst_plans`，只消费既有 TableCatalog/CatalogPlugin/Table/Identifier 和受管 Attribute 描述；create schema 工厂实现归既有 `lemo_catalyst_analysis` 的 `data_source_v2_relation.cpp`，复用同处的 V2 columns→schema 元数据消费者；纯描述仍不反向链接 analysis 或查询执行，未新增模块依赖。`execution/datasources/v2/show_columns_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，组合已确认 V2 角色和实际 LeafExecNode，持有 ResolvedTable 非 child 元信息，没有新增模块或运行 provider。[元信息 owner](catalyst-catalog.md#resolved-table-definition)和 [PP owner](spark-plan.md#show-columns-definition)分别记录字段、接口与未运行边界。


`execution/datasources/v2/show_create_table_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，消费原 V2 角色、LeafExecNode 与 ResolvedTable；ddl_runtime 的 StringBuilder/Iterable[String] 只用于 private helper 的不透明临时引用签名，不实例化或留存于规划图，不新增模块、运行 API 或 JVM/serde 依赖。字段、十个 helper 及 mock 边界见 [ShowCreateTable owner](spark-plan.md#show-create-table-definition)。


`execution/datasources/v2/show_functions_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，仅消费原 FunctionCatalog/CatalogPlugin 角色与 V2/LeafExecNode 单根组合，六字段受管保存；不引入 registry provider、目录状态、UDF 执行、模块或 JVM 依赖。接口、比较/复制、run/过滤 mock 和未运行边界见 [ShowFunctions owner](spark-plan.md#show-functions-definition)。


`execution/datasources/v2/show_namespaces_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，只消费原 SupportsNamespaces/CatalogPlugin 角色和 V2/LeafExecNode 单根组合；四字段受管持有，不新增目录状态、RPC、模块或 JVM/运行依赖。字段/复制/default、legacy 与 pattern 的待实现执行合同及 mock 边界见 [ShowNamespaces owner](spark-plan.md#show-namespaces-definition)。


`execution/datasources/v2/show_tables_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，沿原 TableCatalog/CatalogPlugin 与 V2/LeafExecNode 组合持有四字段；private helper 的 Identifier 仅为现有 connector 类型的瞬态参数，不新增模块、目录/临时视图状态、provider、RPC 或 JVM 依赖。接口、复制/default 与 run/isTempView mock 边界见 [ShowTables owner](spark-plan.md#show-tables-definition)。


`execution/datasources/v2/show_tables_extended_exec.hpp/.cpp` 归既有 `lemo_spark_execution`，消费原 TableCatalog/CatalogPlugin 与 V2/LeafExecNode，四字段中 pattern 为 String；private helper 的 catalogName/connector Identifier/Table 只为临时参数，不新增详情存储、分区/临时视图状态、模块、provider 或 JVM 依赖。定义与 run/getTableDetails mock 见 [ShowTablesExtended owner](spark-plan.md#show-tables-extended-definition)，源同文件分区 PP 不合并入此实现。

`catalyst/connector/write/batch_write.hpp` 与 `writer_commit_message_array.hpp` 同归既有 Catalyst connector/write 层，前者为受管接口，后者仅为 transient runtime 消息数组引用，不存入规划图、不提供编码或新增模块依赖；见 [BatchWrite owner](catalyst-catalog.md#batch-write-definition)。DataWriterFactory 接口见下条，实际 writer/提交执行归后续已有执行接缝。

`execution/datasources/v2/stream_writer_commit_progress.hpp` 归 `lemo_spark_execution` 的 V2 写描述层，复用既有规划字段/受管根，不新增模块依赖；它不是 PP、stream runtime 或提交服务，见 [进度定义 owner](spark-plan.md#stream-writer-commit-progress-definition)。

`catalyst/connector/write/data_writer_factory.hpp` 同归既有 Catalyst connector/write，提供 transient runtime 工厂接口及 DataWriter/InternalRow 名义返回域，无规划图字段、NativeQualification、行表示、新模块或传输依赖；见 [DataWriterFactory owner](catalyst-catalog.md#data-writer-factory-definition)。

`execution/joins/join_codegen_support.hpp` 归现有 `lemo_spark_execution`，沿 BaseJoinExec 与 CodegenSupport 的封闭单根组合，无新模块、依赖、Task 协议或行计算。CodegenSupport 只增加该源子角色的受限构造友元，见 [JoinCodegenSupport owner](spark-plan.md#join-codegen-support-definition)；既有具体 Join 的角色接入仍未完成。

`execution/generate_predicate_helper.hpp` 归 `lemo_spark_execution`，复用既有 Catalyst PredicateHelper/ExprId 与 CodegenSupport 名义类型；只提供无状态 source helper 和受约束自类型组合，无新依赖、GC 字段、Task 协议、行求值或生成代码实现。见 [GeneratePredicateHelper owner](spark-plan.md#generate-predicate-helper-definition)。

`execution/data_source_scan_exec.hpp/.cpp` 归 `lemo_spark_execution`，消费现有 BaseRelation、TableIdentifier、StreamSourceAwareSparkPlan、Session/SQLConf 及 PlanningRDD 视图，无新增依赖、协议或扫描 provider。TableIdentifier 的空段 unquoted 拼接修正仍归 Catalyst 元信息类型；见 [DataSourceScanExec owner](spark-plan.md#data-source-scan-definition)。

`catalyst/catalog/byte_array.hpp` 是既有 MetadataArray<int8_t> 的代码/包字节描述别名；`table_change_arrays.hpp` 只增加该 exact 标量 store 分支，沿原 Catalyst 元信息/受管字段依赖，不新增 SQL 值类型、计算或传输依赖。Source 字段域、身份与剩余 R/Arrow 范围见 [Array[Byte] owner](spark-plan.md#code-byte-array-definition)。

`catalyst/expressions/codegen/code_and_comment.hpp` 是 Catalyst codegen 的普通 runtime 元信息定义，仅含 nullable UTF-16 文本与共享 map 观察，不引入新的 GC 字段资格、模块依赖、代码编译器或 SQL 值/codec。默认相等/hash、map 别名及语言适配见 [CodeAndComment owner](spark-plan.md#code-and-comment-definition)。

`execution/datasources/v2/data_writing_spark_task_result.hpp` 归现有 `lemo_spark_execution` 的 V2 写结果定义；仅消费既有 Catalyst connector/write runtime 消息，不新增模块依赖、规划根、NativeQualification、行编码或 Task/提交协议。`connector/write/writer_commit_message.hpp` 的虚对象观察仍归 Catalyst connector/write，保留 provider 决定消息相等/hash 的职责；结果与限制见 [结果 owner](spark-plan.md#data-writing-spark-task-result-definition) 和 [消息 observer owner](catalyst-catalog.md#writer-commit-message-observation)。

`execution/datasources/v2/writing_spark_task.hpp` 与 `data_writing_spark_task.hpp` 归现有 `lemo_spark_execution`，只提供 source bounded runtime 接口、通配视图与单例，run/write 明确 mock。复用已有 RDD Iterator/TaskContext、SQLMetric 及结果/工厂类型，无新依赖、规划根或 Task/提交协议。`catalyst/connector/write/data_writer_runtime_fwd.hpp` 归既有 Catalyst connector/write，集中 factory 既有前置域及专用名义 JavaIterator；不依赖 execution、不实现行表示/迭代/serde，不注册 NativeQualification。合同与缺口见 [WritingSparkTask owner](spark-plan.md#writing-spark-task-definition)。

`execution/datasources/v2/v2_table_write_exec.hpp` 归既有 `lemo_spark_execution` 的 V2 抽象节点层，复用已批准 V2CommandExecNode<UnaryExecNode>、Catalyst BatchWrite、进度描述、SQLMetricMapLease 和 runtime 默认 task 视图；不新增依赖、根/Session/提交权威或 Task wire。唯一 query 沿现有 prepared child，optional progress 与 lazy metrics 按既有字段闭包 Trace；定义/语言适配与 writeWithV2 mock 范围见 [V2TableWriteExec owner](spark-plan.md#v2-table-write-definition)。

`execution/datasources/v2/v2_existing_table_write_exec.hpp` 归既有 `lemo_spark_execution`，继承 V2TableWriteExec，消费现有 Catalyst Write/CustomMetric 和 UnitFunction0。源 write 字段为单一 Member，eager metric 通过既有封闭 lease 准备/Trace；run 只补 source try/finally/refresh 控制流，真实写入及 postDriverMetrics 仍 mock。无新模块、Task/metric 跨域资格、协议、提交或恢复权威，见 [ExistingTableWrite owner](spark-plan.md#v2-existing-table-write-definition)。

`execution/command/resource_descriptions.hpp`、`catalog_control_descriptions.hpp` 、`legacy_function_descriptions.hpp` 、`database_descriptions.hpp` 、`table_descriptions.hpp` 、`table_listing_descriptions.hpp` 、`partition_command_descriptions.hpp`、`configuration_descriptions.hpp` 、`describe_relation_json_command.hpp` 、`legacy_table_metadata_descriptions.hpp` 、`legacy_describe_commands.hpp` 、`insert_into_data_source_dir_command.hpp` 、`create_sql_function_command.hpp` 、`legacy_column_schema_descriptions.hpp` 、`table_creation_descriptions.hpp` 与 `create_data_source_table_as_select_command.hpp` 沿既有 `lemo_spark_execution` 的逻辑命令描述归属，
只组合已有 RunnableCommand/LeafRunnableCommand 与 owned 路径、受管输出属性；
未增加资源加载、列表/目录/缓存/函数服务或 PP 路由。源 run 仍拒绝，LP-only 字段及准入状态见
[LogicalPlan owner](catalyst-logical-plan.md#资源命令-lp-描述与执行拒绝)。
实例合同测试仅 PRIVATE 链接原 execution 库以消费该 owning header，不建立产品
Catalyst plans→execution 的依赖。


本轮 LP 元数据表达式 `catalyst/analysis/field_name.hpp` 与
`plans/logical/v2_column_identity_commands.hpp` 同归 `lemo_catalyst_plans` 的描述合同；
它们只组合已存在的 StructField qualification、TableChange/metadata arrays，
不依赖 analysis 实现目标，不增加执行阶段或 Catalog 写入消费者。


`execution/datasources/insert_into_data_source_command.hpp` 沿既有 `lemo_spark_execution`
数据源描述归属，强引用已有 LogicalRelation 与独立 query；不引入 InsertableRelation
运行接口、Dataset 执行或任何 Row 转换。

`catalyst/plans/logical/create_index.hpp` 同归 `lemo_catalyst_plans`：组合 FieldName 的
GC 元数据表达式及 owned 属性 map，不链接索引执行或 analysis 实现。


`catalyst/catalog/identity_column_spec.hpp`、`plans/logical/column_definition.hpp`、
`table_specification.hpp`、`v2_create_table_commands.hpp` 沿既有 `lemo_catalyst_plans`
纯描述/元数据合同归属。TableSpecBase 的多形态通过受管具体备选值保存，V2CreateTablePlan
按 C++ self-type 角色组合；无第二 GC 根、未追踪接口指针、analysis 实现依赖或执行阶段。
默认值只将现成 native Literal 交给既有 ColumnDefaultValue/ColumnImpl；私有注解 JSON
复用既有 CatalogV2Util 解析格式，不作为计算中间数据传输。

`execution/datasources/create_table.hpp` 归既有 `lemo_spark_execution` 数据源声明层，
复用该目标的 CatalogTable 诊断与 SaveMode；没有 plans→execution 依赖。
SQLFunctionNode/SQLTableFunction 的诊断补齐留在既有 analysis 实现归属，
不新增目录服务、JVM 调用或函数执行依赖。

`plans/logical/v2_create_table_as_select.hpp` 同归 `lemo_catalyst_plans`，
组合既有 AnalysisOnlyCommand/CTE/TableSpec 描述。partition reference 的私有 struct
元数据查找不调用分析服务或执行器；不增加 plans→analysis/execution 实现依赖。

`plans/logical/insert_into_statement.hpp` 归 `lemo_catalyst_plans`，
组合已存在 CTE/LogicalPlan 形状和 closed native map 字段，不依赖写入执行模块。
隐藏 table 是受 GC 管理的 Product 计划字段；不增加第二套 SQL 或写入协议。

`execution/command/alter_view_schema_binding_command.hpp` 归 `lemo_spark_execution`
既有命令描述层，复用 owned TableIdentifier 与 plans 的 ViewSchemaMode。Generate 的完整
诊断留在原 `lemo_catalyst_plans` 实现，不增加计算或规划模块依赖。

`analysis/view_type.hpp` 是 `lemo_catalyst_plans` 的纯 enum 元数据；CreateTempView
collation self-type 沿既有 v2_view_commands.hpp。execution 的
`command/analysis_only_runnable_command.hpp`、`command/create_view_command.hpp`、
`datasources/create_temp_view_using.hpp` 归 `lemo_spark_execution`；无状态 RunnableCommandRole
避免两个 Command/GC 根。读取 AnalysisContext 快照沿既有 execution→optimizer→analysis
依赖，不加 plans→analysis 实现依赖、模块边或上下文持久捕获。

`plans/logical/sql_scripting_control_descriptions.hpp` 同归 `lemo_catalyst_plans`，
复用原 SQL scripting 描述与 Command/LogicalPlan 根；CompoundPlanStatement 为 self-type
接口，CompoundPlanNode 仅是普通 LP 的 C++ 组合基类。可变条件 map/set 为受管纯元数据，
没有解释器、Row/value serde、外部 Throwable owner 或 analysis/execution 实现依赖。

两个已有文本命令的 LP 独立构造、opaque plugin 字段与无后端拒绝归 `lemo_spark_execution` 的 `command/explain_command.hpp/.cpp`、`external_command_executor.hpp/.cpp`；没有新增模块依赖。合同和验证边界见 [LP 命令描述](catalyst-logical-plan.md#explaincommand-与-externalcommandexecutor-描述)。

`catalyst/plans/logical/unresolved_data_source.hpp` 归 `lemo_catalyst_plans`，仅保存批处理来源声明并拒绝 streaming，复用既有 PlanSchema/options/metadata 描述，不承担 provider 查找、文件发现或 schema 推断；见 [LP 合同](catalyst-logical-plan.md#unresolveddatasource-批处理描述)。

`catalyst/analysis/partition_spec.hpp` 与 `catalyst/plans/logical/v2_partition_commands.hpp` 归 `lemo_catalyst_plans`；PartitionSpec 的 identity 复用既有 LocalRelationData 受管只读原生存储，六个命令仅声明表达式与表 child，不新增 analysis 实现依赖、InternalRow runtime 或分区写入执行。见 [V2 分区 LP](catalyst-logical-plan.md#v2partitioncommand-与六个分区描述)。

既有 `catalyst_column_pruning_test` 为闭合 ingress→`bind_sample_controls` 及诊断符号，PRIVATE 链接已有 `lemo_duckdb_planning`、`lemo_transport`，与独立 LP 准入夹具一致；仅测试组装，不改变产品模块依赖或迁移 sample 代码。

LateralJoin/LateralSubquery 的完整 native Product 诊断及 AsOfJoin 的 derived resolved 缓存均归既有 `lemo_catalyst_plans`，未新增层间依赖；AsOf 绑定/求值仍在原 `lemo_catalyst_duckdb` 消费侧。LP 证据见 [Lateral](catalyst-logical-plan.md#collectmetrics-与-lateral-描述) 和 [AsOf](catalyst-logical-plan.md#asofjoin-逐项描述)。

列变更四个 LP、QualifiedColType/AlterColumnSpec/FieldPosition 与 ClusterBySpec 归 Catalyst plans；cluster_by_spec.cpp 加入既有 lemo_catalyst_plans，复用该目标的 yyjson 元信息依赖，不新增模块边、SQL 求值引擎或目录写入权威。

本轮对象尾部与 Project companion 归 `lemo_catalyst_plans`，复用现有函数/encoder/表达式元描述；ProjectSchemaExpressionDescription 是原生 AST/ANSI policy 资格边界，不拥有 evaluator 或状态。PartitionStatistics/ColumnStatisticsSchema 归 `lemo_spark_execution` 的 columnar 描述，派生 schema 不负责逐行统计；InMemoryRelation 复用已有 CachedRDDBuilder/CacheRuntime/Session。模块链接边界未增加。
