# 元信息服务与来源描述

本文维护 Catalog/Namespace/Table 对象、稳定身份、描述、目录管理和来源 provider 的职责。受管 Iceberg 内表的固定读取持有、提交、恢复和 GC 归[受管内表设计](managed-tables.md)，当前服务接口归[元信息服务参考](../reference/metadata-service.md)。外部表仍使用的 Catalog 接口见[Catalog 参考](../reference/compatibility/catalog.md)。

## 阅读入口

- [对象与权威](#对象模型与权威归属)、[目录管理](#目录管理契约)。
- [来源描述与执行交接](#固定读取与执行交接)、[外部来源](#外部事务表与既有实现)。
- [标准内表操作](../guides/tables/internal.md)、[受管事务与恢复](managed-tables.md)。

<a id="6-元信息服务"></a>
## 元信息服务

本页 Catalog 的“内部/外部”描述管理归属。新内部表由 lemo 管理，采用标准 Iceberg v2；外部表可以是第三方 Iceberg、Hudi 等，保留来源权威。元信息服务是独立角色，内部按目录管理、来源 provider 和格式事务适配分层；角色如何组合成进程见下述部署模式。内部表不再支持旧自有 Parquet 快照格式。

元信息是独立服务角色，对外采用参考 Doris 的 Catalog → Database → Table/Column 描述与管理能力。服务契约与内部保存、加载方式分离：Doris 用于目录管理和对象接口；内部 Iceberg 表的详细定义以原生元信息文件为权威，外部表代理来源系统。客户端不依赖服务内部采用 SQLite、元信息文件还是远端接口。分区、分桶描述映射 Iceberg 的 PartitionSpec / PartitionField / Transform。本文不展开数据索引或 transaction；表格式原生事务及现有 TX 封装边界仍见[内部事务表与外部表访问](managed-tables.md#内部事务表与外部表访问)。

### 部署模式与同一实现

部署目标包含 standalone 和 common 两种模式。两者共享表身份、Schema、快照、目录模型、初始化业务逻辑及元数据服务实现，不维护两套表注册权威。Master 只消费 metastore 的服务合同；同进程部署也不能将元数据职责转交给 Master。 `--master-shared-table`／`--master-object-table` 等直接向 Master 注入表定义的产品入口及其文件发现分支已删除，旧参数明确拒绝，不作为第三种模式、common 的降级路径或 standalone 的实现方式。测试数据生成与表初始化必须向同一 metastore 角色登记，Master 的连接配置只携带目录定位信息，不再携带另一份权威表定义。

- **standalone**：metastore 与 Master 同进程组装，元信息调用沿用相同 RPC 和事务合同。每个实例独占根目录，Catalog 只使用 `catalog/data/` 保存持久状态。前台[启动器](../../modules/application/runtime/standalone.py)默认管理该宿主、单个 Worker 和 DuckDB Frontend。Web 直接连接 DuckDB Frontend，旧实例沿用原角色。只支持单机，不提供 HA。原生命令 `standalone HOST:PORT ROOT ...` 仅运行控制端宿主。
- **common**：metastore 与 Master 独立进程，通过 RPC 消费同一服务合同。各角色的 HA 按实际需求另行实现，独立进程不代表已有 HA。

单机实例的启动顺序参考 Spark 4.0.1 的 `LocalSparkCluster.start/stop`、`sbin/start-all.sh` 和 `sbin/stop-all.sh`，并核对了 `SparkContextSuite` 的 local-cluster 场景。先等待控制端恢复和 Worker 注册，再开放前端，关闭时先停止入口，最后解除控制端。Lemo 的 Worker 独立进程隔离计算和临时目录。PG 继续使用 PostgreSQL 17.4 的 `pg_ctl`，参考 `do_status` 与 `t/001_start_stop.pl` 区分已有实例与本次启动的实例，运行期间持有管理锁。任一必需角色退出则结束此次运行，退出时只管理本次启动的服务。启动器被强杀时不能保证清理。目录布局和命令见[单机启动](../guides/deployment/cluster.md#单机启动)。

进程内与 RPC 适配必须保留相同的错误分类、来源身份、操作身份、提交确认和恢复约束。超时与未知提交不能因部署模式改变而被当成成功或重新执行。目录状态与事务状态各沿既有 owner，不因部署组合新增第二份权威。

默认安装部署、启动产品系统的 IT/E2E 及内部执行 SQL 的测试采用 common。测试初始化复用标准的数据生成与元数据初始化入口，通过 metastore 登记和解析表，不将同一表的 Schema、文件清单另行注册到 Master。纯算法 UT、metastore 自身 UT 和仅验证隔离接口的测试按其对象运行，不为无关测试启动完整集群。

**实现状态与约束**：当前入口按上述角色边界组装。独立集群部署描述 version 2 已改为 metastore namespace 定位，默认不再传入表文件；多节点要求共享 HDFS 或 S3 仓库，角色间复用同一存储设置。Linux/Docker 多节点部署尚待运行验收。普通 SQL 测试及 nightly 初始化已接标准内表；nightly 的 control 预算内由正式启动器监督独立 metastore/Master，远端运行仍未验收。旧直接文件注册不再可用，历史/专项脚本的剩余验收单独报告。现有 Master 为 C++17，metastore／Iceberg 服务采用独立 C++23 构建；standalone 源码使用统一 runtime.cmake 与 Runtime，在同一编译器/标准库下只链接一份基础库；正式 --standalone-host 已完成本地编译和部署切换验收：同一仓库先后由 standalone、common、standalone 重启读取，表身份、快照与查询结果一致；不据此外推多机或 HA 能力。当前源码事实见[模块参考](../reference/modules.md)。

### 初始化迁移与现有执行边界

内表种子初始化使用标准 CREATE TABLE 与全列、精确类型的 INSERT SELECT。单个 SELECT 输入可以没有业务表来源，仍交给同一原生规划链；DuckDB／RDD 的 OneRow、Values 及既有 Worker Writer 承担计算与写出。PG 对同类型列的定标遵循[NUMERIC 目标精度转换](../reference/frontend.md#insert-target-projection-followup)。VALUES、DEFAULT、RETURNING、ON CONFLICT 及其他隐式目标列转换仍不支持。权限、自动提交、目标约束、操作身份和原事务确认合同保持。

已有批量 Parquet 数据通过[标准文件导入作业](../guides/tables/internal.md#批量-parquet-初始化)初始化，不展开为巨大的字面量查询。导入清单是单次写作业的输入描述，不是另一个表目录；计算仍归 Worker DuckDB，提交及回收归原 metastore 事务。该适配复用固定 Spark 4.0.1 的 DataFrameReader 显式 Schema/多路径来源及 FileFormatWriter 的子计划→分区 Task→完整输出后提交语义；实读 `DataFrameReaderWriterSuite` 的显式 Schema/路径配置及 `FileFormatWriterSuite` 的空文件、查询 Schema 和 namespace insert 测试。未迁移 Hadoop committer，未运行上游测试；精确 Attempt 和 Unknown 恢复保持本项目既有合同。

SQL-DDL 夹具的输入表通过独立 metastore 的 namespace、普通 PG 建表与写入创建，再绑定至受管来源，不向 Master 传入输入数据文件或另一份 Schema。Spark SQL 家族也统一启动独立 metastore，通过标准建表与 INSERT SELECT 初始化内表；本地生成的 Parquet 文件仅用于独立参考结果，不注册给 Master。迁移同时补齐普通 ordered Join/Expand 的字段 ID 读取封套；输出资格、混合映射和文件类型校验不随之放宽。PG 事务夹具在本地及 HDFS 模式下共用的三行输入和模拟裁剪场景的 257 行 probe 表也使用这一初始化入口，不再保留直接注册分支；非 SQL-DDL 的三行输入保持一次写入、单数据文件，正常裁剪开关比较在重启前等待读取持有排空；故障代理对初始化与只读 fixture 命名空间透明转发，故障与发布计数仍针对被测表。真实 HDFS 故障组合、大规模输入及历史专项脚本仍有运行验收缺口；standalone 已通过上述本地切换验收，远端部署的验证边界单独报告。

字段映射适配核读固定 DuckDB 2.0.0 的 `src/common/multi_file/multi_file_reader.cpp::MultiFileReader::Bind` 及 `test/parquet/test_parquet_schema.test`：整数键按字段 ID 绑定，映射在查询算子前完成。Lemo 复用现有 native 文件扫描，不新增映射算法；保留更严格的字段类型与必填字段校验，未知或不一致映射仍报错。上游测试未执行；本项目证据分别覆盖协议往返、重命名／换序文件的 Join 结果与排序，以及内表上的 Spark SQL 场景。

首次探测的 INSERT VALUES 与无表来源 INSERT SELECT 均被旧前端门禁拒绝，报告 `runs/test-runner/20261216T161646Z-dffe637b`、`runs/test-runner/20261216T162129Z-dfba78c0` 保留。后续源码核对确认已有 OneRow／Values 执行链，不能据空结果适配推断非空种子计算缺失；当前改动复用此路径，不新增 Task 阶段或传输协议。

### 对象模型与权威归属

```text
CatalogManager
  └─ Catalog
       ├─ InternalCatalog
       │    └─ Database
       │         └─ InternalTable → Column、PartitionSpec
       └─ ExternalCatalog
            └─ ExternalDatabase
                 └─ ExternalTable → 远端表定义的映射
```

这些名称表达对象职责，不冻结 C++ 类名或 ABI。沿用 Doris 的内部目录组织、公共访问接口、内部/外部实现分层、名称与 ID 查找、加锁管理和恢复流程；内部表不移植 Doris OlapTable 的原生存储实现。

| 对象 | 内容与责任 | 权威及保存方式 |
|---|---|---|
| CatalogManager | 创建、修改、卸载、查找 Catalog，维护 ID 与名称映射并恢复对象 | 保存目录身份与配置；名称映射可从权威记录重建 |
| InternalCatalog | 内置内部目录，管理 Database 集合 | 本地权威；目标采用一个内置内部目录 |
| ExternalCatalog | 外部连接器类型、配置、远端访问和缓存生命周期 | 本地持久化挂接配置；远端库表定义仍以来源为准 |
| Database / ExternalDatabase | 表名称的组织范围及属性 | 内部保存权威定义，外部按需发现与映射 |
| InternalTable | 稳定表 ID、名称、格式和元信息入口；对外提供完整表描述 | lemo 管理表生命周期与目录入口；Iceberg Schema、字段 ID、分区规格、快照及表属性以原生元信息文件为权威，对象仅加载映射 |
| ExternalTable | 本地与远端名称、来源身份、表描述及格式信息 | 本地代理和可失效缓存，不独立修改远端表定义 |
| Column | 稳定字段 ID、名称、Lemo 逻辑类型、可空性及字段约束 | 从表定义权威来源加载；Iceberg 表不在目录数据库另存可独立修改的列定义，字段引用不依赖名称或序号 |

内部/外部表达管理权，Iceberg/Hudi/普通文件表达格式，两者分开。内部表可以使用 Iceberg 格式；外部 Catalog 也可以代理远端 Iceberg 表。内部 Iceberg 表直接使用原生元信息文件，不在目录数据库重复维护权威 Schema 或分区规则；内存对象与缓存绑定所加载的元信息版本。没有原生表定义的普通文件来源，须由其适配明确权威定义的保存方式，不因统一接口获得 Iceberg 语义。

Database 对应现有单层 Namespace；PG database/schema 与业务命名空间的具体映射另行明确，不据同名概念假设语义相同。当前 local/default 命名及目录管理协议见[首期目录管理契约](#已实现的首期目录管理契约与目标差距)；目标内置目录不据此改名。外部表代理的本地 ID 与远端对象身份分别表达，不能将名称生成的缓存身份视为远端表删除重建后的稳定身份。

“外部不存”指不持久化维护独立权威表定义，不排除连接配置、必要身份映射和可重建缓存。外部加载采用 Doris 的惰性初始化和连接器访问方式；缓存命中、失效与重新加载不能改变远端权威归属。卸载外部 Catalog 不取得或行使远端文件生命周期所有权。

<a id="catalog-column-types"></a>
#### 表字段的类型归属

按[三层类型模型](types.md#type-model)，Catalog 对外提供的表 Schema 只用 Lemo `LogicalType` 描述列的值域。相同表版本、相同字段 ID 在各前端具有相同的逻辑类型。前端可以给出不同的可见类型或拒绝无法表达的映射，不能按查询方言改写表定义。Catalog 无须引入独立的 `CatalogType`，也不保存创建会话的类型对象。

建表或变更列时，前端将声明映射为逻辑类型和持久约束，表适配层检查目标格式能否无损保存并恢复。加载已有表时，适配层从同一版本的来源定义取得逻辑 Schema 和读写所需的存储映射。执行准备将两者绑定到同一表版本和字段身份。存储映射供 Reader、Writer 和提交校验使用，不能作为第二份可修改的表定义。

例如，受管表的逻辑 `TIME` 列可能使用标准 Iceberg 时间列，也可能用带标记的整数保存微秒。两者允许的时间上界不同。读写和提交必须遵循[该字段的实际存储与值域约束](managed-tables.md#内表逻辑类型与-parquet-存储类型)，不能用当前建表默认值解释旧列。

[`MetadataTableInfo` 和 `MetadataRead`](../../modules/catalog/model/include/lemo/catalog/metadata_model.hpp) 的 `schema` 使用 `LogicalSchema`，`storage_schema` 使用独立的 `StorageSchema`。[Iceberg 适配](../../modules/catalog/metastore/src/iceberg/provider_description.hpp)从同一版本同时解析两者。实际存储与默认映射一致时省略存储描述，有差异时保留完整的版本映射。[固定读取](../../modules/query/integration/src/read/fixed_sources.cpp)分别传递逻辑字段和文件读取布局。建表请求使用 `LogicalSchema`，新增列使用 `LogicalType`。文本和 Protobuf 字段沿用原有编码。`MetadataWrite` 持有提交所针对的逻辑字段，文件校验从固定表版本取得实际存储类型。`MetadataViewDefinition` 和 `MetadataViewCurrentVersion` 的字段也使用 `LogicalSchema`，SQL 方言随视图表示保存。详见[类型体系目标](types.md#type-system-goals)。

显式存储描述必须完整。文本和 Protobuf 编解码、Parquet 提交校验均按列核对字段 ID、名称、可空性和该逻辑类型允许的存储类型。同类型列互换 ID 也会被拒绝。固定读取还要核对显式描述与同一版本 Iceberg 扫描得到的文件布局，不能用请求中的描述覆盖文件映射。旧编码省略存储描述时沿用原有读取路径。

### 对外描述与能力契约

元信息服务统一名称解析、对象描述、管理请求和错误语义；表格式、持久化和连接器实现可替换，不要求调用方理解内部类或文件编码。下面定义语义内容，不冻结 RPC 方法名和字段编码；后续实现变更须保持契约，必要协议演进显式版本化。

| 描述 | 必需语义 |
|---|---|
| Catalog | 稳定身份、名称、内部/外部类别、连接器类型、配置版本、可公开属性与能力；不返回明文凭据 |
| Database | 所属 Catalog、名称、身份或来源身份映射、属性 |
| Table | 完整名称、稳定身份及来源身份、管理归属、格式、Schema、布局、存储/元信息定位、定义版本引用与能力 |
| Column / Schema | 字段身份、名称、[逻辑类型](#catalog-column-types)、可空性及 Schema 版本；保留来源类型与转换限制 |
| 布局 | 分区规格、变换及参数、默认/历史规格引用；无法等价映射时显式标记来源语义 |
| 版本引用 | 目录修订、表定义版本、原生快照等分别表达；不将不同来源的版本号强制等同 |

表描述中的 Schema 和布局须来自同一可识别的定义版本；描述响应说明版本及刷新语义，不把缓存中的“当前”宣称为始终最新。支持查询当前描述；历史描述是否可取由来源能力决定。取得某个定义版本不自动固定本次执行的数据视图。

| 能力组 | 服务操作与语义 |
|---|---|
| 发现与解析 | 列举、按名称/身份查找、描述、存在性查询；列举支持有界批次及续取语义，不暗示并发变更下跨页原子视图 |
| 目录管理 | 内部目录访问、外部 Catalog 挂接/配置修改/卸载；内置目录受保护 |
| 库管理 | 创建、描述、修改属性、删除；非空删除及级联规则显式定义，默认不隐式级联 |
| 表管理 | 创建、改名、修改定义、删除；请求明确管理范围与预期版本，删除目录登记与删除数据的语义分开 |
| 刷新 | Catalog/Database/Table 级失效与重新加载；说明刷新范围，不改变来源权威 |
| 能力发现 | 按 Catalog/Table 返回可执行的操作及限制；描述支持不代表扫描或写入支持 |

上述是目标能力集合，不要求每个连接器全部实现。能力判断结合来源、服务实现及权限；只读来源可以仅支持发现、描述和刷新。元信息 Schema/布局变更能力不等于业务数据写入或多语句事务能力。错误至少区分非法请求、对象不存在、已存在/版本冲突、不支持、无权限、来源不可达/IO 和结果未知；不可达不能解释为不存在。管理请求携带可核对的操作身份，重放与冲突语义明确，成功、失败和结果未知分别返回；提交及恢复算法不在此展开。

内部表的 Catalog 原子检查预期版本并发布自有快照及操作回执，transaction 负责构造快照及提交协调。当前 Iceberg Catalog 也使用条件表头更新，由 Iceberg TM 协调；这两个实现不能混称同一表格式，该 CAS 不是所有外部格式的通用提交点。其他来源由各自原生机制决定可见性。Catalog revision 与表格式原生版本引用分别表达。Catalog 不扫描数据文件、不管理计算任务；固定视图与格式元信息解释归表适配。

### 实现与第三方表适配

目录层借鉴 Doris 管理对象身份、名称、父子关系、连接配置和生命周期。详细表定义经统一加载接口取得：内部 Iceberg 表解析当前元信息入口并加载原生文件，第三方表由连接器读取来源 Catalog/服务或格式元信息，然后映射到统一描述。目录的当前元信息入口需要受控更新，不能依靠扫描目录或挑选最大文件名猜测当前版本。

内部 Iceberg 表的 Schema、PartitionSpec、快照和格式属性只在原生元信息中拥有权威表示；服务可缓存反序列化结果，不建立可独立更新的第二份数据库记录。目录身份和入口的持久化与详细元信息文件的持久化分别负责，修改详细定义走来源原生机制，不能仅修改本地 Table 对象。更换缓存、持久化后端或连接器不改变上述对外描述、能力及错误语义。

第三方表为目标范围，通过 ExternalCatalog 挂接，外部 Database/Table 按需发现。连接器负责名称/身份映射、类型与布局转换、版本获取、能力声明、刷新及来源错误映射。连接器类型和表格式分别表达：同一格式可以通过不同目录来源发现。外部来源保留权威，挂接、缓存和卸载不取得远端数据所有权。无法保真映射的类型、布局或操作明确拒绝或标记限制，不能静默丢弃语义。

### 分区与分桶描述

采用 Iceberg 风格的结构，将 bucket 作为分区变换纳入同一份规格，不建立 Doris 原生 Partition → Tablet → Replica 对象树。

| 对象 / 字段 | 含义 |
|---|---|
| PartitionSpec.spec_id | 一份分区规格的身份 |
| PartitionSpec.fields | 有序 PartitionField 集合；空集合表示无分区 |
| PartitionField.source_id | 来源列的稳定字段 ID |
| PartitionField.field_id | 分区字段自身 ID，与来源列 ID 分开 |
| PartitionField.name | 分区字段名称 |
| PartitionField.transform | identity、year、month、day、hour、bucket[N]、truncate[W] 等变换及参数 |
| 表的 default_spec_id 与历史规格集合 | 当前默认规则及解释历史数据所需的旧规则 |

例如订单表的列 2 为 order_date、列 3 为 customer_id，规格 7 可以包含 `(source_id=2, field_id=1000, name=order_day, transform=day)` 与 `(source_id=3, field_id=1001, name=customer_bucket, transform=bucket[32])`。

规格表达规则，实际分区表达 `spec_id + 类型化分区值元组`；文件由格式适配关联对应规格和分区值。元信息目录不因保存规格而全量扫描、复制所有分区或文件清单。一个 bucket 可以包含多个文件，不等于一个 Task、Worker、RDD 分区或 Shuffle bucket。

分区规则变更产生新规格并保留解释旧数据所需的历史规格；默认规格与历史规格分开，不能以覆盖旧规则代替演进。来源字段类型、变换输入/输出类型、参数、NULL 处理和哈希语义必须匹配。外部分区规格优先保留来源原生 ID；缺少原生身份时由适配明确映射规则，不伪造兼容性。

Iceberg bucket 的哈希语义属于变换契约；Hive 分桶、Doris hash distribution 不因列和桶数相同就等价于 Iceberg bucket。能等价表示的来源映射到公共规格；不能等价表示的保留来源描述并明确能力限制，不强行套用 bucket。保存某种变换不表示 Reader、Writer 或规划器已支持它；未知或未支持规则不得用于错误裁剪或写入。

### 管理流程

| 流程 | 对象与步骤 |
|---|---|
| 创建内部 Database/Table | 解析完整名称 → 查找内部父对象 → 加锁并检查同名/前置条件 → 校验 Schema、稳定 ID、分区规格和属性 → 通过原生机制形成详细表定义并登记目录身份/入口 → 发布到名称/ID 查找结构 → 返回描述 |
| 挂接外部 Catalog | 校验类型和配置 → 分配身份并持久化挂接信息 → 注册外部对象；远端连接及库表按需初始化，不要求挂接时全量遍历 |
| 访问内部表 | 按 Catalog/Database/Table 解析 → 解析元信息入口并加载对应版本（可使用版本缓存） → 返回 Schema、格式定位及布局描述 |
| 访问外部表 | 解析外部目录 → 取得 Database/Table 代理 → 使用有效缓存或调用连接器加载 → 映射 Schema、分区规格及定位 → 返回统一表描述 |
| 修改内部表定义 | 检查身份、预期版本与合法性 → 经来源原生机制发布新定义及受控更新入口 → 使相关描述缓存失效；历史分区规格按需要保留 |
| 刷新外部元信息 | 使相应 Catalog/Database/Table 缓存失效 → 下次访问重新加载；不在本地伪造远端 DDL |
| 外部 DDL（后续能力） | 按连接器能力接受或拒绝 → 转发远端操作 → 确认结果并失效缓存；本节不定义事务过程 |
| 卸载与恢复 | 卸载外部目录释放本地连接和代理，不删除远端表；恢复时加载持久化权威对象与挂接配置，重建查找结构，外部缓存按需恢复 |

沿用 Doris 的对象管理与并发保护职责，持久化适配 lemo 当前环境，不要求移植 Doris FE 的 Env、EditLog 库或 HA 部署。管理变更的成功答复必须对应持久化证据；失败或未知结果不能发布为成功定义。外部连接失败与对象不存在分别报告，不因 nullable 查找而混淆。

统一表描述供 PG 绑定与优化使用，包含管理归属、稳定身份、Schema、表格式、定位、版本引用和分区规格；PG 目录仅为映射。缓存描述不等于一次执行的固定读取上下文，执行前仍须由表适配取得与 Schema 匹配的固定来源。

### 固定读取与执行交接

普通元信息描述用于发现、绑定和优化；执行准备通过表适配取得固定读取引用，并使 Schema/布局与该读取上下文匹配。目录服务不维护另一套逐文件可见性状态，Task 不逐文件询问目录服务是否可见。

Iceberg v2 路径为：固定 snapshot → 读取 manifest list → 裁剪并读取相关 manifests → 生成数据文件、适用 delete files 和读取范围 → 形成 Dataset/Task 扫描输入。元信息可在 HDFS 或对象存储中，物理文件存在不代表对该快照可见。一个规划阶段可确定所需固定视图，但不等于一次文件 IO，也不要求全表文件清单一次驻留内存。扫描可并行、缓存或惰性展开；删除信息须由支持的 Reader 正确应用，不能只枚举数据文件就宣称结果正确。

受管 Iceberg 服务通过 `OwnedIO::NewInputFile` 打开输入。未命中操作内路径缓存或关闭复用时，由 `Warehouse::read` 先检查 URI，再解析或暂存文件。命中路径缓存时仍对原 URI 执行 `Warehouse::check`，路径复用不授予后续访问权限。两条路径均在检查后才交给 Arrow。诊断阶段 `input_file` 包含路径校验，取得有效路径后才记录 URI，解析失败时该字段为空。

受管 Iceberg 的元信息服务可以复用原生 `PlanFiles` 已通过格式和删除文件校验的有序路径。每次先取得本次读事务保护，重新解析表元信息并核对表身份、版本、快照、元信息 URI 和完整的等值谓词。再比较原生读取实际消费的元信息字节，按原读取顺序通过当前仓库逐字节复核清单列表和相关清单。任一内容不符或未能确认时，仍由原生扫描决定结果或报错。只取快照、写入回执和 Master 自行规划清单的路径不使用该缓存。

缓存按服务实例管理，最多保留最近使用的 16 项，每项最多 64 个完整输入，输入内容、路径和表标识等计费上限为 512 KiB。只记录完整顺序读取或单次整文件读取，超限、重新打开、跳读或读取不完整时不保存。缓存不持有读事务、文件句柄或服务连接。关闭 `LEMO_METADATA_IO_REUSE_ENABLED`（值为 `0`）同时禁用文件规划复用。

任务重试沿用原固定读取上下文；新提交不改变在途查询视图。固定引用的有效期、释放和文件保留由相应读取契约约束。其他来源按能力提供快照或固定清单及稳定性条件，不伪装成 Iceberg 快照。后续 transaction 可以沿用原生文件元信息描述已提交状态；操作协调与恢复记录属于另一职责，本节不定义其算法。

#### 描述、版本与读取持有

普通 Table 描述用于发现和绑定；`SourceSnapshot` 固定本次执行的来源版本；TM 内部的 pin 防止对应文件被回收。pin 的身份、持有记录和释放条件完全归 TM，调用方只使用 transaction ID 及事务接口。复制版本描述不会转移事务生命周期责任。Query 消费租约、Worker 结果保留和输入缓存分别管理自身资源。

`read_context` 返回可复制的绑定描述。独立元信息来源使用不开始事务、不扫描文件的 `DescribeTable`。类型推导通过 `DescribeTableVersion` 读取已绑定版本的 Schema。执行来源适配按指定 revision 调用 `begin_read_transaction`，取得事务内固定的表快照与 Schema。文件集合由元信息服务规划，或由 Master 按事务返回的固定元信息读取 manifest 生成。两条路径沿用同一事务和 pin 生命周期，协议见[元信息服务参考](../reference/metadata-service.md#单表只读事务协议)。计算计划仅接收来源描述，不携带 transaction ID 或内部 pin 身份。 共享 Worker 查询身份的准备 Job 可先结算自己的读事务结果，排空回执必须等同一 SQL 执行域关闭。Job 完成时继续保留读保护，避免读事务清理提前发送作用于整个域的 Worker `CloseQuery`。

#### 当前来源的保护与退出方式

| 来源路径 | 固定与保护依据 | 退出边界 |
|---|---|---|
| 普通本地/共享文件 | 注册文件集合及 Schema；执行按固定文件/范围读取，依赖来源在查询期间不可变 | 任务私有副本可清理，来源文件不能由 Query 清理删除 |
| Catalog/ScanPlanner Iceberg | `ScanPlanner::plan` 加载指定 CatalogSnapshot 并解析固定元信息 | 文件保留依赖该来源的不可变及保留约定 |
| 独立元信息服务的 Iceberg | 单表只读事务原子固定 metadata，TM 内部登记私有 pin | 执行适配层确认本地与全部 Worker 读取退出后，由 TM 原子结束事务并释放保护；未知退出继续保留，不自动到期 |

Hudi、远程 Catalog 和只读外部目录的保护与 cleaner 约束按其原生适配核对，不归入上述单表只读事务。多来源分别固定版本，不构成同一时刻的跨表一致快照。

#### 从绑定到执行的生命周期

1. **绑定与准备。** frontend 保存来源 Schema/字段与版本描述，不开始读取事务。描述不匹配须拒绝；描述失败不能解释为空表。
2. **首次执行。** 网关刷新来源及写入目标版本、核对 Schema，再提交固定计划。入口按指定版本开始单表只读事务并核对 table ID、metadata URI、revision 和 snapshot ID。
3. **执行、重试与 AQE。** Worker 只消费精确文件/范围；Task 重试、依赖补算及 AQE 沿原固定域，不读取 latest，也不参与 TM 内部保护管理。
4. **事务结束。** 调用方只通过 commit_read_transaction/abort_read_transaction 结束只读事务。TM 根据内部映射更新事务终态和 pin；相同终态重放幂等，冲突终态及结束后重新开始均拒绝。事务调用方须先确认相关读取已经退出，不能以网络回复丢失推断事务结束或允许删文件。

<a id="67-已实现的首期目录管理契约与目标差距"></a>
<a id="已实现的首期目录管理契约与目标差距"></a>
### 目录管理契约

类型化接口及旧数据处理见[元信息服务](../reference/metadata-service.md)。外部 Iceberg 连接器支持发现、描述和固定扫描，Hudi 提供本地发现与描述，具体范围见[外部目录实现](../guides/tables/external-catalog.md)。Catalog 与 TM 同进程，权威状态仍分别归属。受管表的格式、分区和 Schema 准入归[受管内表设计](managed-tables.md)；Catalog 提供目录、命名空间的创建/列举/描述，命名空间属性整体替换及空命名空间删除，表创建/发现/描述/存在性查询。Catalog 改名与卸载维持受限管理。配置描述返回固定类型、管理标志、配置版本和 warehouse；不开放任意连接器配置。

名称由 Catalog、单层 Namespace、Table 三段组成，服务端使用结构化名称；大小写敏感，不做隐式折叠。客户端允许一至三段名称，一段使用显式默认 Catalog/Namespace，两段使用默认 Catalog，默认值为 local/default。各段采用现有 ASCII 字母、数字、下划线、连字符规则，长度 1—128；不支持带点或 SQL 引号标识符。PG 的标识符解析仍归 PG。创建表是否自动创建 Namespace 由管理接口明确规定。

管理变更的显式 operation ID 在服务 root 内全局唯一，与 TM 操作身份分离；规范化参数、目录变更和成功回执在同一 SQLite 事务提交。同身份同参数重放成功，不同参数报 Conflict；失败不留下成功回执，结果未知通过原身份重放确认。Namespace 属性整体替换，内部 exists 及影响存储位置的 location 禁止设置。最后一个 Catalog 禁止卸载，防止重启隐式重建。目录改名与卸载不得遗留 Namespace、表或事务证据；Namespace 删除不级联，存在表、读写历史证据时拒绝。

目录索引重载先在临时 map 中完整构建 ID 与名称索引，完成后在现有服务锁内一起发布。重载失败后保留的旧 map 不再可读；描述、列举及依赖该索引的新管理动作明确报存储错误，不能将缓存缺项解释为目录不存在或把部分列表当作完整结果。管理已提交但重载失败仍报告结果未知；存储故障解除后，以原 operation 和原参数重放成功回执可重新加载完整索引，重启也从持久目录重建。不同参数仍报 Conflict，不以旧缓存确认已提交的新目录状态；不改变 SQLite 权威、持久回执或服务串行边界。

索引构建方式对照 Doris `96abadcc8fd3887847b45ee3858e5e8e62907af8` 的 [CatalogMgr.gsonPostProcess](https://github.com/apache/doris/blob/96abadcc8fd3887847b45ee3858e5e8e62907af8/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java) 及同版本 `CatalogMgrTest.testCatalogMgrPersist`：先构建两张临时索引，再替换 ID/名称映射；本项目使用 SQLite 与既有 operation 回执，并为提交后的重载失败增加缓存有效性检查，不移植 FE/Gson 或其恢复体系。`metadata_runtime` 的测试数据库以受控 SQLite 查询错误覆盖首行前/部分读取失败、无效缓存拒绝、原回执重放、身份保持及重启，并通过真实 Metadata RPC 核对 Unknown/IO/Conflict 与恢复行为；上游测试未执行。

表描述返回稳定 table ID、完整名称、格式、所有权、Schema/字段 ID、Schema ID、Catalog revision、snapshot ID、元信息位置和表位置；不扫描 manifest/数据文件，不建立读取 pin。它是观察接口，不能替代 TM 只读事务的固定读取契约。表描述可来自受管表或已挂接的外部连接器，管理归属由来源及其能力声明确定。当前受管表的 DDL、Schema 演进与维护入口见[内表指南](../guides/tables/internal.md)。

#### 持久视图元数据发布

目录存储提供视图元数据位置的读取和原子发布。发布输入指向已写好的不可变文件。创建要求命名空间存在，目录内同名表与视图互斥。替换要求视图身份和预期旧元数据位置匹配，提交失败保留旧版本，提交结果未知由上层重读并确认。含视图的目录或命名空间不能按空目录删除。

固定 Iceberg 1.10.0 的 [JdbcViewOperations](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/jdbc/JdbcViewOperations.java) 和 [JdbcUtil](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/jdbc/JdbcUtil.java) 在共享命名键上用记录类型隔离表与视图，并按旧位置更新。Lemo 沿用同样的命名互斥和条件发布，SQLite 以同一写事务内的表间约束隔离现有表快照路径与视图记录。视图文件沿 Iceberg 1.10.0 的 [ViewMetadataParser](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/view/ViewMetadataParser.java) 格式保存 Schema、SQL 表示、当前版本和历史，复用项目固定 Iceberg C++ 的 Schema 编解码。替换时按 Iceberg 的版本保留属性收缩版本与历史，并默认阻止丢弃原 SQL 方言。当前 FileIO 使用未压缩元数据文件。服务内的发布入口先写入唯一且不可替换的仓库文件，写入成功后才更新目录指针。已知旧版本冲突在写文件前拒绝，提交结果未知时仅在目录记录匹配视图身份与新位置时确认成功。现有元信息服务的 LoadView/CommitViewDefinition 在同一目录锁下加载与发布。LoadCurrentView 提供当前版本的类型化 schema 和 SQL 表示，原始文件读取保留独立的响应大小预算。替换请求须携带读到的视图身份和旧文件位置，写入文件名由服务生成。CREATE OR REPLACE 替换定义属性，ALTER VIEW AS 保留视图级属性并重新生成查询属性，避免遗留已移除的列或配置。客户端收到未知结果时必须重读目录，不能盲目重复创建。持久视图命令可交给 MetadataViewCommandHost，由调用方提供经过授权的目录目标和解析作用域。生产入口装配仍待接入。

<a id="metadata-description-lock-blocking"></a>
#### 目录注册锁与 RPC 容量

目录描述及内表事务可以共享目录注册锁，目录管理变更独占该锁。受管内表的当前及历史描述、布局描述和存在性查询使用表级共享锁。已有的同表独占路径继续独占，包括 Schema 更新、删表发布和快照过期发布。表级读写互斥参考固定 Doris 版本的 [Table.readLock/writeLock](https://github.com/apache/doris/blob/96abadcc8fd3887847b45ee3858e5e8e62907af8/fe/fe-core/src/main/java/org/apache/doris/catalog/Table.java#L165)。元信息 RPC 使用有界执行线程。普通观察请求（目录及 Namespace 描述/列表、表列表、当前/历史表描述、布局与存在性查询）在获取目录注册锁和表锁时检查 RPC 取消/到期；先用 `try_lock` 尝试立即获取，竞争时通过 `std::shared_timed_mutex` 对应的共享或独占 `try_lock_for` 等待。锁释放可以提前唤醒等待者。单次限时等待为 10 ms，到期后检查取消再重试，取得锁后再次检查。已排队但尚未执行的请求继续由 transport 出队检查取消。

内部 provider 的当前/历史表描述与布局描述在锁内固定 catalog ID、table ID、元信息 URI、revision 和 ownership，校验历史版本归属及可读性，并登记进程内临时版本保护，然后释放目录锁和表锁。文件读取、解析及结果构造只消费这些固定值，不再按名称查询当前身份或版本；慢读取不阻挡同表 Schema 发布或同名重建。保护按 catalog ID、table ID 和元信息 URI 计数，仅覆盖本次读取的不可变元信息 JSON，不赋予后续业务数据读取权限，也不创建 SQLite 写事务、持久 pin 或自动续租。存在性、目录列表和 BeginRead 的原有边界保持。

内部 provider 每次按固定 URI 读取文件，保留原生 Iceberg 的文件名、内容和错误检查。只有未压缩 JSON 的完整字节与描述模式（含 Schema 或仅布局）均相同时，才可复用成功解析的值对象。每个 provider 按插入顺序最多保留 16 份，每份输入不超过 64 KiB。压缩或超限文件仍由 Iceberg 直接解析。复用范围不含目录身份、表名、ownership、revision、版本 URI、权限、文件句柄或版本保护，结果按本次捕获的信息组装。解析复用不替代执行刷新或 BeginRead。

外部provider的当前表描述在锁内仅复制挂载ID、连接器、仓库位置及请求表坐标，随后释放目录锁和表锁。目录/标记检查、Iceberg元信息读取和Hudi桥接只消费这份owned挂载记录，不在锁外按目录名称重新解析。detach只移除挂载注册，不删除外部来源；在途描述可按原挂载ID返回，后续同名attach取得新挂载ID。该快照只固定本次目录注册关系，不是外部表内容快照或持久pin，Iceberg 历史描述按连接器验证精确引用，Hudi 仍拒绝历史描述。外部存在性和列表仍沿原入口，不由本次描述锁范围变更推导全部目录I/O已隔离。

Hudi描述将同一RPC取消检查传入既有20ms进程等待循环；启动前、等待期间及返回前检查取消。启动成功后由RAII保护精确PID，取消、超时或异常均先终止并waitpid回收，再退出桥接临时目录；正常退出检查状态，取消后不返回成功。保留原30秒超时及SIGKILL收敛方式，正式launcher沿原exec Java单进程合同，不声称管理任意派生进程树。客户端先返回取消不代表服务端已退出；本次目录锁已先释放，进程及临时文件仍由实际执行者持有到收敛。

保护登记先于释放表锁。快照过期发布在同一表锁下禁止新获取退休版本；GC 删除每个候选 JSON 前检查临时保护，受保护文件保持未完成，后续维护重试。删表先围栏旧 table ID，再在 purge 开始前检查该身份的临时描述读者；同名新表使用不同身份。正常返回、异常及取消后的实际服务端读取退出均通过 RAII 归还保护，客户端取消或到期本身不提前归还。服务退出先排空 RPC，进程结束即不存在在途描述，重启不恢复临时保护；持久读取 pin 及其恢复仍由原事务合同拥有。

版本位置与文件读取分离参考固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 [SqlCatalog::LoadTable/LoadTableFrom](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/catalog/sql/sql_catalog.cc#L349) 和条件提交，以及其 [UpdateTableMetadataLocationReturnsAffectedRows](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/sql_catalog_test.cc#L381) 测试。Java Iceberg 1.10.0 的 [JdbcTableOperations.doRefresh/doCommit](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/jdbc/JdbcTableOperations.java#L65) 同样先查位置再读文件、提交时校验旧位置。临时保护是 Lemo 对现有 GC/删表所有权的适配，不是上游同名机制，也没有改成异步排队；上述上游源码及测试只读未运行。

`BeginReadTransaction` 同样在目录注册锁、表锁等待及开始持久获取前检查 RPC 取消/到期；锁竞争使用上述限时等待与取消检查。最后检查通过后，原 `begin_read_transaction` 与固定版本描述继续完整执行，不在持久获取/响应构造中增加取消点。取消仅允许尚未开始的申请退出，不证明远端没有获取；客户端日志和原 `CancelReadAcquisition` 身份围栏仍负责未知结果收敛。读取提交/中止/取消收尾、写入与 Schema 发布的原有状态机和互斥保持不变。


外部描述的注册捕获/来源读取分离实际核对固定iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `SqlCatalog::LoadTable/LoadTableFrom` 与 `SqlCatalogTest` 的加载、改名及不purge删除、`UpdateTableMetadataLocationReturnsAffectedRows`；仅采用先解析身份/位置、再独立读取的原则，不迁移其目录存储。子进程退出核对Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `Utils.executeAndGetOutput/terminateProcess` 和 `UtilsSuite` 的普通终止及忽略SIGTERM场景：采用终止后确认退出及回收原则；保留Lemo现有posix_spawn、单进程launcher和SIGKILL处理，没有引入JVM或Spark的两阶段等待策略。上游测试未运行。

`metadata_runtime` 新增真实元信息RPC与受控单进程桥接场景：慢读取期间detach/同名attach及新描述可完成、旧请求保留旧挂载/来源身份、取消在停服前终止子进程、桥接失败与成功均回收子进程和临时目录。桥接路径通过Service已有组装构造注入，不增加公共RPC或生产故障开关。新增C++代码尚未编译/运行，真实Hudi/Java、慢文件系统和RPC池饱和仍待运行验收。

接纳等待可退出的原则参考固定 Java Iceberg 1.10.0 的 [LockManagers.InMemoryLockManager.acquire](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/util/LockManagers.java#L242) 与 [Tasks](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/util/Tasks.java#L462) 的获取期限/等待中断处理；Lemo 使用 C++ 限时读写锁和请求取消检查，由 RPC 取消/期限驱动退出，不新增独立锁等待期限、不引入 JVM 中断或改写锁所有权。持久变更后的未知状态继续参考固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 [Transaction::Commit/Abort](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/transaction.cc#L499) 和 `CommitExceptionMakesOutcomeUnknown` / `CommitStateUnknownPreservesExpiredFiles` 测试：未知提交不擅自回滚或清理。独立读取 pin 属于 Lemo 协议，未将其称为上游接口；上游测试未运行。

剩余容量问题：仍在锁接纳等待的未取消请求及已经进入底层文件读取的请求会占用执行线程，可能使其他表排队。锁外读取仅解除内部描述文件 I/O 对目录/表发布锁的占用，不证明共享线程池不会饱和。本合同不承诺强制中断正在进行的文件读取或已开始的持久获取，也没有新增跨表公平性或独立描述线程池。外部描述已采用固定挂载后的锁外读取，Hudi等待检查取消并回收子进程；其同步桥接仍占用RPC执行线程，30秒超时保留，不能据锁释放宣称共享线程池不再饱和。

`metadata_runtime` 的临时描述保护场景覆盖真实 RPC 的当前/历史/布局描述、同版本多个读者、并发 Schema 发布及删表重建、客户端取消早于实际服务端退出、读取异常及快照过期后继续已有读取而拒绝新获取；既有普通观察不等待 SQLite 写事务的场景继续适用。夹具在锁外文件读取入口设置屏障，不能据此声称真实慢 HDFS、进程崩溃窗口或共享线程池饱和均已验收；运行结果以实际 runner 报告为准。

取消观察采用固定 gRPC 1.76.0 的 `ServerContext::IsCancelled`：其头文件明确允许 callback API 中的线程安全检查；同版本 `test/cpp/end2end/test_service_impl.cc` 的 `CallbackTestServiceImpl::Echo` 核对异步检查、`OnCancel` 和完成时的取消状态。Lemo 保留现有 DefaultReactor/有界线程池，通过请求上下文检查退出，不引入第二份取消状态；上游测试未执行。`metadata_runtime` 使用真实 RPC 和两线程控制池，在发布仍持有同表锁时，核对当前/历史描述、布局、存在性查询以及 `BeginReadTransaction` 的显式取消/到期，取消后另一张表在发布放行前可继续处理；并检查拒绝的获取没有创建 pin、同身份取消后迟到 Begin 被原围栏拒绝及正常固定版本获取/结束；这是受控容量恢复场景，不代表批量慢存储或生产吞吐测量。

<a id="metadata-read-initialization"></a>
#### 数据库初始化与普通观察请求

服务取得原 root 独占锁后，通过 `SqliteStore::InitializeSchema` 完成 WAL 设置、建表、Schema 升级和旧读取身份回填，失败则不接纳请求。提交操作仍拥有独立连接和不可变 `CommitContext`；`Initialize` 仅配置连接并校验数据库已就绪，不启动写事务、不重新迁移数据库。普通表描述、历史版本、布局、存在性和列表查询不因初始化申请 SQLite 写事务；内部 provider 的观察连接额外启用 `query_only`，顺序描述请求可[复用空闲连接](../reference/metadata-service.md#模块边界)，并发请求各自持有连接。同表 Schema 发布等操作的原有互斥和不可变元信息文件保护仍保持，不能据此宣称同表读写完全不等待。

目录路由按名称查询 `external_catalogs` 的唯一索引，只有列举目录时才读取全部挂接记录。每个路由器最多保留一个空闲的 `query_only` 连接。查询独占连接，并发未命中时在锁外建连。语句结束后才归还连接，失败时丢弃并传递错误。挂接结果和未命中结果都不缓存，卸载后同名重挂以新查询读到的身份为准，已准备的描述仍持有原挂接信息。

建立或结束读取 pin、提交操作和回收状态仍使用原写事务。每个服务实例为获取读取保护和结束读取分别保留至多一条空闲 SQLite 连接。按当前目录 ID 独占取出，未命中时在槽锁外建连。获取保护须完成持久事务与固定版本描述，结束读取须完成提交、回滚或取消登记。只有操作成功且连接没有其他持有者时才归还。错误、取消退出或提交结果未知时丢弃借出的连接，已持久化的 pin 仍按原事务身份处理。每次请求都执行原身份、版本与重放校验。结束读取只访问事务记录和 pin，无需创建仓库读取器。发布写入和普通描述均不借用这两条连接。

启动时在同一 Schema 事务内为 `ice_commits` 建立两个非唯一索引。`(catalog, table_id)` 使历史版本定位和计数可按表限定范围，表内顺序仍由原提交行的 `rowid` 决定。`(catalog, metadata, table_id)` 用于按元信息 URI 核对身份，仍检查命名空间、表名和多重身份歧义。按版本获取读取保护时，直接使用同一事务内已核对的表 ID。索引不改变[历史版本保留规则](managed-tables.md)，也不消除单表长历史的顺序计数成本。

旧活跃读取缺少身份记录时，在原获取事务内按 catalog/transaction ID 定点恢复，只接受原不可变元信息能唯一证明的身份；无法证明或已有身份冲突时继续拒绝，不用普通描述请求触发全库回填。服务重启仍在接纳请求前执行迁移，不使用跨 root 的进程全局“已初始化”标志。

固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 [SqlCatalog::Make](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/catalog/sql/sql_catalog.cc) 会调用 store 的 `Initialize`；[SqlCatalogTest.SetUp](https://github.com/apache/iceberg-cpp/blob/62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9/src/iceberg/test/sql_catalog_test.cc) 创建并持有 Catalog/Store。Lemo 保留就绪检查和原生加载、提交合同，将持久 Schema 的初始化放到已有服务生命周期。SQLite 的 [事务合同](https://www.sqlite.org/lang_transaction.html#read_transactions_versus_write_transactions) 允许多个读事务，但 `BEGIN IMMEDIATE` 会申请唯一写事务；启用 WAL 不会把这个写事务变成并发读。

`iceberg_store` 核对冷连接及上游 `SqlCatalog::Make` 在另一连接持有写事务时仍可读取，并拒绝在 query-only 连接创建 pin；`metadata_runtime` 通过真实 RPC 在持有 SQLite 写事务期间观察另一张表的当前/历史 Schema、布局、存在性及目录列表，另保留读取身份回填、冲突和重启断言。该验证只说明这些请求不依赖写事务，不代表线程池饱和、存储延迟或端到端吞吐已测量；上游测试未运行。

### 外部事务表与既有实现

第三方 Iceberg 来源保留其 Catalog、快照及提交权威；外部 Iceberg provider 支持本地及 HDFS Hadoop 目录、本地及 HDFS/S3 固定发布和 REST 目录的发现、描述及只读文件规划，不能通过受管内表注册取得远端写入权。独立服务自己的受管 Iceberg 表属于内表，与第三方来源分开。既有其他 Iceberg 读写适配按原入口保留，不能据此声明任意远程 Catalog 已支持；外部目录范围见[连接器指南](../guides/tables/external-catalog.md)。

Hudi 适配保留原生 Writer、timeline 和操作恢复 API。当前可用的管理命令、读取记录及历史分布式原型边界见[Hudi 指南](../guides/tables/open-tables.md)。普通文件来源走无事务路径。它们的具体限制见[外部表原型](../guides/tables/open-tables.md)，不能从设计推导 MOR、多机或任意外部并发写入已实现。
