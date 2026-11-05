# 元信息与表访问设计

本文细化[总体设计](README.md)。Catalog 和原生表系统分别保持自身权威；具体接口见[Catalog 参考](../reference/catalog.md)和[统一描述](../reference/metadata-service.md)。

<a id="6-元信息服务"></a>
## 元信息服务

本页 Catalog 的“内部/外部”描述管理归属，不能与自有内部 Parquet 表的数据格式混淆。独立 Iceberg 服务管理的本地 Iceberg 表保留原生格式；自有内部表按[内部事务设计](internal-transactions.md)使用独立快照格式。

元信息是独立服务角色，对外采用参考 Doris 的 Catalog → Database → Table/Column 描述与管理能力。服务契约与内部保存、加载方式分离：Doris 用于目录管理和对象接口；内部 Iceberg 表的详细定义以原生元信息文件为权威，外部表代理来源系统。客户端不依赖服务内部采用 SQLite、元信息文件还是远端接口。分区、分桶描述映射 Iceberg 的 PartitionSpec / PartitionField / Transform。本文不展开数据索引或 transaction；表格式原生事务及现有 TX 封装边界仍见[内部事务表与外部表访问](#内部事务表与外部表访问)。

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
| InternalTable | 稳定表 ID、名称、格式和元信息入口；对外提供完整表描述 | cspark 管理表生命周期与目录入口；Iceberg Schema、字段 ID、分区规格、快照及表属性以原生元信息文件为权威，对象仅加载映射 |
| ExternalTable | 本地与远端名称、来源身份、表描述及格式信息 | 本地代理和可失效缓存，不独立修改远端表定义 |
| Column | 稳定字段 ID、名称、类型、可空性等 | 从表定义权威来源加载；Iceberg 表不在目录数据库另存可独立修改的列定义，字段引用不依赖名称或序号 |

内部/外部表达管理权，Iceberg/Hudi/普通文件表达格式，两者分开。内部表可以使用 Iceberg 格式；外部 Catalog 也可以代理远端 Iceberg 表。内部 Iceberg 表直接使用原生元信息文件，不在目录数据库重复维护权威 Schema 或分区规则；内存对象与缓存绑定所加载的元信息版本。没有原生表定义的普通文件来源，须由其适配明确权威定义的保存方式，不因统一接口获得 Iceberg 语义。

Database 对应现有单层 Namespace；PG database/schema 与业务命名空间的具体映射另行明确，不据同名概念假设语义相同。当前 local/default 命名及目录管理协议见[首期目录管理契约](#已实现的首期目录管理契约与目标差距)；目标内置目录不据此改名。外部表代理的本地 ID 与远端对象身份分别表达，不能将名称生成的缓存身份视为远端表删除重建后的稳定身份。

“外部不存”指不持久化维护独立权威表定义，不排除连接配置、必要身份映射和可重建缓存。外部加载采用 Doris 的惰性初始化和连接器访问方式；缓存命中、失效与重新加载不能改变远端权威归属。卸载外部 Catalog 不取得或行使远端文件生命周期所有权。

### 对外描述与能力契约

元信息服务统一名称解析、对象描述、管理请求和错误语义；表格式、持久化和连接器实现可替换，不要求调用方理解内部类或文件编码。下面定义语义内容，不冻结 RPC 方法名和字段编码；后续实现变更须保持契约，必要协议演进显式版本化。

| 描述 | 必需语义 |
|---|---|
| Catalog | 稳定身份、名称、内部/外部类别、连接器类型、配置版本、可公开属性与能力；不返回明文凭据 |
| Database | 所属 Catalog、名称、身份或来源身份映射、属性 |
| Table | 完整名称、稳定身份及来源身份、管理归属、格式、Schema、布局、存储/元信息定位、定义版本引用与能力 |
| Column / Schema | 字段身份、名称、类型、可空性及 Schema 版本；保留来源类型与转换限制 |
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

沿用 Doris 的对象管理与并发保护职责，持久化适配 cspark 当前环境，不要求移植 Doris FE 的 Env、EditLog 库或 HA 部署。管理变更的成功答复必须对应持久化证据；失败或未知结果不能发布为成功定义。外部连接失败与对象不存在分别报告，不因 nullable 查找而混淆。

统一表描述供 PG 绑定与优化使用，包含管理归属、稳定身份、Schema、表格式、定位、版本引用和分区规格；PG 目录仅为映射。缓存描述不等于一次执行的固定读取上下文，执行前仍须由表适配取得与 Schema 匹配的固定来源。

### 固定读取与执行交接

普通元信息描述用于发现、绑定和优化；执行准备通过表适配取得固定读取引用，并使 Schema/布局与该读取上下文匹配。目录服务不维护另一套逐文件可见性状态，Task 不逐文件询问目录服务是否可见。

Iceberg v2 路径为：固定 snapshot → 读取 manifest list → 裁剪并读取相关 manifests → 生成数据文件、适用 delete files 和读取范围 → 形成 Dataset/Task 扫描输入。元信息可在 HDFS 或对象存储中，物理文件存在不代表对该快照可见。一个规划阶段可确定所需固定视图，但不等于一次文件 IO，也不要求全表文件清单一次驻留内存。扫描可并行、缓存或惰性展开；删除信息须由支持的 Reader 正确应用，不能只枚举数据文件就宣称结果正确。

任务重试沿用原固定读取上下文；新提交不改变在途查询视图。固定引用的有效期、释放和文件保留由相应读取契约约束。其他来源按能力提供快照或固定清单及稳定性条件，不伪装成 Iceberg 快照。后续 transaction 可以沿用原生文件元信息描述已提交状态；操作协调与恢复记录属于另一职责，本节不定义其算法。

#### 描述、版本与读取持有

普通 Table 描述用于发现和绑定；`SourceSnapshot` 固定本次执行的来源版本；TM 内部的 pin 防止对应文件被回收。pin 的身份、持有记录和释放条件完全归 TM，调用方只使用 transaction ID 及事务接口。复制版本描述不会转移事务生命周期责任。Query 消费租约、Worker 结果保留和输入缓存分别管理自身资源。

`read_context` 返回可复制的绑定描述。独立元信息来源使用不开始事务、不扫描文件的 `DescribeTable`；类型推导通过 `DescribeTableVersion` 读取已绑定版本的 Schema。执行来源适配按指定 revision 调用 `begin_read_transaction`，取得事务内固定的表快照、Schema 与文件集合；计算计划仅接收来源描述，不携带 transaction ID 或内部 pin 身份。

#### 当前来源的保护与退出方式

| 来源路径 | 固定与保护依据 | 退出边界 |
|---|---|---|
| 普通本地/共享文件 | 注册文件集合及 Schema；执行按固定文件/范围读取，依赖来源在查询期间不可变 | 任务私有副本可清理，来源文件不能由 Query 清理删除 |
| 自有内部表 | Catalog 固定 revision，自有元信息固定文件集合；历史快照及引用永久保留 | 当前无需逐读者租约保护历史文件，见[内部事务读取与回收](internal-transactions.md#读取与回收) |
| Catalog/ScanPlanner Iceberg | `ScanPlanner::plan` 加载指定 CatalogSnapshot 并解析固定元信息 | 文件保留依赖该来源的不可变及保留约定 |
| 独立元信息服务的 Iceberg | 单表只读事务原子固定 metadata，TM 内部登记私有 pin | 显式提交或回滚由 TM 原子结束事务并释放其保护；执行入口暂时保留活跃事务，不自动到期 |

Hudi、远程 Catalog 和只读外部目录的保护与 cleaner 约束按其原生适配核对，不归入上述单表只读事务。多来源分别固定版本，不构成同一时刻的跨表一致快照。

#### 从绑定到执行的生命周期

1. **绑定与准备。** frontend 保存来源 Schema/字段与版本描述，不开始读取事务。描述不匹配须拒绝；描述失败不能解释为空表。
2. **首次执行。** 网关刷新来源及写入目标版本、核对 Schema，再提交固定计划。入口按指定版本开始单表只读事务并核对 table ID、metadata URI、revision 和 snapshot ID。
3. **执行、重试与 AQE。** Worker 只消费精确文件/范围；Task 重试、依赖补算及 AQE 沿原固定域，不读取 latest，也不参与 TM 内部保护管理。
4. **事务结束。** 调用方只通过 commit_read_transaction/abort_read_transaction 结束只读事务。TM 根据内部映射更新事务终态和 pin；相同终态重放幂等，冲突终态及结束后重新开始均拒绝。事务调用方须先确认相关读取已经退出，不能以网络回复丢失推断事务结束或允许删文件。

#### 自动释放的目标与尚未闭合处

pin 机制封装在 TM 内部；来源适配只知道单表只读事务及返回的固定快照。QueryService、调度器、Worker 和 frontend 不保存事务身份或 pin，不承担事务续租、释放及恢复责任。

当前没有通用只读事务协调、自动租约或超时回收。resident 执行入口暂时保留活跃只读事务；多来源规划部分失败或 master 退出也不自动结束它们。已有保护记录继续保留，不自动迁移或解除。未来事务终态、续租、执行资格围栏和延迟回收应在 TM 的生命周期合同内闭合，不能仅凭 Query 终态或超时删除数据。

本项分类为未实现目标，状态为待讨论；`3416356d` 的取消与退出边界静态复核补充如下，不另建相同根因的问题：

- `cluster.cpp::resolve` 每次执行读取生成新的 `resident-tx-...` 身份，`begin_read_transaction` 返回后仅将 Schema、文件和版本描述交给计划；`SourceSnapshot`、`ClusterPlanResolver` 结果和 QueryService 均不保存事务身份。正常完成、编译异常及取消分支都没有调用读取事务结束接口，Query release 或消费租约到期也不能解除这份持有。
- QueryService 及生产来源收集步骤已接入协作取消检查，观察到取消后不再开始后续来源获取；已进入的获取仍须等待返回或原期限。该剩余取消活性边界单独归[master](master.md#planning-cancellation-cooperation)；已取得及在途产生的读取保护不因此自动结束，不是自动回收缺失之外的第二个 TM 释放缺陷。服务端 `begin-read` 先登记事务、后 `describe/PlanFiles`，后半段拒绝和丢回复仍可留下持有，不能只统计成功提交的 Query。
- `coordinator.cpp::cleanup` 对每个精确 Worker 身份核对关闭，未确认时向 Registry 保留收尾责任；`worker/server.cpp::reap_query` 在活动 Attempt、产物读者或删除尚未完成时不确认 closed。Query 终态、Worker 关闭与 TM 事务结束仍是独立边界，不能从前两者推导第三者，也不能把持有保留改成超时即删。

最小下一步是在 TM 生命周期设计中明确获取身份的可恢复交接，以及正常、部分获取失败、取消和退出未知时的结束条件，再选择端到端取证。已读 `iceberg_store_test.cpp` 与 `metadata_runtime_test.cpp` 的固定版本、终态幂等、保护隔离和事务回滚断言；它们不覆盖 Query 取消到 TM 的自动收尾。本次未运行测试或测量持有量；当前主动快照过期和历史数据 GC 未开放，未据此确认提前删文件或查询数据错误。

职责对照实际读取固定 PostgreSQL 17.4 的 [snapmgr.c](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/utils/time/snapmgr.c) 中 GetTransactionSnapshot/AtEOXact_Snapshot：事务内部登记并在结束时解除快照引用；[transactions.sql](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/transactions.sql) 提供 BEGIN/COMMIT/ABORT 的状态边界。采用事务拥有快照保护及终态负责释放的分工；cspark 使用自有持久身份、SQLite 原子状态转换和单表固定版本，不引入 PG 事务进程、MVCC 可见性或跨表隔离。未运行本项目及上游测试。

调用链见[固定读取生命周期参考](../reference/scan-planning.md#固定读取上下文的生命周期核对)，管理接口见[读取事务](../guides/tables/iceberg.md#读取保护与回收)。

参考源码固定为 Doris `7126cf65d96ebc43fce0906f51e92c1a2ccf24a6` 的 [CatalogMgr](https://github.com/apache/doris/blob/7126cf65d96ebc43fce0906f51e92c1a2ccf24a6/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、同目录的 InternalCatalog/ExternalCatalog/ExternalDatabase/ExternalTable，以及 catalog/Database；Iceberg `75f9451d9e82500588d3ea075e301810b302a0ff` 的 [PartitionSpec](https://github.com/apache/iceberg/blob/75f9451d9e82500588d3ea075e301810b302a0ff/api/src/main/java/org/apache/iceberg/PartitionSpec.java)、同目录的 PartitionField 与 core/TableMetadata。它们固定本节源码考察依据，不替换既有运行依赖，也不代表整体移植。Doris 的 Tablet、Replica、原生存储版本及数据索引不在本次模型范围。

<a id="67-已实现的首期目录管理契约与目标差距"></a>
<a id="已实现的首期目录管理契约与目标差距"></a>
### 目录管理契约

统一描述与内部提供者的本段实现、v1/v2 兼容及旧数据处理见[元信息服务](../reference/metadata-service.md)。目录管理遵守以下契约，具体实现范围不由对象模型推断；当前已接入本地外部 Iceberg/Hudi 的只读目录发现与描述，见[外部目录实现](../guides/tables/external-catalog.md)；HMS/REST/远端来源、外部固定读取执行、分区执行及完整 DDL 仍未实现。Catalog 与 TM 同进程，权威状态仍分别归属。首期沿用本地无分区 Iceberg v2；Catalog 提供目录、命名空间的创建/列举/描述，命名空间属性整体替换及空命名空间删除，表创建/发现/描述/存在性查询。Catalog 改名与卸载维持受限管理。配置描述返回固定类型、管理标志、配置版本和 warehouse；不开放任意连接器配置。

名称由 Catalog、单层 Namespace、Table 三段组成，服务端使用结构化名称；大小写敏感，不做隐式折叠。客户端允许一至三段名称，一段使用显式默认 Catalog/Namespace，两段使用默认 Catalog，默认值为 local/default。各段采用现有 ASCII 字母、数字、下划线、连字符规则，长度 1—128；不支持带点或 SQL 引号标识符。PG 的标识符解析仍归 PG。创建表是否自动创建 Namespace 由管理接口明确规定。

管理变更的显式 operation ID 在服务 root 内全局唯一，与 TM 操作身份分离；规范化参数、目录变更和成功回执在同一 SQLite 事务提交。同身份同参数重放成功，不同参数报 Conflict；失败不留下成功回执，结果未知通过原身份重放确认。Namespace 属性整体替换，内部 exists 及影响存储位置的 location 禁止设置。最后一个 Catalog 禁止卸载，防止重启隐式重建。目录改名与卸载不得遗留 Namespace、表或事务证据；Namespace 删除不级联，存在表、读写历史证据时拒绝。

目录索引重载先在临时 map 中完整构建 ID 与名称索引，完成后在现有服务锁内一起发布。重载失败后保留的旧 map 不再可读；描述、列举及依赖该索引的新管理动作明确报存储错误，不能将缓存缺项解释为目录不存在或把部分列表当作完整结果。管理已提交但重载失败仍报告结果未知；存储故障解除后，以原 operation 和原参数重放成功回执可重新加载完整索引，重启也从持久目录重建。不同参数仍报 Conflict，不以旧缓存确认已提交的新目录状态；不改变 SQLite 权威、持久回执或服务串行边界。

索引构建方式对照 Doris `96abadcc8fd3887847b45ee3858e5e8e62907af8` 的 [CatalogMgr.gsonPostProcess](https://github.com/apache/doris/blob/96abadcc8fd3887847b45ee3858e5e8e62907af8/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java) 及同版本 `CatalogMgrTest.testCatalogMgrPersist`：先构建两张临时索引，再替换 ID/名称映射；本项目使用 SQLite 与既有 operation 回执，并为提交后的重载失败增加缓存有效性检查，不移植 FE/Gson 或其恢复体系。`metadata_runtime` 的测试数据库以受控 SQLite 查询错误覆盖首行前/部分读取失败、无效缓存拒绝、原回执重放、身份保持及重启，并通过真实 Metadata RPC 核对 Unknown/IO/Conflict 与恢复行为；上游测试未执行。

表描述返回稳定 table ID、完整名称、格式、所有权、Schema/字段 ID、Schema ID、Catalog revision、snapshot ID、元信息位置和表位置；不扫描 manifest/数据文件，不建立读取 pin。它是观察接口，不能替代 TM 只读事务的固定读取契约。首期仅返回已支持的自有 Iceberg 表，所有权不从任意数据源类型推导。外部表注册、表删除/改名、Schema DDL、PG 自动发现、SQL DDL、GC 和 HA 留待后续。

<a id="metadata-description-lock-blocking"></a>
#### 慢目录描述持有服务共享锁

- 分类：静态风险；状态：待核实影响；主 owner：元信息服务交接。`f44d239b` 静态核查，性质为设计/可用性和性能；无关事务请求受阻时条件影响可按S2评估，实际等待分布未测量。 处理层级：L2专项分析；接收人待分配，需取得下述最小取证后再判断是否具备修复条件；未派单。
- 依据：`src/transaction/iceberg/service.cpp::execute` 在同一service mutex内分派目录列举/描述和读写事务请求；`CatalogRouter::table→load` 的Hudi路径同步运行桥接进程，`external_catalog.cpp::hudi` 轮询等待至30秒期限，超时kill并wait。该等待期间即使目标是另一Catalog，其描述、begin/commit/abort也需等待原锁。Iceberg元信息文件读取也在此边界内；未确认每条文件IO都有同等期限。
- 反证：锁保证现有管理/事务组合的串行一致性，桥接有超时、进程回收且不通过shell；不能称无限等待或直接要求移锁。transport Health 不进入 metadata execute 锁，不能从业务请求串行化推断健康探测也被阻塞。外部 Hudi 当前为 metadata-only，本项不是其 SQL 执行性能结论。客户端RPC超时不回滚已执行服务请求，原operation回执仍须用于确认，不推断数据损坏。未测量饱和队列、取消等待或批量目录浏览的累计影响。
- 最小下一步：用受控慢描述并行观察其他Catalog的只读和事务请求；若请求在描述等待中仍可正常推进，则推翻该阻塞预测。确认影响后再讨论保持原状态权威的锁外IO/版本复核边界，本项不授权实现。

<a id="7-内部事务表与外部表访问"></a>
## 内部事务表与外部表访问

内部表的 transaction 由 cspark 自己实现，参照 Iceberg 的不可变数据文件、快照、乐观并发校验和原子元信息发布机制。它是内部表的权威，不以调用 iceberg-cpp 代替内部事务实现。外部表按其已有能力接入，不改变其事务归属。

| 表类型 | 事务及元信息权威 | cspark 责任 |
|---|---|---|
| 内部事务表 | 自有 Catalog 与 transaction | 管理稳定表/字段身份、固定快照、写入集合、并发校验、发布、确认、恢复和拥有文件的回收 |
| 外部事务表：Iceberg、Hudi 等 | 外部表的 Catalog、快照/timeline 与原生事务系统 | 适配固定读取和原生读写；遵守原生冲突、重试、副作用和恢复机制 |
| 外部非事务表 | 来源声明的文件及发布规则 | 固定本次输入、执行读写、说明稳定性和发布条件，不提供表事务保证 |

内部表的数据编码与事务元信息格式是两个维度；可以扩展多种数据格式，首期只实现本地 Parquet。自有快照元信息不声明 Iceberg 格式兼容。详细机制唯一入口为[内部表 transaction](internal-transactions.md)。

### 与前端、计算的交接

frontend 使用与固定读取视图匹配的 Schema 编译；master 按固定来源规划执行，任务重试不重新解析 latest。多表分别固定来源不表示同一时刻的跨表快照。固定视图不自动保护外部文件，外部适配须说明 cleaner 和保留条件。

master 负责 Task 重试、完整有效 Attempt 选择及结果交接；Worker 执行计算和对应 Writer。内部 transaction 接收选定结果并验证、持久化、封存及提交；master 不解释快照或 Catalog CAS。外部 Writer 的键、分区、分布、索引、副作用和重试限制由适配表达，普通 Parquet 文件不能冒充合法 Hudi 写入。

计算完成、输出发布和表提交成功分别表达。内部表只在 Catalog 原子发布及回执持久化后成功；外部事务表取得原生提交证据后成功；无事务来源按自己的发布契约报告。Query、Task/Attempt、逻辑写入操作和表版本分开关联。相同操作身份核对完整请求，Unknown 先确认，不能换身份重写或清理。

### 内部事务与 Catalog

内部 transaction 拥有不可变操作日志、选定文件、快照构造及写入恢复流程；Catalog 拥有名称到稳定身份/当前快照的映射，以及原子版本校验、历史引用、操作回执与终态。两者复用同一持久化权威，不新增第二个可写表头。首期沿用既有 C++17 CatalogStore/CatalogClient 的 SQLite 事务实现，通过独立的内部表入口使用自有快照格式。

首期单表单次写入，支持创建空表、append、全表 overwrite、固定历史读取、原身份确认、显式 abort/reclaim。 新内部快照以 manifest 索引引用不可变文件清单，追加及冲突重试复用已有 manifest；Catalog 以不可变 manifest 成员集合及快照关联复用引用索引，不逐快照复制旧数据引用；旧完整列表快照保持可读，详见[内部事务详细设计](internal-transactions.md)。每次提交都校验预期版本；append 遇到明确 head CAS 冲突可刷新最新版本并重用原文件有限重试，持久化候选轮次且保持同一操作身份；overwrite 仍严格检查原基准，冲突不自动 rebase。已提交历史快照及文件保留，不执行快照过期或已提交对象 GC。常驻 PG 支持内部表 SELECT 和受限自动提交 INSERT INTO … SELECT，通过已有 Portal 外部执行接入；CLI 保留全表 overwrite，PG 不提供 overwrite 或多语句事务。具体支持、入口及验证见[内部表使用说明](../guides/tables/internal.md)和[前端详细设计](frontend.md#51-内部表-select-与单语句-insert)。

### 外部事务表与既有实现

外部 Iceberg 适配复用 iceberg-cpp 的快照扫描、追加、覆盖及原生提交；独立 SqlCatalog/SQLite 服务属于 Iceberg 适配，其格式与事务权威不因统一目录描述而变成自有内部表。其支持范围和验证见[iceberg-cpp 接入](../guides/tables/iceberg.md)。接入任意远程 Catalog 的写入仍须验证其协议与结果确认能力。

Hudi 适配使用原生 Writer、索引、timeline、marker/finalize 与恢复；当前 COW CLI 同机共享目录的 Worker 写入和统一提交原型保留。普通文件来源走无事务路径。它们的具体限制见[外部表原型](../guides/tables/open-tables.md)，不能从设计推导 MOR、多机或任意外部并发写入已实现。

### 隔离与扩展边界

内部单表固定读取、单表原子发布、跨表原子提交和跨表一致快照是不同保证。当前没有跨表原子提交、多语句业务事务或全局读时点；PG BEGIN/COMMIT 不自动映射为内部或外部表联合事务。

扩展内部表数据格式时保留自有事务权威，为该格式提供读取和 Writer 校验。扩展外部表时遵守原生协议，不把内部事务强加于外部表。外部读取引用不赋予 cspark 文件删除权。权限和所有权检查贯穿准备、写入、确认与回收。
