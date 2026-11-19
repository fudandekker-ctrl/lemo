# 元信息与表访问设计

本文细化[总体设计](README.md)。Catalog 和原生表系统分别保持自身权威；具体接口见[Catalog 参考](../reference/catalog.md)和[统一描述](../reference/metadata-service.md)。

<a id="6-元信息服务"></a>
## 元信息服务

本页 Catalog 的“内部/外部”描述管理归属。新内部表由 cspark 管理，采用标准 Iceberg v2；外部表可以是第三方 Iceberg、Hudi 等，保留来源权威。元信息服务独立成进程，内部按目录管理、来源 provider 和格式事务适配分层。旧自有 Parquet 快照格式仅沿[兼容事务路径](internal-transactions.md)保留，不自动迁移。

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

`read_context` 返回可复制的绑定描述。独立元信息来源使用不开始事务、不扫描文件的 `DescribeTable`。类型推导通过 `DescribeTableVersion` 读取已绑定版本的 Schema。执行来源适配按指定 revision 调用 `begin_read_transaction`，取得事务内固定的表快照与 Schema。文件集合由元信息服务规划，或由 Master 按事务返回的固定元信息读取 manifest 生成。两条路径沿用同一事务和 pin 生命周期，协议见[元信息服务参考](../reference/metadata-service.md#单表只读事务协议)。计算计划仅接收来源描述，不携带 transaction ID 或内部 pin 身份。

#### 当前来源的保护与退出方式

| 来源路径 | 固定与保护依据 | 退出边界 |
|---|---|---|
| 普通本地/共享文件 | 注册文件集合及 Schema；执行按固定文件/范围读取，依赖来源在查询期间不可变 | 任务私有副本可清理，来源文件不能由 Query 清理删除 |
| 自有内部表 | Catalog 固定 revision，自有元信息固定文件集合；历史快照及引用永久保留 | 当前无需逐读者租约保护历史文件，见[内部事务读取与回收](internal-transactions.md#读取与回收) |
| Catalog/ScanPlanner Iceberg | `ScanPlanner::plan` 加载指定 CatalogSnapshot 并解析固定元信息 | 文件保留依赖该来源的不可变及保留约定 |
| 独立元信息服务的 Iceberg | 单表只读事务原子固定 metadata，TM 内部登记私有 pin | 执行适配层确认本地与全部 Worker 读取退出后，由 TM 原子结束事务并释放保护；未知退出继续保留，不自动到期 |

Hudi、远程 Catalog 和只读外部目录的保护与 cleaner 约束按其原生适配核对，不归入上述单表只读事务。多来源分别固定版本，不构成同一时刻的跨表一致快照。

#### 从绑定到执行的生命周期

1. **绑定与准备。** frontend 保存来源 Schema/字段与版本描述，不开始读取事务。描述不匹配须拒绝；描述失败不能解释为空表。
2. **首次执行。** 网关刷新来源及写入目标版本、核对 Schema，再提交固定计划。入口按指定版本开始单表只读事务并核对 table ID、metadata URI、revision 和 snapshot ID。
3. **执行、重试与 AQE。** Worker 只消费精确文件/范围；Task 重试、依赖补算及 AQE 沿原固定域，不读取 latest，也不参与 TM 内部保护管理。
4. **事务结束。** 调用方只通过 commit_read_transaction/abort_read_transaction 结束只读事务。TM 根据内部映射更新事务终态和 pin；相同终态重放幂等，冲突终态及结束后重新开始均拒绝。事务调用方须先确认相关读取已经退出，不能以网络回复丢失推断事务结束或允许删文件。

<a id="自动释放的目标与尚未闭合处"></a>
#### 可恢复读取作用域

`cli/metadata_read_scope` 拥有执行侧 `MetadataReadScope`，TM 继续拥有事务状态与 pin。Master 的通用 `ExecutionLifecycle` 附件仅传递绑定、派发、本地退出与执行结果；QueryService、调度器、Worker 和 frontend 不解释 transaction ID。附件不进入 `SourceSnapshot`、物理计划编码、Task/Worker 协议或结果租约。

| 边界 | 当前行为及责任 |
|---|---|
| 获取前 | 入口在独立于 disposable session 的 `metadata-reads` 日志中保存作用域 ID、来源表身份、请求版本和每次获取的 transaction ID，再调用 TM。部分获取失败也能找到所有已申请身份。日志采用原子持久化、校验和及独占锁；不是表头或 pin 的第二权威。 |
| 编译交接 | `CompiledQuery` 携带不编码的生命周期附件；`PreparedClusterWrite` 保留完整编译结果，避免 INSERT…SELECT 丢失读取作用域。EXPLAIN/规划失败没有派发参与者，仍记录结束意图。 |
| 派发前 | 先绑定实际 execution query ID，再在统一 Worker 校验回调中持久登记精确 endpoint/incarnation，之后才允许发送远端请求；重试和 AQE 沿同一作用域。日志失败则拒绝派发。 |
| 正常结束与取消 | Coordinator 停止派发并关闭本地执行器后报告本地退出。Registry 按精确身份通过现有 close-query 接口确认远端关闭；draining、RPC 失败、成员 lease 到期和 Worker 身份替换都不算确认。该观察独立于成员记录保留。 |
| 结束读取 | 先持久记录希望的 committed/aborted 终态，只有本地退出且全部参与者已确认 closed，才调用 TM。回复丢失沿原身份、原终态重放。确认落盘失败会重试；收尾失败保存 pending，不替换业务结果。 |
| Master 重启 | 独占原 root 后加载日志，保留已有结束意图；尚无终态意图的作用域转为取消。原进程本地执行已经退出，远端仍按日志中的精确身份重新确认，不能据新 Registry 为空释放保护。无法确认的旧 incarnation 继续保护。 |

`CancelReadAcquisition(table, transaction_id)` 解决获取响应丢失及迟到 Begin 的顺序问题：对尚不存在的获取持久写入 aborted 身份围栏，对已登记获取原子结束；同取消幂等，表不匹配或与 committed 冲突则拒绝。原 `AbortReadTransaction` 对未知身份仍返回 NotFound。适配层仅在没有派发读取或所有读取退出后调用取消，迟到 Begin 由 TM 终态围栏拒绝。

日志损坏、身份或元信息 endpoint 不匹配时拒绝恢复，不猜测释放。停服时尚未完成的收尾可留待下次启动；没有 TTL 或租约到期释放。未保存交接证据的旧 `resident-tx-*` 活跃事务不自动迁移或解除。新作用域不提供跨表一致快照；历史版本过期和文件回收遵守下述持久维护合同。

验证分层：`iceberg_store` / `metadata_runtime` 覆盖取消围栏、迟到 Begin、终态重放及保护隔离；`cluster_registry` 覆盖 draining、身份不匹配和无成员记录时不确认；resident 专项覆盖正常查询收尾、获取/结束响应丢失，以及保留真实 query/Worker 身份、模拟关闭确认尚未落盘的 Master 重启恢复。该重启场景不等于所有指令级崩溃窗口均已实测；运行证据以 runner 报告为准。

职责依据为 PostgreSQL 17.4 的 [snapmgr.c](https://github.com/postgres/postgres/blob/REL_17_4/src/backend/utils/time/snapmgr.c) 中 GetTransactionSnapshot、ResOwnerReleaseSnapshot 和 AtEOXact_Snapshot：事务内部登记快照引用，在合法退出边界解除引用，终态清理失败不撤销业务结果；同时检查其 [transactions.sql](https://github.com/postgres/postgres/blob/REL_17_4/src/test/regress/sql/transactions.sql) 的事务终结边界。这里只采用职责与退出顺序，分布式参与者日志和关闭确认是 cspark 的适配，没有移植 PG 的进程模型、MVCC 或跨表隔离。标准文件与提交继续使用固定 iceberg-cpp 实现；未运行上游测试。

#### 内表快照过期与文件 GC

仅受管内部 Iceberg 表接受显式维护请求；独立元信息进程中的后台任务执行及恢复，不增加 Master/Worker Task 阶段。预览按原生 ExpireSnapshots::Apply 返回基准 metadata URI 和拟过期 snapshot ID；提交携带该基准、绝对 cutoff、retain_last 和 retain_metadata（至少 2，含当前版本）。同 operation 参数不可改变；基准变化明确失败，不能把旧预览自动套到新表头。纯维护推进 Catalog revision，不生成数据 snapshot。

维护状态为 queued/published/done/failed，error 保存暂时失败原因。queued 尚不允许删除；published 表示快照集合已发布，但文件可能仍受保护或待重试。后台持久任务先封存按候选 metadata URI 隔离的完整 GC 清单，再在同一 SQLite CAS 事务中发布唯一表头、提交回执、所选清单代次、历史版本失效记录。提交结果未知只查原身份，不能开始物理删除。failed 仅用于已确认未发布的参数/并发冲突；published 的清理失败不能回退业务提交。

固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 ExpireSnapshots::Apply、ReachableFileCleanup 和 Transaction::Commit/FinalizeUpdates 是语义依据。依赖配方中的 `services/catalog/iceberg_gc_patch.py` 仅导出无删除副作用的 PlanExpiredSnapshotFiles 接缝：复用原生完整可达性清理算法收集候选，仅在无删除规划模式严格传播实际扫描错误，避免将 best-effort 跳过的输入封存为完整清单。服务使用原生 CleanupLevel::kNone 发布过期，实际删除由持久队列执行；不开放普通 FileIO 的自动删除。与原生 best-effort finalize 的差异是持久候选、逐对象恢复及 cspark 额外读取/写入保护，不改标准 metadata/Avro/Parquet 格式。

历史版本身份和提交顺序永久保留，不删除 ice_commits 行以压缩 revision。新读取和新写入基准的准入在登记事务内检查版本失效；已经登记的活跃读取按原 ID 重放，已有写入保留原基准恢复资格。GC 保护当前表头的全部保留快照、活跃读取实际固定快照、未终结写入的基准引用；无法解析保护证据则停止该表清理，不能以 TTL 或成员失联解除。历史 JSON 的保留数量与快照数据保留分开；旧 JSON 即使尚在 metadata-log，也不据其列出的旧 snapshot 自动恢复读取资格。

提交响应保存为独立的不可变回执结果，不依赖重开旧 JSON；启动后的维护在删除历史 JSON 前补齐存量结果，失败继续保留。回执的 metadata URI 是原发布事实，不授予已过期版本的读取资格，不成为第二表头。

每个删除对象必须来自已发布且封存的代次，并有已提交写入的大小/SHA 所有权证据。后台排除保护引用，每轮最多完成 32 个对象，持久围栏 URI 后按对象的删除身份执行非递归删除。所有权、终态与 URI 围栏保留，禁止重新登记待删/已删路径。远端失败和身份不符保留进度/error，重启继续；长时间扫描、摘要读取和 HDFS 删除不持有服务全局请求锁；维护线程使用独立 HDFS 会话和 maintenance-cache，本地临时缓存不与前台下载共用，避免连接锁等待；同一缓存的 URI 下载/发布使用共享的有界锁组串行，维护缓存使用独立锁组，防止并发描述/预览争用 .download 临时文件。候选清单封存前不删除恢复规划所需元信息。

受管 HDFS 数据文件在 Seal 校验取得 `fileId` 时，将仓库命名空间标记、大小、mtime 和 inode 与原 operation、URI 绑定，Commit 会核对该绑定，包含校验缓存缺失后的恢复。快照过期和 DROP PURGE 将这份已提交绑定用于删除。原 URI 换成另一 inode 且旧 inode 仍存在时暂停该项；匹配时仅向 NameNode 的 inode 别名发送非递归 DELETE。NameNode 在确定删除时解析别名，因此校验后的同路径替换不影响新 inode。受管前缀须遵守文件关闭后不可变及原对象不迁移的部署合同；校验与删除之间若绕过服务移动旧 inode，已发出的删除仍可能作用于旧 inode。删除结果未知时，只有同一命名空间 NameNode 的 `FileNotFoundException` 能确认旧 inode 已不存在。标记缺失、探测失败或身份不匹配保留待办。无绑定的存量文件、本地文件和格式元数据沿用大小/SHA 校验，存量内容相同的替换无法据此区分。仓库标记、`ice_objects` 及维护记录须随 Catalog 恢复。

本范围不包括外部 Iceberg/Hudi 清理、目录扫描式 orphan GC、分支/tag 管理入口或周期策略调度。原生 refs 保护仍遵守；发现不能安全解析的布局或保护证据保守拒绝。存量无交接记录读取继续保留。实现与源码依据不能代替验收，实际验证见 runner 报告。

#### 写入封存与回执

TM 在 SQLite 进入 Ready 前，将精确选中集合写入服务根目录的 `sealed-writes`。日志按完整操作请求定位，先同步文件及父目录，再在原有 SQLite 事务中登记集合的 SHA-256、输出总行数和落选 Attempt。提交前按原请求和 SQLite 摘要恢复集合，日志缺失或不匹配时拒绝发布。旧数据库中的内联封存清单仍可恢复。

表头 CAS 与原回执继续原子发布。重放 Seal 核对原集合摘要，PG 与数据文件合并回执使用已登记的总行数。COW DELETE/UPDATE 仍以原子保存的实际影响行数为准。到达 committed 或 aborted 后，先清理私有校验文件并同步其目录，即使重试时文件已经不可见也要完成同步。随后同步删除操作日志，再将 SQLite 标记为仅存摘要和行数。启动时继续未完成的清理并收缩旧终态清单。Attempt 关闭、晚到通知及 GC 的对象身份由原有持久记录保护。

该顺序沿用固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `SqlCatalog::UpdateTable` 先写 metadata 再 CAS 表头，以及 `Transaction::Commit` 在未知状态下保留候选文件、确认提交后才 finalize 的语义。操作日志是 TM 的恢复材料，标准 Iceberg manifest 继续承载快照的数据文件清单。没有 HDFS 身份绑定的对象继续使用 `ice_objects` 中的大小和 SHA 作为过期及 purge 的删除校验。

#### 内表单列 identity 分区

受管 Iceberg v2 内表可在 SQL 创建时使用 `WITH (cspark_partition_by = '列名')` 指定一个 BIGINT、INTEGER、DATE、TEXT、BOOLEAN、DECIMAL、TIMESTAMP、TIMESTAMPTZ、BYTEA、REAL、DOUBLE PRECISION、TIME 或 UUID 源字段。PG 建表意图保存字段 ID，TM 使用原生 PartitionSpec 持久化标准分区规格。固定版本决定写入规格，发布前校验当前规格与原基准一致。这些类型都接受追加。显式分区覆盖支持当前受管 identity 类型及 NULL；数据文件合并支持同一 identity 分区的固定文件集合。

终端 Task 从已有 Schema 按源字段 ID 取类型，按类型化原列值或 NULL 分组，使用有界活跃 Parquet writer 和独立文件序号。Worker 直写不可变 HDFS 候选，Master 在派发前登记 Attempt 命名空间。TM 原子接收完整关闭清单，Seal 要求选中同一 Attempt 的完整文件组。已确认关闭的落选文件逐一回收，未知关闭的对象继续保留。

HDFS 分区 Task 在首个 CREATE 前，通过 TM 持久登记本地已封存文件的精确 URI、字节数和 SHA-256。登记核对派发时绑定的 Worker 身份。正常关闭清单完整确认后，文件移交既有回执和落选回收流程。关闭响应未知时，只有已裁决落选或已放弃的上传进入后台核验。核验按精确 URI 使用 Hadoop 3.4.2 `GET_BLOCK_LOCATIONS` 的 `isUnderConstruction` 和 `GETFILESTATUS` 的 fileId、长度，校验完整 SHA-256 后持久保存已关闭文件身份，再执行非递归删除。删除响应丢失时，已验证身份的精确 URI 不存在可确认完成。仍在写入、字节不符或未经验证就查无文件的对象保留证据继续等待。恢复核验只用于回收，胜者仍需完整关闭清单。

Seal 使用 Parquet footer 的列 ID、计数和上下界证明每个非空文件只含一个分区值。INTEGER 和 DATE 共用 Parquet INT32 统计读取，各自使用标准 Iceberg int 和 date 分区值。DATE 要求 Parquet 的 DATE 逻辑标注，Worker 按 DuckDB 的纪元日数分组并拒绝无穷日期，TM 生成带类型的 Iceberg 日期值，包括类型化 NULL。固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Literal::Date`、Avro 日期读写和 identity 谓词投影提供值与元信息语义。TEXT 分区的 Worker 仅为源字段启用固定 DuckDB Parquet writer 的精确上下界。TM 对每个非空 row group 要求带精确标记的上下界相等，并核对全文件一致性和 NULL 计数。空串按长度为零的字节串处理，全 NULL 文件使用独立的类型化 NULL。统计缺失、截断或存在混合值时拒绝 Seal。BOOLEAN 使用布尔上下界。DECIMAL 校验 Parquet 精度、标度及解码后的精确无标度整数，使用 Iceberg 原生 decimal 字面量和 manifest 编码。

TIMESTAMP 和 TIMESTAMPTZ 共用有符号微秒统计，分别校验 Parquet 的 UTC 标注，拒绝无穷时间戳分区。BYTEA 复用精确字节上下界校验，manifest 记录 Iceberg binary 值，包括独立于 NULL 的空字节串。浮点按 Iceberg 的位编码分组，归一化 NaN 并区分正负零。DuckDB v2.0.0 的常规 min/max 忽略 NaN，无法证明零的符号，且固定 Arrow 的统计接口未暴露 NaN 计数。受管分区列的 Parquet writer 按实际编码值在每个同值的非空列块写入 `cspark.identity.float_bits`。TM 核对所有 row group 的精确值及 NULL 计数，拒绝缺少证据或分区值不同的文件。普通 Parquet 读者可忽略这项列块元数据，标准 manifest 的分区值由 Iceberg 原生 Float/Double 字面量写出。

TIME 使用日内有符号微秒值，Parquet 需要 INT64、TIME(MICROS) 且 UTC 标注为 false。Worker 拒绝越出一天范围的分区值，TM 还对普通 TIME 列核对 footer 的有效范围；24:00:00 不在 Iceberg TIME 值域内。UUID 使用 DuckDB 原生 128 位值分组，TM 校验 Parquet UUID 标注、固定 16 字节长度及各 row group 的精确上下界一致性，使用原生 Literal::UUID 写 manifest。SQL SMALLINT 声明在 PG 建表及新增列入口规范化为 Iceberg int，PG 映射回 INTEGER；没有在 Catalog 另存 16 位逻辑类型。固定 C++ reader 的 UUID fixed-size-binary 分区解码、分区行 Scalar 转换和 UUID 比较由 `services/catalog/iceberg_partition_patch.py` 在依赖准备阶段补齐。UUID 上下界顺序与 Iceberg Java 1.10.0 Comparators 的 UUID.compareTo 一致，先比较有符号高 64 位再比较有符号低 64 位；Master 使用相同顺序解释摘要，等值条目匹配保留全部 128 位。实现依据固定 iceberg-cpp 的 parquet_schema_util.cc、manifest_adapter.cc、Literal::Time/UUID 和 transform_test.cc 的 identity 测试，以及 DuckDB v2.0.0 的 ParquetUUIDOperator、UUIDStatisticsState 与 test_uuid_cast.test。

固定 C++ 上游的 manifest adapter 原先把存在的零字节上下界写成 NULL，空 TEXT/BLOB 分区因此可能被原生等值过滤错误排除。依赖适配保留 optional 的存在性，按标准 bytes 编码写出空边界；对旧 manifest 已缺失的字符串/二进制边界，原生等值和 IN 评估保守保留候选，再由条目分区值确认归属。依据同一固定版本的 ManifestAdapter、ManifestEvaluator 和 Conversions 的单值编码；Metadata 契约与 PG 类型化覆盖用例覆盖空边界和旧摘要兼容。

持久校验清单按固定规格读写。分区裁剪范围见[扫描规划](../reference/scan-planning.md#受管-iceberg-分区裁剪)。分区演进仍未开放。自动 manifest 合并处理无分区表。

<a id="显式单分区覆盖"></a>
#### 显式分区覆盖

`MetadataWrite` 设置 `overwrite=true`，类型化范围使用 `overwrite_values`，由源字段 ID 和 1 到 10000 个互异的值组成，支持当前受管 identity 类型及 NULL。非 NULL 值采用 Iceberg binary single-value serialization，逻辑类型由固定 Schema 和源字段 ID 绑定；NULL 以独立缺失标记表达，空字符串和空 BLOB 仍为存在的零字节值。原有 `overwrite_partition` / `overwrite_partitions` 保留非 NULL BIGINT 合同，与新载荷互斥。类型化值按规范编码排序后持久保存，总有效字节最多 512 KiB，日志使用十六进制以保留二进制和内嵌 NUL。覆盖范围与表身份、原基准和选中文件集合一起绑定到 operation。集合顺序改变可重放，成员变更和切换载荷类型会被拒绝。Seal 仍要求完整关闭的 Attempt。TM 通过 footer 验证每个非空文件只属于指定分区；零行候选提供关闭证据，终态时进入现有回收队列。

TM 用同一个分区谓词限定 Iceberg `OverwriteFiles` 的删除和冲突范围，历史从原基准快照开始。任一目标分区在此后发生新增或删除，或历史不足以校验时，拒绝整个覆盖。其他分区追加保留。新数据和旧文件移除随同一快照发布，已固定的读者继续读取原快照。

即使某个目标分区没有输出，已有数据也随这次覆盖移除。所有目标分区已无文件、输出零行且冲突校验通过时，TM 在同一个 SQLite 事务中核对已验证的表头并持久保存 `committed` 回执、原返回值和回收意图。该操作不更新表头，不增加 snapshot 或 Catalog revision。成功重放返回原回执指向的版本，即使表头已前进。PG 的显式集合覆盖沿用这套提交语义，语法见[Iceberg 指南](../guides/tables/iceberg.md)。

依据固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `OverwriteFiles::Validate`、`MergingSnapshotUpdate` 的历史检查及 `overwrite_files_test` 的分区内外冲突和零新增文件用例。普通值使用原生相等或 `Expressions::In`，NULL 和 NaN 分别使用 `IsNull` 和 `IsNaN`，以 OR 合并为同一个范围，由 `Projections` 对 identity 分区做严格和包容投影。浮点 identity 保留正负零的不同编码并规范化 NaN。PG 声明只接收字面量及内置转换，Master 在共享 DuckDB 规划实例中绑定和精确转换，随后仅交接分区元数据值，不新增 Stage，也不传递表数据。编码依据同一固定上游的 `Literal::Serialize/Deserialize`、`Conversions::ToBytes/FromBytes`；`StructLikeAccessor::GetLiteral` 按绑定逻辑类型还原 manifest 的物理值。原生 SnapshotUpdate 会为已配置的更新创建快照，因此 TM 单独确认无文件变更的请求，沿用原生历史检查及同一 SQLite 表头条件。分区覆盖的 RPC 使用独立载荷并保留原 Schema ID。外层 Schema ID 为拒绝值，旧服务无法将其当作合法的旧写入请求。


<a id="managed-iceberg-v1-followups"></a>
#### 受管内表 V1 后续验证与能力边界

- **HDFS 中断上传留下的不完整文件。** 受管分区表由 Worker 的 `CSPARK_HDFS_TABLE_WRITE=native` 选择原生写入。未分区表由 Master 的同一配置选择 Task 81。两条路径共用上传登记与回收，未分区路径的登记和关闭清单均为单文件。原生 CREATE 返回 inode，Worker 在发送文件数据前由 TM 持久绑定。TM 仅处理已裁决落选或已放弃的上传，确认原路径仍指向该 inode 且该 inode 已关闭后，按 inode 路径执行非递归删除。重试以该 inode 是否仍存在判定删除是否完成。原路径已替换而旧 inode 仍存在时保留记录。未绑定 inode 的上传继续沿用完整文件核验。TM 默认等待 HDFS 关闭文件。配置 `CSPARK_METADATA_HDFS_LEASE_CLIENT` 为 Hadoop `hdfs` 可执行文件的绝对路径，并设置同一 warehouse 的 `CSPARK_HDFS_RPC_ENDPOINT` 后，后台可对已裁决落选或放弃且仍未关闭的绑定 inode 发起一次 `recoverLease`。TM 全局至少间隔 5 秒启动一次恢复尝试，同一 inode 至少间隔 60 秒。每次先用 warehouse 配置的后端创建临时探针，并要求 Hadoop 客户端通过 RPC 看到同一探针，才允许调用恢复。每次客户端调用最多等待 10 秒，使用该 Hadoop 客户端配置的身份和权限。调用结果不授权删除，后台继续核对 HDFS 关闭状态和原路径身份。原路径已替换时仍可恢复旧 inode，但保留旧 inode 和待回收记录。[真实 HDFS 专项](../testing/environments/hdfs.md#标准-iceberg-内表的真实-hdfs-验收)使用原生 writer 和 Metadata API 验证了未关闭 inode 跨重启保留、删除回复丢失后的重启确认，以及同路径替换保护。
- **长期运行验证（待补）。** 在多 Worker 持续追加、并发读取和后台维护同时运行时，量化回收积压、manifest 数量、扫描规划耗时和重启恢复时间。固定负载、采样窗口及故障边界后再作生产容量判断。
- **后续能力（待设计）。** 分区演进、多列和其他分区变换、扩展行级变更及分区表 manifest 合并按各自边界推进。先以标准 Iceberg 格式、历史快照兼容与并发恢复作为验收条件。

#### 内表手动数据文件合并

Master 从受管 Iceberg v2 表的固定读取版本中选择调用方指定的 Parquet 文件。支持无分区表和当前受管单列 identity 类型，包括 NULL 分区。范围由固定基准 manifest 中的选定文件集合决定，TM 验证输入全部同分区，并根据 Parquet footer 校验输出仍属于该分区。可选 BIGINT 数字参数仍是附加范围约束，省略时从固定输入推导真实分区。分区比较使用标准 Iceberg 单值编码，区分空值、NULL、浮点正负零并保留全部 UUID 位；时间逻辑类型由同一固定 Schema/Spec 绑定。一次操作仅处理 2 到 32 个不同的当前快照文件、输入合计不超过 64 MiB。一个 Worker 任务沿普通 Parquet 读取和表写入路径逐行复制，产出一个新文件；TM 在 Begin 验证输入范围，在提交时从固定快照取原生文件描述并核对新旧记录总数。

固定 iceberg-cpp 的 `RewriteFiles` 使用 `ValidateFromSnapshot` 检查新增的行级删除，通过必需删除文件检查拒绝已被替换的输入，并发布 `replace` 快照。选中范围之外的并发追加保留。旧文件继续随保留快照和读事务可读，物理回收由快照过期与 GC 管理。发布仍经过现有所有权、CAS 和原子回执流程，已封存写入按原日志或原请求恢复。

分区表的只读预览在表级共享锁内固定当前表头，使用原生快照扫描读取 manifest，并核对精确分区值和文件资格。候选按大小与路径排序，单文件最多 32 MiB，整组沿用执行上限。预览不建立持久 pin；提交命令消费原基准与文件集合，Begin 在当前快照复核输入存活，原生 RewriteFiles 在发布时继续检查随后发生的冲突。

单分区合并的操作查询和恢复以 catalog、命名空间、表名和 operation ID 找回原始持久请求。查询可返回持久状态或原始提交回执。恢复通过相同表锁接续已封存结果，保留原输入与输出集合。确认的冲突将原因、终止状态及已确认候选的回收登记一起持久化。提交状态未知仍按原身份确认发布结果；未封存的计算不由恢复入口重新发起。

自动数据文件合并默认开启。Master 定期轮询已注册的受管表和已映射 PG 命名空间中的受管表。有在途待办时优先恢复原操作，停用新合并也继续恢复。TM 在固定快照按文件大小选择小文件组并从 manifest 推导分区归属，包括 NULL 分区。每组保持原分区规格和值。自动预览在释放表锁后扫描，TM 同一时刻只执行一次自动预览；快照过期或文件失效时由既有重试与 Begin 校验处理。Master 以计划输入字节数控制派发间隔，Registry 用可调度槽位的可配置比例限制后台 Attempt 预留，默认向下取整至 10% 对应的槽位数。Master 根目录的待办记录固定原快照、文件组和操作 ID，并采用既有根目录独占锁。实际任务沿普通查询和 Worker 单组写入路径，TM 持有提交状态及回执。重启时按原 ID 查询并恢复已封存输出。对已登记且尚未封存的操作，Master 核对原写入日志和待办，并等待读事务日志确认原参与 Worker 退出。Registry 可以使用同机同一次系统启动下的同目录继任证据：Worker 持有独占锁时持久化实例 ID、启动序列标识和单调代次。续任实例经反向 Inventory 验证后，Registry 核对原派发记录中的 Worker ID、目录及锁文件身份、启动序列标识，并要求代次严格更高。v3 读事务日志沿用直接前任匹配，更早的日志及缺少证据的实例沿用 CloseQuery。TM 持表锁仅裁决仍处于 preparing 的操作，Seal 已完成时改走原提交。确认放弃后才能用新 ID 重新预览和派发；缺少退出证明时保留原待办。重启后若 TM 未登记且本地交接日志不存在，原 Master 已退出且未进入 BeginWrite，可重新预览。若交接日志已落盘，TM 以原完整请求在表锁内写入持久 aborted 记录，或者返回已登记状态；迟到的 BeginWrite 遇到 aborted 会报冲突。

#### 内表 manifest 自动合并

元信息进程对受管、单一无分区规格、仅含数据 manifest 的 Iceberg v2 内表执行后台合并。发布表头时在同一 SQLite 事务更新每张表最新待检查的 metadata URI。后台独立读取 manifest list，以标准 `commit.manifest.target-size-bytes`（默认 8 MiB）的一半识别小 manifest。达到 `CSPARK_METADATA_MANIFEST_REWRITE_MIN_COUNT`（默认 100，0 停止新任务触发）时按大小选择一批，最多 128 个输入且总输入字节数受目标大小约束；原生 writer 按目标大小滚动。升级时一次性登记已有表头。读取失败的检查持久移至队尾，表头更新合并到原有检查项。检查优先复用经发布回执摘要验证的本地元数据和 manifest list 副本，缺少副本时从 warehouse 读取。关闭触发后已入队任务仍可恢复。

消费检查标记、登记操作和持久任务在同一 SQLite 事务完成。任务固定原表 ID 和 metadata URI，只发布一次，前台写入可以在后台准备 HDFS 文件期间提交。原表头已变时 CAS 拒绝候选，后台用新表头的持久检查标记重新评估。发布前重启按原任务重新构建，旧代次已确认对象交给所有权回收队列；发布成功时表头、回执和任务 done 同一事务生效，重启不再发布。文件关闭身份未知的候选继续按现有保守回收规则保留。

依据 Apache Iceberg 1.10.0 的 [BaseRewriteManifests](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/main/java/org/apache/iceberg/BaseRewriteManifests.java) 与 [TestRewriteManifests](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.0/core/src/test/java/org/apache/iceberg/TestRewriteManifests.java)。固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 提供 SnapshotUpdate、原生事务、ManifestReader 与 RollingManifestWriter。合并只复制活跃条目并校验数量，保留原始 snapshot ID、data/file sequence 和文件统计，以 EXISTING 条目发布标准 replace 快照。旧快照及其 manifest 仍由原快照过期、读取保护与 GC 合同管理。

#### 内表删除与同名重建

受管内表通过独立服务的 DropTable / DropTableStatus 接口删除。请求显式提供 operation、预期 table ID、预期 metadata URI，以及 retain/purge 模式。服务先查原 operation 回执，参数不同拒绝；原回执只确认旧对象，不重新解析当前同名表。外部目录拒绝该接口。

删除通过原生 SqlCatalog::DropTable(purge=false) 进入带明确上下文的 Store：在同一 SQLite 事务中校验身份/head、拒绝未结束写入与未完成维护、保存 ice_drops 的最后元信息锚点、删除活动 ice_tables 名称登记并写入全局管理回执。事务提交是名称删除的生效点；前台不扫描清单、不删除 HDFS 文件。retain 状态为 retained，不产生后续删除；purge 初始 waiting_readers，后台完整规划后进入 deleting，清单完成后 done。提交后错误只保留清理进度/error，不复活名称或否认已提交删除。

读取的 ice_read_identity 保存 transaction ID、稳定 table ID、原 metadata 和 revision；旧记录只按原 metadata 与提交记录唯一证明的身份回填。无法证明的活跃读取阻止删除，不按当前同名表猜测。新获取携带预期 table ID，与固定 revision 一起原子校验；已有 transaction 重放按原身份返回，结束/取消不依赖活动表头。执行作用域日志 v2 在获取前保存预期身份，v1 日志仍可按原 transaction ID 收尾。Master/Worker 的排空确认和未知退出继续保护，无 TTL 强制释放。

同名新表使用新 table ID、新原生 UUID、新建表 operation；新表目录采用 warehouse/CATALOG_ID/.tables/TABLE_ID，存量表不搬迁。Worker 使用描述中的原生表位置，TM 依据该位置校验候选。历史版本、回执、读取根和删除任务按稳定身份关联，不能借新名称查旧对象。PG 映射的 table_id 固定对象身份；执行刷新同时检查身份及 Schema。存量有固定来源身份但没有 table_id 的 PG 映射需要管理员显式刷新，不能悄然绑定到同名新表。

purge 等待旧表全部读取退出后，使用固定原生元信息枚举所有快照与 manifest 全部条目，并合并旧表已确认的提交所有权对象。原提交回执先转为独立结果；完整清单与永久 URI 围栏封存后才允许删除。每批至多 32 个对象，使用与[快照过期](#内表快照过期与文件-gc)相同的独立维护 IO 和非递归删除合同。带 HDFS 身份绑定的文件按 inode 对账，其他文件继续核对大小和 SHA。未知创建和未确认对象不纳入，不能声称全目录无 orphan。禁止 GC 的配置、统计文件等当前未支持的所有权证据、规划读取错误和身份变化均保留 pending/error，不当作空清单或清理完成。重启从 ice_drops 和封存清单接续，不要求旧表名存在，不根据目录内容重建候选。

#### 内表 SQL DROP TABLE

首期只接单张受管内表的顶层自动提交 DROP TABLE，使用可写 READ COMMITTED 和 RESTRICT。映射须有稳定表 ID、唯一 mapping UUID，且为独立关系。PG 复用原生表或 schema owner 权限、AccessExclusiveLock、依赖检查及关系缓存失效。映射选项由管理员维护。启用 DDL event trigger 的部署拒绝该操作，恢复也遵守此门禁；使用最新目录快照检查已启用触发器，并在原生 DROP 的窄作用域内禁用事件投递，防止并发启用后以后台身份执行触发器。

PG 先在本地未提交事务中执行原生 DROP FOREIGN TABLE RESTRICT，再准备远端 DROP。元信息服务冻结表 ID 和 metadata URI，经原子删表事务解除名称并创建 purge 记录。DROP 控制回执只包含原对象身份和删除结果，不加载已删除的 Schema 或 HDFS 对象。未提交的操作可持久终止，提交事务核对终止围栏。已提交的结果来自原删表回执，文件回收独立推进。

PG 将原映射删除和应用回执一起持久提交，使用 PostgreSQL 17.4 ForceSyncCommit 保证本地 WAL 持久化。后台在后续独立事务逐项确认回执。手工恢复应用待办并逐项记录错误，确认由后台负责。远端已提交而 PG 尚未提交时，恢复按原映射 UUID、稳定表 ID 与注册来源重做本地 RESTRICT。原 UUID 已消失则确认原映射已移除。同名替代保留。新增依赖或身份变化导致恢复失败时，持久记录诊断，保留待恢复状态。Master 首次解析注册来源，DROP 恢复及确认按元信息服务保存的原操作身份路由。

同一 PG 中活动 Portal 的关系锁可阻塞 DROP。其他已经取得读取保护的执行继续使用原快照，GC 按旧表 ID 等待。PG 映射删除后，缓存计划由原生 relcache 通知失效。PG 重新解析的语句可按原生规则绑定显式登记的新表，旧执行身份仍受原表 ID 约束。

依据为固定 iceberg-cpp 62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9 的 SqlCatalog::DropTable 与 sql_catalog_test.cc 删除合同，以及 Iceberg Java 1.10.0 JdbcCatalog.dropTable、CatalogUtil.dropTableData、CatalogTests.testDropTableWithPurge/testDropTableWithoutPurge 与 TestJdbcCatalog.testDropTableWithoutMetadataFile。采用原生目录删除和文件枚举语义；分布式读者保护与持久清理恢复是 cspark 的适配。未调用当前 C++ purge=true 的有限元信息删除，也未引入 Java 生产运行时；未运行上游测试。

调用链见[固定读取生命周期参考](../reference/scan-planning.md#固定读取上下文的生命周期核对)，管理接口见[读取事务](../guides/tables/iceberg.md#读取保护与回收)。

参考源码固定为 Doris `7126cf65d96ebc43fce0906f51e92c1a2ccf24a6` 的 [CatalogMgr](https://github.com/apache/doris/blob/7126cf65d96ebc43fce0906f51e92c1a2ccf24a6/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、同目录的 InternalCatalog/ExternalCatalog/ExternalDatabase/ExternalTable，以及 catalog/Database；Iceberg `75f9451d9e82500588d3ea075e301810b302a0ff` 的 [PartitionSpec](https://github.com/apache/iceberg/blob/75f9451d9e82500588d3ea075e301810b302a0ff/api/src/main/java/org/apache/iceberg/PartitionSpec.java)、同目录的 PartitionField 与 core/TableMetadata。它们固定本节源码考察依据，不替换既有运行依赖，也不代表整体移植。Doris 的 Tablet、Replica、原生存储版本及数据索引不在本次模型范围。

<a id="67-已实现的首期目录管理契约与目标差距"></a>
<a id="已实现的首期目录管理契约与目标差距"></a>
### 目录管理契约

统一描述与内部提供者的本段实现、v1/v2 兼容及旧数据处理见[元信息服务](../reference/metadata-service.md)。目录管理遵守以下契约，具体实现范围不由对象模型推断；当前已接入本地外部 Iceberg/Hudi 的只读目录发现与描述，见[外部目录实现](../guides/tables/external-catalog.md)；HMS/REST/远端来源、外部固定读取执行、分区执行及完整 DDL 仍未实现。Catalog 与 TM 同进程，权威状态仍分别归属。受管表使用本地或 HDFS warehouse 的无分区 Iceberg v2；Catalog 提供目录、命名空间的创建/列举/描述，命名空间属性整体替换及空命名空间删除，表创建/发现/描述/存在性查询。Catalog 改名与卸载维持受限管理。配置描述返回固定类型、管理标志、配置版本和 warehouse；不开放任意连接器配置。

名称由 Catalog、单层 Namespace、Table 三段组成，服务端使用结构化名称；大小写敏感，不做隐式折叠。客户端允许一至三段名称，一段使用显式默认 Catalog/Namespace，两段使用默认 Catalog，默认值为 local/default。各段采用现有 ASCII 字母、数字、下划线、连字符规则，长度 1—128；不支持带点或 SQL 引号标识符。PG 的标识符解析仍归 PG。创建表是否自动创建 Namespace 由管理接口明确规定。

管理变更的显式 operation ID 在服务 root 内全局唯一，与 TM 操作身份分离；规范化参数、目录变更和成功回执在同一 SQLite 事务提交。同身份同参数重放成功，不同参数报 Conflict；失败不留下成功回执，结果未知通过原身份重放确认。Namespace 属性整体替换，内部 exists 及影响存储位置的 location 禁止设置。最后一个 Catalog 禁止卸载，防止重启隐式重建。目录改名与卸载不得遗留 Namespace、表或事务证据；Namespace 删除不级联，存在表、读写历史证据时拒绝。

目录索引重载先在临时 map 中完整构建 ID 与名称索引，完成后在现有服务锁内一起发布。重载失败后保留的旧 map 不再可读；描述、列举及依赖该索引的新管理动作明确报存储错误，不能将缓存缺项解释为目录不存在或把部分列表当作完整结果。管理已提交但重载失败仍报告结果未知；存储故障解除后，以原 operation 和原参数重放成功回执可重新加载完整索引，重启也从持久目录重建。不同参数仍报 Conflict，不以旧缓存确认已提交的新目录状态；不改变 SQLite 权威、持久回执或服务串行边界。

索引构建方式对照 Doris `96abadcc8fd3887847b45ee3858e5e8e62907af8` 的 [CatalogMgr.gsonPostProcess](https://github.com/apache/doris/blob/96abadcc8fd3887847b45ee3858e5e8e62907af8/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java) 及同版本 `CatalogMgrTest.testCatalogMgrPersist`：先构建两张临时索引，再替换 ID/名称映射；本项目使用 SQLite 与既有 operation 回执，并为提交后的重载失败增加缓存有效性检查，不移植 FE/Gson 或其恢复体系。`metadata_runtime` 的测试数据库以受控 SQLite 查询错误覆盖首行前/部分读取失败、无效缓存拒绝、原回执重放、身份保持及重启，并通过真实 Metadata RPC 核对 Unknown/IO/Conflict 与恢复行为；上游测试未执行。

表描述返回稳定 table ID、完整名称、格式、所有权、Schema/字段 ID、Schema ID、Catalog revision、snapshot ID、元信息位置和表位置；不扫描 manifest/数据文件，不建立读取 pin。它是观察接口，不能替代 TM 只读事务的固定读取契约。首期仅返回已支持的自有 Iceberg 表，所有权不从任意数据源类型推导。外部表注册、表改名、除新增可空列以外的 Schema 演进、跨 PG 实例映射同步、其他 SQL DDL 和 HA 留待后续；内部表快照过期与 GC 见上述持久维护合同。

<a id="metadata-description-lock-blocking"></a>
#### 目录注册锁与 RPC 容量

目录描述及内表事务可以共享目录注册锁，目录管理变更独占该锁。受管内表的当前及历史描述、布局描述和存在性查询使用表级共享锁。已有的同表独占路径继续独占，包括 Schema 更新、删表发布和快照过期发布。描述在文件读取和解析完成前持有共享锁，与这些发布操作互斥。表级读写互斥参考固定 Doris 版本的 [Table.readLock/writeLock](https://github.com/apache/doris/blob/96abadcc8fd3887847b45ee3858e5e8e62907af8/fe/fe-core/src/main/java/org/apache/doris/catalog/Table.java#L165)。元信息 RPC 使用有界执行线程，慢请求或等待同表锁的请求可能占满线程，使其他表排队。外部 Hudi 描述同步运行桥接进程，慢描述仍可能延迟目录管理变更。未测量执行队列饱和或批量慢描述的影响。

<a id="7-内部事务表与外部表访问"></a>
## 内部事务表与外部表访问

新内部表直接采用标准 Iceberg 元信息与事务实现。独立 C++23 元信息服务复用固定 iceberg-cpp 的 Schema/PartitionSpec、快照、manifest、requirements/updates、append/overwrite 及冲突重试；cspark 负责受管目录、选中输出验收、文件所有权、操作回执和恢复。C++17 frontend/master/Worker 只通过类型化 RPC 交接，不链接原生库对象。外部表通过来源 provider 接入，挂接不取得远端提交或数据生命周期所有权。

| 表类型 | 事务及元信息权威 | cspark 责任 |
|---|---|---|
| 内部事务表 | 受管 Catalog 与原生 Iceberg 元信息/事务 | 管理稳定身份、固定读取、选中写入集合、原子入口发布与操作回执、恢复和拥有文件的回收 |
| 外部事务表：Iceberg、Hudi 等 | 外部表的 Catalog、快照/timeline 与原生事务系统 | 适配固定读取和原生读写；遵守原生冲突、重试、副作用和恢复机制 |
| 外部非事务表 | 来源声明的文件及发布规则 | 固定本次输入、执行读写、说明稳定性和发布条件，不提供表事务保证 |

内部表当前开放本地或 HDFS warehouse、Iceberg v2 和 Parquet，可创建无分区表或上述支持类型的单列 identity 分区表。无分区表新增顶层可空列通过元信息 API 和受限 SQL 入口开放，其他 Schema 演进、分区演进及 delete files 仍不开放；快照过期通过上述显式维护入口接入。Schema/规格/快照以标准元信息文件为权威，Catalog 不保存可独立修改的第二份定义。目录 revision、metadata location、schema ID 与 snapshot ID 分开表达。旧自有格式仍按[兼容合同](internal-transactions.md)工作，不将其 revision 等同规则带入 Iceberg。

### 与前端、计算的交接

frontend 使用与固定读取视图匹配的 Schema 编译；master 按固定来源规划执行，任务重试不重新解析 latest。多表分别固定来源不表示同一时刻的跨表快照。固定视图不自动保护外部文件，外部适配须说明 cleaner 和保留条件。

master 负责 Task 重试、完整有效 Attempt 选择及结果交接。Worker 执行计算和对应 Writer。内部 transaction 接收选定结果并验证、持久化、封存及提交，独立负责发布快照及 Catalog CAS。外部 Writer 的键、分区、分布、索引、副作用和重试限制由适配表达，普通 Parquet 文件不能冒充合法 Hudi 写入。

计算完成、输出发布和表提交成功分别表达。内部表只在 Catalog 原子发布及回执持久化后成功；外部事务表取得原生提交证据后成功；无事务来源按自己的发布契约报告。Query、Task/Attempt、逻辑写入操作和表版本分开关联。相同操作身份核对完整请求，Unknown 先确认，不能换身份重写或清理。

### 内部事务与 Catalog

独立服务的 SqliteStore 拥有目录身份、metadata location 与原子操作回执，Iceberg 原生库构造并发布标准快照；同一 SQLite 事务执行表头 CAS、回执及写入终态。统一 provider 仅负责访问和描述，不把各格式的事务统一成通用提交算法。内部托管与外部连接器类别分别判定，外部来源未实现的执行/写入必须明确拒绝。

单表写入由 master 选定完整 Attempt 集合，入口在持久 `metadata-writes/OPERATION/` 保存原请求和精确文件描述，Worker 直接写表存储并关闭文件，Master 仅交接候选描述，服务验收后调用原生事务。Query 清理不删除交接记录。网络/提交未知只允许原 operation 确认；不重算 SQL、不自动换身份或删除。PG 开放受限自动提交 INSERT SELECT、显式分区覆盖和单表 COW DELETE／UPDATE。读取保护、恢复、显式放弃及回收边界见[Iceberg 指南](../guides/tables/iceberg.md)。旧自有路径的分层引用索引及后台放弃策略不自动套用到 Iceberg；受管写入的自动放弃条件与手动恢复入口见上述指南。已封存且确认关闭的落选 Attempt 由持久队列后台回收。

### 外部事务表与既有实现

第三方 Iceberg 来源保留其 Catalog、快照及提交权威；外部 provider 当前只开放本地 Hadoop 表发现与描述，不能通过受管内表注册取得远端写入权。独立服务自己的受管 Iceberg 表属于内表，与第三方来源分开。既有其他 Iceberg 读写适配按原入口保留，不能据此声明任意远程 Catalog 已支持；外部目录范围见[连接器指南](../guides/tables/external-catalog.md)。

Hudi 适配使用原生 Writer、索引、timeline、marker/finalize 与恢复；当前 COW CLI 同机共享目录的 Worker 写入和统一提交原型保留。普通文件来源走无事务路径。它们的具体限制见[外部表原型](../guides/tables/open-tables.md)，不能从设计推导 MOR、多机或任意外部并发写入已实现。

### 隔离与扩展边界

内部单表固定读取、单表原子发布、跨表原子提交和跨表一致快照是不同保证。当前没有跨表原子提交、多语句业务事务或全局读时点；PG BEGIN/COMMIT 不自动映射为内部或外部表联合事务。

扩展内表执行能力时遵守 Iceberg 的格式和原生提交合同，为新增布局或数据编码提供读取和 Writer 校验。扩展外部表时遵守来源原生协议，不把受管内表事务强加于外部表。外部读取引用不赋予 cspark 文件删除权。权限和所有权检查贯穿准备、写入、确认与回收。

### 内表新增可空列

`AddNullableColumn` 以 operation、稳定 table ID、期望 metadata location/schema ID 和列名/类型固定请求。仅受管无分区 v2 的既有标量类型，追加一个顶层 optional 字段；拒绝大小写折叠重名和读取保留名。字段 ID、schema ID、last-column-id、历史 schemas 由原生 Iceberg 分配和维护，不接受调用方分配实际 ID，不生成数据快照。元信息文件是唯一定义权威。

使用固定 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `Transaction::NewUpdateSchema` / `UpdateSchema::AddColumn`。Schema 更新不可重基；原子表头 CAS 与原回执使用同一 SQLite 事务。正常提交直接用 native Commit 返回表生成结果，不再重读远端 JSON。`ice_schema_updates` 仅登记操作类别和基准 URI；状态、回执仍由 `ice_operations` 管理，基准属于维护 GC 的保护根。发布前崩溃重放同一请求，发布后崩溃先确认原回执；终态结果持久化后即使旧 JSON 被回收仍可重放。状态和显式放弃不得将未知提交当成未提交。

数据写入继续严格校验完整 Schema/ID。新增列先发布时，旧 Schema 未提交写入返回 Conflict，不能自动升级或补 NULL 续交；旧写入先发布则旧基准 Schema 请求冲突。未终结操作阻止删表，原稳定身份隔离同名重建。

固定读取由 metadata revision 的 current-schema-id 决定投影，显式 `UseSnapshot(...).Project(current_schema)`；snapshot ID 不替代 Schema/目录版本。已有读取保留原 Schema，新读取可读到相同 snapshot 下的新 Schema。内表固定来源显式携带原 Iceberg 字段 ID 到 Worker，DuckDB 原生 `read_parquet(schema=...)` 按 ID 对齐，缺 optional 字段补类型化 NULL。读取前逐文件拒绝缺失/重复/非正 ID、已知 ID 类型不符或缺 required 字段；文件名称、位置及第一个文件均不决定投影。普通文件和 Shuffle 保持原严格合同。

前端完整 Schema 和稳定身份执行前复核；旧 PG 映射或 PREPARE 在新执行时拒绝。通过元信息 API 在 PG 外改变定义时，管理员同步本地 FOREIGN TABLE 后重新准备。SQL 新增列的自动同步与 PG 原生失效见下节；不提供跨独立 PG 实例的主动同步。已开始的 Portal 持有固定读作用域继续读取旧定义；未开始执行的旧计划必须重新校验。

实际查阅原生 `update_schema_test::AddOptionalColumn`、`table_requirements_test` AddSchema/SetCurrentSchema、`transaction_test` 非重试冲突测试、Parquet 可选缺列/required 缺列投影测试；DuckDB 2.0.0 `MultiFileReader` schema map、`FieldIdMapper` 与 `test_parquet_schema.test`。采用原生分配/非重基/CAS、字段 ID 投影；分布式读取 pin、PG 映射与持久回执是 cspark 适配，不移入上游执行引擎。未运行上游测试，不包含重命名、删除/类型变化、默认值、嵌套或分区演进。

### SQL 新增可空列与 PG 映射恢复

SQL `ALTER TABLE` 经 PG Utility 钩子接入受管内表。首期只支持顶层、READ COMMITTED、writable autocommit、单表单列，以及 bigint/integer/boolean/text/date/numeric(p,s) 的 nullable append；不开放默认值、NOT NULL、生成列、域、collation/存储修饰、IF NOT EXISTS、多子命令、继承父子映射、显式事务、子事务或 pipeline。显式 `ALTER FOREIGN TABLE` 保留管理员本地映射维护用途。

PG 复用 17.4 `PreventInTransactionBlock`、`AlterTableLookupRelation`、原生 ALTER、owner 检查、AccessExclusiveLock 及目录失效。请求只携带 owned 元信息值，不将 SQL 文本或 PG 指针发往 Master。Master 校验 principal、注册来源和内表归属，由入口回调连接独立元信息服务，不新增 DDL 提交权威或计算阶段。

元信息服务 `SchemaControl` 的 prepare/commit/recover/list/ack 组成一个固定的恢复协议。prepare 在同一 SQLite 事务中登记已有 Schema intent 与不可变客户端归属、原请求、基准 Schema 和原生提交请求；基准继续作为 GC 根。后续 commit 只执行原生 Schema 事务，回执为提交的唯一依据。状态与 Schema 仍来自原有操作及标准元信息；客户端 sidecar 是派生的恢复信封。成功提交不生成数据快照、不自动重基。

PG 每个配置数据库有持久 origin，每个映射有独立 `mapping_id` UUID。PG 取得表锁后准备远端操作，在本地未提交事务中完成原生 ALTER，再确认远端提交，将本地应用回执与目录变更一起提交。只有 PG 已提交的回执，才在下一事务中确认远端同步完成。未知或取消保留原 operation 并报告 08007；确定的版本冲突报告 40001。本地回滚不表示远端回滚。

一个受 PG 管理的后台进程枚举本 origin 的待同步操作。原映射存在时先获取同一 AccessExclusiveLock；活跃 DDL/Portal 的锁不能被超时或租约绕开。未发布操作由服务串行确认并 abort，晚到的原提交受同一终态围栏；已发布而本地未提交时，仅在稳定表 ID、映射 UUID、原 Schema 前缀与一个 optional 新字段完全吻合时补齐本地映射及回执；本地回执已存在则只确认，不再次 ALTER。

旧 UUID 已不存在时，不跟随同名对象，记录 `mapping_removed` 本地终态与诊断，下一事务确认工作流结束；远端原始提交结果保持不变。映射仍存在但身份/定义发生不兼容变化时保留错误，不能猜测修复。后台按操作使用原生子事务隔离失败，错误写入本地控制目录；管理员可查询 `pg_catalog.cspark_ddl_status()` 或调用 `pg_catalog.cspark_recover_ddl()`。服务不可达只重试观察，不根据经过时间判断是否提交。PG 控制目录仅保存投影身份、回执及错误，固定内部 SPI 操作检查控制目录的所有者/关系种类、使用固定 pg_catalog search_path，并在退出时恢复原权限/GUC/规划作用域，不开放本地业务执行。

同一 PG 数据库通过原生 sinval 使依赖该关系的缓存计划失效。显式列计划可重分析；固定结果描述的 SELECT * 在结果类型变化时按 PG 规则拒绝。跨独立 PG 实例和其他别名映射的主动同步未开放，完整固定 Schema 校验继续拒绝陈旧定义。现有读取作用域及旧 Schema 写入冲突规则不变。

实际上游依据：PostgreSQL REL_17_4 的 utility.c、tablecmds.c、xact.c、inval.c、plancache.c，alter_table/foreign_data/plancache 回归，worker_spi 后台进程示例，以及 pl_exec.c/spi.c 的原生子事务、命令计数与快照处理，以及 fmgr.c 的 GUC 保存/恢复作用域。复用既有 Portal ABI 2 补丁，无新增 PG 内核补丁。Iceberg 仍为上节固定提交的 UpdateSchema/Transaction 与 optional/non-retryable 测试；跨进程回执及 PG 投影恢复是本项目适配。未运行上游测试。

### 内表 SQL CREATE TABLE 与受管来源发现

部署为指定 PG 数据库预建 schema 和受管 Iceberg namespace，在 Master 配置 `--managed-namespace PG_SCHEMA=CATALOG.NAMESPACE`。PG 采用原生命名空间解析和权限检查。首版由 PG 管理员执行单表、可写 READ COMMITTED 自动提交 CREATE TABLE，目标为永久、无分区的标准 Iceberg v2 内表。列仅支持既有标量类型及可空性。PG 的 foreign table 采用原生 CreateForeignTable，实际调用者承担所有者和 server USAGE 检查，FDW validator 继续限制映射选项。恢复使用已登记且仍匹配的原管理员身份。该路径保留既有 DDL event trigger 门禁。

Master 的受管来源解析根据配置将保留标识 `managed:PG_SCHEMA:TABLE` 解析为完整业务表名。描述、固定读、INSERT 与 SQL DDL 使用相同规则，允许同一配置下的受管表按需解析。静态来源仍沿原入口，动态来源不会登记到另一份持久目录。PG 映射保存稳定 table_id，读取及写入继续核验对象身份和固定版本。

PG 在解析原 schema OID 后，用数据库作用域的事务级名称锁协调 CREATE 和恢复。服务 prepare 在同一 SQLite 事务中保存原生建表 intent 和 DDL 恢复信息，冻结命名空间、拟分配表 ID、列定义、origin、mapping UUID 和 PG schema/owner 身份。PG 创建未提交映射，再请求服务通过现有 Iceberg Catalog 发布。SQLite 的表名唯一约束与原子提交回执决定跨前端及管理接口的同名竞争。原 operation 的结果永不跟随当前同名表。

未发布操作在服务串行边界内确认并终止，迟到提交受终态围栏约束。已发布操作按原名称锁、原配置、PG schema 身份与表 ID 恢复，提交映射与回执时保证本地 WAL 持久化。恢复遇到同名 PG 对象、schema 换代、原角色变化或远端定义变化时保留诊断，不能覆盖目标。恢复请求检查时，远端旧表已被删除或同名替换则结束旧投影任务。管理接口在检查之后并发变更时，PG 映射仍固定旧 ID，后续访问会拒绝旧对象，管理员可按正常映射维护流程处理。手工恢复事务不能提前 ack，后台独立确认。无任何 namespace 配置变更时 Master 无须表级重配或刷新。
