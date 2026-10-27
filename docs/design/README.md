# cspark 架构与模块边界

更新日期：2026-10-27。本文是项目唯一的总体架构设计，取代此前总体设计和路线建议。服务职责、模块边界及成熟设计参考以本文为准。

当前算子分布与持久契约以[Shuffle 补齐](#shuffle-distribution-completion)为准；前序切片的固定 Gather/广播记录属于对应历史制品。

本文定义目标设计，不代表相关能力已经实现。当前使用方式和协议见[文档索引](../README.md)，实现与验证见[交付索引](../work-items/README.md)。本文不直接授权源码改造，不冻结类名、协议字段、具体排期或测试命令；演进依赖只说明先决契约，实施者按用户授权范围分析具体切片。

当前算子分布与持久契约以[Shuffle补齐](#shuffle-distribution-completion)为准；版本章节描述各自引入的契约，当前支持范围见能力矩阵。

## 1. 目标与设计原则

cspark 面向批处理 OLAP SQL。PG 负责协议接入、会话、解析绑定、必要改写及前端初始编译规划；compute-master 负责 C++ 关系计划的后端优化、分布式物理规划、执行管理和 AQE；DuckDB 负责节点内优化与计算。内部表由 cspark 管理元信息、事务和文件生命周期；数据可以存放在本地或第三方存储。外部表保留其原生权威。

先确定服务角色与内部模块边界，再串起基本原型，随后逐模块完善能力。成熟系统的机制优先按固定源码和契约迁移，复用当前已完成的实现；系统交接显式适配，不因语言不同就另创通用调度或事务算法。

| 能力 | 确认采用的设计方向 |
|---|---|
| 接入、会话和编译 | 复用 PostgreSQL 服务端机制 |
| 元信息 | 沿用 Doris 的 Catalog 对象模型与管理设计 |
| SQL 计划/优化、分布式执行、调度和 AQE | 按 Spark 对应能力和契约持续迁移到 C++，逐项验证 |
| 节点内计算 | 复用 DuckDB 的实例、连接和执行能力 |
| 表访问与发布 | 内部表自研 transaction，参照 Iceberg 的快照与原子发布机制；外部事务表走原生读写；外部非事务表按来源契约读写 |
| Shuffle | 统一职责契约，默认内置，允许第三方替换 |

“复用”按角色区分：PG 和 DuckDB 作为已有引擎接入；Spark 对应的 SQL 规划/优化与分布式机制在 cspark 的 C++ 主体内迁移。语言和接入方式不能被当成随任务任意更换既定运行时的许可。迁移边界与演进原则如下。

表按内部事务表、外部事务表、外部非事务表分开。内部表的事务逻辑在 cspark 内实现，参照 Iceberg；数据编码与事务元信息分开，首期只实现 Parquet，后续格式须独立适配。外部 Iceberg、Hudi 遵守各自原生语义，普通文件表不因接入框架而获得事务保证。现有原型能力分别记录。

不承诺 Spark API、完整 PostgreSQL SQL/协议兼容、全部 Iceberg/Hudi 特性或跨表原子事务。不支持的能力明确拒绝；设计、实现和验证分别表述。

<a id="cpp-spark-target"></a>
### 1.1 C++ Spark 迁移目标与边界

长期目标是在 C++ cspark 内完整迁移所选范围的 Spark 对应能力：关系逻辑计划与表达式、逻辑优化、分布式物理规划、RDD/Stage/Task/Exchange/Shuffle、资源与任务调度、失败恢复和 AQE。完整性必须以固定版本的能力/源码/契约/测试逐项对应，不以类名相似或小规模结果正确替代，也不能把“参照”理解为只保留外形而放弃所需机制。

本目标不是引入 JVM Spark/Catalyst、运行真正的 Spark Driver/Executor，或替换现有 C++ master/worker。DuckDB 是 C++ Worker 内的计算后端，采用直接原生计划接入；不增加用于生产计算的 Spark→JNI→DuckDB 链路。已有 Hudi/其他 Java 适配服务及显式 JVM 互操作 oracle 保持各自边界，不能据此推出生产计算依赖 JVM Spark。

迁移的是选定职责的行为、机制和正确性约束，不是逐行照搬 JVM 源码或复制所有类。节点内向量化、局部物理实现、线程与 spill 已交给 DuckDB，Spark 的 JVM 本地代码生成/行内存实现不因此成为必须并行重建的计算后端。Spark API、流处理及其他职责不能从本批处理 SQL 迁移目标自动推导为当前授权范围。

当前实现只完成部分能力：BoundPlan v4 使用 LocalPlan 类型化关系图，Dataset/RDD/Stage/Task 及共享 Exchange 已接通；已有受限 AQE 与决策恢复，但不是完整的 C++ Catalyst 等价物或任意剩余图重规划。具体制品以交付证据为准。

<a id="architecture-change-policy"></a>
### 1.2 架构演进与变更原则

已确认架构是实施约束。优先沿当前职责和契约补齐能力，不在每个 SQL 缺口出现时重新选择引擎、语言或调度体系。普通算子、类型、函数及兼容的 converter 基础可在用户授权范围内直接完善；新增文件、辅助类型及保留旧含义的必要协议版本扩展本身不构成架构变更。普通能力直接依据固定 Spark/DuckDB 源码落实自有语义、版本和测试，不逐项请求再次批准；只有实际冲突既定职责或改变已有不变量才先讨论。

允许且要求指出真实的正确性、可行性和职责冲突。需要改变既定架构时，应先提交：现有调用链和被违反的不变量、固定依赖版本的源码/复现证据、受影响的协议/状态/恢复范围、最小兼容修正及替代方案的代价；与用户讨论确认后再改变。不能把“PG 接受了而当前 converter 拒绝”直接推断为框架不能支持，也不能以“后面需要 AQE”直接推断为必须引入 JVM Catalyst。

修改目标应回写本文及 frontend 详细设计，当前实现和缺口写入模块/开发入口，验证写入交付记录；不建立平行架构草案。历史任务的“本轮不做 AQE”等范围限制不永久否定长线目标，也不自动授权后续 AQE 开发。不得静默更换运行时、绕过 PG 业务接管、放松类型/NULL/发布语义或改写原始测试 SQL/来源类型以制造通过。

## 2. 组件、角色与部署

组件表达大职责边界，角色表达运行时承担者，模块表达内部能力。角色与进程不是一对一关系；公共模块也不必有独立服务。

| 组件 | 服务角色 | 责任 |
|---|---|---|
| 前端 | frontend | PG 协议、会话、编译优化、计划适配、路由和结果返回 |
| 计算控制 | compute-master | 集群资源、执行规划、AQE、调度和查询协调 |
| 计算执行 | compute-worker | 输入准备、DuckDB 计算、任务状态及输出发布 |
| 元信息与表访问 | Catalog、内部 transaction、外部格式适配 | 名称、稳定表身份与定位；内部表的固定快照及事务；外部表原生读写和结果确认 |
| 中间数据 | Shuffle 控制与数据角色 | 中间输出登记、存储、读取、统计和释放 |

基本原型部署：多个 frontend、一个 compute-master、多个 compute-worker；Catalog 与内部 transaction 可以同进程部署；当前 Iceberg TM 作为已有格式适配保留。内部表必须经过自己的 transaction，外部表使用各自适配入口；不要求所有来源共用一个事务状态机或独立服务，切换来源不应改变计算算子、阶段划分和调度算法。默认 Shuffle 控制能力在 master 侧、数据服务在 worker 侧；也允许第三方独立服务。同机、同进程不改变职责归属。

TableFormat、Scan/Split、FileIO、类型与计划契约是公共模块，不另设常驻服务。

```mermaid
flowchart TB
    C[PG 客户端] --> F[frontend：PG 接入、会话、编译与适配]
    F <-->|表定义| CAT[Catalog]
    F <-->|固定 Schema 与读取引用| A[内部表适配 / 外部 Iceberg、Hudi / 无事务来源]
    F <-->|自有计划、查询状态、结果、取消| M[compute-master：资源、规划、AQE、调度、协调]
    M <-->|任务、状态、输出声明| W[compute-worker：DuckDB]
    W <-->|中间数据| S[Shuffle 数据服务]
    M <-->|输出位置、有效统计、释放| S
    M -->|有效写入结果| A
    A <-->|格式要求的定位或条件更新| CAT
    A <-->|内部自有事务；外部遵循原生机制| N[内部 transaction / 外部原生库或服务]
    W <-->|固定来源、待提交文件| STORE[(第三方持久存储)]
```

图中的双向连接表达交接关系，不冻结同步/异步调用、传输协议或进程拓扑。frontend 是独立服务角色，但复用 PG 时允许其内部采用 PG 原生进程模型。

## 3. 前端与自有计划

前端内部结构、两段 adapter、公共依赖与独立演进原则见[PG frontend 整体设计](frontend.md)。

frontend 是基于 PG 的接入与编译服务，可部署多个。它负责：

- 复用 PG 的连接、认证接入、协议处理、会话、预处理语句及 Portal 机制。
- 完成解析、绑定、类型与函数解析、必要改写和初始编译规划；后端拥有分布式物理策略及运行时再优化，PG 的本地算法选择不冻结后端实现。
- 经适配器转换为 cspark 自有计划，检查语义和执行能力。
- 将计划及上下文交给 master，关联查询身份，转发结果、错误和取消。

内部模块为 PG 接入与会话、PG 编译优化、自有计划适配、后端路由与查询代理。适配器负责语义转换和必要等价展开，不成为与 PG 并列的全局优化器。PG 的单机成本模型不能直接视为已完成分布式优化。

**已确认的独立规划边界：** PG 按自身机制完成初始规划，adapter 消费 PlannedStmt/Plan 并翻译成 cspark 拥有的关系语义；这条交接本身符合架构，不以绕过 standard_planner、直接从 Query 导出关系图为既定演进目标。adapter 可以读取 Query 的绑定及查询层级辅助恢复语义、执行必要的等价展开，但不负责为 cspark 选择 Join 顺序、分布方式或运行时策略。PG 的辅助 Sort、局部 Join 算法等实现细节不自动成为后端义务；SQL 要求的排序、LIMIT、NULL、重复行及求值边界必须保留。

cspark 接到自有关系图后独立承担执行前关系优化与分布式物理规划；执行中的 AQE 再依据有效物化结果和运行时统计调整未执行部分。关系优化不全是 AQE，也不要求回到 PG 重新规划。PG 初始 Join 树不适合后端时，优先由 cspark 关系规则处理；缺少规则是后端能力缺口，不能单凭此要求 adapter 接管全局优化或更换 PG 交接入口。DuckDB 独立负责任务内优化和执行，不能改变 master 确定的全局输入域、Exchange 和输出契约。

自有计划表达固定来源、计算操作、稳定字段引用、类型及可空性、初始分布要求、Exchange 和结果要求。它不预先绑定 Worker 或 Attempt，也不要求 frontend 生成 Stage 和任务。局部 DuckDB SQL 是执行适配产物，不是唯一全局计划表示。

编译使用与固定读取上下文匹配的表定义。PG 目录是 Catalog 的映射或缓存，不是另一套业务元信息权威；PG 内部对象、指针和 OID 内存布局不跨服务传递。

frontend 持有客户端连接与协议会话；后端查询状态属于 master，内部表事务状态由 cspark transaction 决定；外部事务表由相应原生系统决定，适配负责关联和确认。PG 内部事务可以继续服务编译与目录映射，不决定业务表可见性。事务命令只能映射到已支持的 cspark 语义，不能因 PG 接受命令就声明后端支持。

### 3.1 常驻 PG frontend：实现约束

采用固定 PostgreSQL 17.4 服务端及原生进程/协议模型，保留真实 backend，维护可重放核心补丁，在 Portal 分派层替换业务执行入口。部署初始化与扩展构建和服务启动分开；正常查询不启动新的私有 postmaster、Python 或构建过程。

业务关系通过受控 Catalog 映射供 PG 原生绑定/权限检查；OID 与 attnum 只用于本地映射，出站使用稳定表/字段身份和每次执行的固定读取引用。优先采用外部表映射；使用占位表必须围栏本地执行和写入，不能让空本地表成为业务结果。映射需在 analyze 前准备，不能依赖 planner hook 创建未知表。

接入点在 PG 编译优化结束后的 Portal 执行分派层。PG 保留初始计划，业务标记随缓存计划复制；adapter 在执行准备入口转换自有计划。业务查询不包装 CustomScan，不进入 PG Executor 的 Start/Run/Finish/End，不建立本地业务算子树。PG backend 继续持有连接、Portal 和协议输出，通过独立 Portal 运行状态、TupleDesc/Slot 与 DestReceiver 返回结果。

Bind/Describe/普通 EXPLAIN 不提交计算；首次实际 Execute 取得固定读取上下文并提交一次，后续 Execute 继续消费同一查询。Portal 清理及事务/子事务错误路径主动关闭远端状态，租约兜底进程死亡。必须显式保留权限复核；不能依赖已绕过的 InitPlan。EXPLAIN、SQL 游标和其他旁路需接入或明确拒绝，不能落回本地业务执行。详细接管及验收见[前端整体设计](frontend.md)。

frontend 向 master 提交自有计划、幂等身份、固定来源、类型化参数/执行配置和认证身份；master 不重新编译 SQL。结果服务提供稳定 Schema、序号与行/字节上限的批次，frontend 不加载 DuckDB 读取 Parquet。提交未知按同一身份核对，游标关闭和 Query 释放分开；租约兜底 backend SIGKILL 和断线，不能仅依赖本地回调。

PG 等待须处理中断，取消在正常清理路径转交 master；不在信号处理器里做 RPC。C++ 适配以窄 C ABI 返回错误，先离开 C++ 栈再进入 PG ERROR/longjmp；资源回调和租约负责兜底，清理错误不得覆盖原错误。错误分类和 SQLSTATE 显式映射，不猜原始错误文本。

PG 本地事务只用于会话/目录，不代表业务表多语句事务。读取使用 autocommit 或 BEGIN READ ONLY、READ COMMITTED 的逐语句固定上下文；内部表 INSERT INTO … SELECT 只允许 writable autocommit，提交以内部 transaction 回执为准。其他事务模式、混合系统目录/业务来源、用户函数、临时表及副作用组合明确拒绝。CTAS/SELECT INTO/物化视图及 EXPLAIN 包装不能把业务结果写入 PG 本地数据表；本地用户关系/函数在改写和内联前递归检查。受控 pg_catalog 探测和会话命令可本地执行；语义相关设置需传递或限制。Simple Query 与 Extended Query 分别验收；不能因复用 PG 就承诺完整 PG/JDBC 兼容。当前单机成本模型不等于分布式成本优化。

converter 在 PG 缓存 Describe 前统一推导支持表达式的类型，再用合法 coercion 节点将公共结果 Schema 映射为 OID/NUMERIC typmod；Portal 从同一公共类型映射描述。DOUBLE 对应 float8，AVG 与 `/` 使用 DOUBLE，CASE/数值 CAST 和算术遵循明确的公共类型规则；既有 SUM(integer) 保留 cspark DECIMAL(38,0) 兼容语义。差异与尚未覆盖的行为集中见[类型语义差异](../type-semantics-differences.md)。来源 Date 常量采用与会话 DateStyle 无关的 ISO 序列化，文本限定 C collation。Schema 变更拒绝旧执行，管理员同步外部表映射并重新 PREPARE；每次执行刷新 snapshot，不宣称跨表原子读上下文或自动 Catalog 缓存失效。外部参数由 PG 推断类型并解码；Portal 内适配为类型化常量，不改共享缓存计划。内部执行参数及超出既有类型/表达式语义的绑定明确拒绝。

DECIMAL 来源映射为精确 NUMERIC(p,s)，固定读取 Schema 与 PG typmod 的精度/小数位必须一致；列适配使用固定 Schema 的完整类型，不能仅从 NUMERIC OID 推断。当前支持原样投影、排序与 SUM/MIN/MAX；SUM 使用 DECIMAL(38,s)，整数输入 s=0；MIN/MAX 保持输入类型。算术不由来源接入推断为已支持。

显式整数CAST不能因PG最初的整数类型推导而丢失。adapter借助PG自身raw parser保留CAST的操作符/列/函数token位置，在自有定型时恢复SMALLINT/INTEGER/BIGINT转换；不按共享左子表达式位置匹配，也不重新执行业务SQL。必要的隐式NUMERIC桥仅用于让PG保留显式身份转换，公共计划仍是已有有检查CAST。根查询及无外层相关引用的嵌套查询GROUP BY保留原始分组域，公共定型后重新检查SELECT/HAVING，不能因PG去重而把先CAST再分组改成先分组再CAST。嵌套查询沿已绑定RTE与PG17.4 expandRTE重建局部列名空间，保留rte索引、类型、精度、排序规则、别名、删除列位置、参数绑定钩子及权限引用，不重新解析业务查询或执行SQL。只有存在重定型歧义CAST时才重建。局部JOIN沿已绑定jointree恢复输入/别名可见性、USING别名和各nullable侧的nullingrels；合并字段经PG既有flatten_join_alias_vars展开，保持USING共同类型、FULL COALESCE和多层外连接补NULL边界，不能把无别名JOIN的输入列重复暴露给不限定列名。存在重定型歧义时，原始GROUP BY/GROUPING SETS/ROLLUP/CUBE的每个表达式叶先按已有绑定与自有类型转换，再交PG17.4 transformGroupClause重建实际键与集合；不能把PG最初合并的整数CAST/非CAST键继续当作同一域。解析阶段私有ParamRef仅引用已绑定表达式，调用结束即消失，不成为运行参数或持久协议。保留SQL92别名/位置、重复集合、参数顺序、位顺序及排序/窗口仍引用的隐藏项；同层GROUPING.refs按实际参数重新匹配，不能靠一次旧编号替换恢复多个域。GROUPING参数必须精确匹配转换后的键，不能仅是键的可计算表达式；普通无分组集GROUP BY通过同样检查后，GROUPING恒为INTEGER 0。需重建外层相关引用或分组项自身含子查询的CAST尚未贯通，明确拒绝并列入[缺口清单](../development/sql-foundations.md)。

**UNION ALL 的当前接入：** 仍由 PG 完成初始规划，adapter 将 Append/MergeAppend 翻译为已有 UnionAll 关系节点，不将 PG 合并算法带入 C++。按位置统一各分支的公共类型、可空性及字段身份，Describe 和执行共用同一 converter 定型；DECIMAL 的精确共同精度超过 38 时明确拒绝。每个分支先完成自己的排序/LIMIT，Union 不声明输入/输出顺序，外层排序/LIMIT 独立保留。master 用已有 Narrow 分区映射完整且不重复地覆盖各分支；全局算子或 Gather 消费者不能融合到多任务阶段时，沿现有 materialize/Stage 路径先完成其单任务结果，不放松公共校验。所有运行输出仍由 OutputTracker/既有恢复管理。当前集合范围包含UNION ALL/DISTINCT、INTERSECT/EXCEPT DISTINCT/ALL，具体完整域见后续集合契约；v52扩展VALUES/纯常量与业务来源的混合输入，保留各层排序/LIMIT。显式共享CTE沿v5契约，不新增调度权威。源码与验收见[本轮记录](../work-items/architecture-evolution.md#union-all-slice)。

上述约束归入本标准设计；开发映射与实际证据见 [P05 实施记录](../work-items/P05-resident-frontend.md)，不另设平行架构。

<a id="plan-evolution"></a>
### 3.2 C++ 计划分层及演进契约

```text
PG Query/Plan → 语义 adapter → C++ 关系逻辑计划（沿 BoundPlan 演进）
  → C++ 规则优化与物理策略选择
  → 分布式物理规划（沿 Dataset/RDD/Exchange 承接）
  → Stage/Task 与类型化局部片段（LocalPlan）
  → Worker 原生绑定 → DuckDB 局部优化与执行
```

关系逻辑计划表达计算语义，分布式物理计划表达实现选择和属性，Task 片段表达边界输入上的局部计算。这些是职责层次，不要求为每层复制一套 AST/Schema/表达式或立即重命名所有现有类型。优先演进已有 BoundPlan、Dataset/RDD 与 LocalPlan；LocalPlan 的目标职责是任务内片段，当前 frontend 复用它表达关系图属于待逐步明确的实现事实，不应永久限制前端语义。

| 层次 | 契约 | 当前差距与演进方向 |
|---|---|---|
| 关系逻辑与表达式 | Join/聚合/子查询等语义、稳定输出属性、类型/NULL、确定性及基数约束 | v4 已是组合图，作用域/普通 FROM 与安全内联 CTE 已接通；旧 LogicalPlan 仍较扁平，逻辑容器职责、跨层字段映射和其余子计划语义尚待演进，显示列名和属性身份应分开 |
| 规则与优化 | 可遍历/替换/校验的计划、规则批次、终止条件及改写记录 | 已在 master 物理选择前接入有界关系规则批次，逐次校验并保留改写记录；其余仍按形状 lowering，不先造无使用者的大型基类层次 |
| 分布式物理规划 | 候选实现、输入分布要求、输出分区/排序、Exchange 与局部/最终聚合状态 | 已有 Preserve/Hash/Gather/Broadcast 与首键 Hash；逐步明确多键/表达式、属性满足/复用、策略及统计，不将合法但有限的现有首键方案误报为完整多键优化 |
| Dataset/RDD/Stage/Task | 数据定义、分区依赖、Exchange、物理任务及尝试 | 复用当前单一链路和状态所有权；计划演进不建立第二个调度器 |
| 自适应物理重规划 | 物化结果与关系语义关联、运行时统计、下游候选及计划修订 | 保留受限 AQE，逐步扩展到可证明正确的剩余计划重规划，见第 4.5 节 |
| Worker/DuckDB | 固定输入域、类型化片段、Schema/输出属性与资源生命周期 | 复用原生绑定、取消和验收；局部优化不得更改全局快照、Exchange 或输出语义 |

类型与表达式规则在两段 adapter、优化和执行之间有唯一语义契约，默认以固定 DuckDB 类型与局部计算行为为基准，见[类型与计算契约](#type-computation-contract)。PG、C++ 推导与 DuckDB 的既有差异按迁移清单逐项评估，不静默改变已开放行为。函数登记、作用域上下文、节点访问与重写工具应围绕实际切片提取；它们不另持运行状态，也不与 master 分布式规划争夺权威。

<a id="plan-layering-current"></a>
#### 3.2.1 当前调用链：源码事实

以下调用链最初在 `8e73e25`（运行时实现 `9a027ec`）只读核对，现已按长目标前三阶段更新 master 规划交接；新验证范围单列在进展记录。普通 resident SELECT 与受限 INSERT 共用关系输入；本节以 SELECT 说明。`bind_sql` 的 libpq compile-only 入口及显式旧格式仅为入口/兼容差异，不另设后端执行体系。

```text
PG analyze hook → Query 作用域转换/定型 → PG 初始 PlannedStmt
  → PortalStart：PG Plan → 纯 C 算子描述 → BoundPlan v4
  → PortalRun 首次执行：刷新固定读取上下文 → 提交类型化计划
  → ClusterQueryService → 入口注入的来源解析/lowering 回调
  → lower_bound_plan
      → build_bound_dataset：v4 委托 plan_bound_graph
          → optimize_bound_graph：有界关系规则与校验
          → select_relational_implementation：分布要求及保守属性
          → Dataset 构造：来源核对、聚合状态展开、局部计算与字段映射
      → plan_rdds：来源拆分、执行分区、Dependency/Exchange
      → compile_rdd_graph：Stage 与任务专属 LocalPlan、输入输出契约
  → NetworkCoordinator / DAGScheduler / TaskScheduler
      → 按有效输出绑定 TaskSpec → WorkerNode
  → execute_task → execute_fragment → execute_local_output
      → bind_local_output → DuckDBExecutor::query
      → DuckDB LogicalPlanStatement / PendingQuery → 批次与输出发布
```

| 交接 | 当前源码与实际行为 |
|---|---|
| PG 分析与编译 | [resident.c](../../src/frontend/pg/resident.c) 的 analyze/plan_business → [plan_adapter.c](../../src/frontend/pg/plan_adapter.c) 的 cspark_pg_convert_query/cspark_pg_plan_business；分析阶段已逐层定型、绑定和检查，PG 初始规划仍由 standard_planner 或原 hook 完成 |
| Portal 准备与公共关系图 | [runtime.c](../../src/frontend/pg/runtime.c) 的 start → cspark_pg_adapt_plan/graph_plan → [pg_operator_graph.cpp](../../src/frontend/pg_operator_graph.cpp) 的 GraphAdapter::build；C++ View 持有 Schema 与字段映射，产物为 [BoundOperatorGraph](../../include/cspark/plan/bound_plan.hpp)，当前 operators 的存储类型仍是 LocalPlan；[bound_graph.cpp](../../src/plan/bound_graph.cpp) 负责编码和公共图校验 |
| 实际提交与来源解析 | runtime 的 run 首次创建 session；[pg_gateway.cpp](../../src/frontend/pg_gateway.cpp) 的 Session::execute 先 refresh 再 submit_cursor_plan；[query_service.cpp](../../src/master/query/query_service.cpp) 的 execute_query 调用 plan_resolver。正常部署由 [cli/cluster.cpp](../../src/cli/cluster.cpp) 注入鉴权及固定来源解析，再调用 lower_bound_plan；master 不依赖 frontend 重新编译 SQL |
| 关系图到已选分布要求 | [master/planning/bound_plan.cpp](../../src/master/planning/bound_plan.cpp) 的 v4 入口委托 plan_bound_graph；[relational_optimizer.cpp](../../src/master/planning/relational_optimizer.cpp) 拥有有界关系改写，[relational.cpp](../../src/master/planning/relational.cpp) 分开纯物理决策与来源核对/片段构造；[graph_builder.hpp](../../src/master/planning/graph_builder.hpp) 将局部计算与 DatasetInput 组装为 DatasetGraph |
| 聚合的当前物理展开 | [bound_aggregation.cpp](../../src/master/planning/bound_aggregation.cpp) 的 append_aggregation 构造参数验收、partial/merge、COUNT 归一化和 HAVING/投影。v4 当前对至多一个分组表达式且含聚合状态的节点走此分支；其他分组图在 relational.cpp 中选择完整组 Hash 或 Gather，不应误报为统一的 partial/final 规划 |
| Dataset 到 RDD | [rdd.cpp](../../src/master/planning/rdd.cpp) 的 plan_rdds 根据已选 DataDistribution 生成分区域、Narrow/Hash/Gather/Broadcast 依赖与 RDDExchange，源读取在此拆分；现有相同 Exchange 复用是已实现资产，不等于已支持物化 CTE |
| RDD 到 Stage/Task | [compute_graph.cpp](../../src/master/planning/compute_graph.cpp) 的 compile_rdd_graph/StagePlanner 从依赖及结果根构造 Stage，沿窄依赖组织片段、展开分区读取；[plan.hpp](../../include/cspark/plan/plan.hpp) 同时允许 Stage 模板和 PlanTask::local_plan 覆盖，不能假设所有 Task 片段形状相同 |
| 定义到运行绑定 | [typed_execution.cpp](../../src/plan/typed_execution.cpp) 的 plan_task_spec 选择 Task 覆盖或 Stage 模板；[coordinator.cpp](../../src/master/query/coordinator.cpp) 组织 DAG/调度，并通过 OutputTracker 为生产者引用绑定当前有效输出。Attempt、位置、预留和重试仍属于运行管理，不写回关系定义 |
| Worker 到 DuckDB | [worker.cpp](../../src/worker/worker.cpp) 的 WorkerNode::execute → [task_execution.cpp](../../src/worker/task_execution.cpp) → [fragment_execution.cpp](../../src/worker/fragment_execution.cpp) → [local_plan.cpp](../../src/worker/local_plan.cpp)；本地构造 DuckDB 逻辑对象后由 [native_plan.cpp](../../src/executor/native_plan.cpp) 的 DuckDBExecutor::query 调用 PendingQuery 执行，输出仍受本任务 Schema、布局与发布契约约束 |

基线梳理发现的关系访问、规则和物理决策/构造混合已通过轻量视图及 master 边界收敛。仍有以下差距：关系图与 Task 片段复用同一 LocalPlan 容器及校验；DatasetOperator 已包含选中的分布要求与 LocalPlan，因而当前 DatasetGraph 不能整体称为纯逻辑计划；关系节点到 Dataset 的编译期映射已显式返回；Join→Project 后续切片沿 RDD 来源和真实片段边界增加编译期关联及字段校验，但仍不是通用属性/来源映射，更不代表已支持运行中逻辑物化叶子的替换。现有 OperatorContract 只声明元数和粗粒度计算域，single 布尔值也不是完整的输出分区/排序属性系统。

<a id="plan-layering-contract"></a>
#### 3.2.2 三层职责与交接契约

| 层次与所有者 | 必须表达 | 交接及校验 | 不拥有 |
|---|---|---|---|
| 关系语义：frontend adapter 产出自有绑定结果，master 消费并负责后续规则 | 来源逻辑身份/固定 Schema 与快照、关系节点、完整谓词、输出属性、类型/NULL、排序与 LIMIT 的语义边界；InnerJoin 只表示匹配语义 | frontend 负责自有表达式定型，master 入口再次核对来源；物理选择不得改变逻辑输出 Schema、行袋、NULL 或限定的顺序/截断 | Hash/Broadcast 选择、Exchange、源 Split、Task/Worker/Attempt 和物理文件 |
| 分布式物理规划：master | 选中实现、输入分布要求与可证明的输出属性、聚合状态和 partial/final、分区域及依赖；由现有 Dataset/RDD/Exchange 逐步承接，再生成 Stage/Task | 区分“要求什么”“选择了什么”“当前实际满足什么”；满足证明不足时保守生成原有交换，不将 Preserve 当作已按某键分区；校验输入覆盖和输出语义后生成片段 | PG 绑定/函数重解释、Worker 放置、选中 Attempt、可变输出位置或另一套调度器 |
| Task 局部片段：master 固定边界，Worker 适配、DuckDB 执行 | 类型化计算、局部输入端口与字段、输出 Schema/布局；TaskSpec 另绑定精确读取范围及运行身份 | LocalPlan 字段引用指向直接子节点的字段 ID，叶输入绑定本 Task 端口；Worker 校验并构造 DuckDB 原生对象，局部优化保持全局输入域和发布契约 | 全局重排、重新选择业务来源/快照、重做分布式策略、改变 Exchange 或选用有效 Attempt |

关系身份以“关系节点输出 + 字段 ID”定位，不以显示列名或 PG slot 作为跨层身份；当前表达式的 child ordinal + field ID 是引用坐标，不代表字段 ID 在整个查询中全局唯一。首个切片保留既有 Schema/表达式类型和显示列名唯一约束。物理展开/片段构造时用显式映射关联关系输出、Dataset/RDD 输出与片段端口/字段；重编号只改变局部坐标，不重新推导一套结果类型。一个关系节点可能展开为多个物理步骤，多个步骤也可能融合成同一 Task，映射必须允许这种关系，不能凭数字 ID 相等推断同一对象。

“职责已拆开、表示仍复用”指函数边界与存储类型是两回事。例如，同一个 Join 在关系层只表达两侧来源、完整条件及输出；物理决策选择两侧 Hash 或右侧广播；Task 片段则表达对本任务两个输入端口执行 Join。当前 optimize_bound_graph、select_relational_implementation 和片段构造分别承担这三项工作，但关系层 BoundOperatorGraph::operators 与 Task 片段都使用 LocalPlan/LocalPlanNode，BoundGraphView::node 也直接返回 LocalPlanNode。相同的 Input.input_port 在关系图关联固定逻辑来源，在片段关联任务输入端口。它们是不同计划对象，复用类型不表示把整个查询直接当成一个 Task，也不表示关系层已经绑定文件或 Attempt。主要风险是新增算子/校验时误把某一层的限制施加给另一层；仅更名或复制 AST 无法解决语义边界。

物理规划不必先新增独立 PhysicalPlan AST：当前 DatasetGraph 已承接已选分布要求，RDDGraph 承接分区计算与 Exchange，ExecutionPlan 承接 Stage/Task。先在这条链路内明确决策和构造的边界；长期按实证需要演进容器，不长期并存第二份拥有相同计划事实的权威。逻辑属性到未来物化结果的关联位置可以预留在映射契约中，本次不增加共享计算、缓存或物化 CTE。

<a id="plan-layering-slice"></a>
#### 3.2.3 最小改造方案：已有 Join 的单一纵向切片（实施起点）

以下为 `35efbac` 确认的最小起点；其后用户授权的长目标允许继续聚合、Sort/Limit、有界规则及主路径 AQE，实施状态见本节末尾与进展记录。最初切片范围为 BoundPlan **v4** 的 Input/Filter/Project/InnerJoin 子图，以单个内等值 Join、原有 Hash 分发和右广播为正向案例，保留完整多条件及残余谓词；已有聚合、Sort/Limit 路径作为回归边界，不同时迁移。以下名称是职责说明，不冻结新增类名或文件名。

1. **建立只读的关系语义访问边界。** 在现有 BoundOperatorGraph 上取得类型化节点/子结果、拓扑、输出引用及字段映射；复用现有表达式与 Schema 校验，区分公共来源约束和片段端口约束。可以先用借用现有存储的轻量视图/适配器，不复制一套 AST、不升级 v4 wire、不直接重写 PG core。节点访问工具先服务本切片的读取、映射与校验，不先建设通用规则引擎；真正出现改写调用者时再引入返回字段映射的替换工具。
2. **将分布选择从片段构造中提取。** master 的 Join 决策只接收关系谓词、两侧类型化输出、已有策略配置和当前可用属性，返回选中分布要求、分发键/输入映射及理由；不在决策函数里创建 LocalPlan/Stage、申请资源或读取可变物化结果。保持现有 Auto 保守 Hash、显式 Shuffle 和 BroadcastRight 行为；首批不增加成本模型、自动阈值、多键分发优化或 Exchange 消除。完整 Join 谓词与选出的单个分发等值键分开保留，不能用分发键替代其他条件。
3. **沿现有 Dataset/RDD 构造物理产物。** 用上述决策驱动 GraphBuilder 创建 DatasetInput 与局部 Join 计算，再交原 plan_rdds/compile_rdd_graph。Hash 方案要求两侧合法 Hash 依赖，右广播方案保持合法左侧分区覆盖、右侧完整广播；两者使用相同的关系输出契约和谓词。这里的 Hash 指分布式分发策略，不指定 DuckDB 必须采用哪一种局部 Join 算法。新增来源映射与校验先限 master 内部，不进入 Task/恢复 wire；不因提取函数而增加 Stage、修改任务/Attempt 身份机制或改变普通 resident 提交配置。

建议改动集中在 `plan` 的关系访问/验证职责、`master/planning/bound_plan.cpp` 与实际需要的 Join/helper；`protocol/local_plan`、Worker 和调度保持既有语义。若发现必须改变公共字段身份、协议、恢复格式、PG core 或先增加新算子才能闭环，须补源码/复现证据和最小替代方案后讨论，不能将该变化夹带进本切片。仅分文件、改类型名或给原函数增加包装不能作为分层完成证据；必须能独立检查“关系输入 → 分布决策 → 片段构造”三个边界及输出一致性。

起点方案当时保留 Sort/Limit 和聚合原 lowering 分支；长目标实施现已使这些节点共用 RelationalDecision，但聚合状态仍复用原有构造，不声称已有完整的聚合策略搜索或排序属性满足系统。AQE 继续复用现有运行权威，主路径受限合并/广播与尚未验证的组合分开记录。

<a id="plan-layering-validation"></a>
当前长目标实施已接入 BoundGraphView、独立 RelationalDecision 与既有 Dataset/RDD 构造；存储和 wire 暂不替换，现有 Join/聚合/Sort/Limit 共用这一边界。阶段聚焦、普通 PG 和原始 99 条证据见[长目标进展](../work-items/architecture-evolution.md)；不将其扩大为通用规则、完整属性推导或 AQE 全覆盖。

master 当前在物理选择前执行有界关系规则批次：恒等投影删除、相邻安全投影合并、安全投影上的过滤下推及安全投影列裁剪。另对单消费者的两层 InnerJoin 增加局部重关联：内层缺少等值键、外层存在连接到第三输入的等值条件时，只在两个新 Join 均有合法等值键且受影响表达式可安全移动时替换。中间只穿过直接字段投影，保留完整残余谓词、字段来源及原外层输出 Schema；其余输入子树内部不重排。每次改写校验自有关系图，固定来源和结果 Schema；规则不得跨越 LIMIT 或改变可能失败表达式的求值边界。共享生产者、保守类型不一致及缺少证明的节点保持原图。规则记录与仍成立的恒等别名用于规划诊断，不是运行时物化身份。具体源码、参考与验证见长目标进展；当前不含通用逻辑优化器、多表排列搜索或成本模型。固定前缀 SUBSTRING 的安全证明局限于重关联规则，不取消公共函数或 Worker 的验收标记；动态/负长度、可失败表达式、共享生产者及全局边界保持原图。

<a id="planning-boundary-next"></a>
#### 当前缺口与最小演进方案（2026-10-25）

| 缺口及源码证据 | 影响 | 最小兼容方向 |
|---|---|---|
| BoundOperatorGraph::operators 存储 LocalPlan；BoundGraphView 暴露 LocalPlanNode；bound_graph.cpp 复用 validate_local_plan | 关系来源与任务端口的语义依赖调用位置区分，新算子容易被局部校验约束 | 保留共享表达式/Schema/存储及 v4 wire，先明确关系与任务两个入口的校验不变量；有实际新增语义冲突再决定是否拆容器 |
| 原先 build_bound_dataset 的 v4 分支只返回 .graph；新切片让正常 lower_bound_plan 经 compile_bound_graph 保留并校验 bindings 与实际片段边界 | 编译期边界已接通，原 build_bound_dataset/build_bound_rdds 兼容接口仍仅返回原产物；跨运行时修订/恢复的对应仍缺失 | 保留 master 编译证据返回接口，普通执行完成校验后只返回既有 ExecutionPlan；后续 AQE 关联须单独定范围 |
| RelationalProperties 只有 Unknown/Single/单键 Hash 与有限 ordering；Join Auto 保守 Hash，其他环节有独立属性表示 | 无通用属性满足、排序传播或 Exchange 消除证明，容易重复交换；当前保守行为不等于错误 | 映射稳定后再选一种已有输入要求补满足证明；证明不足继续原交换，不同时引入成本模型/多键策略搜索 |
| AQE 有受限合并/广播/倾斜及恢复证明，缺少一般关系输出到已物化子图的对应 | 不能据此宣称任意剩余图再优化 | 延续现有 OutputTracker 与决策恢复；一般关联依赖前述映射，后续单独定范围；共享计算与物化 CTE 继续暂缓 |

**首选切片的交付边界（经下节 Spark 源码对照收窄）：** 先沿用已有存储，为 master 编译期补齐“物理计算来源于哪个关系节点”的关联和边界输出字段映射。通过已有 Join→Project 的 Hash/右广播案例，验证 Dataset/RDD 及实际 Stage 输出切点的对应；不建设覆盖全部 Task 内部表达式的通用血缘系统。复用现有 RDD.dataset_id 和 StagePlanner 的物化切点，不以数字 ID 相等代替语义证明。暂不改变公共 build_bound_dataset 返回契约、BoundPlan/Task wire、持久恢复格式或有效 Attempt 权威；具体内部承载位置实施前核对。完整/部分逻辑子树、片段融合、任务专属片段必须能明确区分；无法证明时标记不支持后续替换。若必须改变核心契约，先记录具体断点、影响和最小替代方案再讨论。
本节保存方案边界；Join→Project 后续切片已接入编译期实现，验证状态见后述实施说明及进展记录。原有 27/99 和完整回归属于 Q19 制品，不能自动作为该映射切片验收。

#### 3.2.4 实施验收与本次验证状态

以下列出验收要求；各阶段的已执行证据与未覆盖组合以进展记录为准，不能由要求本身推断已经通过：

- `pg_adapter` / `bound_plan`：同一 v4 关系图及输出契约能被两个物理方案读取，选择前后关系输入不变；子节点字段坐标、重名来源、类型/NULL、完整谓词、非法引用和来源快照校验保持。Schema 相等之外还需核对输出表达式的来源映射，避免等类型列被交换。
- `dataset` / `typed_execution`：同一 v4 图经独立决策进入 Hash 与 BroadcastRight；核对所选分布要求、分区覆盖、Exchange 与实际 Stage/Task 片段，不只检查 strategy_reason。用重复键、NULL 键、多等值条件、残余过滤和空侧数据验证精确行袋相等，并确保图结构断言确实区分两种策略。已有 typed_execution 中 v3 LogicalPlan 的策略对比和手工 RDD fixture 是可复用资产，不能直接作为这个 v4 新边界的完成证据。
- `pg_resident` 及相关真实网络/恢复场景：普通 PG 主路径默认策略、Describe、参数、内层排序/LIMIT 不回退；Hash/广播实际执行和必要失败恢复沿既有接口验证。无需为了切换策略给正常 PG 增加用户开关。依 [测试选择规则](../testing.md) 对最终代码选择一次完整影响范围验收；公共语义或影响无法限定时完整回归。原始 99 SQL/类型保持，TPC-DS 用于回归，不要求凭架构提取新增通过数。

`35efbac` 设计阶段只核对源码调用链并更新文档，未运行构建、引擎测试或新的原始 99 条，未改变运行/测试/依赖/协议文件。此前 `9a027ec` 的 68/68、26/99 属于此前制品，不能作为尚未实施的分层验收。新授权长目标包含有界逻辑优化、物理规划与主路径受限 AQE，实际实施和验证见进展；共享计算、物化 CTE、关联子查询和新增 SQL 算子仍不在当前实施主线，现有共享 Exchange、物化输出跟踪和恢复机制保留。

### 3.3 两段 adapter 的目标边界

**PG → C++ 关系计划：** PG C 层解析 Query/Plan/Expr 和作用域，导出不含 PG 指针的描述；C++ adapter 绑定自有属性、类型化表达式和子图引用。CTE 引用应解析为子图依赖，SubPlan/InitPlan/PARAM_EXEC 应先分类为子计划结果或关联引用，不能直接复制为后端变量。每个查询层的排序/LIMIT、类型、可空性、基数和求值时机必须保留。长期优先从已分析 Query 提取关系语义；现有 Portal/PlannedStmt 接管与物理节点适配可分步迁移，不要求先修改 PG core。PG 的 HashJoin/MergeJoin 或实现 Sort 不能直接决定 C++ 的全局算法/顺序。

**C++ 分布式物理片段 → DuckDB：** master 固定输入范围、表达式/聚合语义、分布要求和输出契约，Worker 本地构造 DuckDB 原生对象，交 DuckDB 做局部优化和物理执行。对象、连接和函数指针不进入跨进程计划；读取、Hash/比较规则、partial/final 状态、批次生命周期、取消、内存/spill 及输出验收均需明确。两边都是 C++，reader/writer 对齐只是接口的一部分；片段边界及验收要求沿用第 9.3 节。

非递归 CTE/普通 FROM 子查询在已有算子范围内主要补转换；Semi/Anti、NULL-aware 判断、标量单行基数等需有公共语义能力。安全内联须按词法作用域复制引用并保留输出属性/类型；非易变 SELECT 在默认单引用或显式 NOT MATERIALIZED 时可内联，多引用默认物化与显式 MATERIALIZED 保留为独立契约。多引用子图不自动保证一次求值，显式物化/优化屏障需单独契约；一般 Apply/递归工作表不能直接塞入当前无环图。新的契约通过讨论后逐项完善，不能将这些目标记作当前已支持。

<a id="spark-planning-source-review"></a>
#### 3.2.5 Spark v4.0.1 源码对照与迁移顺序（2026-10-25）

**参考基线及证据范围：** 沿用本设计已经固定的 Spark v4.0.1；tag 指向 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本次读取下列 11 个源文件，并将 tag 内容与该 commit 原文逐文件 SHA256 比较一致；本地临时副本与摘要在 `/tmp/cspark-spark-v4.0.1-review/`，不作为持久交付依赖。下列链接固定到 commit，结论来自源码核对，没有运行 Spark 或新增 cspark 引擎验证。迁移遵循原职责、数据结构和控制流程，适配 PG 与 DuckDB，不能用概念相似的自创框架替代。

| 问题 | Spark 固定源码机制 | cspark 对应、缺口及迁移方向 |
|---|---|---|
| 逻辑/物理是否必须共用节点类型 | [LogicalPlan.scala][sp-logical] L37 与 [SparkPlan.scala][sp-physical] L65 分别继承 QueryPlan 的不同类型参数；共享表达式/遍历基础，不共用同一具体节点类型。[QueryExecution.scala][sp-execution] L195—248 分别保存优化逻辑计划、初始物理计划、执行准备后的计划 | 当前 BoundOperatorGraph 与 Task 片段共用 LocalPlan 是阶段性差距。先落实两个入口语义和不可越界约束；后续实际算子需求需要独立逻辑节点时再演进现有容器，不因 Spark 有两个类型就立刻复制全部 AST，也不将永远共用具体节点作为目标 |
| 字段身份与重写 | [namedExpressions.scala][sp-attributes] L35—62、L149—197、L276—285 使用 ExprId；Alias 的输出携带自身身份，名称不是身份。[QueryPlan.scala][sp-query] L318—389 的 transformUpWithNewOutput 合成旧/新输出映射，只向父节点传播仍有效的输出引用；L395 起 rewriteAttrs 更新引用 | 当前坐标是节点/子输入 + 字段 ID；不直接照搬 JVM UUID 或在本轮改公共字段 ID。先以查询内作用域坐标保持身份，规则保留明确旧/新输出对应；identity_aliases 只代表已有受限恒等别名，不能充当所有表达式的来源映射 |
| 逻辑身份与局部位置 | [BoundAttribute.scala][sp-bind] L70—95 按输入属性 ExprId 查找 ordinal，构造 BoundReference | 逻辑字段身份与 Task 端口/局部坐标应在降低时显式绑定。cspark 复用公共表达式，Worker 再构造 DuckDB 原生对象；无需复制 Spark InternalRow/UnsafeRow 或代码生成执行器 |
| 物理节点如何关联逻辑来源 | [SparkStrategies.scala][sp-strategies] L69—79 给策略产物 setLogicalLink；SparkPlan.scala L112—135 区分直接/继承关联，传播时停在已有直接关联的子树 | RelationalBinding 已有关系→Dataset 对应，但正常 build_bound_dataset 仅取 .graph。RDD.dataset_id 已保留 Dataset 来源，StagePlanner 内部也知道物化根；应沿这些现有边界保留来源关联，区分直接产物、继承来源和多节点融合，不能只为 Stage 放一个未经证明的逻辑 ID |
| 分布要求与实际属性 | [EnsureRequirements.scala][sp-requirements] L59—84 先检验 child.outputPartitioning.satisfies(distribution)，缺失时插入广播或 Shuffle；L221 起单独核对排序。多子输入还需核对共同分区兼容性 | 已有 RelationalInputRequirement/Properties，但有限单键属性不足以证明一般满足关系。后续按 Spark 的“要求—输出属性—满足/兼容—补 Exchange/Sort”顺序迁移；不能仅凭 Hash 名称相同或分区数相同就删交换 |
| AQE 如何关联已完成计算 | [QueryStageExec.scala][sp-stage] L43—110 包装物理子图，materialize 并在完成后提供运行时统计；[LogicalQueryStage.scala][sp-logical-stage] L28—79 包装逻辑节点及对应物理片段，输出仍来自逻辑节点，统计来自物理 Stage。[AdaptiveSparkPlanExec.scala][sp-adaptive] L718—790 通过 logicalLink 替换对应逻辑子树，L793—820 重新优化和物理规划 | 当前 AQE 主要改既有 ExecutionPlan 的分区/消费布局，尚无通用逻辑物化叶子。未来迁移这一桥接机制时，引用必须绑定现有 OutputTracker 的有效 generation/Attempt 和恢复证明；不另设物化权威、不顺带实现共享 CTE |

Spark 的 AQE QueryStageExec 是 SQL 物理子图包装，不等于 scheduler.Stage，也不等于 cspark 的 PlanStage；不能逐类按名字硬配。尤其一个逻辑聚合可能展开为 FinalAgg→Exchange→PartialAgg，LogicalQueryStage 实际可包装 FinalAgg→QueryStage，而非直接宣称某个 Stage 已产生完整逻辑聚合结果。Spark 源码也明确注明此类统计可能不精确。因此，cspark 必须区分“完整逻辑结果”“中间状态/部分片段”，类型相同也不能替换。

**对前节方案的修正：** 优先迁移的是稳定输出身份、改写映射和 logicalLink 式物理来源关联，不是先建设一张覆盖全部 RDD/Stage/Task 的通用字段血缘表。后者不是这组 Spark 源码中支撑 AQE 的主要桥接方式。现有映射缺口成立，但应把关联放在真实转换/输出边界，复用已保留的 dataset_id、物化根和现有运行权威。

**迁移顺序（首批实现状态见下文，其余待实施）：**

1. 在现有 BoundGraphView/规则及物理构造入口核对输出身份不变量，明确关系来源与 Task 端口的不同校验；保留现有表达式/Schema。
2. 以已有 Join→Project 做完整纵向切片，保留关系节点到物理产物的来源关联、输出字段映射及真实物化切点。先覆盖 Hash/右广播、别名/裁剪/重排、等类型不同来源、NULL 和片段融合；对任务专属 LocalPlan 不作模板一致假设。仅 master 编译期附带信息，不新增公共 wire 或恢复身份；不增加新 SQL 算子、成本模型或第二套计划/调度。
3. 再分别选择一种属性满足证明和一种完整物化结果关联补齐；聚合 partial/final 必须单独证明状态与结果的区别。AQE 通用逻辑重规划涉及持久关系身份/恢复契约时先提交证据和方案讨论，共享计算继续暂缓。

验收应同时检查结构关联和实际结果；原始 TPC-DS SQL/来源类型保持，现有 27/99 仅作为旧制品回归基线。源码对照不能替代未来实现后的聚焦测试、范围回归和原始 99 条验收。

**Join→Project 首批实现（基线 e16e308）：** [relational_planning.hpp](../../include/cspark/master/relational_planning.hpp) 的 RelationalBinding 记录输出 Schema、字段坐标及直接列输出的输入身份；计算表达式只有结果字段映射，不伪称输入恒等别名。compile_bound_graph 沿用 plan_bound_graph→plan_rdds，读取 RDD.dataset_id；[compute_graph.cpp](../../src/master/planning/compute_graph.cpp) 的同一个 StagePlanner 在 collect/leaf 时记录 RDD→实际局部节点边界，过滤未进入最终计划的临时 Stage，并分别保留每个 Task 的坐标。模板复用与任务覆盖使用真实片段，Narrow 合并可以有多个副本及 UnionAll 边界。

[relational.cpp](../../src/master/planning/relational.cpp) 组合这些关联并核对 Schema、端口、字段身份以及 Join/Project 的直接子输入引用；同类型相反来源不能仅靠 Schema 相同通过。未对应逻辑绑定的聚合状态等物理中间结果不标逻辑节点。每项关联只代表某个 Task 内的局部值或输入，不能推断整个逻辑关系已物化。正常 lower_bound_plan 的 v4 分支先编译/校验再返回原 ExecutionPlan；需要编译诊断的 master 调用者可保留 RelationalCompilation，普通入口在返回后不持久保留该附带信息。因此本切片没有接入运行时 AQE 重规划、generation/Attempt 绑定或跨恢复逻辑身份，也没有改变公共 wire、PG/Worker、计划编码和调度权威。逻辑/物理仍复用 LocalPlan 存储，后续独立类型演进继续按实际需求处理。当前实现与最终验证统一见[本轮记录](../work-items/architecture-evolution.md#join-project-links)。


[sp-logical]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/LogicalPlan.scala
[sp-physical]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala
[sp-execution]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala
[sp-attributes]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/namedExpressions.scala
[sp-query]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/QueryPlan.scala
[sp-bind]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/BoundAttribute.scala
[sp-strategies]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala
[sp-requirements]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala
[sp-stage]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/QueryStageExec.scala
[sp-logical-stage]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/LogicalQueryStage.scala
[sp-adaptive]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/AdaptiveSparkPlanExec.scala

<a id="distribution-ordering-slice"></a>
#### 3.2.6 分布/排序满足与 Exchange：源码核对及最小方案（基线 867c787，仅设计）

继续采用 Spark v4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本次读取下列固定源码及现有 cspark 实现，未修改运行时代码、构建、协议或测试，未运行新的引擎/TPC-DS 验收。临时原文与 7 项摘要在 `/tmp/cspark-spark-v4.0.1-review/properties-manifest.json`；固定链接是可重查依据。本方案不改变 PG 规划→adapter 翻译→cspark 独立规划的职责，共享计算继续暂缓。

**Spark 的处理顺序：**

1. [partitioning.scala][sp-partitioning] 的 Distribution 表达父算子要求，Partitioning 表达子算子保证；satisfies 先检查规定分区数，再检查分布语义。SinglePartition 不满足 BroadcastDistribution；一般 Hash 聚集满足与两个 Join 输入共同分区兼容是两项检查。
2. [EnsureRequirements.scala][sp-requirements] 的 ensureDistributionAndOrdering 先满足单侧分布，缺失时补 BroadcastExchangeExec/ShuffleExchangeExec；随后用 ShuffleSpec 检查多侧分区数、键在各自连接条件中的对应位置及布局兼容，必要时调整交换。不能只看“两边都是 Hash”或“两边分区数相同”。
3. 交换之后再检查排序。[SortOrder.scala][sp-sort-order] 的 orderingSatisfies 按前缀匹配，逐键检查表达式语义、方向和 NULL 顺序。例如 `[a ASC NULLS LAST,b DESC]` 满足 `[a ASC NULLS LAST]`，反向不成立。这里的局部分区有序，不自动等于全局 ORDER BY。
4. 三种机制分开：满足输入要求后不必插入新 Exchange；EnsureRequirements.apply 还在限定 shuffleOrigin 下消除等价显式重分区；[ReuseExchangeAndSubquery.scala][sp-exchange-reuse] 用 canonicalized 识别重复计算并关联 ReusedExchangeExec。这不是一个通用“删所有 Exchange”的规则。cspark 已有同一 RDD/同布局 Exchange 复用，但不因此实现任意等价子图共享或物化 CTE。
5. 属性传递依赖实际执行算子。[basicPhysicalOperators.scala][sp-basic-operators] 的 Project/Filter 和 [HashJoin.scala][sp-hash-join]、[ShuffledHashJoinExec.scala][sp-shuffled-hash] 有各自声明；不能把 Spark 自身执行器的保序结论直接赋给 DuckDB 执行的所有 cspark 算子。

**现有实现及最关键缺口：**

| 位置 | 已有事实 | 下一步要补什么 |
|---|---|---|
| `RelationalInputRequirement` / `RelationalProperties`；relational.cpp | 输入值直接使用 Preserve/Hash/Gather/Broadcast，输出只有 Unknown/Single/单键 Hash 和有限 ordering；Sort/Limit 只在输入非 Single 时请求 Gather，Join 输出保守 Unknown | 区分父输入要求、当前可证明属性与选中动作；关系阶段的 Hash/Single 声明不能代替实际 RDD 域/布局证据 |
| `master/planning/rdd.cpp::plan_rdds` | Hash 要求总是生成或复用 RDDExchange；Preserve 生成 Narrow，可能合并父分区；相同 rdd/kind/buckets/key_field 才共享 Exchange | 在实际分区域已经确定的位置检查要求是否满足，满足才选 Narrow，否则维持原 HashExchange；不能在较早关系层直接用 Preserve 冒充已满足 |
| `plan/dataset_graph.cpp::validate_rdd_graph` | 已有 origins / dataset_layout / input_layout / origin_layout，能沿 Filter/Sort/Limit、直接投影、Join 和 Narrow 映射追踪键布局；检查 Join 两侧桶数和分区→桶集合相同 | 这是已有公共正确性资产，不是只支持直接 Hash 边的校验。优先复用/提取其中纯布局推导辅助函数，供 master 规划选择与最终校验共用，避免两套相似但不一致的证明 |
| `executor/output_writer.cpp` | 当前 Hash 路由使用 pinned DuckDB VectorOperations::Hash 后对桶数取模 | 迁移 Spark 的满足/兼容机制，保持 cspark 原路由与类型语义；不把 Spark 的 Murmur3 算法作为已建立的 cspark 布局，更不按来源统计/文件数猜测外部数据已分桶 |
| `compute_graph.cpp::StagePlanner`、`executor/native_plan.cpp` | Narrow 可以融合/复制局部计算，多父分区可出现 UnionAll；原生 Union 路径明确按行袋处理，没有隐式插入顺序保证 | Exchange、文件读回、Narrow 多父合并和 UnionAll 后保守清除排序证据。单分区只证明数据共址；当前首批不据此删 SQL Sort |
| `master/planning/dataset.cpp`、`plan/typed_execution.cpp` | 部分广播/倾斜 AQE 候选要求单个 Join 等形状，多 Join 或含聚合缺少证明时拒绝 | 消除 Exchange 可能融合两个 Join，减少原 AQE 候选机会。必须显式验收保守回退，不为使测试通过而扩大 AQE 规则；需要保留原机会时保留原 Exchange |

**建议最小完整切片：同一单键布局的 Hash 输入满足判断，排序先建立明确规则而不删 Sort。**

- 范围只取现有 InnerJoin→直接 Project/Filter→InnerJoin，第二个 Join 复用第一步已按同一连接键建立的布局；固定来源、完整谓词、类型/NULL、输出字段身份不变。首批不做多键/表达式等价、聚合状态重分区、外部 bucket 推断、Range 分区、Broadcast 策略搜索或 AQE 扩展。
- 在 master 内形成“要求→实际属性→满足/不满足/未知→动作与理由”的可检查交接。排序要求与实际 ordering 独立，比较必须先经现有字段映射重绑定到同一输入输出域，再按前缀/方向/NULL/C collation 检查；不以相同列名、相同字段数字或共享 Expression 指针当作语义相等。
- 满足判断落在 RDD 规划处：借用已有键来源/布局推导，首批严格限定同一现有 Hash 路由、精确完整类型、请求桶数相同、分区域相同且每个子分区恰覆盖对应单桶，Narrow 一对一不重编号、不合并/拆桶。两侧必须按当前 Join 键对应位置共同兼容；一侧满足而另一侧不满足时，后一侧按同一请求桶数生成原 HashExchange。未知、键被计算/裁剪、域改变或映射证明不足一律保留原交换。Single→Hash 的特例与已有桶合并暂不优化。
- 复用上轮逻辑来源/输出映射重绑定投影别名；实际布局保证仍由物理依赖/输出推出，不由诊断标签授权。辅助函数可以沿现有 plan/master 边界提取，但不改现有 Dataset/RDD 公共数据结构或 Task wire、公共校验含义、恢复格式、有效 Attempt/generation 或调度所有权，不新增第二个计划权威。
- 同步定义排序满足的纯比较及未知回退：保留现有全局 Gather→Sort/Limit，保留所有 SQL Sort；局部有序和全局有序必须分开。直接 Project/Filter 只有在实际执行路径保序得到证明后才传递 ordering，不能先复制 Spark 声明；跨文件/Exchange/UnionAll 首批无保序证明。真正消除 Sort 另选后续切片，并先核对 pinned DuckDB 的局部优化/输出路径。

**预期结构案例（方案推演，未实施/未执行）：** `Join(A,B on k) → Project(k 的直接别名) → Join(C on 同一 k)`。当前两层 Join 分别请求两侧 Hash，预期产生四份 Hash Exchange；若上游输出键未改变且布局精确满足，第二层左侧可用 Narrow，预期降为三份。对 C 仍保留必要的交换。此数只作特定 fixture 的验收目标，不是原始 TPC-DS 或性能收益结论；实际 Stage 数、融合和任务覆盖以生成图为准。

**必须先讲清的影响：** 少一个 Exchange 通常改变 Stage 切点，可能让一个片段含两个 Join；现有 AQE 单 Join 限制仍生效。这不改变结果/恢复契约，但可能减少该形状的受限 AQE 机会。实施时应比较原图和候选图、保留决策理由；若切片要求保留原 AQE 能力，则对此形状保留 Exchange，而不是暗中拓宽广播/倾斜证明。持久身份、公共属性协议或重新划分物化/恢复边界若确有必要，先补证讨论。

**未来验收要求：** 先扩展 dataset/bound_plan/typed_execution 的正反例，检查已满足、未知、不同键/桶数/域、计算键/裁剪、相同类型不同来源、Narrow 合并与双侧兼容；排序覆盖空要求、前缀、键顺序、方向/NULL 差异及边界清除。正例必须证明 Exchange 减少和真实 Worker 行袋/最终排序/LIMIT 正确，不能只检查 reason。校验器必须继续拒绝不兼容布局。实际多 Join Stage 的 AQE 保守拒绝及普通执行/恢复也要覆盖。最终依据实际改动按 docs/testing.md 选择一次范围回归，并跑原始 99 条对照现有 27/99；本次只做设计，不产生这些验收结果。

[sp-partitioning]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/physical/partitioning.scala
[sp-sort-order]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/SortOrder.scala
[sp-exchange-reuse]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/reuse/ReuseExchangeAndSubquery.scala
[sp-basic-operators]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/basicPhysicalOperators.scala
[sp-hash-join]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala
[sp-shuffled-hash]: https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala

### 已知 SQL 能力的分批补齐与公共语义门槛

2026-10-25 已授权把原始 TPC-DS 暴露的已知能力作为持续补齐目标；“全部”表示能力清单，不表示跳过语义/版本验证或承诺当前 99/99。PG 继续自行规划，adapter 转自有关系语义，master 决定分布与 AQE，DuckDB 计算 Task。共享CTE采用确定性多引用内联与显式MATERIALIZED共享根两种路径，见[两步契约](#cte-two-step-authorized)及[SQL贯通证据](../work-items/architecture-evolution.md#cte-materialized-sql)；一般自动公共子计划复用仍未完成。每批以能力—固定源码—C++ 契约—测试对应收口，不为每种 PG 物理节点创建同名运行时算子。

普通 SELECT DISTINCT 可按 Spark `ReplaceDistinctWithAggregate` 的机制表达为输出字段上的分组，UNION DISTINCT 为位置/类型对齐的 UnionAll 加分组。去重必须在完整等价类内进行，NULL 属同组，不能让 PG 携带的非语义 resjunk 扩大去重键；不能继承 PG Unique 的输入排序作为输出承诺。复用现有 Hash/Gather、Aggregate、字段映射及输出发布契约，不新增 scheduler 或另一套计划。当前代码及验证见[持续补齐记录](../work-items/architecture-evolution.md#operator-completion)。

聚合分布首先保证完整计算域，再选择状态分解。参照 Spark v4.0.1 [AggUtils](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala) 的 Complete/Partial/Final 区别与 [CentralMomentAgg](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/CentralMomentAgg.scala) 的中心矩合并，STDDEV_SAMP 不能对分区标准差再次求标准差，COUNT DISTINCT 不能把局部去重计数相加。普通聚合模式及相应版本化属于已授权能力补齐，不因涉及公共类型而停工。

历史切片（LocalPlan v3，后续能力以[当前矩阵](../development/sql-capabilities.md)为准）：增加 StddevSamp 和 COUNT(expression) 的 distinct 标志；v1/v2 旧含义与编码保留。master 仅对当前具有正确标量合并状态的聚合使用 partial/merge；含任一新聚合的整个节点使用 Complete，普通 SUM/COUNT 与 AVG 展开状态也在同一完整域内计算。直接分组字段按首键 Hash，复杂分组或全局聚合 Gather；多键可用首键共置保证完整组，不假定分区局部去重已全局唯一。Worker 使用 DuckDB v1.4.3 原生聚合绑定，STDDEV_SAMP 输入转 DOUBLE、返回可空 DOUBLE，COUNT DISTINCT 保留参数原类型、返回非空 BIGINT。任务出口显式投影保持字段身份、顺序和宽度，允许 DuckDB 优化内部聚合而不改变公共 Schema。

目标中的多阶段中心矩状态合并与分阶段 distinct 去重尚未迁移；当前 Complete 可能增加网络与单任务负担。该v3切片没有新增通用优化器、AQE规则或物化共享计算；恢复仍使用原计划/有效Attempt。具体源代码、差异、验证与剩余限制见[完整组聚合切片](../work-items/architecture-evolution.md#complete-aggregates)。外连接、子查询、窗口等继续按固定开源机制分批实现，只有证实架构冲突才提交证据和最小替代方案。

### 无谓词与非等值内连接

参照 Spark v4.0.1 [JoinSelection](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala) 和 [BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala)，InnerLike 的无等值键连接要求完整 build 输入与不重不漏的 streamed 行袋；没有条件时保留全部行对，NULL 不自动排除。外连接的未匹配行及可空性扩宽是另一项语义，不能从本能力推导。

当前 LocalPlan v4 追加 NestedLoopJoin，两个输入、可选布尔谓词及显式输出字段映射。PG 无谓词 NestLoop 经 adapter 转此自有语义；已有非等值 InnerJoin 先经过原有安全重关联规则，仍无等值键时由 master 选择右 Broadcast Nested Loop，并只在物理片段改用新 kind。等值 Join 的原 Hash/右广播契约不变；本批不扩重关联规则、通用成本模型、BuildLeft 或分区对 CartesianProduct 实现。

master 保留左侧计算域，右侧使用现有完整 Broadcast/Exchange；RDD 和持久 ExecutionPlan 均校验右输入完整广播与左侧存在非广播的行归属，沿用父分区覆盖与唯一消费校验。Worker 创建 DuckDB 原生 CrossProduct 或带谓词的内连接及出口投影。重复行按乘法保留，任一输入为空得空关系；全局聚合的空输入结果仍为一行，COUNT=0/AVG=NULL，不等同空关系。各层排序/LIMIT 按原位置执行，不从 Nested Loop 推断全局排序。

v4 同时追加 Average 聚合：当前 adapter 将 DECIMAL AVG 直接绑定原生聚合，在完整组内计算并保留现有可空 DOUBLE 输出，修复 SUM/COUNT 展开与 DuckDB AVG 最终浮点换算顺序不同造成的末位差异。其他数值 AVG 保留现有展开；未来状态合并不能把最终平均值相加。此输出类型与 Spark Decimal AVG 不完全相同，仍属已记录的 cspark 类型边界。旧 v1–v3 的含义和编码保留，无新调度/结果权威，共享计算继续暂缓。源码、失败和实际验收见[本批记录](../work-items/architecture-evolution.md#nested-loop-slice)。

### 外连接、Anti 与按天日期运算

按固定 Spark [HashJoin](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/HashJoin.scala)、[BroadcastNestedLoopJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastNestedLoopJoinExec.scala) 和 [ShuffledHashJoinExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/ShuffledHashJoinExec.scala) 的保留侧与未匹配行机制，外连接必须在完整匹配域确认无匹配后才补 NULL。LEFT 只扩宽右侧输出可空性，RIGHT 扩宽左侧，FULL 扩宽两侧；ON 使用原输入值判断，WHERE 在补 NULL 后过滤，不能合并成一个匹配谓词。Anti 只输出保留侧的无匹配行，普通 NULL 键不相等，不将普通 Anti 当作 NULL-aware NOT IN。

当前 LocalPlan v5 追加 LeftJoin/RightJoin/FullJoin/LeftAntiJoin/RightAntiJoin，沿用已有图和编码字段。adapter 将 PG 匹配条件、连接后过滤及投影分开，保留可空侧的常量子槽，不把未匹配行的常量列错误折成非 NULL。master 初版对 LEFT/左 Anti 保留左域、完整右 Broadcast；RIGHT/FULL/右 Anti 双侧 Gather、单任务完成匹配。它遵循完整域与未匹配行唯一归属要求，但尚未迁移 Spark 的分区 Hash 外连接/择边及相关 AQE。Worker 用 DuckDB 原生连接，局部 RIGHT_ANTI 交换原生子树归一化为左 Anti，以避开固定后端不支持的非等值局部路径，公共字段/匹配条件不换身份。

来源关联不等于值域/分布不变。补 NULL 一侧不能继续继承原输入键的 Hash 布局证明；RDD、持久 ExecutionPlan 和 Task 继续复核 Broadcast/Gather 完整覆盖与保留侧归属。新形状在缺少证明时不参与现有 InnerJoin 重关联、Hash AQE 或任务合并。PG IncrementalSort 仅导出排序属性，仍由现有全局 Sort/Limit 实现语义；不引入 PG 执行算子。

Q72 的 DATE±INTEGER 天数采用 [Spark DateAdd/DateSub](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala) 的类型与 NULL 传播边界，复用现有 Add/Subtract 表示，v5 明确接纳，DuckDB 任务内计算；不扩 timestamp、interval 或 DATE-DATE。无来源 PG Result 仍拒绝：原 LocalPlan/Task 输入非空契约及 RDD 无父分区域须由未来字面量/空关系切片明确扩展，不借假来源绕过。实现、原始 SQL 和实际验证见[本批记录](../work-items/architecture-evolution.md#outer-join-slice)。

<a id="set-operations-slice"></a>
### INTERSECT / EXCEPT 的关系与完整域

固定 Spark v4.0.1 [Optimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) 的 ReplaceIntersectWithSemiJoin / ReplaceExceptWithAntiJoin 对 DISTINCT 使用全列 NULL-safe 比较与去重；RewriteIntersectAll / RewriteExceptAll 明确计算行袋的 min(left,right) / max(left-right,0)，不能复用 DISTINCT 改写。cspark 关系层保留 Intersect/IntersectAll/Except/ExceptAll 四种自有语义，字段按位置和共同类型对齐，NULL 在集合比较中相等；不把 PG 的标记列或 Hash/Sort 算法当作公共契约。

当前 LocalPlan v6 追加这四个二输入节点，旧版本/枚举含义不变。master 先双 Gather、单任务完成完整行域，RDD 与持久 ExecutionPlan 同时拒绝不完整 Narrow/Shuffle 输入或多任务全局计算；暂不推导 Hash 满足或扩展 AQE。Worker 使用固定 DuckDB v1.4.3 [plan_set_operation.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_plan/plan_set_operation.cpp) 的原生集合节点：DISTINCT 为 NULL-safe Semi/Anti 加去重，ALL 的重复配对由任务内原生后端处理。没有在 C++ 重建 Spark 的本地 ReplicateRows，也没有因此开放 SQL 窗口或表达式子查询。

PG 17.4 的 SetOp 为带来源标记的 Append，可选择 Hash/Sort 并交换 INTERSECT 分支；adapter 校验两侧标记、恢复语义左右和输出位置，移除集合比较域中的标记，保留父节点所需的隐藏槽占位。分析期比较元数据随公共类型更新，分支 LIMIT 内部先执行，再统一类型；外层排序/LIMIT 重新建立，SetOp 本身不承诺顺序。零输入、物化 CTE 和共享计算仍暂缓。能力与验证见[本批交付](../work-items/architecture-evolution.md#set-operations-slice)。

<a id="whole-partition-window"></a>
### 整分区聚合窗口

按固定 Spark v4.0.1 [WindowExecBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) 与 [WindowEvaluatorFactoryBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactoryBase.scala)，窗口保留子节点行并追加结果；完整 frame 的聚合值按逻辑分区重复输出，而不是收缩为 GROUP BY 行。无分区键需要 AllTuples，有键需要同分区聚集，局部排序和 frame 算法由任务内后端承担。

当前 LocalPlan v7 追加单输入 WindowAggregate，expressions 仅为分区键，aggregates 为 SUM/COUNT/COUNT(*)/MIN/MAX，Schema 前缀严格等于完整 child Schema，其后依次追加结果字段。公共节点明确表示无 ORDER BY、整分区 frame；不借空 sort_keys 表示任意 frame。NULL 分区键归为同组，重复输入逐行保留；空输入不产生窗口行，COUNT 结果非空 BIGINT，其余按现有聚合类型/NULL 规则。原字段身份沿关系绑定与 RDD 来源证明保留，分区表达式不能被当作输出投影，新增值也不能继承任意源字段分布。

PG adapter 校验分析期和计划期 frame，接受无排序的默认 RANGE 以及显式整分区 frame；ROWS 到 CURRENT ROW 不等价于整分区，明确拒绝。PG WindowAgg 的 winref 仅在私有 ABI 中完成所属窗口和结果映射；重复使用同一结果不重复添加窗口状态，后续 Project 使用追加字段。嵌套窗口与原聚合输出的类型由 converter 统一推导，PG 内建函数签名随参数 OID 变化重解；Describe/Portal 保持共同结果 Schema。

master 初版对有键和无键都 Gather 到单任务，RDD/保存计划校验完整读取与单一结果域，尚未实现按键分布窗口或对应 AQE。Worker 以固定 DuckDB v1.4.3 的 LogicalWindow/BoundWindowExpression、UNBOUNDED PRECEDING–UNBOUNDED FOLLOWING 创建原生窗口，复用普通聚合绑定与公共结果校验；不生成业务 SQL，不复制 Spark 本地 frame 执行器。窗口自身不继承 PG 实现排序，最终及内层 ORDER BY/LIMIT 按原属性链建立。其他排名函数、聚合 ORDER BY frame、滑动边界、EXCLUDE、窗口 FILTER/DISTINCT/STDDEV 仍未开放，AVG 由下述 v8 增量接通，共享计算和物化 CTE 继续暂缓。实际验证见[本批记录](../work-items/architecture-evolution.md#whole-partition-window)。

<a id="window-average"></a>
### 整分区窗口 AVG 与数值 ABS

LocalPlan v8 在现有 WindowAggregate 中接纳 Average，不新增窗口或调度体系，v7 仍拒绝窗口 AVG。沿固定 Spark [Average](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala) 的非 NULL 计数、可空均值和整分区窗口机制；本项目保持既有可空 DOUBLE 输出，DECIMAL 返回规则与 Spark 不同，不能据此宣称完整数值兼容。输入保留 INTEGER/BIGINT/DOUBLE/DECIMAL 原类型，Worker 复用固定 DuckDB [avg.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/algebraic/avg.cpp) 的原生绑定/状态，不把最终 AVG 标量再做分区合并。master 仍 Gather 完整逻辑分区，窗口空输入零行，全 NULL 组均值 NULL。

原始 Q53/Q63/Q89 的下一门禁为数值 ABS，按 Spark [Abs](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala) 的保留数值类型及 NULL 传播接入统一标量白名单（v8）。整数最小值溢出按固定原生后端报错，不采用 Spark 非 ANSI 的某些回绕行为；不开放 interval 或通用函数。ABS 标记为可能报错，避免有界规则删除或移动计算而掩盖溢出；partial/merge 新建片段保留其版本要求。

AVG 改变派生字段 OID 后，PG ABS 的重载签名随新参数类型重新绑定，adapter/Describe/Portal 与 C++ 共享类型一致。类型规则、完整分区、NULL/重复/空、原始 SQL 和实际失败/验证见[本批记录](../work-items/architecture-evolution.md#window-average)。排名/有序窗口、GROUPING、子查询及共享计算仍属独立后续能力。

<a id="rank-window"></a>
### RANK 排名窗口

按固定 Spark v4.0.1 [Rank/RankLike](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala) 的 peer 判定与首行位置，以及 [WindowExecBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExecBase.scala) 的完整分区/追加结果机制，RANK 相同排序元组同名次，下一名次按已消费行数跳跃；NULL、方向及每键 NULLS FIRST/LAST 必须属于公共排序语义。无排序键时所有行均为 peer，排名 1。当前采用 PG 的非空 BIGINT 描述，不能因此声称完全相同于 Spark 的排名结果类型。

LocalPlan v9 追加单输入 WindowRank，expressions 为分区键、sort_keys 为完整排名顺序，Schema 严格保留 child 前缀再追加一个非空 BIGINT；没有普通聚合、匹配谓词或任意 frame。重复引用同一 RANK 使用同一追加字段，不复制窗口状态。初版与整分区窗口共用 Gather/单任务要求，RDD/保存计划复核完整读取；Worker 绑定 DuckDB 原生 LogicalWindow/WINDOW_RANK，局部排序与 peer 算法交给固定后端。输入字段身份继续贯通，排名本身不代表最终 SQL 输出有序；外层 ORDER BY/LIMIT 按既有语义实现。

PG 17.4 WindowAgg 的 ordOperators 是 peer 等值算子，不携带排序方向；adapter 从已翻译的 PG Sort/IncrementalSort 排序属性恢复方向和 NULL 顺序，并按 child 槽位匹配，常量键可直接证明全部 peer，缺少属性则拒绝。该属性描述 PG 要求，不能冒充 C++ 物化已排序。rank-only WindowAgg 继续转递可映射的输入属性，供后继窗口/Limit 重建要求，不约束 DuckDB 的具体物理实现。

PG 的 runCondition 是提前终止优化，不是另一个窗口算法。adapter 保留完整行域计算所有排名，把 topWindow 的原条件及顶层 qual 转为排名后的 Filter；下层 runCondition 不提前删行，PG planner 保存到顶层 qual 的相应条件在所有窗口完成后过滤。这样两个不同排序排名的 AND/OR 条件不会改写彼此的输入基数。v9 阶段普通聚合窗口保持整分区契约；当前 v10 另外明确表达无偏移累计 frame，v11 接 DENSE_RANK/ROW_NUMBER，见后续章节。同spec排名与聚合由v18统一计算；纯排名偏移帧已按帧无关契约接通，聚合GROUPS/EXCLUDE见v48。见[实际交付](../work-items/architecture-evolution.md#rank-window)。

<a id="type-computation-contract"></a>
### 3.4 类型、计算语义、方言与扩展契约

本节为目标设计。默认基准是固定 DuckDB v1.4.3 的类型及局部计算语义；公共契约是这些实现语义在 Catalog、表达式、计划、协议、规划及恢复之间的稳定表达，与执行实现是一体两面，不另创相冲突的计算规则。DuckDB 支持某项能力不等于 cspark 已经接通。既有行为与迁移差异统一见[类型语义差异](../type-semantics-differences.md#semantic-baseline-migration)，实施顺序见[路线图](../development/roadmap.md#type-semantics-stages)。固定版本的类型/绑定、逻辑与物理算子及扩展接口事实见[DuckDB源码梳理](../work-items/duckdb-type-compute-source-review.md)；该记录不是新的总体设计或运行验收。

PG 准确接入采用的语义，保留协议、会话、解析绑定、权限及初始规划职责；C++ master 继续按固定 Spark 对应机制迁移关系优化、分布式规划、Shuffle、聚合合并、调度、AQE 与恢复；Worker/DuckDB 执行固定 Task 输入域内的计算。选择 DuckDB 语义基准不移除 master，不将局部优化器扩成全局分布式规划器。Spark 源码对照用于迁移这些职责及正确性机制；涉及本地类型/计算结果差异时，以本节采用基准及显式兼容例外为准。

详细映射、逻辑/物理类型影响、显式兼容边界与剩余类型暂缓决策见[类型系统详细设计与当前收口](types.md)。该文细化本节；当前实现与验收仍由能力矩阵及交付记录维护。

#### 公共类型与能力

公共类型描述表达逻辑值域和必要参数，不传 DuckDB LogicalType 对象、内部枚举值、指针或内存布局。Worker 负责与固定版本原生类型互转；frontend 与公共库不因此链接 DuckDB。公共类型 ID、参数和子字段使用自有稳定编码；现有编码含义不可重排或复用，新增表示须有最低版本、解码校验和能力拒绝路径。

| 契约 | 目标要求 | 当前实现边界 |
|---|---|---|
| 基础/参数化类型 | 值域、精度/scale、时间精度/时区含义、文本比较上下文等与所采用原生能力对应；未知参数拒绝 | DataType 目前有19种 kind及 precision/scale（含[UUID](../work-items/uuid-type.md)、[BLOB](../work-items/blob-type.md)和微秒无时区[TIMESTAMP](../work-items/timestamp-type.md)，以及[TIME/TIMESTAMPTZ](../work-items/temporal-types.md)和[TINYINT/无符号整数](../work-items/integer-types.md)）；nullable在字段/表达式上，TIMESTAMPTZ保存UTC时间点，尚无其他时间精度/命名时区/嵌套类型描述 |
| 嵌套类型 | 按实际需求引入递归子类型、STRUCT字段身份/顺序、LIST元素、MAP键值、固定数组长度及各层NULL约束；区分父NULL、子NULL及空集合 | 不因 DuckDB 已有 LIST/STRUCT/MAP/ARRAY 就开放公共类型；具体首种嵌套类型和编码待实施切片确定 |
| 操作能力 | 分别声明读/写、参数/结果、CAST、比较、排序、Hash、分组、聚合及格式接入能力；可分阶段支持 | 当前能力主要散落在白名单和switch，尚无完整统一能力描述 |
| 存储与元信息 | Catalog保存公共Schema及稳定字段身份；格式适配保存原生权威并明确精确映射、可检查转换或拒绝；不降精度伪装接通 | SQLite Catalog保存kind、precision、scale、nullable；Iceberg公共读取适配目前仅long/int/boolean/string/date，其他入口须分别审计 |
| 升级与恢复 | 计划固定语义版本、必要会话上下文、实现要求及Hash标识；相关执行角色在接收/重放前核对，不匹配拒绝；升级评估旧计划、持久输出与来源Schema | 已有嵌套计划版本、DuckDB/Hash注册检查；完整语义能力协商和跨版本迁移尚未实现，不承诺滚动混用 |

类型存在、格式可读和可作为Shuffle键是三种能力。新类型先只开放投影/返回也可以，但规划器必须在任务提交前拒绝不支持的运算；来源和中间文件在Reader/Writer边界检查实际Schema，不能让多文件读取隐式统一为第一个文件类型。

#### 表达式、值语义与分布式一致性

类型合法性、共同类型、隐式转换、显式CAST、算术/函数结果和聚合状态类型沿公共构造/校验收敛。默认规则与固定DuckDB binder/执行行为对应，代码可以通过自有描述表达或经适配复用原生能力，不要求公共层持有DuckDB binder。禁止在Describe、master和Worker各维护一套相互独立的结果公式。PG接入细节见[前端语义契约](frontend.md#semantic-admission)。

| 范围 | 必须保持的契约 |
|---|---|
| NULL与空 | NULL是带类型的缺失值；nullable是可能性而非当前有效位；空串是正常文本，空关系有Schema但零行；空集合与NULL集合分别定义。普通比较保留三值逻辑，NULL安全比较与分组等价单独表达 |
| 比较/排序/Hash | 绑定后的共同类型、collation、NULL排序、NaN、Infinity及正负零按同一固定基准定义；不假设物理字节相同才相等。Hash键的相等关系必须满足等价值同桶，NULL分组可同桶而普通Join仍不匹配NULL；复合键和新类型另有能力门禁 |
| Shuffle/Join/分组/去重 | master在分区前固定键类型及必要CAST，双方分区规则、Hash语义版本、桶数和布局相容；Worker按固定契约执行。Hash值只在声明版本/布局内有效，不当作永久业务ID。Broadcast与Gather也必须保持相同值语义，AQE改变布局不得改变比较域 |
| 精度/错误 | 显式区分允许的浮点近似、CAST舍入、有界Decimal和溢出；默认采用原生规则，兼容例外逐项登记。非法转换、错误、取消不可伪装为NULL、空批次或EOF。可能失败表达式的移动与消除遵守已有求值边界 |
| 聚合 | 定义参数/结果、中间状态、NULL过滤、空输入/全NULL、DISTINCT域和FILTER求值；partial/merge/final须能证明等价，不能平均各分区AVG；无可合并状态时使用完整组策略或拒绝该分布策略 |
| 浮点 | 相同类型语义不保证不同分区/合并次序逐位相同；必须为每项验收声明精确或明确误差标准、非有限值及溢出策略。现有精确验收不自动放宽；可重复/逐位确定需求需额外算法与成本评估 |

当前ShuffleWriter按声明字段找到单键，ParquetOutputWriter调用DuckDB VectorOperations::Hash，Worker注册核对`duckdb_hash_1_4_3`；这是固定实现的基础，不是全部类型在所有Join/GroupBy/Distinct/排序路径上的一致性证明。后续审计要覆盖NaN、正负零、NULL、混合数值CAST、Decimal边界和多文件Schema。

分布式UDAF状态必须有独立的稳定状态Schema/编码、实现版本和合并顺序约束；DuckDB进程内aggregate state/指针或原生combine回调的存在不证明可以直接跨Task序列化。恢复固定状态版本和函数实现，不能将不同版本状态混合。中间状态的存储/传输格式在实际UDAF切片确定。

#### 能力扩展与函数职责

优先按以下路径扩展，每步保留公共语义与原生实现的对应：

1. 固定DuckDB原生类型、表达式、函数和局部算子已有能力：补公共描述、PG接入、原生绑定及完整验收。
2. 原生能力可等价组合：用类型化表达式/算子组合，证明NULL、错误、参数求值次数、精度及边界一致；函数API足够时实现原生函数扩展。
3. 除函数外，固定版本还提供table function、OptimizerExtension及LogicalExtensionOperator等入口；按能力选择并证明绑定、输出及pipeline契约，不把它们等同于跨版本稳定ABI。若接口确实不足，先提交固定源码/复现、违反的契约和最小影响，再评估DuckDB源码扩展、维护补丁及升级成本；不是假定所有类型/优化器/算子都可通过插件实现。

局部算子扩展由Worker/DuckDB承担；分布式策略由master沿Dataset/RDD/Exchange实现；前端语法由PG解析/绑定/规范化承担。三者分别评审，不因一个本地函数可运行就新建调度体系，也不把新语法交给Worker重解析业务SQL。

内置函数签名/重载、NULL策略、结果nullable、确定性、状态、副作用、可失败性及最低语义/实现版本在公共契约登记；沿当前ScalarContract和表达式校验演进，保留PG原调用身份用于权限与依赖。计划携带解析后的函数身份、精确类型、CAST和必要上下文；Worker核对原生绑定的入出类型及能力，不能只凭同名函数重新选择语义。自定义函数的定义归属、注册及执行契约见[UDF契约](#udf-contract-next)。

#### 尚需决定的事项

以下不阻塞本设计定稿，但在对应实施前需要决定；新增类型接入不自动改变既有类型的运行结果：

- 既有PG/历史cspark行为迁移清单中，每项选择保留兼容例外还是切换默认基准；是否需要过渡版本及客户端迁移通知，不预建多套方言运行模式。
- 当前19种公共类型已按对应交付范围收口；后续无损存储、纳秒/大整数表示、嵌套Schema和collation各有独立前提，见[暂缓决策](types.md#4-为什么剩余类型暂不实现)。剩余项不自动授权继续实现，也不代表DuckDB原生不支持。
- 首批原生UDF是否仅部署级静态注册；持久定义放置、DDL暴露及跨frontend同步方式在UDF阶段确定。PG继续负责解析/权限，不能形成PG与Catalog双写而无权威/失效协议。
- 分布式浮点是否要求逐位可重复；若要求，先评估固定顺序或专用累加算法代价，再决定，不默认宣称与单机DuckDB逐位等同。

## 4. compute-master

master 接收自有计划和查询上下文，不重新解析 SQL 或另建一套初始全局优化器。内部保持四个模块：

| 模块 | 职责及拥有的状态 |
|---|---|
| 集群与资源管理 | Worker 成员、启动实例、注册状态、存活与容量；结合派发预留和心跳核对资源占用 |
| 分布式执行规划 | Dataset 到 RDD 的规划、RDD 依赖、Stage 划分、任务工作定义与读取规格；AQE 另行演进 |
| 任务调度 | 就绪任务、Worker 选择、容量占用、Attempt 状态、重试、取消及有效输出选择 |
| 查询协调 | Query 生命周期、阶段依赖与推进、触发 AQE、组织依赖修复、结果交付和跨模块清理 |

集群管理原型管理已启动的 Worker，不承担机器申请、进程部署或自动扩缩容。Worker 重启需区分新旧启动实例；失联不等于旧进程已经停止。原型以槽位控制并发，槽位不自动代表独占 CPU 或固定内存。

执行规划先将表式 Dataset 转换图规划为 RDD 分区计算图，再沿窄依赖连续计算、按 Shuffle 依赖形成 Stage 边界，最终展开任务读取规格。算子内部阻塞、语义验收和多输出不单独成为 Stage 边界；必要的溢出等验收由 Stage 内执行适配保证，不能通过额外切 Stage 代替。Broadcast 的独立准备与分发作为明确的 Exchange 依赖处理，不按算子名称推断边界。详见第 9 节。

任务调度决定在哪里、何时执行；工作定义由执行规划提供。Task 与 Attempt 分开，派发重发不能重复启动同一 Attempt；完整输出经身份和契约验收后才可选用。迟到或失效 Attempt 的结果不能覆盖有效选择。

查询协调组织流程，不重复承担其他模块的决策：它使用调度选择的输出，触发规划模块的 AQE，通知调度执行调整，并在写入时向相应表适配交付有效结果。它不解释表事务状态机；内部表由自有 transaction 承接，外部表由格式适配承接。上游输出丢失由它协调必要依赖修复。

AQE 仅使用当前有效物化结果的统计，调整尚未执行的下游工作，保持快照、类型和结果语义；已经运行的任务不原地改变。规划调整与所依据的输出必须对应。行数、存储字节、网络累计量和运行内存分别表达。

### 4.1 基本定义与 Spark 对应

采用 Spark v4.0.1 作为执行管理机制的固定移植参考版本；分布式管理尽量按其原有代码结构、对象分工和控制流程移植为 C++，适配点明确记录，不另建一套仅概念相似的调度框架。不引入 Spark JVM 运行时或承诺其 API 兼容。cspark 的常驻 master 同时管理共享 Worker 集群和多个查询，覆盖 Spark 集群管理的一部分职责以及 Driver 内部执行管理职责，不能只参照 Standalone Master。

| 基本对象 | 定义与所有者 | Spark 参考 |
|---|---|---|
| Worker 成员 | 集群模块持有的执行节点记录，区分稳定节点身份、进程启动实例和注册代次 | Standalone Worker 注册、Executor 成员管理 |
| 资源视图 | 集群模块持有容量、派发预留及 Worker 报告的占用，供所有查询共享 | WorkerOffer、SchedulerBackend 的资源交接 |
| Dataset | 上层表式数据身份、Schema、来源与转换关系，不持有执行分区 | 表式数据抽象；不承诺 Spark Dataset API 兼容 |
| RDD | 下层分区集合、分区计算及 lineage，规划模块生成，不持有某次执行状态 | RDD、Partition、Dependency |
| Query | 查询协调持有的一次已接纳执行，关联固定计划、上下文、Stage 及结果生命周期 | ActiveJob；不要求 SQL Query 与 Spark Job 一一对应 |
| Stage 定义与依赖 | 规划模块生成的连续计算片段及其上游数据要求，与运行状态分离 | DAGScheduler、Stage、ShuffleDependency |
| Stage 运行 | DAGScheduler 持有依赖满足、提交、完成及依赖修复决策；生命周期守卫分配轮次并校验、记录其转移 | DAGScheduler 的阶段推进 |
| TaskSet | 调度模块接收的一批属于同一 Stage 执行轮次、输入已就绪的物理任务 | TaskSet、TaskSetManager |
| Task 与 Attempt | Task 定义工作，Attempt 记录一次实际执行及其 Worker 绑定；调度模块拥有运行状态 | Task、TaskInfo、TaskSetManager |
| 有效物化结果 | 已验收并选中的输出身份、位置和统计；查询协调维护引用与失效关系，调度拥有 Attempt 选择决定 | MapOutputTracker 与 DAGScheduler 的输出跟踪 |

这里定义的是目标职责契约。基础调度保持 DAGScheduler、TaskSchedulerImpl、TaskSetManager、SchedulerBackend 的可追溯对应：DAG 层推进所有依赖已满足的 Stage，TaskScheduler 统一组织活跃 TaskSet 的资源竞争，TaskSetManager 拥有单个 Stage 执行轮次内的任务状态，Backend 处理成员/资源交接与任务传输。独立就绪分支不因 Stage 遍历顺序或同批其他分支未完成而等待；完成事件经输出验收后才能推进下游。基础实现中计划及任务集合固定，任务因失败而重试不改变工作定义；小 Shuffle 合并、倾斜拆分及其他动态任务改写统一属于后续独立 AQE 工作，不放进基础调度器。

### 4.2 集群资源与派发契约

Worker 注册建立当前启动实例与注册代次的有效关系；心跳维护存活及占用视图。重启或重新注册后，旧关系上的状态报告、资源释放和输出声明不能修改新关系。租约超时停止向该成员派发，是否仍有旧任务执行须另行核对。

原型以槽位作为任务准入单位，一个运行中的 Attempt 占用一个槽位。所有查询使用同一个资源账本，不能各自根据容量快照决定占用。可派发容量扣除已占用和已预留资源；同一 Attempt 的预留与心跳占用须按身份核对，只扣一次。容量下降时停止超额准入，不据此假定现有任务已退出。

派发顺序为：选择候选 Worker、原子预留容量、发送指定 Attempt、确认接收或核对未知结果。明确拒绝和确认终止后可释放；派发超时不证明未启动，须保留其占用可能性并核对。重复派发同一 Attempt 不得重复执行或重复扣费；创建新 Attempt 与重发同一 Attempt 分别处理。每个预留按完整执行身份和注册关系释放，重复释放无副作用。

Drain 只停止新任务准入，已有任务可以结束；失联影响调度可用性，输出是否丢失由其实际存储位置和可用性判断。默认 Worker 本地中间输出没有独立副本，确认实例或注册代次失效后批量撤销该代次的有效输出；单次网络超时不等同整批输出丢失。已完成下游输出继续有效，只在未完成结果需要相关依赖时补算缺失生产任务。独立 Shuffle 服务和持久表输出按其自身存储可用性判断，不跟随计算 Worker 一并撤销。集群模块报告成员及资源变化，任务重试由调度模块决定，上游依赖修复由查询协调组织。

### 4.3 规划、调度与协调的交接

正常执行链路为：接纳 Query → 规划 Stage DAG 与固定物理 Task → 找出输入已就绪的 Stage → 提交 TaskSet → 预留并派发 Attempt → 验收并选择输出 → 登记物化结果 → 推进下游 → 交付结果与清理。

| 交接 | 输入与结果 | 决策边界 |
|---|---|---|
| 查询协调 → 规划 | 固定来源、自有计划及上下文 → Stage DAG、计算片段、Task 输入输出要求 | 规划决定做什么，不绑定 Worker 或 Attempt |
| DAG 调度 → 任务调度 | 就绪 Stage 的 TaskSet、查询归属及取消状态 → 接纳或拒绝 | DAGScheduler 判断依赖及缺失任务，TaskScheduler 判断何时、何地运行 |
| 调度 ↔ 集群 | 候选资源、Attempt 身份 → 预留、有效性检查、核对及释放 | 集群维护共享账本，调度选择 Worker |
| 调度 ↔ Worker 客户端 | 已绑定的任务描述 → 接收确认、运行状态、候选输出或失败 | 传输仅负责通信；执行及幂等接收属于 Worker |
| 任务调度 → DAG 调度 | 已选择输出、任务集完成、失败或输入不可用事件 | 普通执行重试留在任务调度层；依赖丢失由 DAG 层决策 |
| DAG 调度 → 输出管理 | 已验收选择及失效身份 → 当前可用结果与引用 | 输出管理提供可用性事实；不能从目录扫描或迟到报告另选输出 |

计算定义、调度运行状态和物化状态独立保存。运行状态变化应由各自所有者串行裁决；跨模块通过命令和事件交接，避免共同修改同一份 Task 或 Stage 状态。事件必须能关联 Query、Stage 执行轮次、Task、Attempt 及相关 Worker 注册关系；具体字段与编码在实现协议中确定。

### 4.3.1 master 内部状态归属

沿用 Spark DAGScheduler / TaskSchedulerImpl / TaskSetManager 的分工，明确查询服务与执行宿主的适配边界：

| 所有者 | 状态与裁决 |
|---|---|
| QueryService | 请求身份和幂等、对外查询登记、消费租约、结果游标及释放；组装共享资源、FIFO 和 master 全局任务调度宿主，不决定 Stage 推进 |
| Coordinator | 单次执行上下文、固定输入与恢复准备、取消/发布围栏、Worker 输出元信息验收与最终文件交付、表交接、最终结果与清理；通过明确接口服务 DAG，不决定缺失任务和 Stage 完成 |
| DAGScheduler | 依赖就绪、缺失任务选择、Stage 提交及完成/失败、FetchFailed 和最终输出丢失后的必要重算；串行驱动生命周期守卫 |
| 输出管理 | 已由调度器选中的完整 Attempt、有效分区、位置、物化 generation 和统计；提供缺失任务及可用性事实，不自行调度或另选 Attempt |
| Stage 生命周期守卫 | 分配持久轮次、校验依赖及轮次身份、记录转移；不独立制定调度策略，记录本身不授权输出复用 |
| TaskScheduler / TaskSetManager | 跨查询 TaskSet 竞争与单轮次任务状态、Attempt 编号/预算、重试、退役及有效选择；查询上下文隔离身份、回调、历史和事件；Backend 承接执行集群，Registry 仍为共享容量权威 |

DAG 先请求恢复模块核验保存输出，再根据输出管理的缺失集合提交任务。TaskSet 事件先按当前轮次及任务集身份核对，再登记已选结果；派发时要求父依赖可用；执行完成事件具有完整有效选中输出时可以完成 Stage，已消费上游随后丢失不撤销该下游结果。输出失效必须核对完整生产者身份，旧消费者的迟到失败不能失效替换结果。最终结果文件丢失也经同一 DAG 失效入口修复。输出管理提供事实，DAG 作出转移，生命周期守卫校验并记录；Coordinator 不并行维护第二套阶段策略。

DAG 状态转换提供提交就绪工作和消费 TaskSet/Worker 失效事件的分离入口，由宿主串行调用；它们不等待任务或主动轮询 Backend。独立 CLI 可以通过同步驱动调用同一组状态转换，不能另建一套恢复或完成策略。此接口与全局任务调度宿主分开，具体实现和验证以交付记录为准。

TaskScheduler 与 TaskSetManager 是同一调度子系统的协作对象，不要求拆成独立服务。常驻 master 使用一个全局任务调度宿主管理各查询的活跃任务集；查询调用者提交就绪 TaskSet、消费所属事件，不自行派发任务。TaskSet 接纳时即登记就绪资格，不能让查询上下文的遍历顺序覆盖 FIFO。单查询 CLI 和手动恢复可以使用同一状态转换的独立驱动，不另建调度策略。

网络派发、状态查询、Attempt 准备及结果验收使用有界异步工作池，池满时保留当前身份及必要预留并等待，不在控制线程排队阻塞。后台工作返回固定身份的回复或候选结果，只有调度状态所有者能选择 Attempt；返回时重新核对当前任务集、轮次和 Worker 注册关系。旧轮次及取消后的回复不能选择输出，未知派发和未知终止继续保留资源占用可能性。轻量状态转换和持久选择的临界交接仍须串行，不因此承诺任意存储延迟或饱和负载下的最大等待时间。

查询级状态转换与输出登记串行；DAG 的来源恢复或输入准备阻塞时，全局控制宿主跳过该查询，继续推进其他查询。任务集完成和失联事件按同一交接批次送入查询邮箱，不能让后来的失联越过尚未交接的完成结果。运行中的消费者不因上游失联立即补算其父依赖；已经取得输入的消费者可以正常完成，需要依赖修复时由 FetchFailed 交回 DAG。查询清理先停止宿主推进并等待本查询已接纳的后台操作退出，再销毁回调所有者、关闭 Worker 和释放输出；等待不持有 master 全局控制锁。

查询调用上下文的接纳上限与 Worker 槽位分别管理。常驻入口不把固定少量同步执行线程作为整个集群的查询推进上限；调用上下文仍可以承担编译、等待事件、最终结果和表交接。现有发布与恢复格式保持，Query 终态交接见下一节。

### 4.3.2 QueryService 与 Coordinator 的执行终态交接

QueryService 的请求登记、消费者租约和结果释放，与 Coordinator 的执行终态分开。Coordinator 的取消接受与结果发布使用同一个串行裁决边界：取消先被接受则阻止成功发布；发布或失败先终结执行则拒绝后续取消。QueryService 必须使用取消返回值，不能因收到取消请求就改写执行结果。

- 排队或规划期间尚未安装 Coordinator 时，QueryService 接受并保存取消；若仍需安装执行器，必须在执行前转交。已接受的取消不能重新进入派发。
- 调用 Coordinator 的取消裁决时不持有 QueryService 登记锁，防止在途派发围栏拖住其他查询请求。内部表原生 publication 接纳前等待已开始的取消裁决完成；等待期间释放登记锁，进入 publication 后仍遵守不可宣称回滚的边界。
- 已安装 Coordinator 时，仅其返回接受才记录执行取消并撤销排队资格；返回已终结时，取消接口返回 terminal，等待原执行结果交接，不把成功或失败改写为取消。
- Coordinator 正常返回代表成功发布；取消异常代表执行取消，其他异常代表失败。QueryService 不用停服、消费过期等标记覆盖正常返回；规划阶段失败可按此前已接受的取消归类。结果服务登记本身失败仍作为结果交付失败报告。
- 消费租约过期使消费者不可续租或继续读取，关闭游标并在执行退出后回收结果；若执行尚未终结则请求取消，若已经发布则保留成功事实。消费放弃、资源清理完成和执行取消不是同一状态。服务关闭也遵守相同取消裁决。
- 结果发布后、Worker 清理尚未结束时，QueryService 可以暂时仍显示 running；此时取消已返回 terminal。执行退出并完成结果登记后才对外报告 succeeded，显式 release 仍须等待执行清理结束。观察历史保留执行结果，不能因消费者离开而写成 cancelled。

本边界保留读取取消/发布终态裁决；内部写入增加独立 native publication 阶段。成功物理表交接后、原生提交尚未接纳前，QueryService 仍可阻止提交；进入 publication 后不声明回滚，执行失败也不能被迟到取消改写。结果恢复及异步镜像不由此扩展。

### 4.3.3 查询结束的 Backend 交接

Coordinator 组织查询结束后的 Worker 清理，经 TaskScheduler 的查询级入口转交 SchedulerBackend，不能为关闭查询另建一条直接调用 Worker 客户端的执行通信路径。Backend 只发送指定 Worker 启动实例和 Query 的关闭请求，返回已确认关闭或仍在清理；通信/协议异常保留为未知，不转换成关闭成功。

Coordinator 保持原有有限重试、诊断及跨模块清理顺序，将是否确认关闭连同原 Worker 注册身份交给 Registry。Registry 是容量权威：确认关闭才释放对应 Query 的残留预留；draining 或异常保留预留及后续核对责任，旧注册关闭回执不得释放新注册的资源。Backend 和 TaskScheduler 的关闭入口不自行释放资源或改变 Query 终态；查询已取消或节点被标为不可派发也不能阻止清理尝试。

此入口是 cspark 查询隔离与资源核对的适配，不声称 Spark 存在同名逐 Query Worker 关闭协议。Registry 自有心跳中的后续关闭核对保持既有实现；本切片不重构集群探测、文件传输、统计采集或 TaskSet 调度策略。

### 4.4 生命周期与不变量

以下是概念状态，不规定现有协议枚举名称或持久化格式：

- Query：已接纳 → 执行中 → 成功 / 失败；取消经取消中到已取消。请求取消先阻止新派发与重试，再组织在途终止。写入只有提交确认成功才可成功，结果消费和资源释放单独跟踪。
- Stage 执行轮次：等待依赖 → 就绪 → 已提交 → 完成 / 失败 / 已取消。已完成输出丢失时保留原轮次事实，通过新的执行轮次组织必要重算，不让旧事件完成新轮次。
- 物理 Task：待调度 → 执行中 → 成功 / 失败 / 已取消。可重试 Attempt 失败不直接将 Task 判为失败；成功要求存在唯一有效输出选择。
- Attempt：已创建 → 已预留 → 派发中 → 已接收 / 执行中 → 成功 / 失败 / 已取消。通信超时表示观测不确定，不是自动的终态；取消请求也不等于执行已终止。

完成事件可以早于接收确认或运行报告到达；状态处理不能依赖网络严格按此顺序交付。重复事件幂等处理，迟到事件按身份和执行轮次校验，不回退终态。失败报告、取消和成功输出竞态由调度所有者裁决；Query 取消已被接受后，不再发布查询成功结果。

一个物理 Task 同时只选用一个完整 Attempt 的输出。有限次数的可恢复失败可以创建新 Attempt，错误分类与重试预算明确表达；语义或协议错误不能无限重试。Worker 丢失先处理相关 Attempt，再核对输出可用性；上游输出不可用时仅修复必要依赖，失效 Stage 执行轮次的在途工作退役或取消。

按 Spark 的 TaskSetManager.handleFailedTask / DAGScheduler.handleTaskCompletion 分工：任务内基础设施失败由任务集管理者组织重试；FetchFailed 使当前 Stage Attempt 失效，将输入身份交 DAG 层核对、失效对应生产者输出并重新提交缺失任务。已验收且仍有效的分区结果可以保留；多个消费者报告同一输入丢失不能重复失效已经替换的 Attempt。修复只阻塞必要依赖，不通过排空整个查询或递归调用执行器来推进，无依赖的兄弟分支继续调度。

Stage 执行轮次由持久生命周期边界分配并原样关联 TaskSet 及其完成/失败事件；单个 Task 的 Attempt 编号跨轮次保持单调。失效 TaskSet 即使仍有在途任务，也不能选择迟到输出或完成新轮次；资源只有确认终止后释放，无法确认时保留占用可能性。旧轮次撤销排队项按完整 Attempt 身份核对，不能删除新轮次同一物理 Task 的排队项。节点重启/注册代次围栏与 Stage 轮次围栏共同生效，不互相替代。

错误是否重试、是否计入任务失败次数和兼容性总 Attempt 上限分别表达；Worker 协议无法区分的通用 SQL/输入错误保持永久错误，不按诊断文本推断可恢复性。取消或终态停止新的接纳、派发与重试，恢复路径也遵守同一取消围栏。


初始调度采用查询 FIFO、查询内就绪 TaskSet 队列，并允许后续查询使用前序查询暂时用不上的容量。队列策略不持有工作定义或改变依赖。公平池、推测执行、自动扩缩容和 AQE 拆并独立演进；基础抽象不以实现这些策略为前提。

<a id="adaptive-plan-evolution"></a>
### 4.5 AQE 的持续迁移与验证边界

现有 AQE 已包含有效物化统计、受限分区合并/广播/倾斜改写及决策恢复，不是空接口。其适用拓扑和历史物化布局见实现记录；任务专属片段、任意融合/分支以及通用关系图重优化未因此全部验证。基础调度负责执行已激活的工作定义，AQE 候选选择属于规划模块。

长线闭环为“已完成子图 → 带 Schema/分布/统计及选中身份的物化结果引用 → 重优化尚未执行的关系/物理部分 → 生成下游 RDD/Stage/Task → 校验、持久化并原子激活计划修订”。保留逻辑属性到物理节点/物化边界的关联，已完成部分可以作为新计划的叶输入；不是重解析 SQL，也不是直接在活跃 Task 中替换表达式。

运行时统计必须绑定 query、计划版本、有效 generation 和选中 Attempt，失效后不得继续作为候选依据。输出行数、存储字节、网络累计量、解码/Hash 表内存估算分开。候选应检查快照/类型、输入覆盖、Join 匹配对或完整聚合组、输出属性、消费者重映射与恢复证明；激活保留已完成结果并围栏旧事件，失败可保持原计划。通用重规划不能绕过现有 OutputTracker、生命周期和恢复权威。

后续最小验证目标是普通 PG 查询沿当前 C++ 主路径执行：一个 master、两个独立 C++ Worker、DuckDB 原生计算，固定输入与 SQL，比对 AQE 开关的结果、原始 Exchange 桶与消费任务数、前后计划、物化统计来源、实际 Worker 参与及失败/恢复。可从分组 COUNT 与 WHERE/HAVING 的小 Shuffle 合并开始；复用已存在规则，不能只手工拼接旧 fixture、设置 enabled 或报告生成了计划便算主路径闭环，也不为触发优化任意增设 Stage。32→更少消费任务是可选夹具目标，不是生产接口常量。

这一段是目标和验收边界，不授权本次实现全部规划/AQE。每次切片必须声明所迁移的固定 Spark 版本与源码机制、C++ 差距、原始 SQL/类型语义差异、受影响恢复范围和实际证据。按既定优先级先明确计划/转换基础，再扩展物理属性、主路径 AQE 和更多算子；次序与具体文件仍由用户任务确定。

## 5. compute-worker 与 DuckDB

Worker 是薄执行容器，内部模块为任务与 Attempt 管理、输入准备、DuckDB 实例与连接管理、执行适配、输出发布与清理。

Worker 支持固定配额和 DuckDB 原生共享两种资源策略，默认保持原生共享。原生共享使用一个长驻 DuckDB 实例，并发任务使用独立连接；固定配额使用每个执行槽位独立的长驻实例，同槽位同一时刻只承担一个 Attempt。具体资源契约见下文。SQL 内部并发、线程调度、内存管理、spill 和连接临时对象直接复用 DuckDB，不再自建一套 SQL 执行调度系统。

实例资源配置在启动时初始化，之后按第 5.4 节的参数作用域及生效边界在线调整或重建；spill 上限直接传给 DuckDB，不代表输入、候选输出和发布恢复文件的总磁盘配额。执行器保留原始错误诊断，并在 DuckDB API 提供时携带结构化错误类型；不根据错误文本推断类型，也不把一次可恢复 OOM 后的可用性推广为所有内部故障都能恢复。

执行适配器将 Stage 计算片段转换为 DuckDB 可执行操作；一个物理 Task 可以使用多条语句。DuckDB 可优化片段内部，不改变全局分布契约。任务取消定位到目标连接，并停止该任务后续语句及成功发布；不能关闭整个共享实例。

正常 Task 不在执行前全量扫描输入做数据质量检查；Reader 按固定 Schema 和读取范围处理读取、格式及类型错误，DuckDB 报告计算错误，Writer 保证输出契约与完整发布。Stage 间消费已选择的完整输出，继续校验身份、完整性和 Schema；不重复逐行预检上游结果。Reader/Writer 的进一步抽象及异常分类独立完善，不作为恢复全量预检的理由。

完整执行计划检查属于计划建立、接收和修订边界。运行中的 Stage 完成基于本阶段有效 Task Attempt 的输出登记、齐备性和统计，不因完成事件重查整份查询计划或重新证明上游计算正确。物化状态持有隔离于调用方可变引用的计划定义；修订必须通过既有声明变更和有效输出契约后才能安装。读取失败、输出失效及 Attempt 选择继续由原有调度与 Shuffle 权威处理。

局部计算结果按批次交给任务输出 Writer，由 Writer 按已确定的输出布局分桶、写候选文件并累计统计，不要求先写整张临时表再逐桶扫描。输入准备与端口绑定、局部计算、候选写出、完整发布分别交接；Writer 不选择有效 Attempt，也不自行提前发布。所有必需端口完成及契约验收后才发布；失败和取消先关闭写入资源再清理半成品。首版允许不同输出端口独立执行，不承诺共享上游或多根一次执行。

Worker 管理 DuckDB 外部的分布式资源：Task/Attempt、输入下载、网络操作、不完整输出和发布状态。调用方正确释放连接及结果句柄；任务临时对象使用连接局部对象。任务结束不销毁实例，也不整体删除共享 spill 目录。

Worker 只校验容量并执行 master 分配的工作，不做全局任务放置。它发布候选输出，master 验收并选择有效输出；表文件由 TM 决定提交，Shuffle 输出按下游及查询生命周期释放。

### 5.1 资源管理的范围与状态归属

本节定义目标设计，不代表两种策略、配置更新接口或在线调整已经实现；当前实现与使用见[Worker 说明](../worker.md#资源策略与在线管理)。资源管理面向 master 已分配的 Task/Attempt，不决定 SQL 能力、Stage 划分或 Shuffle 分区与写出算法。

Worker 持有本地资源策略、实例/槽位归属、配置版本和 Attempt 资源租约；master 的集群模块继续拥有跨查询的槽位预留账本。两者分别检查本地可执行性和全局可派发容量，不能增加一个独立的查询调度权威。执行槽位是 Attempt 准入单位，不等于一个 CPU 核；原生共享模式的一个 Attempt 可以利用实例的多个执行线程。

Worker 配置分别表达执行槽位数、DuckDB 线程预算、DuckDB 内存预算、spill 预算、策略标识与受校验的策略参数。运行报告还应区分请求配置、当前生效配置、配置更新状态与失败原因；配置版本与 Worker incarnation、registration 各自独立。当前实际值、请求目标和观测占用不得共用同一个含义不明的资源数值。

线程预算限制 DuckDB 执行并行度，不是 CPU 使用率、CPU 时间或绑核保证；查询调用线程也参与执行，原生共享的多个调用线程必须纳入实际并发核算。内存预算限制 DuckDB 管理的内存，不是进程 RSS 硬上限；spill 预算不包括输入下载、桥接文件、候选输出和发布恢复文件。这些外围资源及进程开销不能由 DuckDB 预算反推为已被覆盖。

### 5.2 固定配额策略

固定配额按配置的执行槽位数分配预算，不按当前活动 Task 数动态均分。若总线程预算为 T、DuckDB 内存预算为 M、spill 预算为 D、槽位数为 S，每槽位分别使用 floor(T/S)、floor(M/S)、floor(D/S)；余数保留不用。线程和内存的每槽位结果必须为正且通过引擎配置校验，不以数值合法推导该额度足以运行任意查询。首期固定配额要求显式 spill 总预算，0 表示禁止 spill，避免多个独立实例分别采用默认值后误报总上限。

每个槽位拥有独立 DuckDB 实例和独立 spill 目录，闲置槽位的预算不借给其他槽位。Task 启动后在指定实例创建自己的连接，任务结束关闭连接，槽位实例保留供下一任务使用。计算连接、物化连接和同一 Attempt 的其他辅助连接必须使用同一个槽位实例，不能因增加连接而再领取一份预算；同槽位首期只允许一个主动推进 DuckDB 查询的调用线程。需要类似普通 Spark Task 的单线程配置时，每槽位线程预算设为 1，不再增设第三种策略。

这里的固定配额保证引擎预算和实例归属不互借，不声称进程内所有分配和 CPU 使用具有操作系统硬隔离。多个实例仍共享宿主进程与机器，实例外分配也可能竞争物理内存。若请求必须具备 CPU/RSS 硬上限，需由后续进程/操作系统隔离实现显式声明支持；首期不得静默接受这类保证。首期不引入每槽位独立进程，不把同进程独立实例称作故障域完全隔离。

例如总预算 8 线程、16 GiB DuckDB 内存、100 GiB spill、2 槽位时，每槽位为 4 线程、8 GiB、50 GiB；另一个槽位空闲也不扩额。它是固定预算策略，不是把空闲 CPU 核物理封锁；CPU 核的独占与绑核另属硬隔离能力。

### 5.3 DuckDB 原生共享策略

所有执行槽位共用一个 DuckDB 实例，Task 各用独立连接；总线程、内存和 spill 预算只配置一次，不能乘以槽位数或连接数。没有其他计算时，单个 Task 可以利用实例中适合其计划的资源；并发时由 DuckDB 内部执行和内存管理机制共享，不为每 Task 固定保留份额。

首期开放经过明确校验的原生参数，包括分段调度开关，默认保留 v1.4.3 的普通构建行为。`scheduler_process_partial` 是这一个策略的参数，不是新的资源模式。开启后，支持分段执行的内部 Task 执行一段工作再入队；普通 Pipeline Task 的工作预算是 50 个 chunk，不是固定时长。它能改善查询间获得后台线程的机会，但队列、长算子和 I/O 不提供严格公平份额、抢占或最大等待时间保证。

并发查询的调用线程可以推进自己的工作，共享后台线程也执行各查询的工作。`threads` 不应被描述为包括任意数量调用线程在内的进程硬并发上限。内存由共享 Buffer Pool 和相关算子的 TemporaryMemoryManager 管理；reservation 属于算子状态，不是每查询的独占配额。新 Task 到来不触发旧 Task 立即返还正在使用的内存；可驱逐数据可以回收或落盘，不能回收的部分可能导致新内存申请 OOM。任务完成释放资源不代表其他已选择的执行方式立即重规划。

共享策略保留有界 Attempt 准入，槽位数与引擎并行度分别配置；不新增按实时压力自动扩缩并发的算法，也不承诺任意数量重任务均可运行。预算利用率与后来任务的等待、OOM 风险需要通过实际并发负载分别衡量，不能从单查询 spill 成功推导并发无饥饿。

### 5.4 配置更新与动态生效边界

配置更新分为参数在线更新、槽位容量调整和模式切换。DuckDB 支持 SET 的参数按其原生作用域与失败语义更新，不统一要求 drain、重建实例或重启 Worker。模式切换改变实例组织，须 drain 并重建 DuckDB 实例；可以在同一 Worker 进程完成，不以重启为前置。以下是目标契约，现有配置管理和资源协议仍需实现。

| 更新内容 | 生效方式 | 对运行中 Attempt 的边界 |
|---|---|---|
| `memory_limit` | 在线更新实例 Buffer Pool 上限；升额与降额分别校验 | 全实例共享变化，不保留每 Task 旧额度；降额尝试驱逐，不能回收足够内存时拒绝，不杀任务强行兑现 |
| `max_temp_directory_size` | 在线设置实际 swap 上限 | 不删除在用 spill；低于当前磁盘占用时拒绝，不能报告已生效 |
| `threads` | 在线提交调度线程目标，核对实际调度线程数收敛 | 后台线程缩减可能等待当前内部 Task 退出；已启动 Pipeline 的 Task 数不会因此立即重规划，不能承诺即时降并发 |
| `scheduler_process_partial` | 在线修改实例全局调度参数 | 后续调度读取新设置；已进入长算子或 PROCESS_ALL 的内部工作不被立即抢占，不声称只影响新查询 |
| 执行槽位数 | 更新本地接纳容量、执行线程及 master 资源账本 | 降容停止超额新接纳，等受影响槽位退出后回收；不取消运行任务。固定模式增减槽位还须核对实例总预算与重新分配额度 |
| 固定配额/原生共享模式切换 | 停止新接纳，drain 后销毁旧 DuckDB 实例并建立新组织 | 不迁移在途连接、算子树或中间内存；已发布文件与网络服务保留 |
| 实例创建时限定的参数或隔离结构变更 | 按具体能力在空闲实例边界重建，不能在线 SET 的明确拒绝在线请求 | 仅对受影响实例等待安全边界，不自动扩大为整个 Worker 重启 |

`threads` 的 SET 先记录请求线程数，ClientContext 清理路径再调用调度器 RelaunchThreads；缩减路径会等待后台线程退出。应分别报告请求线程数和实际调度线程数，不能只读 current_setting 就宣称实际并行度已下降。查询调用线程、已启动 Pipeline 和 OS 调度边界仍见第 5.1、5.3 节。管理连接更新过程可能阻塞，不给接口承诺固定生效时延，也不在持有 master 全局资源锁时执行 DuckDB 调用。

内存降额失败还存在配置值与实际上限不一致的风险：v1.4.3 的 MaxMemorySetting 先写配置，再调用 Buffer Pool SetLimit，而 SetLimit 失败时可能保留原上限。更新失败必须核对实际 Buffer Pool 上限与配置值，必要时恢复一致后再允许新的更新；不能仅凭 current_setting 或异常返回推断已回滚。其他参数同样按实际运行状态确认；无法核对时报告状态未知并暂缓新接纳，不伪造已生效或已回滚。

更新请求须有目标 Worker、期望配置版本与幂等身份，串行校验并记录目标版本；过期请求拒绝，一个 Worker 首期只保留一个待完成请求。参数集采用有边界的契约，未知参数或不合法预算拒绝，不开放任意 SQL。配置与应用记录须持久化，响应丢失后按同一请求核对；请求目标、实例实际值、Worker 汇总值和 master 已确认值分别报告。

共享模式的在线设置作用于现有实例，因此运行中的 Task 也可能受影响。Attempt 保留接纳时的配置版本用于追溯，同时记录执行期间适用的后续变更；不能把接纳版本当成终身独占资源保证。固定模式可对独立实例逐一 SET，闲置额度不借用的规则保持不变；改变总预算时须核对每槽位有效额度，固定模式不自动退化为共享。

多参数、多槽位更新不是 DuckDB 提供的原子事务。计划应先校验完整目标；总预算调整按先收缩、后扩张组织，扩张不得超过管理端授权目标总预算，缩额仅在所有目标实例达到要求后报告完成。部分 SET 成功、部分失败时优先恢复所有实例到上一完整配置，核对成功才报告失败并保留旧版；无法核对恢复则报告 unavailable 和最后确认配置，停止新接纳，不能把旧配置对象当作全局回滚。后续可扩展逐实例诊断，也不能在新旧实例并存期间重复占用整份预算。若需保证所有槽位额度一致，在恢复一致前暂停相关新接纳，不强行终止在途工作。

master 的 incarnation/registration 继续围栏成员与 Attempt；在线配置另用资源配置版本交接，不通过伪造 Worker 重启来更新容量。必须扩展当前 inventory/heartbeat 的资源版本契约及检查逻辑：同一 incarnation 的合法配置变更按期望版本核对，未授权跳变仍拒绝。master 按已确认的有效槽位准入；缩容与预留在同一账本边界协调，仍可能执行、正在取消或派发结果未知的 Attempt 不提前释放。参数 SET 不改 Task 工作定义、Attempt 身份或已有输出选择。

模式切换先由 Worker 围栏新接纳，待 master 通过成员交接确认更新状态并停止新预留后，再达到实例重建边界；双方核对已预留、已接收、排队、运行、取消中和结果未知的 Attempt。已经接收的工作正常完成，master 在途派发与本地队列也纳入核对；不能只看运行线程为零。模式切换不接受与在线参数更新并行执行，重复提交同一 Attempt 仍核对原记录，不重新分配或中途迁移。

所有相关计算与辅助连接、I/O、回调及实例拥有的对象退出后，才销毁旧实例并重建新实例组织，避免双倍预算；网络服务、Worker incarnation、已有输出文件和表发布恢复证据保留。实例无引用不代表输出文件无人引用，切换不能删除仍被下游消费的数据，不能把未确认发布当成功。若实现选择重启进程而非原地重建，还须额外满足网络输出继续可读或现有恢复契约，不能把进程重启当作模式切换的必要条件。

新实例初始化、设置核对或 master 配置确认失败时保留真实生效/部分生效状态并停止不符合契约的新接纳；不存在可用旧实例时保持不可用。未达到边界时报告应用中或等待 drain，不因超时自行杀任务、触发重算或删除恢复证据。强制中断是另一个明确操作。只有实例实际配置和 master 的相关容量视图核对后，才能报告整个更新已生效；单项在线更新不需要等待所有业务任务完成。

### 5.5 策略扩展与任务生命周期

资源策略放在 Worker 内部，执行器继续只管理一个实例及其连接。策略接口按职责提供配置校验/规范化、实例组织、取得与释放 Attempt 执行租约、能力和生效配置报告；它不解释业务计划，不接管 SQL 算子调度，也不决定全局 Worker 选择。Task 计划不硬编码策略分支，frontend、表适配和 Shuffle 不按策略分别实现一套计算路径。

扩展策略使用稳定标识与有边界的参数契约，显式声明支持的隔离等级、实例共享范围和参数生效边界。首期只注册固定配额和原生共享两个实现，不预设插件动态装载或稳定 ABI，不开放任意 SET/SQL 注入配置。策略切换对计划及结果语义透明；不支持的模式或保证明确拒绝。

资源租约从本地接纳起关联完整 Attempt 身份、实例归属和接纳配置版本，实例在线更新按第 5.4 节记录后续生效版本。取消先定位该 Attempt 的计算及辅助连接/I/O，等待执行与回调退出，再释放槽位；取消已请求、客户端超时或派发响应丢失均不等于资源已释放。共享策略不关闭整个实例来取消单个 Task；固定配额也不在仍有辅助连接时复用或销毁槽位实例。失败、取消和正常完成均不得删除其他槽位或其他任务的 spill 和输出。

实例全局初始化按所属实例管理，固定配额模式每个槽位分别初始化扩展与存储配置，不能继续用 Worker 全局完成标记代替。单次 Task 结束不销毁长驻实例；可恢复 OOM 后是否可复用按错误及现有生命周期核对，fatal/internal 错误不能当作已与其他槽位完成硬故障隔离。

master 继续按真实生效槽位预留，不从 DuckDB 线程数反推槽位，不依据待生效配置派发。资源报告需让 master 和运维区分 Worker 总预算、固定模式每槽位额度、原生共享实例额度及配置版本；旧 inventory 的线程/内存字段不能在不同模式下无说明地改换含义。不能识别新策略契约的成员不应被视为已具备相应能力。

### 5.6 验证边界

设计验收分别覆盖：固定槽位不借用另一实例预算及实际 spill 上限；计算和物化辅助连接归同一租约；原生共享中先到长查询、后到短查询及相反顺序；分段调度对后台线程可得性和吞吐的影响；先到查询持有内存时后到查询的完成、spill 或 OOM；取消一个 Attempt 后其他连接继续执行；参数在线更新影响在途 Task、线程实际收敛、内存/spill 降额失败及部分成功后的核对；槽位调整和模式切换与排队、取消、未知派发/发布和输出保留的竞态；实例重建或 master 配置确认失败不误报已生效。

并行度、进程 CPU 时间、DuckDB 管理内存、进程峰值 RSS、spill 与外围磁盘分别观测。固定模式的额度隔离不能只检查 current_setting，原生共享的公平性不能只检查两条查询最终都结束；需观察后来任务的进展和等待。源码路径、配置读取成功、原型测试与平台/容量实测分别记录，不从机制存在推导严格无饥饿、RSS 硬限制或生产容量结论。

## 6. 元信息服务

元信息是独立服务角色，对外采用参考 Doris 的 Catalog → Database → Table/Column 描述与管理能力。服务契约与内部保存、加载方式分离：Doris 用于目录管理和对象接口；内部 Iceberg 表的详细定义以原生元信息文件为权威，外部表代理来源系统。客户端不依赖服务内部采用 SQLite、元信息文件还是远端接口。分区、分桶描述映射 Iceberg 的 PartitionSpec / PartitionField / Transform。本文不展开数据索引或 transaction；表格式原生事务及现有 TX 封装边界仍见第 7 节。

### 6.1 对象模型与权威归属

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

Database 对应现有单层 Namespace；PG database/schema 与业务命名空间的具体映射另行明确，不据同名概念假设语义相同。当前 local/default 命名及目录管理协议见 6.7；目标内置目录不据此改名。外部表代理的本地 ID 与远端对象身份分别表达，不能将名称生成的缓存身份视为远端表删除重建后的稳定身份。

“外部不存”指不持久化维护独立权威表定义，不排除连接配置、必要身份映射和可重建缓存。外部加载采用 Doris 的惰性初始化和连接器访问方式；缓存命中、失效与重新加载不能改变远端权威归属。卸载外部 Catalog 不取得或行使远端文件生命周期所有权。

### 6.2 对外描述与能力契约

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

### 6.3 实现与第三方表适配

目录层借鉴 Doris 管理对象身份、名称、父子关系、连接配置和生命周期。详细表定义经统一加载接口取得：内部 Iceberg 表解析当前元信息入口并加载原生文件，第三方表由连接器读取来源 Catalog/服务或格式元信息，然后映射到统一描述。目录的当前元信息入口需要受控更新，不能依靠扫描目录或挑选最大文件名猜测当前版本。

内部 Iceberg 表的 Schema、PartitionSpec、快照和格式属性只在原生元信息中拥有权威表示；服务可缓存反序列化结果，不建立可独立更新的第二份数据库记录。目录身份和入口的持久化与详细元信息文件的持久化分别负责，修改详细定义走来源原生机制，不能仅修改本地 Table 对象。更换缓存、持久化后端或连接器不改变上述对外描述、能力及错误语义。

第三方表为目标范围，通过 ExternalCatalog 挂接，外部 Database/Table 按需发现。连接器负责名称/身份映射、类型与布局转换、版本获取、能力声明、刷新及来源错误映射。连接器类型和表格式分别表达：同一格式可以通过不同目录来源发现。外部来源保留权威，挂接、缓存和卸载不取得远端数据所有权。无法保真映射的类型、布局或操作明确拒绝或标记限制，不能静默丢弃语义。

### 6.4 分区与分桶描述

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

### 6.5 管理流程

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

### 6.6 固定读取与执行交接

普通元信息描述用于发现、绑定和优化；执行准备通过表适配取得固定读取引用，并使 Schema/布局与该读取上下文匹配。目录服务不维护另一套逐文件可见性状态，Task 不逐文件询问目录服务是否可见。

Iceberg v2 路径为：固定 snapshot → 读取 manifest list → 裁剪并读取相关 manifests → 生成数据文件、适用 delete files 和读取范围 → 形成 Dataset/Task 扫描输入。元信息可在 HDFS 或对象存储中，物理文件存在不代表对该快照可见。一个规划阶段可确定所需固定视图，但不等于一次文件 IO，也不要求全表文件清单一次驻留内存。扫描可并行、缓存或惰性展开；删除信息须由支持的 Reader 正确应用，不能只枚举数据文件就宣称结果正确。

任务重试沿用原固定读取上下文；新提交不改变在途查询视图。固定引用的有效期、释放和文件保留由相应读取契约约束。其他来源按能力提供快照或固定清单及稳定性条件，不伪装成 Iceberg 快照。后续 transaction 可以沿用原生文件元信息描述已提交状态；操作协调与恢复记录属于另一职责，本节不定义其算法。

参考源码固定为 Doris `7126cf65d96ebc43fce0906f51e92c1a2ccf24a6` 的 [CatalogMgr](https://github.com/apache/doris/blob/7126cf65d96ebc43fce0906f51e92c1a2ccf24a6/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、同目录的 InternalCatalog/ExternalCatalog/ExternalDatabase/ExternalTable，以及 catalog/Database；Iceberg `75f9451d9e82500588d3ea075e301810b302a0ff` 的 [PartitionSpec](https://github.com/apache/iceberg/blob/75f9451d9e82500588d3ea075e301810b302a0ff/api/src/main/java/org/apache/iceberg/PartitionSpec.java)、同目录的 PartitionField 与 core/TableMetadata。它们固定本节源码考察依据，不替换既有运行依赖，也不代表整体移植。Doris 的 Tablet、Replica、原生存储版本及数据索引不在本次模型范围。

### 6.7 已实现的首期目录管理契约与目标差距

统一描述与内部提供者的本段实现、v1/v2 兼容及旧数据处理见[元信息服务](../metadata-service.md)。以下保留首期管理契约，未表示 6.1—6.6 全部目标已经落地；当前已接入本地外部 Iceberg/Hudi 的只读目录发现与描述，见[外部目录实现](../external-catalog.md)；HMS/REST/远端来源、外部固定读取执行、分区执行及完整 DDL 仍未实现。Catalog 与 TM 同进程，权威状态仍分别归属。首期沿用本地无分区 Iceberg v2；Catalog 提供目录、命名空间的创建/列举/描述，命名空间属性整体替换及空命名空间删除，表创建/发现/描述/存在性查询。Catalog 改名与卸载维持受限管理。配置描述返回固定类型、管理标志、配置版本和 warehouse；不开放任意连接器配置。

名称由 Catalog、单层 Namespace、Table 三段组成，服务端使用结构化名称；大小写敏感，不做隐式折叠。客户端允许一至三段名称，一段使用显式默认 Catalog/Namespace，两段使用默认 Catalog，默认值为 local/default。各段采用现有 ASCII 字母、数字、下划线、连字符规则，长度 1—128；不支持带点或 SQL 引号标识符。PG 的标识符解析仍归 PG。旧建表自动创建 Namespace 的行为保留。

管理变更的显式 operation ID 在服务 root 内全局唯一，与 TM 操作身份分离；规范化参数、目录变更和成功回执在同一 SQLite 事务提交。同身份同参数重放成功，不同参数报 Conflict；失败不留下成功回执，结果未知通过原身份重放确认。Namespace 属性整体替换，内部 exists 及影响存储位置的 location 禁止设置。最后一个 Catalog 禁止卸载，防止重启隐式重建。目录改名与卸载不得遗留 Namespace、表或事务证据；Namespace 删除不级联，存在表、读写历史证据时拒绝。

表描述返回稳定 table ID、完整名称、格式、所有权、Schema/字段 ID、Schema ID、Catalog revision、snapshot ID、元信息位置和表位置；不扫描 manifest/数据文件，不建立读取 pin。它是观察接口，不能替代 TM acquire 的固定读取契约。首期仅返回已支持的自有 Iceberg 表，所有权不从任意数据源类型推导。外部表注册、表删除/改名、Schema DDL、PG 自动发现、SQL DDL、GC 和 HA 留待后续。

## 7. 内部事务表与外部表访问

内部表的 transaction 由 cspark 自己实现，参照 Iceberg 的不可变数据文件、快照、乐观并发校验和原子元信息发布机制。它是内部表的权威，不以调用 iceberg-cpp 代替内部事务实现。外部表按其已有能力接入，不改变其事务归属。

| 表类型 | 事务及元信息权威 | cspark 责任 |
|---|---|---|
| 内部事务表 | 自有 Catalog 与 transaction | 管理稳定表/字段身份、固定快照、写入集合、并发校验、发布、确认、恢复和拥有文件的回收 |
| 外部事务表：Iceberg、Hudi 等 | 外部表的 Catalog、快照/timeline 与原生事务系统 | 适配固定读取和原生读写；遵守原生冲突、重试、副作用和恢复机制 |
| 外部非事务表 | 来源声明的文件及发布规则 | 固定本次输入、执行读写、说明稳定性和发布条件，不提供表事务保证 |

内部表的数据编码与事务元信息格式是两个维度；可以扩展多种数据格式，首期只实现本地 Parquet。自有快照元信息不声明 Iceberg 格式兼容。详细机制唯一入口为[内部表 transaction](internal-transactions.md)。

### 7.1 与前端、计算的交接

frontend 使用与固定读取视图匹配的 Schema 编译；master 按固定来源规划执行，任务重试不重新解析 latest。多表分别固定来源不表示同一时刻的跨表快照。固定视图不自动保护外部文件，外部适配须说明 cleaner 和保留条件。

master 负责 Task 重试、完整有效 Attempt 选择及结果交接；Worker 执行计算和对应 Writer。内部 transaction 接收选定结果并验证、持久化、封存及提交；master 不解释快照或 Catalog CAS。外部 Writer 的键、分区、分布、索引、副作用和重试限制由适配表达，普通 Parquet 文件不能冒充合法 Hudi 写入。

计算完成、输出发布和表提交成功分别表达。内部表只在 Catalog 原子发布及回执持久化后成功；外部事务表取得原生提交证据后成功；无事务来源按自己的发布契约报告。Query、Task/Attempt、逻辑写入操作和表版本分开关联。相同操作身份核对完整请求，Unknown 先确认，不能换身份重写或清理。

### 7.2 内部事务与 Catalog

内部 transaction 拥有不可变操作日志、选定文件、快照构造及写入恢复流程；Catalog 拥有名称到稳定身份/当前快照的映射，以及原子版本校验、历史引用、操作回执与终态。两者复用同一持久化权威，不新增第二个可写表头。首期沿用既有 C++17 CatalogStore/CatalogClient 的 SQLite 事务实现，通过独立的内部表入口使用自有快照格式。

首期单表单次写入，支持创建空表、append、全表 overwrite、固定历史读取、原身份确认、显式 abort/reclaim。 新内部快照以 manifest 索引引用不可变文件清单，追加及冲突重试复用已有 manifest；Catalog 以不可变 manifest 成员集合及快照关联复用引用索引，不逐快照复制旧数据引用；旧完整列表快照保持可读，详见[内部事务详细设计](internal-transactions.md)。每次提交都校验预期版本；append 遇到明确 head CAS 冲突可刷新最新版本并重用原文件有限重试，持久化候选轮次且保持同一操作身份；overwrite 仍严格检查原基准，冲突不自动 rebase。已提交历史快照及文件保留，不执行快照过期或已提交对象 GC。常驻 PG 支持内部表 SELECT 和受限自动提交 INSERT INTO … SELECT，通过已有 Portal 外部执行接入；CLI 保留全表 overwrite，PG 不提供 overwrite 或多语句事务。具体支持、入口及验证见[内部表使用说明](../internal-tables.md)和[前端详细设计](frontend.md#51-内部表-select-与单语句-insert)。

### 7.3 外部事务表与既有实现

外部 Iceberg 适配复用 iceberg-cpp 的快照扫描、追加、覆盖及原生提交；当前已有自有 SqlCatalog/SQLite 服务原型，它继续作为独立 Iceberg 路径保留，不自动迁移为内部表。其支持范围和验证见[iceberg-cpp 接入](../iceberg-cpp.md)。接入任意远程 Catalog 的写入仍须验证其协议与结果确认能力。

Hudi 适配使用原生 Writer、索引、timeline、marker/finalize 与恢复；当前 COW CLI 同机共享目录的 Worker 写入和统一提交原型保留。普通文件来源走无事务路径。它们的具体限制见[外部表原型](../open-tables.md)，不能从设计推导 MOR、多机或任意外部并发写入已实现。

### 7.4 隔离与扩展边界

内部单表固定读取、单表原子发布、跨表原子提交和跨表一致快照是不同保证。当前没有跨表原子提交、多语句业务事务或全局读时点；PG BEGIN/COMMIT 不自动映射为内部或外部表联合事务。

扩展内部表数据格式时保留自有事务权威，为该格式提供读取和 Writer 校验。扩展外部表时遵守原生协议，不把内部事务强加于外部表。外部读取引用不赋予 cspark 文件删除权。权限和所有权检查贯穿准备、写入、确认与回收。

## 8. Shuffle

Shuffle 职责为中间数据写入、完整发布、存储与索引、范围读取、统计和释放。默认控制能力在 master 侧、数据能力在 worker 侧；第三方实现通过相同契约接入。计算数据路径为 Worker → Shuffle 数据服务 → Worker；master 不常规中转或全量镜像 Shuffle 数据。同机可走本地快路径。

读写契约区分逻辑数据身份与当前位置，并表达 Exchange、生产 Attempt、桶及可独立读取边界。读取范围承接多个桶合并，以及桶内生产者输出或独立段的部分读取；具体实现能力和最小粒度须明确，不假设任意字节范围均可解码。

Worker 对下载并发和输入暂存分别准入：同一数据重试或主位置回退复用原读取许可，完整文件暂存预留覆盖下载到最后一个本地消费者退出。取消及异常须先停止并等待在途读取，再删除私有输入并归还预算；删除失败不能当作容量已释放。消费者输入副本与生产者的有效 Shuffle 输出生命周期分别管理，输入清理不撤销输出选择权威。

master 调度选择有效 Attempt；Shuffle 保存并提供数据及统计；AQE 决定下游读取映射。统计仅将已选完整输出计入有效规模，不合计失败和重复 Attempt。空结果与未知统计分开。

普通 PG 主路径的恢复验证须区分：运行中计算故障、已终结结果交付故障、会话/成员管理的重建。暂停 Portal 时分布式计算可能已终结，不能删除终态记录来模拟运行中崩溃。现有计算恢复入口按持久计划和选中 Attempt 接管；固定 Worker 的恢复证据不自动证明 managed 注册、PG Portal 或 master 会话可恢复。具体边界见[长目标证据](../work-items/architecture-evolution.md)。

自适应读取映射必须在消费阶段首次派发前持久发布，记录原计划身份、产生统计的 generation 与完整选中 Attempt 集合。保存原始计划，恢复通过原选中回执重放变换并核对有效任务定义。历史统计只证明决策来源，不授权复用当前已失效数据；实际派发仍绑定当前有效输出，重试保留已发布读取映射和单调 Attempt。已派发阶段不得以改写任务数替换原身份空间。

任务专属片段的限制应针对本次改写域：当前单输入合并只改写使用共同 Stage 片段的消费阶段及可证明逐行组合的下游；任一被改写阶段含任务覆盖片段时保守拒绝。未改动的生产者覆盖片段不构成全图禁用理由，其定义及输出契约保持，恢复仍用原回执重验候选。Join/倾斜候选保留各自独立限制，不由此放宽。

改变中间消费任务数时，后续依赖引用必须同步调整；整条受影响消费链均须未派发，不能只更新生产者而让旧消费者重复读取合并输出。聚合结果的验收边界继续保留；对可逐行组合的后续阶段可同步重映射，对需要成对分区或新分布的后续操作须另证等价变换。

Hash 等值 Join 的合并必须共同考虑两侧有效物化，保持相同桶集合的成对读取，并证明键类型和哈希布局相容。仅取得一侧统计不足以授权双侧变换；两侧 generation 和选中 Attempt 均须进入决策及恢复核对。倾斜拆分还须表达被复制侧和配对关系，不能当作普通桶合并处理。

广播复用资格来自明确的 Broadcast 读取引用及选中完整块摘要，不能由“多次读取同一路径”猜测。读取和恢复核对均须保持查询、生产 Attempt、文件身份及摘要关联；缓存只复用已验证的不可变 payload，不改变当前有效输出选择。内容不符时保留输入编号交给既有 FetchFailed 修复。

广播 payload 的并发下载归并、字节/条目准入与消费租约属于 Worker 输入准备；容量不足可回退原读取路径。副本清理必须晚于全部本地消费者退出，删除失败不能归还容量。查询关闭沿既有协调围栏组织，不另建来源选择或查询终止权威；payload 复用与节点内 Join hash table 复用分别表述。

任务结束不等于 Shuffle 可释放，查询协调根据依赖及恢复需要组织释放。Worker 失联不直接证明独立 Shuffle 数据丢失；输出不可用时向 master 报告，由执行层组织重算。Shuffle 不决定表事务、Join 策略或任务拆并算法。

## 9. 公共模块与核心抽象

### 表与存储访问

| 模块 | 职责 | 使用边界 |
|---|---|---|
| TableFormat / 表适配 | 固定读取、扫描、Writer 约束、发布和结果确认；内部表交自有 transaction，外部按来源接入 | 按职责服务 frontend、master 和 Worker，外部来源不强制经内部 TX |
| Scan / Split | 将固定文件集合组织成合法读取范围 | master 生成源任务，Worker 执行分配范围 |
| FileIO | 持久存储访问、规范化对象身份及后端能力 | 按需服务表格式、计算及事务模块 |

frontend 获取编译所需 Schema、固定来源引用和规划属性，不要求编译前枚举全部文件。master 按已固定读取视图获取文件与 Split，不改读 latest。Split 策略可配置，文件、范围及格式边界分别表达，不将文件数绑定到 Worker 数；格式适配负责避免遗漏与重复。

完整文件可以组成一个逻辑扫描分区；组织任务时计入存储字节及每文件打开开销，大小未知的来源不能按零字节合并。文件大小只服务规划，不替代固定快照或对象版本的权威。大文件范围须由格式适配证明可独立读取，不能通过多任务重复全文件扫描模拟。Exchange 的桶数独立于扫描任务数。

同一查询的多个合法范围可在同一 Worker 上复用完整源文件副本，保持每个范围自己的读取任务和行袋。副本按固定来源身份、字节及查询隔离，有界准入、并发下载归并、消费持有和查询回收；不足时回退私有读取。该副本沿用查询期源文件不可变约定，不成为来源版本权威，也不替代选中 Shuffle 输出的摘要证明；首次下载仍可为完整文件。

来源适配提供按规范文件/对象身份关联的逐文件统计，来自固定读取视图；远端对象规划不要求 master 使用本地文件系统探测。编译计划不夹带执行时文件清单或统计作为来源权威，master 在已固定读取视图中取得这些规划属性。

格式范围必须随执行图与派发任务持久化，恢复核对范围而不重新取得 latest 或静默退回整文件。Parquet 可按连续行组对应的文件行号区间交接；Worker 在源读取关系上施加范围过滤并移除辅助列。辅助列名字冲突、不可分格式或规划元数据预算不足时保留完整文件任务。范围裁剪和底层网络传输粒度分别说明，不能以计算范围声称已经实现字节范围传输。

### 执行与基础契约

| 抽象 | 定义 |
|---|---|
| Dataset | 上层表式数据身份、Schema、来源及数据转换关系，不要求已落盘 |
| RDD | 下层分区集合、计算定义、lineage 与分区依赖，不包含某次执行状态 |
| Exchange | 显式数据重分布，具有独立方式、键语义和目标布局 |
| Stage | 按分区展开、具有输入输出边界的一段连续计算 |
| 逻辑 Task | 由逻辑分区确定的工作及输入输出要求 |
| 物理 Task | 可派发的具体读取范围、计算片段和输出契约 |
| Attempt | 某个物理 Task 的一次实际执行 |
| 物化结果 | 有效输出块、来源身份、位置及统计，与计算定义分开 |

Dataset、RDD 与 Stage 不固定一一对应。文件、Split、RDD 分区、Exchange bucket、物理块、Task、Worker 和槽位不能混为一个“分区数”。各 Exchange 独立表达布局；任务读取规格与桶数分开，支持默认一对一以及语义合法的拆并。拆分聚合或 Join 时所需额外合并、复制或配对必须进入计划。

公共库还包括类型、Schema、表达式、稳定身份、自有计划及版本化任务/结果契约。类型、函数、存储、表格式和安全能力通过明确接口扩展；不预先冻结插件 ABI。类型/函数同名不代表跨 PG、DuckDB 与 Shuffle 的比较、Hash、NULL、排序、时区或溢出语义相同。不确定、副作用或非确定性计算的重排及重试受语义约束。

### 9.1 分布式计算模型：已确认决策

本节按 2026-10-24 确认的分层更新目标契约：采用一套计算模型，Dataset 与 RDD 必须分层。Dataset 采用表式数据抽象，RDD 采用 Spark 式分区计算抽象；这不表示移植 Flink 运行时、任意对象 RDD API 或现有产品 API。当前源码已接入两层定义和单一规划链路，具体实现及验证以[本轮交付](../work-items/dataset-rdd-framework.md)为准；实现映射及工作分解见[计算框架收敛计划](../development/distributed-compute-plan.md)，历史 M02 证据只属于原制品。

```text
固定来源与已绑定计划
  → Dataset / 数据转换图
  → RDD / 分区计算与依赖图
  → 按 Shuffle 依赖划分 Stage
  → TaskSet / Task
  → Attempt 与输出选择
```

Dataset 描述表式数据的身份、Schema、字段及来源，Operator 描述 Dataset 之间的数据转换。源 Dataset 引用固定读取上下文，派生 Dataset 引用唯一生成端口；一个 Dataset 可以被多个转换引用。Dataset 不拥有执行分区数、父分区映射、任务或实际物化文件。

RDD 描述如何按分区完成计算：分区集合、分区计算定义、父 RDD 依赖、输入输出端口及分区映射。RDD 可引用执行所需的记录描述和稳定字段，不是无类型字节流；这些记录描述由 Dataset 规划派生，不成为另一份表元信息权威。源 RDD 取得固定来源拆分，派生 RDD 持有分区计算及 lineage。RDD 定义不包含 Worker、Attempt 或当前物理输出位置。

Dataset 到 RDD 是分布式规划，不是把一个类改名。一个数据转换可以规划为多个 RDD 计算节点，也可以与相邻转换共同生成片段；两层身份通过规划映射关联，不要求一一对应。计算定义只有这一条主链路，不长期保留按版本切换的两套图编译器；版本化序列化不等于两套内部模型。

| 对象 | 权威内容 | 不应包含 |
|---|---|---|
| Dataset | 表式数据身份、Schema、固定来源或生成端口 | 执行分区、Task、Worker、Attempt、运行状态 |
| 数据转换 Operator | Dataset 输入输出端口、转换语义及语义约束 | 父执行分区映射、调度放置 |
| RDD | 分区集合、分区计算、依赖与执行端口；执行记录描述 | 可变表目录、资源预留、有效输出位置 |
| Dependency | 父 RDD 与子分区所需父分区，依赖性质 | Worker 和 Attempt 选择 |
| Exchange | 显式分布转换、键语义、目标布局与输出要求 | 算子业务语义、调度状态 |
| Stage 定义 | RDD 连续计算片段、边界读取、任务展开与输出契约 | 当前执行轮次、重试历史和物化位置 |
| Task | 一个 Stage 输出分区的固定工作及输入输出契约 | 某次执行的节点和观测状态 |
| Attempt | 一次 Task 执行身份、节点绑定及运行状态 | 改写 Task 的计算语义 |
| 有效物化结果 | 已选 Attempt 的完整输出、位置、摘要与统计 | 另一份计算定义或输出选择策略 |

多输入、多输出、分支与共享引用是图能力，不依赖新增特定算子；是否共享实际执行由规划明确，不由引用次数隐含决定。算子和类型按需扩展。正常 PG 通过 BoundPlan v4 输出来源契约和组合式类型化算子图，列绑定只引用直接子节点稳定字段 ID。公共 OperatorContract 集中声明节点元数和 Source/Partition/Keyed/Global 作用域；master 生成显式分布要求，Worker 只构造对应 DuckDB 原生算子。当前 Sort/Limit 为 Global，通过 Gather 形成单任务，局部计划和保存执行计划均校验计算域。PG 物理 Sort/Join 的隐含顺序不传递为全局 SQL 保证；分析阶段保存语义排序键，在 Limit 前显式建立排序。扩展位置与验收要求见[算子扩展开发说明](../development/operator-extension.md)。

### 9.2 Dependency、Exchange 与 Stage：采用 Spark 机制

RDD 层沿用 `Dependency`、`NarrowDependency.getParents(child_partition)` 与 `ShuffleDependency` 的组织方式。窄依赖不限于一对一，必须明确子分区的父分区集合并保持计算域；多输入不是 Shuffle 的充分条件。跨分区重新组织数据时由规划生成显式 Shuffle 依赖，不能用任意父分区映射掩盖宽依赖。

Dataset 转换描述语义和分布要求；RDD 规划选择可满足要求的依赖和 Exchange。StagePlanner 只沿已确定的依赖生成阶段：窄依赖在同一 Stage 内组织计算，Shuffle 依赖形成边界，最终结果形成结果 Stage。不能因某个节点名为 Join、Aggregate、存在多个输出或执行时需要阻塞，就额外切一个 Stage。

Exchange 的分布语义与具体传输方式分开。Hash 与需要跨分区收集的 Gather 在 RDD 图中明确数据交换依赖；Broadcast 的生产准备和完整数据分发须有独立明确契约，不强行解释为 Hash Shuffle，也不能因为消费者含 Join 就切分。Stage 规划消费该依赖契约，不分析业务算子名。

执行分区、源 Split、Exchange 桶、物理输出块、Task 与 Worker 槽位分别表达。依赖负责 RDD 分区关系，Task 读取规格负责物理输出引用，运行绑定再补选中 Attempt 和位置。数据依赖不提前指向某次执行。

节点内局部阻塞、临时物化和必要语义验收由 Worker 执行适配承担。溢出等错误不得被后续过滤掩盖；当前实现若依靠额外 Stage 保证该语义，须先补齐等价的 Stage 内执行/验收能力，再迁移并验证，不能直接删除旧围栏。该实现差距不改变目标 Stage 规则。

纯计算的共享引用可以按明确规划重复展开或共享；副作用、非确定性与重试须遵守原语义。Stage 规划不申请资源，不选择 Worker，不因下游运行失败修改 RDD 定义。

同一固定 RDD 输出的相同 Exchange 契约（种类、桶数和字段键）使用同一 Exchange 身份及生产 Stage；不同来源输出或分布要求不得合并。各消费者保留自己的读取端口和父分区映射，共享生产不等于合并消费次数，分支汇合必须保留袋语义。已完成的独立分支可继续使用其有效输出；修复只补缺失生产任务，并沿原图重新绑定选中 Attempt，不按消费者数量重复修复共享生产者。

固定图基线与自适应演进分开：不将现有 AQE 的拆并策略或旧布局当作基础 RDD/Stage 的划分前提，不删除或停用已有 AQE。先前切片的“AQE 后置”只限制该次实施范围；长线按第 4.5 节逐步迁移，不永久冻结计划能力。

### 9.3 计划下发与 DuckDB 交接

确认采用：master 决定分布式物理计划，DuckDB 决定计算片段内部的局部物理实现。Task 携带可序列化的类型化局部计划及输入绑定；不规定必须将计算转回 SQL。DuckDB 原生对象在 Worker 本地构造，不跨进程发送绑定了连接、目录或函数指针的内存对象。

```text
PG 编译与自有计划适配
  → master：固定来源、分布要求、Exchange、Stage 与分区任务
  → 序列化局部计划 + 本任务边界输入 + 输出契约
  → Worker：本地输入/字段/函数绑定
  → DuckDB 原生逻辑计划
  → DuckDB 局部优化、物理计划生成与执行
  → 按计划将输出交给 Shuffle 或结果发布
```

master 固定任务读取范围、分布式依赖、计算语义、字段类型和输出 Schema/分布。DuckDB 可以选择本地算子实现、做保持契约的局部优化并管理向量化、线程、内存与 spill，但不能改变输入范围、全局 Exchange 或输出分布契约。Worker 内部绑定不是重新选择全局业务表、快照或 SQL 语义。

#### DuckDB v1.4.3 源码核对结果及待验证限制

以下约束来自 v1.4.3 源码核对。2026-10-22 已通过官方动态库及匹配头文件的原生扫描、过滤、投影、聚合入口聚焦验证，见 [M02 实施进度](../work-items/M02-progress.md)；这些入口证据不代表 M02 的 SQL 主路径迁移及完整验收已完成：

- `LogicalPlanStatement(unique_ptr<LogicalOperator>)` 可以包装 DuckDB 原生逻辑算子树；其 Binder 接收已经具备必要类型和绑定的计划，不替我们补全任意未绑定表达式。
- 对象形式的 `Connection::PendingQuery(SQLStatement)` 可以进入 Planner、逻辑优化器、`PhysicalPlanGenerator` 和 Executor。优先验证这条完整生命周期路径，不绕过 ClientContext 直接驱动裸物理算子。
- Worker 适配器必须处理扫描函数及其 bind data、稳定字段到 ColumnBinding 的映射、标量/聚合函数解析、类型和空值语义、根输出类型。计划根 Schema 必须与分布式契约核对。
- `LogicalPlanStatement::Copy()` 与 `ToString()` 未实现；普通 Prepare 流程、查询验证及某些扩展重绑定路径可能触发复制。不得将当前 `duckdb_prepare(SQL)` 原样替换后就宣布接通，也不能忽略扩展配置对路径的影响。
- 该 Binder 默认生成 `col0` 等结果名；字段身份、别名和可空性须由适配层及输出校验明确衔接。
- `PendingQueryResult` 提供执行推进和结果读取；连接 `Interrupt()` 走 ClientContext 的中断状态。必须实测任务级取消、连接复用及异常清理，不能从源码入口存在直接推广为所有阶段均可取消。
- M02 使用 checksum 固定的官方动态库及同版本源码归档头文件，`bootstrap_duckdb.py --cpp` 可重现安装。原生桥接明确依赖该版本的 Connection/DataChunk C 句柄表示；不是稳定 ABI，也不由本机链接成功推广到其他平台。当前原生运行验证为 macOS ARM64；Linux 此路径未验证。
- 普通入口承接一个逻辑计划根及查询结果，不自动支持任意多根、多输出执行图。由执行规划与适配层实现所需输出根/Sink，运行时按端口发布。具体方案须通过验证后确定。
- v1.4.3 的右侧嵌套 Union 在隐式插入顺序保留的流式收集路径中复现少行，最小原生计划及同形 SQL 均可复现。cspark 对含 Union 的原生查询仅在本连接、本次执行期间关闭隐式插入顺序保留，继续流式返回；显式 ORDER BY 和 DISTINCT 语义保持，结束/失败/取消时恢复原连接设置，其他 Task/连接与共享实例设置不变。先前完整物化规避已撤销，不重排分布式图或增加 Stage，也不承诺 RDD 输入行序。根因、测试和适配边界见[Union 流式修复](../work-items/union-streaming-fix.md)。

原生 Relation/语句对象也有不经完整 SQL 文本解析的构造路径，但不等价于已绑定逻辑计划。不要为了方便把已确认的直接计划接入目标悄悄退化为 SQL 字符串生成；如果主路径遇到实际阻碍，先提交精确源码、错误和可复现证据，再说明适配选项。

### 9.4 分区读取与物化绑定

分区读取分两层：规划层表达逻辑要求，运行层选择和绑定实际物化输出。

| 读取种类 | 规划描述 | 运行绑定 |
|---|---|---|
| Source | 固定来源与合法文件/Split 范围 | 本次任务可读取的精确对象或范围 |
| Shuffle | Exchange 身份、目标桶及所需生产者范围 | 当前有效生产 Attempt 的完整输出块、位置与校验信息 |
| Broadcast | 广播输入身份、完整输出集合要求 | 有效完整数据的位置与可用性 |
| Gather | 要求汇入的逻辑分区集合 | 对应有效输出块 |

读取规格按输入端口区分，不以扁平文件列表和 `left_input_count` 代替一般输入模型。Exchange 桶、RDD 执行分区、物理输出块和 Task 数量分开表达；第一版按固定计划工作，不实施 AQE 拆并。格式不支持的任意字节切分不得伪装成合法读取范围。

物化绑定在派发前根据已选择的完整输出生成。输出丢失后沿同一计算图和分区映射重算必要生产者，再重新绑定位置；Dataset/Operator 与 RDD 定义不因某个 Worker 失联而改写。原有查询快照、尝试编号、取消围栏、Stage 轮次和恢复预算继续生效。

### 9.5 输出与执行管理的界限

输入/输出数量、端口 Schema、输出分布、消费关系及是否形成任务边界，由执行计划决定。调度器只执行这些工作定义，不能重新解释 SQL 操作或自行发明多输出策略。

每次物理执行以明确端口报告候选输出。计划指定的必需输出完整发布和验收后，master 才能选用该 Attempt；不得把同一 Task 不同 Attempt 的输出混在一起。表发布由相应适配承接，内部表以自有事务回执为准、外部事务表以原生提交结果为准，不把 Task 成功等同于表写入成功。分布式状态及资源占用不进入 Worker 本地算子定义。

中间交换、查询结果和表输出是计算输出的不同用途。中间数据由 Exchange 与读取依赖声明，查询结果由指定 Stage/端口声明，表输出另有目标字段和写出验收契约；不以专用计算算子枚举替代输出用途。纯字段映射可以在末端分区片段内完成，不能仅因写文件额外产生 Gather 或 Stage；需要重分布时仍由显式依赖表达。计算推导的可空性与目标列非空约束分开，目标约束在候选写出时验收，不向优化器提供未经证明的非空事实。

任务候选输出、作业有效输出交接和表事务提交是不同完成边界。表写任务完成后，master 验收并交接选中 Attempt 的文件；表适配获得提交确认后，查询服务才报告写入成功。输出发布后的核对与读取不得重新授权计算。此分工参考 Spark v4.0.1 的 [ResultTask](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/ResultTask.scala)、[FileFormatWriter.writeAndCommit](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileFormatWriter.scala) 与 [FileCommitProtocol](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/internal/io/FileCommitProtocol.scala)；cspark 的表事务仍由现有来源适配负责，不将 Spark 文件提交等同于通用数据库事务。

### 9.6 关系示例与接口职责

以过滤后的 A 与 B 按 k Join 后再按 k 聚合为例：

```text
D_A → Filter → D_AF → Hash Exchange X ─┐
                                     Join → D_J → Aggregate → D_R
D_B ───────────────→ Hash Exchange Y ─┘
```

X/Y 的键语义与布局相容时，分区 Join 可消费相应桶；若 Join 输出保留了按 k 的合法分布，后续按 k 聚合不必机械增加一次 Shuffle。若条件不满足，则由分布式规划补上所需 Exchange。采用 Broadcast 方案时，由计划改用完整小侧输入的消费关系，不由 Worker 自行切换全局策略。具体算子组合仍须满足函数及聚合语义。

| 职责接口（名称不是 ABI 承诺） | 输入 → 输出 | 所有者 |
|---|---|---|
| 校验数据图 | Dataset/Operator/端口/Schema → 合法性或明确拒绝 | 公共 plan |
| 规划分区计算 | 数据图 + 固定来源 + 分布要求 → RDD 图与依赖 | master 规划 |
| 校验分区计算图 | RDD/分区/依赖/执行端口 → 合法性或明确拒绝 | 公共 plan |
| 查询父分区 | Dependency + 子分区 → 父分区引用 | 依赖定义与 master 规划 |
| 划分阶段 | RDD 图及已确定的交换依赖 → Stage DAG 与局部计划 | master 规划 |
| 展开任务 | Stage + 分区 → 局部计划引用、读取规格、输出契约 | master 规划 |
| 绑定输入 | 读取规格 + 当前有效物化结果 → 实际输入 | master 执行管理 |
| 构造和执行本地计划 | 局部计划 + 绑定输入 → 候选端口输出 | Worker / DuckDB 适配 |

参考源码：[Spark Dependency](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/Dependency.scala)、[DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[ShufflePartitionSpec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/ShuffledRowRDD.scala)、[DuckDB LogicalPlanStatement](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/parser/statement/logical_plan_statement.hpp)、[逻辑计划绑定](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/statement/bind_logical_plan.cpp)、[ClientContext](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/client_context.cpp)、[PendingQueryResult](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/pending_query_result.cpp)。

## 10. 角色间交接与状态归属

| 交接双方 | 契约内容 |
|---|---|
| frontend ↔ Catalog / 表适配 | 表身份与定位、匹配 Schema 和固定读取上下文 |
| frontend ↔ master | 自有计划与上下文、查询身份、状态、结果、取消和释放 |
| master ↔ Worker | Task/Attempt、输入读取规格、计算片段、输出契约、状态和输出声明 |
| Worker ↔ Shuffle | 数据写入、完整发布、范围读取 |
| master ↔ Shuffle | 输出位置、与有效输出对应的统计、可用性和释放 |
| master ↔ 表适配 | 已验收有效写入结果、发布或原生提交结果 |
| 表适配 ↔ Catalog / 事务系统 | 内部表自有快照与原子提交；外部来源的原生版本、发布、冲突和结果确认；既有 Iceberg 经 TM 调用 Catalog 条件提交 |

Worker 可对保持逐行语义的单输入片段按完整文件的就绪顺序消费，并以有界未确认文件数衔接下载与计算；输出仍须整份 Attempt 完成后原子发布。聚合和 Join 必须保留跨批全局状态，不能逐文件执行后直接拼接。输入额度归还以成功删除或所有权移交为前提，下载失败/取消须先停止并回收所有读取线程，再撤销任务输出。

协议会话和 PG statement/Portal 归 frontend；集群、查询、阶段和调度运行状态归 master；本地连接与执行资源归 Worker；中间数据归 Shuffle；名称与定位归 Catalog；内部表快照和业务事务归自有 Catalog/transaction；外部事务表以其原生系统为权威，适配保存协调与恢复记录。保存引用不意味着取得对方状态的管理权。

用户身份与权限上下文贯穿编译、元信息、数据访问和提交，路由或适配不能绕过权限；明文凭据不进入计划、任务及诊断。具体身份系统接入由实施者细化。

## 11. 基本原型的协作链路

1. 客户端连接 frontend；frontend 结合 Catalog 与来源适配获取固定上下文，复用 PG 编译并转换自有计划。
2. master 接纳计划，形成 Dataset 数据图，再按固定来源规划 Split、RDD、Stage 和任务，将就绪工作交调度。
3. Worker 使用独立 DuckDB 连接执行计算片段，完整发布候选输出并报告。
4. master 验收并选择有效输出，推进下游；需要自适应时调用规划模块，按新读取规格继续调度。
5. 只读结果经 frontend 返回。原型允许最终结果物化后分批读取，不要求跨阶段流式执行。
6. 写入查询将 master 选定的有效结果交来源适配；按其发布契约确认结果后才能向客户端报告写入成功，内部表须取得自有持久回执，外部事务表须取得原生提交证据。
7. 计算完成、结果消费完成和资源释放分别表达；取消先停止后续派发与重试，再组织在途取消和安全清理。

最终输出已经满足返回语义时，交付层应直接承接已验收 payload，避免为交付再次执行同义计算。结果端口与中间端口分开读取；普通结果只取得计划指定的结果端口，写表仍承接完整写入清单。优化不得绕过取消与发布的共同终态边界、持久发布回执或消费租约。单文件可复用编码内容；多文件结果的渐进获取须另有明确的读取、保留与恢复契约，不能把集中下载称作流式交付。参考 [SparkPlan.executeCollect/executeToIterator](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) 对集中收集与分区迭代的区别。

游标消费与整文件下载须明确交付方式并纳入提交身份；不得把清单当成 Parquet 暗中替换下载接口。分区结果由同一个查询发布回执承接有界清单及其 payload 指纹，恢复须确认全部文件，查询消费租约覆盖文件存活。逐分区读取保持已有批次与重放契约；已发布后消费失败不能倒退为执行取消，也不能丢弃部分行后重算并重复返回。

游标打开下一分区前，须先把连接/流对象交给关闭与过期处理的取消入口，再启动可能访问文件或绑定计划的查询。取消检查覆盖初始化、取块及返回行/批次边界，关闭须等待消费线程退出后才能释放文件；底层数据库或文件系统调用不承诺固定中断时延。

交付层可以接管自身独占、已关闭的私有下载文件，减少重复存储；此行为转移 inode 所有权，须与面向外部或仍可能修改的文件复制发布区分。接管不得覆盖目标，同步文件及目标目录后才能清除旧名称；目标可见后的不确定错误保留并确认。恢复应处理中途留下的别名，不能把多链接文件当成新的独占输入。该优化不能代替查询间的磁盘容量准入或远端结果保留契约。

结果 payload 暂存应按服务共享预算准入，覆盖在途传输和消费保留期；失败重算留下的旧文件在实际删除前仍计占用。完整候选申请应在下载前完成，不能先写一半再发现共享额度不足。结果已读到 EOF 或关闭游标不等于文件已清理，清理成功后才归还；清理不确定保守保留额度。消费持有的结果不应造成执行线程无限等容量，容量不足可明确拒绝，由消费者释放后重新提交。共享预留、文件系统剩余空间和实际物理占用分别表达，历史会话与其他用途应有独立覆盖说明。

文件撤销与删除须分开：撤销后禁止新传输，已有发送者持有 payload 至文件读取结束。清理未排空时不能删除文件或归还相关磁盘额度；最后一个发送者退出后可通知所有者重试清理。通知在传输锁外执行，失败保留可重试状态，不得把网络发送完成等同于查询消费完成。 输出完整性元数据读取和建立结果保留前的原文件校验，同样持有任务文件寿命：查询关闭先拒绝新读并取消既有读，所有读者退出后才能删除任务目录，不能仅保护网络发送而忽略服务端摘要计算。

远端结果消费所需的输出保留须独立于计算任务注册表：只接受已成功输出的完整身份与指纹，保留额度有界，具有续租、显式释放和无人续租回收。任务查询关闭可以清理普通文件而不删除仍有消费保留的 payload；保留不占计算槽，也不能使已发布选择变成重新执行授权。进程代失效、期限届满或释放后的引用必须拒绝，不能暗中复活或跨代重新解释。

新的结果生命周期协议必须由 Worker 明确通告，不能仅由普通 Task 协议版本推断。查询在实际提交前确认选中节点具备所需能力，缺失须明确失败且不自动换交付方式重提；能力事实可按进程代有界缓存，不成为成员、选择或租约权威。能力改变应以新的进程代承接。

远端结果发布须通过原查询的持久回执，明确清单模式并绑定有效计划全部结果任务的选中 Attempt、输出序号、端点/进程代、大小与摘要。恢复可确认该选择的持久事实，但必须与远端 payload 当前可消费性分开表达；不能把清单路径当成本地 Parquet，不能在消费部分行后因远端失效重新执行并重复交付。 发布前准备远端保留时的明确输出不可用可交 DAG 按原选择身份失效重算，使用同一 Attempt/失效预算；本轮未发布保留须先撤销。容量、身份冲突和畸形协议不应当作输出丢失重算；准备与不可逆发布须分开。

正常游标可以逐分区把已选远端 payload 拉入本地受控暂存，每个分区完整校验后再消费，流关闭并成功删除副本后才能归还本地额度。单分区仍须可容纳，跨分区继续使用同一批次序号与失败保留；丢失响应重放不能重新获取/重算。服务消费续租和远端输出续租须分开，无人消费不得因后台续租无限保留；无法确认的远端释放保持其原所有者计账，由保留期限兜底，本地清理成功不等于远端物理删除已确认。

取批的分区准备时长不得隐含要求前端延长普通 RPC 连接超时。可以将取得工作交给有界异步池，控制请求以同一序号轮询 Pending；每游标只允许一个在途取得，轮询不重复执行工作或推进序号。未领取响应与重放缓存共享不可变编码值，关闭/过期后不得交付迟到工作结果，所有回调须在服务所有者销毁前排空。

消费错误须与查询执行终态分开，并在有界响应中保留明确错误类型到前端。错误响应不能冒充空批次或 EOF；游标失败围栏应由错误状态决定，不能因消息为空失效。同一次失败的重试保留类型，最后已成功响应的重放仍按原序列契约处理。

游标对象销毁也须结束分区持有，先关闭节点内读取流，再调用分区清理；不能仅依赖调用者显式关闭。清理失败不得提前归还额度，显式关闭后的失败可在对象销毁时再尝试，最终仍由查询目录清理承接。

结果目录删除及清理诊断读取不得持有服务全局查询锁。清理前应在锁内固定查询身份并阻止新消费，锁外执行 I/O，完成后再确认删除并归还额度；同查询清理须互斥。部分删除或失败后的重试不能重新开放游标，也不能提前确认释放成功。

运行时 Join 策略切换可复用已完成 Hash 物化，以完整块集合构成右侧广播读取，保留左侧不重叠桶读取及原生产者身份；无需为了改变消费策略重新发布父输出。决策须基于双侧完整有效统计并在首次消费派发前持久绑定，恢复明确区分合并与广播变换，不能仅依据保存的新计划绕过决策证明。压缩文件字节、行数、复制量和节点内解码内存是不同成本，文件规模阈值不能证明实际 hash table 容量。

读取策略变化与任务合并具有不同的证明条件。若左侧每任务的 Join 行袋保持不变，广播变换可以保留其后原有聚合、输出 Exchange 和消费拓扑；不得为了复用合并实现而删除或融合聚合验收边界。支配输出的 Join 及其输入须明确验证，绕开 Join 的行分支不能因右输入复制而增加结果。任务合并或倾斜拆分改变行的任务归属时，仍需另外证明分组完整性或建立再聚合。

现有 AQE 实现中，Join 后的聚合通过独立物化边界保持原有计算域；这是待适配的现有布局，不是第 9 节固定图框架的 Stage 划分规则。当前恢复与决策证明仍须遵守原布局：拆分只作用于逐行 Join，聚合消费者将每个旧生产任务的引用展开为全部替代任务，收齐后再计算。按 Join 键直接进行的最终聚合也必须保持该边界，不能假设存在后续合并。此方案增加中间物化读写，不改变聚合表达式、任务域或精度验收位置；历史融合计划没有相应证明时保持原布局。

按生产者块拆分单侧倾斜桶时，拆分侧块必须全覆盖且互斥，每个子任务完整复制另一侧同桶，保证每个原匹配行对只有一个归属；桶号、Join 键与读取集合须由公共计划校验器重验，不能只依赖优化器自称正确。单块不能细分时保留原块，不重复全读冒充拆分；复制量及任务/元数据增量均有界。阶段后还有聚合、Exchange 或分支时须补齐相应的重映射与再聚合证明，否则保持原布局。参考 [Spark OptimizeSkewedJoin](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/adaptive/OptimizeSkewedJoin.scala)。

输入失效报告须属于当前查询并包含对应远端输入，再按有效任务定义定位生产者。修复后的选中 Attempt 与物化 generation 推进后，旧请求携带的输出 key/owner 不得使新选择失效；新增 AQE 任务沿用同一规则。

AQE 改变某个 Exchange 的生产任务集合时，布局登记须在新任务派发前与有效计划同步；只更新输出 tracker 而保留旧生产任务名单，会拒绝合法的新输出引用。布局更新不承接位置或 Attempt 选择权威；退役状态不能通过重建布局复活。

双侧都倾斜时，同桶的左右块组须完整配对；允许相同左组随右组重复读取，但不同左组互斥，每个左组关联的右块须完整且互斥。这样以块集合即可证明匹配对的唯一归属，无需在校验层展开行或全部块对。复制成本应同时计入左右两侧，任何缓存命中不改变逻辑配对的完整性要求；恢复按原决策版本重放，不能以升级后的启发式重新解释历史拆分。

拆分生产任务后，可以让其直接消费者保留原任务边界，将每个旧生产引用展开为全部子任务的同端口/桶引用。这样后续聚合仍先收齐对应完整行袋再计算，不需要把不同子结果误当作独立最终分组；已有 Hash 分发保留桶域，所有新增生产者的相同桶都必须参与读取。直接消费者输出任务身份不变时，更远下游不必改写。生产阶段若自身已包含聚合，不能套用此行袋证明，须另建部分/最终聚合及精度、NULL 与验收证明。

扫描目标应由固定文件/对象规模、打开开销和期望并行度共同决定，并与 Shuffle 桶数分开。整文件分组与格式合法范围使用同一来源目标，未知大小不能视为零；不可拆或无元数据时明确回退，不为满足期望数复制扫描。策略只影响物理规划，实际任务/范围应保存供恢复，不因服务重启配置变化而重选。目标大小、实际扫描任务数、读取范围及传输字节分别记录，避免把规划提示当作 I/O 或资源硬上限。

一个查询可以在不同未派发阶段连续自适应；每次变更都须以前一有效图为基线，持久绑定原计划、前序记录和前序有效图，并重验本次来源证明。恢复按提交顺序重放完整前缀，不能只读取最后一个新计划或跳过缺失版本。历史物化副本只用于决策证明，不能成为输入复用权威；实际选择仍由 Tracker 管理，恢复仍依赖持久回执。记录和证明保留须有界，达到上限后沿当前有效图继续执行，不改已经运行的阶段。

来源范围提示应独立于默认扫描目标采集，使较小配置目标也能使用合法行组边界。每个固定来源的提示总量须有界；单行组、超预算或缺提示的文件仍可整文件扫描，不能为了满足任务数提示伪造范围。提示预算只约束保留的规划元数据，不等同于 footer 查询内部内存或来源访问次数上限。 来源适配中的多个本地 footer 查询可共享一个短生命周期元数据会话，收集完成后一次交接提示；中途失败不能发布部分来源提示，也不改变固定文件与行数。

Shuffle 文件读取应同时限制节点总并发和来源端点并发，并原子准入，避免等待某端点的请求占住全部全局许可。失败回退须释放原端点额度后按实际备用端点重新申请；许可覆盖必要的完整性校验，普通读取和共享副本首次下载使用同一限制。逻辑消费字节、许可等待、文件传输及校验成本分别解释，不能把等待时长归为网络性能或把通告端点身份等同物理主机。

可取消的输入与结果准备路径须把取消传递到完整性校验内部，在有界读取块之间检查，不能只在网络下载时响应。取消不得返回部分摘要或被误报为坏块；底层正在执行的文件系统调用不保证可中断。提交发布后的恢复确认仍须遵守原有终态和回执规则。

正常结果交付可移交本次执行已验证且完成持久发布的不可变文件列表，避免重复扫描完整 payload；该列表不是独立持久权威。进程恢复仍从耐久发布记录核对文件与摘要，失败或不确定发布不得交付进程内列表。

本节只定义协作，不规定源码迁移步骤，也不意味着原型必须立即支持全部 SQL、AQE 或写入能力。

## 12. 范围与实施时细化事项

基本部署先单 master，多 frontend、多 Worker；Catalog/内部 transaction 可合并部署，外部事务表另按适配部署。高可用、多 master 所有权、客户端断线恢复、自动扩缩容、复杂公平调度、推测执行、完整协议兼容和跨表事务均不作为基本原型前置。

以下由实施者在不改变职责边界的前提下细化：库与语言接入、固定参考版本、具体类和字段、传输及编码、持久化后端、缓存一致性机制、读取格式、资源阈值和验证方案。第三方支持范围需核实；不以设计参考代替实测兼容或容量证明。

既有重试、取消、恢复与写入能力属于实现资产，本文不授权删除或扩大它们，也不以恢复专项设计为所有正常链路的前置。

## 13. 文档维护与交接

本文维护架构、语义不变量与跨层交接契约，不维护逐卡实施计划或实时能力矩阵。版本化章节定义该版本引入的契约，不代表当前能力上限；当前支持范围统一见[能力矩阵](../development/sql-capabilities.md)。实施者先读本文及仓库 AGENTS.md，再核对实际代码与本次授权范围，自行制定实施切片。调整角色职责、状态归属或跨模块语义时更新本文，不追加并列总体设计或互相覆盖的补充段落。

- [使用与协议索引](../README.md)：当前入口、接口、依赖和限制；现有协议不是目标架构的上限。
- [研发路线图](../development/roadmap.md)：阶段、依赖与验收条件，不自动授权实施。
- [开发进展](../development/README.md)：当前工作、下一步、待办与阻塞；任务开始和结束时更新，不将设计目标直接视为开发排期。
- [实现与验证索引](../work-items/README.md)：对应制品的历史交付与证据，不作为新任务授权。
- [历史资料](../history/README.md)：过往路线、能力盘点与验收，只用于追溯，不规定当前目标或实施顺序。

成熟设计参考入口：[PostgreSQL 协议](https://www.postgresql.org/docs/17/protocol.html)、[Doris CatalogMgr](https://github.com/apache/doris/blob/branch-3.0/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java)、[Spark DAGScheduler](https://github.com/apache/spark/blob/v4.0.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)、[DuckDB 实例与连接接口](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb.h)、[Iceberg TableOperations](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/TableOperations.java)。这些是参考机制入口，不是新增或变更依赖版本的指令。

<a id="cumulative-window"></a>
### 累积窗口与函数补齐边界

实现：LocalPlan v10 在既有窗口字段布局追加 WindowRows/WindowRange，均表示 UNBOUNDED PRECEDING 到 CURRENT ROW，前者按行位置，后者按完整排序元组的 peer 边界；WindowAggregate 仍表示完整分区，可携带排序要求。偏移、GROUPS、EXCLUDE 不得近似成上述 frame。分区/排序键使用类型化表达式、方向和 NULL 顺序，保留 child 字段身份、类型和 NULL 性，再追加聚合结果；COUNT 非空，其余可空，STDDEV_SAMP 沿已有 DOUBLE 结果契约。master 共用现有完整输入 Gather 证明，Worker 绑定 DuckDB 原生窗口，未新增并行计划、调度体系或窗口 AQE。

机制依据为固定 Spark v4.0.1 [WindowExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExec.scala) 的完整分区与 growing frame，以及 [WindowEvaluatorFactoryBase](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowEvaluatorFactoryBase.scala) 的 RowBoundOrdering/RangeBoundOrdering；这里只迁移无偏移累积边界。ROWS 排序存在 ties 时，SQL 未定义同值行内部次序，不能伪造稳定行身份或据此承诺跨引擎逐行完全一致。

目标：继续按实际 case 检查函数、类型与关系算子。通用 UDF 注册/分发并非普通内置函数白名单扩展；GROUPING/分组集需要分清真实 NULL、汇总产生 NULL 与 grouping mask，标量子查询需维护零行 NULL、单行值和多行报错，不能用普通 Join 近似。上述公共语义须保持明确的输入域和求值契约；共享根与消费者的物化边界见[CTE契约](#cte-two-step-authorized)。验证范围见唯一交付记录，不将小型原始 case 结果视为完整 Spark 能力。

<a id="ranking-family"></a>
### 多排名结果的独立身份

实现：LocalPlan v11 追加 WindowDenseRank/WindowRowNumber；与 WindowRank 一样完整保留 child Schema，再追加一个非空 BIGINT。adapter 用 PG 绑定的函数身份区分 RANK（peers 同值、留间隙）、DENSE_RANK（同值不留间隙）和 ROW_NUMBER（逐行编号）。同一 PG WindowAgg 的不同排名函数转换为依次保留输入字段的窗口节点，各有独立字段 ID；重复引用同一表达式复用其结果字段。所有结果完成后再应用 PG 顶层条件，不提前缩小其他排名的输入域。Worker绑定固定DuckDB原生WINDOW_RANK_DENSE/WINDOW_ROW_NUMBER，master共用已有Gather；同spec排名与聚合统一计算见混合窗口契约，不承诺通用排序缓存。ROW_NUMBER 无完整顺序时不承诺同值行编号稳定。参考固定 Spark 的 [DenseRank/RowNumber](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/windowExpressions.scala)。

<a id="remaining-relational-contracts"></a>
### 剩余公共语义：证据、实现与后续契约

1. **分组集 / ROLLUP / GROUPING（已实现第一版）。** LocalPlan v12 增加 Global `GroupingSets`，显式保存分组键索引集合（包括重复与空集）及 GROUPING 参数顺序；输出依次为可空分组键、聚合值、非空 BIGINT grouping 位，PG 接口转换为 INTEGER。PG `Agg.groupingSets/chain` 的不同键顺序按真实 child slot 统一；`GroupingFunc.cols` 同样是 child slot，不能直接视作分组序号。master 沿现有 Dataset/RDD 完整 Gather，Worker 创建 DuckDB 原生 LogicalAggregate 的 grouping_sets/grouping_functions；不创建共享 producer，不复制业务 SQL，不改变调度/AQE。分组集身份由明确集合与后端原生分组域保留，真实 NULL 与汇总 NULL 由 GROUPING 区分。参照固定 Spark constructExpand/constructAggregate 的语义契约，当前采用等价显式集合，尚未实现分布式 Expand/partial 合并优化。验证含重复集、空输入总计、多列位顺序、HAVING/窗口/AVG；原始Q22/Q67/Q77/Q80/Q86等验证证据见对应交付记录。

2. **标量/关联子查询与内部参数（非关联已实现，关联待补齐）。** LocalPlan v13 单输入 Global ScalarSubquery 接收完整单列关系，零行输出有类型 NULL，一行输出该值（包括 NULL），多行明确报错。Worker 使用原生 COUNT(*)/FIRST 和不可绕过的基数检查，不用 LIMIT/MIN/MAX 吞多行错误；现有执行错误通道保留错误文本，暂仍为 XX000 而非专有 21000。PG Query 子链接逐层定型/权限与白名单验证，初始计划仍由 PG 生成；adapter将EXPR InitPlan与PARAM_EXEC关联到自有标量结果；不相关EXISTS InitPlan沿[存在性关系](#exists-initplan)接入，其他类型/有parParam的InitPlan仍不放行。resjunk 分组/排序字段在标量边界删除，只保留单列。每个消费位置分别绑定纯子计划，共享CTE单独沿共享根契约处理；已保留同一查询固定来源/取消路径。参照固定 Spark ScalarSubquery.updateResult 的基数契约。关联标记及EXISTS/IN/NOT IN分别沿下述v14/v15契约转换，一般内部参数仍不放行；首次错误不代表所有深层表达式已支持。

<a id="exists-initplan"></a>
**不相关EXISTS InitPlan：** adapter单独保留EXISTS语义，将完整子关系降低为已有Limit(1)→COUNT(*)→大于0的BOOLEAN NOT NULL投影，再绑定PARAM_EXEC；不使用ScalarSubquery的单列/多行错误契约，不取输入值是否NULL来判断存在。PG删除目标列表后，空关系使用私有类型字段携带零行，全局聚合无输出状态时追加私有COUNT保留空输入一行；分组、HAVING、重复空分组、集合及原LIMIT/OFFSET仍决定真实行域。不存在值列与不存在行必须区分。原EXPR标量基数检查保持。使用现有公开算子，不新增wire版本或调度权威，也不承诺跨Stage只扫描一行。原函数权限及受控表达式准入不因PG丢弃目标而放松。

CASE/COALESCE条件位置引用可失败EXISTS子图仍明确拒绝：现有参数连接先于消费者投影，直接放开会提前触发未选中分支的错误。必须继续建立按需求值域，不能只在最终布尔结果外包CASE。当前SQL、私有基数与停PG恢复证据见[持续交付](../work-items/sql-foundations.md)，该门禁不是全部子查询目标已完成。

**本轮关联补齐（v14）：** 对单层、等值关联、无原有分组/HAVING/窗口/截断的全局聚合，converter 做有界等价去关联：提取关联键为分组键，生成 LEFT JOIN，并追加恒 TRUE 存在字段；缺组时用空输入聚合表达式替换（COUNT=0，COUNT+1=1，其他聚合 NULL，保留 COALESCE 等默认值），不以结果是否 NULL 判断是否缺组。重复外层行保留；NULL 键按原严格等号不匹配。等值关联 EXISTS 可转完整键去重关系与 LEFT JOIN 标记，支持 OR/NOT；其余可被 PG 合法拉起的 EXISTS/IN 保留初始计划，并将 Semi Join 转成 v14 LeftSemiJoin，右完整 Broadcast、左行域只输出一次。PARAM_SUBLINK 仅在对应 SubLink.testexpr 中准入；不能据此放行任意 PARAM_EXEC。规则位于 frontend 语义转换，不选择 Join 顺序、分布或成本策略；master 仍独立优化/规划。参照固定 Spark [RewriteCorrelatedScalarSubquery](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala) 的 LEFT JOIN 与存在标记/空聚合契约，非一般去关联等价物。多层/非等值标量、标量分组多行、一般SubPlan仍拒绝，非关联IN/NOT IN沿下述v15契约。

<a id="correlated-global-having"></a>
**相关全局聚合HAVING：** 等值相关且纯RHS时，保留右侧每个实际键的聚合行，将HAVING投影为单独BOOLEAN字段，不能先过滤掉它再把“被HAVING拒绝”和“无匹配输入”混为一类。匹配时检查该字段；无输入时用空聚合替换（COUNT=0、MIN/MAX=NULL等）分别计算HAVING和结果，只有HAVING为TRUE才保留标量行，否则标量为NULL。EXISTS明确使用IS TRUE，HAVING NULL为false；没有HAVING的纯全局聚合即使没有输入也存在一行。没有Aggref、仅变量自由HAVING时仍是隐式全局分组，遵循PG17.4 planner.c的degenerate grouping零/一行语义。外层分组/ROLLUP继续沿下述值域守卫，以真正空输入HAVING结果处理省略键。仍限既有纯RHS与等值相关，未开放可失败聚合、额外HAVING相关变量或一般SubPlan。

<a id="correlated-grouped-rows"></a>
**有键约束的相关GROUP BY/HAVING：** RHS每个分组键必须是严格相关等号固定的本地输入字段（包括纯派生表/非递归CTE的计算输出）；右侧保留全部相关键分组，因此对每个外层键元组至多一行。复用上述分组关系/LEFT JOIN/恒TRUE存在字段，不引入一般Apply或选择物理Join策略。原显式分组可能因空输入或HAVING没有行：标量返回有类型NULL、EXISTS为false，不能套用全局COUNT空输入的0/COALESCE默认值。真实分组的COUNT=0或MIN=NULL仍由存在字段识别为一行；NULL关联键保持严格等号不匹配，重复外层行保留。 外层SELECT/HAVING也有分组时，仅在全部关联外层键以同一输入字段身份属于外层分组键的证明下，使用已有MIN/BOOL_OR保存组内恒定的相关结果；外层ROLLUP省略关联键时，用GROUPING位守卫返回对应空输入/缺组结果，不能对该汇总组随意选择一个原始行的关联值。WHERE与聚合参数中的子查询保持分组前逐行域。输入字段按Var身份证明组内恒定，不要求其物理列血缘；子查询/CTE先转换输出，分组键和生成的关联条件再从同一QueryScope刷新type/typmod/collation并重绑比较。计算输出、VALUES和集合关系输入沿既有关系语义接入；不把不同输入字段或被CAST改变的分组域混为一组。去关联保留组内恒定性所依赖的原输入字段，完成子查询定型与原始GROUP BY恢复后再次对照实际分组表达式；不再属于分组域时返回42803，不能由生成的MIN/BOOL_OR绕过检查。语义生成的内部LEFT JOIN不形成用户命名空间，其右侧临时字段不能隐藏原FROM列名。

新形状仅接现有可证明无可失败标量的纯RHS：Count/Min/Max、受控比较/布尔/条件/COALESCE及安全整数扩宽等；所有普通owned类型/函数/关系检查仍执行。提前对无关分组计算SUM、缩窄转换或算术错误可能改变标量需求域，当前不因此开放。派生右源及非递归CTE（含MATERIALIZED）的CASE/COALESCE等安全计算字段沿同一纯RHS证明开放；CTE按ctelevelsup及所属查询解析并检查定义，保留共享根及原求值边界。右源集合或LIMIT/OFFSET、可失败计算字段、未被相关键固定的分组、多集合和一般相关/多层形状仍显式拒绝，继续按缺口清单补齐。实际SQL、类型与保存恢复见[交付证据](../work-items/sql-foundations.md)。


**非关联 IN/NOT IN（v15）：** 未被 PG 拉起为 Semi 的单列等号 ANY SubPlan 转为 LeftMarkJoin，公共输出保留左侧前缀并追加可空 BOOLEAN；右侧完整 Broadcast，原生 MARK 保留 true/false/UNKNOWN。NOT 在标记结果上求值，不能用普通 Anti 替代含 NULL 的 NOT IN。空右侧使 IN=false/NOT IN=true，包括左值 NULL；重复右值不放大左袋。SubPlan.paramIds 仅在对应 testexpr 范围映射为右列，普通内部参数仍不能任意准入。当前 IN 操作数限来自一个消费子节点，跨两侧组合表达式及关联 ANY SubPlan 明确拒绝；不引入一般 Apply 或共享计算。子计划 root 与最外层 root 区分，子查询 LIMIT 不得消费外层排序要求。

3. **类型与函数。** Q58 暴露 DECIMAL(38,2)/(38,3) 比较共同精度39的问题；现按固定 DuckDB comparison binder 保留最大scale并将宽度封顶38，显式有检查CAST，不转DOUBLE、不改来源类型，真实极值装不下仍报错。普通UNION要求精确共同表示的拒绝边界不变。 固定 TPC-DS 来源列只含 BIGINT/VARCHAR/INTEGER/DATE 和 DECIMAL(5,2)/(7,2)/(15,2)，现有 source mapping 全部接受；原始来源类型不能为绕过门禁变成 DOUBLE/TEXT。现有 SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP、ROUND/ABS/COALESCE/CASE、文本拼接/截取等应先跨组合验证。首门禁没有普通函数/类型错误并不证明被遮住的表达式已支持。PG_CATALOG 绑定函数经明确白名单翻译为自有语义，通用 UDF 的注册、版本、任务分发与失败隔离是另一契约；当前原始 99 条没有用户自定义函数需求，不以实现任意 UDF loader 为该组验收条件。

### 后续 SQL 能力扩展索引

[SQL 能力矩阵](../development/sql-capabilities.md)记录固定 Spark 源码、当前链路、实现与验证边界及后续批次，不引入第二套计划或优化器。文本函数增量采用 LocalPlan v16 的注册契约最低版本：adapter 和 master 片段生成均提升版本，Worker 仅绑定显式白名单。PG INTEGER 长度结果、C locale ASCII 大小写、TRIM 默认普通空格及严格 NULL 传播保持前端语义；仍通过原生表达式执行，不再生成业务 SQL。新批次验证结果以当前状态为准。

<a id="udf-contract-next"></a>
### UDF 对照与最小迁移契约

函数的类型与局部计算默认以[固定DuckDB基准](#type-computation-contract)为准，注册、分析期展开、分布式求值约束和恢复机制继续对照固定Spark迁移。以下是内置函数之后的渐进路径，均为设计：安全SQL表达式UDF → 静态注册原生C++标量UDF → 有明确状态的UDAF；动态库及其他语言后置，不预先冻结插件ABI。当前安全SQL表达式路径已有实现，实际边界见[内联契约](#sql-expression-udf)；原生UDF/UDAF仍为设计。

固定 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的依据：

- [FunctionRegistry.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/FunctionRegistry.scala)：函数名到表达式 builder 的注册/解析，参数数量及类型分析在执行前完成。
- [SQLFunctionExpression.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/SQLFunctionExpression.scala)、[EliminateSQLFunctionNode.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/EliminateSQLFunctionNode.scala)：SQL 函数是分析期包装和展开，不是执行期再提交 SQL；包装保留到分析/ACL 完成，之后执行其 child 表达式。确定性同时取决于声明与子表达式。
- [ScalaUDF.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/ScalaUDF.scala)：返回类型、nullable、输入编码/primitive NULL 行为、deterministic 和 stateful 是不同契约；不能把所有 UDF 当成同一种 strict/pure 标量。

对应 cspark 的第一条独立路径为 SQL 表达式函数：PG 继续拥有命名空间、函数注册、解析、类型和权限检查；核对 PG 已完成的安全 inline 后，adapter 仅接收现有白名单表达式树，C++ 仍独立规划与执行。不得因为函数语言为 SQL 就允许任意残留 FuncExpr、非确定性体、表访问/子查询或递归依赖；这些须由后续具体契约覆盖。需检查 PG 展开是否保留参数求值次数、严格 NULL 条件、输出 typmod 和权限，不以单个算术函数可运行宣称一般 SQL UDF 完成。若 PG 拒绝安全内联，优先明确报告拒绝原因；不得将函数正文重新生成 SQL 交给 Worker。

原生 C++ UDF 对照 Spark 原生语言 UDF 的表达式与注册机制迁移，不能直接序列化函数指针。最小可评审接口应包含稳定函数名/实现版本摘要、精确参数与结果类型、逐参数 NULL 接收策略、结果 nullable、deterministic/stateful、错误及取消行为。计划只携带解析后的身份与类型；Worker 执行前核对注册表和实现摘要，未知/不匹配拒绝；恢复重放也必须固定同一实现。每 Task 的有状态实例不得跨 Task 共享。第一批可研究静态链接注册表，动态库分发、环境管理、隔离和 Python 执行分别核对 Spark 源码后再定，不偷偷添加旁路调度或更换执行内核。

原生C++标量UDF优先通过固定DuckDB向量函数接口执行，可同时承接逐值便利包装与高级批量回调；批量入口不保证函数内部采用批量算法或SIMD，不按输入行数自动切换成另一套执行器。具体机制及边界见[源码梳理](../work-items/duckdb-type-compute-source-review.md)。公共签名和NULL/错误策略须与实际注册一致；回调是Worker本地实现，不进入wire。定义/版本的持久权威及PG名称/ACL映射须先明确，替换或撤权必须使缓存计划失效或在执行前拒绝；已经固定的持久执行计划不得静默切换实现。状态、外部副作用与非确定性是不同属性：有副作用函数首批不准入，非确定性函数不得被复制/常量折叠；重试可能再次调用，不能承诺外部exactly-once。长回调须合作处理中断和取消，未发布输出沿Attempt围栏丢弃；Task状态隔离并在取消/失败后析构。

UDAF除签名外还需initialize/update/combine/finalize及析构、稳定状态编码、空输入/全NULL、DISTINCT/FILTER和可合并性；DuckDB的进程内combine不替代跨Task状态协议。master只对已证明可合并状态使用partial/merge，否则完整组执行或拒绝不支持的模式；实现摘要、状态版本和恢复必须一起核对。

验收至少覆盖命名空间/权限、同名重载/替换及撤权、参数数量/类型、NULL 与 nullable 违约、确定性与求值次数、嵌套调用、取消与资源释放、错误发生在发布前、未知 Worker 实现、UDAF分组合并及持久计划重放。原始SQL UDF在PG inline前拒绝的基线见[记录](../work-items/architecture-evolution.md#sql-udf-admission)；现已接下述受控内联，原生注册器、分发/隔离/Python仍未实现。

### DISTINCT 聚合增量 v17

v17 沿已有 Aggregate/GroupingSets 的 distinct 标志开放单参数 SUM/AVG/MIN/MAX DISTINCT，保持 COUNT DISTINCT v3 兼容。Spark 固定源码 [RewriteDistinctAggregates.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/RewriteDistinctAggregates.scala) 将多个 DISTINCT 域隔离再聚合；cspark 当前使用既有完整组 Hash/Gather 输入并在 Worker 独立维护原生 DISTINCT 域，尚未移植该 Expand 分布优化。所有 distinct 聚合仍禁止 scalar partial/merge，不能相加分区 ndv/sum 代替全组去重。AVG 非 DECIMAL 沿既有 SUM/COUNT 展开并对两状态应用同一 DISTINCT，DECIMAL 用原生 Average；类型与空组语义不变。

STDDEV_SAMP DISTINCT 暂不开放：既有 Worker 在统计前转 DOUBLE，对超出精确浮点表示的整数/DECIMAL 可能先丢失 DISTINCT 身份。应先在原类型上形成独立去重域再统计，不能仅放开标志。多参数 COUNT、聚合 FILTER/ORDER BY 和 DISTINCT 窗口不由 v17 自动开放。

### 聚合 FILTER 的兼容转换

FILTER 是聚合局部条件，不能变成输入关系 WHERE，否则会删除结果分组并影响同节点的其他聚合。固定 Spark 的 RewriteDistinctAggregates 保留不同聚合域及其条件；cspark 本批针对现有忽略 NULL 的单参数聚合，将 `F(x) FILTER (WHERE p)` 转为 `F(CASE WHEN p THEN x ELSE typed NULL END)`，`COUNT(*)` 转为 `COUNT(CASE WHEN p THEN 1 ELSE NULL END)`。这是 adapter 到既有 C++ 表达式的兼容降低，不宣称已移植 Spark 原生 AggregateExpression.filter 或 Expand 改写。Worker 执行原生 CASE，false/UNKNOWN 分支不计算 x；普通聚合的 partial/merge、DISTINCT 完整组与现有类型规则保持不变。过滤条件必须进入状态身份，不能把参数相同而 FILTER 不同的聚合合并。

无新增公共节点、wire 字段或协议版本；已有协议能完整表达降低后的 CASE。BOOL 条件、类型化 NULL、空输入/空组、不同 FILTER/DISTINCT 域、HAVING/GroupingSets 与被过滤掉的错误参数必须验证。窗口FILTER的当前接入见[下节](#window-filter-case)；ORDER BY聚合及非确定性UDF不由普通FILTER降低自动开放，多参数沿各自已登记契约。

<a id="window-filter-case"></a>
### 窗口聚合 FILTER 的兼容转换

已有忽略NULL的窗口聚合沿类型化CASE接入PG FILTER：`F(x) FILTER(WHERE p) OVER w`降低为同一w内的`F(CASE WHEN p THEN x ELSE typed NULL END)`，COUNT(*)以INTEGER 1为受保护参数。每个多参数输入分别受同一确定性谓词保护；PG REGR_COUNT在保护后的参数对外保留v61守卫，不能借普通COUNT的NULL短路丢掉原参数错误。谓词进入表达式/状态身份，不得把FILTER推成关系WHERE或改变分区、peer、帧和EXCLUDE的成员域。

固定PG17.4 nodeWindowAgg.c::advance_windowaggregate先求FILTER，false/NULL时不求参数；当前既有白名单没有volatile/副作用谓词。可失败谓词或参数沿已有原始帧选行→表达式回调→原生聚合的路径执行，空帧不求谓词，恒NULL参数也不能消掉可失败谓词。安全表达式仍可沿原生窗口；按需LIMIT只继承已证明的既有消费形状，不据此开放一般有限消费者。此为PG兼容增量，区别于固定Spark对窗口FILTER的准入限制；没有新执行系统、wire字段或版本，窗口DISTINCT仍未开放。转换后类型变化仍按实际参数重新绑定聚合重载，保留原PG函数权限；验证见[SQL基础能力C13](../work-items/sql-foundations.md#window-filter-c13)。

### 同一 spec 的排名与聚合窗口（LocalPlan v18）

固定 Spark 的 [WindowExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowExec.scala) 在同一 partition/order 下计算多种窗口表达式/帧。仅将排名与聚合串成两个窗口并不能保证 ROWS 并列行中的 ROW_NUMBER 与累计值对应同一顺序。v18 在已有 WindowAggregate/WindowRows/WindowRange 节点上追加有界 window_rankings 列表，公开 schema 为原输入前缀、聚合结果、排名结果；adapter 的字段身份映射负责恢复 SQL 输出位置，不把 target 遍历顺序误作 native 输出顺序。

Worker 把该节点全部表达式绑定进一个原生 LogicalWindow，排名使用其自身排名边界，聚合沿节点原 frame。固定 [DuckDB v1.4.3 plan_window.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_plan/plan_window.cpp) 按相同分区和排序前缀组织 native 窗口，BoundWindowExpression 的键兼容判断不依赖聚合帧。master 继续使用既有 GatherWindowAggregate 和完整输入校验，没有新调度或共享物化体系。

准入仅包括 RANK/DENSE_RANK/ROW_NUMBER 与已有聚合，共用同一个 PG winref，以及已有完整分区或无偏移累计 ROWS/RANGE。排名输出沿现有 PG BIGINT 非空；无序/并列 ROW_NUMBER 不承诺按来源行固定编号，但同一 spec 的 ROWS 聚合与排名须观察相同次序。窗口 FILTER/DISTINCT、偏移/GROUPS/EXCLUDE 和其他排名函数仍不由此开放。旧版本片段拒绝额外排名列表，已有纯排名路径及 v1—v17 布局保持兼容。

v18 转换补充：PG 可因等值过滤省略物理 Sort，而 WindowAgg 仍保留排序槽。adapter 只在输入槽沿明确 OUTER_VAR 映射可达、且原计划的普通 PG 等值条件把该键固定为常量（算子/类型及 collation 可核对）时接受缺失的排序属性；所有幸存行同键，方向/NULL顺序不改变 peers。没有推断任意等价类或默认非恒定排序。普通未证明的缺失属性仍拒绝。混合窗口的 rank runCondition 沿纯排名既有原则，在完整计算后应用上层条件；不把 PG 早停误作完整分区输入限制。

### ROWS 显式边界 v19

沿已有 WindowRows 增加可选 rows_frame：边界为 UNBOUNDED PRECEDING、带非负偏移 PRECEDING、CURRENT ROW、带非负偏移 FOLLOWING、UNBOUNDED FOLLOWING，值为固定 BIGINT。PG 仍负责语法、类型与作用域；adapter 在绑定后解析常量或外部整数参数为 owned 边界，负数/NULL 在派发前报错。C++ 保留帧语义与字段身份，master 沿 GatherWindowAggregate 保证完整输入，Worker 将边界与偏移绑定为原生 BoundWindowExpression，仍与 v18 排名共用主窗口。无第二套计划或调度。

依据固定 Spark windowExpressions.scala 的 RowFrame/SpecifiedWindowFrame 与 DuckDB v1.4.3 的 WindowBoundariesState：ROWS 是行位置，不是 peer 范围；边界随当前行移动且裁到分区，帧可为空。PG 同类边界逆向偏移（如1 PRECEDING到2 PRECEDING）允许空帧，本批保留该语义；不套用 Spark 更严格的常量边界排序拒绝规则。偏移范围沿 PG BIGINT，而非 Spark ROWS 的 Integer 范围；差异明确记录，不改来源类型或原SQL。

固定 DuckDB [window_boundaries_state.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/window/window_boundaries_state.cpp) 的 FOLLOWING start 在 signed addition 溢出时回到 partition_begin，不能把极大正偏移直接绑定后宣称结果正确。对于正 FOLLOWING start，Worker 先用任务内原生全输入 COUNT 得到 N，偏移归一为 min(offset,N)；超出 N 的偏移仍在所有分区之外，且限制 N≤INT64_MAX/2 后，所有索引加法均在有符号范围。若实际输入超过该检查范围明确报错。私有 COUNT 不进入 public schema/协议，不成为共享 Dataset、缓存或物化 CTE。主窗口继续统一排序及计算所有公开结果，最后投影剔除私有列。极值用语义已知的空帧结果验收，不把同版 DuckDB 的错误结果当 oracle。

无偏移旧窗口保持原编码；v19 新边界仅准入 WindowRows。GROUPS/EXCLUDE由v48沿此契约补齐；聚合RANGE值偏移、窗口FILTER/DISTINCT和动态逐行帧边界仍未开放；纯排名与 LAG/LEAD 按各自帧无关契约转换。固定表达式只有经 PG 规划折叠为整数才进入本契约，不执行未知 UDF 或在 Worker 重发 SQL。

<a id="frame-values-v49"></a>
### FIRST_VALUE / LAST_VALUE / NTH_VALUE（v49描述，v51按需求值）

三个函数保留输入公共类型并返回nullable结果，RESPECT NULLS；在当前帧完成EXCLUDE后分别选择首、尾和从1计数的第N行，空帧/越界为typed NULL。NTH索引为当前行INTEGER表达式：NULL返回NULL，非正数显式报错，即使该行帧为空也不得改成NULL；零行输入不触发索引错误。与固定DuckDB对非正索引返回NULL的行为有差异，Worker注入有检查的索引表达式；错误目前仍经既有远端执行错误通道返回，不宣称已映射PG的22016 SQLSTATE。

v49追加window_values向量（kind、value、可选index），输出位于聚合、排名、LAG/LEAD之后；类型推导、字段身份、计划校验、AQE精确比较、master新造片段版本及恢复同步。PG只导出受控内置函数描述，派生参数改型后更新多态结果；Worker复用聚合的同一帧配置并直接绑定原生FIRST/LAST/NTH，非SQL回退。当前整分区、移动ROWS、无偏移RANGE、GROUPS与EXCLUDE沿v19/v48，其他同spec函数保持自身帧语义。

v51在相同描述/字节布局上允许已有受控表达式的可失败value/index，v49–50仍拒绝。Worker在同一Window按原帧、EXCLUDE、当前行NTH索引选择value引用的原始字段和独立存在标记，结果投影仅在存在目标行时计算value；目标NULL与无目标不混淆。NTH索引在当前行计算，即使帧为空也检查非正值，NULL索引不访问value；零输入不计算索引。私有选择字段在投影剔除，聚合/排名/LAG及原公开列序保持；完整分区与恢复契约不变。19种公共类型保持原契约，不开放volatile/UDF或IGNORE NULLS；NTILE另沿[v54](#ntile-v54)，整数/DECIMAL RANGE偏移沿[v55](#exact-range-v55)。SQL与恢复证据见[持续交付](../work-items/sql-foundations.md)。

<a id="groups-exclusion-v48"></a>
### GROUPS 与 EXCLUDE（LocalPlan v48）

GROUPS沿已有WindowRows的显式边界增加peer-group单位标记：偏移按完整排序元组等价类计数，CURRENT ROW包含当前peer组，端点裁到完整分区，允许合法空帧。固定非负BIGINT常量/外部参数沿ROWS准入，NULL/负数在派发前报错；不能剥去未经证明的窄转换。EXCLUDE显式区分NO OTHERS、CURRENT ROW、GROUP和TIES，分别保持原帧、去当前行、去当前peer组、去当前peer但保留当前行（仅当它原在帧内）；适用于现有整分区、ROWS、无偏移RANGE及GROUPS聚合。

Worker绑定DuckDB1.4.3的GROUPS边界及exclude_clause，同spec排名/LAG仍忽略帧并保留自身完整分区语义。master沿窗口Hash/Gather保证完整peer域，不新增调度权威。正FOLLOWING起点继续沿既有私有COUNT作有界归一；该计数不受EXCLUDE影响。v48在rows_frame后携带单位并增加window_exclusion段，v1–47布局保持；校验、master新造片段版本、AQE严格比较和持久恢复均覆盖单位与排除模式。FIRST/LAST/NTH沿v49复用此帧契约；整数/DECIMAL RANGE偏移沿[v55](#exact-range-v55)，FLOAT/DOUBLE偏移沿[v56](#floating-range-v56)，DATE/TIMESTAMP的INTERVAL偏移沿[v59](#calendar-range-v59)接入，TIME偏移沿[v60](#time-range-v60)接入，TIMESTAMPTZ及消费者需求域继续补齐；窗口DISTINCT/FILTER仍拒绝。实际证据见[持续交付](../work-items/sql-foundations.md)。

<a id="empty-window-frame"></a>
### 空帧与排除前行域

ROWS、GROUPS和RANGE的空帧必须先于EXCLUDE决定；EXCLUDE只能删除原帧内的行，不能在交叉端点间重新引入行。固定DuckDB1.4.3的COUNT快速路径对交叉端点可能返回负差，EvaluateSubFrames的TIES中间区间还可能反转该空区间，产生正COUNT和错误取值。Worker以相同边界、排序和分区的任务私有NO OTHERS计数证明排除前空域；该计数不使用公开value参数，零/负端点差为空。公开COUNT返回BIGINT 0，SUM/MIN/MAX及FIRST/LAST/NTH返回各自类型NULL，而不是只把负COUNT截成零。

RANGE的NULL排序键仍按完整NULL peers决定真实帧，正基数不会被误判为空；CURRENT ROW/GROUP/TIES按原域删除。帧取值的存在标记与原字段选择同样受空域约束，可失败value不会被原生错误选行提前触发；NTH索引保持当前行检查。排名、LAG/LEAD、NTILE保持自身完整分区语义，不受此空帧掩码影响。任务私有计数与选择表达式在公开投影剔除，公开Schema、字段身份、LocalPlan布局/版本及master分布不变；保存的既有帧恢复时绑定同一修正。独立行集oracle、跨chunk和空帧共享图恢复见[持续证据](../work-items/sql-foundations.md)。

<a id="window-aggregate-arguments"></a>
### 窗口聚合参数的选中行求值

固定PG17.4 `nodeWindowAgg.c::eval_windowaggregates`先用`row_is_in_frame`判断成员及排除，再由`advance_windowaggregate`计算该行聚合参数。空帧或未进入任何所需帧的行不能提前触发MOD、CAST、SUBSTRING等错误；已经选中的行仍应报错，PG REGR_COUNT通过[v61参数对守卫](#regr-count)先求两个参数，再判断NULL；普通多参数COUNT保持其既有契约，不把REGR_COUNT的要求推广成所有COUNT的新规则。

Worker对可失败参数收集其引用的原始字段，绑定任务私有原生LIST(STRUCT)窗口，复用已有分区、顺序、帧、EXCLUDE和排除前空域。公开投影按选中帧行分批运行已有原生表达式，再用同一个已绑定的DuckDB聚合函数初始化、更新、完成并销毁状态；可变宽结果在状态释放前复制。非失败参数保持原生窗口路径，结果类型、字段身份和NULL/空集初值不变。公开计划仍携带原表达式，没有新公共LIST/STRUCT类型、SQL重生成、PG业务执行或另一套规划/聚合权威；帧收集本身不新增LocalPlan布局或版本，REGR_COUNT守卫沿v61单独准入，保存图恢复时重新绑定相同实现。

简单、无分区且排序匹配的有限消费者只在完整窗口输入之后限制投影求值前缀；它不能把输入截成LIMIT行而缩短帧。不同排序仍需要全部结果；Filter或分区后的可失败聚合参数有限消费者尚未证明，前端明确拒绝，日历RANGE的既有有限消费者门禁保持。完整输入的分区窗口不受此限制。窗口DISTINCT/FILTER仍沿既有门禁，条件子查询、嵌套消费者及聚合状态自身溢出的需求域不因本修正完成。

此路径以正确性为本批目标，原始帧列表和逐帧状态会随所需帧大小增长；未验证大分区容量或性能，也未宣称新增spill保证。实际PG对照、6000行跨chunk、完整分区单输出和停PG恢复证据见[持续交付](../work-items/sql-foundations.md)。

### 数值标量 v20

固定 Spark [mathExpressions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/mathExpressions.scala) 提供 Ceil/Floor/Signum 及数值类型分析参照；本批沿现有 ScalarContract 增加 FLOOR、CEIL/CEILING、TRUNC、SIGN、MOD 与 `%` 入口。PG 继续解析重载和权限，adapter 保留 owned 数值语义，master 在新片段递归提升到v20，Worker绑定固定DuckDB原生表达式。FLOOR/CEIL/TRUNC直接接整数时保持身份，不经DuckDB默认整数→DOUBLE floor/ceil而损失大整数；PG若已选择DOUBLE重载则保留该显式转换。DECIMAL返回精度保持输入p，FLOOR/CEIL/SIGN scale=0，TRUNC scale按固定整数截断，公开结果OID/typmod在Describe前确定。

固定PG17.4 int8mod/numeric_mod 与 [DuckDB v1.4.3 numeric.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/scalar/math/numeric.cpp)、numeric_binary_operators.hpp/operator/arithmetic.cpp 的核对要求显式适配：MOD严格NULL传播，分母0抛错，整数分母-1返回0（含最小整数）；其余为带被除数符号的余数。不能照搬DuckDB的除零NULL或最小整数%-1异常。Worker使用带类型的原生CASE保护错误/特殊分支；MOD属于需要发布前验收的表达式，聚合FILTER等外层CASE必须仍可阻止未选中参数求值。

TRUNC的DECIMAL第二参数须为固定INT32常量或字面NULL，以保持公共固定schema；固定表达式若未折叠不假装是常量。动态DECIMAL scale、DOUBLE双参数TRUNC、DOUBLE MOD和NUMERIC特殊值未由此开放。DECIMAL MOD沿现有公共数值公共类型，保留最大scale且宽度≤38；对无法表示的共同计算类型有检查转换而报错，不丢小数。不是任意精度PG NUMERIC或完整Spark数学兼容，SQRT/LOG/EXP/POWER、三角及日期函数继续按能力矩阵分批补齐。

DECIMAL TRUNC scale 的字面NULL与参数占位必须区分：分析期owned_expr把外部Param表示为类型化NULL，不能据此接受动态scale。PG导出前仅接受可核对为Const的整数/NULL scale，列、Param及未折叠表达式拒绝，以免缓存Describe按NULL占位保留源scale，而绑定后又按实际参数改变scale。该限制有行参数和PREPARE反例；后续动态scale实现必须先给出固定返回schema与精确执行契约。

### SMALLINT 类型纵向扩展 v21

固定 Spark [ShortType](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/types/ShortType.scala) 是2字节有符号整数；固定 DuckDB v1.4.3 types.cpp 对应SMALLINT/INT16，PG17.4对应INT2OID。公共TypeKind在末尾追加SmallInt=7，既有编号不变；type_sql、Parquet发现/输出、数值推导、PG描述与结果映射、执行计划/Task/ResultDescriptor编解码统一接入。正常LocalPlan含SMALLINT的输入、输出或任意嵌套表达式必须v21，adapter、master新片段和Stage来源叶均提升版本；旧版本片段拒绝，不把新值伪装成INTEGER。已有非LocalPlan描述沿添加类型值的布局，旧读端会拒绝未知值，不宣称混合版本部署可用。

范围[-32768,32767]。同宽算术沿已有有检查整数规则，越界报错；SmallInt与Integer/BigInt分别提升为Integer/BigInt，转DECIMAL所需整数位为5，精确widen不引入可失败转换。缩窄、ABS最小值与窄算术必须保留发布前错误检查。MIN/MAX、分组键、DISTINCT、CASE/COALESCE、集合、Join、窗口与已开放数值/文本函数沿现有规则接入；SUM仍沿cspark既有整数聚合DECIMAL(38,0)，AVG仍DOUBLE，不据此宣称完整Spark ShortType所有运算与返回类型已迁移。

PG Portal用OID21描述，参数与返回值仍由PG原生int2输入/输出函数处理，含2字节binary和NULL。来源Parquet保留16位逻辑类型，不能仅因INTEGER文件值碰巧落在范围内就改其来源声明。Iceberg规范无16位整数，本批显式拒绝SMALLINT Iceberg写入，不静默扩成int；已有Iceberg int映射仍为INTEGER。FLOAT/TIMESTAMP/INTERVAL/嵌套类型、混合版本与超出已验证组合的行为另行推进。

### REAL/FLOAT32 类型纵向扩展 v22

固定 Spark [FloatType](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/types/FloatType.scala) 为4字节IEEE浮点；公共TypeKind末尾追加Float=8，DuckDB FLOAT、PG FLOAT4OID700、Parquet FLOAT保持来源宽度。LocalPlan输入、输出和任意嵌套表达式使用Float均需v22；adapter、master新片段及Stage来源叶提升版本，既有编号与帧布局不变。SavedPlan、Task、ResultDescriptor及原生输出接通，不宣称混合版本协商。

Float与整数的公共数值类型为Float，与Double或Decimal为Double；Float到Double精确扩大，反向转换保留发布前错误检查。PG已有显式重载/转换仍保留，除法沿既有DOUBLE规则；SUM/AVG为DOUBLE，MIN/MAX保持Float。分组、Join、DISTINCT、集合、窗口沿现有节点执行。有限值包括负零和次正规数需保持binary32；NaN只保证语义，不承诺payload。原生浮点溢出为Infinity、CAST溢出错误等差异见类型文档。Iceberg写入本批明确拒绝Float，未泛化格式映射。验证记录见[切片验收](../work-items/architecture-evolution.md#float32-v22)。

### 布尔聚合的 Spark 替换契约

固定Spark [boolAggregates.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/boolAggregates.scala) 的BoolAnd/BoolOr是RuntimeReplaceableAggregate，分别替换为Min/Max。PG保持函数OID、BOOLEAN参数和结果至优化后；adapter仅将pg_catalog BOOL_AND/EVERY、BOOL_OR的自有描述映射成Min、Max。未知namespace和错误类型仍拒绝，不重写PG Aggref的OID。BOOL_AND/EVERY忽略NULL取最小布尔值，BOOL_OR取最大；全NULL/空输入均NULL，空组域不消失。

LocalAggregate Min/Max原已支持BOOLEAN，沿现有wire、Partial/Merge、完整组DISTINCT、typed CASE FILTER、GroupingSets和窗口，不新增类型/节点/版本。窗口FILTER/DISTINCT继续按既有边界拒绝；EVERY仅是PG入口别名，不宣称新增Spark函数名。版本不变是因为执行契约已有完整表达能力，不代表通用用户聚合函数开放。专项验证见最新切片记录。

UDF实现前核对（2026-10-26）：cspark_pg_plan_business先validate_scope/owned_expr再调用standard_planner，因此安全SQL用户函数也在PG inline前被拒绝；本地兼容路径另有local_guard门禁。PG17.4 clauses.c:inline_function会检查SQL语言、security invoker、无proconfig/集合返回/递归、ACL、单个无来源SELECT、声明volatility、严格NULL参数覆盖和参数重复求值代价。不能简单将用户FuncExpr放进普通cast分支，也不能用eval_const_expressions先执行用户函数来“验证”。若提前展开，还必须证明CachedPlanSource及持久计划在CREATE OR REPLACE/权限变更后不会继续使用失效实现。下一实现需保留PG函数依赖/权限至分析结束，先交付可复现的替换/撤权与重复求值测试，再开放表达式UDF；这属于现有PG编译职责，不需要新执行器。

### 统计聚合扩展 v23

固定Spark [CentralMomentAgg.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/CentralMomentAgg.scala) 以DOUBLE、count/mean/M2计算样本/总体统计，忽略NULL；默认样本少于2个非NULL值为NULL，总体空组NULL、单值0。其分布合并需要多字段统计状态，不能合并最终标量方差。本批复用现有完整组Hash/Gather分布要求，所有统计聚合supports_partial_merge=false；未声明迁移Spark多字段统计状态。Worker使用固定DuckDB [stddev.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/algebraic/stddev.cpp)、[stddev.hpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/include/core_functions/aggregate/algebraic/stddev.hpp)原生DOUBLE聚合，不生成业务SQL。

LocalAggregateKind末尾追加VarianceSamp=7、VariancePop=8、StddevPop=9，原0..6不变；新增种类及四种统计聚合的DISTINCT需LocalPlan v23，旧版拒绝，codec、adapter、master新片段保留最低版本。PG VARIANCE/STDDEV分别规范化为VAR_SAMP/STDDEV_SAMP，保留PG函数OID到规划阶段。参数仅已开放数值，结果统一nullable DOUBLE并在Describe前确定；PG整数/NUMERIC统计原本返回NUMERIC的差异明确保留。

支持完整组统计、单参数DISTINCT及typed CASE FILTER、分组集、已有完整/累计/ROWS移动窗口和同spec排名组合。窗口FILTER/DISTINCT、一般多参数统计及自定义聚合仍拒绝。Spark的NaN传播/legacy统计开关与固定DuckDB非有限多行状态报错不同，沿既有原生统计语义记录于类型差异；不以同名函数声称完整Spark一致。专项参照仅使用已记录浮点误差，不修改原始TPC-DS比较规则。

### 分区候选 Top-K 与最终全局排序 v24

固定Spark [SparkStrategies.planTakeOrdered](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)、[TakeOrderedAndProjectExec](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/limit.scala) 在有限Sort+Limit/Offset上先分区取候选再全局取前缀。本批master匹配单消费者的直接Sort→有限Limit，K=limit+offset经INT64无溢出检查；K小于top_k_threshold才启用，默认2147483632对应固定Spark ByteArrayUtils.MAX_ROUNDED_ARRAY_LENGTH。现有RelationalOptimizerOptions末尾增加阈值，0禁用；enabled=false同时禁用。没有PG SQL/GUC新参数，也没有改变调度体系。

LocalNodeKind末尾追加LocalTopK=28，LocalPlan v24：任务输入上同一sort_keys排序后最多K行，无offset；原Sort/Limit依然Global。master先以Preserve依赖建立候选Dataset，再Gather至一Task，执行原Sort与Limit/Offset。最终输出Single且建立原排序；分区候选不宣称全局顺序，也不声称Hash分区属性在丢行后可做通用复用。原BoundPlan不变；GlobalTopK绑定指向融合后Limit的真实结果，记录fused_sort和local_top_k，省略被融合Sort的完整结果绑定，物理候选链接无logical_node，不能冒充完整逻辑Sort行袋。

正确性：若一行被某分区前K剔除，该分区至少K行排序不劣于它，故该行不是获得某个合法全局前K所必需。对同序key采用同一方向/NULL规则，局部候选袋合并后再次全局排序、再OFFSET丢弃与LIMIT；不在每分区使用OFFSET，不做去重，不任意缩小K。键未定义全序时，SQL不保证并列行具体选中哪一条；不能承诺与旧计划同一并列代表。错误参数仍沿Worker发布前验收，不能让裁剪隐藏上游已要求求值的错误。

无限Limit、K加法溢出、阈值外、非直接模式/Sort多消费者或已证明Single输入回退原Gather/Sort/Limit。暂不穿越Project/Filter/Join/Distinct推进Top-K，不跳过最终Sort，不迁移Spark的ordered-input快路径或内存堆实现；native LogicalOrder+LogicalLimit交DuckDB优化。原AQE行袋coalesce对含LocalTopK片段明确拒绝，未擅自合并候选域；其他AQE/恢复规则不变。共享计算/物化CTE仍暂缓，片段新节点不是开放CTE的依据。

### DATE 字段提取 v25

固定Spark [datetimeExpressions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala) 的GetDateField/Year/Month/DayOfMonth/Quarter/WeekOfYear/YearOfWeek使用DATE与INTEGER字段；PG17.4 date.c:extract_date有独立DATE重载。本批由PG pg_catalog.extract(text,date)（含EXTRACT的COERCE_SQL_SYNTAX）映射为自有date_extract标量，字段只准固定文本/字面NULL，支持year/month/day/quarter/doy/dow/isodow/week/isoyear，大小写不敏感。其他字段、动态/Param字段及非DATE输入拒绝。字段NULL与DATE NULL严格传播，结果INTEGER在Describe前固定；原PG NUMERIC结果的类型差异有记录。

week/isoyear为ISO周及周所属年；dow周日0、isodow周一1，不能与Spark dayofweek周日1混同。年及ISO年保持PG无0年规则，原生结果≤0时减1，源DATE不改型。Worker原生date_part后检查转换INTEGER，严格NULL分支优先；非有限DATE报错，不接受DuckDB自动NULL代替PG YEAR Infinity。标量requires_acceptance=true，防后续Filter/Limit/TopK吞掉已要求求值的错误。原生函数来源为固定DuckDB [date_part.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/scalar/date/date_part.cpp)。

ScalarContract最低LocalPlan v25，字段布局不变；既有adapter/master嵌套scalar版本提升、编解码/持久化沿用。PG拥有函数EXECUTE权限检查，EXTRACT在展开自有描述前检查原函数ACL，含cached Portal再次适配；不开放用户函数。PG date_part(text,date)原为SQL→TIMESTAMP别名；ABI2保留原函数身份后，adapter仅对pg_catalog的该精确DATE重载转成EXTRACT加DOUBLE转换，复用九个固定字段与NULL/非有限/无0年边界。原始DATE_PART权限在转换前及每次Portal适配检查；生成的EXTRACT不额外要求用户权限。保持DOUBLE/OID701，不开放一般SQL UDF内联；时间戳/时区/interval、epoch/亚秒提取、通用函数/动态字段另定完整契约。

### 原始函数身份与 Portal EXECUTE 权限（PG Portal ABI 2）

业务查询绕过PG Executor，因此不能依赖ExecInitFunc/nodeAgg/nodeWindowAgg的函数ACL检查。PG17.4固定源码executor/execExpr.c以当前GetUserId对ProcedureRelationId做ACL_EXECUTE检查；前端必须保留这个授权职责。变更前专项复现：LOWER/ABS、SUM/AVG/COUNT/BOOL_AND/VAR_POP、ROW_NUMBER、整数加法/除法/IN比较、CAST、LIKE撤权后，普通与已准备查询仍可返回结果；EXTRACT已有单独检查。这不是SQL能力已完整的证据。

在PG Query内追加externalFunctionChecks（OidList）及捕获标记，转换/CTE内联/数值归一化前收集原始FuncExpr、Aggref、WindowFunc及显式运算符/标量数组运算符底层函数OID，包含嵌套Query；已捕获子查询仅合并原列表，不把生成的实现函数当成用户调用。Query转换前及business规划时检查，PlannedStmt携带原列表，Portal适配启动时再次按当前用户检查；INSERT SELECT合并外围声明。DECLARE CURSOR的已分析SELECT在utility包装内也进入同一分析路径；不从优化后的树补造原始身份。缺少原始捕获标记拒绝。权限身份只在PG内部存在，不进入C++ BoundPlan/LocalPlan或Master/Worker。

原始身份必须跨数值重绑定保留：id/2在自有语义下采用DOUBLE，但原调用int4div的撤权仍有效；AVG/BOOL_AND等降低同理。不能只检查优化后或C++实现所使用的函数。Query/PlannedStmt自动生成copy/read/out/equal包含元数据，jumble忽略该字段，Portal ABI升2；扩展/部署校验ABI与补丁摘要。旧PG安装/部署保留，升级须用新依赖与新frontend目录，不原地覆盖。没有新执行器/调度链或LocalPlan版本变化。

这是业务前端的编译前准入和每Portal重检：原声明权限保留，即便后来被常量折叠或死分支消去也不放开，沿现有优化前表达式准入边界；不宣称逐条复刻PG Executor对已消去表达式的检查时机。只检查查询声明入口，不冒充已迁移PG内部transition/final函数执行或object-access审计插件机制。一般UDF/动态库/CTE物化仍未开放。


<a id="null-safe-equality-v26"></a>
### NULL安全比较（LocalPlan v26，当前实现）

固定Spark4.0.1 `expressions/predicates.scala` 的EqualNullSafe对两NULL返回true、单NULL返回false，否则使用正常相等比较，nullable=false；PG17.4 `execExprInterp.c` EEOP_DISTINCT使用相同NULL表后取反。PG语法IS DISTINCT FROM描述为自有distinct_from标量，IS NOT DISTINCT FROM沿NOT；只接受pg_catalog严格内置等号，保留ABI2原始等号函数权限。数值公共域沿既有comparison_expression的精确DECIMAL/浮点规则，其他类型必须相同，未开放结构体或自定义等号。

ScalarContract最低v26；不新增表达式字段或关系节点，adapter/片段构造按现有嵌套标量提升版本，codec拒绝旧版本载入新表达式。结果BOOLEAN NOT NULL。Worker绑定DuckDB原生BoundComparisonExpression/COMPARE_DISTINCT_FROM，左右操作数各出现一次，避免CASE降低改变求值；子表达式错误仍沿原有requires_acceptance传播。SQL renderer仅兼容显示路径。普通等值Join识别不把此表达式误当排除NULL的等号；v26初次交付时该Join组合走右广播NestedLoop；现同型直接列键已沿既有Hash/Broadcast接入，见下述NULL安全Join键增量；计算/CAST键与一般分布式代价规则仍待补。


<a id="boolean-tests"></a>
### 布尔真值测试（当前实现）

PG BooleanTest的六种形式IS [NOT] TRUE/FALSE/UNKNOWN已沿现有表达式转换，结果BOOLEAN NOT NULL。固定Spark4.0.1 AstBuilder.visitPredicated将TRUE/FALSE测试表达为EqualNullSafe(e,Literal(bool))及其NOT；本实现用v26 distinct_from加NOT表示相同真值表。UNKNOWN/NOT UNKNOWN分别为既有IS NULL/IS NOT NULL，同时保留BOOLEAN输入要求；不是任意类型的新NULL测试语法。子操作数只保留一次，不用COALESCE或重复CASE改变求值。PG17.4 EEOP_BOOLTEST的NULL→false/true规则一致。

没有新LocalPlan字段/节点或独立优化器；TRUE/FALSE组合按既有ScalarContract提升至v26，UNKNOWN路径沿原NULL检查版本。ABI2只捕获原始用户调用，转换用的比较不添加booleq权限要求；显式用户等号仍检查。子表达式可失败求值沿原有接受边界传播，不新增UDF/共享计算语义。


<a id="text-padding-v27"></a>
### 文本填充（LocalPlan v27，当前实现）

固定Spark4.0.1 StringLPad/StringRPad与UTF8String.lpad/rpad使用VARCHAR、INTEGER长度和可选填充串，缺省空格；NULL严格传播，按Unicode码点计数/截断，非正长度为空串，空填充串仅截断原串。PG17.4 oracle_compat.c相同正常域；DuckDB1.4.3 pad.cpp空填充且需补足时抛错，故不能直接透传。

adapter仅白名单pg_catalog lpad/rpad文本重载，2/3参数进入现有Scalar；共享推导检查VARCHAR/整数/VARCHAR，长度显式有检查转INTEGER，结果VARCHAR且NULL性为参数OR。新TextPad契约最低v27，原字段布局不变；版本提升、codec、Task/SavedPlan继续现有链路。Worker构造原生BoundCase：先严格NULL，空填充走非负长度的原生left，否则原生lpad/rpad。沿已采用PG UTF8最坏分配界4*len+VARHDRSZ<=MaxAllocSize，非空填充目标>268435454在申请前明确报错；空填充按实际原串截断，不因目标INT_MAX分配巨量数据。这不是Spark实际字节数组分配上界的完全兼容；不测试巨量成功分配。

函数可失败，requires_acceptance=true，防Filter/Limit/TopK消去要求求值的错误。PG ABI2保留原2/3参数函数权限，不因SQL空格别名内联丢失身份。不开放BINARY填充、一般UDF或新计算调度；本地CASE不代表共享Dataset/CTE能力开放。


<a id="null-if-v28"></a>
### NULLIF（LocalPlan v28，当前实现）

固定Spark4.0.1 NullIf为RuntimeReplaceable：默认With(left)复用左值，也有inline配置分支；本实现不据此开放通用With/共享关系计算。保留到执行的PG17.4 EEOP_NULLIF先求值两个参数，仅当都非NULL且正常等号为true时返回NULL，否则返回第一值。返回自有转换后第一个参数类型，nullable=true；比较沿既有comparison_expression公共数值域，保留第一结果类型，不能把混合宽度比较的类型直接当结果类型。PG NullIfExpr重新绑定时保留标签、第一参数结果类型和排序规则；原始等号权限由ABI2保留。

白名单ScalarContract null_if最低v28，2参数，检查已有可比较类型；原字段与Task/SavedPlan不变。Worker直接构造固定内置BoundFunctionExpression，2个原生子表达式各一份，函数处理已求值向量，比较转换复用固定DuckDB DefaultCast/Equals，等号为true时置结果NULL；其余从原始第一向量复制。结果有效位独立，不能修改输入/兄弟投影。SPECIAL_HANDLING避免右NULL被一般严格函数规则错误传播，CAN_THROW及requires_acceptance保留比较转换/子表达式错误。内置实现未注册到用户SQL Catalog，没有用户代码、动态loader、函数指针或PG OID进入协议；这不是通用UDF框架。

保留已采用PG前端契约：保留到执行的节点两参数均求值、第一自有类型返回；PG clauses.c对任一字面NULL参数直接折叠为第一参数，因此字面NULL首参可能消去行相关右参，该原生规划行为不改。不承诺Spark任意NULL分支的求值时机、所有公共类型规则或通用With能力。排序规则继续只准C；嵌套/行值类型、自定义等号、一般UDF和共享Dataset/CTE未开放。


<a id="extrema-v29"></a>
### 行内GREATEST/LEAST（LocalPlan v29，当前实现）

固定Spark4.0.1 arithmetic.scala Greatest/Least均忽略NULL，仅全NULL返回NULL，nullable为所有参数nullable的AND；PG MinMaxExpr和DuckDB1.4.3 least.cpp同正常域。adapter将MinMaxExpr接到固定greatest/least Scalar；不是聚合MIN/MAX关系节点。normalize在division等改变参数类型后重新选择PG共同类型并显式转换，文本仍只准C排序规则，保留MinMax输入与结果排序规则。

共享Extremum推导沿已有common_numeric_type，非数值仅同类型；每个参数显式转换到结果公共域，nullable为AND。LocalPlan最低v29、原Scalar字段不变，master/Task/SavedPlan版本提升沿现有路径。Worker复用已有FunctionBinder/native greatest/least，不新增函数加载器或执行器。requires_acceptance=true保留参数和有检查公共类型转换错误，避免Limit/TopK吞错；既有DECIMAL<=38，超域明确失败，不能静默退DOUBLE。

保留PG允许单参数的语法，区别于Spark最少2参数；单参数返回自身。不开放嵌套类型或任意字符串转换；浮点NaN沿既有原生排序，负零/NaN payload代表值不承诺。PG MinMax语法不是用户函数调用，不因实现比较额外要求int4gt权限；显式用户比较及参数中的用户调用仍走ABI2原始权限检查。不是新分布式MIN/MAX策略或共享计算能力。


<a id="concat-ws-v30"></a>
### 带分隔符文本连接（LocalPlan v30，当前实现）

固定Spark4.0.1 ConcatWs：分隔符NULL返回NULL，其余NULL参数跳过，空串保留、参与分隔；nullable仅由分隔符决定，只有分隔符时返回空串（NULL分隔符仍NULL）。PG17.4 varlena.c text_concat_ws和DuckDB1.4.3 concat_ws.cpp的正常文本域一致，均可复用已有机制。

PG原生签名concat_ws(text,any...)要求至少一个内容参数，实际concat_ws(text)绑定42883；新managed frontend在原bootstrap事务增加精确pg_catalog.concat_ws(text)重载，LANGUAGE internal复用固定PG text_concat_ws入口，非STRICT/STABLE/PARALLEL SAFE，未覆盖原多参数签名。PG继续拥有解析绑定/权限/原始函数身份；该重载不是一般SQL UDF内联。frontend.json记录builtin_compatibility_revision=1；需新建frontend目录，保留旧部署，不改PG核心ABI2/补丁/依赖版本，旧部署不会自动注册新签名。

adapter仅白名单文本concat_ws，UNKNOWN文字/NULL沿已有concat安全转TEXT，不允许任意类型转文本，显式VARIADIC数组继续拒绝。共享TextConcatWs契约1–10000个VARCHAR参数，返回VARCHAR、nullable=第一参数nullable，最低LocalPlan v30；Scalar/Task/SavedPlan字段沿用。Worker用已有FunctionBinder/native concat_ws，只有分隔符时追加任务内typed NULL内容参数以满足DuckDB最少2参数。requires_acceptance=true保留分配/参数错误，包括NULL分隔符也不能掩盖已要求求值的错误参数。不开放ARRAY拼接或UDF loader/共享关系计算。


<a id="null-safe-hash-join"></a>
### NULL安全Join等值键（当前实现，无新wire版本）

固定Spark4.0.1 planning/patterns.scala ExtractEquiJoinKeys把EqualNullSafe视作等值Join键，使用coalesce默认值加isnull两组普通键防止NULL与默认值混同。cspark现有Hash Exchange使用固定DuckDB1.4.3 VectorOperations::Hash，对所有行（含NULL）分桶；Worker已有原生COMPARE_NOT_DISTINCT_FROM Join条件。因此迁移“NULL安全等值可走Hash/Broadcast”的契约，利用原生可空键而不新增哨兵列：NULL在两侧同型键落入同一桶，完整原始谓词保留，原生比较区分NULL/0/空串。固定DuckDB [hash.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/types/hash.cpp)对浮点正负零归一、NaN归一后哈希，避免值相等却被分到不同桶；对应REAL正负零/NaN匹配已专项验证。此处不是声称Spark的两列键编码算法或完整计算键提取已经迁移。

现有equi_join_keys只扩展规范not(distinct_from(leftColumn,rightColumn))，仅两侧同类型、不同输入、直接列；反向次序统一为child0/1。AND中可取一对已证明键，完整其他相等/残余谓词保持；IS DISTINCT FROM、OR、同侧字段及CAST/计算键不提取。master既有Auto/Shuffle据此选HashJoin及两侧Hash Exchange，显式BroadcastRight仍原策略。Worker将规范NOT+DISTINCT直接绑定COMPARE_NOT_DISTINCT_FROM，交给DuckDB LogicalComparisonJoin提取原生条件；DuckDB仍自主选择任务内物理算法，不强制其小表必须Hash。

沿v26比较表达式和现有InnerJoin/Hash协议，无新增LocalPlan版本、字段、RDD或调度器；SavedPlan直接保存原谓词。外连接/Semi/Anti的master分布策略仍既有边界。Hash字段身份、NULL/重复行及多条件语义不变；计算键投影、复合分布键、NULL偏斜专用AQE和物理多机尚未验证。


<a id="computed-join-keys"></a>
### 计算Join键投影（当前实现，无新wire版本）

固定Spark4.0.1 ExtractEquiJoinKeys接受可在单侧求值的表达式；ShuffleExchangeExec.prepareShuffleDependency用投影计算HashPartitioning.partitionIdExpression。cspark既有Hash Exchange字段契约不直接承载任意表达式，故在现有有界C++关系规则批次增加project_join_keys：对尚无直接等值分布键的InnerJoin，在两侧输入边界之后插入现有Project，保留所需原字段并增加私有计算键，再将选中的普通/NULL安全等号参数换为私有属性，沿既有Hash/Broadcast→Dataset/RDD→LocalPlan。没有并行优化器、协议表达式系统或新的调度器。

规则要求整个Join谓词通过既有expression_requires_acceptance安全门禁；键必须各有单侧列引用、两侧同类型，不能含跨侧/常量独立键或OR。当前包括LOWER、LEFT、COALESCE等既有无可失败标记表达式和已证明扩宽的CAST。可失败CAST、算术或可失败残余仍在原位置，不以提前计算改变空输入/短路错误时机。PG已放在输入Project的窄化CAST是既有求值边界，仍可沿原直接属性Hash，不应据SQL字面误判为本规则移动。

私有节点ID保留原图及本批已分配ID，避免复用已退休身份别名；原字段ID/类型/NULL/来源保持，私有键用未占用字段ID/名称，最终公开Schema不变。生成Project参加原有裁剪/合并规则并遵守max_passes/max_changes及图宽度/表达式预算；预算不足保留既有fallback，不隐藏失败。双侧计算只为必要分布键，其他完整残余条件保留。optimizer关闭时不做此转换，输入计划不被原地修改，稳定批次再次优化不继续增加键。

复用既有Project/比较及Scalar最低版本，wire无新增字段/版本。只扩展InnerJoin的有证明安全计算键；外连接、可失败键移动、复合分布键、专用计算键AQE和一般UDF/共享CTE仍未开放。不承诺与Spark所有异常求值时机/键规则完全相同，也没有性能或物理多机结论。

<a id="multi-argument-count-contract"></a>
### 多参数COUNT：前端与去重域契约（设计，尚未开放）

固定Spark4.0.1 [Count.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Count.scala)的children是表达式序列；任意参数为NULL时不计数，空输入返回非NULL BIGINT零。DISTINCT对满足该条件的完整参数元组去重。不能把PG的单个ROW参数解释成多个参数：包含NULL字段的非NULL行值仍是一个值，其去重域不同。

当前缺口有四层，而非放宽一次arity检查：PG17.4未注册多参数count签名，解析绑定先报42883；plan_adapter.c只准单参数聚合/单个distinct排序项；pg_operator_graph.cpp只接单个aggregate argument；LocalAggregate只有optional<Expression>，Worker与codec/validation也遵守此契约。现有COUNT(DISTINCT ROW(...))在表达式转换拒绝，不应暗改其SQL语义。原始TPC-DS SQL与类型继续不变。

下一完整实现应使用新版本聚合参数向量，保留既有单参数wire解码，严格限制多参数能力为Count且验证至少一个参数、每参数自有类型/字段引用/排序规则。PG兼容签名需要明确多参数与单ROW的区分，并沿原始函数ACL元数据保留权限；不能注册实际可在PG Executor运行的旁路业务聚合。普通多参数Count可在全部参数非NULL时累计并沿现有partial/merge求和；DISTINCT须按整个参数向量维护完整组域，禁止相加分区ndv。不同DISTINCT域及FILTER保持各自独立，不能在所有聚合共享的输入上直接滤掉NULL行。GROUPING SETS的空组/合成NULL、全局空输入仍必须输出规定结果。

验收须覆盖各位置NULL、全NULL、重复元组、异型参数与NULL排序、分区重复、空输入/空组、FILTER、HAVING、ROLLUP、同时存在单参数和多个不同去重域、参数求值错误零交付、协议旧版/畸形向量，以及缓存Describe和函数撤权。窗口多参数Count与一般STRUCT类型不随此设计开放。当前专项仅证明前端门禁及元组NULL语义差异，尚未增加运行能力。

<a id="duplicate-result-labels"></a>
### PG结果标签与内部字段名称（当前实现，无新wire版本）

固定Spark [namedExpressions.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/namedExpressions.scala)分别保存name与exprId，引用身份不依赖展示名称。cspark继续用已有字段ID表达计算引用；内部Schema、文件字段和结果传输描述仍要求名称唯一。PG结果标签是按位置保存的SQL元数据，允许重复，不应因内部存储要求拒绝合法SELECT。

GraphAdapter在final_output投影上保留首次出现的名称，对后续同名字段分配`__result_f<ID>`私有名称；先保留全部原名，再避让生成名碰撞。类型、nullable、字段ID、表达式和顺序不变，普通唯一名不改变。覆盖普通投影及外连接结果投影，后续Sort/Limit沿同一内部Schema。Portal从原PlannedStmt.planTree的非resjunk目标列表按位置建立结果标签，并检查与转换后Schema等宽；类型/OID/typmod仍从转换后Schema读取。PG原分析目标列表继续提供缓存Statement Describe的标签。原始名称不被写回内部文件Schema，也不用于重新绑定字段。

BoundPlan/LocalPlan及网络结果描述仍携带唯一内部名称，codec和旧计划无需升级；PG的Query/PlannedStmt保存客户端标签，故缓存/游标的PG计划复制与序列化保留展示元数据。仅持有独立BoundPlan的C++调用者看到的是内部字段名称，不承诺从该wire单独恢复原SQL同名标签；通用引擎展示标签协议如需增加须单独版本化。该边界不放宽来源表重复名，也不改变PG对歧义列引用/ORDER BY的解析规则。它不是一般STRUCT或多参数COUNT支持。

<a id="multi-count-v31"></a>
### 多参数COUNT v31（当前实现，完整组执行）

前文multi-argument-count-contract的前端/参数向量缺口已在本切片贯通；固定Spark Count.scala的任意参数NULL不计数、完整元组DISTINCT和非NULL BIGINT零结果规则保持。仍未迁移RewriteDistinctAggregates的Expand/多阶段去重优化，沿现有完整组Hash/Gather维护每个独立聚合域，不相加分区ndv。

LocalAggregate追加arguments向量，与旧optional argument互斥；非空仅准Count、长度2—10000、LocalPlan≥31，逐参数验证自有类型/引用。2—10000是C++ wire边界，PG入口仍受固定PG的FUNC_MAX_ARGS等前端限制。v31每个aggregate的旧argument段之后追加arguments计数及表达式；v1—v30不读写新段。未知版本/越界/单元素向量/双重参数载荷/其他聚合或窗口携带向量均拒绝。BoundPlan仍v4，Dataset/RDD及持久计划沿嵌套LocalPlan保留v31；优化器裁剪必须保留所有参数引用。v31初次交付时普通/去重均完整组，避免在旧单值AggregateSpec转换中丢参数；后续普通Count已在master降低为标量CASE后复用partial/merge，见multi-count-partial-merge，DISTINCT仍保持完整组。

固定DuckDB1.4.3源码src/function/scalar/struct/struct_pack.cpp的RowFun/StructPackBind<false>保留每参数类型并构造任务内元组；Catalog绑定沿已有RunFunctionInTransaction。Worker以原生row函数绑定仅任务内的异型元组，任意参数NULL时将整个元组置NULL，再绑定原生count/COUNT DISTINCT。该私有中间值不进入公共Schema或新STRUCT来源类型；非空tuple和单个ROW参数不混淆。各聚合有独立NULL/去重域，不能先全局过滤输入而误伤COUNT(*)或其他SUM/域。空组输出、全NULL、重复和已有来源精度规则保持。

新managed frontend的builtin_compatibility_revision=2在bootstrap注册pg_catalog.count("any",VARIADIC "any")，两个及以上实参才使用该重载；原count("any")与count()星号签名保留。仅用于PG绑定/编译，transition函数cspark_count_transition若被PG Executor调用即拒绝，业务数据仍由C++/DuckDB执行；不是SQL UDF或旁路聚合器。核心PG17.4 Portal ABI2/补丁未变，需新frontend目录；旧目录不自动升级。原聚合EXECUTE权限在ABI2原始OID元数据保留，撤权须同时拦截普通及已准备调用。

PG DISTINCT规划可能先投影参数，故在normalize_numeric的多参数Count分支将FILTER提前降低为逐参数typed CASE并移除外层FILTER，防止被排除的有错误参数在PG生成的输入Project中提前求值。谓词及参数仍受现有无volatile/副作用白名单约束；没有下推成全输入过滤，组域和其他聚合保持。C++ adapter也保留直接描述符FILTER的CASE降低。原始函数ACL在转换前捕获不丢失。

验证覆盖协议拒绝/旧版、Worker跨chunk异型NULL/重复、完整组分布规划与引用裁剪、真实双Worker的普通/去重及多域组合、准备参数、OID20、撤权缓存、PG Executor拒绝及错误零交付。窗口多参数Count、general STRUCT/ARRAY、普通参数向量partial/merge、Expand分布去重和物理多机仍未据此开放或验证。

<a id="aggregate-input-evaluation"></a>
### 聚合参数与PG预排序边界

普通多参数COUNT的NULL保护及各聚合的FILTER必须先于被保护参数求值，再进入各自DISTINCT/计数域；添加另一个聚合、ROLLUP、JOIN或SQL排序/截断不能使PG的物理预投影扩大该域。固定PG17.4 `planner.c::adjust_group_pathkeys_for_groupagg`在开启`enable_presorted_aggregate`时，会为DISTINCT聚合选择输入排序，可能在Sort/Scan投影中提前求参数。C++ adapter沿Plan取得这些输入槽后无法将其与SQL语义投影混同；C++ master/Worker已经拥有完整DISTINCT与参数求值契约，不依赖PG的aggpresorted属性。

业务初始PG规划在调用既有planner的限定范围内关闭预排序聚合，成功或异常均通过PG_FINALLY恢复原布尔值；会话配置及PG本地非业务规划保持原值。PG继续解析绑定、权限、初始规划，C++继续选择聚合分布及节点内算法。SQL显式ORDER BY、其后LIMIT/OFFSET以及用户MATERIALIZED CTE的计算/验收边界照常保留，不能为避免错误删除它们。此处是求值正确性修正，不是新的性能优化或第二套规划。

新编译的公开图不再携带这项无权威的PG提前投影；既有Schema、字段身份、LocalPlan/BoundPlan字节布局和版本不变。旧保存图按已有自有图含义执行，不能猜测并删除其中的可失败投影；若原SQL受旧PG预排序影响，应重新编译，不能声称旧图自动恢复已丢失的投影来源。PG REGR_COUNT仍使用[v61严格参数对守卫](#regr-count)，不因COUNT的NULL保护而吞错。组合、会话状态恢复及停PG保存图恢复见[持续交付](../work-items/sql-foundations.md)。

<a id="window-multi-count-v32"></a>
### 窗口多参数COUNT v32（当前实现）

固定Spark4.0.1 Count.scala的参数序列/NULL规则同样用于窗口聚合；Analyzer.ExtractWindowExpressions提取各参数、按窗口spec建Window，再交给窗口聚合执行。cspark v32沿现有WindowAggregate/WindowRows/WindowRange开放Count参数向量，复用v31任务内tuple NULL守卫及既有native LogicalWindow，不新增公共类型、分发器或窗口执行器。仍Gather完整逻辑分区，保留输入每一行，空帧/全NULL参数计数零，空输入无结果行，结果BIGINT NOT NULL。

v32编码与v31一致，无新字段/枚举；语义门禁独立提升：窗口携带参数向量必须v32，v31仍只准分组聚合向量。Count以外的多参数聚合、单元素/双参数载荷、DISTINCT或不正确结果类型/NULL性继续拒绝；master新造片段传播窗口向量最低版本32。PG复用fresh frontend兼容revision2的原count多参数签名，核心ABI2不变，不需要再次注册新函数。参数来源类型/nullable/字段ID及公开结果标签不变。

已有完整分区、累计ROWS/RANGE、显式移动ROWS及同spec排名/聚合组合沿原契约演进；本次未开放RANGE值偏移、GROUPS/EXCLUDE或一般分布窗口/AQE。固定Spark [CheckAnalysis.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/CheckAnalysis.scala)拒绝窗口DISTINCT，[Analyzer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala)的ExtractWindowExpressions拒绝窗口FILTER；cspark继续拒绝，不将二者当作本版本Spark已有待迁移能力。普通聚合FILTER/DISTINCT规则不变。

验证包含协议v31拒绝/畸形向量，Worker5000行跨chunk的完整/累计/移动及尾部空帧，双Worker真实PG的异型/NULL、多个窗口、混合排名、Join/UNION重复、外部参数及函数撤权；原窗口Gather域与持久计划重放也列入受影响验收。不能由这些样例推断全部Spark窗口语义或物理多机已完成。

<a id="multi-count-partial-merge"></a>
### 普通多参数COUNT的partial/merge（当前实现，无新wire版本）

固定Spark Count.scala只按参数是否全部非NULL更新计数，buffer从零累加并在merge求和。cspark在既有Aggregate分布选择中，将非DISTINCT多参数Count纳入scalar partial/merge；既有零/单个分组键限制不变，多分组键、GroupingSets及含其他complete-only聚合的节点仍保持完整组。DISTINCT参数向量继续拒绝scalar merge，不能相加分区ndv。前文v31初次交付的普通Count完整组限制由此增量替代；窗口仍沿原Gather/native Window。

C++ master在构造旧AggregateSpec前，把普通Count向量降低为`COUNT(CASE WHEN arg1 IS NULL OR arg2 IS NULL ... THEN NULL::BIGINT ELSE 1::BIGINT END)`。该表达式只需计数有效行，参数类型不转换成文本/公共元组；按原顺序保留NULL短路。可失败表达式通过已有acceptance Project物化整个CASE，不能各自提前物化参数而破坏NULL/FILTER的保护。Partial为既有非NULL BIGINT计数状态，Hash/Gather后使用既有SUM、空输入COALESCE零和有检查BIGINT归一化；组域、其他聚合、字段ID和HAVING位置不变。

复用已有CASE/NULL检查/Count/Sum/Project、Dataset/RDD与task协议，没有新kind/字段或版本。公共BoundPlan仍保留原v31参数向量，窗口最低v32规则不变；新造片段按实际表达式/类型保留最低版本，原始输入计划不被原地改写。错误/溢出规则继承既有Count partial/merge，不宣称所有Spark配置的异常与溢出行为完全相同。

验收同时检查物理partial/complete选择及结果，覆盖非空/空输入、NULL组、重复文件、参数NULL、FILTER、HAVING、窄化CAST/除零零交付、NULL前参数短路和保存计划。按函数名相似或总结果正确不能证明使用了partial；相应决策、CASE参数和SUM状态须在计划中可见。

<a id="multi-group-partial-merge"></a>
### 多分组键partial/merge（当前实现，无新wire版本）

固定Spark4.0.1 [AggUtils.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala)的planAggregateWithoutDistinct为全部groupingExpressions建立partial输出及final分组，buffer偏移取分组属性数量。cspark将私有AggregateQuery由单个可选group改为groups向量，沿现有普通Aggregate→Dataset/RDD路径保留全部键；不是新增逻辑/物理计划系统。旧BoundPlan线性入口及LogicalPlan仍按原单键接口填一个元素，零/单键的中间字段名和状态ID布局保持。

Partial Schema先放全部键（私有ID1…G），再放标量聚合状态；merge按全部键分组，状态偏移为G，最终恢复原字段ID/名称/类型/nullable。分发仍用既有首个中间键Hash，同一完整键必然同桶，桶内原生聚合区分其他键/NULL；这是现有分发契约的正确性承接，不声称已复制Spark复合Hash、分布均衡或代价优化。没有将元组变成公共STRUCT，也不将多键压成文本。全局仍Gather，空输入/计数零归一化、参数acceptance和HAVING顺序沿原路径。

只对现有supports_partial_merge批准的普通标量状态开放，包括SUM/COUNT/MIN/MAX、降低后的布尔聚合、非DECIMAL AVG展开状态及普通多参数Count的NULL CASE。DISTINCT、原生Average/统计及任意complete-only混合仍完整组；GroupingSets/ROLLUP/CUBE不因此开放partial。本多键切片初次交付时纯分组仍完整执行；后续已接分区预去重，见partition-local-distinct。若保留整个child并追加验收表达式会超过既有10000列私有Schema上限，选择完整组而不构造非法投影。

验证须看见所有键同时存在于partial和merge及其类型/引用，而不只看reason文字；同时覆盖不同键顺序、计算键、NULL/重复/空输入、浮点/DECIMAL与混合聚合、保存计划、错误零交付及预算fallback。浮点归约沿既有partial语义，不承诺无序分布聚合逐bit等同任意顺序的单任务累加；原始TPC-DS比较标准保持不变。新计划组合及平台验证范围见当前验收，未证明物理多机或Spark全部聚合迁移完成。

<a id="partition-local-distinct"></a>
### 纯分组/DISTINCT分区预去重（当前实现，无新wire版本）

固定Spark4.0.1 [Optimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)的ReplaceDistinctWithAggregate将整行Distinct替换为按全部输出属性分组的Aggregate。cspark既有PG Unique/纯GROUP BY已转换为有键、无聚合状态的普通Aggregate；现在把此形状接入现有partial/merge：分区内先按全部键去重，首个私有键Hash后再按全部键合并。两层均无虚构计数/SUM状态，沿既有groups向量、字段身份恢复和Dataset/RDD路径；没有新节点、类型或协议版本。

NULL按分组相等规则去重，保留完整键元组；仅同首键的不同元组不能合并。空输入必须零行，常量/全NULL键在有输入时恰一行，不能按全局无键聚合制造空输入结果。排序/Limit/Offset沿原全局职责，预去重不能把后置Top-K变成局部结果。PG若已将纯常量DISTINCT转成等价Limit/投影，则沿原计划执行，不声称该查询产生了partial阶段；C++直接有常量键的Aggregate仍使用两层去重。

本增量仅为整行SELECT DISTINCT及无聚合状态GROUP BY；聚合COUNT/SUM DISTINCT仍依既有完整组契约，不套用无状态路径。多阶段Expand、任意子集Deduplicate的非键值选择、集合运算改写与共享CTE不随此改动开放。首键Hash沿原契约，不声称复合Hash均衡或新AQE能力。测试必须同时验证两层Aggregate无状态且有全部键，以及非空/空、重复、NULL、计算/常量、REAL表示、字段身份、保存计划和排序/Limit组合。


<a id="covariance-v33"></a>
### 双参数协方差 v33（当前实现）

固定Spark4.0.1 [Covariance.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Covariance.scala)对两个DOUBLE输入维护计数、两个均值和协同偏差；仅两参数均非NULL的行进入状态。当前迁移其默认结果契约：COVAR_SAMP/COVAR_POP返回nullable DOUBLE，零有效对均NULL，一对有限值时sample为NULL、population为0。PG沿原内置float8,float8签名解析绑定，adapter显式转换到自有DOUBLE参数；来源类型不变。通用UDF注册、CORR及回归族不随之开放。

LocalPlan v33追加CovarianceSamp/Pop枚举，复用v31 arguments段且必须恰好两个DOUBLE参数，与旧argument互斥；结果必须DOUBLE nullable。v1—v32编码含义保持，旧版本/错误类型、数量和NULL性提前拒绝。BoundPlan仍v4，master片段最低版本提升为33，SavedPlan沿嵌套LocalPlan保留。Worker沿固定DuckDB1.4.3 [covar.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/algebraic/covar.cpp)绑定两个原生参数，不构造Count专用row包装。

普通、DISTINCT双参数域、typed CASE FILTER、HAVING及GroupingSets复用已有Aggregate；有一列NULL的对不进入统计，其他聚合/空组域保持。FILTER在PG DISTINCT可能预投影前降低到每参数CASE，保留被排除错误参数的保护与原函数ACL。每个DISTINCT域独立，不能先全局去NULL。WindowAggregate/累计ROWS/RANGE及已有移动ROWS沿原Gather/native Window接入，可与同spec排名组合；窗口DISTINCT/FILTER仍按固定Spark门禁拒绝。

协方差不批准scalar partial/merge：多字段统计状态未进入现有单标量AggregateSpec，完整组Hash/Gather和窗口Gather继续承担完整域。不能相加分区协方差。此处没有新调度器、公共STRUCT或PG Executor业务路径；无需新bootstrap签名，frontend兼容revision2、Portal ABI2不变。

非有限输入实测原生多行NaN传播；没有迁移Spark legacy统计开关、所有浮点状态合并顺序或位级一致性。专项用独立有限公式及记录的浮点容差验证，原始TPC-DS比较标准不变。当前实现与验证入口见[交付记录](../work-items/architecture-evolution.md#covariance-v33)；统计分布状态、CORR/回归族和物理多机仍待补。


<a id="correlation-v34"></a>
### 双参数相关系数 CORR v34（当前实现）

固定Spark4.0.1 [Corr.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Corr.scala)使用两个DOUBLE参数、nullable DOUBLE结果和成对NULL排除，独立维护计数、两个均值、协同偏差及两个平方偏差；相关系数不是可以直接相加的分区标量。cspark沿v33双参数通路新增Correlation kind，普通/DISTINCT/FILTER/HAVING/GroupingSets以及已有完整、累计ROWS/RANGE、移动ROWS窗口均在完整域执行；不开放统计多字段partial/merge或回归族。

v34复用v31 arguments段，无新字段，Correlation=12；必须恰好两个DOUBLE表达式，无旧argument，结果DOUBLE nullable。旧kind编号不变，v33及以前拒绝新kind；master新造片段提升最低34。PG复用原corr(float8,float8)签名和原始OID/ACL，无bootstrap/Portal ABI变更；FILTER仍在PG可能预投影参数前降低到typed CASE，避免错误参数越过过滤保护。来源类型、结果字段ID与显示标签保持。

固定DuckDB1.4.3 [CorrOperation](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/include/core_functions/aggregate/algebraic/corr.hpp)将单对/零方差结果写为NaN。PG前端既定CORR契约返回NULL，故Worker在原生聚合/窗口之后仅对Correlation结果列将native NaN规范为typed NULL；其他列与排名不变，同spec所有窗口先统一执行再做结果投影，不改变窗口行次序。零有效对本身NULL，单有效对和零方差为NULL；正负线性数据相关系数分别为1/-1。实际PG VALUES系统兼容查询独立确认零方差NULL，业务查询仍全部走C++/Worker。

非有限多行输入原生方差状态报错，沿原发布前错误通道零交付；没有迁移Spark legacy单值NaN开关、ANSI零除配置及所有浮点更新/合并顺序，也不承诺位级一致。该差异明确列入类型语义，不能按同名声称完整Spark一致。窗口DISTINCT/FILTER仍拒绝；共享计算、原生UDF注册及物理多机未随此开放。验证见[交付记录](../work-items/architecture-evolution.md#correlation-v34)。


<a id="sql-capabilities-current-validation"></a>
### SQL能力当前实现与最终验证边界

当前公共计划支持BoundPlan v4/v5、LocalPlan最高v63及Portal ABI2。具体能力、限制与对应固定源码见[能力矩阵](../development/sql-capabilities.md)，当前验收口径见[开发进展](../development/README.md)。验收记录只证明对应制品与范围，不把跨版本累计正确性外推为最新制品整批无退化、默认时限全部通过或全部Spark兼容。

<a id="quantified-comparisons-v47"></a>
### 单列比较 ANY / ALL（LocalPlan v47）

不相关单列ANY支持=、<>、<、<=、>、>=，ALL按NOT ANY(比较的否定)降低为既有nullable BOOLEAN Mark结果后取NOT。空右侧ANY为false、ALL为true，包括NULL左值；非空全UNKNOWN结果为NULL，true/false的存在性与NOT保持SQL三值逻辑。右侧重复不增加左侧结果次数；master继续保证Mark消费完整右侧域，不以匹配键Hash丢失其他NULL/空集信息。

PG的ALL SubPlan保留原身份与参数，adapter仅对受控内置比较复制否定算子描述，不更改PG缓存计划；折叠的UNKNOWN表达式恢复为typed NULL比较。Worker对已证明左右参数分别属于各自输入的单一比较直接构造原生LogicalComparisonJoin MARK，避免通用Join构造把单侧UNKNOWN下推为任意条件Join；其他已有形状仍沿原绑定/校验。v47仅扩展既有Mark比较准入，旧布局保持，旧版本仍拒绝非等值比较。一般关联Apply、多列量化比较及超出已有表达式能力的形状不由此开放。验证见[持续交付](../work-items/sql-foundations.md)。

<a id="fractional-ranking-v46"></a>
### PERCENT_RANK / CUME_DIST（LocalPlan v46）

沿现有排名节点增加两个kind，返回非空DOUBLE；PERCENT_RANK为(rank−1)/(分区行数−1)，单行分区为0；CUME_DIST为当前peer末行位置/分区行数。无排序时全分区同peer，分别为0和1。排序方向、NULL顺序、多键及完整分区域沿原契约；与聚合/LAG同spec时复用同一原生Window。排名结果与frame无关，不借此放开聚合帧。

PG17.4 windowfuncs.c与固定DuckDB1.4.3 window_rank_function.cpp的分区/peer定义一致。Worker直接绑定WINDOW_PERCENT_RANK/WINDOW_CUME_DIST，master仍负责Hash/Gather完整分区。v46复用v45字节布局，旧kind数值及v1–45含义保留；独立及混合排名均校验最低版本和DOUBLE非空Schema，master新建片段不得降级。无新的调度、结果或状态权威。实际验证见[交付证据](../work-items/sql-foundations.md)。

<a id="lag-lead-v40"></a>
<a id="lag-lead-v45"></a>
### LAG / LEAD（v45描述，v50按需求值）

既有 window 节点以有类型参数向量保存方向、value、INTEGER offset 和同共同类型 default；输出跟在聚合、排名之后，默认值只替换不存在的目标行，目标 NULL 和 NULL offset 均保留 NULL。分区域由 master 沿既有窗口 Hash/Gather 契约保证，Worker 原生绑定，同 spec 所有输出共享同一行顺序。offset 行访问与帧内聚合范围分开，但 PG frame offset 的独立 NULL/负值检查须保留。

固定PG按需计算参数而DuckDB原生窗口提前计算。v45–49继续只允许安全参数；v50在原window_offsets描述上开放已有表达式范围内的可失败参数。offset属于当前行；NULL offset直接NULL。Worker对可失败value/default先在同一个原生Window内移动value引用的原始字段及独立存在标记，再以typed CASE保护：越界只计算当前行default，存在目标只在该目标字段上计算value，不把目标NULL误作越界。私有原始字段/标记在最终投影剔除，聚合、排名、其他取值函数与原公开Schema保持；完整分区、OutputTracker与Attempt不变。offset沿当前行求值，既有非volatile/受控函数准入不变，未开放任意UDF。

v50保留v49字节布局，校验器及master新造片段保留最低版本；旧版本不得接受新求值语义。固定DOUBLE零除/CAST舍入规则不因lazy扩展改变；SQLSTATE仍沿既有错误通道，不承诺全部PG错误码。来源历史见[LAG/LEAD](../work-items/lag-lead.md)，当前SQL/Worker/恢复证据见[持续交付](../work-items/sql-foundations.md)。


<a id="cte-two-step-authorized"></a>
### CTE安全内联与查询内共享物化

固定Spark4.0.1 InlineCTE.shouldInline允许确定性非递归CTE多次引用内联，ReplaceCTERefWithRepartition及ReuseExchangeAndSubquery为未内联CTE和物理复用提供独立机制。cspark分别保留安全内联与显式共享根，不将所有多引用强制物化，也不承诺一般自动公共子计划复用。

安全内联：默认多引用CTE在PG绑定后要求不可变表达式（contain_mutable_functions为假），在作用域调整与复制中展开；单次引用及显式NOT MATERIALIZED沿非volatile规则。递归、修改/锁行与volatile拒绝；一般STABLE不自动视为查询内纯函数。展开后逐表达式走owned白名单、字段身份、类型推导和原始函数ACL，不运行任意UDF，不承诺多引用只计算一次。

共享物化：显式MATERIALIZED仅接受不可变、无副作用的非递归SELECT，保留一个共享根与各引用独立输出映射。沿BoundPlan共享根元数据、Dataset/RDD及StagePlanner物化边界形成一个生产者。共享根是完整关系结果而非聚合中间状态；消费者不同Hash/Broadcast/Gather要求在共享根之后组织，不能再次融合或复制生产者。Worker执行普通LocalPlan和现有中间结果，不新增CTE执行内核、全局缓存或临时业务表。

调度继续复用DAGScheduler/TaskScheduler；有效输出唯一权威为OutputTracker。第一版按查询生命周期保留共享输出并验证租约，AQE对跨共享分支重映射无证明时回退，不能单方面改变共享生产者布局。正常执行的AQE修订沿查询内当前计划和增量写入状态追加，不为每次新决策重放已有历史；只校验本次物化绑定和决策，成功持久化后才激活新任务。内存计划判等可逐字段比较执行契约，已提交基准必须与调用方的可变别名隔离；写入仍使用原规范编解码校验，不能以比较缓存替代物化/Attempt证明。完整历史链重放保留在显式恢复入口；这不是新增master HA。恢复沿保存执行DAG、TaskIdentity/Attempt、文件摘要与Worker incarnation核对；generation只是当前tracker失效围栏，不单独授权跨恢复复用。多消费者不同输入布局、同Task多引用、自连接、NULL/重复/空结果、丢块/Worker丢失/Coordinator恢复和旧Attempt晚到都须真实验证，不能以现有菱形图测试代替CTE贯通证明。实现交接见下文，实际验证以对应交付记录为准。


<a id="cte-shared-root-runtime"></a>
#### 第二步当前实现：共享根到执行DAG

BoundPlan v5在既有图上追加shared_roots，图节点ID同时充当查询内生产者身份；v4无元数据时保持原编码。master在关系优化中保留共享根身份与完整字段集合，在最终关系Dataset（含聚合完整结果）标记共享物化，RDD携带此边界。StagePlanner在任何消费者布局之前通过现有materialized_缓存创建中立生产者；显式区分“正在构建该根的中立结果”与“正在为该根构建Exchange”，避免同一root_op指针使不同Hash/Broadcast消费者重新融合生产者。多输出共享Operator的中立结果一起登记；消费者Exchange仅输出自身所需端口，避免额外端口绕过边界。

共享输出仍由现有OutputTracker选中Attempt管理，普通Task文件依赖进入原执行DAG，无新调度器、Worker算子、Task/ExecutionPlan版本或跨查询缓存。优化器的共享根消费者围栏阻止Project删除/合并/分支裁剪穿透，TopK不吞掉共享Sort；已有AQE可合法改变消费者，现有分支重映射无证明时仍回退。PG作用域与SQL入口见下一节。执行DAG测试不能替代最终SQL、一般AQE与恢复组合、Linux或物理多机证明。


<a id="cte-materialized-sql"></a>
#### 第二步SQL贯通：保留的CTE定义与独立引用

PG保留显式MATERIALIZED的不可变、无副作用、非递归SELECT；这是PG前端的保留控制，不宣称Spark采用同一语法。默认不可变多引用与NOT MATERIALIZED仍沿第一步安全内联，符合已采用的Spark InlineCTE方向，不将所有默认多引用强制物化。volatile、一般STABLE、修改/递归/锁行及一般UDF仍拒绝；不借此改变既有表达式白名单或释放一般关联Apply。该切片不是Spark任意公共子计划canonicalize/ReuseExchangeAndSubquery的完整实现；自动公共子计划复用及成本选择仍待扩展。

QueryScope新增词法父作用域与CTE定义集合，按ctelevelsup和名称绑定定义，按列位置而非显示名追踪输出。转换按CTE体与派生输入优先，再更新CTE/RTE列OID/typmod/collation和外层Var；聚合/除法变为自有DOUBLE或固定DECIMAL时，缓存Describe仍与公共Schema一致。共享作用域只在PG当前转换中存在，真实来源在每个验证上下文中去重编号；标量子查询验证暂用自己的编号后恢复父上下文，防多来源CTE编号串位。作用域深度/数量及PG栈检查保留；原函数ACL身份在任何内联/数值重写前保存，表/函数权限在规划及Portal适配重检，缓存不能绕过撤权。

固定PG17.4源码`optimizer/plan/subselect.c:SS_process_ctes`的CTE_SUBLINK使用特殊setParam作生产者间通信，不能当普通标量结果。converter跳过该特殊InitPlan值路径，只用CteScan.ctePlanId索引自有PlannedStmt子计划并有循环/范围围栏；一个生产者仅转换一次。每个CteScan按生产者可见输出位置生成自己的Project/谓词，C++适配器将SHARED_ROOT私有标记变为BoundPlan v5共享根元数据，不把PG指针/OID/slot/cteParam送入公共图。PG Sort/Hash/Material选择仍不决定分布式实现；master沿既有根标记和Dataset/RDD选择中立物化与分支布局，Worker不感知CTE。无需修改PG Portal ABI2核心补丁或Task/ExecutionPlan版本，模块/master仍需匹配v5能力。

显式物化根保留完整表达式求值域，外层空过滤不能隐藏根内错误；未使用定义不进入执行图，不执行它。非空/NULL/重复/空输出、层级与同名遮蔽、DECIMAL与AVG类型、窗口/ROLLUP、标量基数、参数及权限必须由真实SQL验证。保存PG产生的公共计划可重放同一共享生产者；Coordinator崩溃后只依赖保存执行DAG，不重新调用PG或恢复PG内部参数。恒假无来源Result由v35 Empty契约承接，非空literal/VALUES沿[v52](#literal-relation-v52)；SQL正确性与默认期限通过分别记入验收记录。


<a id="literal-relation-v52"></a>
### 有类型常量关系（LocalPlan v52）

v52的Values（枚举末尾追加33）是零输入、有非空Schema的关系叶；v57的完整输入扩展见[后续契约](#input-values-v57)。expressions按行优先排列，列宽取Schema宽度，表达式数须为非零整行且不超过10000。每个表达式只可使用已有无输入表达式契约，类型与对应列精确相同，nullable不能超过公开列声明；它不引用来源字段。零行仍使用Empty，两者不能互相替代。v52沿既有字节布局，由kind区分行优先含义；v1–51拒绝新kind，不把多行表达式解释为投影。

master沿既有零输入Dataset/RDD/Stage路径安排一个完整逻辑分区；当另一个算子消费该全局叶时保留既有发布边界，不向多个消费者分区克隆常量袋。Worker直接构造固定DuckDB1.4.3的LogicalExpressionGet(types, rows)，以LogicalDummyScan提供原生表达式计算上下文；没有扫描假来源、业务SQL生成或新的调度权威。公开输出、Attempt/OutputTracker与原DAG恢复保持已有契约。

PG已接ValuesScan与非空Result：VALUES先按完整列和共享converter求公共类型/精度，再更新Vars与Describe；无约束NUMERIC NULL不作为精度约束。ValuesScan在PG清理RTE类型列表后使用保留Var的类型签名，未使用列从完整行集推导，不能按首行定型。非空Result使用单行Values种子，再执行原qual/one-time qual和结果投影，false/NULL不计算被挡住的输出。纯VALUES关系查询进入C++ Portal路径；系统表加VALUES的元数据查询保留本地兼容路由，既有受控函数、权限和会话边界保持。独立、派生、JOIN、非递归CTE、集合及窗口已有SQL与停PG恢复证据；安全的内部子查询单元格已沿[v57](#input-values-v57)接入；可失败生产者/单元格、LATERAL及未开放日期转换仍是明确缺口，见[持续补齐](../development/sql-foundations.md)与[交付记录](../work-items/sql-foundations.md)。

<a id="empty-relation-v35"></a>
### 有类型的空关系（LocalPlan v35）

固定Spark4.0.1 [LocalRelation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/LocalRelation.scala)保留已解析的输出属性和空data；[PropagateEmptyRelation](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/PropagateEmptyRelation.scala)明确区分空输入分组聚合与全局聚合。cspark本步迁移的是有Schema、恒零行、无来源依赖的关系契约，不声称已迁移全部空关系传播规则、消除所有空任务或支持一般常量/VALUES关系。

LocalPlan v35在枚举末尾追加Empty（29）：无子节点、输入端口、谓词、输出表达式或聚合状态，仅携带非空Schema，结果恒零行。叶节点按一个完整逻辑分区规划；关系降低沿既有DatasetOperator/RDDOperator，不构造假来源TableDefinition。StagePlanner在另一个算子消费该零输入叶时先发布其结果，使Join保留真实类型化读端口及完整输入域，不能把Global叶克隆到多个消费者分区。第一版可产生一个空Task/中间文件，不把这当作已实现Spark的零任务优化；后续可独立做有证明的空分支消除。

公共BoundPlan v4/v5图在内嵌v35时允许零来源，仍由同一LocalPlan校验器保证所有叶和端口合法、可达；旧局部版本拒绝零端口/新kind。类型化Task仅在v35且片段无输入端口时可无输入文件，legacy继续拒绝；Task/ExecutionPlan外壳格式不变，接收端通过嵌套LocalPlan版本拒绝不支持的制品。无来源Gateway跳过空read_context请求（该协议仍要求正来源数），正常Submit仍验证principal；PG原分析/规划/Portal表与函数权限准入保留，不能因空结果绕过撤权。

PG的WHERE false/NULL等可能成为无来源Result，且全空UNION的targetlist可保留指向已裁剪RTE_SUBQUERY的Var。只有可证明resconstantqual含布尔false/NULL的无来源Result接Empty：这些Var只保留原OID/typmod类型签名，不求不存在的值；非空无来源Result沿v52单行种子与受保护投影接入。常量NULL比较的ANY若RHS是可证明空Result（可穿过不增加行或求值的Material包装），结果false、NOT IN结果true；不是一般非等号/关联SubPlan准入。其他输出仍走现有表达式白名单、类型/字段与转换规则。

Worker直接构造固定DuckDB1.4.3的LogicalEmptyResult(return_types,column_bindings)，不生成SQL、不扫描借来的表或制造一行NULL。完整聚合在空关系上保留COUNT=0/SUM=NULL的一行，普通分组无组，ROLLUP的空分组仍沿GroupingSets契约产生总计。保存的零输入执行DAG、选中Attempt、输出摘要和原重试预算沿现有恢复链路；无外部来源的检查点无需PG重编译。原始Q4/Q11/Q74的门禁与超时变化、NULL/重复/连接/集合/精度及恢复证据以[实际验收](../work-items/architecture-evolution.md#empty-relation-v35)为准。


空关系传播优化与有类型Empty叶是不同能力；前者不由v35自动开放。不能因原始case超时修改SQL、来源类型、比较标准或既定角色职责。当前范围和证据索引见[开发状态](../development/README.md)。


<a id="text-repeat-v36"></a>
### 文本重复 REPEAT（LocalPlan v36）

固定Spark4.0.1 [StringRepeat/UTF8String.repeat](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/common/unsafe/src/main/java/org/apache/spark/unsafe/types/UTF8String.java)按UTF8字节重复，非正次数返回空串；NULL严格传播。PG17.4 `src/backend/utils/adt/oracle_compat.c::repeat`要求text/INTEGER，负数归零，实际字节数加VARHDRSZ须满足MaxAllocSize。固定DuckDB1.4.3 [RepeatFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/scalar/string/repeat.cpp)已有VARCHAR/BIGINT原生实现；cspark只开放文本签名。

共享ScalarContract新增TextRepeat（最低v36、requires_acceptance=true），公共结果VARCHAR，nullable为两个输入NULL性的或；次数显式有检查转INTEGER。PG精确pg_catalog内置repeat经原转换链进入公共表达式，保留原函数EXECUTE权限、Portal ABI2和既有参数/Describe链路。Worker先严格NULL，再以BIGINT字节长度乘次数检查结果不大于1073741819，超限在分配前报错，最后绑定DuckDB原生repeat；非正次数和空文本不分配大结果。此上限保留PG的MaxAllocSize而非宣称与Spark最大数组长度一致。输入错误仍沿既有任务验收边界，不被LIMIT/TopK吞掉。未增加关系节点、Task/ExecutionPlan字段、调度或AQE分支；v35拒绝新表达式，v36复用原Scalar编解码。ARRAY/BINARY重复和一般UDF未开放。实现与真实验证见[交付记录](../work-items/architecture-evolution.md#text-repeat-v36)。


<a id="regr-count"></a>
### REGR_COUNT：PG参数对守卫（LocalPlan v61）

固定Spark4.0.1 [linearRegression.scala::RegrCount](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/linearRegression.scala)以RuntimeReplaceableAggregate替换为Count(left,right)。PG17.4 `pg_proc.dat`则绑定regr_count(float8,float8)→int8，`pg_aggregate.dat`以int8inc_float8_float8/int8pl及初值0实现；`execExpr.c::ExecBuildAggTrans`先求参数，再检查严格转移函数的NULL输入，窗口同样在帧成员判定后求两个参数。PG参数一边为NULL不能屏蔽另一边的表达式错误；FILTER不选中的行仍不求参数。不能仅用普通多参数COUNT的NULL短路别名代替这一求值要求。

adapter保留原DOUBLE绑定与函数OID权限，并将拥有描述降低为Count(guard(x,y),COALESCE(x,0::DOUBLE),COALESCE(y,0::DOUBLE))。私有Scalar `__cspark_regr_pair`最低v61，精确两个DOUBLE输入，返回nullable BIGINT：两参数都非NULL为1，否则NULL。Worker以SPECIAL_HANDLING的原生函数先计算全部参数，再判NULL；保守NULL性及错误标记保持求值边界。后两项填充仅作用于已被guard排除的NULL pair，合法pair仍是原值，所以三元组与原非NULL二元组具有同一DISTINCT等价关系；同时避免COUNT的NULL-OR归约因常量NULL把guard整个消掉。没有将来源类型转换为文本，也未开放公共STRUCT/LIST或用户UDF。

普通计数沿既有partial/merge，DISTINCT保持完整组；窗口复用完整/累计/移动帧与同spec排名，空帧0，DISTINCT/FILTER窗口仍拒绝。等值关联全局聚合保留无匹配默认0、完整空输入0及原EXECUTE权限。普通多参数COUNT的partial和窗口NULL短路保留；其DISTINCT完整域同样先遵守NULL/FILTER保护，PG预排序投影的修正见[聚合输入边界](#aggregate-input-evaluation)。非相关、关联、FILTER和共享CTE均不新增规划/调度权威。

v61复用已有Scalar及calendar_offset字节布局；公共校验拒绝v60及以下携带新守卫，master凡携带该表达式的新片段自动提升版本，保存及恢复保留表达式。v1–60旧COUNT描述不被猜测重解释：早期REGR_COUNT已降成无身份的Count，无法从旧wire可靠区分普通COUNT；若需要本修正的PG参数错误语义，应由PG重新编译原查询为v61，不能声称旧wire自动恢复丢失的函数身份。BoundPlan/Task/ExecutionPlan/Portal版本不变，未验证混合部署。

独立PG17.4 oracle对DISTINCT/FILTER关闭`enable_presorted_aggregate`，因为其默认预排序会在FILTER之前投影错误参数；两种真实计划与结果均保留证据。这不修改业务PG配置，也不让PG物理投影决定C++逻辑求值边界。实际运行、NULL/错误与旧COUNT兼容、保存图恢复证据见[持续交付](../work-items/sql-foundations.md)。


<a id="regression-means-v37"></a>
### 成对回归均值 REGR_AVGX/REGR_AVGY（LocalPlan v37）

固定Spark4.0.1 [linearRegression.scala::RegrAvgX/RegrAvgY](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/linearRegression.scala)将成对非NULL条件下的右/左值交给Average。PG17.4原生签名均DOUBLE,DOUBLE→DOUBLE；本批保留PG绑定/原函数ACL，普通、FILTER及窗口的有效行必须两列均非NULL，空输入/空组/空帧结果NULL。

LocalPlan v37在聚合枚举末尾追加RegressionAvgX/RegressionAvgY（13/14），复用既有双参数arguments向量、完整组Hash/Gather与Window原生路径，不引入新关系图或调度器。输出nullable DOUBLE、两个DOUBLE参数；v36拒绝新kind，master片段生成和adapter均提升最低版本。Worker绑定DuckDB1.4.3 [regr_avg.cpp](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/regression/regr_avg.cpp)的二元原生聚合：成对排NULL，分别sum(x)/n及sum(y)/n。保持完整域，不把已经算出的均值当可加状态，未开放统计状态partial/merge。

DISTINCT按PG已解析的整对值去重，不能把REGR_AVGX(DISTINCT y,x)盲目写成AVG(DISTINCT x)：不同y、相同x仍为不同输入对。这里保留PG双参数去重域及既有DuckDB原生契约，不宣称与Spark ReplaceExpressions之后的单表达式DISTINCT域完全相同。FILTER在PG规划投影前分别CASE保护两边，不提前求值被过滤的可失败输入；窗口DISTINCT/FILTER继续拒绝。原始函数权限、查询内来源、共享CTE、取消/恢复沿原机制；PG core ABI2和ExecutionPlan/Task外壳不变。实际实现/证据见[交付记录](../work-items/architecture-evolution.md#regression-means-v37)。


当前开发范围、验收结论与后续专项统一维护在[开发状态](../development/README.md)，本设计不产生额外功能或回归任务授权。

### AQE activation state and exception contract (2026-10-26)

Current activation is serialized under the query scheduler state lock in
DAGScheduler::submit_ready. The coordinator first persists the adaptive revision,
then updates StageOutputTracker (Shuffle registration, OutputTracker and
MaterializationState), StageExecutionState, and finally its ExecutionPlan.
Only after prepare returns can the DAG restore/begin/submit revised tasks.
MaterializationState validates the full plan and permits only declared task
changes, preserving selected Attempt/generation authority. StageExecutionState
requires waiting_dependencies and round zero, unchanged parents and unique tasks.

This is **not** an atomic multi-object installation or a rollback transaction.
Allocations, contract checks, copies or lifecycle-log writes can throw after an
earlier object was updated. The exception leaves prepare, preventing revised
submission on that path; NetworkCoordinator::execute fences the query, abandons
scheduling, aborts lifecycle and cleans up. Failure-handling filesystem errors
can themselves throw; no proof of unconditional successful cleanup is claimed.
The same partially changed coordinator must not be reused. A fresh resume uses
the durable revision chain plus receipt validation, never partial memory or
telemetry. Durable append can already exist when activation fails. Any future
prepare/install refactor must retain these publication/selection/recovery
contracts and explicitly test failures between each state owner; observations
alone do not prove allocation-failure atomicity. Master HA remains out of scope.

AQE activation observability is advisory and optional, specified in
[benchmarking](../benchmarking.md#aqe-activation-trace-and-metrics). It instruments
existing operations without changing operation ordering, validation, locks,
plan encoding, persistence or optimizer decisions.

Activation comparison update: the expected old-plan-plus-declared-task-updates
is compared by exact owned-field equality instead of two encoding round trips.
The graph check remains. Under the same query lock, AdaptivePlanWriter can lend
private-construction ValidatedAdaptivePlan evidence over its independent decoded
committed state and query identity; activation must match every field before
reusing its full codec size/count/version/NUL validation. This evidence is borrowed
only for the immediate activation and must not outlive or cross updates to its
writer. Other callers still perform the original canonical encoding/round-trip
gate once on the proposed plan, then enforce the same exact task-change contract.
No raw plan supplied by a caller can mint validation evidence. Persistence,
selected-output authority and the non-atomic installation/error contract above
are unchanged; this is neither HA nor an atomic activation redesign.

AQE decision-record observability extends the same optional query-local telemetry
through preparation and AdaptivePlanWriter, without changing any state or durable
operation. Record spans bind to proposed next activation ordinal; a successful
span is not authority that a revision was committed or activated. Recovery always
uses durable checkpoints and receipt validation. Parent/child phase boundaries,
resource bounds and export limitations are defined in
[benchmarking](../benchmarking.md#aqe-decision-record-timing).

AQE snapshot reuse: an additive encode_plan overload can retain the independent
ExecutionPlan produced by its existing mandatory decode/validation. The original
two-argument interface delegates with no output; codec bytes, limits and version/
query/graph checks remain identical. AdaptivePlanWriter keeps this decoded result
as private pending state, replacing its second decode of the same bytes. Only
after successful durable publication does it swap the pending state into its
committed snapshot; any earlier rejection discards it. Caller expressions are
never used as the committed graph, and full recovery replay is unchanged.

AQE policy is default-on and can be disabled explicitly for new queries using
NetworkOptions::aqe_enabled (service CLI: --aqe on|off). Disabled execution uses
the initial physical plan and skips only new AQE decisions/proofs/revisions and
activation. Ordinary scheduling, selected-output authority, statistics, failure
retry and recovery checks remain. Query context persists effective policy:
default-on retains v1 format; disabled writes v2 with an explicit boolean. Resume
accepts old v1 as on, restores saved options and continues to replay any existing
committed revisions independently of process defaults. This is not session SET,
hot reload, removal of persistence, or permission to ignore a prior revision.


<a id="shuffle-distribution-completion"></a>
### 按完整等价域分发与末端范围排序（当前实现，LocalPlan v38/v39）

master 为有分区键的已有窗口、具有等值键的内/外/Semi/Anti Join、集合运算及分组集合选择可证明的 Hash 域。私有 Project 准备计算键，组合键使用固定 DuckDB hash 的精确 DECIMAL(20,0) 值；原始分组/分区键和完整 Join 谓词始终保留，hash 冲突不能代替语义比较。安全计算 Join 键沿已有规则扩至外连接/Semi/Anti；整个谓词的可失败求值门禁不撤回。Mark 仍要求全局右侧空/NULL 域，非等值外连接仍需要完整匹配域，不无条件改为 Hash。

窗口同一逻辑分区必须完整落在一个 Task，之后由 DuckDB 排序和计算原 frame；没有 PARTITION BY 时仍 Gather。集合运算按完整行等价类双侧 Hash 后计算重复次数。GroupingSets 对每个显式 set 分支：非空组按实际分组键 Hash，可合并空总计沿原 partial/merge，再袋 Union 保留重复集合与 GROUPING 位语义；未迁移 Expand。普通多键 partial/merge、完整组 DISTINCT/统计沿组合键分发；完整组和统计状态能否合并是另一项契约，不能因增加 Shuffle 就把状态按标量相加。超过固定私有列/图预算保留完整域回退。

末端 Sort（可后接仅 Project/Filter）可选择 Range Exchange。源前缀经现有中立共享 Stage 固定一次，MIN/MAX partial/merge 提供全部生产者共用的 leading-key 界，内部 RangeBucket 将行单调映射到整数桶；NULL 进入相应端点，同一 leading key 不分裂。每桶按完整 SortOrder 原生排序，结果 Task 按范围编号交付；CLI 对已有有序文件保序拼接，PG 按有序分区消费。此插值实现没有 Spark RangePartitioner 的采样/分位点/倾斜能力，不证明负载均衡。有限 Sort→Limit 保留 LocalTopK；内部排序、共享排序、全局 Limit 或证明不足不因此获得一般范围/顺序满足能力。

LocalPlan v38 增加内部 PartitionHash Scalar，v39 增加 RangeBucket 与 PartitionSort。Task v5 / ExecutionPlan v12 增加 Range 布局及有界直接桶号路由，旧版本原布局读取保留；BoundPlan v4/v5、Result v2/v3、Remote v7 与 Portal ABI2/兼容 revision2 不变。Worker 通告/准入统一 Task 5。Range 的键/方向/NULL、桶完整覆盖、Task 范围顺序与规范片段在持久图重验，未经证明的 AQE 合并/倾斜改写继续拒绝。没有第二套执行或恢复权威。

固定 DuckDB 1.4.3 的等值加残余 Semi/Anti 误判重复行已有 SQL 与 Worker 独立反例；Anti 在 native 绑定用左外连接存在标记保留原袋，Semi 用 task-local 行身份及实际 Inner 匹配保留原袋，纯等值和原非等值分支保留。该实现修正不改变 Anti 的公共关系语义或 wire kind。完整源码对应、反例、验证与限制见[交付记录](../work-items/shuffle-distribution.md)。

<a id="temporal-casts-v53"></a>
### 无时区日期转换（LocalPlan v53）

DATE→TIMESTAMP补零时刻，TIMESTAMP→DATE取历法日期，保留微秒输入、NULL与原生有限范围检查；无时区转换不读取会话TimeZone。公共Cast复用既有节点和v49布局，v53门禁及master新建片段版本提升保持保存/恢复合同。Worker直接使用固定DuckDB1.4.3原生有类型CAST；不将日期或时间戳经浮点数中转。DATE/TIMESTAMP共同类型为TIMESTAMP，用于VALUES、条件表达式及集合分支；PG绑定与权限保留，前端仅增加固定pg_catalog timestamp(date)/date(timestamp)重载。

值域仍按[类型合同](types.md)区分来源与PG字面量/参数：PG DATE有限ISO 1—9999入口不因此扩大，超出原生TIMESTAMP范围的来源日期明确报错。DATE/TIMESTAMPTZ、TIME及命名时区转换不在本切片；不能据此宣称完整PG时间函数兼容。测试与实际制品见[持续交付](../work-items/sql-foundations.md)。

<a id="ntile-v54"></a>
### NTILE（LocalPlan v54）

固定PG17.4 `windowfuncs.c::window_ntile`的初始化域不能替换为DuckDB原生NTILE逐行桶数：分区当前行参数为NULL时输出NULL并保持未初始化，首次非NULL INTEGER桶数必须大于0，初始化后忽略后续行参数。分桶边界仍按完整分区行数计算，前缀NULL行不从总数扣除；前面的较大桶按余数优先，桶数大于行数时每个被分配的行占一桶。返回INTEGER nullable，零输入不检查参数，帧与EXCLUDE不改变NTILE结果；与敏感函数同spec时那些函数仍使用各自帧。

v54在既有window_values描述追加Ntile=3，value是INTEGER桶表达式、无index，不增加wire字段，v53及更早明确拒绝。PG仅转换受控内置重载，数字归一后保持INTEGER参数；master保留原窗口完整域、输出字段身份及新版本。Worker用原生窗口收集参数引用的原始字段和同序ROW_NUMBER，私有类型化回调在当前行之前的原始行上按需计算，至首个非NULL为止；不计算后续参数，不把任务私有LIST/STRUCT暴露到公共Schema，也不把函数正文或业务SQL交给执行器。受控表达式仍不可带易变/UDF副作用，求值中合作检查取消；输出发布与Attempt保持原机制。

有限LIMIT在同任务、仅Project/匹配的无分区Window排序链上可把请求行数（含OFFSET）限制放在私有桶结果投影之前，分区输入与总数仍完整；不将该截断穿过Filter、分区窗口、不匹配的Sort或物化边界。可失败/未证明安全的动态桶参数遇到Filter或分区窗口之后的有限LIMIT，adapter当前明确报0A000，待补完整消费者需求域；已知正整数字面量或NULL参数可沿普通路径执行。外部排序若需要完整结果，窗口参数错误仍在LIMIT前发生。一般条件子图及更多消费者求值域继续沿当前任务审计，不能把本切片当作所有关系组合的完成证明。实际参数、NULL/空集、peer、混合帧、跨chunk及持久恢复证据见[交付记录](../work-items/sql-foundations.md)。

<a id="exact-range-v55"></a>
### RANGE数值偏移与一般非偏移边界（LocalPlan v55）

LocalRangeFrame保存start/end及可选有类型常量偏移，与ROWS/GROUPS互斥；v55增加独立range_frame段，v1–54布局保持，旧接收端拒绝。offset仅用于PRECEDING/FOLLOWING，偏移表达式无输入列引用。PG保留绑定和初始规划，adapter将WindowAgg的RANGE边界转换为自有描述；C++ master保持完整分区、稳定字段和版本，AQE精确比较边界及两个偏移。v55偏移为整数/固定DECIMAL，恰好一个数值排序键；FLOAT/DOUBLE已沿[v56](#floating-range-v56)扩展，DATE/TIMESTAMP的INTERVAL偏移见[v59](#calendar-range-v59)，TIME沿[v60](#time-range-v60)接入，TIMESTAMPTZ继续补齐。没有偏移的CURRENT ROW/UNBOUNDED组合不要求数值键，支持原有多键peer/无ORDER BY语义。

PG `in_range_int8_int8`在base±offset溢出时按真实边界比较，不应转成算术错误。Worker将整数/DECIMAL排序键映射为任务私有HUGEINT（DECIMAL使用原始未缩放整数，UBIGINT显式保留UINT64完整域），在十进制字符串上精确计算边界。超过所有公共数值键的阈值用±10^38哨兵表示；偏移先按排序键的十进制网格作方向一致的ceil/floor，再进行有符号运算，不先截断大偏移，也不经DOUBLE。例：NUMERIC(4,2)键的0.005 FOLLOWING起点需要上取整到下一格，终点需下取整，因此两者相同偏移可形成空帧。升降序比较都沿原生范围二分查找；NULL保持peer边界，非NULL键遇负偏移明确失败，NULL偏移失败，零输入不执行边界比较。

原生Window的RANGE起止和EXCLUDE用于聚合及FIRST/LAST/NTH；排名、LAG/LEAD和NTILE继续自身完整域语义，私有键变换保持排序与peer等价。不存在Worker业务SQL、并行规划器或新公共HUGEINT类型；持久计划只保存自有帧/表达式，Worker恢复时重新绑定任务内实现。取消、Attempt和结果发布仍沿既有路径。范围、独立高精度oracle和保存恢复证据见[交付记录](../work-items/sql-foundations.md)。

<a id="floating-range-v56"></a>
### FLOAT/DOUBLE RANGE偏移（LocalPlan v56）

v56复用v55 LocalRangeFrame字节布局，新增浮点排序键/偏移准入；exact整数/DECIMAL路径仍只接受精确偏移。PG负责绑定和初始规划，master保持窗口完整分区与最低版本，Worker直接绑定原生窗口边界。FLOAT键在任务内精确拓宽成DOUBLE计算边界，公开FLOAT列及结果类型保持；不将精确DECIMAL键改走浮点路径。

固定PG17.4 `float.c::in_range_float8_float8/in_range_float4_float8`在非NULL键比较时拒绝负/NaN偏移，NaN键按高于普通数值排序且彼此为peer；有限加减溢出允许产生有符号无穷。base与offset同时无穷且相消时，PG对所有非NaN候选返回true，因此lower边界取负无穷、upper边界取正无穷；NaN候选仍按其排序位置判断。Worker私有类型化回调实现这些规则，不使用会提前拒绝溢出的普通算术函数。零输入或NULL键不发生in_range比较；NULL偏移按既有帧入口失败。

固定DuckDB1.4.3的offset FOLLOWING起点/PRECEDING终点二分范围会以当前行截断相等peers；当零偏移、浮点舍入、NaN或无穷使计算边界等于当前键时，这会漏行。当前Worker把该边界标记为原生peer起止，获得完整peer组；修正同时覆盖v55精确键零偏移，EXCLUDE仍在原帧上应用。不匹配消费者求值域的其他边界仍按本任务继续审计。独立PG pairwise oracle、跨chunk及保存恢复证据见[交付记录](../work-items/sql-foundations.md)。

<a id="calendar-range-v59"></a>
### 日期时间RANGE偏移（LocalPlan v59）

LocalRangeFrame在v59增加互斥的start_calendar/end_calendar：有符号int32月份、天数及int64微秒，另有-1/0/+1无穷标记；无穷时有限分量为零。仅接一个DATE或无时区TIMESTAMP排序键、INTERVAL字面量或外部参数，不增加公共INTERVAL列类型、Parquet存储或普通INTERVAL结果表达式。PG保留解析、函数权限、初始计划和每次Portal参数绑定；缓存验证不保留参数值，类型化月份不能折算成固定秒数。DATE字面量仍沿原有公元1–9999准入，时间计算沿既有PG/DuckDB有限范围检查；不宣称两引擎所有有限时间互相可表示。

Worker按固定PG17.4 timestamp.c的月份（月底夹取）→天→微秒顺序计算，逐步检查范围；间隔非负按PG的30天月比较规则，以宽整数作符号判断。非NULL键遇负偏移报错，NULL键保持peer；远端负偏移/越界沿既有XX000，NULL偏移22004，不宣称补齐PG远端SQLSTATE映射。正无穷及与无穷base相消沿PG in_range支持函数处理。DATE在任务内提升到TIMESTAMP，公开字段仍为DATE。TIME沿[v60](#time-range-v60)接入，TIMESTAMPTZ纯微秒沿[v62](#instant-range-v62)接入，带月/日及复杂偏移表达式尚未接通，不把Worker本地时区当作PG会话时区。

混合分量的非负间隔可能让实际边界跨向PRECEDING/FOLLOWING另一侧，且月底微秒可使连续排序行的原始边界回退。PG17.4 nodeWindowAgg.c的frame head/tail始终向前，并在每行更新辅助指针；因此先用原生前缀MAX（升序）或MIN（降序）保留该可观察边界，再用有条件保护的原生RANGE方向组合选择正确结果。相等边界仍使用完整peer模式，EXCLUDE由原生窗口作用于真实帧。DuckDB1.4.3交叉端点及EXCLUDE TIES的空域问题沿[排除前空帧契约](#empty-window-frame)统一修正；COUNT 0与其他聚合/取值NULL不能被未选窗口变体覆盖。

FIRST/LAST/NTH可失败value继续只在实际选中的帧行求值；任务私有取值映射能携带方向选择表达式，不能误取某个未选窗口变体的列。排名、LAG/LEAD仍按完整排序分区。有限LIMIT消费者可能提前计算尚未请求的日历边界，当前明确拒绝该未证明安全的形状（包括重建排序属性），继续按需求域补齐；条件EXISTS也不能把可失败日历子图当作安全生产者。共享CTE、master完整分区、AQE严格比较、版本提升及保存恢复沿原有权威；不新增SQL执行旁路、规划器或调度器。布局见[任务协议](../task-protocol.md#localplan-v59-日历range偏移)，实际证据见[本任务](../work-items/sql-foundations.md)。

<a id="time-range-v60"></a>
### TIME的RANGE偏移（LocalPlan v60）

v60沿v59的calendar_offset布局准入一个TIME排序键及INTERVAL偏移，不新增公共类型、外层协议或时区状态。固定PG17.4 date.c::in_range_time_interval只使用offset的time分量，月份/天数即使为负也忽略；负微秒（含负无穷）在非NULL键比较时报错。`1 day`与`24 hours`因此可能有不同帧结果，不能先将月/日折成秒，也不能按整体interval符号拒绝一个有效TIME偏移。NULL键仍按peers处理，零输入不执行边界比较，NULL偏移沿既有22004，远端偏移错误沿XX000。

TIME键与边界在任务内映射为精确HUGEINT微秒；原0和24:00保持不同，公开字段仍为TIME。加减不按午夜回绕；超大或正无穷偏移按PG相应比较覆盖真实TIME域，不触发无意义的int64加法溢出或经过DOUBLE。PG正无穷interval的time分量为INT64_MAX，该映射用于帧比较，未开放普通TIME±INTERVAL表达式。原生窗口继续保留升降序、NULL位置、完整peers及EXCLUDE，帧取值/忽略帧函数沿原契约；v59前缀游标与C8排除前空域证明复用，所有私有宽整数在公开投影剔除。

字面量和外部参数仍由PG解析，Portal按当前分量绑定；普通INTERVAL结果列仍拒绝。master片段保留最低60，v59及以前不得携带TIME日历偏移；v1–v59字节与含义保持，匹配二进制部署要求不变。有限消费者仍沿现有未证明需求域门禁，TIMESTAMPTZ时区规则与复杂偏移继续推进；不是全部时间RANGE或普通时间函数族完成声明。独立PG oracle、6000行与停PG恢复见[本批证据](../work-items/sql-foundations.md)。

<a id="instant-range-v62"></a>
### TIMESTAMPTZ纯微秒RANGE（LocalPlan v62）

v62复用v59的calendar_offset布局，仅准入TIMESTAMPTZ排序键且月份/天数均为0的INTERVAL偏移，含正无穷；保留微秒精度、NULL/无穷、方向/peer/EXCLUDE及既有排名取值与FILTER组合。固定PG17.4 timestamp.c::timestamptz_pl_interval_internal对month/day作会话时区的本地日历转换，而time分量直接加到TimestampTz时间点；in_range_timestamptz_interval保留正无穷相消比较和负偏移错误。此路径不需要把PG会话时区传给Worker。

Worker通过任务私有函数从TIMESTAMPTZ取出时间点微秒，映射为内部TIMESTAMP边界键；不能使用TIMESTAMPTZ→TIMESTAMP CAST，因为该CAST会使用Worker时区，可能把夏令时回拨的两个不同时间点合并。公开字段、类型、结果输出与顺序身份保持，复用既有calendar边界/游标与排除前空域；不新增普通时区转换或时间函数族。master新片段保留最低62，v61及以前拒绝此形状，v1–61旧字节/含义不变，外层协议版本不变。

月或日非0即明确拒绝，包括总时长符号折算为零的混合分量；不能把`1 day`改写为`24 hours`。独立PG在America/New_York夏令时切换下已证明两者帧不同，后续须保留自有PG会话TimeZone和固定时区规则/恢复上下文，再补日历路径；Worker本地配置不能成为该权威。复杂偏移、有限消费者仍沿现有门禁，证据见[本批交付](../work-items/sql-foundations.md#instant-range-c14)。

<a id="integer-series-v63"></a>
### 整数generate_series关系（LocalPlan v63）

PG拥有generate_series的INTEGER/BIGINT重载、参数类型和原函数EXECUTE权限；adapter仅接单个FROM FunctionScan，参数为字面量/外部整数参数及无损扩宽，H5另接无行引用的CASE/COALESCE与NULL判断，H6接整数/BOOLEAN比较及AND/OR/NOT的三值条件，H7接简单CASE及BOOLEAN测试，H8接整数GREATEST/LEAST及NULLIF；绑定后由C++转换层按条件折成Integer/Null，不调用PG表达式求值器，公共v63仍只保存字面值。v63新增零输入IntegerSeries节点：三个同类型Integer/Null表达式依次为start/end/step，未显式step时为1；Schema第一列是INTEGER或BIGINT NOT NULL，可选第二列为BIGINT NOT NULL ordinality。端点包含，步长支持正负，方向相反或任一参数NULL输出零行；NULL保护零步长，非NULL零步长在实际请求输入时错误。PG原参数类型不会因一般算术归一改变，公共图不含PG对象或函数OID。

固定PG17.4 int.c/int8.c的generate_series_step_*在首调用检查零步长，整数加法溢出表示终止；FunctionScan与ProjectSet是不同语义入口。固定DuckDB1.4.3 range.cpp使用hugeint边界的原生table-in/table-out核，Worker绑定LogicalGet与一个三列原生单行输入，复用其局部状态/执行；参数不交给会提前除零的绑定期基数估计。INTEGER结果按已验证的输入域转换，WITH ORDINALITY沿固定bind_table_function.cpp的无排序ROW_NUMBER绑定；生成器保留一条逻辑分区，不引入Source假表、PG业务Executor或业务SQL重生成。

固定原生核会将current_idx转换到有符号int64，因此当前完整行域不得超过INT64_MAX；校验用无溢出的无符号距离/步长商证明，不截断。零步长保持为可失败节点，安全的非零/NULL参数才进入既有子查询需求域；H9仅将无FROM/原rtable/CTE、无聚合/窗口/子链接且唯一生成器为整数目标SRF时改为既有FunctionScan；H10允许其余输出为已证明纯、无行引用的常量/参数控制表达式。WHERE仅无条件或常量；原函数权限和输出名称/ORDER/LIMIT保留。H12保留PG推迟SRF的DISTINCT ON边界：生成器无sortgroupref时，在原种子子查询先DISTINCT ON，再于外层展开；原LIMIT/OFFSET留在展开之后，原权限/排序元数据留在其所属查询。生成值参与排序/去重键时仍先展开再去重。H11另接纯输入关系上的单目标行独立生成器，以既有cross product展开；步长须默认或固定非零/NULL，输入/过滤/伴随列均须纯，防止空输入下提前建立生成器暴露错误。H13允许通过词法纯度证明的非递归CTE输入；DISTINCT ON种子包装时CTE列表只保留在种子所属查询，递归/写入CTE仍拒绝。H14将已证明纯的普通聚合/GROUP BY/HAVING留在种子查询，序列只展开聚合结果行；全局空聚合一行与显式分组空输入零行保持区别，普通DISTINCT仍在展开之后。H15保留ROLLUP/CUBE/GROUPING SETS的原聚合与GROUPING标记在种子内，外层不重复执行汇总集合；序列Schema推导必须恢复模式，不能污染后续表达式绑定。相关LATERAL、其余目标SRF、多函数ROWS FROM的zip/NULL补齐、算术/其他复杂参数与其他返回类型不由此开放。无mapped来源的generate_series/unnest也进入业务准入，不让未支持的类型或形状转回PG执行。

master在创建Stage/Task依赖前强制降低LIMIT 0为同Schema Empty，删除仅被该需求引用的节点/来源/共享根；其他真实消费者仍保留原共享生产者。此规则独立于可选优化器开关，原BoundPlan不被修改，PG绑定/权限检查仍执行；不能先物化输入再在结果阶段丢掉全部行。新节点复用v62字节布局的expressions/Schema，旧接收端拒绝v63及未知节点，外层协议和19种类型不变；当前零步长仍沿远端XX000，不声称PG22023映射完成。实际证据与剩余范围见[H2交付](../work-items/sql-foundations.md#integer-series-h2)。

<a id="input-values-v57"></a>
### VALUES参数输入与行展开（LocalPlan v57）

v57复用v52行优先expressions布局，将Values输入数从0扩到0或1；旧版本继续只允许零输入。无输入仍是自有常量关系；有输入时，对每个输入行执行全部行模板，输入M行、模板N行输出M×N行，空输入输出零行。表达式只可引用直接输入的稳定字段，按输出列校验类型/nullable和完整行预算。master沿既有完整输入/Gather与Single输出，不推断保留输入Hash键；没有新增规划器、调度、Source或结果权威。

Worker对零输入继续绑定原生LogicalExpressionGet；有输入时以原生输入与私有模板索引作CrossProduct，再用类型化平衡CASE选择单元格，保留输入行数和重复次数。固定DuckDB1.4.3的foldable ExpressionGet会忽略其child基数，因而不能把常量模板直接挂在输入后。模板索引和CASE只在任务内生成，公开计划保持紧凑；PG plan-handle 512KiB、BoundPlan 4MiB、LocalPlan 8MiB及10000单元格等校验不变，未通过放宽预算接入。

PG ValuesScan中的PARAM_EXEC保留所属Plan，adapter复用既有ScalarSubquery/EXISTS/Mark生产者，以真实单行Values种子连接参数，再由有输入Values直接引用。前端证明输入至多一行、标量检查不会因多行失败，并只接现有受控表达式/Count/Min/Max等可证明不会抛SQL表达式错误的子图；单元格的转换和表达式也需安全。原始函数/关系权限及Portal启动重检保持，字段类型从实际生产者推导，未使用列也不能靠不完整NUMERIC typmod猜测。允许的查询可组合外层过滤、LIMIT、JOIN、CTE、集合与窗口；v58已沿下述契约接多行标量的按需基数检查；可能溢出的聚合、其他可失败单元格及未证明的子图仍明确0A000，待实现完整延迟需求域，不能视为所有VALUES子查询完成。PG LATERAL准入不因此开放。实际SQL/类型/权限、跨chunk和保存恢复证据见[交付记录](../work-items/sql-foundations.md)。

纯等值相关的非聚合标量沿相同v58值/计数保护：RHS按相关键保留MIN(value)（BOOLEAN用BOOL_OR）和COUNT(*)，LEFT JOIN缺组计数补0，结果消费时验证0/1/多行；MIN不是多行合法化。PG签名函数`pg_catalog.cspark_scalar_value(anyelement,bigint)`只承载转换表达式，业务执行在C++，PG实现明确拒绝。仅纯RHS/纯键且支持MIN或BOOLEAN的类型准入；普通外层分组后位置须证明每个相关引用字段固定，并将值/计数分别保存为组内常量，基数守卫置于外层聚合之后；ROLLUP/GROUPING SETS的外层直接字段键沿GROUPING补NULL值/零计数，右侧可为已证明纯表达式；外层纯计算键只有原字段NULL能逐层传播时才沿此缺组规则，GROUPING参数保留实际分组字段。外层COALESCE/CASE等非NULL传播键、非等值、可失败RHS及有限消费者需求仍须独立证明。新frontend部署安装该签名，旧部署不得静默回退PG执行。

相关非聚合标量的DISTINCT保留去重后的基数：非NULL部分用COUNT(DISTINCT value)，另由COUNT(*)>COUNT(value)判断是否存在NULL行。只有NULL时基数1；NULL与任意非NULL值并存时基数至少2，守卫必须报多行错误。候选MIN/BOOL_OR仍只在最终基数为1时有效，不能用普通COUNT忽略NULL而批准混合结果。DISTINCT ON仅在全部去重键与唯一可见输出表达式结构相同时复用该行集：选择首行不会改变输出值。键/输出不同的DISTINCT ON、LIMIT/OFFSET及可失败RHS仍需各自的行域证明。

<a id="deferred-scalar-v58"></a>
### 标量子查询的按需基数检查（LocalPlan v58）

公共受控表达式`__cspark_scalar_value(value T, rows BIGINT NOT NULL)`返回nullable T：零行返回有类型NULL，一行保留值及NULL，多行抛标量基数错误，负行数拒绝；v57及以前拒绝该表达式。它是可失败表达式，继续接受既有检查物化边界，不能将错误节点当作安全表达式或取消中间检查。Worker绑定原生typed callback，CASE/COALESCE保留分支短路；当前远端错误仍映射XX000，不宣称PG 21000映射。

RHS不含可失败表达式且无法证明至多一行时，adapter用既有Limit 2与全局MIN/COUNT收集有类型值和0/1/2行数，再在实际引用处放入上述表达式；既适用于VALUES，也适用于普通SELECT、CASE/COALESCE、WHERE、聚合/HAVING、窗口及关系组合。两行时MIN值不对外使用，一行NULL不可丢；纯JOIN、DISTINCT、集合、分组及HAVING沿既有关系语义。这是延迟基数检查，不是延迟整个RHS。条件位置的可失败RHS明确拒绝；可能溢出的NUMERIC缩窄和文本到时间戳检查转换均不能仅凭当前数据猜测安全。多消费者复用收集结果，各实际引用保留自己的守卫。

正数有限LIMIT在独占Project链下将VALUES模板数截到OFFSET+LIMIT；经过Sort时必须保留全部模板，先检查和排序全部输入，再取所需窗口，不能把语法上的VALUES前缀当作排序结果前缀。零LIMIT在同一独占Project/Sort链下给VALUES的参数输入增加既有恒假Filter，使其输出零行、单元格不求值；模板和纯参数收集关系仍有完整类型及可达性校验，不以假NULL结果替代错误。OFFSET跳过的前缀仍求值；不通过共享根推动裁剪。经过Filter或其他未证明消费者的有限LIMIT继续明确0A000，等待完整需求域。MATERIALIZED共享根保持完整生产者求值契约，外层LIMIT不能隐藏其中的错误。计划描述、字段类型和收集关系整体进入现有保存恢复，不依赖PG存活。

普通SELECT的正数有限LIMIT仅沿独占Project链，在最深的基数守卫投影下增加OFFSET+LIMIT的全局前缀；保留原外层OFFSET，跳过行仍求值。排序所需完整投影域仍可报错，不能越过共享根；PG已将基数守卫Result投影推迟到排序之后时，adapter必须先恢复该排序边界，C++可在其上、守卫投影下取全局前缀。仅在该直接子Sort边界存在时跨过外层排序属性恢复，不把一般排序前投影改成延迟。有限Filter谓词中的守卫、Filter输入中的未物化守卫投影明确拒绝，等待消费者行掩码；纯Filter之后的独占投影可截前缀。无新wire字段，现有v58表达式、最高v63布局和保存恢复沿原契约。

<a id="sql-expression-udf"></a>
### 安全 SQL 表达式 UDF 的 PG 绑定与 C++ 执行

PG17.4补丁导出`external_inline_sql_function`（独立API版本1），复用原inline_function的SQL语言、单个无表SELECT、非SECURITY DEFINER、非集合/record、无proconfig、STRICT/参数次数、EXECUTE等检查，另要求IMMUTABLE。该入口只省去替换后的eval_const_expressions，不执行函数正文或对正文作常量求值；普通PG规划入口仍保留原简化行为。需要全新PG安装与frontend部署，旧安装保留，Portal ABI2和C++ wire版本不变。

adapter在自有类型转换前递归展开用户函数，保留原调用与展开体函数权限，深度64并拒绝递归；展开后必须符合原有表达式白名单。独立用户函数SELECT进入业务准入，不能落回PG本地计算。PG仍拥有函数命名/绑定/声明和权限，C++拥有展开后类型语义、关系规划及业务求值。PG Query缓存依赖提取及最终PlannedStmt都登记消失的函数身份，替换后重新编译，Portal启动继续原权限重检；保存公共计划仅包含展开后的表达式，不带PG函数指针或正文SQL。

参数进入内联前先复用PG expand_function_arguments恢复命名顺序、补默认表达式并重查所需CAST，默认表达式中的函数同样先收集ACL/依赖再递归展开。已验证少量主路径、默认/反序命名/混合调用/嵌套默认表达式、缓存内层替换与撤权、易变拒绝；复杂/重复/未用实参的完整错误求值域、类型重载组合或持久重放仍未证明。PG拒绝安全内联的形状保持明确拒绝，原生/其他语言UDF仍无注册和实现版本权威。详见[交付证据](../work-items/sql-foundations.md#sql-udf-h3)。

<a id="calendar-expression-v64"></a>
### 日历 RANGE 偏移的延迟算术（LocalPlan v64）

LocalCalendarOffset在既有四分量之后增加自有算术树：Literal/NULL/Add/Subtract/Negate/Scale/Divide。非叶不能带字面量状态，最多二个孩子，Scale/Divide恰有一个DOUBLE有类型因子且不能引用输入字段，深度小于64。它仍是帧元数据，不新增公共INTERVAL行/Parquet类型。v64在旧calendar_offset段之后追加两端calendar_expression树，旧v1–v63布局不变；低版本不能携带非字面量状态，master新片段传播64。

PG只绑定常量/外部参数叶和固定内置INTERVAL运算身份，不在Portal执行算术。Worker绑定实际可达窗口任务时求值，再使用既有日历边界核；NULL在初始化时报错，四分量有检查加减/取负，倍率按固定PG17.4的月→日→微秒余数级联、rint微秒与无穷规则。因子表达式沿既有原生有类型计算。master在Stage建立前的零LIMIT裁剪保留零需求；普通及空输入仍初始化，不能用空输入隐藏除零。TIMESTAMPTZ树的所有叶仍要求月/日为零，不借Worker时区实现日历。

本批实际验证五种基本算术的COUNT/FIRST/LAST结果、普通/空输入除零与LIMIT0、真实运行片段v64；更多极值/非有限/NULL、全部类型组合、一般有限消费者及持久重放未做完整验证。LAG/LEAD/NTILE忽略帧的复杂偏移已沿下述v65初始化标记接入；一般有限消费者继续补齐。远端NULL/算术错误目前XX000，未声称PG22004/22012映射一致。见[证据](../work-items/sql-foundations.md#calendar-expression-c15)。

<a id="window-initialization-v65"></a>
### 窗口偏移表达式与忽略帧函数（LocalPlan v65）

LocalRowsFrame追加可选start_expression/end_expression，表示在窗口初始化时计算的无输入有类型有符号整数；与对应固定偏移互斥，计算后检查NULL/负数。旧正数字面量仍沿原固定字段；NULL、负数及算术表达式不再在Portal提前报错。master新片段传播65及子表达式最低版本，零LIMIT在任务建立前裁剪。

LocalPlanNode追加frame_initialization_only，只有WindowAggregate、无聚合、仅LAG/LEAD/NTILE（可混合排名）、恰一种帧且v65可用。它保留函数忽略的帧偏移初始化，ROWS/GROUPS随后不参与公共取值；RANGE仍沿固定PG17.4 ExecWindowAgg维护边界游标的实际行为进行逐键检查，不能简单丢掉帧。Worker通过私有结果保护表达式消费已有RANGE边界，不改变LAG/LEAD/NTILE结果。日历运算沿v64，TIMESTAMPTZ仍仅月/日0，正数有限日历消费者门禁保留。

PG仅绑定表达式、原函数权限与初始计划；Worker在窗口任务绑定时先计算，空输入不能隐藏初始化NULL/除零，LIMIT0则没有窗口任务。远端NULL/负数错误目前XX000，不宣称对应PG22004/22013已映射。实际验收只覆盖主路径及所选错误，更多有限消费者、跨Stage错误优先顺序和持久重放仍未完整验证；见[证据](../work-items/sql-foundations.md#window-initialization-c16)。

<a id="comparison-correlated-exists"></a>
### 相关比较 EXISTS 的量化关系降低

对非聚合、非分组的EXISTS，若WHERE包含分别属于内/外作用域的纯表达式比较（<、<=、>、>=、<>以及AND组合中的=），adapter保留本地过滤与关系输入，把相关比较移到外层ANY测试，再以IS TRUE消除UNKNOWN。内字段按身份去重投影，必要时使用原PG比较的commutator保持操作数方向；不是把EXISTS误当可空ANY，也不将NOT EXISTS简单替换为NOT ANY。空RHS、NULL及重复值沿已有Mark完整域语义。

展开后RHS必须通过现有纯度检查；EXISTS不执行的目标列表与无LIMIT排序可丢弃，原函数/关系权限身份仍保留。等值相关聚合路径不改；纯OR条件沿下述布尔分支降低，纯计算式键沿下述扩展接入，分组后SELECT/HAVING、易变或可失败RHS仍未在此路径开放。单比较复用v47，多个AND比较沿下述v66 truth-only Mark；结果和边界见[证据](../work-items/sql-foundations.md#comparison-exists-f10)。

<a id="compound-exists-v66"></a>
### 多比较 EXISTS 的 truth-only Mark（LocalPlan v66）

LeftMarkJoin增加mark_true_only：允许多列RHS以及按左右输入分离的比较AND，输出BOOLEAN NOT NULL，表示是否有同一RHS行令全部比较为TRUE；FALSE/UNKNOWN都不构成匹配。旧nullable Mark仍只允许单列/单比较，保持v15/v47语义。PG只在直接IS TRUE/IS NOT TRUE消费者下选择新模式，禁止把已收窄的标记复用于nullable消费者；这不等于开放一般可空多列IN/ANY输出或公共ROW类型。

PG保留比较方向、列位置及原ACL，多比较内字段投影按身份去重，PARAM_EXEC按subPlan.paramIds位置映射；master仍完整广播右域，新片段保持66。Worker构造原生复合Mark并把NULL归false。固定DuckDB1.4.3 nested_loop_join_mark.cpp会把多个非等值条件逐个写入同一found_match，产生各条件OR式匹配；因此没有等值键时增加任务私有、非NULL的恒1相等键，并以不可折叠回调保留该约束，使原生Hash Mark计算完整AND。它不筛选任何行、不是分布式分区键，也不执行业务SQL或改变公开比较。

本批仅主路径结果、协议往返与版本/Schema/谓词围栏；未做性能、恢复或完整SQL回归。纯OR沿下述既有节点组合实现，不进入复合Mark谓词；纯计算键沿下述扩展接入；可失败计算、分组后/更深相关、可失败RHS及一般可空多列量化仍待补齐。详见[证据与内核反例](../work-items/sql-foundations.md#compound-exists-f11)。

<a id="boolean-correlated-exists"></a>
### 纯相关 EXISTS 的布尔分支

EXISTS(p OR q)按相同RHS关系域分成EXISTS(p) OR EXISTS(q)，相关AND/OR组合以有界分支表达，每个相关分支沿已有比较ANY IS TRUE与truth-only Mark；局部分支可沿既有不相关EXISTS InitPlan。所有分支先通过完整RHS纯度检查，没有LIMIT/分组/聚合等改变存在性语义的结构；不提前执行可失败表达式。原等值/单比较路径优先，局部不相关OR保留在原过滤中，不被新相关分支预算误拒绝。最多64相关分支、深度小于64，并继续受原图预算限制。

构造分支不修改外层关系，任一分支不能转换就保留原门禁，避免半改写；每个EXISTS先把UNKNOWN归false，所以NOT、NULL、空与重复保留存在性语义。PG仍负责绑定，C++仍执行原有关系节点，无新wire/类型，最高66。适配器在收集参数及检查需求域时停止于已经由child字段表示的表达式；聚合结果不能重新连接聚合输入中的子查询，也不能将旧输入槽位解释成新增标记列。实际证据及剩余边界见[交付](../work-items/sql-foundations.md#boolean-exists-f12)。

<a id="pure-expression-correlation"></a>
### 相关比较中的纯表达式键

比较操作数按Var作用域分类：一边只含本层字段或常量，另一边只含直接外层字段，禁止单个操作数混合内外层、聚合/窗口/子查询或更深引用。两边均通过已有总是安全的表达式白名单，当前包含CASE、COALESCE、NULL/布尔判断、比较、无损整数扩宽等；不因当前数据恰好不溢出就批准算术或缩窄CAST。降低时复制外侧表达式并整体降一级Var引用，本地表达式作为RHS输出按结构去重，参数类型/typmod/collation来自实际表达式。纯计算式等值键也可沿ANY IS TRUE，原直接字段等值decorrelation保留。

常量本地操作数仍保留真实RHS行域：没有RHS行时EXISTS必须false，而不能只返回外侧布尔条件。表达式结果沿既有PG转换、owned类型推导、Mark及Worker原生表达式；不新增wire、公共类型或执行分支，最高66。仅所选主路径通过，更多类型/重载、有限需求域与持久重放仍未完整验证；[证据](../work-items/sql-foundations.md#expression-exists-f13)。
