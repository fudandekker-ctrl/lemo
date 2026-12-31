# 数据描述与规划分层

本文维护规划的共同数据模型与不变量；阶段、决策权及优化流程见[规划总览](planning.md)，系统角色见[总体设计](README.md)。[片段图设计](physical-plan.md#fragment-dag)沿用下文的字段身份、完整计算域和分区依赖约束。下文的具体类与 Dataset/RDD 分层描述现行 Spark 体系。逻辑层主要理解表式关系，物理层由 SparkPlan 表达选定实现和关系的物理属性，分区执行层主要理解 RDD 及其转换依赖。这里划分的是数据视角和决策权，不限制各层只能访问某一种类型，也不要求复制 Schema、表达式或另建规划器。

## 各层的数据视角

| 层次 | 数据描述 | 负责的决定 |
|---|---|---|
| Table 与 Catalog | 持久来源的身份、Schema、固定快照，以及来源提供的统计和布局事实 | 提供可信来源契约，不为特定查询选择 Join 策略 |
| 逻辑关系计划 | 来源及中间关系的字段身份、类型、NULL、约束、行袋、表达式及顺序要求 | 定义结果语义，执行保持语义的关系改写 |
| SparkPlan 分布式物理规划 | 关系结果及选定实现、输入分布要求、输出分布和排序保证、规模估计 | 选择计算方式，推导物理属性，判断要求是否满足，决定所需 Exchange |
| RDD 分区规划 | 具体分区集合、来源 Split、分区依赖、局部转换和 Exchange 实现 | 将物理方案落实为分区计算，校验具体输入覆盖和布局兼容性 |
| Stage 与 Task 执行 | 固定任务片段、读取及输出规格、执行轮次和 Attempt | 切分及调度工作，执行、重试、验收和发布输出 |

逻辑层不是仅有来源 Table 的描述。Project、Join、Aggregate 等中间关系同样有 Schema；例如 SUM 的结果类型和 NULL 属性由聚合语义推导，不能直接从来源表拷贝。逻辑优化可以读取统计估计，逻辑正确性不依赖某一种机器分布或 Hash 桶数。

物理层保留完整 Schema 和语义约束，在其上关联分布、排序和规模。分布键以输入或输出关系中的稳定字段身份、表达式定位，不能用显示列名代替。索引、存储分桶等首先是来源访问能力，只有经过对应读取契约验证，才能成为某个 Dataset 的物理保证。

RDD 不是已经物化的数据，也不是一次运行中的任务。它描述分区计算和依赖；真正派发到 Worker 的是 Task，某次执行由 Attempt 标识。RDD 可以携带分区事实，但不独立维护第二套关系优化、Join 策略或输出属性推导规则。

来源 Schema 必须由实际来源发现、固定 Catalog/表格式快照或 owned 来源描述提供。TableDefinition 不再预置 user_id/amount 演示列；尚未填充的默认值不构成有效来源，已有准入校验继续拒绝缺失 Schema。测试演示 Schema 仅由 fixture 显式声明，不作为生产默认模型。

## 跨层交接

```text
Table 的来源定义
    → 逻辑关系及各节点输出语义
    → SparkPlan 物理实现及输入要求、输出保证
    → RDD 分区、依赖及 Exchange
    → Stage / Task / Attempt
```

这些是同一计算逐步落实的描述，不是几份互不相关的数据。逻辑输出到 Dataset、RDD 和 Task 端口之间保留显式字段与来源映射。一个关系算子可以展开为多个物理步骤；多个步骤也可以沿窄依赖融合为一个 Task，不能假定各层节点一一对应。

逻辑计划中的 Join 定义匹配条件和输出语义；物理规划可以选择双边 Hash、广播或沿用已有分布。选择不同，输出的关系语义必须一致。RDD 根据该选择建立分区依赖，Worker/DuckDB 只优化固定输入域内的局部计算，不重新选择全局来源、分布或有效输出。

## 分布要求与保证

物理规划必须区分三种信息：

| 信息 | 含义 | 使用方式 |
|---|---|---|
| 输入要求 | 算子正确执行所需的数据组织条件 | 例如两侧按连接键共同分区 |
| 输出保证 | 选定上游方案执行后必然成立的属性 | 例如按指定键和 Hash 规则分桶，并具有明确桶数和对应关系 |
| 统计估计 | 行数、字节数、选择率等预计值 | 用于成本和策略选择；不证明数据已满足分布 |

估计为小表可以成为广播候选，但实际执行仍需资源约束和失败处理。保证某键分布可以用于省略 Shuffle，证明不足必须保守保留交换。未知属性不能当作满足，Preserve 只表示沿用输入，不能自动解释为按某键 Hash。

满足判断既要检查每个输入，也要检查多输入之间是否兼容。两侧分别满足按键聚集，不等于可以按相同分区编号直接 Join；还需核对键映射、类型和 Hash 规则、桶数及分区与桶的对应关系。复合键保留顺序与完整表达式身份，不能用其中一个字段冒充整个布局。

例如上游已经按 customer_id 分布，Filter 保留行所在分区，逐列 Project 可以通过字段映射将该保证传给改名后的 cid。后续按 cid Join 可以沿用。计算替换该字段、丢失键、改变分区映射或不能证明的算子必须使相关保证失效。外连接的 NULL 扩展、聚合和 Union 等各自需要证明，不能套用 InnerJoin 或 Filter 的规则。

SparkPlan 及必要物理准备负责属性推导与满足判断。RDD 规划负责将选定要求和保证落实到实际分区，检查具体契约；如具体化发现保证无法成立，应明确反馈或保守重新落实所需 Exchange，不能静默生成不兼容窄依赖。具体 API 可沿现有链路演进，不为此新增平行优化器。

## 规划阶段的准入与失败边界

规划结果只定义工作，不代表资源已预留、输出已存在或候选已被运行时采纳。沿现有编译链区分以下关口：

| 关口 | 交付条件 | 不能作为通过依据的事实 |
|---|---|---|
| 原始语义 → 可执行关系图 | 必须降低处理完编译期子查询/作用域及消费描述，清理已消费的证明，再校验图 | 关闭可选优化器不能跳过必须降低；PG 已绑定不等于后端可执行 |
| 关系改写 → 物理选择 | 改写后保留公共 Schema、固定来源、共享与求值边界；预算停止返回最后有效图 | 规则返回“有改写”或输出列名相同，均不是语义等价证明 |
| SparkPlan → RDD | 上层物理要求/保证落实到实际 Split、分区域、桶数和父映射，并通过 RDD 校验 | 初步 RelationalDecision、点估计或单文件不能证明具体布局满足 |
| RDD → Stage/Task | 编译固定边界、逐端口输入输出、字段映射与局部片段，校验最终执行图 | 窄依赖融合或 Exchange 复用不能丢失完整计算域及消费次数 |
| 编译结果 → 运行时 | 交付计划与本次编译的来源/字段证据；运行时另行绑定 Attempt 和选中位置 | explain、编译诊断和逻辑到片段的链接不能授权物化复用 |

合法但尚无 lowering 的形状可明确报告能力缺口；损坏图、字段丢失及非法改写不能靠重试或静默回退掩盖。未知统计或分布前提不足可以保守选择已有合法方案，但不能把非法候选当成“优化未命中”。对外错误分类由[查询协议](../reference/protocols/frontend-master.md)维护，计划版本由[NativeQuery 参考](../reference/protocols/bound-plan.md)维护。

尚待完善的是各关口的统一说明与能力交接，以及更多属性的证明覆盖；不据此预定复制一套新 AST。新增能力须验证关闭优化、预算耗尽、字段改名/重复名、共享根和不兼容布局下的拒绝或保守行为。当前源码入口见[查询执行源码导航](../reference/modules.md#查询执行源码导航)。

## 计划、执行与交付能力的交接

能力不是一个可比较的总版本号。接受公共语义、能够降低关系、能够读取 Task/Remote、能够绑定局部算子以及能够交付结果分别核对；某个外壳版本较新，不能推出其内嵌表达式或表格式能力已具备。

| 能力域 | 当前检查位置 | 拒绝或回退边界 |
|---|---|---|
| 关系语义与 NativeQuery 编码 | frontend 生成，公共 codec 校验，master 必须降低 | 未知编码或非法描述拒绝；合法但 lowering 未覆盖的语义报告能力缺口，不转发给 Worker 试运行 |
| 原生片段/类型 | 公共校验器核对完整字段/类型、逐项最低版本及结构，Worker 再绑定固定 DuckDB | 外层 NativeQuery/Task 版本不能替代内层最低要求；删除版本字段或守卫不是降级方式 |
| Task/Remote、引擎及 Hash | 托管 Registry 注册时严格匹配其固定合同，当前代次资源更新另行核对 | 老编码 reader 可用不表示旧 Worker 可以加入当前集群；完整支持范围由[协议参考](../reference/protocols/task.md)维护 |
| 查询结果交付 | Coordinator 的 Worker 准备回调核对游标所需结果保留能力 | 当前在选中 Worker 预留后、实际 Submit 前拒绝，不自动改选或降级到另一提交方式 |
| 任务状态上报 | inventory 明确通告，Backend/调度按能力选择通知或保留的状态读取路径 | 这是已定义的控制路径兼容，不改变计算、结果交付和幂等身份，不能推广为任意功能可降级 |
| 来源/表格式 | 来源适配固定 Schema、快照和合法读取形状；Writer/transaction 单独检查写入能力 | 元信息 describe 成功不等于可 scan/write；不能凭 Worker 能读 Parquet 绕过 delete files、类型或原生事务限制 |

成员能力声明须按实际粒度解释；当前 inventory 不提供完整的逐原生算子、类型及函数能力清单。严格托管准入与共享 codec 是现有边界，不是通用能力协商。静态 CLI 的兼容读取路径也不能用来证明托管集群具备相同混部能力。具体取值、能力缺省值及缓存作用域统一由[能力准入参考](../reference/protocols/cluster.md#能力准入的检查层次)维护。

### 能力缺口、策略回退与执行未知

缺少统计或属性证明时，可以选择已有合法 Hash/Exchange 等保守策略；缺少 codec、算子、类型或结果交付能力时，不能把语义缺失解释成普通策略未命中。损坏计划与合法但未实现的语义仍分开处理；对外 SQLSTATE 不能仅凭“unsupported”诊断文字推断。

Submit 前在某节点拒绝，仅证明未向该节点提交本次任务，不保证查询内其他任务尚未运行。查询失败仍须沿原取消、退役、Worker 关闭和预留核对路径退出。Submit 已发送而结果未知后，只能按原身份核对，不能降低协议、改变输出用途、重新解析 latest 或换请求重提来“兼容”。

### 后续能力路由的前置条件（目标，未实现）

若要支持按能力重选节点，应在最终必须降低及物理输出确定后收集真实 Task 要求，与成员能力快照比对，再沿原 offers/reserve/注册围栏接纳；不能仅从原 SQL 或最高外壳版本推测。能力变化、无匹配成员、暂时无容量与已派发未知分别处理，缓存绑定其声明的有效身份，不建立独立的资源或输出权威。

这只规定设计前提，不引入需求汇总字段、自动路由池或协商协议。实现前还需决定能力声明粒度、版本更新/撤销、显式策略优先级与诊断分类；降级候选必须先证明相同输入域、Schema、键语义及输出/提交合同。当前继续明确拒绝，所读测试只证明其具体拒绝路径。

## 规划交接的职责

原生规划负责 DuckDB 会话、来源、区域和值槽；master 物理规划完成可选优化和必要合同准备；RDD 具体化来源出现次数、分区域和读取映射；Stage 展开任务并编码固定片段。关闭可选优化不能关闭必要准备与验证，详见[优化器合同](../reference/optimizer-framework.md)。

## 完整生产计算的等价描述

本节规定复用既有 Exchange 输出所需的计算等价证明；实际规则范围见[复用合同](../reference/optimizer-framework.md#exchange-复用候选证明)。通用中间结果等价复用属于未确定目标，不由本节预定实现。

单个物理输出的 Schema、来源和 DatasetId 不足以证明两份结果相同。关系语义来自已绑定 DuckDB LP 的计算区域及其完整输入祖先；PhysicalPlan 准备与 PhysicalRDD 具体化继续核对固定来源范围、分区域和 Exchange 布局。两份输出的字段相同、估计行数相同，甚至来自同表，都不是生产等价证明。

计算等价可采用保守的结构规范化作为充分条件：固定来源身份及快照上下文、文件/对象/范围和重复次数一致；完整输入计算、端口对应及分区映射一致；算子、谓词、参数值、表达式树、聚合函数/参数/DISTINCT、类型/精度/NULL 和输出位置一致。允许无语义影响的节点/字段编号、显示名重命名及已有纯身份投影消除；没有把任意不同形状的 SQL 做代数等价判定，也不忽略分区内计算的输入布局。

AVG、SUM、ScalarSubquery 和可能报错的已准入纯表达式不再被直接排除。比较的是完整生产计算，既不合并 AVG 中间状态，也不改变过滤、CASE 或错误检查的求值范围；成功发布的同一 Exchange 输出由所有等价消费者读取。溢出和多行标量错误仍发生在原有计算/验收边界，失败不会发布可复用结果。

复用位置仍只限已有 Hash/Broadcast/Gather 输出；Gather 不改变所有生产分区的完整读取要求。字段别名与消费映射由编译证据重验，实际读取由当前执行图和内存选中输出权威检查。Sort/Limit/TopK/窗口等顺序敏感形状缺少完整规范化证明时保守不复用，Range 未开放；这不构成对 AVG/SUM 的类型禁令。

<a id="可关闭的安全投影规范化"></a>
<a id="首个-rbo-规则切片"></a>
## 关系改写的安全边界

关系规则只在可证明安全的区域改写，保留稳定字段、完整类型/NULL、行袋、作用域、共享消费者与显式兼容求值边界。纯投影规范化不产生独立执行或发布边界，已有 Exchange 是否复用仍由物理准备证明。改写后须校验图和公共结果 Schema；达到预算时交付最后一个有效计划，不宣称达到不动点。

具体投影准入见[安全投影规范化](../reference/optimizer-framework.md#可关闭的安全投影规范化)，Filter/Join/裁列规则见[基础 RBO 边界](../reference/optimizer-framework.md#基础-rbo-规则的适用边界)，预算及编译期诊断由[优化器参考](../reference/optimizer-framework.md)维护；开关和默认值见[编译规则清单](../guides/deployment/cluster.md#优化开关使用手册)。

<a id="unified-distributed-physical-planning"></a>
## 分布式物理计划设计入口

LogicalPlan → 分布式 PhysicalPlan → Stage/Task → 执行的分层、物理节点、属性合同和准备顺序，统一维护于[分布式物理计划](physical-plan.md)。

## 开源设计对应

- Spark 4.0.1 [SparkPlan](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) 的 requiredChildDistribution、outputPartitioning 和排序属性承接物理要求与保证，execute 产生 RDD；[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 在物理准备阶段满足分布与排序要求。
- Spark 的 [Dataset API](https://spark.apache.org/docs/4.0.1/api/scala/org/apache/spark/sql/Dataset.html) 内部代表逻辑计划，不是本文 Dataset 物理描述职责的同名直接对应。[RDD](https://spark.apache.org/docs/4.0.1/api/java/org/apache/spark/rdd/RDD.html) 本身也能携带 Partitioner，因此分层不等于禁止底层保存分区事实。
- Calcite 的 [RelTraitSet](https://calcite.apache.org/javadocAggregate/org/apache/calcite/plan/RelTraitSet.html) 表达分布和排序等属性，[RelMetadataQuery](https://calcite.apache.org/javadocAggregate/org/apache/calcite/rel/metadata/RelMetadataQuery.html) 提供关系统计等信息。[Trino](https://trino.io/docs/current/overview/concepts.html) 使用 Stage、Task、Split 和 Driver 等执行抽象，说明 RDD 不是行业统一命名。

这些实现支持的是关系语义、物理属性和分区执行的职责分离，不是对 Table、Dataset、RDD 三个名字的统一规定。lemo 在现有 C++ Master 规划链路内落实该原则。

### 编译规则与复合 Hash 沿用

固定 DuckDB 的 NativeOptimizerOptions 控制内核规则；PhysicalOptimizerOptions 控制已接通的物理选择，当前自动广播的阈值、合法侧与显式策略优先级见[选择合同](../reference/optimizer-framework.md#初始自动广播的选择合同)。可选策略开关不控制必要语义降低与合同验证。

复合 Hash 满足与 Exchange 复用必须以物理值身份、比较域、固定来源、桶数及完整输入映射建立证明。证明不足时保留交换；执行图的 Shuffle 块与输入覆盖检查不受编译期优化开关控制。

### 初始自动 MapJoin

初始 Join 实现由 SparkPlanner 的 JoinSelection 按 Join 类型、hint、统计与能力资格选择。自动广播候选使用查询级阈值；关闭或缺少合格统计时仍须由 Planner 选择合法方案。DuckDB 负责所选片段的计算语义与原生资格。统计单位见[统计信息策略](../reference/optimizer-statistics.md#原生物理计划的统计交接)，选择合同及显式策略优先见[优化器参考](../reference/optimizer-framework.md#初始自动广播的选择合同)。

## 来源统计与中间关系估计

`TableStatistics` 保留固定来源的实测 rows、stored bytes，列统计按字段 ID 与类型绑定：NDV 不含 NULL，null_count 是 NULL 行数，average_width 是非 NULL VARCHAR 的 UTF-8 / BLOB 有效载荷平均字节数。全来源 NDV 不能相加；文件行数和存储字节可按袋重数累加，合并NULL和包含范围须完整覆盖；NDV不跨文件相加。各指标可独立未知，清单及回退见[统计信息策略](../reference/optimizer-statistics.md)。固定来源约束与元信息读取边界见[扫描规划](../reference/scan-planning.md#显式来源列统计)。

来源统计不等于中间关系实测，也不建立第二份持久 Catalog 统计权威。Catalyst 统计层推导关系估计，Spark 关系优化与物理策略消费有来源和单位的统计。物理计划以 `OutputRef` 关联统计描述：已知行数、预计行数、行数上界、固定来源存储字节和模型输出大小分别保留含义；预计行数有独立来源，不能转为计数事实、空关系或上界证明。原生来源适配交接固定来源事实与可用估计，公共物理模型保留输出身份和派生大小；各消费者按自身资格使用。节点替换使既有估计失效；缺少有效映射和输入依据时保持未知。当前算子覆盖和字节模型以[统计信息参考](../reference/optimizer-statistics.md#原生物理计划的统计交接)为准。

AQE 继续读取已选中有效输出的实际 rows/bytes；未来全局 Shuffle NDV 必须用可合并 sketch 或实际全局去重，不能累加各分区 NDV。统计单位与采集边界见[统计信息参考](../reference/optimizer-statistics.md)。

### 关系规则与统计

正常查询的关系规则与受限成本选择沿 Catalyst Optimizer/SparkOptimizer，物理实现与必要属性准备沿 SparkPlanner/QueryExecution；RDD、Stage/Task 与运行时修订继续消费同一查询定义。DuckDB 保留计算语义绑定和任务内局部优化职责。

### 初始成本选择

当前 NativeQuery 的 Join 策略注入与固定来源核验见[原生规划设计](planning.md)，实现范围与未完成能力由能力矩阵维护。

### 运行时规则选择

`NetworkOptions.aqe_rules` 仅配置新提交查询，AQE 总开关优先于全部子规则。当前三条规则、选择顺序、预算和物理前沿由[物理读取修订](planning/adaptive.md#物化输入上的物理-join-修订)维护，配置入口由[开关手册](../guides/deployment/cluster.md#优化开关使用手册)维护。来源必须是完整、当前有效的已选物化输出；关闭规则不关闭证明和校验。旧 avoid-sparse-broadcast 路线不再支持，也不恢复其专用右侧身份假设。

<a id="estimation-and-join-order"></a>
## NULL 安全、范围、外连接与 Join 顺序

生产查询的全局 Join 顺序由 C++ Spark 关系优化与物理规划确定，DuckDB 承担已绑定表达式的计算语义及 Task 内局部优化。Join 改写须保留字段来源、外连接的未匹配行、NULL 安全比较以及可失败表达式的求值域。估计配对数和 Shuffle 数据量只用于策略选择；具体规则及关闭后的保守路径见[优化器参考](../reference/optimizer-framework.md)和[算子合同](planning/operators.md#join-与闭合子查询)。

## 执行实体与分布式计算模型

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

<a id="91-分布式计算模型已确认决策"></a>
### 分布式计算模型：已确认决策

现行 Spark 规划链将 Dataset 与 RDD 分层。Dataset 采用表式数据抽象，RDD 采用 Spark 式分区计算抽象；这不表示移植 Flink 运行时、任意对象 RDD API 或现有产品 API。计划分层与物理节点合同见[数据分层](data-description.md)和[物理计划设计](physical-plan.md)，源码归属见[模块参考](../reference/modules.md)。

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

多输入、分支与共享引用由分布式规划明确；同一 Task 可执行多个输出端口，每个端口可以包含多个分区文件，全部端口作为一个候选 Attempt 提交与重试。正常 PG 提交 NativeQuery，固定 Binder/Planner/Optimizer 处理关系语义，master 生成分布要求、Exchange、Stage 和原生任务片段；来源元数据使用独立 SourceBinding。查询描述、计划与 Task 各自承担相应的版本、字段及区域校验；Worker 只执行固定原生片段，不建立第二套 SQL 规划入口。
