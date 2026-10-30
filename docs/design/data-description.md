# 数据描述与规划分层

本文细化[总体设计](README.md)中的关系语义、分布式物理规划和分区执行契约。逻辑层主要理解表式关系，物理层主要理解 Dataset 的物理属性，分区执行层主要理解 RDD 及其转换依赖。这里划分的是数据视角和决策权，不限制各层只能访问某一种类型，也不要求复制 Schema、表达式或另建规划器。

## 各层的数据视角

| 层次 | 数据描述 | 负责的决定 |
|---|---|---|
| Table 与 Catalog | 持久来源的身份、Schema、固定快照，以及来源提供的统计和布局事实 | 提供可信来源契约，不为特定查询选择 Join 策略 |
| 逻辑关系计划 | 来源及中间关系的字段身份、类型、NULL、约束、行袋、表达式及顺序要求 | 定义结果语义，执行保持语义的关系改写 |
| Dataset 分布式物理规划 | 关系结果及选定实现、输入分布要求、输出分布和排序保证、规模估计 | 选择计算方式，推导物理属性，判断要求是否满足，决定所需 Exchange |
| RDD 分区规划 | 具体分区集合、来源 Split、分区依赖、局部转换和 Exchange 实现 | 将物理方案落实为分区计算，校验具体输入覆盖和布局兼容性 |
| Stage 与 Task 执行 | 固定任务片段、读取及输出规格、执行轮次和 Attempt | 切分及调度工作，执行、重试、验收和发布输出 |

逻辑层不是仅有来源 Table 的描述。Project、Join、Aggregate 等中间关系同样有 Schema；例如 SUM 的结果类型和 NULL 属性由聚合语义推导，不能直接从来源表拷贝。逻辑优化可以读取统计估计，逻辑正确性不依赖某一种机器分布或 Hash 桶数。

物理层保留完整 Schema 和语义约束，在其上关联分布、排序和规模。分布键以输入或输出关系中的稳定字段身份、表达式定位，不能用显示列名代替。索引、存储分桶等首先是来源访问能力，只有经过对应读取契约验证，才能成为某个 Dataset 的物理保证。

RDD 不是已经物化的数据，也不是一次运行中的任务。它描述分区计算和依赖；真正派发到 Worker 的是 Task，某次执行由 Attempt 标识。RDD 可以携带分区事实，但不独立维护第二套关系优化、Join 策略或输出属性推导规则。

## 跨层交接

```text
Table 的来源定义
    → 逻辑关系及各节点输出语义
    → Dataset 物理实现及输入要求、输出保证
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

Dataset 物理规划拥有上述推导和满足决策。RDD 规划负责将选定要求和保证落实到实际分区，检查具体契约；如具体化发现保证无法成立，应明确反馈或保守重新落实所需 Exchange，不能静默生成不兼容窄依赖。具体 API 可沿现有链路演进，不为此新增平行优化器。

## 优化职责与规划顺序

优化按语义和物理契约归属，不按最终少了多少 Stage 决定实现位置。

| 优化事项 | 主要负责层次 | 下层交接与约束 |
|---|---|---|
| 区分 SQL 排序要求与 PG 算法的物理顺序 | PG→C++ adapter 语义交接 | 保留 SQL ORDER BY、LIMIT/OFFSET、窗口及求值边界，不把 PG 排序聚合等算法附带顺序自动升级为全局 Sort；后端不能无证明删除已声明的语义排序 |
| Join 顺序、列裁剪、投影组合与关系等价改写 | C++ 逻辑关系优化 | 保留字段、类型/NULL、行袋、作用域及错误求值契约，向物理规划提供可选关系形状 |
| Hash/Broadcast Join、聚合 partial/merge 与分组集执行方式 | Dataset 物理规划 | 选择实现并给出输入要求、输出保证和成本依据；ROLLUP 等可先按语义展开，分发方式由物理规划决定 |
| Filter/Project/Join/聚合等的物理属性传播、Shuffle/Gather 满足判断 | Dataset 物理规划 | RDD 检查实际 Split、桶数、类型/Hash 规则与分区映射，落实选定依赖；未知时维持必要交换 |
| 已有 Exchange 或独立执行子查询输出的等价复用 | Dataset 物理计划准备 | 在独立执行/发布边界已经确定后识别等价，保留消费字段映射、参数和结果生命周期；RDD/Stage 引用同一生产者，不为任意重复子图新建物化边界 |
| 具体分区映射、依赖展开与 Exchange 输出规格 | RDD 分区规划 | 落实上层方案并检验覆盖和共同分区兼容，不再独立搜索 Join 策略或维护关系级属性规则 |
| Stage 切分、Task 派发、输出选择和重算 | 既有 Stage/调度/恢复链路 | 使用选定分区图及现有 Attempt/generation 权威，不为减少 Stage 改变全局输入域或输出发布语义 |

执行前的主要顺序为：adapter 交付语义 → C++ 关系改写 → Dataset 选择物理实现并推导属性 → 满足输入分布要求并确定必要 Exchange → 在已有独立边界做等价复用 → RDD 具体化及兼容校验 → Stage/Task。实现可以在现有链路中迭代这些步骤，不要求新建相同职责的并行图；RDD 必须发现并反馈具体化与上层保证不一致的情况。

运行时统计通过 Master AQE 反馈到剩余物理计划；初始广播、分布满足和复用不能全部推迟到调度时处理。统计估计、可复用输出身份与实际 Attempt 输出选择仍是三种不同事实。

## 规划阶段的准入与失败边界

规划结果只定义工作，不代表资源已预留、输出已存在或候选已被运行时采纳。沿现有编译链区分以下关口：

| 关口 | 交付条件 | 不能作为通过依据的事实 |
|---|---|---|
| 原始语义 → 可执行关系图 | 必须降低处理完编译期子查询/作用域及消费描述，清理已消费的证明，再校验图 | 关闭可选优化器不能跳过必须降低；PG 已绑定不等于后端可执行 |
| 关系改写 → 物理选择 | 改写后保留公共 Schema、固定来源、共享与求值边界；预算停止返回最后有效图 | 规则返回“有改写”或输出列名相同，均不是语义等价证明 |
| Dataset → RDD | 上层物理要求/保证落实到实际 Split、分区域、桶数和父映射，并通过 RDD 校验 | 初步 RelationalDecision、点估计或单文件不能证明具体布局满足 |
| RDD → Stage/Task | 编译固定边界、逐端口输入输出、字段映射与局部片段，校验最终执行图 | 窄依赖融合或 Exchange 复用不能丢失完整计算域及消费次数 |
| 编译结果 → 运行时 | 交付计划与本次编译的来源/字段证据；运行时另行绑定 Attempt 和选中位置 | explain、编译诊断和逻辑到片段的链接不能授权物化复用 |

合法但尚无 lowering 的形状可明确报告能力缺口；损坏图、字段丢失及非法改写不能靠重试或静默回退掩盖。未知统计或分布前提不足可以保守选择已有合法方案，但不能把非法候选当成“优化未命中”。对外错误分类由[查询协议](../reference/protocols/frontend-master.md)维护，计划版本由[NativeQuery 参考](../reference/protocols/bound-plan.md)维护。

尚待完善的是各关口的统一说明与能力交接，以及更多属性的证明覆盖；不据此预定复制一套新 AST。新增能力须验证关闭优化、预算耗尽、字段改名/重复名、共享根和不兼容布局下的拒绝或保守行为。当前源码核对入口见[模块参考](../reference/modules.md#模块生命周期补充核对)。

## 计划、执行与交付能力的交接

能力不是一个可比较的总版本号。接受公共语义、能够降低关系、能够读取 Task/Remote、能够绑定局部算子以及能够交付结果分别核对；某个外壳版本较新，不能推出其内嵌表达式或表格式能力已具备。

| 能力域 | 当前检查位置 | 拒绝或回退边界 |
|---|---|---|
| 关系语义与 NativeQuery 编码 | frontend 生成，公共 codec 校验，master 必须降低 | 未知编码或非法描述拒绝；合法但 lowering 未覆盖的语义报告能力缺口，不转发给 Worker 试运行 |
| 局部表达式/类型与 LocalPlan | 公共校验器核对完整字段/类型、逐项最低版本及结构，Worker 再绑定固定 DuckDB | 外层 NativeQuery/Task 版本不能替代内层最低要求；删除版本字段或守卫不是降级方式 |
| Task/Remote、引擎及 Hash | 托管 Registry 注册时严格匹配其固定合同，当前代次资源更新另行核对 | 老编码 reader 可用不表示旧 Worker 可以加入当前集群；完整支持范围由[协议参考](../reference/protocols/task.md)维护 |
| 查询结果交付 | Coordinator 的 Worker 准备回调核对游标所需结果保留能力 | 当前在选中 Worker 预留后、实际 Submit 前拒绝，不自动改选或降级到另一提交方式 |
| 任务状态上报 | inventory 明确通告，Backend/调度按能力选择通知或保留的状态读取路径 | 这是已定义的控制路径兼容，不改变计算、结果交付和幂等身份，不能推广为任意功能可降级 |
| 来源/表格式 | 来源适配固定 Schema、快照和合法读取形状；Writer/transaction 单独检查写入能力 | 元信息 describe 成功不等于可 scan/write；不能凭 Worker 能读 Parquet 绕过 delete files、类型或原生事务限制 |

当前 inventory 没有完整的逐 LocalPlan 算子、类型、函数或最高内层版本能力清单。严格托管准入与共享 codec 是现有边界，不是通用能力协商。静态 CLI 的兼容读取路径也不能用来证明托管集群具备相同混部能力。具体取值、能力缺省值及缓存作用域统一由[能力准入参考](../reference/protocols/cluster.md#能力准入的检查层次)维护。

### 能力缺口、策略回退与执行未知

缺少统计或属性证明时，可以选择已有合法 Hash/Exchange 等保守策略；缺少 codec、算子、类型或结果交付能力时，不能把语义缺失解释成普通策略未命中。损坏计划与合法但未实现的语义仍分开处理；对外 SQLSTATE 不能仅凭“unsupported”诊断文字推断。

Submit 前在某节点拒绝，仅证明未向该节点提交本次任务，不保证查询内其他任务尚未运行。查询失败仍须沿原取消、退役、Worker 关闭和预留核对路径退出。Submit 已发送而结果未知后，只能按原身份核对，不能降低协议、改变输出用途、重新解析 latest 或换请求重提来“兼容”。

### 后续能力路由的前置条件（目标，未实现）

若要支持按能力重选节点，应在最终必须降低及物理输出确定后收集真实 Task 要求，与成员能力快照比对，再沿原 offers/reserve/注册围栏接纳；不能仅从原 SQL 或最高外壳版本推测。能力变化、无匹配成员、暂时无容量与已派发未知分别处理，缓存绑定其声明的有效身份，不建立独立的资源或输出权威。

这只规定设计前提，不引入需求汇总字段、自动路由池或协商协议。实现前还需决定能力声明粒度、版本更新/撤销、显式策略优先级与诊断分类；降级候选必须先证明相同输入域、Schema、键语义及输出/提交合同。当前继续明确拒绝，所读测试只证明其具体拒绝路径。

## 当前实现与剩余差距

- [NativeQuery](../../include/cspark/plan/native_query.hpp) 表达 PG 绑定后的来源、查询作用域和表达式；[query.cpp](../../src/native_planning/query.cpp) 交固定 DuckDB Binder/Planner 及原生 Stage 切分。旧 BoundPlan 和自有关系优化/lowering 测试链已删除。
- [dataset.cpp](../../src/master/planning/dataset.cpp) 的 `prepare_dataset_physical` 按 Dataset 依赖顺序为每个实际物理输出推导分区域宽度和替代单字段 Hash 保证，在 DatasetInput 原始要求之上决定 Narrow 或必要 Exchange。来源布局未知；单文件不证明 Single。Hash/Range 要求落实为固定桶数，Gather 为 Single；Union 跨父域重映射后清除 Hash 保证。Filter、直接字段 Project、InnerJoin、LeftSemiJoin 和聚合直接分组键可传递 Hash；计算键、丢失键及其他未知节点保守失效。多个 Hash 字段是各自可用的单键保证，不表示复合键。
- [rdd.cpp](../../src/master/planning/rdd.cpp) 消费该准备结果，落实来源 Split、实际分区域和依赖。只有父域和子域与准备结果精确一致才使用已满足的 Narrow，否则仍建立原要求的 Exchange；不再维护关系级 Hash 推导或按算子名决定满足。公共 RDD 校验仍独立检查键类型、桶所有权和分区映射；Single 窄依赖须真实覆盖完整唯一父分区。
- PG adapter 的私有排序说明区分根 SQL 排序及“存在显式嵌套排序”。无嵌套 SQL 排序时 SubqueryScan 不把 PG 算法附带顺序提升为全局 Sort；有显式嵌套排序时保守保留原边界，LIMIT 独立恢复所需顺序。旧缓存说明保持保守行为。该说明不是公共 BoundPlan/Task 协议或 PG core ABI 的变化。

已有 Hash/Broadcast/Gather Exchange 的代表输出选择由 `dataset.cpp::prepare_exchange_reuse` 负责，在取得 RDD 的确切来源范围和分区域后细化物理准备；StagePlanner 消费该选择并生成已有发布边界及读取依赖。Hash 的 M 桶可供 N 桶要求复用，仅当 M 为 N 的整数倍；消费者读取所有 `bucket % N` 相同的原桶，不拆桶、不新建交换。直接来源及纯身份投影的固定范围行袋可跨扫描任务打包共享；重复文件保留重复次数，非直接来源的上游分区域仍保守进入等价证明。继续仅复用已有 Hash/Broadcast/Gather 独立输出边界，不新建任意子图物化。完整排序满足、一般复合表达式重建、一般集合输出分布、通用成本选择和 Expand 仍未实现；有界复合 Hash 沿用与初始自动 MapJoin 见下文，不代表完整 Spark 物理属性体系。逐项处理及原始 Q14/Q64 验收见[任务记录](../work-items/q14-q64-exchange-closeout.md)。

## 完整生产计算的等价描述

单个 `Dataset` 的 Schema、来源和 ID 不足以证明两份结果相同。关系语义来自 `DatasetGraph` 中的 `DatasetOperator.computation` 及其完整输入祖先；Dataset 物理准备在 RDD 具体化之后继续核对固定来源范围、分区域和 Exchange 布局。两份输出的字段相同、估计行数相同，甚至来自同表，都不是生产等价证明。

当前采用保守的结构规范化作为充分条件：固定来源身份及快照上下文、文件/对象/范围和重复次数一致；完整输入计算、端口对应及分区映射一致；算子、谓词、参数值、表达式树、聚合函数/参数/DISTINCT、类型/精度/NULL 和输出位置一致。允许无语义影响的节点/字段编号、显示名重命名及已有纯身份投影消除；没有把任意不同形状的 SQL 做代数等价判定，也不忽略分区内计算的输入布局。

AVG、SUM、ScalarSubquery 和可能报错的已准入纯表达式不再被直接排除。比较的是完整生产计算，既不合并 AVG 中间状态，也不改变过滤、CASE 或错误检查的求值范围；成功发布的同一 Exchange 输出由所有等价消费者读取。溢出和多行标量错误仍发生在原有计算/验收边界，失败不会发布可复用结果。

复用位置仍只限已有 Hash/Broadcast/Gather 输出；Gather 不改变所有生产分区的完整读取要求。字段别名与消费映射由编译证据重验，实际读取由当前执行图和内存选中输出权威检查。Sort/Limit/TopK/窗口等顺序敏感形状缺少完整规范化证明时保守不复用，Range 未开放；这不构成对 AVG/SUM 的类型禁令。

<a id="可关闭的安全投影规范化"></a>
<a id="首个-rbo-规则切片"></a>
## 关系改写的安全边界

关系规则只在可证明安全的区域改写，保留稳定字段、完整类型/NULL、行袋、作用域、共享消费者与显式兼容求值边界。纯投影规范化不产生独立执行或发布边界，已有 Exchange 是否复用仍由物理准备证明。改写后须校验图和公共结果 Schema；达到预算时交付最后一个有效计划，不宣称达到不动点。

具体投影准入见[安全投影规范化](../reference/optimizer-framework.md#可关闭的安全投影规范化)，Filter/Join/裁列规则见[基础 RBO 边界](../reference/optimizer-framework.md#基础-rbo-规则的适用边界)，预算及编译期诊断由[优化器参考](../reference/optimizer-framework.md)维护；开关和默认值见[编译规则清单](../guides/deployment/cluster.md#编译规则清单)。

## 物理属性演进与验证约束

1. 沿现有 RelationalProperties、RelationalDecision 和 DatasetGraph 明确属性归属，关联每个物理输出，区分要求、保证和估计。优先演进已有结构，不先复制完整物理 AST。
2. 当前支持的 Filter、直接字段 Project、InnerJoin、LeftSemiJoin 和聚合直接分组键已在 Dataset 推导；后续复合键和集合输出仍需各自证明，来源无布局证明时保持未知。
3. RDD 保留 Split、实际分区域、依赖映射及桶兼容校验，执行层继续沿用现有 Stage/Task、Attempt 和输出权威。统计反馈通过 Master AQE 修订剩余物理计划，不由 Worker 或 Table 层另行决策。
4. 用单边与双边满足、字段改名、不同键、计算键、NULL 和不兼容布局检查行为；原 SQL 结果与字段契约保持，符合条件时少生成 Exchange。验证范围按[测试选择规则](../testing/README.md#1-选择规则)及受影响行为确定；Q14/Q64 的历史验收不替代当前制品验证。

本文规定职责与契约，具体类型字段、迁移切片和测试选择由实施时核对当前源码确定。它不将所有聚合、复合键、来源 Bucket 或自适应能力宣称为当前支持。

## 开源设计对应

- Spark 4.0.1 [SparkPlan](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) 的 requiredChildDistribution、outputPartitioning 和排序属性承接物理要求与保证，execute 产生 RDD；[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala) 在物理准备阶段满足分布与排序要求。
- Spark 的 [Dataset API](https://spark.apache.org/docs/4.0.1/api/scala/org/apache/spark/sql/Dataset.html) 内部代表逻辑计划，不是本文 Dataset 物理描述职责的同名直接对应。[RDD](https://spark.apache.org/docs/4.0.1/api/java/org/apache/spark/rdd/RDD.html) 本身也能携带 Partitioner，因此分层不等于禁止底层保存分区事实。
- Calcite 的 [RelTraitSet](https://calcite.apache.org/javadocAggregate/org/apache/calcite/plan/RelTraitSet.html) 表达分布和排序等属性，[RelMetadataQuery](https://calcite.apache.org/javadocAggregate/org/apache/calcite/rel/metadata/RelMetadataQuery.html) 提供关系统计等信息。[Trino](https://trino.io/docs/current/overview/concepts.html) 使用 Stage、Task、Split 和 Driver 等执行抽象，说明 RDD 不是行业统一命名。

这些实现支持的是关系语义、物理属性和分区执行的职责分离，不是对 Table、Dataset、RDD 三个名字的统一规定。cspark 在现有 C++ Master 规划链路内落实该原则。

### 编译规则与复合 Hash 沿用

`RelationalOptimizerOptions` 分别控制关系规则和物理选择；`PhysicalOptimizationOptions` 随 DatasetGraph/RDDGraph 在编译期传递。规则登记表统一服务 CLI 解析和计划说明，未知规则或非 on/off 值拒绝。初始自动 MapJoin 默认开启，投影规范化与复合 Hash 沿用默认关闭；完整规则和默认值见[编译规则清单](../guides/deployment/cluster.md#编译规则清单)。关闭父规则时，其子扩展不产生决策；关闭一条规则不保证其他规则不能取得同样结果。

复合 Hash 的推导在 Dataset 物理准备完成：以有序列元组描述隐藏 `__cspark_partition_hash` 的值来源，通过精确直接投影、Filter 和保留左侧值的集合运算向后追踪。投影删除隐藏列后，若后续重算相同元组，且已有 Hash 要求已落实为相同桶数，可证明重复 Hash 要求已满足。未知表达式、不同顺序、计算列或桶数不匹配均保留 Exchange；不凭 Schema 相同或单源文件数量作分布推断，不新增物化或合并独立输出边界。

公共纯辅助函数仅提供值来源和布局追踪。RDD 验证实际父分区映射，保存执行计划验证实际 Shuffle 桶所有权；集合匹配各侧仍须分别证明且布局一致。所有生产 Task 的复合键描述必须一致。校验不受优化开关控制，持久化计划不依赖编译时开关。

### 初始自动 MapJoin

正常查询通过 `native_planning/query.hpp` 的 NativePlanningOptions 注入 master 的 `select_native_join_build` 策略，执行当前原生规划器的 Join 选择。旧 BoundPlan→Dataset 的自动 MapJoin 实现及测试已删除；其历史阈值、规则名和适用形状不能作为当前 NativeQuery 的合同。当前默认值与选择边界见[规划复用设计](duckdb-distributed-planning.md)及[集群配置](../guides/deployment/cluster.md)。

## 来源统计与中间关系估计

`TableStatistics` 保留固定来源的实测 rows、stored bytes，列统计按字段 ID 与类型绑定：NDV 不含 NULL，null_count 是 NULL 行数，average_width 是非 NULL VARCHAR 的 UTF-8 / BLOB 有效载荷平均字节数。全来源 NDV 不能相加；文件行数和存储字节可按袋重数累加，合并NULL和包含范围须完整覆盖；NDV不跨文件相加。各指标可独立未知，清单及回退见[统计信息策略](../reference/optimizer-statistics.md)。固定来源约束与元信息读取边界见[扫描规划](../reference/scan-planning.md#显式来源列统计)。

旧 BoundPlan 关系估计器、RelationalBinding、成本候选和预计/实际反馈测试模型已删除。来源 `TableDefinition` 的统计及 table 层 Parquet footer 采集继续保留；它们不等于中间关系实测，也不新增持久 Catalog 统计权威。当前原生优化器和 master 的 Join 初始策略分别使用其现有信息；不能沿用旧模型的推导能力作当前支持声明。

AQE 继续读取已选中有效输出的实际 rows/bytes；未来全局 Shuffle NDV 必须用可合并 sketch 或实际全局去重，不能累加各分区 NDV。统计单位与采集边界见[统计信息参考](../reference/optimizer-statistics.md)。

<a id="optimizer-rbo-cbo-aqe"></a>
## RBO、CBO 与 AQE 的有界推进

### 关系规则与统计

正常查询的关系规则和成本选择由固定 DuckDB 内核负责，cspark 负责现有分布要求、Stage/Task 与运行时修订。旧自有 RBO、CBO、成本 Join 顺序搜索和反馈模型均已删除；旧规则开关不作为当前原生策略的别名。

### 初始成本选择

当前 NativeQuery 的 Join 策略注入与固定来源核验见[原生规划设计](duckdb-distributed-planning.md)，未完成能力按该设计与验收跟踪说明，不继承旧规划测试的结论。

### 运行时规则选择

`NetworkOptions.aqe_rules` 仅配置新提交查询，CLI sql / coordinator-serve 接受 `--aqe-rule NAME=on|off`：coalesce、broadcast、skew 默认开启，避免稀疏广播 avoid-sparse-broadcast 默认关闭。AQE 总开关优先于全部子规则。统一选择入口 `select_adaptive_plan` 仍按原顺序先倾斜拆分、再广播、再合并；关闭某项不阻止其他规则取得相同任务数。来源仍必须是完整、当前有效的已选物化输出，关闭规则不关闭证明和校验。

开启 avoid-sparse-broadcast 时，先经过原广播候选验证，再按其实际右输出端口的有效分区行数检查：非空桶比例处于 (0,20%) 时不广播，继续尝试合并；全空不按稀疏处理。使用 rows 而非压缩 bytes，是因为空 Parquet 块也含头字节。此规则借鉴 Spark DynamicJoinSelection，但仅适用于本机已支持的 InnerJoin 运行时广播转换，不扩展 outer/anti 语义。

子规则不增加公共计划或执行上下文 wire 字段；活跃查询使用已接纳配置，已安装修订由查询内存持有，后续配置不撤销其已完成的激活。master 退出后查询失败，不重放旧持久修订；运行期间的依赖修复仍以有效选中输出、generation 和激活围栏为依据。上述配置是静态规则控制，不是动态第三方插件 ABI。实际交付证据见[优化器推进记录](../work-items/optimizer-rbo-cbo-aqe.md)。

<a id="estimation-and-join-order"></a>
## NULL 安全、范围、外连接与 Join 顺序

旧关系估计和有预算的 Join 顺序搜索实现已删除；此前的估计公式与验收结果不再描述当前执行入口。NULL、范围和外连接的有效业务语义仍由[类型设计](types.md)、[SQL 语义参考](../reference/sql-semantics.md)与当前原生规划实现维护。
