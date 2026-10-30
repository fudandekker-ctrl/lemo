# BoundPlan 公共关系计划

BoundPlan 是 frontend/adapter 与 C++ master 的 owned 计划契约。源码为 [bound_plan.hpp](../../../include/cspark/plan/bound_plan.hpp)、[基础 codec](../../../src/plan/bound_plan.cpp)、[关系 codec](../../../src/plan/bound_relational.cpp)和[图 codec](../../../src/plan/bound_graph.cpp)。SQL 支持范围由[能力矩阵](../../development/capabilities.md)维护。

## 当前格式与交接

BoundPlan v4 保存类型化关系图，v5 增加显式查询内共享根，v6 保存首个相关标量子集。v7 保存 PG 已绑定的原始关系语义与编译期描述，由 master 完成关系改写；它不是新的 Worker 执行格式。内嵌 LocalPlan 的版本独立于 BoundPlan 外层版本，不得将 BoundPlan v5 与 LocalPlan v5 混为一谈。生产编译通过 resident PG，不逐查询启动 Python/私有 PG。

| 内容 | 契约 |
|---|---|
| 关系来源 | 注册名、独立关系身份、Schema 与固定读取引用；同一来源可多次出现 |
| 字段 | 稳定 field ID、类型、可空性；表达式按直接子节点序号和字段 ID 绑定 |
| 关系图 | owned 类型化节点、输出 Schema、关系根；v5 有共享根，v6/v7 另有编译期作用域，v7 有未降低关系语义 |
| 参数 | PG 在 Portal 私有执行描述中绑定为类型化常量，不改共享缓存计划 |
| 不携带内容 | PG OID/指针、DuckDB 内存对象、Worker 地址、Attempt 或物理文件定位 |

PG 的展示标签可重复；内部 Schema 和字段身份保持唯一，不能按显示名称猜测绑定。权限元数据由 PG Portal ABI 管理，不作为通用后端函数注册。

## v4/v5 编码结构

本节描述保留的 v4/v5 字节布局，v6/v7 的增量见后文；这是源码契约，不代表完整 SQL 运行验收。[图 codec](../../../src/plan/bound_graph.cpp)按下列顺序读写。下图为字段结构示意，省略重复项，不是可直接执行的计划文件：

```text
CSPARK_BOUND_PLAN 4 或 5
semantics 1
relations N
relation ID "注册名" "别名"
snapshot 0，或 snapshot 1 "table_id" revision "metadata_uri" snapshot_id
schema F
field ID "名称" type_kind precision scale nullable
...其余来源...
shared_roots R ROOT_ID ...     # 仅外层 v5 有此行，位于全部来源之后
operators "完整的 CSPARK_LOCAL_PLAN 文本"
end
```

`operators` 是一个整体引号字符串，内部使用[LocalPlan 编码](task.md#localplan-编码与版本字段)；不能直接嵌入未转义的多行文本或按 JSON 转义解析。v4 不编码 `shared_roots`，v5 由该列表标记关系图中已有节点，不能另附第二套算子图。

图解码上限为 4 MiB 且拒绝 NUL；最多 128 个来源，每来源 Schema 最多 10000 字段，共享根最多 10000 个。来源数必须与 LocalPlan 输入端口数相同、对应 ID/Schema 完全匹配，v4/v5 公共图恰有一个输出，v6/v7 另登记每个子查询的辅助作用域输出；零来源要求内嵌 LocalPlan 至少 v35。来源 ID 为唯一正数，注册名非空且名称/别名各不超过 256 字节；共享根 ID 不重复且必须存在。字段类型及 nullable 继续经过公共语义校验，这些防护上限不是容量保证。

公共来源拒绝文件、对象 URI、统计、行组和物理空源标志；它们由 master 固定解析。外层 v5 不降低内层最低版本，旧接收端未知版本应拒绝，不能通过复制生产者降级共享计划。

## 身份与固定读取

Catalog 来源按保存的 table ID、revision、metadata URI 和 snapshot 核对，Schema 中字段身份、类型和可空性必须兼容。不能先读取 latest 再覆盖为旧版本。固定读取上下文由 frontend 每次实际执行刷新，同一次活查询的重试不更换来源。

本地文件来源不等于 Catalog 快照。物理文件及内容指纹由执行上下文固定；公共 BoundPlan 自身不证明编译时与执行时文件内容相同。外部目录的挂载配置版本不是上游事务 revision；重新编译执行保存的 BoundPlan 仍需来源绑定配置。详见[元信息设计](../../design/metadata.md)。

## 校验和版本兼容

文本前缀为 `CSPARK_BOUND_PLAN VERSION`，字符串使用 C++ `std::quoted`，不是 JSON。解码入口拒绝未知版本、畸形结构、尾随内容、错误字段身份、类型/NULL 声明和超出预算的图。具体计数与大小上限由对应版本 codec 校验，不把 v1 的节点上限套到 v4/v5 关系图。

| 外层版本 | 保留意义 |
|---|---|
| v1 | 显式单来源旧投影/过滤/单 SUM 契约 |
| v2 | 保留单来源分组、多聚合与 HAVING 格式，字段见[兼容读取](#v1v3-兼容读取) |
| v3 | 旧类型化关系描述，独立关系和字段身份 |
| v4 | 类型化组合关系图 |
| v5 | 在 v4 语义上保存显式共享根，单生产者与独立消费者映射 |
| v6 | 参数化单列 Scalar 子查询及受限关系 RHS，保留原布局与准入 |
| v7 | 原始 Unique、全部子查询 kind、作用域及关系语义元数据；编译期必须降低 |

旧格式继续按原定义读取；不通过扩展旧枚举含义静默重解释保存计划。逐版本文本示例和原验收保留在[历史协议快照](../../history/bound-plan-snapshot-2026-10-27.md)。旧快照中的 SQL 拒绝项不定义当前入口能力。

## v1–v3 兼容读取

兼容 reader 仍属当前接口；它们的限制只约束相应保存格式，不约束新格式 SQL 入口。当前字段依据[基础 codec](../../../src/plan/bound_plan.cpp)和[v3 codec](../../../src/plan/bound_relational.cpp)：

| 格式 | 字段顺序与版本约束 |
|---|---|
| v1/v2 公共头 | `CSPARK_BOUND_PLAN VERSION` → `semantics 1` → `source` → `snapshot` → `schema/field` → `nodes` → 各节点 → `end`；最多 3 个节点、单来源，输入必须符合该线性形状 |
| v1 节点 | `node ID kind input`，Filter 后有 predicate，随后 `outputs` 及结果 field/expr；根为 Project 或单个 SUM，参数是来源列 |
| v2 聚合根 | `node ... aggregate ...` 后依次 `group 0/1`、可选 group field/expr、`aggregates N`、每项 `aggregate FUNCTION`/结果 field/`argument 0/1`/可选 expr、`having 0/1`/可选 expr，最后 `outputs`；旧函数枚举为 sum/count/count_star/min/max，最多一个直接组键 |
| v3 | `CSPARK_BOUND_PLAN 3` → `semantics 1` → `relations 2` → 两个 relation/snapshot/schema → `join` → `filter 0/1` → `group 0/1` → `projections` → 输出 Schema → `end`；必须有双来源 Join |

v1/v2 的 `field` 行为 `ID "name" kind precision scale nullable`，递归表达式由 `expr` 标签、表达式 kind、公共类型、可空性及该 kind 的载荷组成；v3 使用自身递归关系表达式布局，不能用 v1 字段顺序解析。表达式的数值与字段身份检查继续由对应 reader/validator 执行。旧 SUM 采用有界 DECIMAL(38,0)，旧聚合的错误和 NULL 约束不能因新 SQL 能力增加而静默改变。

需要操作现有制品时，使用 `decode_bound_plan`/`encode_bound_plan` 等公共接口，不手工将版本号改大或把新节点塞进旧格式。历史文本样例可用于对照，实施兼容修改时以上述现行 codec 与验证器为准。

## 共享根与空关系

共享根保留完整生产者字段和求值域；独立引用通过 Project 映射字段身份，外层消费过滤或 LIMIT 不裁掉生产者错误。共享根由 master 沿既有 Dataset/RDD/Stage 规划为生产者；输出选择与失效修复属于活 Coordinator 的内存状态，不建立第二套调度权威。

有 Schema 的 Empty 叶可形成零来源图，合法 Task 可以零输入；不能制造来源文件或一行 NULL 替代零行。非空 VALUES 与 IntegerSeries 使用各自版本化关系节点，不把 Empty 当作其替代。语义见[关系语义参考](../sql-semantics.md)。

## 开发与验证入口

扩展路径见[算子开发指南](../../development/extending-operators.md)，测试选择见[验证规则](../../testing/README.md)。真实 PG/Worker、类型、权限、NULL/空输入和保存计划执行的历史证据见[工作项](../../work-items/README.md)，不从 codec 往返推断完整 SQL 支持。

## v6 相关标量语义

v6 沿 v5 的来源、共享根及类型化表达式存储，在 `operators` 之前增加：

```text
subqueries N
subquery ID ROOT PARAMETER_COUNT TYPE_KIND PRECISION SCALE ...
```

`ID` 为本 owned 计划中的子查询身份，不是 PG plan_id 或 PARAM_EXEC；`ROOT` 指向 RHS 的单列关系根。最多 128 个子查询，每个最多 32 个参数；类型参数使用公共 DataType，未知/悬空/未使用绑定拒绝。RHS 当前准入 Input/Filter/Project，以及单个无分组、无谓词、无 FILTER 的受限 Aggregate：COUNT(*)、COUNT(直接本地列，可带DISTINCT)、MIN/MAX(已支持类型直接列)。聚合结果以上只接受直接别名投影，复杂聚合输出/HAVING在格式校验时拒绝；不允许嵌套子查询标记。此增量不增加编码字段；此前仅支持纯RHS的v6 reader会明确拒绝Aggregate形状，不提供混合版本兼容承诺。

主输出为 id=0/required=true；每个 RHS 以 id=子查询ID/node=ROOT/required=false 登记编译期作用域根，并按元数据顺序排列。这些辅助输出不是 Worker 输出端口，不可直接作为执行计划使用。

编译期标量描述使用保留表达式身份：

- `__cspark_bound_subquery(typed_NULL, ID, outer_argument...)`：保留单列结果类型、外层绑定及原消费位置。
- `__cspark_bound_parameter(typed_NULL, position)`：在所属 RHS 内引用参数，position 从 1 开始。相同位置在不同 RHS 中是不同绑定。

二者仅承载未执行语义，沿现有标量表达式编码；它们没有 DuckDB 实现，SQL 输出与 Worker 原生绑定均明确拒绝未消解描述。旧 v4/v5 不允许携带这些描述；旧 reader 遇到外层 v6 应拒绝。LocalPlan 不新增执行节点或版本，不支持通过修改外层版本规避拒绝。

master 必须先将它们降低为已有关系与基数守卫，再运行可选 RBO/CBO 和分布式规划。关闭优化不能跳过此步骤。空标量返回 NULL，多行计数包含重复与 NULL，CASE/COALESCE 保留按需错误；有限消费沿原保护限制执行。PG 消去消费者后允许前端结构性删除对应私有描述，不删除原始 ACL/函数依赖。

普通全局聚合在空输入仍有一行。master按参数键分组后回接，利用非NULL的组存在标记恢复COUNT的0；MIN/MAX缺组及全NULL结果保持NULL。该默认值选择留在原消费表达式内，保持LEFT JOIN后的可空字段和CASE合同，不以修改nullable校验隐藏不一致。PG从同一本地键推导的参数间等式作为回接条件保留；不把它错误地当作本地键，也不丢弃条件。详细范围与证据见[普通聚合标量迁移](../../work-items/adapter-aggregate-boundary.md)。

Task 只接受消解后的普通计划，没有运行时 Apply 或 PG 对象。保存的 BoundPlan 可由 master 在固定来源上重新编译为新查询；诊断 ExecutionPlan 不保存可恢复的执行权威。当前查询的 Task/Attempt、输出选择及 Stage round 属于活 Coordinator 内存，进程死亡失败，旧 `resume-query` 等命令已退役。见[master 执行态契约](../../design/master.md#adaptive-plan-evolution)。

关联 COUNT DISTINCT 单直接列沿同一v6 Aggregate保留distinct标记，master回接补0，见[去重计数迁移](../../work-items/adapter-distinct-boundary.md)。


## v7 原始语义与编译期元数据

v7 按下列字段表达原始语义与编译期元数据，v1–v6 保留各自字节布局。来源与共享根之后，所有记录按下表顺序出现，即使计数为零也保留相应标签；`operators` 仍是唯一一套关系图。

| 顺序 | 编码记录 |
|---|---|
| 1 | `subqueries N`；每项 `subquery ID ROOT KIND PARAMETER_COUNT TYPE_KIND PRECISION SCALE ...` |
| 2 | `uniques N`；每项 `unique NODE KEY_COUNT FIELD_ID ... ORDER_COUNT FIELD_ID DESC NULLS_FIRST ...` |
| 3 | `shared_scopes N`；每项 `shared_scope ROOT SCOPE_ID` |
| 4 | `slices N`；每项 `slice NODE WITH_TIES HAS_LIMIT HAS_OFFSET`，随后按存在标记写入带引号的 limit、offset 表达式 |
| 5 | `aggregate_demands N`；每项 `aggregate_demand NODE TRANSITION_COUNT TRANSITION_ID ...` |
| 6 | `aggregate_passthroughs N`；每项 `aggregate_passthrough NODE GLOBAL FIELD EXPRESSION` |
| 7 | `project_sets N`；每项 `project_set NODE FIELD START_EXPRESSION END_EXPRESSION STEP_EXPRESSION` |
| 8 | `aggregate_filters N`；每项 `aggregate_filter NODE AGGREGATE_INDEX PREDICATE_EXPRESSION` |
| 9 | `blocking_demands N`；每项 `blocking_demand NODE COMPLETE` |
| 10 | `empty_aggregates N`；每项 `empty_aggregate NODE FIELD` |
| 11 | `operators "CSPARK_LOCAL_PLAN ..."`，随后 `end` |

表中的 `FIELD` 按 `ID "name" TYPE_KIND PRECISION SCALE NULLABLE` 展开；`EXPRESSION` 使用 `encode_plan_expression`/`decode_plan_expression` 的完整引号字符串，内部沿用 LocalPlan 递归 `expression` 布局，不是 SQL 文本或 JSON。普通表达式 codec 只承担编码、预算和尾内容检查；字段、类型、可空性及词法归属由 owning 图的验证器核对。接收端必须完整读到尾部，不能忽略未知记录。

### 每类描述的结构约束

- **Unique**：owner 是单输入 Project，键和顺序项引用其输入的稳定字段；键非空。master 决定完整去重或按顺序选择完整行，adapter 不预先构造该实现。
- **Shared scope**：`ROOT` 必须已经列在 `shared_roots`，同根只能登记一次，`SCOPE_ID` 为已有正子查询 ID。全局定义不登记 scope；属于某个子查询的定义只可被该作用域或其后代使用；定义作用域必须支配读者，即从主作用域到读者的每条调用路径都经过定义作用域。不能因另一条合法祖先路径而容许读者同时被主查询或兄弟作用域直接调用。
- **Slice**：owner 是单输入 Limit，不能同时有另一组固定 limit/offset。表达式按其输入字段绑定，结果为 BIGINT/INTEGER/SMALLINT。NULL、未知、负值及 fallible 常量保留为语义数据，结构验证不求值；WITH TIES 也由 master 降低。
- **Aggregate demand**：owner 为 Aggregate/GroupingSets，transition 列表按原始 aggregate 调用顺序排列，长度与 raw `aggregates` 相同。非零 ID 表示归一后的 transition 身份，0 表示未知；不把其解释为 PG 对象或执行状态。
- **Aggregate passthrough**：PG 已承认的组决定目标，owner 为 Aggregate。raw Schema 顺序是原 group、passthrough、states，但 `expressions` 只保存原 group；每项独立保留输入表达式、对应字段及 Schema 位置。GLOBAL 保存 PG AGG_PLAIN 的真全局证明，同一 owner 的模式必须一致；没有可见分组键不等于真全局。master 才选择其关系实现。
- **ProjectSet**：owner 为单输入 Project，输出描述是未与输入碰撞的 INTEGER/BIGINT NOT NULL 字段；start/end/step 按该输入绑定且同型。目标列表恰有一个对应的 series 占位符，不能将它伪装成不存在的输入 Column。
- **Aggregate FILTER**：owner 为 Aggregate/GroupingSets，index 是 raw aggregate 列表中的零起始下标，每个调用最多一项；谓词须为 BOOLEAN，字段绑定到 owner 输入。原始调用及过滤需求分别保存。
- **Blocking demand**：owner 可为 Aggregate/GroupingSets、Project、Sort/PartitionSort。`complete=true` 保留已绑定的完整输入需求，false 保留已知 streaming；无记录为未知。原 PG Sort 仅译为顺序属性 Project 时，在该真实消费点保留 complete；随后仅兑现顺序属性的 Sort 不因此成为新的全量错误需求。该描述不保存调度或恢复状态。
- **Empty aggregate**：零宽全局 Aggregate 仍有一行的基数需求；raw owner 无 group、无 state，只有单个 BIGINT NOT NULL 占位字段。master 选择其状态，不能由验证器将选择写回公共图。

### 子查询、词法捕获与占位表达式

`KIND` 为 Scalar=0、Exists=1、Any=2、All=3、TrueOnly=4。Scalar/Any/All 的 RHS 是单列；Exists/TrueOnly 可多列。每个 RHS 仍按元数据顺序登记 `output ID ROOT false`，主输出为 `output 0 ROOT true`，辅助输出仅标记编译期作用域。

v7 的所有 kind 均可带类型化捕获参数，允许嵌套子查询。参数位置从 1 开始，属于当前词法 RHS；子查询调用的捕获实参数量和类型须逐项对应。完整捕获向量可能为后代 CTE 保留当前局部语法未直接使用的位置，v7 不以“未直接引用”删掉这些槽；v6 保留每个参数实际被引用的旧约束。扫描覆盖节点的全部表达式以及 Slice、passthrough、FILTER、ProjectSet 元数据。调用依赖必须无环、深度小于 64；共享根的归属改变其内部参数的词法解释，不随消费者重新捕获。

| 占位表达式 | 编译期意义 |
|---|---|
| `__cspark_bound_subquery(typed_NULL, ID, capture...)` | nullable 的单列 Scalar 结果，基数错误在原消费点处理 |
| `__cspark_bound_exists(typed_NULL_BOOL, ID, capture...)` | 非 NULL BOOLEAN 的 Exists 结果 |
| `__cspark_bound_mark(typed_NULL_BOOL, ID, testexpr, capture...)` | nullable BOOLEAN，Any/All 由 kind 区分 |
| `__cspark_bound_mark_true(typed_NULL_BOOL, ID, testexpr, capture...)` | 非 NULL BOOLEAN，只保留 TRUE 匹配需求 |
| `__cspark_bound_parameter(typed_NULL, position)` | 当前 RHS 的类型化词法参数 |
| `__cspark_bound_mark_output(typed_NULL, FIELD_ID, NULLABLE_BOOL_LITERAL)` | 仅在对应 Mark 的 testexpr 内引用 RHS 字段，类型和 nullable 与该字段精确一致 |
| `__cspark_bound_series_value(typed_NULL, FIELD_ID)` | 仅在已登记 ProjectSet 的目标表达式中引用非 NULL 生成值 |

Marker ID/参数位置为 1–10000；marker 的 NULL 类型、结果类型、nullable、捕获参数和作用域均须对应。裸露的 Mark RHS 占位符、未登记的 series 占位符、悬空 qID、错误捕获或跨作用域引用都拒绝。它们没有 DuckDB 函数实现，不能进入 Worker。

### 编译期结构 witness 与执行边界

Bound v7 使用明确的 `encode_compile_local_plan`/`decode_compile_local_plan` 接口承载 raw 图；codec 不把该图准入为 Task。`validate_graph_bound_plan` 在验证副本中构造结构 witness，再核对作用域和元数据：

- passthrough 表达式仅在副本中追加到分组键，empty aggregate 仅在副本中填入 CountStar；owned 描述不变。
- 只有 `window_rankings` 的 raw WindowAggregate 在副本中使用合法窗口与同 Schema Project，借现有验证器核对 partition/order/frame 及 ranking 类型。
- raw IntegerSeries 的原始纯表达式先按无输入表达式验证，再以同型整数常量作 Schema witness；不折叠原始表达式，也不触发溢出或零 step 错误。

上述副本不参与规划选择或执行，不能作为 master lowering 的替代。普通 `encode_local_plan`/`decode_local_plan` 及 Task 校验继续遵守原执行合同，纯 raw ranking、未降低编译期描述或未知执行节点不会因新增 codec 自动获得 Worker 支持。

图 wire 总上限仍为 4 MiB 并拒绝 NUL；来源最多 128，子查询最多 128、每个捕获最多 32。raw 节点、输出和 Schema 各受 10000 预算约束，shared roots/Unique 各至多 10000，每个 Unique 的键和顺序项各至多 10000。八组新增元数据记录总数至多 10000；transition 总项数至多 100000，单 ID 至多 10000。metadata reader 另执行 100000 项累计预算。嵌入的 LocalPlan/独立表达式 codec 保留 8 MiB、深度小于 64、100000 entries、16384 字节字符串与严格尾内容检查；外层大小限制仍优先。结构 witness 仍通过原图深度和大小检查。这些是防护上限，不是容量或性能承诺。

此协议说明不等于完整 SQL 验收；实际编译、NULL/重复行/权限/错误消费及活查询故障验证的结果归对应工作项与测试证据。

原始 PG Agg 可以在没有聚合调用时仅实现去重；`aggregate_demands` 的节点身份本身不等于存在聚合状态。
master 对旧分组聚合的状态/totality 准入只作用于带实际聚合状态的对应生产者，
不把 DISTINCT 的 Timestamp 等合法常量翻译误认为未证明的聚合输入。
非捕获作用域的负 LIMIT/OFFSET 继续编译阶段能力拒绝（0A000）；
捕获参数的关联切片沿既有延迟初始化错误合同，不混为同一负数路径。

## 原生 Query 单源值信封

原生 `CSPARK_NATIVE_QUERY` 的版本独立于 `CSPARK_BOUND_PLAN`。单源由 Native Query v4 /
Native Values v3 承载，要求一个直接关系、无 Join，可包含既有 filter/projections 及普通聚合语义。
它不改变 BoundPlan v4 图格式，也不放宽旧 Native Query v1/v2/v3 的双源合同。
具体字段及缓存兼容见[frontend–master 值信封](frontend-master.md)，能力见[原生入口](../../design/frontend.md#原生-query-入口)。
