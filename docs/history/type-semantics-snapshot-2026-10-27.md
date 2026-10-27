# PG、cspark 与 DuckDB 的类型和数值语义差异（整理前快照）

> 固定基线的历史过程与证据。早期限制、计划与“当前”仅适用于各自基线；现行入口见[文档导航](../../README.md)。

日期：2026-10-26。本文集中记录已观察到的差异、采用方向和待讨论事项；不宣称条目已修复。总体服务职责仍以 [标准设计](../design/README.md) 为准，本文不建立另一套执行架构。

目标基准已确认：固定DuckDB 1.4.3的类型和局部计算语义，公共契约稳定表达这些语义，PG准确接入，C++ master保留Spark方向的分布式规划和执行控制。权威职责见[标准设计](../design/README.md#type-computation-contract)，本页维护现有差异、迁移评估与未决问题，不另定义总体架构。下列历史实现不因目标确认自动改变；原始SQL、来源类型和既有比较标准保持，兼容变更逐项评审。

这些计算规则用于 cspark 接管的业务查询；经准入的本地 PG 会话/目录查询继续采用原生 PG 语义，业务零来源Empty不因此回退本地执行。

<a id="semantic-baseline-migration"></a>
## 语义基准与迁移评估

原数值/文本差异审计基线为`2b6053b`，不据此冻结当前类型数量。类型接入现已推进至`3ca934e`，19种类型的映射、兼容边界及暂缓决策见[类型详细设计](../design/types.md)；数值/文本条目未因此宣称完成迁移。`scripts/bootstrap_duckdb.py`固定1.4.3及平台制品校验值，`scripts/bootstrap_pg.py`固定17.4；Spark机制对照版本仍为4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本页原差异审计以源码/设计核对为主；后续类型切片已有各自原生往返及相关引擎验证，证据见能力矩阵，不能将原审计表述当作这些切片从未验证。以下未落实的“迁移评估”仍是候选动作，不是新的运行行为。

当前源码坐标：`include/cspark/common/{schema,expression}.hpp`、`src/common/expression.cpp`、`src/frontend/pg/plan_adapter.c`、`src/frontend/pg_operator_graph.cpp`、`src/worker/local_plan.cpp`、`src/catalog/{catalog.cpp,iceberg/provider.cpp}`、`src/executor/output_writer.cpp`及`src/master/cluster/registry.cpp`。本地固定DuckDB头文件`src/include/duckdb/common/types.hpp`提供参数化/嵌套类型构造，`function/udf_function.hpp`与`function/aggregate_function.hpp`提供原生函数/进程内聚合回调；这些接口只证明原生扩展入口存在，不证明公共编码、跨Task状态或PG接入已实现。

| 领域 | 当前实现/已登记差异 | 迁移评估及需决定事项 |
|---|---|---|
| 基础映射 | 公共19种类型；PG OID/typmod与Worker原生LogicalType分别映射；5种窄/无符号整数在扫描边界显式无损拓宽，PG后续使用较宽域；Catalog保留原始来源Schema；Iceberg读取映射仅5种 | 默认保持精确值域；分别审计参数、结果、每种格式读写与操作能力，缺项拒绝，不把enum存在当端到端支持 |
| `/`、AVG、SUM | 新SQL整数/Decimal除法及AVG结果DOUBLE；整数SUM使用Decimal(38,0)；旧算术助手保留历史推导 | `/`与AVG方向已有采用基础；SUM及旧助手与原生绑定差异需选择迁移或显式兼容例外；旧保存计划须可识别，不能直接改变既有编码含义 |
| Decimal/NUMERIC | 上限38；无约束NUMERIC参数有限制；比较可封顶共同宽度并检查CAST，UNION要求精确共同表示 | 与固定原生推导逐入口核对，不将PG无约束NUMERIC冒充有界Decimal；哪些限制解除需真实参数/精度/Describe证据 |
| PG折叠/CAST | 常量可能先按PG规则折叠或报错；数值CAST和ROUND存在签名相关行为 | 对常量/列/参数建立差分矩阵，选择折叠前规范化或受限准入；ROUND的PG兼容行为迁移须决定，不能只替换Worker函数 |
| 文本 | text映射Varchar，C collation；LOWER/UPPER采用ASCII，LIKE默认转义、SUBSTRING边界和分配上限有显式补偿 | 逐项与固定DuckDB调用的默认/显式选项核对，决定保留的兼容例外；Unicode、collation、长度和错误变化单列，不把全部补偿一次删除 |
| NULL/空 | 类型化NULL、独立有效位；空串与NULL分开；有Schema的零行Empty；函数/聚合各有NULL策略 | 明确NULL/空串/空关系/未来空集合矩阵，覆盖三值逻辑、空输入与全NULL、外连接、集合及受保护分支 |
| 分布式键 | Shuffle使用DuckDB VectorOperations::Hash；注册核对版本/Hash标识；当前单字段布局 | 审计比较/分组/去重/排序与Hash等价域，含NaN、Infinity、正负零、Decimal和NULL；多键/表达式及新类型逐项证明，不把同版本当完整证明 |
| 聚合与浮点 | 部分SUM/COUNT可合并；统计函数多采用完整组；不同AVG路径及合并次序存在边界 | 逐函数固定状态/合并/空输入和误差条件；是否要求浮点逐位可重复待决定，原精确验收不自动改为容差 |
| 方言/UDF | PG入口/函数白名单；安全用户SQL函数仍在inline前被拒绝；无通用原生注册或UDAF状态协议 | 内置→安全SQL UDF→静态原生标量→UDAF，按[路线图](../development/roadmap.md#type-semantics-stages)推进；定义权威、替换/撤权、实现摘要和重放先闭环 |

每个未来切片需给出固定DuckDB源码入口或oracle、当前cspark复现、采用规则/保留例外、影响入口、适配位置、版本迁移及验收用例。下面按领域保存的实现说明只表示对应能力，历史“本轮不支持”不能覆盖最新[能力矩阵](../development/capabilities.md)。本次文档收口不新增类型、切换方言或放宽历史验收。

## 1. 结果类型与数值行为

| 范围 | PG 17.4 | DuckDB 1.4.3 | 当前 cspark / 采用方向 |
|---|---|---|---|
| AVG(BIGINT/DECIMAL) | NUMERIC | DOUBLE | 已接入 DOUBLE，SUM/COUNT 展开，不强转为指定小数位 DECIMAL |
| DECIMAL 除法 | NUMERIC，结果小数位由运行数值/规则决定 | DOUBLE | 已接入 DOUBLE 全链路 |
| 整数 `/` | 整数截断，例如 1/2=0，-3/2=-1 | DOUBLE，例如 1/2=0.5 | 已在 PG 优化前归一化为 DOUBLE 运算，使用公共结果类型 |
| 除以零 | 报错 | 浮点除法可返回 Infinity；0/0 为 NaN | 非恒定表达式已验证 Infinity；公共 DOUBLE 及协议保留非有限值。PG 常量折叠仍可能先报错，见下述限制 |
| SUM(INTEGER) | BIGINT | HUGEINT | 既有 cspark 规则为 DECIMAL(38,0)，不是完全采用任一引擎的类型；保留历史兼容事实，后续讨论 |
| SUM(BIGINT/DECIMAL) | NUMERIC | 整数通常 HUGEINT，DECIMAL 为 DECIMAL(38,s) | 当前有界 DECIMAL(38,s)，存在溢出上限；不宣称支持 PG 无约束 NUMERIC |
| DECIMAL 加减乘 | NUMERIC 表示不固定精度的中间结果 | 按输入类型推导有界 DECIMAL；存在 18/38 位边界 | 新 SQL 使用独立集中构造器，按固定 DuckDB 18/38 位规则推导；旧直接计划扩宽助手保持兼容，后续可单独讨论收敛 |
| CASE / CAST | 按 PG 类型提升、隐式转换规则绑定 | 有自身公共类型与舍入/错误规则 | 已补 CASE/COALESCE、数值转换和共同结果类型；来源 Schema 保持不变，文本/日期等一般 CAST 仍不开放 |

本次实测例子（使用固定安装，不来自记忆）：

- AVG(1,2,2)：PG 返回 NUMERIC `1.6666666666666667`；DuckDB 返回 DOUBLE `1.6666666666666667`。显示相同不表示类型和精度相同。
- DECIMAL(18,2) 的 1/3：PG 返回 NUMERIC `0.33333333333333333333`；DuckDB 返回 DOUBLE `0.3333333333333333`。
- DuckDB DECIMAL(18,2)+DECIMAL(18,2) 的结果为 DECIMAL(18,2)，乘法为 DECIMAL(18,4)。旧 `add_expression` / `multiply_expression` 会根据自己的扩宽规则推导其他精度。
- DuckDB DECIMAL 的 1/0、0/0 分别返回 DOUBLE Infinity、NaN。

## 2. 结果 Schema 映射——已沿 converter 设计补齐

初查发现两个描述来源：PG 缓存的 Query targetList → Describe Statement；公共计划 Schema → Portal.tupDesc → Describe Portal/实际返回。此前把“Portal ABI 没有 Describe 回调”推导成需要新框架接口，判断过早；用户明确按现有 converter 职责收敛。

现在分析 hook 在 PG 冻结缓存描述前导出纯 C 表达式，调用与公共图适配相同的 C++ 类型推导；通过合法 PG coercion 节点映射 OID 和 NUMERIC typmod，同时更新 sort/group 元数据。需要改变参数类型的运算符/聚合/转换在 PG 内重新解析，保持函数签名有效；移除原来只改顶层 SUM Aggref OID 的特判。converter 的输出签名随既有 externalBindings 缓存，并在公共图的最终投影中恢复。这样 PG 把常量折叠成更窄的数值后，也不能改变原已声明的结果精度；Portal 从该公共 Schema 映射相同类型及 typmod。内部缓存描述更新为 CSPARK_ORDER 2（排序要求及 RESULT 签名），不改变 PG core 结构。

未修改 PG core 补丁或 Portal ABI，未改变 master/worker 的状态所有权、调度、发布和恢复框架。类型推导只读取固定来源 Schema，不提交计算。原始 SQL 文件和来源类型不改写；converter 的表达式归一化是内部计划适配。

语句 Describe、Portal Describe、文本与 DOUBLE 二进制结果有定向验证；缓存 Describe 之前的推导与真实执行复用同一规则。schema 对比包括 OID、DECIMAL typmod 和结果列名，两个 Describe 都不得调度任务。

## 3. AVG 的分布式状态

AVG 应基于完整的 SUM 与非 NULL COUNT 状态合并，再执行最终除法；不能合并各分区平均值。空输入/全 NULL 要返回 NULL，不产生 0/0 的 NaN。不同分区大小、NULL 比例、重试与有效 Attempt 选择必须覆盖。

现有 Dataset/RDD/Stage/Task 图能表达这些状态和最终投影，当前未发现需要重做调度、Shuffle、输出发布或恢复状态机。具体累计类型、浮点累加误差与 DuckDB 原生 AVG 的结果一致性仍需实现后验证；“SUM/COUNT 展开”不等于已证明任意输入逐位等同 DuckDB AVG。

## 4. 保留差异及当前边界

- PG 仍决定可解析语法、函数名及初始绑定。例如 SQL 浮点类型使用 `double precision`，不增加 DuckDB 的 `DOUBLE` 语法别名。来源类型及原始 TPC-DS 文件保持原样。
- PG 优化器仍可能先计算常量表达式；采用 DuckDB 的计算结果类型不等于所有错误、常量折叠或舍入行为已经完全等同。常量除零、浮点常量转整数等需要后续独立检查，不以 Worker 非恒定表达式测试推断覆盖。
- unconstrained NUMERIC 外部参数沿用固定整值契约，新增投影同样拒绝非整值，不默默按缓存 DECIMAL(38,0) 舍入；具有固定小数位的来源和 SQL NUMERIC 字面量不受该参数限制。PG 无约束 NUMERIC 不等于有界 DECIMAL。
- 比较采用固定 DuckDB 的最大精度38、最大小数位共同类型，并保留有检查的 CAST；共同类型装不下的实际值在执行时报错，不改 DOUBLE、不截断 scale。UNION 等要求精确共同表示的入口仍在共同精度超过38时拒绝；高精度乘法小数位超过38也拒绝。
- AVG 展开存在浮点累加顺序和数值范围差异，不能推断任意数据逐位等同 DuckDB 原生 AVG。最终基线精确比较 DOUBLE 数值；例如 PG `20` 与 DuckDB `20.0` 只按真实 DOUBLE 值比较，不使用数值容差，原始文本保留。定向多进程浮点测试使用明确的 1e-12 相对/绝对阈值，其他类型精确比较。
- 新 DOUBLE 支持 Parquet 来源、内部类型/wire、Worker、结果及 PG 映射；没有由此开放所有外部格式写入。历史 Iceberg SQL 写桥仍明确拒绝 DOUBLE，不能用 enum 存在推断该桥已支持。
- 旧 BoundPlan/直接算术助手保留历史类型语义；新 SQL 的公共表达式规则与新类型需要匹配版本的所有角色，未验证混合版本升级。

实现、原始 99 查询结果和最终测试见[交付记录](../work-items/expression-types.md)。源码位置：`common/expression.cpp`、`frontend/pg/plan_adapter.c`、`frontend/pg_operator_graph.cpp`、`frontend/pg/runtime.c`、`master/planning/bound_aggregation.cpp`、`worker/local_plan.cpp`。

## 5. 字符串与集合语义

- SUBSTRING 的 SQL/PG 起点 <=0 表示截断请求区间；DuckDB 原生负起点从尾部计数、负长度反向截取。cspark 在执行适配中显式规范化起点和长度，负长度报错，任一参数为 NULL 时优先返回 NULL。来源文本和 SQL 不变。
- LIKE 的 PG 默认转义符是反斜线；DuckDB 的默认 LIKE 不采用相同隐式规则。cspark 显式绑定 like_escape / not_like_escape，默认注入反斜线，ESCAPE 参数保持原意；仅支持已有 C collation 文本。
- CONCAT 忽略 NULL，全部为 NULL 时返回空串，结果非 NULL。目前只开放文本实参与未定类型文本字面量；不扩展 PG concat(any) 的任意类型文本格式化，不开放一般文本 CAST。
- IN/NOT IN 保留 NULL 三值逻辑及列表重复值。固定列表通过公共标量表达式表达，不增加数组来源类型；动态数组参数、多维数组及子查询 IN 继续拒绝。


## 6. UNION ALL 的分支类型与字段语义

- 按位置合并，采用第一个分支的 SQL 输出名称；内部重新声明统一字段身份，不凭显示名称对齐。不同分支的重复行、NULL 均保留，不执行去重。
- 相同类型保持；已有数值类型按公共共同类型协商，显式分支投影完成数值 CAST。DECIMAL 取最大小数位及最大整数位，精确共同精度超过 38 拒绝，不靠减小 scale 或隐式转 DOUBLE 绕过。INTEGER/BIGINT、DECIMAL、DOUBLE 的既有采用规则不变。
- Union 输出 nullable 为各分支 OR。利用已有 Project 输出可保守扩宽 nullable 的契约使分支 Schema 一致，不增加假的数据值或条件。
- 分支内排序/LIMIT 保持求值边界，外层排序/LIMIT 另行处理；Union 自身只有行袋语义，不承诺分支拼接或文件读取顺序。
- 仅 UNION ALL；UNION DISTINCT、INTERSECT、EXCEPT、混合业务与无来源常量分支仍拒绝。全局类型/基数/分布要求未满足时明确报错，不退回 PG Executor。实现及验证见[本轮记录](../work-items/architecture-evolution.md#union-all-slice)。

## 7. LOWER / ROUND 与关系去重（2026-10-25 增量）

LOWER 明确采用 PG C locale 的 ASCII 转换：仅 A—Z 变为 a—z，非 ASCII 字符（例如 É）保持，NULL 保持 NULL。Worker 用 DuckDB 原生 translate 表达该规则，PG 常量折叠与列值计算一致；不采用 DuckDB 默认 Unicode lower 的 É→é，也不声称完整 Unicode/Spark locale 兼容。PG 输入必须通过 C character classification 检查。

ROUND 保持 PG 已绑定签名的舍入方式：原生单参 FLOAT8 使用 ties-to-even（如 2.5→2、-2.5→-2），adapter 通过现有 CASE/算术/ROUND 组合表达；NUMERIC 签名使用 ties-away。数值类型沿已采用的有界规则：整数/DOUBLE 保持类型；DECIMAL(p,s) 单参得到 DECIMAL(p,0)，双参固定整数 k 得到 DECIMAL(p,min(s,max(k,0)))，负 scale 在数值上向小数点左边舍入。DECIMAL 的 scale 目前仅接纳整数 literal（可带整数 CAST 包装），任意常量表达式、动态及 NULL scale 在公共定型时拒绝，不通过 DOUBLE 降精度绕过。整数/DOUBLE scale 可在执行时绑定，NULL scale 得 NULL；PG 先绑定合法 SQL，原生 PG 不支持的 round(double,integer) 调用仍报 PG 绑定错误。Describe 与 Portal 复用上述结果类型。

DISTINCT 的 NULL 去重及字段身份复用现有 Aggregate；UNION DISTINCT 先按 UNION ALL 的共同类型对齐，再去重。均保持原始来源类型。DISTINCT ON 与 INTERSECT/EXCEPT 尚不支持。具体测试及当前验证状态以[交付记录](../work-items/architecture-evolution.md#operator-completion)为准。

## STDDEV_SAMP 与 COUNT DISTINCT

STDDEV_SAMP 采用 DuckDB v1.4.3 的 DOUBLE 输入/输出和 Welford 状态，忽略 NULL，非 NULL 计数少于 2 返回 NULL。非有限最终标准差报 out-of-range；这与 Spark 对部分 NaN 输入返回 NaN 的策略不同，不能据此声称全部 Spark 数值行为一致。当前不提供跨 Task 中心矩状态合并，必须先将完整组送入同一 Task。原始 TPC-DS 仍严格比较，不放宽浮点判定。

COUNT DISTINCT 忽略 NULL，空输入返回 BIGINT 0，按原参数类型去重（包括高精度 DECIMAL），不先转 DOUBLE。多个不同去重参数与普通 COUNT/AVG 使用独立状态但相同完整组域。仅单参数 COUNT DISTINCT；行值去重、SUM DISTINCT、STDDEV DISTINCT、聚合 FILTER/ORDER BY 不在当前范围。完整组方案是正确性实现，不代表已经完成 Spark 的多阶段 distinct 性能机制。见[对应验证](../work-items/architecture-evolution.md#complete-aggregates)。

## DECIMAL AVG 原生计算与无谓词内连接

DECIMAL AVG 已改用 DuckDB v1.4.3 原生聚合，保留原 DECIMAL 参数。其整数累计值以 `sum_unscaled / (count * scale)` 最终换算，与先把 DECIMAL SUM 转 DOUBLE 再除 COUNT 可能相差一个浮点末位。Q28 暴露此差异；修复不放宽原始 case 的 typed_double_exact 比较。public AVG 类型仍是可空 DOUBLE，与 Spark Decimal AVG 的 DECIMAL(p+4,s+4) 规则不同；非 DECIMAL AVG 沿用既有 SUM/COUNT 展开。

NestedLoopJoin 无谓词时对两侧完整行袋取乘积；NULL 值照常参与，空关系使结果为空。带谓词时只有 TRUE 行对保留，FALSE/UNKNOWN 排除，不添加外连接的 NULL 补齐。显示名称不能替代左右来源身份；嵌套排序/LIMIT 先于连接的语义保持。外连接、semi/anti/mark 和子查询基数约束不由这一步自动开放。

## 外连接、Anti 与 DATE 按天运算

LEFT/RIGHT/FULL 的 ON 不接受 UNKNOWN 作为匹配；确认无匹配后补相应侧 NULL，再应用 WHERE。重复匹配按行袋保留；右侧原为 NOT NULL 的字段和常量子槽，在 LEFT 输出中也必须允许 NULL。Anti 返回无匹配的保留侧行，保留其重复，不输出任意匹配右行，也不等同 NULL-aware NOT IN。PG 已规划的 Anti 可接入，但表达式/关联子查询仍拒绝。

DATE+INTEGER、INTEGER+DATE 与 DATE-INTEGER 表示按天移动，任一参数 NULL 则 NULL，输出 DATE；现有 Add/Subtract 在 v5 中接纳这些类型。按原生后端报告计算越界；尚未承诺所有历史历法/极端日期与 Spark 完全相同。不支持 DATE-DATE、interval、timestamp 或通用日期函数。原始来源类型不变，不通过源 DATE 转字符串/整数规避转换。

SQL 常量 `ON NULL` 可被 PG 折成无来源 Result，当前明确拒绝，不能据底层带输入的 OuterJoin 已支持 NULL 谓词推导该 PG 形状已接通。后续需显式字面量/空关系表示及零输入 Task 语义，不能借用任意业务来源作为假依赖。见[证据](../work-items/architecture-evolution.md#outer-join-slice)。

## INTERSECT / EXCEPT

集合比较与普通 SQL 等值 Join 不同：NULL 与 NULL 在同一列上相等，所有列共同确定一行，按位置对齐公共类型。DISTINCT 每种行最多一次；INTERSECT ALL 保留 min(左次数,右次数)，EXCEPT ALL 保留 max(左次数-右次数,0)，不能按文件路径去重输入。共同 DECIMAL 超过精度 38 仍拒绝，源类型不改。输出 nullable 采用两侧 OR 的保守描述；集合自身没有顺序，分支和外层 LIMIT 各自保留。当前双 Gather 单任务保证正确性，未实现分区集合策略/相关 AQE，浮点极值/NaN 全面兼容未验证。

## 整分区聚合窗口

v7 初版为无窗口 ORDER BY 的完整 frame：SUM/COUNT/COUNT(*)/MIN/MAX；v8/v10 已追加 AVG/STDDEV 与明确累计 frame，见下文。结果逐输入行追加，NULL 分区键归同组；全 NULL 组的 SUM/MIN/MAX 为 NULL，COUNT(expr)=0、COUNT(*) 为组行数，空输入仍零行。SUM 沿原数值类型规则，不把 DECIMAL 来源改为 DOUBLE；COUNT 为非空 BIGINT，MIN/MAX 保留参数类型。默认无排序 RANGE 包含整组 peers；ROWS UNBOUNDED PRECEDING 到 CURRENT ROW 是逐行 frame，v10 单独表达，不能当作完整分区。显式完整 ROWS 可接入；EXCLUDE、FILTER、DISTINCT、偏移滑动窗口仍拒绝。当前双层聚合后的窗口与比值采用既有 DOUBLE 除法，不承诺全面 PG/Spark 数值一致。

## 整分区 AVG / ABS 后续增量

v8 窗口 AVG 支持 INTEGER/BIGINT/DOUBLE/DECIMAL，忽略 NULL，完整组内重复值按次数累计，全 NULL 组返回 NULL；空输入没有窗口行。统一输出可空 DOUBLE，与 Spark DECIMAL AVG 的返回 DECIMAL 规则不同。DECIMAL 直接交给原生 Average，避免先转 DOUBLE 或按最终均值合并。无排序/完整 frame 限制不变，STDDEV/FILTER/DISTINCT 窗口仍拒绝。

ABS 只接数值，保留类型、精度/scale 和 NULL；整数最小值绝对值溢出报错，不采用 Spark 某些非 ANSI 回绕。DOUBLE/DECIMAL 极值和跨平台数值全面兼容尚未验证；本批原始 case 的严格浮点比较不放宽。

## RANK

RANK 按完整排序元组判断 peers，重复行仍逐行保留，相等元组同名次且后续跳号（例如 1/1/3），不是 DENSE_RANK。分区键 NULL 归同组，排序键 NULL 的 peer/方向由每键 NULLS FIRST/LAST 决定；无排序键时都是 1，空输入无结果行。输出沿 PG 为非空 BIGINT，与 Spark 常见 Integer 排名类型存在差异。v11 追加 DENSE_RANK/ROW_NUMBER；排名偏移/EXCLUDE 和同 spec 混合聚合等仍拒绝；不由排名推断任意聚合 frame 已支持。

本批累积窗口更新：LocalPlan v10 追加 WindowRows/WindowRange（UNBOUNDED PRECEDING 到 CURRENT ROW），支持已有 SUM/COUNT/MIN/MAX/AVG 与 STDDEV_SAMP；完整分区聚合可携带排序，偏移/GROUPS/EXCLUDE 仍拒绝。保留类型、NULL、字段身份，沿既有 Gather/原生 DuckDB 窗口执行；详见[标准设计](../reference/sql-semantics.md#cumulative-window)。

排名补齐：LocalPlan v11 追加 DENSE_RANK/ROW_NUMBER 原生节点，独立非空 BIGINT 字段；同一窗口的多个排名结果依次保留字段，完成后过滤。混合排名/聚合的同一 spec、NTILE/PERCENT_RANK、偏移/GROUPS/EXCLUDE 仍拒绝；排序 ties 的 ROW_NUMBER 不承诺稳定编号。分组集与标量子查询的公共契约方案为待讨论，尚未实现。

## TPC-DS Q58 的 DECIMAL 比较边界

旧 comparison_expression 为 DECIMAL(38,2) 与 DECIMAL(38,3) 计算了非法 DECIMAL(39,3)，导致 Q58 编译拒绝。现与固定 DuckDB v1.4.3 bind_comparison_expression.cpp::TryBindComparison 一致：精度封顶38、scale取最大，显式 CAST 到共同类型后比较。来源列与 SUM 的精度/scale不变；超出共同整数位容量的实际极值仍报错，不能由这一修复宣称任意38位混合scale比较均无溢出。NULL继续传播，浮点比较标准不改。原始Q58开发正确，非空同类型fixture一行金额/比例均100；NULL、精确阈值及溢出专项通过。

## v16 文本函数

UPPER 与既有 LOWER 在 PG C locale 下只转换 ASCII，不能直接用 DuckDB Unicode upper/lower 替代；非 C locale 仍拒绝。LENGTH/CHAR_LENGTH 数 Unicode 字符，OCTET_LENGTH 数 UTF-8 字节，STRPOS 返回从 1 开始的字符位置、未找到为 0；公开结果沿 PG 为 INTEGER，DuckDB BIGINT 结果须检查转换。REVERSE 以字符而非字形簇处理，组合音标不作重排修复。默认 BTRIM/LTRIM/RTRIM 只删除普通空格，显式字符集合按字符删除，不采用 DuckDB 默认 Unicode ZS 集合。

LEFT/RIGHT 的负数参数沿 PG/DuckDB 去掉另一端相应字符，和 Spark 非正参数为空串的行为不同；这不是通用 Spark 字符串语义一致性声明。REPLACE 空搜索串不插入文本。仅接 VARCHAR 与整数截取参数，不开放 bytea、定长字符隐式泛化或任意类型转文本。NULL/空字符串/Unicode/重复行与算子组合有本批专项；超长字符串 INTEGER 范围错误的实际大内存压力未验证。

## v17 DISTINCT 聚合

SUM/AVG/MIN/MAX DISTINCT 接单个现有类型表达式，NULL 不作为非空值累计；全 NULL/空输入的全局 SUM/AVG/MIN/MAX 为 NULL，COUNT DISTINCT 为 0。分组输入没有行时不凭空生成组；GroupingSets 使用其既有空集规则。不同 DISTINCT 参数域彼此独立，普通 SUM/COUNT 仍保留重复。类型沿既有聚合规则，AVG 输出 DOUBLE；浮点累加顺序不保证跨实现逐位相同。STDDEV_SAMP DISTINCT、COUNT 多参数、FILTER/ORDER BY 及 DISTINCT 窗口仍未开放。

## 聚合 FILTER 增量

现有单参数 SUM/COUNT/MIN/MAX/AVG/STDDEV_SAMP 与 COUNT(*) 支持 FILTER；DISTINCT 沿 v17 的函数范围。条件为 false 或 NULL 的行不贡献值，也不计算该聚合的参数；但该行仍属于原分组。过滤后空组 COUNT 为0、其他聚合为NULL。不同聚合条件互不影响，COUNT(*) 不依赖任意来源列的 NULL。窗口 FILTER、ORDER BY 聚合及 STDDEV_SAMP DISTINCT 仍拒绝。用 typed CASE 降低，所有可接受表达式仍属于既有确定性白名单。

## v18 混合窗口

同一 spec 的已有排名与聚合可混合；RANK/DENSE_RANK 仍按排序元组判断 peers，ROW_NUMBER 为非空 BIGINT。同一个 ROWS spec 的 ROW_NUMBER、COUNT(*) 累计与 SUM 等须观察同一并列行次序；该次序本身不保证按来源行固定。RANGE 会包括整个 peer 组，完整分区聚合仍逐行输出同一分区结果。NULL 分区、NULL排序、空输入、全NULL值沿各既有算子语义。v11 对混合spec拒绝的记录仅为历史限制；偏移/GROUPS/EXCLUDE、窗口FILTER/DISTINCT及其他排名仍拒绝。

## v19 ROWS 移动帧

ROWS 按行位置裁到分区，与RANGE peer组不同；空帧COUNT为0，SUM/AVG/MIN/MAX/STDDEV_SAMP为NULL。当前行/0偏移、前后偏移及无界端点可组合，排名与聚合混用时排名不受聚合帧裁剪。非负BIGINT常量与外部整数参数受支持，NULL为22004、负数为22013；协议另拒绝越界/不用的偏移与非法端点。本批保留PG允许的同类逆向空帧和BIGINT偏移，与Spark Integer ROWS及更严格常量帧检查有差异。

正FOLLOWING start 使用任务内行数归一，修复固定DuckDB极大偏移溢出回分区开头的差异；该分支输入行数超过INT64_MAX/2时明确失败，不返回未经证明结果。极大PRECEDING与FOLLOWING成功不表示已实际验证极大数据量。动态逐行偏移、RANGE值偏移、GROUPS/EXCLUDE、窗口FILTER/DISTINCT及纯排名的偏移帧仍不在本批范围。

## v20 数值标量

FLOOR/CEIL/CEILING/TRUNC/SIGN保留PG已选择的DOUBLE或DECIMAL重载；直接C++整数表达式的无scale整值变换保持整数值/类型，避免大整数先转DOUBLE。DECIMAL FLOOR/CEIL/SIGN为(p,0)，TRUNC为(p,min(s,max(scale,0)))，单参数scale=0、字面NULL scale返回NULL并保留源scale。DECIMAL宽度沿输入p，与Spark Ceil/Floor收缩为p-s+1及非DECIMAL输出Long的规则不同。SIGN DOUBLE的NaN返回0，±Infinity返回±1，沿PG dsign；固定DECIMAL仍不接NaN/Infinity。

MOD/%仅接整数/DECIMAL，NULL严格传播；分母0报错而不是DuckDB NULL，整数%-1含最小值为0。远端错误仍沿现有XX000消息通道，未宣称与PG22012完全一致；常量折叠错误由PG本身处理。DECIMAL计算类型保留最大scale、宽度封顶38，有检查CAST可因极端共同类型而溢出，不能宣称任意精度NUMERIC一致。原始TPC-DS严格比较标准不变。动态DECIMAL TRUNC scale、DOUBLE双参数TRUNC、DOUBLE MOD和其他数学函数未开放。

## v21 SMALLINT

来源SMALLINT保持有符号16位范围，PG OID21，Parquet逻辑16位。与INTEGER/BIGINT混合分别提升至32/64位，SmallInt转无约束NUMERIC采用固定DECIMAL(5,0)；同SmallInt算术和ABS最小值按有检查溢出报错，不回绕。SUM沿既有DECIMAL(38,0)，AVG沿DOUBLE，与Spark SUM Short通常Long及PG SUM(int2)为int8的返回类型不同。整数间精确扩大转换不丢值，缩窄超界必须报错并防部分交付；这不证明所有浮点小数CAST舍入都与PG/Spark一致。

MOD(SMALLINT_MIN,-1)仍应0，与固定DuckDB原始异常不同；SIGN/FLOOR/CEIL/TRUNC等复用已开放白名单，PG自身选择的DOUBLE/NUMERIC重载继续尊重。Iceberg没有对应16位来源，不作为Iceberg int的别名；其他新类型不自动开放。

## v22 REAL/FLOAT32

来源保持IEEE binary32、PG OID700，FLOAT转DOUBLE精确扩大。公共Float与整数提升Float，与Decimal/Double提升Double；PG已绑定转换优先保留。除法沿既有DOUBLE，SUM/AVG为DOUBLE（PG SUM(real)返回real），MIN/MAX保持Float。既定原生DuckDB算术下Float溢出得到Infinity，与PG float4溢出错误不同；缩窄CAST越界仍报错。未据此声称所有CAST舍入与Spark/PG一致。

负零、最小次正规数、最大有限数和普通小数通过来源及二进制参数/结果验证；NaN按isnan验证，不承诺payload。分组/DISTINCT的零代表值没有符号选择保证，测试明确规范化零后比较；不修改TPC-DS比较标准。PG函数可能选择Double/NUMERIC重载，ROUND保留既有ties-even；本批未开放Float MOD及双参数TRUNC。Iceberg Float写入明确拒绝，其他格式及内部事务写入另验。

## v23 统计聚合

VAR_SAMP/VAR_POP/STDDEV_POP与STDDEV_SAMP均将数值输入原生CAST DOUBLE，结果DOUBLE；VARIANCE/STDDEV为样本别名。PG整数/NUMERIC对应函数返回NUMERIC，而本引擎沿既有STDDEV_SAMP/Spark DOUBLE契约。空输入/全NULL为NULL，单个非NULL样本统计NULL、总体统计0；忽略NULL和重复袋语义不变，DISTINCT按完整组单参数域处理。大整数/DECIMAL转换DOUBLE会丢精度，不把PG精确NUMERIC统计作为已实现能力。

沿固定DuckDB统计规则：多行NaN/Infinity或最终统计非有限通常报out of range，样本单行返回NULL、总体单行返回0（即使单值非有限）；不同于Spark CentralMomentAgg的NaN传播，不支持Spark legacy单行NaN开关。窗口/顺序可引入浮点误差；本批专项独立参照使用rel_tol=1e-9、abs_tol=1e-12，原始TPC-DS标准未改变。FILTER排除的错误参数不求值，未排除错误须在交付前失败。尚未承诺全部极值/消减误差界或跨线程浮点逐位一致。

## v25 DATE 字段提取

PG EXTRACT 的九个整数DATE字段转自有date_extract，返回INTEGER/OID23，而PG原函数返回NUMERIC；对照Spark GetDateField整数类型，Describe在规划前已固定。week/isoyear为ISO，dow周日0、isodow周一1；Spark dayofweek周日1是不同接口。year/isoyear保留PG无公元0年语义，原生天文年≤0减1，不能按同名函数声称完整Spark年编号一致。

字段及日期任一NULL返回NULL；非有限DATE明确失败，源类型与原始SQL比较标准不变。DuckDB原生date_part对infinity可NULL，本引擎不静默采用。字段仅固定字面及NULL，动态字段/epoch/亚秒/时间戳/interval未开放，DATE_PART(text,date)仅对pg_catalog精确重载映射到同一九字段提取，再返回DOUBLE/OID701；原始权限由Portal ABI2保留，避免经过TIMESTAMP。它仍沿用此处PG日期字段约定，不承诺Spark所有date_part字段。普通用户函数与通用日期CAST门禁不变。

LocalPlan v26 NULL安全比较沿Spark EqualNullSafe/PG DISTINCT的NULL真值表；IS DISTINCT FROM是其取反，均返回非NULL BOOLEAN。非NULL比较沿既有数值公共域、文本/日期/浮点规则，不单独扩大类型或改变NaN语义。SQL行值/用户等号未开放；NULL安全Join同型直接列键现可沿既有Hash/Broadcast，Hash保留NULL，任务内NOT DISTINCT比较；不混同普通等值Join的NULL排除。CAST/计算键仍原fallback边界。

布尔IS [NOT] TRUE/FALSE/UNKNOWN均返回非NULL BOOLEAN；输入NULL时依次为false/true/false/true/true/false。沿Spark AstBuilder转换及PG输入BOOLEAN要求，不把UNKNOWN当任意类型IS NULL别名；原生布尔等号仅用于实现，不增加用户函数授权要求。

LocalPlan v27 LPAD/RPAD只支持文本，按Unicode码点而非字节或grapheme计长，缺省空格；任一参数NULL返回NULL，非正长度为空，空填充仅截断原串，适配DuckDB空填充补足时报错的差异。长度为有检查INTEGER。非空填充目标>268435454沿PG UTF8最坏分配界失败，区别于Spark实际结果字节数上界；未验证巨量成功分配或二进制重载。

LocalPlan v28 NULLIF返回自有转换后的第一参数类型，结果可NULL；比较沿既有公共数值域，不反向扩大结果类型。保留到执行的节点左右参数均先求值，右NULL保留左值；PG clauses.c常量NULL参数可先将整个表达式折叠为第一参数，含字面NULL首参消去右侧行相关表达式。执行节点沿PG EEOP_NULLIF，区别于Spark可能按NULL条件短路的表达式改写，不宣称通用With已迁移。原始等号权限、C排序规则保持。内部向量函数不作为一般用户UDF开放。

LocalPlan v29 GREATEST/LEAST忽略NULL，只有全NULL才NULL；结果nullable为参数AND，与Spark/PG一致。公共类型沿既有numeric widening/DECIMAL<=38和同型文本/布尔/日期规则；精确域超宽报错，不退DOUBLE。PG单参数形式保留，区别于Spark最少2参数。C排序规则、既有浮点NaN排序保持，不保证负零/NaN payload代表值；不是关系聚合MIN/MAX。

LocalPlan v30 CONCAT_WS文本域沿Spark：分隔符NULL才NULL、其余NULL跳过、空串保留并参与分隔，结果nullable仅取分隔符。单参数兼容重载由新managed PG frontend bootstrap注册，复用PG固定text_concat_ws内部实现；DuckDB任务内追加typed NULL内容参数。旧部署仍缺少该签名，需新frontend目录。UNKNOWN字面安全转TEXT，不开放数组/任意值转文本；NULL分隔符下已要求求值的错误内容仍须零行失败。

计算Join键投影只移动既有安全门禁允许的整个谓词中的单侧表达式，原字段/最终结果Schema不变。可失败CAST/算术/残余不提前；PG已有输入Project中的窄化CAST保留原边界，其直接属性仍可走Hash。该边界保留当前错误语义，不宣称Spark所有计算键与异常顺序完全兼容；外连接键移动未扩展。

PG重复结果标签：Portal与Statement Describe保留原SQL标签，允许重名；计算/文件Schema仍用唯一内部名称和字段ID。内部名称去重不改变PG歧义引用检查。独立BoundPlan无显示标签载荷，消费该wire只能看到内部名，不能据此声称所有C++结果界面已保留同名显示。见标准设计duplicate-result-labels。

多参数COUNT v31：任意参数NULL不计数，DISTINCT只对全部非NULL的完整参数元组去重，结果BIGINT NOT NULL，空输入零；与PG单ROW参数语义不同，后者仍拒绝。输入类型不统一成文本或同一数值类型，任务内native row保留每参数自有类型。FLOAT NaN/文本C排序等仍沿既有域。多参数FILTER在PG规划前降低typed CASE，以防DISTINCT提前Project参数。仅fresh兼容revision2 frontend新增多参数签名，单参数/星号仍原签名；PG Executor拒绝该兼容聚合。

窗口多参数COUNT v32复用v31全参数非NULL计数；保留窗口输入行，空帧零、空输入无行。窗口DISTINCT/FILTER仍拒绝，与固定Spark CheckAnalysis/Analyzer的拒绝方向一致；分组聚合的多参数DISTINCT/FILTER不受此窗口限制。v31旧窗口向量门禁不变。

普通多参数COUNT的零/单键partial/merge复用全参数非NULL CASE谓词、既有计数状态SUM与空输入零归一化；只物化整CASE以保留NULL前参数短路和FILTER保护。DISTINCT保持完整组，窗口仍原Gather路径，参数数据类型和公开BIGINT结果不变。多键partial/Expand去重未因此开放。

多键普通分组partial/merge保留每键自有类型及NULL，按全部键再次分组，不能把仅首键Hash误认为只按首键聚合；零/单键布局、Count空输入归一化保持。浮点分布归约沿已有语义，相关原始TPC-DS仍用原严格比较，不放宽数值容差。DISTINCT/原生AVG/统计或GroupingSets仍完整组。

纯分组/整行DISTINCT预去重只移除相同完整键元组的重复，NULL同组，空输入零行、常量有输入一行；两层无聚合状态。REAL比较与去重保持binary32类型，客户端短文本表示不能作为不同值；本批专项精确解析typed值，无容差修改。聚合DISTINCT及集合操作本体保持原路径。

### v33协方差

COVAR_SAMP/COVAR_POP显式两个DOUBLE参数，nullable DOUBLE返回，仅统计均非NULL的参数对；零对NULL，一对有限值sample NULL/population0，符合固定Spark默认契约。执行用DuckDB1.4.3原生状态，专项NaN/正负Infinity多行输入均NaN；Spark legacy单行统计NaN开关与所有浮点更新/merge顺序尚未迁移，不承诺位级一致。专项比较rel_tol=1e-9、abs_tol=1e-12不适用于原始TPC-DS比较器。协方差完整组/窗口执行，统计多字段分布merge、CORR及回归函数未开放。

### v34 CORR

两个DOUBLE参数及nullable DOUBLE结果，任一参数NULL排除该对。PG契约零对、单对和零方差返回NULL；固定DuckDB1.4.3对单对/零方差返回NaN，Worker对Correlation结果列单独规范NaN→typed NULL，保留兄弟聚合/排名的有效位与行序。NaN/正负Infinity多行输入触发原生统计状态范围错误，零交付；Spark legacy单值NaN及ANSI零除配置未迁移。有限正负线性数据独立验证±1；专项rel_tol=1e-9/abs_tol=1e-12不改变原始TPC-DS比较。多字段统计partial/merge、回归族仍待补。


## 查询内共享CTE的确定性与求值边界

默认多引用只在不可变表达式下安全内联；显式MATERIALIZED只接不可变、无副作用、非递归SELECT。PG的一般STABLE/volatile物化语义、Spark的所有查询内确定性表达式以及通用UDF并未因此开放。物化根发布完整关系，外层过滤不能消去根内必须求值的错误；未引用定义不进入执行图。CTE输出在PG归一化后刷新OID/typmod/collation，缓存Describe不继续暴露归一化前AVG/除法的NUMERIC类型。实际边界证据见[共享CTE SQL记录](../work-items/architecture-evolution.md#cte-materialized-sql)；源Schema/精确比较标准不变，无来源Result/literal关系仍是独立缺口。


## 有类型的空关系（v35）

PG恒假无来源Result已转换为Schema保留的零行叶；来源关系被裁剪时不伪造物理扫描。COUNT/SUM全局空初值与GROUP BY无组、ROLLUP总计分别保留。仅证明为空的Result属性不求值，保留OID/typmod；一般非空Result/VALUES仍未实现。NULL IN空集为false、NULL NOT IN空集为true，包括PG将比较折叠成NULL并加Material的形状。原函数/表权限准入保留，空结果不是撤权绕过。完整界限见[标准设计](../reference/sql-semantics.md#empty-relation-v35)。


## 文本REPEAT的大小边界（v36）

PG17.4 text/INTEGER、固定Spark4.0.1 UTF8String.repeat及DuckDB1.4.3文本repeat均按字节重复，非正次数为空串、NULL严格传播。cspark保留PG的有检查INTEGER次数和实际结果字节数≤1073741819（MaxAllocSize减4字节varlena头），超过时明确失败，不截断或返回NULL。Spark的数组分配上限和DuckDB的独立字符串上限并不相同；未验证近1GiB的实际分配，只验证超界在分配前拒绝。空文本配INT_MAX次数与NULL配大次数已验证不产生大结果。ARRAY/BINARY及BIGINT SQL重载未开放。


## REGR_COUNT的输入类型与关联空值

PG17.4固定签名为DOUBLE,DOUBLE→BIGINT（初值0）；Spark4.0.1 RegrCount接受NumericType并替换为两参数Count。cspark保留PG对参数的DOUBLE绑定，包含已有数值CAST，因此不能宣称大整数/DECIMAL DISTINCT域与Spark泛型输入完全一致；不修改来源Schema。计数忽略任一参数为NULL的行，空组/空帧/关联无匹配返回0。

真实专项初跑 `runs/pg-resident-3ulgii29` 复现DuckDB1.4.3关联标量REGR_COUNT在未匹配项返回NULL，而cspark为0；PG的agginitval=0及Spark Count替换支持cspark结果。仅该专题oracle替换成独立COUNT(CASE WHEN b.id IS NOT NULL AND b.amount IS NOT NULL THEN 1 END)，最终 `runs/pg-resident-supaxoo0/regr-count-acceptance.json` 再验证通过。原始TPC-DS SQL、来源类型与精确比较器未改，不将首次参考引擎差异记作cspark结果错误或删去初跑证据。


## REGR_AVGX/REGR_AVGY的成对域（v37）

普通有效域为两列均非NULL，AVGX平均第二参数、AVGY平均第一参数，空域NULL；PG绑定的DOUBLE保留。Spark4.0.1 RuntimeReplaceable将它们改为单个guarded Average，ReplaceExpressions会替换聚合函数；cspark的DISTINCT沿PG原始双参数对去重，不能以此声称逐项Spark DISTINCT语义一致。例如有效对(y,x)=(1,1),(2,1),(3,3)时，PG对域AVGX为5/3，单值AVG(DISTINCT x)为2。新Worker跨chunk专项明确验证对域，而不是用单列去重替代；普通/窗口用独立CASE AVG核对。统计计算沿现有DuckDB DOUBLE，非任意精度数值，未验证近极限浮点误差一致性。原始TPC-DS比较标准未修改。
