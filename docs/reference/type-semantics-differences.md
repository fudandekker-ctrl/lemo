# PG、lemo 与 DuckDB 的类型和数值语义差异

初次差异审计日期为 2026-10-26。本文记录历史差异、现行适配和仍待决定的迁移事项。总体服务职责仍以 [标准设计](../design/README.md) 为准，本文不建立另一套执行架构。

目标基准已确认：固定DuckDB 2.0.0执行器及已采用的类型和局部计算语义，公共契约稳定表达这些语义，PG准确接入，C++ master保留Spark方向的分布式规划和执行控制。权威职责见[标准设计](../design/README.md#type-computation-contract)，本页维护现有差异、迁移评估与未决问题，不另定义总体架构。下列历史实现不因目标确认自动改变；原始SQL、来源类型和既有比较标准保持，兼容变更逐项评审。

这些计算规则用于 lemo 接管的业务查询；经准入的本地 PG 会话/目录查询继续采用原生 PG 语义，业务零来源Empty不因此回退本地执行。

<a id="semantic-baseline-migration"></a>
升级差异与适配见[2.0.0 源码审计](../work-items/duckdb-2-upgrade-audit.md)。下列 1.4.3 源码审计和历史行为仍按原版本解释，不因依赖升级自动成为新版缺陷结论。

## 语义基准与迁移评估

原数值/文本差异审计基线为`2b6053b`，不据此冻结当前类型数量。类型接入现已推进至`3ca934e`，19种类型的映射、兼容边界及暂缓决策见[类型详细设计](../design/types.md)；数值/文本条目未因此宣称完成迁移。`scripts/bootstrap_duckdb.py`固定2.0.0及平台制品校验值，`scripts/bootstrap_pg.py`固定17.4；Spark机制对照版本仍为4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`。本页原差异审计以源码/设计核对为主；后续类型切片已有各自原生往返及相关引擎验证，证据见能力矩阵，不能将原审计表述当作这些切片从未验证。以下未落实的“迁移评估”仍是候选动作，不是新的运行行为。

当前源码坐标：`modules/foundation/common/include/lemo/common/{schema,expression}.hpp`、`modules/foundation/common/src/expression.cpp`、`modules/frontend/postgres/src/pg/plan_adapter.c`、`modules/cluster/worker/src/fragment_execution.cpp`、`modules/catalog/metastore/src/{catalog.cpp,iceberg/provider.cpp}`、`modules/engine/executor/src/output_writer.cpp`及`modules/cluster/membership/src/registry.cpp`。本地固定DuckDB头文件`src/include/duckdb/common/types.hpp`提供参数化/嵌套类型构造，`function/udf_function.hpp`与`function/aggregate_function.hpp`提供原生函数/进程内聚合回调；这些接口只证明原生扩展入口存在，不证明公共编码、跨Task状态或PG接入已实现。

| 领域 | 当前实现/已登记差异 | 迁移评估及需决定事项 |
|---|---|---|
| 基础映射 | [公共表类型](../design/types.md#当前实现与公共-schema)包含 19 种标量。扫描时的[五种整数的无损拓宽](../../modules/foundation/common/src/schema.cpp)与表格式的存储映射分开处理。[Iceberg Schema 读取](../../modules/catalog/metastore/src/iceberg/provider.cpp)识别 13 种存储类型，再按[受管字段注释](../../modules/catalog/model/include/lemo/catalog/managed_types.hpp)恢复逻辑类型，未知的保留注释或与存储类型不符的标记会被拒绝。 | 存储类型识别不保证每种格式的读写、PG 参数和结果都可用，应按入口核对值域和转换。 |
| `/`、AVG、SUM | 新SQL整数/Decimal除法及AVG结果DOUBLE；整数SUM使用Decimal(38,0)；旧算术助手保留历史推导 | `/`与AVG采用原生结果；整数SUM按下述公开 checked CAST 保留有界兼容例外；旧助手及旧保存计划保持可识别的既有含义 |
| Decimal/NUMERIC | 上限38；无约束NUMERIC参数有限制；比较可封顶共同宽度并检查CAST，UNION要求精确共同表示 | 与固定原生推导逐入口核对，不将PG无约束NUMERIC冒充有界Decimal；哪些限制解除需真实参数/精度/Describe证据 |
| PG折叠/CAST | 常量可能先按PG规则折叠或报错；数值CAST和ROUND存在签名相关行为 | 对常量/列/参数建立差分矩阵，选择折叠前规范化或受限准入；ROUND的PG兼容行为迁移须决定，不能只替换Worker函数 |
| 文本 | text映射Varchar，C collation；LOWER/UPPER 采用 DuckDB Unicode 大小写转换，PG 前端要求 C 字符分类，LIKE默认转义、SUBSTRING边界和分配上限有显式补偿 | 逐项与固定DuckDB调用的默认/显式选项核对，决定保留的兼容例外；Unicode、collation、长度和错误变化单列，不把全部补偿一次删除 |
| NULL/空 | 类型化NULL、独立有效位；空串与NULL分开；有Schema的零行Empty；函数/聚合各有NULL策略 | 明确NULL/空串/空关系/未来空集合矩阵，覆盖三值逻辑、空输入与全NULL、外连接、集合及受保护分支 |
| 分布式键 | Shuffle使用DuckDB VectorOperations::Hash；注册核对版本/Hash标识；当前已有组合键分发；字段属性传播仍受证明范围限制 | 审计比较/分组/去重/排序与Hash等价域，含NaN、Infinity、正负零、Decimal和NULL；多键/表达式及新类型逐项证明，不把同版本当完整证明 |
| 聚合与浮点 | 部分SUM/COUNT可合并；统计函数多采用完整组；不同AVG路径及合并次序存在边界 | 逐函数固定状态/合并/空输入和误差条件；是否要求浮点逐位可重复待决定，原精确验收不自动改为容差 |
| 方言/UDF | PG 入口按函数白名单准入，已开放[受控 SQL 表达式函数内联](sql-foundations.md#sql-expression-udf)；通用原生注册及 UDAF 状态协议尚未开放 | 内置→安全SQL UDF→静态原生标量→UDAF，按[路线图](../development/roadmap.md#type-semantics-stages)推进；定义权威、替换/撤权、实现摘要和重放先闭环 |

每个未来切片需给出固定DuckDB源码入口或oracle、当前lemo复现、采用规则/保留例外、影响入口、适配位置、版本迁移及验收用例。支持范围统一见[能力矩阵](../development/capabilities.md)。兼容迁移不能静默改变旧保存计划或既有验收标准。

## 1. 结果类型与数值行为

| 范围 | PG 17.4 | DuckDB 1.4.3 | 当前 lemo / 采用方向 |
|---|---|---|---|
| AVG(BIGINT/DECIMAL) | NUMERIC | DOUBLE | 默认由原生 Binder 定型为 DOUBLE，使用原生 AVG；已退役历史路径曾采用 SUM/COUNT 降低 |
| DECIMAL 除法 | NUMERIC，结果小数位由运行数值/规则决定 | DOUBLE | 已接入 DOUBLE 全链路 |
| 整数 `/` | 整数截断，例如 1/2=0，-3/2=-1 | DOUBLE，例如 1/2=0.5 | 已在 PG 优化前归一化为 DOUBLE 运算，使用公共结果类型 |
| 除以零 | 报错 | 浮点除法可返回 Infinity；0/0 为 NaN | 非恒定表达式已验证 Infinity；公共 DOUBLE 及协议保留非有限值。PG 常量折叠仍可能先报错，见下述限制 |
| SUM(INTEGER) | BIGINT | HUGEINT | 既有 lemo 公共边界保留 DECIMAL(38,0)：原生分析及计算仍为 HUGEINT，仅当最终公开 target 包含整数 SUM 且 Analyzer 实际 kernel 类型为 HUGEINT 时，才加显式 checked CAST，超 38 位报错；其他 HUGEINT 不映为公共类型 |
| SUM(BIGINT/DECIMAL) | NUMERIC | 整数通常 HUGEINT，DECIMAL 为 DECIMAL(38,s) | 整数 SUM 按上述公开 checked CAST 承接；DECIMAL SUM 保持 DuckDB DECIMAL(38,s)。存在溢出上限，不宣称支持 PG 无约束 NUMERIC |
| DECIMAL 加减乘 | NUMERIC 表示不固定精度的中间结果 | 按输入类型推导有界 DECIMAL；存在 18/38 位边界 | 默认及兼容描述构造器均调用固定 DuckDB Binder 定型；旧声明与内核不符时在 Worker 绑定拒绝 |
| CASE / CAST | 按 PG 类型提升、隐式转换规则绑定 | 有自身公共类型与舍入/错误规则 | [CASE 与 COALESCE](catalyst-expressions.md#conditional-result-binding) 按原生共同类型对齐结果，必要时插入[显式 Cast](catalyst-expressions.md#bound-cast-admission)；来源 Schema 不变，PG I/O CAST 与公共域仍按能力矩阵准入 |

本次实测例子（使用固定安装，不来自记忆）：

- AVG(1,2,2)：PG 返回 NUMERIC `1.6666666666666667`；DuckDB 返回 DOUBLE `1.6666666666666667`。显示相同不表示类型和精度相同。
- DECIMAL(18,2) 的 1/3：PG 返回 NUMERIC `0.33333333333333333333`；DuckDB 返回 DOUBLE `0.3333333333333333`。
- DuckDB DECIMAL(18,2)+DECIMAL(18,2) 的结果为 DECIMAL(18,2)，乘法为 DECIMAL(18,4)。旧 `add_expression` / `multiply_expression` 会根据自己的扩宽规则推导其他精度。
- DuckDB DECIMAL 的 1/0、0/0 分别返回 DOUBLE Infinity、NaN。
- 固定 2.0.0 的共同类型接口将 FLOAT 与 DECIMAL 合并为 FLOAT；已删除历史助手强制提升到 DOUBLE 的规则。PG 原绑定已给出的显式 CAST 继续保留。

## 2. 结果 Schema 映射——已沿 converter 设计补齐

PG 缓存的 Query targetList 决定 Statement Describe，公共 Schema 映射决定 Portal Describe 和返回。两者必须在缓存描述冻结前用同一 converter 推导收敛；缺少独立 Describe 回调不等于需要更换框架。

现在分析 hook 在 PG 冻结缓存描述前导出纯 C 表达式，调用与公共图适配相同的 C++ 类型推导；通过合法 PG coercion 节点映射 OID 和 NUMERIC typmod，同时更新 sort/group 元数据。需要改变参数类型的运算符/聚合/转换在 PG 内重新解析，保持函数签名有效；移除原来只改顶层 SUM Aggref OID 的特判。converter 的输出签名随既有 externalBindings 缓存，并在公共图的最终投影中恢复。这样 PG 把常量折叠成更窄的数值后，也不能改变原已声明的结果精度；Portal 从该公共 Schema 映射相同类型及 typmod。内部缓存描述更新为 LEMO_ORDER 2（排序要求及 RESULT 签名），不改变 PG core 结构。

未修改 PG core 补丁或 Portal ABI，未改变 master/worker 的状态所有权、调度、发布和恢复框架。类型推导只读取固定来源 Schema，不提交计算。原始 SQL 文件和来源类型不改写；converter 的表达式归一化是内部计划适配。

语句 Describe、Portal Describe、文本与 DOUBLE 二进制结果有定向验证；缓存 Describe 之前的推导与真实执行复用同一规则。schema 对比包括 OID、DECIMAL typmod 和结果列名，两个 Describe 都不得调度任务。

## 3. AVG 的分布式状态

默认路径使用固定 DuckDB 的原生 AVG；符合资格时复用其 EXPORT_STATE、combine_aggr 与 finalize，
其余使用完整域原生聚合。下述 SUM/COUNT 展开说明历史计划及一般正确性约束，不是新 Analyzer 的实现。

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

实现、原始 99 查询结果和最终测试见[交付记录](../work-items/expression-types.md)。源码位置：`common/expression.cpp`、`frontend/pg/plan_adapter.c`、`modules/frontend/postgres/tests/pg_graph_fixture.cpp`、`frontend/pg/runtime.c`、`master/planning/bound_aggregation.cpp`、`worker/fragment_execution.cpp`。


## 文本与舍入的前端边界

计算采用固定 DuckDB 2.0.0 的语义，前端适配如下。

| 范围 | 原生路径 |
|---|---|
| LOWER/UPPER | DuckDB Unicode 大小写转换 |
| SUBSTRING | DuckDB 起点/长度行为，包括负起点语义 |
| LIKE | 显式 escape/not_escape，保留 PG 默认反斜线转义和已准入 collation 边界 |
| CONCAT | 忽略 NULL，全 NULL 返回空串；仅开放已登记文本签名 |
| 显式 TEXT → DATE | 由 DuckDB CAST 解析日期，沿用其转换错误和 NULL 行为 |
| ROUND | PG FLOAT8 单参以 round_even 显式映射；其他计算/类型由 Binder 及 DuckDB round 决定 |
| REPEAT/LPAD/RPAD | 直接采用已准入的 DuckDB 内置函数 |

原始 SQL 仍须先通过 PG 解析和函数选择。原生 Binder 定型后不再以新的结果类型二次调用 PG 重选函数；
例如普通除法宽化后可由 DuckDB 执行 round(DOUBLE, INTEGER)，不能据 PG 没有该重载拒绝原先合法的表达式。
这不开放 PG 初次解析已拒绝的语法或任意未登记签名。

单参 `round_even` 的 builder 追加 INTEGER 0：固定 DuckDB 2.0.0 `RoundEvenFun::GetFunctions` 注册二参签名，`SetUnaryArgProperties` 是性质注记，不能当作单参重载依据。整数除法采用原生整数除法，非整数由 Binder 定型；公开类型与显式 CAST 边界保持既有合同。

既有源码依据还包括 PG 17.4 `int8.c::int8div`、`gram.y/pg_proc.dat` 的 text/int4 SUBSTRING，以及 DuckDB 2.0.0 `OperatorIntegerDivideFun`、原生 IN/Comparison 表达式与 `test_in.test/test_substring.test/concat.cpp`。保留实际名字、签名和参数映射，不扩大 bytea/regex/bit SUBSTRING 或任意函数准入；未重新审计或运行上游测试。

## 精度、统计与成对去重

DECIMAL AVG 使用 DuckDB 原生 Average，保留 DECIMAL 参数；非 DECIMAL 路径沿既有 SUM/COUNT 展开。Q28 暴露 `sum_unscaled/(count*scale)` 与先转 DOUBLE 再除 COUNT 的末位差异，不能放宽精确比较掩盖。PG NUMERIC、Spark DECIMAL AVG 与 lemo DOUBLE 结果也不能视为同一种精度。

STDDEV 等统计采用固定 DuckDB 2.0.0 的 DOUBLE 状态与错误规则；STDDEV_SAMP 的 NaN/Infinity 混合有限值输入返回 NaN（1.4.3 的相同场景曾报 out-of-range）。统计值保持完整组计算，尚无一般中心矩跨 Task 合并协议；浮点累加次序不承诺任意数据逐位一致。

PG 入口 CORR 采用固定 DuckDB 2.0.0：没有有效输入对时返回 NULL，单个有效输入对和零方差返回 NaN；非有限输入的结果或错误也遵循该内核，不再将 NaN 规范化为 PG 的 NULL。REGR_COUNT 保留 PG DOUBLE 输入，空组/帧与关联未匹配为 0；固定 DuckDB 的关联标量未匹配曾返回 NULL。对应专项采用独立 COUNT(CASE...) 核对，不能把参考引擎差异直接当作 lemo 错误。该反例来自 DuckDB 1.4.3 的相关标量场景，不据此断言 2.0.0 仍有相同问题；独立计数只核对两参数均非 NULL 的行，不能放宽结果比较。

Spark SQL 的 CORR/COVAR_SAMP 通过显式 Boolean 策略保留固定 Spark 4.0.1 的单样本语义：单样本与空输入均为 NULL；旧配置 `spark.sql.legacy.statisticalAggregate` 已移除。该策略由 Spark 绑定入口传入，不改变上述 PG 两参数 CORR 合同。

REGR_AVGX/AVGY DISTINCT 按 PG 原双参数对去重；Spark ReplaceExpressions 后的单 guarded Average 可能具有不同域。例如 (y,x)=(1,1),(2,1),(3,3)，整对域 AVGX=5/3，AVG(DISTINCT x)=2。保留这一区别，不能宣称全部 Spark DISTINCT 等价。

## 时间、二进制与整数表示

时间类型固定微秒；TIMESTAMPTZ 保留 UTC 时间点，由 PG 会话显示，不保留输入命名时区。BLOB 保留任意字节、空与 NULL，业务字面量/参数上限和 PG 文本 NUL 限制分别处理。窄/无符号整数扫描映射到 PG 较宽域，值精确保留不代表后续算术仍有原窄域溢出规则。具体映射以[类型设计](../design/types.md)为准。

Parquet 往返可能使 INTERVAL、纳秒或其他原生类型丢失精度/类型身份；只在 DuckDB 内存 SELECT 成功不能证明输入/Shuffle/结果闭环。暂缓类型与恢复条件见[剩余类型](../development/capabilities.md#remaining-types)。

## 实施与验证边界

关系、窗口、CTE 和分布的当前共同语义见[语义参考](sql-semantics.md)，不在本页重复版本接入清单。任何兼容行为迁移需明确影响、版本和正反例，不能从本页候选动作推断运行时已经改变。


### 原生前端的文本整数 CAST 与有界 NUMERIC

PG CoerceViaIO 的 TEXT→SMALLINT/INTEGER/BIGINT 和显式 BIGINT→TEXT 映射到 DuckDB 原生 CAST，保留原 IO 函数权限身份。BIGINT→TEXT 使用 VARCHAR 的十进制整数表示，遵守现有文本 collation 边界。BIGINT→TEXT 的输入在原生绑定后仍须是 BIGINT。
采用固定DuckDB字符串转换语义（包括小数字符串舍入），不宣称与PG整数输入函数逐值一致。
有界NUMERIC参数和RANGE lexeme在绑定时拒NaN/±Infinity，FLOAT非有限值不受此变更影响。
普通AVG整数经公共Binder定为DOUBLE并更新PG Describe；这与无约束NUMERIC参数输出仍需固定typmod是不同边界。
源码及验证范围见[前端生命周期工作项](../work-items/native-frontend-lifecycle.md)。
