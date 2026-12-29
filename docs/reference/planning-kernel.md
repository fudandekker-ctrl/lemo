# DuckDB 规划内核集成参考

本文维护固定 DuckDB 的接入位置、来源代理、字段/原生对象、片段 codec、实例及模块适配；规划决策权与阶段交接归[规划总览](../design/planning.md)，物理合同归[物理计划](../design/physical-plan.md)。保留既有固定源码对照及未核实边界，不据文档重组声明重新审计上游或运行通过。

按查询路径查阅[前端交接](#3-pg-入口及多前端)、[全局规划入口](#41-采用的入口)、[字段与切分](#52-字段与切分)及[原生片段传输](#7-原生片段传输)。核对单个表达式时，先查 [PG 与 LP 覆盖表](#bound-pg-lp-coverage)，再按条目查绑定限制及历史验证。

## PG 与 Binder 接入

### 自有 LP 的局部语义绑定基础

长期规划目标见 [Spark 框架与 DuckDB 语义](../design/planning/spark-framework.md)。生产入口统一采用 C++ Spark 规划；局部绑定服务归独立 [duckdb/semantic.hpp](../../modules/engine/duckdb/include/lemo/duckdb/semantic.hpp) 与 [实现](../../modules/engine/duckdb/src/semantic.cpp)，构建为 `lemo_duckdb_semantics`，该服务不调用 Parser 或全局 Planner/Optimizer。表达式定义快照/恢复归独立 [duckdb/expression_definition.hpp](../../modules/engine/duckdb/include/lemo/duckdb/expression_definition.hpp) 与 [实现](../../modules/engine/duckdb/src/expression_definition.cpp)，同属该语义库。原生 build 身份归 SDK 无关的 common/native_engine_identity.hpp，fragment 常量别名保持相同字节；内部环境与载荷的版本边界见下文。

上层适配库 `lemo_catalyst_duckdb` 提供[局部标量批量绑定](../../modules/query/native_planning/include/lemo/native_planning/local_scalar_binding.hpp)。[实现](../../modules/query/native_planning/src/catalyst_binding/local_scalar_binding.cpp) 按输入序号和字段 ID 建立作用域，将同批投影转换为 DuckDB 2.0.0 的 `ParsedExpression`，再交给同一个 `Binder` 和 `ExpressionBinder`。绑定阶段只接收原生语法树、输入槽位信息和重复根的位置，不接收 NativeQuery 里的计算结果类型。列、字面量、带类型的 NULL 和显式 CAST 保留输入声明，计算节点的类型提示不约束返回类型。绑定结果包含原生重载、转换与局部列槽位。相同不可变根对象在同一批内只绑定一次，返回独立副本，不跨批缓存。

[PG 类型分析](../../modules/query/native_planning/src/query/analysis.cpp) 先校验请求和固定来源。只有单个 SELECT 块、无来源或单一基础表、无需处理其他关系子句的非空投影才可局部绑定。整批表达式须属于列、带类型的字面量和 NULL、显式 CAST、二元加减乘、比较、CASE、COALESCE 和 ABS。PG 分析模板还可使用已校验的数值字面量、观察器、一元负号、除法、取余、取整和舍入。局部绑定校验连接环境，函数限定在内置目录。含 VALUES、聚合、窗口、子查询或其他未覆盖结构时，整块沿用完整查询绑定。PG 分析和执行描述都直接传递一元负号。[表达式转换](../../modules/query/native_planning/src/catalyst_binding/native_query_expression.cpp)按真实操作数个数绑定，避免按二元减法扩大 DECIMAL 精度。选定局部路径后，绑定失败直接上报。两条路径均核对观察 ID 和观察器消除。

[字面量转换](../../modules/query/native_planning/src/catalyst_binding/native_query_expression.cpp)在局部投影、完整关系分析和 LP 入口共用 DuckDB 2.0.0 的常量语义。带类型的叶节点按声明生成原生值。未定标 NUMERIC 经校验后交给 `Literal::Number`，分析保留解析树中的常量，LP 与 DuckDB 的 `BindExpression(ConstantExpression &)` 一样调用 `Literal::ToValue()`。整数文本补小数点以保留零标度。`0.1250` 推导为 `DECIMAL(5,4)`。纯小数占满 38 位时，省去小数点前的零，避免 `NumberToValue` 转成 DOUBLE。RANGE 仍按规范化文本使用最小精度，空值保留其专用类型。未定标 NUMERIC 的空值留给 Binder 推导。

[PG 前端](../../modules/frontend/postgres/src/pg/plan_adapter.c) 用 PostgreSQL 17.4 的隐式同类型 `RelabelType` 保存普通运算符和函数已观察到的 NUMERIC typmod，导出到原有精度和标度字段。显式 CAST 保留独立节点。

[PG Adapter](../../modules/frontend/postgres/src/pg_adapter.cpp) 在组装单个标量节点时区分缺失的 NUMERIC typmod 与明确的 `NUMERIC(38,0)`，不在本地推导运算结果。分析观察器核对子表达式的声明，记录观察 ID。满足局部绑定条件的 PG 投影通过[分析请求](protocols/frontend-master.md#共享原生类型分析)传递字段身份和表达式树。运算和函数没有预填的计算类型，master 直接构造 DuckDB ParsedExpression，按绑定结果返回输出类型和观察类型。输入声明、字面量精度及 CAST 目标独立保留。

PG 完整关系分析和[执行描述](protocols/bound-plan.md#查询编码)保留块、来源、聚合和窗口槽位及词法引用。无 typmod 的 NUMERIC 计算结果用 `pg_numeric_family` 表示。只有分析模板允许派生字段和待推导 VALUES 列也携带类型族。来源、实际 CAST 和执行字段仍需具体类型。DuckDB 用实参绑定聚合及窗口，依据 VALUES 各行决定列共同类型，在原作用域绑定子查询。

[LP 入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)根据绑定结果核对待推导的数值计算，保留实际 DECIMAL 精度和整数 SUM 的 HUGEINT。已声明的标量计算精度仍须匹配。值窗口按实际输入绑定，首个参数对外公开的 typmod 不作为窗口自身的精度声明。PG 17.4 的 `exprTypmod` 还会从同型分支继承 typmod，CASE、COALESCE 和 LEAST/GREATEST 的计算节点省略这种继承精度，字段和显式 CAST 仍保留声明。整数 SUM 的受检公开转换与最终结果校验独立生效。依据为 DuckDB 2.0.0 的 `FunctionBinder::BindScalarFunction`、`bind_case_expression.cpp` 和 `sum.cpp::BindDecimalSum`，分别使用原生重载、条件分支共同类型和聚合签名。PG 17.4 的 `nodeFuncs.c::exprTypmod` 区分声明与缺失的 typmod。

PG 的 CASE、COALESCE、LEAST 和 GREATEST 出现不同类型的结果分支或实参时，[LP 入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)复用[局部标量绑定](../../modules/query/native_planning/src/catalyst_binding/local_scalar_binding.cpp)。字面量用 `ConstantExpression::FromValue` 保留声明所需的转换，已绑定的计算和布尔条件用类型槽位表示。DuckDB 2.0.0 的 `bind_case_expression.cpp`、`ResolveCoalesceType` 和 `LeastGreatestResolveTypes` 决定公共类型并插入转换。LEAST 和 GREATEST 在调用绑定回调前核对固定内置重载。LP 核对绑定后的实参数量和类型，把转换落实到原 Catalyst 子节点，保留显式 CAST 和条件分支的短路求值。绑定失败直接上报。同类型输入和单参数极值沿用原路径。非 PG 方言的类型合并规则保持不变。

[PG 导出](../../modules/frontend/postgres/src/pg/plan_adapter.c)按 Binder 逐表达式返回的 HUGEINT 装配无固定精度的 NUMERIC 计算描述。直接投影、窗口和排序等形状共用这条路径。PG 分析保留 HUGEINT 观察值，只有用户指定 CAST 才改变对应表达式的计算类型。公开转换按[类型合同](../design/types.md)核对 PG 17.4 `pg_proc.dat` 登记的整数 SUM 重载及输出位置。源自该转换的派生列声明只供 PG 描述使用，外层计算保留 DuckDB 2.0.0 `sum.cpp` 的实际返回类型。[LP 根投影](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp)统一执行受检转换。边界依据包括 DuckDB `test/sql/aggregate/aggregates/test_sum.test` 和 PG 17.4 `parse_coerce.c` 的类型及 typmod 分工。回归用例 `PgIntegerSumKeepsItsNativeTypeUntilExport` 检查观察值与显式转换，`integer_sum_output_boundary` 检查 PG 数据、OID 和 typmod，`wide_sum_intermediate` 区分内部宽值与最终导出越界。

PG 表达式的数值 `/` 由[原生算术绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)使用 DuckDB 的 `OperatorFloatDivideFun` 和 `FunctionBinder` 选择重载。LP 从绑定结果读取两侧转换和结果宽度，保留原始参数信息用于恢复。声明与结果不符时拒绝，外层显式 CAST 单独处理。[VALUES 单元格](protocols/frontend-master.md#原生-values-与-pg-类型交接)内的运算在列转换前按同一规则绑定，整数 `3/2` 返回 DOUBLE 值 `1.5`。子查询及外层投影有各自的绑定作用域。直接调用已准备参数的 Catalyst Divide 仍要求同宽浮点输入。除零策略在执行时继续生效。

[绑定单测](../../modules/query/native_planning/tests/analysis_contract_test.cpp) 对照完整绑定和原生表达式恢复，[Task 集成用例](../../modules/engine/duckdb/tests/unary_arithmetic_test.cpp) 对照 DuckDB SQL、局部绑定和 Catalyst 到 Native Task 的类型、值及 NULL。[PG 用例](../../scripts/pg_resident_additional_read_cases.py) `pg_resident_decimal / observed_projection_typmod` 核对编译输出、Statement/Portal 描述及多次绑定的实际结果。`numeric_projection_binding` 对照 DuckDB SQL 核验局部投影和 DISTINCT 查询的返回值、OID 和 typmod。

标量重载由固定 DuckDB FunctionBinder 选择，隐式转换保留在原生表达式；CAST/TRY_CAST 使用原生绑定，聚合使用原生 AggregateFunctionCatalogEntry/FunctionBinder，状态导出使用 ExportAggregateFunction。lemo 只取得类型、foldable/consistent/volatile/can_throw 等事实，NULL 性证明仍单独处理。常量计算交 ExpressionExecutor，拒绝输入依赖、非一致或易变表达式，原生转换/溢出异常向上传播。

语义库仅依赖既有 `lemo_duckdb_types` 和固定 DuckDB，禁止反向依赖 Catalyst 规划树、旧原生 planner、executor 或角色实现。它接收 DuckDB 原生表达式参数并返回原生定义，不消费关系 LP；永久 Catalyst→DuckDB 接线必须在上层适配，不能把旧全局规划库挂到新框架基础下。当前没有完整 BindingEnvironment/函数目录身份或全种类 Catalyst 表达式转换。

[array_item.cpp](../../modules/engine/duckdb/src/array_item.cpp) 同属该库，只构造原生表达式，不接触 Catalyst 或实现计算 kernel。

新增 `duckdb_semantics` 只链接该独立库，检查标量重载/返回类型、输入相关与 random/now 提前求值拒绝、CAST/TRY_CAST、原生聚合与状态定义及绑定错误。`native_semantic` 继续验证独立表达式定义的快照/恢复交接。原生函数定义和 bind data 的生存期仍受调用者引擎上下文约束，独立链接不等于任意对象可无条件跨实例移动。

NativeExpressionSnapshot 是内部编译值，不是行数据 codec。内部 v3 在原生表达式载荷前保存版本化语义环境，并保留固定构建、dialect 和精确返回类型/求值属性；恢复前先核对环境，再通过原生 FunctionSerializer 恢复绑定数据并重证属性。版本、构建、环境、类型/属性不符及尾随字节均拒绝，旧 v1/v2 不兼容。环境包含在 payload 的精确相等与哈希身份内，不迁移原实例执行内存。

#### 查询语义环境的固定与执行交接

`lemo_duckdb_types` 的 binding_environment 与 NativePlanningConnection 维护连接侧固定环境；语义快照、原生片段和 RDD 编译服务消费同一机制。环境 v2 和 v3 都固定引擎版本/构建，以及 `dialect_compatibility_mode`、`default_collation`、`default_order`、`default_null_order`、`integer_division`、`ieee_floating_point_ops`、`old_implicit_casting`、`error_on_division_by_zero`、`scalar_subquery_error_on_multiple_rows`、`TimeZone` 和 `Calendar`。后两项按原生扩展实际可见性记录；来源与目标可见性不符时拒绝，不自动安装扩展。PG 已完成的绑定与显式转换保持原样；这里捕获现有原生会话配置，不新增 PG SET 到后端配置的兼容映射，也不从 Spark 规划器名称推断 Spark 方言。

[查询描述](protocols/bound-plan.md#查询编码)使用 [Lemo 方言表](../../modules/foundation/common/include/lemo/common/sql_dialect.hpp)。[绑定环境](../../modules/engine/duckdb/src/binding_environment.cpp)在分析和执行的新连接上应用映射，仅设置当前会话。旧查询使用 v2，带标记的查询使用 v3，在原有字段前增加版本化方言名。未知版本、非预期的引擎模式、已冻结连接的环境变化及跨方言恢复均拒绝。

| 查询来源 | DuckDB 兼容模式 | 除零默认值及覆盖 | 文本 LENGTH | 单参 BTRIM / LTRIM / RTRIM（原生请求） | 单对 CORR 默认值 | 比较键 |
|---|---|---|---|---|---|---|
| Default（未标记） | 保留会话原值 | 继承原生设置 | `length` | Unicode Zs | 原生 | 原生 collation |
| Spark | SPARK | 报错，关闭 ANSI 后返回 NULL | `length` | Unicode Zs | NULL | 原生 collation |
| Postgres | NONE | 报错 | `char_length` | U+0020 | 原生 | 原生 collation |
| SparkRtrim（显式开启） | SPARK | 与 Spark 相同 | `length` | Unicode Zs | NULL | 普通 VARCHAR 忽略尾部 U+0020 |

**新增方言的定义模板**

在 `SqlDialect::Count` 之前追加身份，在 `dialect_profiles` 同序声明一行。下例为现有 Spark 定义。

```cpp
{SqlDialect::Spark, "spark_4_0_1_v1", DialectBackend::Spark, DialectArithmetic::SparkAnsi,
    TextLengthPolicy::Length, TrimPolicy::UnicodeSpaceSeparator,
    SinglePairCorrelation::Null, spark_comparison},
```

1. 身份和标记决定查询及冻结环境的版本，后端模式只用于设置和校验连接。两个读取入口共用 `marked_dialect_profile`，仅缺少标记的旧格式使用 Default。新增标记仍需单独评审协议、前端及旧端拒绝行为。既有版本的含义不能就地改变。
2. 优先选择已有策略。是否接受显式 ANSI 配置取决于算术策略，不从后端兼容模式推断。BTRIM、LTRIM、RTRIM 通过 `trim` 共用省略字符集时的策略。各函数族用 `DialectSet::where` 在编译期生成适用集合，例如 [文本 LENGTH](../../modules/query/native_planning/src/catalyst_binding/catalyst_string_unary.cpp) 读取 `text_length`，[CORR](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp) 读取 `single_pair`。同一方言在不同函数族可与不同方言共享实现。BLOB 长度和显式指定的单对策略仍由输入域决定。新函数的原生入口、回调和绑定状态归函数族，共享表仅声明需要跨方言选择的策略。
3. [比较键入口](../../modules/engine/duckdb/src/semantic.cpp) 通过 `binding_policy` 取得连接对应的 `profile`，通过 `profile.comparison.key(use)` 为相等、排序或 Hash 选择键。显式 collation 优先。Spark 前端仅在省略 NULLS 时调用 `profile.comparison.default_nulls_first(descending)`，执行端使用已绑定顺序。普通 VARCHAR 按策略准备，随后由 DuckDB 2.0.0 `ExpressionBinder::PushCollation` 应用会话默认值。依据为 `bind_comparison_expression.cpp`、`collation_binding.cpp`、`test_default_collations.test` 和 `dialect_compatibility_mode.test`。新增比较规则须同时证明比较、排序、分组、分区和窗口的相容性，不能仅修改某个算子的字符串比较。
4. 用 `native_query_contract`、`engine_contract` 检查标记、配置和恢复拒绝，用 `spark_command_exec`、`catalyst_query_ingress` 检查候选覆盖与实际绑定，再核对相关前端、键路由和 Worker 重试。测试按实际影响扩展。

PG 首期复用 DuckDB 的函数和重载规则。`char_length` 是固定 DuckDB 2.0.0 的 `length` 别名，提供独立的目录入口选择，计算内核仍共享。PG 17.4 的 `exec_parse_message`、`exec_bind_message` 和 `prepare.sql` 为分析与绑定分离的参考。这里保持 PG 已确定的类型和权限，不承诺 PostgreSQL 计算语义等价。

[标量绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_callable.cpp)在优化前根据逻辑操作、输入和查询连接选择实现。[定义模板](../../modules/query/native_planning/include/lemo/native_planning/udf_selection.hpp)供不同函数族复用。新增内置函数时按下表填写，在所属模块保留类型、NULL、异常、求值和恢复检查。

| 定义 | 需要声明或验证的内容 |
|---|---|
| `LogicalUdf<Id>` | 族内稳定的操作枚举、逻辑名、参数个数范围和允许的输入类别。别名先归到逻辑身份，如 `mod` 与 `%`。 |
| `PhysicalUdf<Id, Provider>` | 对应的逻辑 ID、实际入口或内核、输入类别、方言和配置条件。默认 `DialectSet` 覆盖所有已登记方言。共享策略使用 `DialectSet::where`，显式集合只覆盖列出的身份。差异行为分别声明互斥的条件。直接登记的目录名和工厂指针不能为空。复合入口通过 `valid_for` 检查必填字段，位运算使用系统目录时允许省略工厂。 |
| [物理参数映射](../../modules/query/native_planning/src/catalyst_binding/scalar_arguments.hpp) | 适用于下列[已声明行为的重载](#scalar-behavior)。省略映射时按原序传递。显式映射按物理位置列出从 0 开始的 `InputSlot` 和非 NULL 的 `FixedText`，每个逻辑输入必须恰好使用一次。编译期按候选适用的参数个数检查槽位和物理参数个数。 |
| [原生输入与公共类型](../../modules/query/native_planning/src/shared/scalar_signature.hpp) | Lemo 保留逻辑操作身份、允许的输入域和公共结果转换。DuckDB 的函数族提供重载和参数类型。CONCAT_WS 和 REGEXP_FULL_MATCH 还要校验原生绑定数据。 |
| [物理行为声明](../../modules/query/native_planning/src/catalyst_binding/scalar_behavior.hpp) | 每个 `MappedScalar` 函数族声明 DuckDB 的 NULL 处理、稳定性、运行时错误模式和 Lemo 的常量折叠许可。绑定及恢复时核对真实重载。 |
| `select` 与 `complete` | 按方言、配置和输入类别选出唯一的物理函数族。族内有多条签名时再按参数匹配。编译期检查各表内的重名、孤立候选、输入类别、全部已登记方言和两项布尔配置的组合。整张表之外的遗漏、具体类型与实现语义仍需入口测试。 |
| 绑定和恢复 | 将选中入口交给原生 Binder，保存真实类型、原生快照及必要的语义参数和实现身份。恢复时按该族合同检查环境、定义和内核。注册顺序、进程内回调地址和诊断名都不能作为跨进程身份。 |

**PG 普通标量函数入口**

[普通函数清单](../../modules/foundation/common/include/lemo/common/scalar_calls.h)汇总 PG 适配器在 `FuncExpr` 分支直接接收的 39 个函数名，别名单独计数。下文的文本和数值清单分别提供 13 和 16 个名字，另外 10 个由[专用节点映射](../../modules/query/native_planning/src/shared/scalar_calls.hpp)处理。PG 和公共表达式表共用名称及参数个数范围。PG 仍检查调用形式、系统命名空间、权限及允许的重载。此计数不含运算符、特殊语法节点、聚合或窗口函数，也不表示开放所有同名重载。

- LOWER、UPPER 按自身名称选择内核，PG 保留 C 字符分类限制。CHR 和 ASCII 分别保留整数输入和整数结果。PG 的 LENGTH、CHAR_LENGTH 对文本使用 `char_length`，OCTET_LENGTH 使用 `strlen`，BIT_LENGTH 使用 `bit_length`。二进制输入仅允许 LENGTH、OCTET_LENGTH 和 BIT_LENGTH，前两者都使用 `octet_length`。分析和 LP 共用上述选择，长度结果在原生调用外转 INTEGER。
- CONCAT 跳过 NULL。二元 `||` 由独立的运算符入口生成 `concat_operator`，保留严格 NULL 传播及二进制重载。LP 优化后可以合并符合条件的嵌套拼接，公共入口仍要求两个操作数。类型推导、绑定和恢复按同一身份选择 DuckDB 工厂，恢复时重新核对绑定快照。
- EXTRACT 要求固定字段及 DATE、TIMESTAMP 或 TIME 输入。PG 将它映射为内部名称 `date_extract`，不会据此开放同名 PG 调用或原生 `date_part`。DuckDB 根据字段和输入选择实际内核及 BIGINT 或 DOUBLE 结果，`FixedScalarFamily` 核对选中重载。外层显式 CAST 保留。

依据包括 PostgreSQL 17.4 的 `gram.y`、`pg_proc.dat` 和回归 SQL `strings.sql`、`date.sql`，以及 DuckDB 2.0.0 的 `length.cpp`、`caseconvert.cpp`、`ascii.cpp`、`chr.cpp`、`concat.cpp` 和 `date_part.cpp`。拼接重载和字段绑定可对照上游 `test_concat_binding.test`、`test_date_part.test` 和 `test_extract.test`。项目用例见 `PgAdaptersPreserveFunctionAndOperatorIdentity`、`PgParsedTextCallsMatchTheExecutionAdapters`、`pg_scalar_adapted_calls_restore` 和 [PG 输出类型用例](../../scripts/pg_native_query_types.py)。

**PG 普通文本函数的登记与恢复**

[文本函数清单](../../modules/foundation/common/include/lemo/common/text_scalars.h)记录 SUBSTRING、REPEAT、LEFT、RIGHT、LPAD、RPAD、BTRIM、LTRIM、RTRIM、REPLACE、REVERSE、STRPOS 和 CONCAT_WS 的身份、公共名、原生名、参数个数和函数族。PG C 入口与 C++ 公共标量表从这份清单读取公共名和参数范围。[PG 适配器](../../modules/frontend/postgres/src/pg/plan_adapter.c)仍负责命名空间、调用形式、重载限制、变参数组和 UNKNOWN 字面量，原有函数权限检查继续使用 PG OID。以 BTRIM 为例，公共名为 `btrim`，原生名为 `trim`，后者不会自动成为可调用的公共名。

[规划适配](../../modules/query/native_planning/src/shared/mapped_text.hpp)将公共名映射到已有的 `ScalarId`，按默认参数推导逻辑参数范围。分析和 LP 共用 `scalar_trailing_argument`。SUBSTRING 省略长度时补 BIGINT，LPAD 和 RPAD 省略填充串时补空格，只有分隔符的 CONCAT_WS 补 VARCHAR 类型的 NULL。这些补入的 LP 子节点计入计划预算。CONCAT_WS 的公共参数上限和原生变参签名分别校验。

LP 为这些函数调用 `bind_text_scalar`，保留专用 Catalyst 节点、LEFT 和 RIGHT 的替换表达式及 STRPOS 外层转换。读取、类型探测和编译通过 `native_string_binding` 校验节点持有的私有函数定义。带函数定义的文本 REVERSE 参与校验，未附定义的集合操作保留原路径。恢复仍需核对冻结环境和原生内核，目录中同名函数不能代替已选定义。

PostgreSQL 17.4 的 `src/backend/parser/gram.y`、`src/include/catalog/pg_proc.dat` 和 `src/test/regress/sql/strings.sql` 给出语法、重载及例子。DuckDB 2.0.0 的 `src/function/function_list.cpp` 和 `extension/core_functions/function_list.cpp` 登记原生函数族，参数形状可对照 `test/sql/function/string/test_{substring,pad,trim,concat_ws,instr}.test`。项目回归入口包括 `PgParsedTextCallsMatchTheExecutionAdapters`、`scalar_text_family_restore`、`pg_scalar_default_*`、`scalar_type_adaptation` 和 `substring_unsupported_forms`。

[BTRIM](#bound-trim)、[LTRIM](#bound-ltrim) 和 [RTRIM](#bound-rtrim) 的逻辑定义同时声明 `Standard` 和 `ExplicitTrimSet`。声明后，两个参数表示显式字符集，空串和带类型的 NULL 也走这个输入域。签名检查、候选覆盖检查与实际绑定共用 `scalar_arity_domain`。没有声明该输入域的函数保留原有重载选择。

例如 PG 单参候选声明 `space_trim = {InputSlot{0}, FixedText{" "}}`，通过 `ScalarArgumentMap::from<space_trim>()` 传给物理实现。占位模板和实际表达式共用该映射，原生快照保存绑定结果。恢复时重新选取候选、比较快照，并核对重载、槽位、常量类型和值。参数重排只允许稳定、无易变行为且不会抛错的输入，目前仅在 `scalar_argument_mapping` 用例中使用。固定文本插入不改变输入顺序。

[查询入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)按逻辑身份、参数个数、输入类别和方言选择允许的函数族。分析使用 DuckDB ParsedExpression，LP 使用已绑定的子表达式。用户显式 CAST 必须保留。文本长度和位置的公共 INTEGER 转换位于原生节点之外。

[映射函数绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_callable.cpp)直接调用 DuckDB 2.0.0 的 `FunctionBinder::BindFunction`。原生 `src/function/function_binder.cpp` 按实际绑定类型计算隐式转换代价，处理无匹配及歧义。PG 的 REPEAT、SUBSTRING 只接受文本和整型计数，LEFT、RIGHT、LPAD、RPAD 的长度参数按原生规则绑定。入口读取选中重载的参数类型，再将转换写入 Catalyst。别名展开后仍按 `ConstantExpression::FromValue` 区分整数字面量和已定宽的 BIGINT。非 PG 的 REPEAT、SUBSTRING 保留整型计数转 BIGINT 的方言适配。

CONCAT_WS 的签名包含可变数量的 ANY，使用引用槽调用 DuckDB 的 `BindConcatWSFunction`，从绑定后的孩子读取目标类型。仅开放标量值。槽位绑定可避免提前执行实际参数和 NULL 折叠消除输入。

已适配的模板必须精确匹配固定系统函数。恢复时核对函数身份、参数、返回类型、绑定数据和快照，不能再补隐式转换。真实参数触发 NULL 折叠时仍核对结果类型。HEX 仅开放 VARCHAR、BLOB 和 BIGINT。`scalar_overload_priority` 对照原生计划和结果，`scalar_overload_conflicts` 检查未开放重载，`scalar_native_length_selection` 检查定宽整数与显式转换，`scalar_hex_overload_restore` 检查恢复。

查询内建注册表中的 `NativeScalarKernel::Catalog` 候选必须声明 `MappedScalar`。下表记录当前开放的计算签名。普通目录中同名的函数不能替代已绑定的查询内建函数。

| 逻辑函数 | 精确签名 | DuckDB 工厂 | 查询入口行为 |
|---|---|---|---|
| HEX | VARCHAR、BLOB 或 BIGINT → VARCHAR | `HexFun::GetFunctions` | 按上文的精确类型选择重载 |
| BIN | BIGINT → VARCHAR | `BinFun::GetFunctions` | Spark 前端先转换为 BIGINT，查询内建不开放 DuckDB 的字符串重载 |
| UNHEX | VARCHAR → BLOB | `UnhexFun::GetFunction` | 先用 REGEXP_FULL_MATCH 验证十六进制字符。非法文本返回 BLOB 类型的 NULL，输入表达式本身的错误继续抛出 |
| ENCODE_UTF8 | VARCHAR → BLOB | `EncodeFun::GetFunction` | 按 UTF-8 字节返回 |
| DECODE_UTF8 | BLOB → VARCHAR | `DecodeFun::GetFunctions` | 只开放严格单参解码。非法 UTF-8 报错 |
| MAKE_DATE | BIGINT, BIGINT, BIGINT → DATE | `MakeDateFun::GetFunctions` | 只接受年、月、日三个参数。非法日期按原生规则报错 |
| REGEXP_FULL_MATCH | VARCHAR, VARCHAR → BOOLEAN | `RegexpFun::GetFunctions` | 数字文本校验和 UNHEX 使用固定模式，未开放查询自定义模式或第三个选项参数 |

二进制和 UTF-8 函数对应 DuckDB 的 `extension/core_functions/scalar/string/hex.cpp`、`blob/encode.cpp` 与 `test/sql/function/string/hex.test`、`blob/encode.test`。Spark 4.0.1 的 `mathExpressions.scala`、`MathExpressionsSuite` 提供 BIN 的 LongType 输入和 UNHEX 默认容错对照。`stringExpressions.scala`、`StringExpressionsSuite` 中的字符集选项仅取已有的 UTF-8 路径。`scalar_binary_restore` 覆盖跨连接恢复，`scalar_binary_boundaries` 覆盖错误输入、同名函数和越界重载。

MAKE_DATE 沿用 DuckDB 2.0.0 `extension/core_functions/scalar/date/make_date.cpp` 的三参重载，保留 Spark 前端已有的 INTEGER 到 BIGINT 转换。REGEXP_FULL_MATCH 使用 `src/function/scalar/string/regexp.cpp` 的完整匹配。工厂 `MakeRegexFunction` 声明 `SPECIAL_HANDLING`。双参匹配遇到 NULL 的字串或模式会返回 NULL，优化器仍须保留原生处理，不据此推断严格 NULL 传播。数字文本校验按 `is_integer_text`、`is_fixed_point_text`、`is_floating_point_text` 的名称补入模式字面量，计入计划预算。绑定模板的模式槽是占位引用，恢复时用 `FunctionData::Equals` 对照重绑后的原生数据，再由 Apply 代入实际表达式。模式值仍由逻辑子节点持有。

上游用例见 `test/sql/function/timestamp/make_date.test` 和 `test/sql/function/string/regex_search.test`。`scalar_catalog_date_and_pattern_restore` 核对四种环境下的跨连接恢复，`scalar_catalog_date_and_pattern_boundaries` 检查同名普通函数、类型和参数个数。`QueryBuiltinsRestoreActualSlotsAndComposedExpressions` 还验证同一正则定义换用不同模式、报错后再次执行。

例如 `repeat('X', strpos('a花', '花'))`，内部 INSTR 计算 BIGINT 位置，STRPOS 对外为 INTEGER，REPEAT 将次数转回 BIGINT。两个转换都保留在逻辑计划中。`scalar_type_adaptation_restore` 在另一连接核对原生签名和结果，`scalar_type_adaptation_rejections` 检查跳过转换时的拒绝行为。

这里沿用 DuckDB 2.0.0 的 `BoundReferenceExpression`、`BoundConstantExpression` 和 `FunctionBinder::BindScalarFunction`，保留原生重载解析与严格 NULL 折叠。映射只描述实参位置，不引入 SQL 命名参数或宏展开。

<a id="scalar-behavior"></a>

**PG 数值函数的名称和重载**

[数值函数清单](../../modules/foundation/common/include/lemo/common/numeric_scalars.h)登记 16 个公共拼写和参数范围，供 PG 函数准入和公共标量表使用。PG 仍按原函数 OID 做权限检查，保留 NUMERIC 的声明、显式 CAST 和 TRUNC 的精度准入。PG 的单参 `round(float8)` 经适配器写成 `round_even`，该名称仍只在 NativeQuery 专用表中开放。

[数值操作映射](../../modules/query/native_planning/src/shared/mapped_numeric.hpp)按名称和实参数量解析操作。分析构造 DuckDB ParsedExpression，LP 按同一操作构造专用节点。CEILING 与 CEIL 共用 `ceil`，POWER 与 POW 共用 `pow`。单参 LOG 和 LOG10 选择 `log10`，双参 LOG 按底数、真数的顺序选择 `log`，LN 选择 `ln`。原表达式的别名继续用于计划展示。二元数学表达式的占位绑定和实参编译共用物理候选选择，恢复时检查冻结环境、输入、返回类型和内核。

分析普通单参 ROUND 时直接使用 DuckDB 的一参重载。LP 的 Round 节点需要精度子节点，省略时填 INTEGER 零。内部的 `round_even` 在分析和 LP 都补零。DECIMAL 的精度参数参与结果类型解析，原有冻结校验继续生效。运行时精度的 ROUND、TRUNC 和 MOD 的实参绑定与文本函数共用 [FixedScalarFamily](../../modules/query/native_planning/src/catalyst_binding/mapped_scalar.hpp) 的系统目录检查。ROUND 核对完整函数族，TRUNC 和 MOD 将目录选中的重载与固定工厂选中的重载比对。MOD 仍按运算符 `%` 绑定，使用原有的零除和 IEEE 策略。

依据为 PostgreSQL 17.4 的 `pg_proc.dat`、`regress/sql/numeric.sql`，以及 DuckDB 2.0.0 的 `extension/core_functions/scalar/math/numeric.cpp`、`math_functions.hpp`、`src/function/scalar/operator/arithmetic.cpp` 和 `src/function/function_binder.cpp`。上游示例见 `test/sql/function/numeric/test_{pg_math,invalid_math,round,round_even,trunc_precision}.test`。项目用例 `PgNumericSpellingsSelectTheParsedOverload` 核对解析树和参数数量，`pg_scalar_numeric_alias_restore` 在另一连接恢复嵌套表达式，`timestamp_and_numeric_output_types` 核对 PG 结果和字段 OID。

**函数行为和优化资格**

[物理注册](../../modules/query/native_planning/src/catalyst_binding/catalyst_callable.cpp)中的下列重载均采用稳定计算并允许在输入全为常量时尝试折叠。除 CONCAT_WS 和 REGEXP_FULL_MATCH 外均采用严格 NULL 处理。实际参数中的 Cast 等表达式仍可能抛错。

| DuckDB 内核错误模式 | 逻辑函数 |
|---|---|
| `CANNOT_ERROR` | TRIM、LTRIM、RTRIM、INSTR、HEX、BIN、ENCODE_UTF8、REVERSE、REPLACE、CONCAT_WS、LIKE、NOT LIKE |
| `CAN_THROW_RUNTIME_ERROR` | REPEAT、LEFT、RIGHT、LPAD、RPAD、SUBSTRING、UNHEX、DECODE_UTF8、MAKE_DATE、REGEXP_FULL_MATCH |

DuckDB 2.0.0 的 `LikeEscapeFun` 和 `NotLikeEscapeFun` 虽声明 `CANNOT_ERROR`，执行时可能因非法转义报错。物理行为通过 `ScalarErrorGuard::MayThrow` 保守标记该风险，禁止优化器因另一个参数为 NULL 提前消除整个调用。该保护只能增加错误约束。见 [LIKE](#bound-like) 和 `scalar_pattern_behavior`。

固定单重载和多重载共用 `MappedScalar`。DuckDB 2.0.0 的 `left_right.cpp` 和 `pad.cpp` 对四个长度相关内核设置 `SetFallible()`，`reverse.cpp` 和 `replace.cpp` 沿用默认错误模式。`scalar_native_length_selection` 对照 DuckDB 检查定宽 BIGINT 拒绝和显式 INTEGER 转换，`scalar_text_family_restore` 覆盖这六个函数组合调用时的签名、行为与跨连接恢复。

对照 DuckDB 2.0.0 的 `BoundFunctionExpression`、`FunctionBinder::BindScalarFunction` 和 `RepeatFun::GetFunctions`，重载属性与表达式整体性质分开核对。绑定模板和恢复模板都必须保留槽位。严格函数绑定真实参数时允许 DuckDB 将调用裁剪为带类型的 NULL。确定性和可抛错性沿用已验证的原生快照，规划定义另存 NULL 传播、折叠许可和额外的错误保护，重选候选时逐项核对。不以占位引用的 `IsFoldable() == false` 推断常量调用的资格。

[表达式合同](catalyst-expressions.md#apply-function-expression)将定义属性与实参合并。Spark 4.0.1 固定提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `ApplyFunctionExpression.scala`、`stringExpressions.scala`、`optimizer/expressions.scala` 和 `ConstantFoldingSuite` 的 SPARK-39106 是组合和分支错误处理的依据。Lemo 的 NullPropagation 还要求整个表达式确定且不会抛错。ConstantFolding 经原生编译和实际可折叠性检查后才求值，必经表达式的运行时错误向外抛出，条件分支中保留原表达式及失败标记。绑定或恢复失败不能转为该标记。用例见 `scalar_behavior_qualification`、`scalar_behavior_null_propagation` 和 `scalar_behavior_constant_folding`。

查询入口的合同来自[公共标量表](../../modules/foundation/common/include/lemo/common/scalar_contracts.hpp)和[原生查询专用表](../../modules/query/plan/include/lemo/plan/native_scalar.hpp)。`scalar_contract` 只查公共表，`native_scalar_contract` 接受两表的并集。编译时拒绝表内和跨表重名、私有标记和倒置的参数个数范围。已统一登记的文本和数值函数由操作身份选择原生名，包含按参数个数区分的 LOG。其他函数的实际入口由各自的绑定合同决定。

新增或调整名称时，在[入口样例](../../modules/query/native_planning/tests/scalar_contract_cases.hpp)中为每个拼写独立指定公共或原生专用范围，提供输入、预期类型、结果和节点检查。运行 `catalyst_query_ingress` 时，`scalar_registry_coverage` 双向核对样例与两张表。入口样例和 EXPLAIN 检查遍历 `dialect_profiles`。未标记、Spark 和 PG 保留原用例名 `scalar_registry_<名称>`、`spark_scalar_registry_<名称>` 和 `pg_scalar_registry_<名称>`。其他身份自动采用 `<版本标记>_scalar_registry_<名称>`。每例在独立连接上应用编解码后的方言并冻结环境，再检查分析和优化器准入、常量求值。有专用定义的节点检查逻辑名及实际入口。组合和结构表达式检查对应节点与结果，例如 `not_in` 必须保留 `Not(In)`。每个拼写都有代表性输入。专项样例还覆盖 BLOB 字节长度、日期边界、DECIMAL 固定精度和同批逐行变化的浮点 ROUND、TRUNC 精度。

`spark_command_exec` 中的 [NativeDivisionMatrix](../../modules/query/spark_task/tests/native_leaf_contract_test.cpp) 对未标记、Spark、PG 三种身份以及未标记但手动设置 DuckDB SPARK 模式的会话，交叉检查 IEEE 开关与除零报错开关。在另一条本地连接恢复绑定环境和已选函数，验证正常值、NULL、零除数及报错后再执行，并检查方言身份或引擎模式不匹配时拒绝恢复。这里的 `//` 是 DuckDB 原生入口。

**规划、复用与跨 Worker 恢复**

[查询准备](../../modules/query/integration/src/query_preparation.cpp)的 ReadKey 核对完整查询编码（含方言、显式 ANSI 选项）、主体、分区、SQLConf 和固定输入。[结果复用](../../modules/query/integration/src/native_result_stage.cpp)只接纳受限的确定性单阶段计划，复用前另查当前查询连接的冻结环境。合法差异回到正常规划，冻结后设置漂移则拒绝。命中沿用原生 Task 和绑定摘要，为当前请求新建 Job 和 Result 动作。[RDD 编译服务](../../modules/query/spark_task/src/native_rdd_services.cpp)把同一环境交给延迟编译连接，Worker 从片段恢复。

本地 Debug 回归覆盖以下路径。以 0e2d3f608 为基线的工作区在 `runs/test-runner/20261225T114138Z-4bd346b6` 通过 68 项。主机睡眠期间 `pg_native_query_scalars_prepared` 和 `spark_sql_statistical_aggregates` 超时，在同一制品上按原配置复跑 `20261225T124044Z-710a3066`，两项共 8 个用例通过。按入口合并，70 项共 1,054 个用例通过。

- [结果复用](../../modules/query/integration/tests/native_read_planning_test.cpp)在 `native_mapped_required_read` 中直接向新会话提交同一份非 ANSI 列除法定义，绕开外层键单独核对命中、拒绝、再次命中及 Task 载荷。另由 [PG 驻留会话](../../scripts/pg_resident_lifecycle.py) 的 `native_execution_path` 核对真实命中日志与结果，[Spark CLI](../../scripts/spark_sql_session_cases.py) 在同一会话重复执行含零除数的列查询，再切换 ANSI 检查错误。
- [AQE](../../modules/query/integration/tests/native_aqe_rdd_execution_test.cpp) 的 `native_aqe_extended_source_chains` 保留未标记 COUNT，增加 Spark 非 ANSI 的分组查询。用两个 Worker 服务检查 Hash Shuffle 合并分区后的结果，分别由 NULLIF 和有效对数给出除零与单对相关系数的预期。该例限定在最终读取合并分区。
- [跨 Worker 用例](../../modules/cluster/worker/tests/native_udf_retry_test.cpp) `native_udf_retry` 从 `bind_native_scalar_function` 核对逻辑名、物理入口及内核，经 `compile_native_scalar_eval` 生成原生片段。规划连接销毁后，测试驱动只改变 Attempt 编号，将相同片段发给另一 Worker 进程。用例覆盖 Spark 模式 BIGINT 取余的 NULL 与报错、默认模式 DOUBLE 除法的 IEEE 与 NULL、启动前取消及原进程完成后未下载即退出。PG 取余重试还核对了与默认模式同为 NONE 的环境隔离。新增 SQL 除法路径通过查询方言配置、`bind_native_binary_arithmetic` 和 `compile_native_project` 生成带保护的列除法，分别检查 Spark 两种 ANSI 策略和 PG 默认策略。一个区域内混用方言或除零策略时，两个 Worker 都必须拒绝恢复且不发布结果。这些用例检查 Worker 的可观察行为，未覆盖调度器自动重派或独立 Spark 引擎对照。

对照 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `CacheManager`、`AdaptiveSparkPlanExec`、`TaskSetManager` 和 `InMemoryRelationSuite`、`AdaptiveQueryExecSuite`、`TaskSetManagerSuite`，关注等价复用、会话内重规划、失败后的阶段清理与原任务重新入队。Lemo 的 Result 缓存复用已编译定义，保留本地的快照和尝试归属检查。DuckDB 2.0.0 的 `BindBinaryFloatingPoint` 在 IEEE 模式优先选择原生行为，带标记查询还需保留绑定期的 SQL 保护表达式。

例如，`LENGTH` 对 BLOB 在三个方言下都绑定 `octet_length`，普通文本按上表选择。`OCTET_LENGTH` 对文本选择 `strlen`，对 BLOB 选择 `octet_length`。`BIT_LENGTH` 用同名函数的两个重载。三个长度节点保留原生 BIGINT，查询入口按已有合同转为 INTEGER。

[专用节点的物理声明](../../modules/query/native_planning/src/catalyst_binding/mapped_scalar.hpp)用 `FixedScalar` 复用 `MappedScalar` 的工厂、签名和行为校验，覆盖长度、ASCII、CHR、大小写、字符串谓词、LAST_DAY 和 BASE64。前端和 Catalyst 仍负责逻辑输入检查。这里的签名描述 DuckDB 绑定后的槽位。每个槽位必须恰好使用一次对应的原始引用，允许原生隐式转换和排序规则准备。带快照的节点在恢复时重选候选并核对原生快照、内核、NULL 传播和直接引用条件。LAST_DAY 和 BASE64 则在编译时绑定占位槽，复用原生单次求值。固定 DuckDB 2.0.0 的 `length.cpp`、`caseconvert.cpp`、`contains.cpp`、`suffix.cpp`、`starts_with.cpp`、`ascii.cpp`、`chr.cpp`、`date_part.cpp` 和 `base64.cpp` 提供相应重载。保留本地排序规则准备和 BIT_LENGTH 的 BLOB 补丁。ICU 的 `icu-datepart.cpp` 给 LAST_DAY 追加 TIMESTAMPTZ 重载，因此该项在执行绑定回调前，用相同参数分别解析系统目录和固定工厂，比对选中重载的签名、属性和回调。其余固定标量继续核对完整函数族。

数值、数学、拼接、LIKE 和极值保留专用绑定。查询入口显式指定 ENCODE_UTF8、DECODE_UTF8、HEX、BIN、MAKE_DATE、UNHEX、REGEXP_FULL_MATCH。按码点反转、日期文本规范化和日期格式化保留组合表达式。DATE_EXTRACT 保留冻结字段。Base64 的分块标志、FIND_IN_SET 和 LAST_DAY 随各自的表达式编译，沿用原有参数求值和 NULL 处理。普通目录查询仍保留原生查找和快照恢复，仅凭同名不能取得这些专用资格。

[数值解析](../../modules/query/native_planning/src/catalyst_binding/catalyst_arithmetic.cpp)沿用固定 DuckDB 2.0.0 的 FunctionBinder。按 DuckDB 标识符规则忽略大小写，对 main 下两个普通数值参数的 `%`、`mod`、`/`、`//`，先核对实际系统目录重载与固定函数集的签名、回调和属性，再绑定选中的原生函数。算术表达式使用同一解析路径，保留 Catalyst 的类型探测、字面量、模式准入和转换要求。通用原生 `//` 可按连接返回 NULL，Catalyst IntegralDivide 仅在 Spark 的非 ANSI 算术策略下允许除零返回 NULL。Spark 和默认模式可共享相同计算回调，冻结环境仍须各自匹配。

**除法和取余的策略选择**

[查询策略入口](../../modules/query/plan/include/lemo/plan/native_query.hpp) `NativeQuery::resolve_policy()` 调用 `resolve_dialect_policy`，一次返回注册的方言定义、除零策略和来源。分析、规划准入和 EXPLAIN 使用相同的解析规则。仅允许已声明支持的显式选项覆盖默认值。显式开启 ANSI 与 Spark 默认值的行为相同，EXPLAIN 仍能区分配置来源。未标记查询继承原生配置。PG 和 Spark 默认报错，Spark 关闭 ANSI 时返回 NULL。分析、分区值绑定和读取规划在各自的连接上设置 `error_on_division_by_zero`。Worker 从冻结的实际设置恢复，执行时不读取 CLI 的当前配置。保留 `ieee_floating_point_ops`，避免连带改变 POW、LOG 等函数。

[连接策略入口](../../modules/engine/duckdb/src/binding_environment.cpp) `binding_policy` 读取已登记的身份和 DuckDB 算术回调实际消费的 IEEE、除零开关。未冻结的原生连接可使用当前会话设置。冻结后，安装失败或这两个设置与快照不符会在选择前拒绝。完整的环境检查仍由准入和恢复路径负责。后端 SPARK 模式不授予 Spark 查询身份。恢复时只需要有效设置和版本化身份，不能从它们反推显式配置来源。

[函数选择入口](../../modules/query/native_planning/src/catalyst_binding/udf_context.hpp) `udf_facts` 将连接策略与函数族给出的参数域组合。运行时用这组事实调用 `udf::select`，不能给新候选手填默认设置。仅依赖方言和参数域的展示代码可以从已绑定的快照读取身份。引入配置相关候选时，展示和恢复也必须保留对应选择依据。DuckDB 2.0.0 的 `FunctionBinder::BindFunction` 继续负责重载，`arithmetic.cpp` 中的 `BindDivisionByZero`、`BindBinaryFloatingPoint` 决定实际回调。设置组合依据为 `test_division_by_zero.test` 和 `ieee_floating_points.test`。

整数、DECIMAL 及非 IEEE 重载沿用原生检查。若 SQL 的浮点除法或取余匹配 IEEE 重载，未标记查询继续直接使用原生入口。Spark 和 PG 的二元表达式根据已冻结策略选择 `GuardedFloatingError` 或 `GuardedFloatingNull`。复用 DuckDB 的 invoke 和 CASE，先算除数，NULL 或非 ANSI 零值可跳过被除数，严格模式先检查被除数是否为 NULL。严格模式仅在零分支对已求值的参数调用 DuckDB 2.0.0 `arithmetic.cpp` 中走 `BindDivisionByZero` 的浮点 `//` 重载，保留原生报错并避免易变的 `error()` 阻止 `VALUES` 常量折叠。非零分支执行已验证的原生函数。直接原生函数接口仍按 DuckDB 设置绑定。Spark 4.0.1 的 `arithmetic.scala::DivModLike`、`SQLConf.ANSI_ENABLED` 和 `ArithmeticExpressionSuite` 为行为依据。PG 17.4 对照 `float.h::float8_div`、`float8.sql`，这里只接入常规零除数行为，未覆盖 NaN 例外和溢出规则。

EXPLAIN 在已完成的读计划中显示方言、策略来源以及准入检查识别的优化前绑定。例如关闭 ANSI 后，`EXPLAIN SELECT 7 / 2` 的绑定记录包含 `udf logical=DIVIDE physical=main./ kernel=GuardedFloatingNull inputs=DOUBLE,DOUBLE`。相同记录合并，输入类型最多八个，摘要按 4 KiB 限制并在超限时标记。固定 LIKE 与显式 ESCAPE 共用物理注册，NOT 包裹 LIKE 时展示实际的 LIKE。多模式 LIKE 只在有非 NULL 模式时列出模式内核。极值、LAST_DAY、BASE64 和 FIND_IN_SET 按编译器使用的选择表解析。分块 BASE64 标记为 `Expression`。`scalar_registry_explain_coverage` 遍历查询样例，对没有 UDF 的 NOT、IN、NOT IN、NULL IF、DISTINCT FROM 检查空摘要。记录已识别的标量定义和六类统计聚合（含窗口），常量折叠后不保证仍有运行时调用。结果复用保留摘要并计入缓存预算，摘要不进入 Task 或计划身份。

规划阶段可用 `native_scalar_selection`（`scalar_selection.hpp`）读取逻辑名、原生入口和实现类别。它只用于观察，不能取代完整定义做缓存键或执行资格证明。ROUND、TRUNC 区分运行时精度和已冻结精度，精度表达式和值仍由原专用定义持有。未识别的普通函数没有专用选择结果。

局部参数也可使用同一选择器。带索引的 [Lambda](catalyst-expressions.md#arraytransform-的局部原生编译与恢复) 通过 `bind_native_lambda_index` 同时取得原生表达式和 `NativeScalarSelection`。逻辑名为 `LAMBDA_INDEX`，两个实现的最后一步都是 CAST。对同一个原始 BIGINT 值 1，DuckDB NONE 模式的 `LambdaIndexSubtractOne` 输出 0，DuckDB SPARK 模式的 `LambdaIndexDirect` 输出 1。真实列表的首元素在两种模式下都映射为 0。这个局部参数不开放按 SQL 名字查找，完整表达式负责保存和恢复。

- 原生 `BindBinaryFloatingPoint` 对浮点除法和浮点取余优先应用 IEEE 行为。关闭 IEEE 时按除零配置报错或返回 NULL。
- `BindDivisionByZero` 对整数取余和整除按除零配置绑定。`DecimalModuloResolveTypes` 将 DECIMAL 放宽到 DOUBLE 时仍沿用原重载的除零策略。只能根据原始重载识别实现，恢复时在同一进程内单独核对原生计算和选择回调，计算内核不一致时拒绝。
- 对照 DuckDB 的 `src/function/function_binder.cpp`、`src/function/scalar/operator/arithmetic.cpp` 和 `test/sql/function/operator/test_division_by_zero.test`。项目验证入口为 `spark_command_exec`、`catalyst_query_ingress`、`catalyst_query_type_coercion`、`catalyst_division_type_coercion` 和 `catalyst_integral_division_type_coercion`。

**统计聚合的选择与状态资格**

[统计聚合](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)在绑定时为 CORR、COVAR_SAMP、VAR_SAMP、STDDEV_SAMP、SKEWNESS 和 KURTOSIS 选择原生实现。普通和窗口 CORR 共用同一入口。非 NULL 布尔字面量优先，绑定后只保留两个数据参数。既有描述符如 `skewness_pop` 和 `kurtosis_pop_nan` 在绑定入口解析为逻辑函数和显式策略，保留原参数个数和空输入结果。定义另外保存逻辑函数和策略域，恢复时重选原生入口并校验原有状态身份。诊断从同一选择表取值，不按物理名字反查。省略策略时，Spark 选择单对返回 NULL 的 `main.corr_null`，PG 和未标记查询沿用单对返回 NaN 的 `main.corr`。内部 C++ 调用省略策略时也按此表选择。Spark CLI 仍显式传 true，保留旧描述符。该选择独立于除零策略，不提供新的统计配置项。EXPLAIN 例如 `udf logical=CORR physical=main.corr_null kernel=Aggregate inputs=DOUBLE,DOUBLE`。

分组键沿用原生准备结果。COLLECT_SET 内部按原始值生成成员键，无法应用额外的字符串比较变换。绑定时递归检查字符串叶子，显式排序规则或需要变换的会话默认规则均拒绝。COLLECT_LIST 不做集合去重，不受此限制。

[状态资格](../../modules/query/native_planning/src/state_binding/aggregate_state_binding.cpp)从已认证的函数和导出状态恢复定义，在同一环境中用类型槽绑定 `combine_aggr` 和 `finalize`，要求分别返回原状态类型和投影前的原生结果类型。缺少回调、签名不匹配或无法恢复时拒绝。内部定义身份 v2 包含方言和逻辑角色，REGR_COUNT 与双参数 COUNT 即使共享状态布局也不能互换。未修改 Task 协议，未放宽部分聚合、顺序或跨 Task 合并限制，未开放通用 UDAF 注册。

上游依据为 Spark 4.0.1 的 `Corr.scala`、`collect.scala`、`interfaces.scala`、`AggUtils.scala` 和 `DataFrameAggregateSuite.scala`。沿用绑定期确定统计策略、集合键要求二进制稳定、Partial 和 Final 分工。DuckDB 2.0.0 的 `src/function/scalar/system/aggregate_export.cpp`、`test_corr_state_export.test` 和 `test_corr.test` 覆盖状态重绑定与相关系数语义。Lemo 复用原生状态和本仓补丁中的单对策略，不移植 Spark 缓冲区。新增场景归 `catalyst_native_aggregate`、`native_aggregate_state_binding`、`catalyst_query_ingress` 和 Spark CLI，本地 Debug 回归通过。

DuckDB 2.0.0 的 `extension/core_functions/scalar/blob/encode.cpp`、`src/function/scalar/string/length.cpp` 和 `extension/core_functions/aggregate/algebraic/` 提供原生计算。对照上游 `encode.test`、`test_length.test`、`test_corr.test`、`test_stddev.test` 的输入与错误边界。Lemo 负责登记已支持的语义入口和复核冻结定义。Join 与 Shuffle 沿用 DuckDB 的 Hash 合同，对照 `src/execution/join_hashtable.cpp` 的首列 Hash 和后续列 CombineHash。

**比较策略**

方言在 `DialectProfile::comparison` 中选择 `ComparisonPolicy`。例如 `spark_rtrim_comparison` 使用 `ComparisonPolicy::shared(ComparisonKeyPolicy::RtrimSpace, NullOrderPolicy::Low)`。新增方言可直接复用同一声明。三个用途在编译期必须选择相同的键规则。只有这样，分桶和等值 Join 才能复用同一键，窗口并列与分组也能共享等价类。Hash 只用于路由，碰撞后仍需按键比较。

| 用途 | 读取策略的路径 |
|---|---|
| Equality | 等号、NULL 安全等号、IN、共享的 CollationKey |
| Ordering | 大小比较、ORDER BY、窗口排序 |
| Hash | 分组、去重、窗口分区和直接 Hash 路由资格 |

`Low` 表示省略 NULLS 时升序 NULL 在前、降序 NULL 在后。`High` 的顺序相反，现有方言尚未选用。Spark 两种模式共享 `Low`，显式 NULLS FIRST 或 LAST 优先，普通和窗口排序都把最终顺序保存在查询中。PG 和旧查询选择 `FromPlan`，直接消费已绑定顺序。普通等号遇 NULL 仍返回 UNKNOWN，NULL 安全等号把两个 NULL 视为相等，分组把 NULL 放入同一类，COUNT 参数中的 NULL 不计数。排序默认值不会改变这些规则。

完成规划的 EXPLAIN 用 `comparison_policy plain_varchar` 显示三类键的声明和 NULL 默认来源。该行描述方言对普通 VARCHAR 的策略，不能据此推断某列的显式 collation、最终 NULL 顺序或实际分桶数量。无需新增 Task 字段。依据为 Spark 4.0.1 的 SortOrder、DataFrameSuite、DataFrameWindowFunctionsSuite 和 DuckDB 2.0.0 的 collation_binding.cpp、bind_comparison_expression.cpp、vector_hash.cpp、test_default_collations.test。原生绑定和计算仍归 DuckDB。

**比较键与分桶。** [比较绑定](../../modules/engine/duckdb/src/semantic.cpp)、[排序](../../modules/engine/duckdb/src/order.cpp)、[分组](../../modules/engine/duckdb/src/grouping.cpp)和 [Join 键](../../modules/query/native_planning/src/catalyst_binding/catalyst_collation.cpp)通过 `apply_native_comparison_key` 使用同一查询环境。未标记、默认 Spark 和 PG 的普通二进制 VARCHAR 保留前导和尾随空格，`nocase` 不负责去空格。未实现 PG 定长字符填充。

Spark CLI 的 `lemo.sql.rtrim.enabled` 映射到独立的 SparkRtrim 标记。查询、环境 v3 和恢复检查沿用同一身份。参照 Spark 4.0.1 `CollationFactory`、`UTF8String.trimRight` 和 `CollationSuite`，只处理普通 VARCHAR 尾部的 U+0020。DuckDB 2.0.0 `extension/core_functions/scalar/string/trim.cpp` 的单参数入口会删除 Unicode Zs 类空格，因此使用 `RtrimFun` 的双参数入口 `rtrim(value, ' ')`，见 `test/sql/function/string/test_trim.test`。IN 在原生绑定前对每个操作数使用同一策略。直接列等值 Join、分组、SELECT DISTINCT 和查询 ORDER BY 通过 `CollationKey` 生成 BLOB，使用原有计算键投影和分区资格校验。普通 DISTINCT 经 `ReplaceDistinctWithAggregate` 使用与分组相同的准备键和原值代表；INTERSECT 和 EXCEPT 保留直接键限制。分组后通过 `First` 取组内某个原值，具体拼写不保证固定。该开关不为嵌套字符串或其他函数引入通用 collation 支持。排序方向、NULL 位置、普通与 NULL 安全等号、分组代表值分别由原算子决定。

普通 VARCHAR 的聚合 `MIN/MAX` 依排序策略选择物理实现。启用 RTRIM 时，[极值绑定](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)保留一个逻辑参数，按 `Ordering` 生成与排序一致的 BLOB 键，复用窗口和分组都已接受的 `arg_min_null(原值, 键)` 或 `arg_max_null(原值, 键)`。与 DuckDB 为 collation 选择的 `arg_min/arg_max` 相比，这两个实现允许原值为 NULL，但同样跳过 NULL 键。键和原值引用同一确定性输入，键必须传播 NULL，因此 NULL 原值不会胜出。原生状态同时保留获胜原值与键，窗口也使用相同的绑定。跳过 NULL，空输入或全 NULL 返回 NULL，键相同可返回任一获胜原值。保留顺序敏感属性。未启用转换或类型显式指定 collation 时仍由 DuckDB 绑定原生极值。该规则限于聚合，不涵盖标量 `LEAST/GREATEST`。

依据为 DuckDB 2.0.0 的 `src/function/aggregate/distributive/minmax.cpp` 中 `BindMinMax`、`extension/core_functions/aggregate/distributive/arg_min_max.cpp` 及 `test/sql/aggregate/aggregate_state_export/` 下的 `minmax_export_state.test`、`arg_min_max_export_state.test`。Lemo 在绑定阶段准备方言键，DuckDB 负责状态导出、合并和最终取值。`catalyst_native_aggregate` 覆盖直接计算、状态往返和分组合并。`spark_sql_session` 的 `binary_comparison_domain`、`rtrim_comparison_domain` 用尾空格与制表符核对排序、聚合、窗口及物理选择。

<a id="rtrim-count-distinct"></a>

开启 RTRIM 时，普通 VARCHAR 直接列上的单列 `COUNT(DISTINCT k)` 在[聚合准备](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)中校验原 COUNT 绑定，再将 COUNT 绑定到保留 NULL 的 CollationKey。沿用 [AggUtils](../../modules/query/execution/src/aggregate/agg_utils.cpp) 的局部去重、按键交换、全局去重和计数阶段。NULL 不计数，空串与仅含普通空格的字符串仍构成一个非 NULL 键。普通 COUNT 和分组代表值读取原列。该适配限于未带 FILTER 的单列参数，不改变多组 DISTINCT、元组计数或窗口 DISTINCT 的准入。Spark 4.0.1 的 AggUtils.planAggregateWithOneDistinct 与 Count 使用去重后的属性和原生 NULL 判定。DuckDB 2.0.0 的 CountFunctionBase 和 function_binder.cpp 在 DISTINCT 下准备排序规则键，参见 test/sql/collate/count_distinct_collation.test。这里按 Lemo 冻结的方言生成 BLOB 键，去重仍由分布式计划完成。

[窗口绑定](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_analytics.cpp) 在提取 PARTITION BY 和窗口 ORDER BY 参数时按同一策略准备普通 VARCHAR 键。相同的确定性表达式共享子投影中的 BLOB 槽，原列仍供窗口参数和输出使用。分区分布、排序和 RankLike 内部顺序引用这些槽，RANK 和 DENSE_RANK 按完整排序元组识别并列。参照 Spark 4.0.1 的 WindowExecBase、RankLike 和 DataFrameWindowFunctionsSuite，局部窗口沿用 DuckDB 2.0.0 的 window_boundaries_state.cpp 和 window_rank_function.cpp，见 test_window_order_collate.test 与 test_dense_rank.test。保留原有 Shuffle 完整性和原生绑定恢复检查。

`native_direct_hash_key` 对输入槽做零行原生准备。只有无需转换、序号和类型都未变的槽才能直接参与 Hash。转换后的 Join 键沿用 `CollationKey` 的 BLOB 表示。已准备的 VARCHAR 分组键须由[实际输入](../../modules/query/spark_task/src/aggregate.cpp)沿 Project、聚合等节点追溯到可恢复的原生分组调用，避免重复应用 collation。[Hash Exchange](../../modules/query/spark_task/src/native_rdd.cpp)核实生产端路由。[分区 Join 编译](../../modules/query/spark_task/src/native_rdd_planning_compile.cpp)在核对两侧有序 Hash 合同后，以实际编译会话复核共同的字符串域。窗口也复核继承的 Hash。消费端重新按 SQL 值比较的 VARCHAR 不能借用其他算子的分组准备证明。未经证明的直接路由须在规划时另选合法路径或拒绝。完整单分区 Join 不需要分桶证明。Hash 聚合的合并能力、状态布局、代表值仍按原合同校验。

上游对照采用 Spark 4.0.1（`29434ea766b0fc3c3bf6eaadb43a8f931133649e`）的 `RewriteCollationJoin`、`CollationSuite`、`HashPartitioning.partitionIdExpression` 与 `EnsureRequirements` 的键准备和双侧分区兼容要求。Lemo 继续使用 DuckDB 的比较键和向量 Hash，桶号不承诺与 Spark Murmur3 相同。DuckDB 的 `collation_binding.cpp`、`bind_comparison_expression.cpp`、`vector_hash.cpp` 和 `test_default_collations.test` 提供原生依据。[重写用例](../../modules/query/catalyst/tests/rewrite_collation_join_test.cpp)对照 SQL 的 NULL 安全比较与实际 BLOB Hash，[分区用例](../../modules/query/integration/tests/native_gather_rdd_execution_test.cpp)对照 Spark 和 PG 标记下二进制字符串 Join 与单机结果。自动改写任意表达式键、跨 Worker 非二进制排序及完整方言兼容均不在该范围内。

[跨算子回归](../../scripts/spark_sql_session_cases.py) 的 `binary_comparison_domain` 和 `rtrim_comparison_domain` 使用同一组 12 行输入，按预先列出的有序等价类分别核对逐对比较、等值 Join、GROUP BY、SELECT DISTINCT、ORDER BY、窗口分区和并列排名。NULL 在普通等号下返回 UNKNOWN，在分组与窗口中属于同一类。用例核对 EXPLAIN 中窗口读取两桶 Hash 交换的计划，并独立执行 SQL 检查结果。计划断言不证明任务最终落在哪个 Worker。

正式 C++ Spark 入口在分析前固定查询连接，全部已记录设置显式写入 SESSION。连接借用及快照恢复核对环境漂移，NativeLogicalPlan 的复制保留环境身份。查询级 RDD 服务为后续编译和 AQE 会话继承该环境。

原生 I/O 载荷 v2 携带该环境，Task 外层字段和算子格式编号不变，旧内部载荷 v1 拒绝。Worker 在原生类型绑定和计划恢复前安装并核验环境，只使用 SESSION 设置；同一执行连接或组合区域不能混合环境。安装中途失败的连接附件保持不可用，不回退默认值继续执行。区域辅助连接、最终执行连接及原生图复制沿同一环境；重试使用原片段字节，不重新读取机器默认值。

固定源码依据为 DuckDB 2.0.0（归档 SHA-256 与 bootstrap pin 一致）的 `BoundFunctionExpression::Deserialize`、`FunctionSerializer::Deserialize`、`PhysicalSet::SetVariable`、设置作用域与回调、`ClientContext::RunFunctionInTransaction`，以及 `LambdaExecuteInfo` 的执行期 dialect 读取、`BindDivisionByZero` 的回调选择和 `JoinHashTable` 对单行 Join 策略的读取；核对 `dialect_compatibility_mode.test`、`transform_with_index.test`、`test_division_by_zero.test` 和 `test_correlated_subquery.test`。保留原生函数恢复、设置校验和向量执行，仅增加查询级固定及交接，不增加计算内核或全局设置权威；未运行上游测试。

测试入口按实际边界区分。`spark_sql_dialect` 验证 SELECT、INSERT 从解析到编码的标记，`native_query_contract` 和 `native_analysis_contract` 覆盖协议和分析请求，`native_read_planning` 核对后续编译及 Task 片段，`native_mapped_required_read` 覆盖复用时的环境匹配。`native_semantic` 覆盖环境漂移、独立会话、全局默认变化、并发 lambda 索引、旧快照拒绝及安装失败围栏。`spark_command_exec` 用同一个原生取余 UDF 对照零除策略和跨策略恢复拒绝。`native_fragment_network` 覆盖区域执行、同 Worker 不同环境和跨 Worker Attempt 重试。`native_hash_rdd_execution` 与 `native_aggregate_rdd_distinct_rewrite` 分别核对直接键拒绝和已准备键的合法路径。实际验证范围以对应制品的 runner 报告为准。完整函数目录/扩展/UDF 部署身份、全部语义设置、query/transaction 稳定值与完整 frontend 配置传递仍是剩余范围。

native 构建身份由 common/native_engine_identity.hpp 维护；固定 v2.0.0 的已有扩展包括：通过 [0006 补丁](../../patches/duckdb/0006-precise-unary-math.patch)增加 core_functions Expm1/Log1p，并通过 [0007 补丁](../../patches/duckdb/0007-stable-hypot.patch)增加稳定 Hypot，并通过 [0008补丁](../../patches/duckdb/0008-decimal-round-bind-state.patch)保留Decimal舍入的原始类型/scale绑定状态，通过 [0009补丁](../../patches/duckdb/0009-decimal-round-null-precision.patch)允许原生NULL precision类型推导，通过 [0010补丁](../../patches/duckdb/0010-string-predicate-collation-serde.patch)恢复contains/starts_with已准备的collation参数树，并通过 [0011补丁](../../patches/duckdb/0011-bit-length-blob.patch)复用原生字节内核增加bit_length(BLOB)重载。沿 numeric.cpp 的 Exp/Ln、BindIEEEFloatingUnary 与原生 FunctionSerializer；函数元数据经固定 scripts/generate_functions.py 生成声明和注册表，autoload 索引同步补齐。没有框架侧值计算或新 Task 消息布局。补丁和构建配方纳入依赖包 fingerprint；旧只读包保留，新包单独准备，旧 native 身份按既有 build 检查拒绝。开发制品仍须统一重建，不能跨版本复用已封存片段；不意味着已经部署或完成完整 BindingEnvironment。精度、IEEE 与跨实例恢复验证归 [UnaryMath owner](catalyst-expressions.md#unary-math)及[RoundBase owner](catalyst-expressions.md#round-base)。

源码依据为固定 DuckDB v2.0.0 的 function_binder.hpp/.cpp、bound_cast_expression.hpp、bound_function_expression.cpp、function_serialization.hpp 与 ExpressionExecutor；沿用原生重载、bind data 导出/重绑、局部执行和异常，不复制计算内核。新入口 native_semantic 覆盖生产上下文销毁后的输入批次与正则绑定数据执行、DECIMAL SUM 状态定义恢复、CAST/TRY_CAST、NULL、易变拒绝及篡改合同；聚合状态定义恢复不证明分布式 combine/finalize 已接通新 LP。实际结果以对应 runner 报告为准。

<a id="native-grouping-keys"></a>
### 原生分组键准备与代表值

[prepare_native_grouping_key](../../modules/engine/duckdb/src/grouping.cpp) 在固定 DuckDB 上对原生表达式调用 ExpressionBinder::PushCollation，并用零行原生 hash dispatch 检查准备后各嵌套类型。返回完整原生键和 requires_representative；不执行用户表达式或数据，不生成自制 normalize/hash kernel。原有 native_grouping_type_supported 的比较绑定、类型资格及 INVALID_TYPE→不支持边界保留，键准备共用该实现；资格不等于表达式语义定义或分布证书。聚合规划只把可追溯到实际已准备分组表达式的标量槽作为规范化键，直接核对其 Hash 类型。Partial 和 Final 绑定继续从实际子树核验键的位置、身份及准备来源。

实际核读固定 DuckDB v2.0.0 `BindSelectNode` 分组正文：先复制原始表达式，再 PushCollation；需要 collation 时以准备后表达式分组，并额外绑定原生 first(original)，把选出值映射到该原值聚合。因而准备后的键不能直接替代用户选出的原始分组值。显式/默认 collation 和嵌套 collation 都需消费该事实；[prepare_native_aggregate_grouping](../../modules/query/native_planning/src/catalyst_binding/catalyst_aggregate.cpp)在分组需要转换时使用 ApplyFunctionExpression 或 CollationKey 承载计算键，以 first(original) 替换结果中的分组引用。代表值改写在已有 AggregateExpression 处停止，不改动其参数或 FILTER。[RTRIM 单列去重计数](#rtrim-count-distinct) 有独立的参数准备逻辑。分组引用直接命中输出属性时重建同 name/ExprId/qualifier/metadata 的 Alias，外层表达式则保留原 Alias。重复等价键复用同一计算定义，已准备的 key 标记避免二次改写。输入要求已解析并先经 PullOutNondeterministic；原 child/hint 保留。该适配是后端必要语义准备，不是可选性能规则。默认 native Planner 在 Aggregation 提取 PhysicalAggregation 前调用后端 prepare_aggregate，随后仍沿原 AggUtils 批次拆分；不插入 Optimizer 批次。非 NULL 分组值以 KnownNotNull 包裹其代表值引用，依据是每个已产生的键组非空；普通 First 的空全局结果仍可为 NULL。仅处理普通 Aggregate；grouping sets 缺省键所需的 CASE(NULL key, NULL, representative) 尚未实现。

在既有标量传输域内，默认 collation 对 plain VARCHAR 的键转换在 Project 中执行一次，Partial/Shuffle/Final 使用其实际输出；后继类型仍为 VARCHAR 时须沿 Project、分组输出和身份保持传输追溯原生 callable，并恢复校验当前绑定环境，不能再次按会话 collation 处理。Partial 的 First(false) 必须无 DISTINCT/FILTER，且参数是该实际准备键的原表达式；PartialMerge 与 Final 逐函数沿实际 producer 继承所依赖的当前分组槽，核对同一原函数、保留该 canonical key 和完整键/状态布局；单组 DISTINCT 的原两次 PartialMerge 也保留此证明。不增加阶段、Task wire 或状态值存储。此证明与 RewriteDistinctAggregates 的 gid=0 singleton First(true) 分开，不开放普通无证明 First。现有 native type/annotations/IO 门禁继续生效；显式带 collation 的业务输出/状态、嵌套键、除上述 RTRIM 单列去重计数外的 DISTINCT 参数转换、Expand 重写后 collation 业务键与 gid singleton 的等价关系、分组集扩展不由本批开放。

独立源码依据为 Spark 固定 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 SparkStrategies.Aggregation 与 collation/CollationSuite 分组用例，以及 DuckDB 固定 v2.0.0 源归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）的 bind_select_node.cpp 分组/First 构造、test_collate_case_insensitive 与 test_collate_and_grouping_sets。采用原阶段拆分和原值恢复，计算及状态合并交给 DuckDB；没有搬入 Spark 的 binary UnsafeRow 或 JVM buffer。`native_aggregate_rdd_distinct_rewrite` 覆盖默认 Session→RDD→EP、多 map/完整 reducer、普通两阶段及整数 DISTINCT 四阶段、NULL/空输入、任意原值代表、输出名称和宽度，以及原始/伪造键、FILTER 和错误 First 资格拒绝。`catalyst_native_aggregate` 另行核对带 metadata 的非空分组引用在准备后保留输出身份和非空约束。关联验证入口见[查询语义环境的固定与执行交接](#查询语义环境的固定与执行交接)。

固定 `common/types/hash.cpp` 的 FloatingPointEqualityTransform 已在 Hash<float/double> 内统一负零及 NaN 位表示，`vector_hash.cpp` 沿原生 nested vectors 递归哈希并处理 NULL。Spark `NormalizeFloatingNumbers.scala` 的 UnsafeRow 预处理不能照搬成另一套 DuckDB 值计算。读取原生 `nan_aggregate.test`、`nested_nan.test`、`collate_nested.test` / `collate_distinct_aggregate.test`；上游 suite 未运行。

[duckdb_semantics](../../modules/engine/duckdb/tests/semantic_test.cpp) 用真实 DataChunk/ExpressionExecutor 执行准备后键，经 VectorOperations::Hash 比较已知等价样本，并把相同输入交真实原生 GROUP BY 检查组数。覆盖不同位模式 NaN、FLOAT/DOUBLE 正负零、NULL、含 NULL 的 LIST、STRUCT、显式/默认 nocase 及默认 collation 下的嵌套 STRUCT。只证明固定引擎的局部键合同；未证明完整分布 hash 环境身份、跨 Worker Shuffle 或任意类型。永久 Aggregate 的适配另由 catalyst_native_aggregate 执行真实改写后的普通分组树，覆盖 Z/z 合组但输出保留首个原值、外包 Coalesce、NULL/空输入、FILTER 原树及结果、默认 collation 陈旧拒绝和新实例恢复；测试中的完整树 lowering 是夹具，不能当成生产 Task backend 已接通。实际运行状态以 runner 报告为准。

<a id="native-aggregate-facts"></a>
### 原生聚合事实与状态恢复边界

`native_aggregate_properties` 沿既有独立 DuckDB 语义服务检查真实 BoundAggregateExpression：返回绑定后的参数类型、结果/求值属性、函数 stability/error 声明、order/distinct dependency、combine callback 是否存在，以及 DISTINCT/FILTER/ORDER BY 标记。绑定可以消费参数、插入转换或保留常量及 bind data，因此参数事实来自绑定后的 children，不从 SQL 名字或调用前类型推测。该结构不是 Hash 聚合或分布式合并资格证书，也不是新 Task 协议。

固定 DuckDB v2.0.0 `planner/expression.cpp` 中默认 IsConsistent/CanThrow 只检查孩子；`bound_aggregate_expression.cpp` 对聚合只特别覆盖 IsVolatile/IsFoldable/PropagatesNullValues。通用 `native_expression_properties` 因此还通过固定 ExpressionIterator 检查合法绑定树及包装下的原生聚合（SQL binder 禁止嵌套聚合），合并函数 stability；CONSISTENT_WITHIN_QUERY 不能作为环境无关的一致事实。聚合 init/update/combine/import/finalize 的完整无异常证明尚不存在，聚合及其包装表达式的 can_throw 保守 true；单独读取函数 error 声明也不能推定所有 callback 不抛错。order dependency 单独保留，不能与 stability 合并成同一个布尔资格。既有内部快照恢复继续按当前事实重证；陈旧事实不符会拒绝，不放宽原检查。

实际核读固定 `function_binder.cpp` 的聚合重载/转换、`bound_aggregate_expression.cpp` 的序列化恢复、`scalar/system/aggregate_export.cpp` 的状态布局/常量参数、export/import、combine/finalize 与 ordered wrapper 恢复。原生状态类型保留 AGGREGATE_STATE alias、函数/参数及常量身份，不能降为无身份 BLOB。EXPORT_STATE 要求 combine 及原生状态能力，但不证明 DISTINCT 跨分区去重、有序/tie 合同、Hash 实现或完整 BindingEnvironment。

[native_aggregate_semantics](../../modules/engine/duckdb/tests/aggregate_semantics_test.cpp) 对照固定 `test_combine_aggr.test` 的分组、NULL/空输入与 restart、`test_state_export_string_agg.test` 的不同 separator 拒绝，以及 `test_aggregate_state_bind_data.cpp` 的 bind data 责任。测试分别检查真实绑定事实及元信息反例、生产实例销毁后在新实例恢复原生 string_agg 状态定义、生产实例关闭后新实例打开同一临时 DuckDB 数据库并读取原生持久化的 AVG/SUM/COUNT 状态，由 DuckDB combine/finalize 与直接 SQL 逐值比较；临时数据库在夹具结束后清理。没有 C++ 聚合计算或行值 serde。

该测试还保留实际 DISTINCT 反例：两个分区各有同一个值 2，局部 SUM(DISTINCT) 状态直接合并为 4，而全局 SUM(DISTINCT) 为 2。这说明分布式 DISTINCT 必须先由规划去重，不能凭导出成功跳过 AggUtils/RewriteDistinctAggregates 的前置合同。[原生 Max/First/Count/Sum 描述](catalyst-expressions.md#native-aggregate-functions)进一步验证恢复定义的实际聚合执行、派生 key 和状态合并。此处是相同固定引擎、内置函数、原生持久化存储和独立实例的局部恢复证据；不等于跨 Worker Shuffle、任意扩展/UDF、全 BindingEnvironment 或正式 PG 新规划链已经闭合。实际运行状态以本次 runner 报告为准。

### 永久表达式的局部原生编译

[接口](../../modules/query/native_planning/include/lemo/native_planning/catalyst_expression.hpp)与[实现](../../modules/query/native_planning/src/catalyst_binding/catalyst_expression.cpp)归独立 `lemo_catalyst_duckdb`，仅链接永久表达式库和独立 DuckDB 语义库，CMake 禁止其反向依赖旧全局 planner、executor 或角色实现。源码位于 native_planning 适配目录，不消费旧全局关系规划器；include 所有者因此允许该适配目录引用 catalyst，树与纯 DuckDB 语义库的依赖方向不变。

CatalystExpressionCompiler 借用调用者的 DuckDB Connection，并持有固定 AttributeSeq 输入快照。compile 要求表达式已解析，先按 [BindReferences](catalyst-expressions.md#boundreference-与局部槽位绑定) 冻结槽位，再递归生成一棵 DuckDB 原生表达式。当前 Literal→BoundConstantExpression、BoundReference→BoundReferenceExpression、Alias→子表达式加原生别名、And/Or→BoundConjunctionExpression、IsNull/IsNotNull→BoundOperatorExpression、Coalesce→原生 OPERATOR_COALESCE，If/CaseWhen→BoundCaseExpression（缺省 ELSE 为同类型原生 NULL），GetStructField→局部绑定的 struct_extract_at，GetArrayStructFields→直接构造的原生 list_transform/lambda，ArrayTransform→[逐层捕获与索引适配的原生 list_transform/lambda](catalyst-expressions.md#array-transform-native)，GetMapValue→局部绑定的 map_extract_value，Empty2Null→原生单次求值 invoke/strlen/CASE，EqualTo/EqualNullSafe/LessThan/LessThanOrEqual/GreaterThan/GreaterThanOrEqual/Not→带原生 collation 准备的比较与原生 OPERATOR_NOT，Cast→经原生事实验收的 CAST/TRY_CAST，GetArrayItem→独立语义库的原生 invoke/lambda/CASE/list_extract 组合，详见[数组索引适配及限制](catalyst-expressions.md#普通数组索引的原生差距)。检查槽位范围、输入/声明类型及原生返回类型的一致性，不把类型不符修成隐式 Cast，不调用 SQL Parser 或全局关系 Planner。

公共递归入口负责保持布尔上下文、词法捕获和原生结果类型校验，具体表达式按类别进入独立编译函数，使各类绑定临时变量只占用各自调用帧。参考固定 Spark 4.0.1 的 [Expression.genCode / doGenCode](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Expression.scala#L187-L226) 分工。Lemo 仍生成 DuckDB 原生表达式，保留现有绑定、求值顺序和失败语义。

原生分析和优化校验各自按后序访问。依据 Spark 4.0.1 [Join.computeOutput 和 SubqueryAlias.output](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala#L564) 的列顺序和限定名语义，单次只读校验最多保留一个 Inner 或 Cross Join 的可见输入。每侧须为输出已固定的 DataSourceRelation、DataSourceScanRelation、LocalRelation、直接包装这些叶子的 SubqueryAlias，或本次已取得的同类 Join 输出。父节点仅在子对象身份一致时取用一次。其他输入重新读取输出，外连接仍由 Join 计算 NULL 扩展。所有表达式、来源和类型继续逐项检查，公开 output()、规则改写与后续校验不共享此状态。现有追踪的 native_read_validation 事件以 join_output_reuses 记录取用次数。见[读校验测试](../../modules/query/native_planning/tests/optimizer_read_test.cpp)。

[ReadChecks](../../modules/query/native_planning/src/catalyst_ingress/catalyst_read_checks.cpp) 在单次聚合参数校验中，可将已经成功编译的同一根表达式直接交给调用方。每个参数使用独立的局部所有权，沿用同一编译器和输入槽位。递归子节点不继承输出位置，子查询仍按原边界延后，未取得根对象时照常编译。校验失败直接传播，后续调用重新检查。原生 FILTER 对异常、易变性与一致性的检查以及分析、优化前后的校验均保留。该交接参考 DuckDB 2.0.0 的 `bind_case_expression.cpp` 与 `BaseSelectBinder::BindAggregate` 对已绑定子表达式的所有权转移，仅用于 Lemo 的原生准入检查。根参数、嵌套条件及全 NULL 输入的结果对照见 [conditional_argument_roots](../../scripts/pg_native_query_aggregates.py)。

evaluate_constant 先执行同一编译，再复用独立语义服务的 foldable/consistent/volatile 准入和 DuckDB ExpressionExecutor。普通算子之间没有导出/导入/行值编解码或物化；编译不接管输入数据、内存与 spill。当前仅支持上述描述，缺失输入、未解析节点、尚未降低的 OuterReference 和不支持的具体表达式明确报错，没有旧 Planner 或 Gather 回退。

`catalyst_duckdb` 只链接新适配库，用真实 DuckDB 批次验证同名不同 ExprId 的混合 Boolean/VARCHAR 输入、NULL 检查/别名、常量叶子求值、Coalesce/If/CaseWhen 的按行短路与变量长度/嵌套结果、STRUCT/TUPLE 按位置字段抽取、名称解析后的数组结构字段及原生长列表/选择向量、动态 Map 键和嵌套结果，以及缺失/越界/类型不符/未解析/相关引用拒绝。它证明永久表达式到原生局部表达式的接缝，不是完整 Task、Shuffle/表读写、PG、常量折叠规则或全部 SQL 已贯通。Coalesce/If/CaseWhen 的值侧当前只接受定型后同类型孩子；旧分支测试的原生 CAST 注入不作为正式节点证据；[catalyst_cast](../../modules/engine/duckdb/tests/cast_test.cpp) 单独验证正式描述的原生绑定、转换与分支行为。函数/聚合/窗口、完整 Analyzer coercion 和 BindingEnvironment 仍待接入；返回原生定义及连接生命周期按调用者会话管理。

`bind_order` 对 [SortOrder 描述](catalyst-expressions.md#排序描述与满足关系)执行类型槽位上的 collation 准备与零行原生排序内核分派，产出类型能力事实；不求值用户表达式。`compile_order` 要求描述已解析且事实匹配，编译主键后重新准备/核对原生类型，返回带显式方向/NULL 顺序的 BoundOrderByNode；等价项不执行。测试覆盖四种修饰符、nocase 与若干复杂类型门禁，尚无物理 Sort/完整 Task 或所有类型与数据的运行证明。绑定身份和跨实例重建仍待完整 BindingEnvironment 接入，排序描述不作为 scalar 求值。

[三类排名窗口的独立原生出口](catalyst-expressions.md#ranking-window-functions)返回带完整partition/order/required ROWS frame的slot-based BoundWindowExpression，实际调用FunctionBinder并核验固定builtin；它不进入scalar compile/evaluate_constant，调用方须按child bindings重定位后接原生Window。限定LogicalWindow夹具已有，生产WindowExec/Task与其它窗口族仍未接。

<a id="自有-lp-的首条执行链"></a>
### 规划入口与原型退役

早期小型 LP 原型及其专用开关、编译分支和三项专属测试已移除。当前 Master 装配 Spark 读规划应用，受支持的查询经永久 Catalyst LP 进入规划与编译。入口见 [Master 装配](../../modules/application/src/cluster.cpp)和[查询准备](../../modules/query/integration/src/query_preparation.cpp)。原型覆盖过的 SQL 组合仍须按当前入口逐项验收。

退役测试中的 NULL/重复/空输入、混合类型与可失败 Join 键、Partial/Final 与关闭状态优化、HAVING、计算分组键及 Join→Aggregate 场景仍是后续迁移验收的行为依据；各能力的当前支持和验证范围归对应 Spark 参考及[能力矩阵](../development/capabilities.md)。原型历史结果不计入永久框架的验证证据。共享来源绑定、DuckDB 语义服务、原生片段与既有分布式执行基础继续保留。

<a id="3-pg-入口及多前端"></a>
### PG 入口及多前端

PG 和 [Spark CLI](../../modules/frontend/spark_sql/src/cli.cpp) 分别完成前端解析与授权检查，以 NativeQuery 交接查询语义。Spark CLI 取得来源绑定后调用 bind_query，读请求通过 submit_plan 提交，写入、描述与 EXPLAIN 各走对应入口。下文的 rewrite、PlannedStmt 和 Portal 只涉及 PG。
<a id="31-主要接入点"></a>
### 主要接入点

PG 17.4 的 `postgres.c` 中，`pg_analyze_and_rewrite_*` 先分析再调用
`pg_rewrite_query`；`pg_plan_query` 随后调用 `planner()`。
`lemo_pg_plan_business()` 从该入口接收改写后的 Query，在权限和形状检查后导出 owned 查询描述；业务计算不生成 PG 物理树。

保留 PG rewrite 是为了不绕开已采用的查询展开及权限语义；视图、规则、RLS、
多 Query 改写等逐项核定准入，不因改入口自动开放。直接 Query 导出不能宣称恢复了
PG analyze 已折叠或拒绝的原表达式。

<a id="32-两个编译时机一个语义实现"></a>
### 两个编译时机、一个语义实现

- **分析及 Describe：** 现有 post-parse-analyze 接口在 PG rewrite 前触发。
  继续用于保存原始 ACL/函数依赖及在缓存结果类型冻结前协调公共定型。
  不能用这份早期 Query 替代改写后最终 Query；支持 rewrite 的形状须核验前后签名。
  公共分析不派发计算任务，不选择 Worker，也不读取业务行。
- **规划入口：** 从改写后的 Query 构造最终查询描述，复核签名与能力；不调用业务
  `standard_planner`。保留 PG 所需的外部 PlannedStmt/缓存承载对象，但它不是计算计划。
- **Portal/Execute：** 缓存模板不写入参数值、运行句柄或 Worker 身份。
  Bind 保留协议解码及 Portal 私有参数；首次 Execute 固定一次执行读取上下文。
  在该上下文下绑定/刷新来源并生成可执行分布式计划，后续取批沿用同一查询。
  缓存的结果签名若因 Schema/函数/配置变化失效，按明确合同重分析或拒绝。

跳过 PG planner 必须补回关系/函数依赖、失效、target list/结果签名、statement tag、
参数描述和 Portal 所需字段，并保留现有 `ExecCheckPermissions` 及执行期复核。
`PlannedStmt` 的拷贝、缓存重建和外部载荷清理须覆盖；不能假定空 `planTree` 可直接满足
全部 PG 调用方。所需最小 core 补丁先按调用者审计，禁止回退业务 PG Executor。

<a id="33-adapter-输出与进程边界"></a>
### adapter 输出与进程边界

PG 通过专用 C 描述与 RPC 交接已改写的查询。字段引用保留作用域和位置，关联层级、CTE 身份、显式 CAST、聚合 FILTER、窗口及排序截断按各自支持的形状传递。展示名不用于重新推断绑定，PG OID 不充当公共函数 ID。版本、大小、深度及作用域校验见 [frontend–master 协议](protocols/frontend-master.md)。

Master 从 NativeQuery 构造 Catalyst LogicalPlan，局部类型与表达式绑定调用 DuckDB 语义服务。PG backend 无需加载 DuckDB 计算运行时，其他前端也无需构造 PG Query。进程间不传递 Binder、ClientContext 或 PG 运行句柄，不重新解析拼接的业务 SQL。

早期入口选型曾考察 DuckDB 的 QueryNode 序列化。QueryNode 提供 Serialize/Deserialize，SQLStatement 基类没有同等的通用接口。前端交接使用上述查询描述，Task 内局部计划另见[原生片段传输](#7-原生片段传输)。

<a id="34-语义与权限"></a>
### 语义与权限

PG 先做的名称解析和权限处理可保留；函数/运算符转换必须核对参数、返回值、NULL、
排序规则和错误合同，不能仅按同名映射。PG 隐式 CAST 与用户显式 CAST 需可区分。
PG 过早拒绝、折叠或内联造成的缺口，需要前端更早的有限适配；不能靠后置 Binder
恢复。原 SQL、参数和来源类型保持，现有兼容例外逐项登记，不借改造静默改语义。
其他前端必须提供其身份和授权路径，不因接入 DuckDB Binder 获得 PG 权限。

无固定 typmod 的 NUMERIC NULL 在原生分析期间沿已有 `__lemo_native_analysis_numeric` 空 lexeme 路径生成待推导 NULL，由固定 DuckDB Binder 选择 CASE/COALESCE 的公共类型；不会因桥接默认 `DECIMAL(38,0)` 而把同分支的 `DECIMAL(7,2)` 逐行舍入。仅调整 `plan_adapter.c::owned_expr_impl` 的分析输入；固定 typmod NULL、真实 CAST、RANGE 专用数值及最终结果定型继续走原有路径，不在 PP 猜测 scale，也不改变关系优化或执行算法。

源码依据为固定 PostgreSQL 17.4 的 `parse_expr.c::transformCaseExpr`、`parse_coerce.c::select_common_type` 和固定 DuckDB v2.0.0 的 `bind_case_expression.cpp::ExpressionBinder::BindExpression`；已读取 `test/sql/function/generic/case_condition.test`、`case_null_fill.test` 的分支/NULL 选择场景。lemo 只适配前端预定型的无约束 NULL，公共类型与分支 CAST 仍由原生 Binder 负责；未迁移 PG/DuckDB 类型算法，未运行上游测试。

<a id="4-规划接管的精确位置"></a>
### 规划接管的精确位置

全局规划由 C++ Spark 框架负责。以下区分读查询的实际入口和固定 DuckDB 接口的适用范围。
<a id="41-采用的入口"></a>
### 采用的入口

1. [查询准备](../../modules/query/integration/src/query_preparation.cpp)按请求固定来源。[读规划](../../modules/query/integration/src/native_read_planning.cpp)将目录、分片策略和统计输入交给 make_native_fixed_read_builder。
2. 普通路径调用 [build_catalyst_query](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp) 构造逻辑计划。若有可恢复的结果配方，先在本次 NativeReadSession 中尝试 bind_result_recipe，成功就复用并提前返回，未命中才构造逻辑计划。
3. NativeReadSession 持有此次 SQLConf 和 NativeSparkPlanRDDBackend。execute_plan 创建 QueryExecution，入口检查优化前的逻辑计划，后续按需分析、优化和物理规划。常规路径通过 to_rdd 交接，已固定的终端计划直接绑定后端并执行。

**DuckDB 接口对照。** 固定源码中 ClientContext::CreatePreparedStatementInternal 先调用 Planner::CreatePlan，参数就绪时调用 Planner::Optimize，再由 PhysicalPlanGenerator::Plan 生成单机物理计划。OptimizerExtension 的前后回调受优化开关影响，且不会自动停止后续物理生成，因此不能承担必需的分布式编译。

<a id="42-不直接使用-extractplan"></a>
### 不直接使用 ExtractPlan

`ClientContext::ExtractPlan(query)` 虽返回 LogicalOperator，却会先调用
`ColumnBindingResolver`。后者把 `BoundColumnRefExpression(table,column)`
替换为 `BoundReferenceExpression(position)`。切分前需要的是原有绑定身份，
因此该便利接口不是默认入口，也不采用 SQL 字符串往返。

`LogicalPlanStatement` 适合 Worker 提交已绑定、已规划的局部图，不能替代上游 Binder：
其 Bind 分支主要转移现有计划、设置类型和 table index；规划器还跳过普通查询的
去关联步骤。直接手造该图再期待 DuckDB 修复未绑定语义是不成立的。

<a id="43-优化分阶段"></a>
### 优化分阶段

- **全局关系优化**由 [ReadOptimizer](catalyst-rules.md#native-read-optimizer) 执行。启发式 Join 重排和[成本重排](catalyst-rules.md#cost-based-join-reorder)受查询配置、输入形状和统计条件限制。关闭可选规则时仍保留必要的分析收尾和语义降低。
- **分布式物理规划**由 SparkPlanner 选择物理节点，准备阶段落实分布与排序要求。Exchange 和输入输出约束见[分布式物理计划](../design/physical-plan.md)，Task 边界见[编译合同](../design/planning/compilation.md)。
- **Task 内计算**由 DuckDB 承担。[片段恢复](../../modules/query/native_fragment/src/task_region_restore.cpp)在局部上下文中重建输入和绑定。局部优化不得跨越 Exchange、改变已固定的来源或发布未经认证的访问能力。固定 DuckDB 的 Planner::Optimize 在关闭可选优化时仍须保留必需的聚合降低。

评估 partial aggregate、TopN、row-group pruning、late materialization、partitioned execution 和运行时 Join filter 时，应分别检查全局计划的输入要求与局部引擎可用的元信息。单机优化结果不能证明分布式网络成本最优。


<a id="native-local-relation-data"></a>
### LocalRelation 的原生列数据前置

[NativeLocalRelationData](../../modules/engine/duckdb/include/lemo/duckdb/local_relation_data.hpp)与[实现](../../modules/engine/duckdb/src/local_relation_data.cpp)归 lemo_duckdb_semantics。固定 Spark 4.0.1 LocalRelation.scala 的 data 是本地集合，newInstance 共享集合并仅替换字段身份，maxRows 取集合长度；该前置用固定 DuckDB 2.0.0 ColumnDataCollection 承接不可变、定型的本地数据。实际核读 DuckDB column_data_collection.hpp/.cpp 的构造/Append/扫描与 ResultEquals、data_chunk.cpp 的 Slice，以及 distinct_from.cpp 的 DistinctComparatorSelect/NotDistinctFrom。它不消费 Catalyst，不决定关系规划或 Task 分解。

构造时接收由调用方持有的 shared Connection、列类型及批次引用，通过 DuckDB Append 复制到 buffer-managed ColumnDataCollection；之后没有数据修改接口。传入批次的列数与包括 collation 的类型逐一核对，空批次也不绕过检查。Append 使用独立的原生引用对象以避免其 flatten 改写调用方的向量布局。存储对象声明在 owner 之后，保证其销毁早于 Connection/数据库上下文释放；caller 句柄退出后仍可读取。默认空集合保留类型，零列非空集合仍保留 tuple 数量。

for_each_chunk 使用独立 DuckDB scan state，回调只借用当前只读批次，异常直接传播。equals 先检查行数和完整类型，再按存储顺序对齐两个扫描的切片，逐列调用原生 NotDistinctFrom 计数。NULL 相等、NaN/正负零按固定原生比较；同 collation 的不同字符串仍按存储值比较，不把 SQL 的大小写等价当成相同数据。比较保留行顺序和重复次数，浮点不使用误差阈值。没有 GetRows/GetValue/逐值 Vector、BinarySerializer、SQL 解析或自有值比较 kernel。各扫描状态独立；当前构造后不变的对象通过并发扫描测试，不支持边读边追加。

DuckDB ResultEquals 不适合作为计划等价：它会 GetRows，使用近似结果比较，并包含无序比较分支；本接口不复用该测试比较函数。原生列集合本身是 LocalRelation 数据边界的必要存储，不用于普通 Task 算子之间的强制物化；这不是新的通用 Task I/O、Shuffle 格式或跨实例 bind data 恢复协议。

[duckdb_local_relation_data](../../modules/engine/duckdb/tests/local_relation_data_test.cpp)只链接独立语义库，用真实 DuckDB 生成批次、存储和比较，覆盖类型/列数拒绝、typed empty、零列 tuple、输入选择向量与批次释放、重复/顺序、近似浮点反例、NULL/NaN/正负零、字符串 collation、嵌套 struct/list/map/decimal、5001 行尾批次、四线程读取、回调失败及 owner 销毁。测试使用 SQL 生成夹具，生产实现不接收 SQL。正式 [LocalRelation/统计与 newInstance](catalyst-logical-plan.md#local-relation) 已接入永久规划库的只读数据合同；[catalyst_local_relation.cpp](../../modules/query/native_planning/src/catalyst_binding/catalyst_local_relation.cpp)归 lemo_catalyst_duckdb，单向组合规划库和原生数据服务并独立验证；本数据测试本身不证明其 LP 行为。[空关系传播的当前类型分支](catalyst-rules.md#propagate-empty)已另行接入；该数据夹具未验证[默认批次](catalyst-rules.md#optimizer-framework)或 Task 执行，也未生成 wire 数据或真实 Shuffle/表输出。

## 来源、字段与执行片段

### 固定来源的直接查询节点

来源解析继续核对固定 Schema、快照和文件/对象/空输入互斥；物理到逻辑列布局继续检查维度、唯一映射、类型及 NULL 性。连接级来源注册表持有物理合同、行数估计和[可靠列范围](optimizer-statistics.md#固定来源到-duckdb-的列范围交接)，连接级编译元信息只持有逻辑投影映射。查询 builder 直接构造 `TableFunctionRef`，固定限定到 `system.main` 的既有私有来源函数；外包 `SelectNode/SubqueryRef`，无布局时保持 `SELECT *`，有布局时按逻辑列序生成带明确内部来源别名的投影。外层 occurrence 继续使用原 block/input 别名和列别名，不创建临时视图，不复用可变 parsed/bound 子树。注册或构造节点不提前调用 Binder，正式关系绑定和完整校验保留；失败不发布执行图，重复端口注册及未注册来源仍拒绝。分析与执行共用该实现，不增加分析专用类型规则。

依据项目固定 DuckDB **v2.0.0** 源码包（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）：`TableFunctionRelation::InitializeColumns`、`ProjectionRelation`/`CreateViewRelation`/`ViewRelation` 构造及 `Relation::CreateView` 会预绑定或进入元数据 DDL；采用其 parsed 表函数、投影和子查询节点表示，沿原 Binder 完成类型/作用域解析。已读 `bind_table_function.cpp`、`bind_subqueryref.cpp`、`bind_basetableref.cpp` 的别名、VIEW_BINDER 隔离与相关引用检查，以及 `table_view_alias.test`、`test_view_alias.test`、`test_correlated_subquery_cte.test` 的正反例。新内部投影不包含用户表达式/CTE，函数与内部列显式限定；现有用户词法树和物化 CTE 边界不变，不把普通子查询宣称为通用视图替代。未执行上游测试。此步不改变实例创建/销毁、`CreateEmpty`、实例池、协议或跨请求缓存。

<a id="5-来源代理字段身份和执行边界"></a>
### 来源代理、字段身份和执行边界

<a id="51-来源元信息代理"></a>
### 来源元信息代理

规划连接中注册 lemo 来源代理，通过已授权的 Schema、固定来源身份和可用统计完成绑定。
不能创建空 DuckDB 表冒充业务数据：空表统计可能使优化器错误消除非空来源。
未知统计保持未知，不能置零；只有已核定可证明的布局才上报为分布/排序保证。
master 的扫描入口不执行数据计算，明确分离绑定期允许的元信息访问与任务期业务读取。

优先用可注册的 table function/必要 catalog 适配表达源扫描、Exchange 读取。
Source bind data 只引用固定来源合同；Worker 的读取端口再映射到已选中 Manifest。
所有需要反序列化的自定义函数均在相关规划/执行上下文中显式注册。

<a id="52-字段与切分"></a>
### 字段与切分

[构图时的字段绑定](../../modules/query/integration/src/rdd_graph/column_binding.cpp)在当前输入作用域内按 ExprId 查找实际生产者。透传字段缺少来源时直接拒绝。投影会追踪 Alias 下的引用，并检查输出身份是否遮蔽另一输入表达式。排序键还须核对实际输入序号、类型、collation 和绑定。字段名不能补足这些证明。

[片段与端口组装](../../modules/query/integration/src/rdd_graph/attachments.cpp)沿物理图交接输入输出。Exchange 两端须保持输出顺序、类型、NULL 约束和消费映射。Worker 在本地绑定输入后才解析位置引用，切分、裁列或重绑后必须重新核对位置和类型。

DuckDB 的 GetColumnBindings 只描述局部算子的输出。table/column index 在本地计划内有效，不能充当跨查询或持久 Catalog 身份。分布式边由外层物理图表达。DuckDB 提供 LogicalExtensionOperator，但该接口本身不保证每个优化规则都支持任意自定义节点。

<a id="7-原生片段传输"></a>
### 原生片段传输

<a id="71-原生-codec-加有限外壳"></a>
### 原生 codec 加有限外壳

原生逻辑子树优先用 DuckDB Serialize/Deserialize；lemo 外壳只增加：

- 外壳协议版本、固定 DuckDB 制品/构建身份、扩展及兼容语义配置指纹；
- 查询/修订和片段身份、结果签名、参数描述；
- 固定来源引用、端口/字段绑定、分布与排序合同；
- 既有执行协议中的依赖、Task 输入输出及失败身份。

不把 DuckDB C++ 对象、函数指针、CatalogEntry 或连接地址写进协议。
原生 Copy 通过序列化实现，但不是所有节点都保证可序列化；LogicalGet 对 process-local
bind input 明确拒绝，Deserialize 在缺少自定义 codec 时可能重新调用 bind。
因此必须先实现固定来源/端口 codec，禁止重绑定读取 latest 或扫描新的输入域。

解析端限制载荷/计数/递归深度，验证允许的节点、函数、扩展及端口；不接受任意客户端
提交可打开文件、修改数据库或调用未授权函数的原生计划。相同版本字符串不等于相同内部 ABI。
版本/函数/来源不匹配明确拒绝；重试不得以重新解析 SQL 或重新读 latest 掩盖失败。

现有上游 BWC 测试证明它测试了若干旧计划兼容场景，不保证 lemo 自定义函数、
所有版本或不同进程/平台完整兼容。首期只承诺经验证的固定制品组合。

<a id="72-查询描述与执行片段的边界"></a>
### 查询描述与执行片段的边界

NativeQuery 表达前端查询语义，SourceBinding 固定来源，原生片段表达 Task 内计算。三者各自校验身份和版本。[应用入口](catalyst-catalog.md#应用级固定-native-read-规划入口)统一使用 C++ Spark 规划，失败时不切换规划器或重解析 SQL。Worker 的局部工厂不序列化对象指针或运行句柄。

## 规划实例与共享身份

### Master 共享规划实例

master 组合入口创建服务生命周期的 `NativePlanningRuntime`，同时交给类型分析与正式规划。每次请求仍创建独立 Connection、事务、来源/投影注册状态、类型观察收集器和可变查询树；物理规划会话保留 runtime 所有权直到片段编码及其保留的自适应上下文释放。服务停止接纳并排空既有请求后才释放共享实例，不使用进程全局实例或实例池；独立编译 API 未注入 runtime 时保留自己的实例。

实例保留完整 DuckDB 初始化及原有外部访问/扩展自动安装和加载限制，不采用 `CreateEmpty`。固定 DuckDB v2.0.0 `Optimizer::OptimizerDisabled` 从 `DBConfig` 读取实例级 disabled optimizers，`DisabledOptimizersSetting` 只实现全局设置；因此 master 继续使用启动时固定的优化器配置，请求先核对经既有 IN/GroupingSets 默认处理后的有效规则集，差异明确拒绝，绝不临时改共享配置再恢复。分布式规则仍由请求规划选项控制；不声称支持同一实例内不同的内核优化器配置。

类型观察函数仅共享固定回调定义，收集器由 Binder 的当前 ClientContext 查找；函数定义不持有请求对象。私有函数注册继续串行并核对已有定义，来源端口相同不意味着 Schema/统计相同，实际合同仍从当前连接读取。普通分析/绑定失败由 `RunFunctionInTransactionInternal` 回滚并销毁请求连接，其他请求不受连接中观察和来源状态影响；实例整体失效时后续请求明确失败，不自动创建替代实例。取消隔离沿原有请求/Connection 边界，不增加跨请求 Interrupt。

已读同一固定源码包的 `database.cpp`、`client_context.cpp`、`client_data.cpp`、`connection_manager.cpp`、`transaction_context.cpp`、`meta_transaction.cpp`，以及 `test_concurrent_schema_creation.test`、`drop_create_rollback.test`、`concurrent_catalog_usage.test` 的并发/回滚场景；采用实例共享、连接/事务及绑定状态独立的机制。未迁移上游服务管理器或更改 DuckDB 内核；未执行上游测试，运行验证以本轮最终制品报告为准。

### 复用实例的固定内置身份

Master 的 `NativePlanningRuntime` 与 Worker/执行器的 `DuckDBInstance` 在实例发布前初始化固定 DuckDB 2.0.0 的三参数 BIGINT `generate_series` 定义。首个受管所有者完成进程只读缓存的初始化，后续所有者复用该定义；缓存不持有数据库或 Connection。BIGINT `+` 在物理规划会话的 catalog 事务内取得定义。标量子查询基数守卫在检查表达式的连接及事务内取得 VARCHAR `error` 定义，并核对原生错误消息。

服务实例和配置的隔离保持：一个 Master 仍向规划/分析会话注入同一 Runtime，各请求独立 Connection；Worker 共享模式仍使用其共享执行实例。独立服务的配置和引擎失效不互相传播，显式隔离执行模式不被强行改成共享。没有服务所有者的旧独立编译 API 在首次核验时，通过统一的短生命周期 standalone Runtime 捕获同一只读快照并立即释放，后续复用定义；这是保留独立 API 合同的后备，不能宣称这些入口也只使用调用者的实例。生产 Master/Worker 已在实例发布前捕获，不经过此后备。

源码依据为固定 DuckDB 2.0.0 `range.cpp` 的内置函数注册、NULL/overflow 测试及既有标量函数身份核验合同。只调整固定定义的取得与所有权，不改变生成算法、聚合/窗口计算或恢复行为。捕获在实例启动时记录 `native.builtin_identity_capture`；须同时报告启动和查询边界，不能把初始化时机变化本身等同于节约相同工作。

## 模块边界与源码依据

<a id="9-模块与依赖边界"></a>
### 模块与依赖边界

规划桥接封装 DuckDB 内部 API、规划上下文、adapter builder、原生 codec 和兼容函数注册。master 规划组合层使用桥接，调度、Catalog 权威和 transport 依赖 owned 值合同。PG 扩展不链接 master/Worker，也不直接包含 DuckDB 规划头；公共协议不包含原生对象。具体源码和构建依赖见[模块参考](modules.md)。

<a id="11-开源设计依据"></a>
### 开源设计依据

<a id="111-依赖身份和阅读方式"></a>
### 依赖身份和阅读方式

既有设计依据为 DuckDB 2.0.0、PostgreSQL 17.4 与 Spark 4.0.1（登记 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`）。DuckDB 源码归档 SHA-256 为 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`，固定来源由 `scripts/bootstrap_duckdb.py` 维护。以下保留原设计具名源码阅读的结论和未证明范围；文档整理没有重新审计上游或运行其测试。PostgreSQL 入口依据为 `postgres.c`、`analyze.c` 与 `plancache.c` 的调用链和缓存边界。

<a id="112-duckdb-源码及测试"></a>
### DuckDB 源码及测试

下列路径相对已校验归档 `duckdb-2.0.0/`；只读过具名函数/相关片段，不表示全面审计。

| 实际读取位置 | 可确认的机制 / 本方案采用点 | 仍未证明 |
|---|---|---|
| `src/main/client_context.cpp::CreatePreparedStatementInternal`、`ExtractPlan` | CreatePlan→Optimize→本地物理生成；ExtractPlan 提前做位置绑定 | 分布式接管 API 的库符号和线程/事务集成 |
| `src/planner/planner.cpp::CreatePlan`、`Optimize` | Binder、post-bind、去关联；必须聚合降低不完全等于可选优化 | 现有全部兼容错误合同可直接迁移 |
| `src/planner/binder/statement/bind_logical_plan.cpp::Bind` | 现成 LP 提交入口，不重新完成普通语义绑定 | 接受任意未绑定图 |
| `modules/query/execution/src/physical_plan_generator.cpp::ResolveAndPlan`、`modules/query/execution/src/column_binding_resolver.cpp::VisitReplace` | 本地 resolve types、绑定到位置、生成物理实现 | 跨片段绑定已正确实现 |
| `modules/query/optimizer/src/optimizer.cpp::Optimize`、`RunBuiltInOptimizers`；`optimizer_extension.hpp` | 前后回调、Join/TopN/聚合等规则顺序；关闭优化仍有必须降低 | 全部规则对代理扫描和分布式切分都可无条件运行 |
| `src/planner/logical_operator.cpp::Copy`、`src/planner/operator/logical_get.cpp::Serialize/Deserialize` | Copy 依赖 codec；scan 对本地 bind input 拒绝；反序列化可能重 bind | 任意 scan 可跨 Worker 固定重建 |
| `src/include/duckdb/parser/query_node.hpp`、`sql_statement.hpp`、`logical_plan_statement.hpp` | QueryNode 有 codec；LogicalPlanStatement Copy/ToString 未实现 | 通用 statement 任意缓存/序列化 |
| `src/planner/operator/logical_extension_operator.cpp`、对应头 | 注册扩展的 codec、本地物理入口和引用解析接口 | 自定义 Exchange 对所有优化规则透明 |
| `aggregate_function.hpp` 的状态回调、`aggregate_state_serialization.hpp/.cpp`、`multi_stage_aggregate_rewriter.cpp` 相关片段 | 原生状态导出/导入、合并及所有权；多阶段改写已存在 | 全部函数可合并、网络可移植或现有类型可承载 |
| `test/api/test_plan_serialization.cpp`、`test/api/serialized_plans/test_plan_serialization_bwc.cpp` | 上游测试 Copy、反序列化执行及部分历史计划 | lemo 自定义 scan/函数跨进程兼容 |
| `test/optimizer/partial_aggregate_pushdown.test` | 原生预聚合下推与 combine_aggr 用例 | 原生单机优化等于跨机 partial/merge |
| `test/sql/aggregate/aggregate_state_export/{count_export_state,avg_time_export_state,ordered_export_state_layout,combine_aggr_count_overflow}.test`、`test/api/test_aggregate_state_bind_data.cpp` | 状态签名、空值/时间、排序布局、溢出和 bind data 的具体边界 | lemo Shuffle/Parquet 状态往返、重试与资源界限 |

<a id="113-lemo-与-spark-对应"></a>
### lemo 与 Spark 对应

Worker 的 [native_plan.cpp](../../modules/engine/executor/src/native_plan.cpp) 通过 `LogicalPlanStatement` 提交已绑定局部计划。[DuckDBPlan](../../modules/engine/executor/include/lemo/executor/native_plan.hpp) 是局部 factory，不直接序列化。

既有设计读取 Spark 4.0.1 的
既有设计读取 Spark 4.0.1 的
[EnsureRequirements](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/EnsureRequirements.scala)
的分布/排序要求入口、
[ShuffleExchangeExec](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala)
的交换与统计/取消接口、
[AggUtils](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/AggUtils.scala)
的聚合模式及 FILTER 处理、
[ExchangeSuite](https://github.com/apache/spark/blob/v4.0.1/sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala)
的 Shuffle/Broadcast 测试片段。采用要求/保证分离、Exchange 边界和聚合阶段约束；
保留 DuckDB 类型/Hash/状态与本项目 Manifest/Attempt 权威，不迁移 JVM 本地算子。
上述阅读未覆盖完整 Spark 故障恢复、AQE 实现或全部测试，不宣称其机制已经迁移。


<a id="catalyst-query-ingress"></a>
## PG owned描述直接进入永久Catalyst LP

[build_catalyst_query](../../modules/query/native_planning/include/lemo/native_planning/catalyst_query.hpp)及[实现](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)归独立backend adapter库lemo_catalyst_ingress：消费前端交接的 NativeQuery，直接返回catalyst::LogicalPlan::Ptr，不构造DuckDB全局LogicalOperator。SELECT 和写入输入查询统一消费此入口。写入 action 的当前交接见[受管写入设计](../design/managed-tables.md#与前端计算的交接)，限定 read 的既有真实 PG/Worker 验证见[应用入口](catalyst-catalog.md#应用级固定-native-read-规划入口)。PG前端不链接DuckDB/Catalyst，描述仍通过既有owned边界交给backend。

固定Spark4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`依据：已核读basicLogicalOperators.scala的Project/Filter/Join/SubqueryAlias合同、LogicalPlanSuite的真实节点遍历/流标记、DataSourceV2Relation.scala:43–65及Table.java:43–85。此处是PG适配，未移植Spark parser；AstBuilder的查询结果/关系包装入口仅作分层参照，不宣称已搬完整parser或其suite。复用已有永久节点及DuckDB类型/比较绑定，不另造operator树。

**原有限定运行证据：** 单SELECT block、Existing来源、Inner/Left/Right/Full Join树、Filter、Project和无来源OneRowRelation；标量为Column、整数字面量、typed NULL、Boolean/Text字面量、二元And/Or、IsNull/IsNotNull及=/< /<=/>/>=比较。比较操作数原要求已同型，由既有 CatalystExpressionCompiler 安装真实 DuckDB 类型事实。普通COUNT原单输入Aggregate交接已有[独立合同及PG证据](catalyst-catalog.md#pg-count-到原两阶段聚合的交接)；Join/Filter子树、分组元组与已绑定HAVING的新增源码及未验证边界见[绑定后聚合作用域](catalyst-catalog.md#bound-count-input-output-scope)；本次单固定源正LIMIT及直接输出属性ORDER BY的[terminal LP适配](#native-pg-terminal-clauses)已接入，产品构建及限定聚焦/PG运行已通过，d2bd3990独立固定快照审查未发现可操作问题。普通无LIMIT Sort、隐藏直接键及限定BIGINT加减排序表达式的新增源码范围与未运行状态见同一terminal owner，不复用上述运行证据。首global ranking Window的[兼容适配](#native-pg-ranking-window)已接入，限定真实PG验证及独立修订复审完成。其余函数/算术（除限定BIGINT加减 Project 输出、WHERE 比较及排序键）/Cast、类型协调、其余Window、未覆盖Aggregate/Sort/Limit、生成器等仍有入口拒绝域；已绑定 Values 的后继源码及未验证状态见[集合输入交接](#bound-values-input)；新增多查询块/FROM/集合的结构适配见[绑定块 owner](#bound-query-block-ingress)，不复用本段运行证据；其它模块已有同名节点不表示本adapter已支持。所有重建前先走现有NativeQuery验证，无旧planner或Gather回退。

<a id="pg-comparison-binding"></a>
**PG 比较类型绑定**。普通比较、`IS DISTINCT FROM` 和 `NULLIF` 的等值条件共用
[操作数绑定入口](../../modules/query/native_planning/src/catalyst_binding/local_scalar_binding.cpp)。
字面量由 DuckDB `ConstantExpression::FromValue` 构造，显式 Cast 和计算结果保留已绑定的类型。
固定 DuckDB 2.0.0 的 `ExpressionBinder::CreateBoundComparison` 先识别字面量，再调用
`TryBindComparison` 选择类型。入口检查绑定后的运算符、BOOLEAN 结果、参数个数和两侧类型，
从操作数读取比较类型。比如 `7 = 8::SMALLINT` 用 SMALLINT 比较，换成 `(3+4)` 时用 INTEGER。
[LP 构造](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)
将所需 Cast 绑定到原操作数，再由 CatalystExpressionCompiler 安装同型比较事实。
绑定失败直接报错，PG 仍限已有类型及 C 排序规则。非 PG 入口沿用原有按类型绑定的路径。

PG 的 NUMERIC 加、减、乘运算节点没有结果 typmod。没有已观察到的声明时，PG 导出 NUMERIC 类型族，Catalyst ingress 保留 DuckDB 推导的 DECIMAL 精度和小数位。SQL 显式类型转换与 PG 可见结果的类型转换继续作为独立 Cast 节点绑定。

**聚合 NUMERIC 类型接缝（原切片类型及 Cast 结构验证通过）：** PG Aggref 不携带 numeric typmod。分析请求和执行描述均传递 NUMERIC 类型族。adapter 保留 DuckDB 绑定的真实 Decimal 聚合槽，直到已有 PG 显式 Cast 输出边界，避免先转 scale 0 丢失小数。整数 SUM 的内部 HUGEINT 结果仅在聚合后按既有 PG 公开边界转 DECIMAL(38,0)。发布集成沿用 main 已有的原生结果槽绑定：内部消费者使用 DuckDB 实际类型，仅完整查询的公开结果边界约束 PG 输出声明；不把临时 Aggref 描述当内部转换指令。依据为固定 DuckDB 2.0.0 `extension/core_functions/aggregate/distributive/sum.cpp` 的 `BindDecimalSum`、整数 SUM 签名和 `test/sql/aggregate/aggregates/test_sum.test`；采用真实返回类型与受检 Cast，不移植聚合状态实现。Window 等其它占位入口不在本次修复范围。 新增正式 `catalyst_query_type_coercion` 选择比较与聚合类型场景；原 `catalyst_query_ingress` 全量场景仍保留。原已测快照的完整入口测试在已有三元 AND 拒绝断言失败（adapter 当前明确接受 n-ary Boolean），不因此宣称入口套件通过。 2026-11-26 经正式入口准备、主工程编译链接及 `catalyst_query_type_coercion` 通过；比较覆盖实际 DuckDB SQL 值与 NULL，聚合覆盖 SUM/MIN/MAX 返回类型、显式输出 Cast 及伪造 slot 拒绝，尚不代表聚合值、舍入或越界执行验收。Spark 翻译链路的 SF10 Q3/Q19/Q76/Q78 单轮仍为 0/4，已越过原比较同型与聚合结果类型报错，分别停在后续 CollationTypeCasts 的 Cast 接受域或未支持的标量表达式；这些后续边界不属于本轮类型适配验收。发布时与 main `86df2dd47` 集成，复用其聚合原生结果槽实现，新增共同比较转换覆盖 NULL-safe 比较并计入转换节点预算；聚焦测试适配最终公开输出投影层。上述运行报告属于集成前切片，不代表该新 main 组合已重新运行。

**身份与数据边界：** NativeQueryInput.source是全局来源描述ID；Join leaf source及BoundExpression.relation_id是当前block内的1-based occurrence，column_id是schema字段ID，三者不能混用。固定输入构造真实DataSourceV2Relation/SubqueryAlias和独立ExprId；派生输入按已绑定query边递归构造独立作用域，再按输出位置接父级occurrence/fieldID；列查找按occurrence/fieldID再校验当前可见ExprId，不重新按名称绑定。外连接之后从永久Join.output取其nullable属性。每个PG投影目标包装为永久Alias并分配输出身份；不同输入的同名列、同表多次出现及不同构建不合并身份。此为PG target输出映射，不声称与Spark parser的显式/隐式alias树完全相同。

NativeQueryTable通过已有Column::create直接提供永久Table.columns，再由既有v2_columns_to_struct_type提供schema，不依赖尚未移植的反向默认helper；保存输入BoundRelation的source name/schema/可选SourceSnapshot；全局来源ID不是catalog身份，未凭其构造Identifier。NativeQuery本来禁止物理文件清单，本adapter不读取/pin文件或获得新权限。NativeQueryTable现实现SupportsRead，默认未安装ReadBuilder时capabilities仍为空，调用读取构造明确拒绝；只有提供query-owned真实ReadBuilder才广告BATCH_READ。build_catalyst_query第三参数向下兼容，ingress只保存协作者，不调用它。后续扫描降低逐occurrence调用new_scan_builder并传原owned BoundRelation及原options，缺/空/实际异常均拒绝或透传；builder/Scan必须拥有晚于Table所需的metadata资源。V2原始关系fallback与列统计的新增源码及未验证范围见[统计owner](optimizer-statistics.md#catalyst-v2-source-statistics)；[读规划入口](#41-采用的入口)提供固定目录的 ReadBuilder，实际扫描仍需满足来源与分片条件。类型解码使用既有DuckDB编码，整数字面量转换由DuckDB Value完成，不增加C++计算内核。

[Focused测试](../../modules/query/native_planning/tests/catalyst_query_test.cpp)覆盖真实Project/Filter/DataSourceV2Relation结构、非连续fieldID、全局source ID与局部occurrence分离、跨输入同名列/重复输入/不同构建的ExprId、四类Join及nullable输出、同一global source的selfjoin、无源OneRow/literal、真实native表达式编译消费与非法列/未支持形状拒绝。该测试不打开源文件、不执行PG server、查询Task或生产扫描，不能证明并行任务数或全SQL语义已迁移。

ReadBuilder新增测试覆盖同源多occurrence、fresh builder、原query变更不改固定snapshot/schema、options、Table退出后的metadata寿命及失败边界；当前provider合同及相邻扫描接缝七项通过集中检查，仅本段标明的覆盖域，不证明正式目录发布或生产Stage。原接口依据为固定SupportsRead/ScanBuilder、V2ScanRelationPushDown首次调用和DataSourceV2Suite实际builder夹具。扫描LP/PP与Task交接的当前范围归[SparkPlan owner](spark-plan.md#v2-batch-scan)。

**后续主干：** 按原Analyzer/Optimizer/QueryExecution组装接入本LP，安装真实Table/Scan provider并统一来源/权限/snapshot交接，再接永久Planner和Stage/Task。完整迁移验收前不切生产默认入口，也不把旧小LP继续当长期结构扩展。未覆盖scalar/关系族归本adapter待办，完成须复用对应永久节点及DuckDB绑定、验证ID/NULL/类型与拒绝行为；无需把每个非阻塞函数补齐才推进catalog/阶段接口。

本入口保留现有NativeQuery内部Schema唯一名校验；直接构造重名内部字段的描述仍在ingress拒绝。该限制不等于PG公开结果重名被拒绝：[原PG适配](../../modules/frontend/postgres/src/pg/plan_adapter.c)的native_field/native_target_fields按输出位置产生唯一__pg_col_N内部名，公开标签由原PG结果描述交接，不参与内部ExprId绑定。既有[PG COUNT验收](catalyst-catalog.md#pg-count-到原两阶段聚合的交接)包含三个相同duplicate公开标签并核RowDescription；本次未修改前端、wire或Schema校验。永久Catalyst属性仍各自保留实际ExprId/ordinal，不能以公开标签相同合并身份。

<a id="bound-predicate-adaptation"></a>
### PG 已绑定布尔条件树的适配（源码已写入，未运行）

实际输入仍是 PG 已绑定的 owned 表示。只读核对原 `plan_adapter.c`：BoolExpr 的 AND/OR 已保留全部 args，NOT 已映射为固定 Scalar("not")；BooleanTest 已映射 IsNull/IsNotNull 或固定 distinct_from/Not 组合。原 DTO validator 允许多元连接，沿既有 scalar contract 核固定操作名和 arity，不是待解析函数调用。本包不修改 PG、DTO/wire、名称查找或权限流程。

[Builder::scalar_value](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)对至少两个已绑定 BOOLEAN 参数按原顺序逐个适配，再复用既有 `PredicateHelper::build_balanced_predicate` 组成永久二元 And/Or；不扁平化跨不同操作的子树，不去重/排序叶子，不在 adapter 求值或化简。相邻成对构造避免为宽 BoolExpr 生成线性深度链；额外 n-2 个永久连接节点计入已有共享100000 entry预算，原 DTO 深度/每节点宽度检查保留。NOT 仅接受一个实际 BOOLEAN child；`<>` 为 Not(原生已绑定 EqualTo)，distinct_from 为 Not(原生已绑定 EqualNullSafe)，后两者新增的 Not 也计预算。BooleanTest 的双重 Not 保留给原优化器处理，不提前改写原表达式的求值结构。

WHERE、Join ON、HAVING 与投影共用原 scalar 入口及各自 visible 输出；比较按 [PG 比较类型绑定](#pg-comparison-binding) 准备共同输入类型及显式 Cast，再核验同型绑定，布尔孩子必须确为BOOLEAN。已认证算术在各真实scalar作用域的扩展归[B03](catalyst-rules.md#optimizer-basic-sql-closure)，原位置专用predicate_offsets参数已删除。原子节点和子查询/生成器/类型等未资格叶子仍明确拒绝。Analyzer 承接实际 Not 与 EqualNullSafe，并逐层核作用域、resolved、输入类型和当前原生比较事实；Optimizer Before/After、Task compiler 原本已有这些永久类，不增加绕过它们的执行通道。

固定依据实际核读 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 predicates.scala::PredicateHelper.buildBalancedPredicate、And/Or/Not 的 Boolean/NULL 合同，以及 AstBuilder 的 NEQ→Not(EqualTo)、NSEQ→EqualNullSafe 映射（仅作已有绑定表示到节点的参照，不迁入 parser）。读取 PredicateSuite 的 3VL Not、AND/OR/EqualTo/EqualNullSafe 主题、本项目已有 BooleanSimplification 的原生三值/否定夹具及 LikeSimplification 的平衡重建叶序夹具源码；没有运行它们。计算仍由 CatalystExpressionCompiler 构造 DuckDB BoundConjunction/BoundOperator/BoundComparison，并交原 Task 执行；另读当前固定 DuckDB 2.0.0 execute_conjunction/execute_operator 的 And/Or/Not 向量路径。翻译保持叶子顺序，不承诺 DuckDB optimizer/filter/vector 执行与 Scala interpreted eval 或 PG 的异常/短路次数一致，不引入 C++ 求值内核。

**未验收：** 未编译、测试或独立 review；真实 PG/多 Worker 的多元条件、NULL、BooleanTest、否定、宽/嵌套树、错误作用域及开关组合未运行。本轮未新增或修改测试；`modules/query/native_planning/tests/catalyst_query_test.cpp` 的旧三元 conjunction 必须拒绝断言已不代表新源码，留后续获授权的大批次调整，不将其存在当通过依据。原有限定二元条件报告不扩为本包证据。


<a id="native-pg-ranking-window"></a>
### PG global ranking Window 到永久 LP

兼容实现已接入，产品构建、限定C++/真实PG验证和独立修订复审已完成。只接受单SELECT block/单Existing fixed input、原WHERE和最终public Project；row_number/rank/dense_rank零参数native BIGINT、global空partitionSpec、同一非空direct input attribute ORDER（完整ASC/DESC/NULL标志），UP→CURRENT ROW的ROWS或同形RANGE，无offset/expression/calendar/exclusion。该段限定运行证据仅覆盖原global ranking包；后继源码接入的PARTITION、Aggregate/HAVING/Join、terminal及同块不同规格分别见[RDD输入与分组合同](rdd-core.md#native-window-spec-grouping)，尚未取得对应运行证据。其它未准入函数、GROUPS/偏移frame等门禁保留；未扩大Worker协议或执行阶段。

[Builder::window](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)在既有WHERE后构造原Window，保完整child（含隐藏ORDER字段），私有native binder绑定排名定义、actual内部Rank ORDER和canonical required ROWS；然后原最终Project按实际1-based slot属性裁列/重排/别名。Application在Session前已有OptimizerRead Before严格证明，因此不依赖稍后Analyzer补frame/order，不伪造analyzed标记。真正默认Analyzer/Optimizer/Planner/EnsureRequirements/RDD/EP仍按原路径运行，Single Shuffle/Sort由原准备拥有，不由adapter合成。

`window_slots_`独立保存actual Window Alias属性，引用必须空children/relation/column/qualifier、正1-based范围、同native类型且在当前visible域；不能在WHERE/Window ORDER输入引用尚未发布slot。每个call新Alias/ExprId，同slot重复引用保持common属性身份，每个public投影仍有独立Alias身份。PG已按equal(WindowFunc)去重，公开重复标签仍归原PG RowDescription/Portal，内部__pg_col_N唯一名约束不变；不凭label重绑定或合并值。原function OID/namespace/EXECUTE与relation ACL仍由现有PG前端检查。

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`原Window完整输出/AllTuples/PF交接已按[RDD owner](rdd-core.md#native-window-consumers)资格；PG17.4实际核windowfuncs.c三prosupport、planner.c optimize_window_clauses、pg_proc.dat零参数/int8及window.sql片段，三函数均同意规范到ROWS UP/CURRENT ROW。当前DTO不携默认frame标志，不能区分默认与显式同形RANGE；仅开放上述等价子集，不扩任意frame策略。

限定验证已通过：原catalyst_query_ingress内实际Before proof、Rows/Range×方向/NULL矩阵、hidden common与重复slot/public Alias身份及非法slot/frame/spec/shape拒绝；原正式run_tests pg_resident --case spark-read保持原16正例/三个实际source occurrence（first/second/first），新增8正例与16 Window拒绝（共24正例/23拒绝）、独立袋oracle、actual RowDescription/extended statement Describe的BIGINT OID20与重复标签、SQLExecutionRDD及2stage/3map+1final，拒绝后原read恢复。RowNumber使用完整payload键，未规定tie顺序不作任意payload配对；拒绝只在真实返回0A000边界核验，不冒称后继adapter触发。HashWindow/其他family、取消恢复/大规模spill、完整PG/默认切换不在本批验收内。

逐例拒绝后恢复由固定脚本控制流与完整PASS共同证明，未保存每次原始0A000响应，不冒称逐响应记录或最终全仓一次全绿。

db5e1c7e全6文件独立固定源码快照审查确认上述fixture P2、未发现新增产品缺陷；000128d3完整3文件修订复审确认P2关闭，后续只读核实际PG报告/acceptance与制品一致，未发现证据矛盾。review未自行构建或运行；源码隔离不等于机器隔离。上述报告只覆盖当时显式启用的 Spark 读入口，未覆盖取消恢复、FetchFailed 或默认路径切换。现行默认路径见[规划设计](../design/planning.md)。

<a id="native-pg-hash-ranking-window"></a>
### PG direct PARTITION BY 到同一 Hash Window 主干

本节记录历史限定执行域；LP 的无 FROM、计算键与无 ORDER 排名接入见[Window 输入/键合同](#bound-window-input-keys)，不受本节 direct-key 执行资格限制。

兼容实现已接入，产品构建prepared、限定C++/正式PG运行及独立源码审查完成：保[global排名入口](#native-pg-ranking-window)的单block/单fixed source、三种零参数native BIGINT排名、canonical ROWS/等价RANGE、WHERE/public Project及原拒绝边界，仅接受所有call共同的完整direct input属性PARTITION BY tuple。每个键沿已有owned occurrence/field ID绑定实际child属性；tuple按顺序和重复项逐位置比较，同一WindowSpec与实际Window持同一共同tuple，不以名称/集合/兼容Hash代替身份。不同spec、computed key、尚未发布的Window slot或外来字段明确拒绝。

原PG plan_adapter::native_window_value已导出partitionClause、pg_adapter::composition_build已复制NativeQueryWindow.partitions，本批不改前端/DTO/权限/wire。adapter不插Repartition或Sort；原默认Session/EnsureRequirements根据真实Window ClusteredDistribution建立Hash/本地Sort，走[已验证Hash RDD/EP合同](rdd-core.md#native-hash-window-rdd)。Before proof仍在Session前严格检查typed frame/私有native Definition/实际属性，不代跑Analyzer或分片发现；完整child隐藏partition/ORDER列与final public Project分离，重复slot/public Alias身份保持。

固定Spark4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`已核BoundAttribute.scala:70–95、WindowExecBase.scala:32–51、EnsureRequirements.scala:56–84/219–226及DataFrameWindowFunctionsSuite.scala:47–76/1145–1178（分组排名及完整tuple的原Hash准备断言）。采用原身份/分布/排序机制，计算仍归DuckDB；PG17.4排名canonical frame依据复用上节实际source。未运行上游JVM suite，不把lead测试外推为本项目lead已支持。

原RowDescription/extended Describe OID20、Counter袋与每拒绝后恢复保留；新EXPLAIN沿真实exchange kind0/output Hash layout1/input Shuffle kind2及SHOW partitions核2Stage/3source+3reducer、完整直接tuple字段，不猜HashBucket标签，不数remote空文件。

本批产品和测试未追加fixture修订；prepare/C++/PG报告的source SHA256均为`39a46460c634fcc7eaeefa0682f92cdaef29b5d825c9bcadcd6adea769cadb21`，产品build与PG实际lemo/lemo_pg摘要相同。3c970bf0完整7文件独立固定源码worktree审查未发现可操作问题，已读固定Spark实际source/tests及C++终态（review未自行构建/测试）。PG Hash摘要独立核键数量/唯一性与exchange-output同tuple；具体field ID身份另由非连续字段UT及原Hash binding逐ordinal重证，不把诊断摘要冒充独立全覆盖证明。每拒绝后恢复由固定脚本控制流/终态PASS证明，未保存逐次原始0A000响应。真实PG报告/acceptance已由主线程核终态，不扩整仓、Window AQE/恢复或默认切换。

正式wrapper已移除私有PG data/modules；主线程核无活动open引用后删11份Parquet及临时password，逻辑13368B/文件分配53248B，保日志/acceptance/配置/报告，清理回执。独立review已只读核正式PG/acceptance及制品摘要一致（未重跑）；收尾文档检查通过。

<a id="bound-query-block-ingress"></a>
### PG 已绑定多查询块的结构与身份适配（源码已写入，未运行）

[入口实现](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)不再限制 native_blocks.size()==1/native_root==1。先执行原 validate_native_query，对已验证的 root、SELECT input.query 和 set left/right 边递归构造永久 LP；每次输入出现使用新的栈上 Builder，其 attributes、aggregate/window/grouping slots 互不共享。相同 query ID 被不同 occurrence 引用时分别展开，扫描和公开 Alias 都获得各自 ExprId，不以 query ID、名字或 schema 相等复用一次执行或字段身份。read builder 和既定连接服务仍来自原查询，未新增运行时/cache/物化权威。

FROM 派生输入只读取 child 的实际 output，按 input.schema 的位置和 field ID 接到当前 block 的 1-based occurrence；先核宽度与 native 类型，再包装原 SubqueryAlias。每个 block 返回前核公开输出的宽度、顺序、声明名称及 native 类型，名称仅用于公开合同校验，不用于列查找。child 的原始输入字段和聚合槽不进入父 scope；词法 parent 字段本身不授权捕获，outer/scalar-subquery marker 仍走未支持分支。PG 已完成 CTE/FROM 绑定，不引入 CTE 名称表、UnresolvedRelation、名称/星号/View 解析或前端规则补齐。

集合边按位置读取 **PG 已给定的 block.output_schema 目标类型**。两分支分别生成真实 Project/Alias，必要时经原 CatalystExpressionCompiler.bind_cast 构造原生已绑定 Cast；不调用新的 C++ common-type 策略。已绑定 Cast 的分析/优化/编译交接见[原生 Cast owner](catalyst-expressions.md#bound-cast-admission)。固定源映射为 UnionAll→Union、UnionDistinct→Distinct(Union)、Intersect/Except 各自保 isAll；这些永久节点仍拥有首分支身份、Union NULL 性合并、Intersect/Except 输出事实。set 输出随后作为本 block 的 input occurrence 1 按 PG field ID 供 terminal 使用，公开 Alias 与内部集合字段身份分开。SELECT 自身 distinct 标记也保留成真实 Distinct，不静默丢弃；在 DISTINCT 后排序时，不为隐藏源列向其下方补字段而改变去重域。

每个子 block 的 terminal 在其内部完成，父块不会把自己的排序/切片下推进去；集合根也沿同一 Sort→Offset→Global/LocalLimit 入口准备。绑定块包最初保留正 LIMIT 与单输入 terminal 限制；后继[终端输出作用域包](#bound-terminal-output-scope)已按真实输出身份接 Join/Aggregate、可选切片及纯 GROUP BY，普通切片的 INTEGER 上界后续由[冻结 BIGINT 计数](#bound-frozen-slice-counts)扩展，后端实际资格仍独立保留。原有原生 Sort 绑定、缺属性回写与输出投影仍由原 owner 管理，不以行数据 Gather 掩盖缺能力。

**实际消费者及资格边界：** build_catalyst_query→NativeReadPlanningApplication.compile→两个 native read check→原 QueryExecution/Optimizer/Planner→既有 Union/Source/Narrow/聚合等 RDD consumer。没有跳过准入或安装旧链 fallback。UnionAll 仍须满足原按位置类型/annotation、确定性及后端输入域；Distinct 的原规则→key-only 聚合/read/Planner/RDD 源码接线见[无状态分组 owner](spark-plan.md#native-key-only-distinct)，未运行验收；非 ALL Intersect/Except 的整数 tuple 准入与原 semi/anti 降低、NULL-safe 实际键槽的后继源码见[集合键 owner](spark-plan.md#native-null-safe-set-keys)，未运行验收；ALL 执行域仍未接。Materialized CTE 已按[词法定义/引用](#bound-materialized-cte-lp)接入 LP，不当普通 FROM 重复展开；共享执行能力仍须下游独立承接；已绑定 Values 沿[集合输入 owner](#bound-values-input)、固定整数序列沿[Range 输入 owner](#bound-integer-range-input)接续；scalar/相关子查询、未资格生成器、ProjectSet 及未资格类型/函数保留实际拒绝域；DISTINCT ON/WITH TIES 的独立 LP 接入见[选行合同](#bound-selection-lp)，不表示其 PP/执行已经开放。

普通 native Analyzer/Optimizer 沿 Catalyst Command 基类拒绝缺少物理消费者的命令，见[命令边界](spark-plan.md#data-writing-command-source-contract)。LogicalRelation 的元数据、统计与工厂也不提供读资格，见[关系合同](spark-plan.md#logical-relation-source-contract)。

普通 native Optimizer Before/After 校验使用显式工作栈访问计划孩子。节点进入时执行家族准入，依次校验孩子后再检查依赖孩子输出的表达式。CTE 定义和关联子查询在各自词法作用域内同步完成检查，单节点错误仍附带实际节点和优化阶段。此边界让深层 Join 或 Filter 计划的逐节点校验不再占用同等深度的线程栈。物理准备的发现过程也使用显式工作栈，仍依次访问物理孩子、表达式子查询，再检查当前节点是否需要准备，找到第一个动作即返回。

LogicalQueryStage 是 AQE 拥有的 LP/PP 包装叶；普通 native Analyzer/Optimizer Before/After 明确拒绝缺 qualified AQE replanning/physical-plan lifecycle scope，不接受任意 retained PP。现有专用 AQEOptimizer/Stage strategy 路径不由此入口开放或替代，见 [AQE 合同](spark-aqe.md#logical-query-stage-source-contract)。

未降低的 DeleteFromTable（UnaryCommand/SupportsSubquery，非 V2WriteCommand）在 native Analyzer/Optimizer Before/After 均明确拒绝缺 qualified delete-command lowering 与实际物理消费者。本次只补两字段元描述及准确准入断言，不新增 DELETE rewrite/PP 或扩展原 PG DML 路径；源码合同与未编译/未运行边界见 [LP owner](catalyst-logical-plan.md#delete-from-table-source-contract)。DeleteFromTableWithFilters 则是隐藏 table/connector Predicate 的 LeafCommand，自身 resolved 不代表执行资格；同三阶段明确拒绝缺 metadata-delete physical consumer，见 [对应 LP 合同](catalyst-logical-plan.md#delete-filters-source-contract)。UpdateTable 的对齐检查仅为元数据谓词，native 同三阶段仍明确拒绝缺 assignment resolution/row-level rewrite/physical consumer；没有扩展 PG UPDATE 路由，见 [LP 合同](catalyst-logical-plan.md#update-table-source-contract)。MergeIntoTable 同样明确拒绝缺 action resolution/row-level rewrite/physical consumer；其三组 actions/元数据 helpers 不新增 PG MERGE 路由或执行资格，见 [LP 合同](catalyst-logical-plan.md#merge-into-table-source-contract)。

展开有查询局部的100000 entry预算，计 block/输出schema/inputschema/Join 的结构成本和实际 scalar 访问，所有 occurrence 共用；避免紧凑 DTO DAG 无界复制。该预算是栈上翻译 admission，不存进规划对象或运行时；topological/cycle/version/schema 检查仍由原 DTO validator 负责。超限和任一绑定/子块失败直接终止本次构造，不发布部分结果或重读来源。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实读 basicLogicalOperators.scala 的 Project/Union 输出合并、SetOperation/Intersect/Except/SubqueryAlias/Distinct 相关段，AstBuilder.visitSetOperationImpl/visitAliasedQuery **只用于既有节点映射参照**，没有移植 parser；union.sql、except-all.sql、intersect-all.sql 的相关片段只作重复/NULL/嵌套及 ALL 场景依据。当前 PG native_scope_value/native_set_value、DTO native_values.cpp、DataSourceV2Relation.create、旧单块 adapter 和 read checker 及现有 ingress test 源码也已核读。**本包未编译、运行测试、新增/修改测试或独立 review；真实 PG/多 Worker、跨块重名/重用/外连接、Cast、NULL/空/重复、优化关闭与取消恢复均未验收。**旧 terminal 诊断字符串断言需随新边界后续更新，不能把历史单块报告当作本包证据。

<a id="bound-values-input"></a>
### PG 已绑定 VALUES 到标准 LP（源码接线，未运行）

PG 已选择列类型、字段位置和行表达式；adapter 不重复做名称或 common-type 绑定。
[Builder::values](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_inputs.cpp)
复用标准 ResolvedInlineTable、LocalRelation、Project、OneRowRelation 和 Union：

- foldable 且 deterministic 的行可以保留为 ResolvedInlineTable，LP 构造不要求 evaluator。
  只有提供既有受控 NativeInlineTableEvaluator 且其确认可求值时，才沿原路径物化为
  LocalRelation；没有 evaluator 或物化资格不成立不会成为 LP 入口拒绝条件。
- 非恒定行用各自的 Project(expressions, OneRowRelation)，多行用位置对齐的 Union
  （UNION ALL）组合，保留重复行及单元表达式的原始行作用域。子查询等不在入口求值，
  不为非 foldable 单元放宽 Spark inline-table 合同，也不新增 VALUES 关系节点。

每个 FROM occurrence 仍经 SubqueryAlias，按 occurrence/PG field ID 接实际输出身份。
常量 inline-table output 保 PG 列序/类型，未物化时将声明 NULL 性与各行表达式的
nullable 保守合并，不能从未经证明的非 NULL 声明消去 NULL 谓词；非恒定分支取实际表达式属性，
Union 按标准规则合并 NULL 性。需要类型对齐时使用 native-bound Cast。物化模板只在
本次构造栈按 input 描述复用 immutable data，newInstance 分配新字段身份；非恒定行
不作为常量缓存，也不合并重复出现的子查询表达式。非空行/列、cell 预算、已绑定字段
作用域及最终列类型校验保留；v24 派生 LATERAL 中的外引用行见 [LP-BOUND-31](#bound-lateral-values)，未登记函数/类型不因此开放。

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`analysis/unresolved.scala::ResolvedInlineTable`、`LocalRelation.scala`、
`basicLogicalOperators.scala::Project/OneRowRelation/Union` 定义是节点依据。
`EvaluateUnresolvedInlineTable.validateInputEvaluable/earlyEvalIfPossible` 与
`ResolveInlineTablesSuite` 明确普通单元 foldable、CURRENT_LIKE 延迟求值的例外。
PG 17.4 `nodeValuesscan.c::ValuesNext` 按行处理表达式，允许含子查询的行；因此更一般
的 PG VALUES 使用上述标准节点组合，而不是扩展 inline-table 的求值假设。
局部计算、数据持有仍归既有 DuckDB 2.0.0，不移植 PG ValuesScan evaluator。

`catalyst_query_test.cpp::values_lp_ingress` 增加无 evaluator 的常量行、重复/NULL、
列身份隔离、非法宽度/字段捕获拒绝及 scalar-subquery 行的 Project/Union 结构断言。
这里只补定义使用与 PG→LP 接线；保留原常量物化路径，PP、执行资格与运行语义另立任务。
本单元只做静态审查和差异检查，未编译、未运行测试；不复用旧 LocalTable 报告冒充验收。

<a id="bound-integer-range-input"></a>
### 已绑定整数序列到 Range 域（源码已写入，未运行）

2026-11-26 `d93685498` 已发布 main。[Builder::integer_series](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp) 接入 NativeQueryInputKind::IntegerSeries 的 **固定参数、原首域无 ordinality、可用非零步长** 到原 Range 主干。PG 已完成函数/OID、类型与 input schema 的选择；入口不再解析 generate_series 名称或调用旧全局 Binder。首域为现有描述允许的 INTEGER/BIGINT、现有 scalar adapter 能绑定且 native foldable/consistent 的参数；不把这个 Range 降低包算作通用 GenerateExec 完成。通用 outer/terminate/关联输入、ProjectSet、动态 ordinality 与按需报错等仍归 [GenerateExec 原清单](spark-plan.md#operator-migration-register)，本包未改其运行协议。

**身份、类型和参数。** 复用 VALUES 包接入的受控 NativePlanningConnection/NativeInlineTableEvaluator；每个 input occurrence 从独立 Range/Project 或 LocalRelation output 进入原 SubqueryAlias，再按 occurrence+PG field ID 供后续引用。参数在空 visible scope 经原 scalar/native constant compiler 绑定与求值，不捕获表字段、外层/聚合/Window 槽，也不生成整条 SQL。要求实际结果类型仍是 PG 已声明的 INTEGER/BIGINT；基数复用 common/integer_series.cpp 的 strict NULL 优先、方向判定和完整 signed row-index admission。NULL（包括另一个参数为零步长）或反向域产生真实 typed empty LocalRelation，不造一行 NULL；超出原 signed row-index 合同明确拒绝，不截断。INTEGER 输出通过原 native-bound Cast 和 Alias 对齐，Range 本身保持固定 Spark BIGINT 字段。

**生产并行度供给。** cluster 的同次 NativeReadPlanningConfiguration 原已携带明确的 native query partition budget；现同时写入 options.planner.leaf_node_default_parallelism，供原 BasicOperators 的 RangeExec/LocalTableScanExec 使用。不是让 planner 猜硬件容量、拿缺值当 1，或在叶子节点另选执行策略；source/Shuffle 的原预算与准备设置保持。此项也接续上一包 VALUES 的非空 LocalTable 宿主，API 自定义 Configure 仍须供给自己的实际叶子策略。

**闭区间降低。** PG integer generate_series 包含 finish，Spark Range 排除 end。先用既有完整基数和 BigInt 计算最后一个真实值，只计算域元数据，不在 C++ 生成业务序列。普通正/负步长取 last+1/last-1 为可表示的排他边界，沿原 RangeExec/RangeRDD 的默认叶并行度与 DuckDB Task 生产值。边界构造前核 INT64 域，保 step=INT64_MIN 等合法步长；不在 int64 中求 finish+step 或做可能溢出的减法。每次用实际 Range.num_elements 对账应该由该分支生产的基数。

只有正向真实最后值为 INT64_MAX、或负向为 INT64_MIN 时，排他上界不可表示：先构造不含该最后值的原 Range，再用**同一受控原生常量集合**形成一行真实终点，交原 Union 窄依赖按分支顺序拼接。只有一个终点时直接返回该 LocalRelation。没有先物化完整 series，不引入新 Generator 执行器、Shuffle、Task/fragment 版本或状态账本；实际执行及分片交接由原 Range/LocalTable/Union/Region 编译器消费。常量集合 helper 与 VALUES 共用原生类型/NULL/行袋检查；端点不经 VALUES 的描述地址模板缓存，避免把短命临时描述当成可复用 input 身份。原 Union direct.compute 的限制保留，实际 Job/Worker 消费和资格见 [Union owner](rdd-core.md#native-union-rdd)。

**保留资格与待办。** 冻结 FROM 序列的 ordinality 已由[后继标准组合](#bound-integer-range-ordinality)接入 LP；ProjectSet/关联行展开、动态 ordinality 以及现有 scalar adapter 外的参数族仍明确拒绝，后续沿真实 Generator 宿主和语义策略扩展。固定非 NULL 的零步长由单行种子和标准 Generate/GenerateExec 交给现有 Worker 流式整数序列内核。PG 17.4 的 ExecLimit 在空窗口时不读取子计划，generate_series_step_int4/int8 在首次调用检查步长。Lemo 保留这一需求边界，由 DuckDB 执行实际检查。严格 NULL 优先，普通非零步长沿现有 Range 路径。此接线限于固定 FROM 输入。

实际实读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 basicLogicalOperators.scala::Range:965–1037（非零 step、BigInt numElements、fresh output identity），以及当前 RangeExec/RangePlanningRDD、LocalRelation 集合和 Union RDD/EP 消费。PG 固定 17.4 的 int8.c:1383–1452（正/负方向、包含 finish、下一值溢出后返回最后值并结束）和 execSRF.c:188–196,604–618（strict NULL 不调用函数）；本地固定 DuckDB 2.0.0 table/range.cpp 的 NULL/零步长/inclusive 参数与原生执行入口，以及已有旧 streaming_series/shared cardinality 接线也已核读。测试源码只读 native_query_test.cpp 的正负/NULL/零/INT64_MIN/完整域越界断言，未运行；未核读全部 PG/Spark/DuckDB generator suites。

本包只写代码和 owner/进度，未编译、测试、新增/修改测试或独立 review，无运行报告。正常正负/空/单值、不可达 finish、int4/int8、INT64 极值与极大 stride、独立输入身份、常量作用域/声明错配、优化关闭及原 Range/Union/LocalTable Job 生命周期均待集中验收；历史 Range 或 VALUES 报告不外推本入口。进度归 CORE-BOUND-INTEGER-RANGE。

<a id="bound-integer-range-ordinality"></a>
#### 冻结整数序列 WITH ORDINALITY（源码已写入，未运行）

`Builder::integer_series` 现在承接已有 NativeQueryGenerator.ordinality 描述及两列 schema，
第一列仍是 INTEGER/BIGINT，第二列必须为非 NULL BIGINT。沿原受控连接、空输入作用域、
foldable/consistent 参数资格和完整 signed 行索引上界；不新增描述、原生 Generator 或 PP。
严格 NULL/错误方向产生两列空 LocalRelation，固定非 NULL 的零步长沿上述 Generate 路径保留两列类型。

非空源用标准 `Range(1, N+1, 1)` 的真实字段作全局 1-based ordinal，随后标准 Project
通过已绑定 DuckDB Subtract/Multiply/Add 计算 `start + (ordinal-1)*step` 并 Cast 回原类型。
算术中间值为 HUGEINT，避免合法端点之间的偏移超出 BIGINT；不在 C++ 生成业务行，
也不按 Task 分区或过滤后的行数重新编号。输出名和位置沿既有 schema，独立来源重新分配
ExprId；ordinal 保留 Range 的非 NULL 属性，value 的 Cast 沿既有保守 NULL 性，不伪造证明。

当 N=INT64_MAX 时，排他上界不能写成 N+1；使用 `Range(1, INT64_MAX, 1)` 后追加一行
真实 `(last_value, INT64_MAX)`，沿原受控常量表/Union 组合。原单列非 ordinality 分支
保持；所有下游仍按已有范围认证和拒绝，LP 构造不代表通用 GenerateExec 或分布式执行已实现。

实际核读 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的
`basicLogicalOperators.scala::Range` 与 `LogicalPlanSuite` 的 Range/Union 上界案例；
DuckDB **v2.0.0** 固定归档的 `src/function/table/range.cpp`（NULL、零步长、方向、
inclusive 和 HUGEINT 中间域）、`bind_table_function.cpp` 的 WITH ORDINALITY BIGINT/row_number
构造，以及 `ordinality_constant.test`、`ordinality_inout.test` 和
`range_cardinality_extremes.test` 相关案例。采用源顺序下 1-based ordinal 与实际整数值的对应，
用已可表达精确位置的 Range 字段省去额外全局 Window；不迁移动态/相关 ordinality 机制。

新增受控连接入口的源码断言含正负步长、空/单行、int4 边界、INT64 两端及极大步长、
全局最大序号尾行、NULL/零步长和坏签名、复制及独立来源。小域以独立 DuckDB SQL 得到
序列/序号，再把已知序号替入所构造的 scalar 表达式核值；这是表达式对照，未执行原 LP/PP。
**本项未编译、未运行测试，无运行报告**；完整 PG/Worker、优化关闭及一般 ProjectSet 仍未验收。

<a id="native-pg-terminal-clauses"></a>
### PG terminal clauses 到永久 LP

<a id="bound-terminal-output-scope"></a>
#### 绑定后终端输出作用域与可选切片（源码已写入，未运行）

入口为 PG 已解析、绑定的 query block。`Builder::terminal` 消费该块已经形成的 Project/Join/Aggregate/集合输出，移除单非聚合输入的拓扑限制。ORDER BY 描述经原 scalar 适配后按实际 Alias.child 的语义身份匹配公开输出，保留选中 Alias 的 ExprId；已准入的投影表达式、常量和聚合结果槽可沿同一匹配消费，不按名称或位置重新解析。仅用于 ORDER BY 的 COUNT 槽也计入真实聚合消费者：PG 的 resjunk target 已提供该 marker，槽位使用检查移到 terminal 构造之后，不制造额外聚合。

未公开的键仍限真实当前作用域 AttributeReference 或原已资格 BIGINT 加减键，复用 `ResolveReferencesInSort::apply_bound` 补列和外层原输出投影。聚合后的排序不能穿透 Aggregate 捕获未分组输入；DISTINCT 不补隐藏列以改变去重域。加减键仍受原单输入资格约束，不因移除拓扑限制而开放 Join/Aggregate 算术。Window terminal 已沿[同块窗口终端 owner](rdd-core.md#native-window-terminal-clauses)接续源码，尚未编译/运行；一般隐藏计算键及未资格类型/函数仍受各自既有门禁。

PG 把只有 GROUP BY 的块也标为 aggregation；非空既有 INTEGER/BIGINT 分组元组现在复用[原 key-only Aggregate 链](spark-plan.md#native-key-only-distinct)，不再强制函数指令或注入假 COUNT。空键无函数及无函数 grouping sets 的 LP 接入见[覆盖清单](#bound-pg-lp-coverage)，执行资格仍另行检查；普通 COUNT、已有受限 grouping sets 与实际输出作用域认证不变。

切片沿原 Sort→Offset→Limit.apply 节点映射。非负 LIMIT 包含零；未提供 LIMIT（含 PG 已处理的 LIMIT ALL）不制造界限，正 OFFSET 单独保留，OFFSET 0 不生成节点。此包最初要求 offset 和存在时的 limit+offset 在 INTEGER 上界内；后续 LP 范围见[冻结 BIGINT 计数](#bound-frozen-slice-counts)。QueryExecution 的 RDD 准入允许零/空边界进入既有、认证真实 parent 的 NativeEmpty 分支，CollectLimit 也保原 offset-only 交接；没有跳过 child 资格或新增空执行器。非空 TopK 的 Candidate/Final phase、算法选择、严格阈值和回退保持原 owner。

**LP 交接不等于所有物理组合执行接通。** 后继[通用 Range 输入包](rdd-core.md#native-general-range-input)已写入一般 child 的多 Stage 采样/map 交接源码，但未运行认证一般 Join/分组 Aggregate 或关闭 TopK 后的组合；仍按实际 consumer 拒绝未资格图，不以 Gather、强制 TopK 或旧 planner fallback 掩盖。零输入分区、零公开列、取消恢复等组合也未由本包认证。

实际核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 AstBuilder.withQueryResultClauses、basicLogicalOperators.Aggregate、limit.scala 的 CollectLimitExec/TakeOrderedAndProjectExec.doExecute 与 TakeOrderedAndProjectSuite 的空/非空分区片段；AstBuilder 仅作节点映射依据，不移植 parser。当前 PG native_scope_value/native_aggregate_slots/native_block_terminal、适配器、SpecialLimits、QueryExecution 准入、NativeTakeOrdered/CollectLimit binding/backend/NativeEmptyPlanningRDD 及对应测试源码均已核读。DuckDB 仍拥有计算，既有 Shuffle、RDD/Stage/Task 状态权威不变。**未编译、运行测试、新增/修改测试或独立 review；旧 ingress 拒绝零 LIMIT/offset-only/多输入 terminal 的断言尚未更新，下面历史报告不证明本包能力。**

<a id="bound-expression-slice"></a>
#### 一般 LIMIT/OFFSET 表达式（LP-BOUND-94，v25 已接 LP，运行未验）

按本轮确认扩展 NativeQuery v25/composition 17 和 PG block ABI，追加可选
limit_expression/offset_expression。仅在有一般表达式时选 v25；每一角色只保数值
或表达式一种权威，旧 v9–v24 字节布局/解释和现有字面量/外参冻结路径不变。
可与现有 lateral/ProjectSet/窗口字段组合，不新增关系节点、PP 或初始化执行阶段。
PG 只导出 owned 表达式，不用 PG Executor 或常量折叠来识别一般计数。缓存签名
保持表达式结构及角色，允许原参数值/NULL 变化，不允许替换计算或计数权威。

LP 用既有 Sort→Offset→GlobalLimit(LocalLimit(...))，独立 BIGINT 计数不相加；
Local/Global 共享同一真实表达式。DISTINCT ON 先选 seed 代表行；AfterOrder
ProjectSet 先展开，再施加计数。native Binder/LP 按真实输入类型准备 BIGINT Cast，
原显式 Cast、NULL 和可能抛错的表达式均保留，不把动态 NULL LIMIT 换成最大整数。
当前行列、直接 aggregate/window、外引用及相关计数子查询明确拒绝；独立 scalar
子查询保真实 RHS，内部自己的词法相关作用域不因此被当作外部捕获。
已可安全冻结的整数加减及 NULL 计数先归一到冻结边界路径；乘法等未冻结表达式
仍保留真实 BIGINT 初始化表达式，并受 Optimizer After 的未准备表达式拒绝约束。
`expression_slice_counts` 分别断言归一后的精确计数、NULL 边界和未冻结路径，
不要求所有常量表达式都保留原 LP 形状。

CheckAnalysis 的既有 native_bigint_slice_counts profile 对普通 BIGINT 计数允许
NULL 和非 foldable 初始化表达式，原生可折叠负数仍拒绝；NULL LIMIT 表示无上界、
NULL OFFSET 表示零的执行求值责任归后继原生准备。默认 Spark 的 INTEGER/
foldable/非 NULL 校验和 Tail 不变，单遍 LimitExpressionResolver 未因此扩域。
两 read 独立验证实际作用域；Optimizer After 对残留非字面量或 NULL 计数明确拒绝，
不允许逐行求计数。可能被现有合法规则折叠的非 NULL literal 仍需原 PP 资格。
动态 WITH TIES 当前拒绝，原冻结边界路径保留。未知函数/类型和完整执行未开放。

统计对 BIGINT 非字面量/NULL 仅保 child 大小，不求值、不伪造行数或列统计；原
非 NULL 字面量及 Spark INTEGER 访问顺序保留。三条 int4 Limit/Offset 可选规则
原本就保守跳过 BIGINT，本项不引入新的计数算术。原生分析桥使用独立 count scope，
避免把计数错误复用成聚合/窗口/ProjectSet 的 carried 行字段，并保留类型 observer。

依据固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的标准
Limit/Offset、CheckAnalysis、三条规则及统计 visitor/相关 suites；DuckDB 2.0.0
BindLimitValue、BoundLimitNode、physical_limit.cpp 和 test_limit.test 的 BIGINT、
NULL、子查询与负数合同；PG REL_17_4 nodeLimit.c 只作前端时机对照，不导入
其 Executor。与 Spark 的必要差异限显式 native count profile，计算仍归 DuckDB。

断言源码覆盖 codec/旧版/analysis/ABI/缓存签名、双重权威/类型/作用域拒绝、NULL/
算术/独立子查询、共享计数与克隆、排序/选行/切片、默认/native profile、未知统计/
可选规则及 After 拒绝；独立原生 SQL 仅作语义参考。未编译、运行测试、SQL 或
依赖准备，无运行报告；不把 LP 接线当作初始化、PP 或实际 PG Portal 执行认证。

<a id="bound-frozen-slice-counts"></a>
#### 普通 LIMIT/OFFSET 的冻结 BIGINT 计数（源码已写入，未运行）

`Builder::terminal` 保持 Spark 的 `Sort → Offset → Limit.apply`，其中 Limit 为
`GlobalLimit(LocalLimit(child))`；count 与 offset 各自保存，不在 adapter 中相加。
已有 PG 描述接受非负 signed BIGINT 常量和已冻结外部参数；NULL LIMIT 表示无上界，
NULL/零 OFFSET 不生成 Offset。本项不改变前端求值时机、不扩展描述或一般计数表达式。

当 offset、limit 及其候选和均在 int4 内时保留原 INTEGER 节点，沿既有策略接线；
否则两项存在的计数统一用 BIGINT literal，包含零 LIMIT、offset-only 和
`INT64_MAX + INT64_MAX` 的独立计数。这里只判断是否需要更宽节点，不求溢出的和。
默认 CheckAnalysis 保 Spark INTEGER/非 NULL/非负/foldable 门禁；原生 Analyzer 配置显式
开启 `native_bigint_slice_counts`，允许 Limit/Offset 的非负 BIGINT，Tail 仍按默认合同。
窄 INTEGER 配对仍校验候选和，不能以 profile 开关绕过 int4 下游算术保护。

`EliminateLimits`、`EliminateOffsets`、`LimitPushDown` 的 int4 求值/Least/Add 分支对
宽计数及相关混合配对保守跳过；不新增 BIGINT 算术改写。节点复制与标准 Limit 配对保留
原表达式；`IntegerLiteral` extractor 与 maxRows 保持原 Spark 合同，宽计数的严格上界
可保未知。统计访问器读取实际 BIGINT literal，不截断；宽 OFFSET 的 child 行数未知时
保未知，不能把未知当空输入。其余表达式求值仍由原 DuckDB evaluator 提供。

现有 SpecialLimits/BasicOperators 的计数匹配仍只接受 INTEGER，本项不新增 PP；
未被其它合法优化消除的宽计数交给现有 planner 的 `No plan for` 拒绝。
本冻结计数增量未扩单遍 Resolver/相关组合；一般计数后续见 [LP-BOUND-94](#bound-expression-slice)，执行仍有独立门禁。

实际核读 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`**
的 `basicLogicalOperators.scala`（Limit/GlobalLimit/LocalLimit/Offset）、
`CheckAnalysis.scala` 的计数检查、`Optimizer.scala` 三条规则、
`SizeInBytesOnlyStatsPlanVisitor.scala` 的 Global/Local/Offset 统计，以及
`AnalysisErrorSuite`、`CombiningLimitsSuite`、`OptimizeLimitZeroSuite`、
`EliminateOffsetsSuite`、`LimitPushdownSuite` 相关段。
DuckDB **v2.0.0** 固定源码的 `Binder::BindLimitValue` 用 BIGINT 绑定行数，处理 NULL
和负值；`test/sql/order/test_limit.test` 覆盖 NULL/负值和 LIMIT/OFFSET 组合。
本项只采用其冻结计数域，不移植动态/子查询求值。

新增源码断言覆盖 int4/宽边界、排序/无排序、offset-only/零、节点复制、三条规则保守路径、
混合计数、默认/native 分析校验、宽统计和实际 planner 拒绝；更新旧 Window terminal 的
int4 拒绝断言。**未编译、未运行任何测试，无运行报告**；源码断言不代表 PG 协议、
完整优化器或 Worker 运行认证。

以下为此前限定输入域的历史证据；当前源码边界以上节为准。

2026-11-24 [Builder::terminal](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp)已接入单个固定输入、非聚合/Join terminal的正LIMIT及可选非负OFFSET；产品构建已通过；五项C++/工程聚焦及正式PG spark-read通过，**d2bd3990独立固定快照审查未发现可操作问题**。有序首域要求每个ORDER BY是已出现在实际直接投影中的Column，可保重排、别名、同值多投影、多键独立ASC/DESC与NULL顺序。其构造从真实Project开始，按global Sort→Offset→原Limit::apply形成永久节点；无序正LIMIT沿同一helper省略Sort，不注入排序或强制TopK。原SpecialLimits选择、严格阈值与fallback不变，后续[TopK](rdd-core.md#native-take-ordered-rdd)/[CollectLimit](rdd-core.md#native-collect-limit-rdd)仍拥有各自执行域；LP构造不代表策略fallback的所有执行形状已经接通。

2026-11-25 普通无LIMIT的ORDER BY支持已直接投影属性及单固定来源的隐藏直接列，不注入Offset或Limit，连接[固定单来源普通全局排序](rdd-core.md#native-fixed-source-global-sort)。当时有slice要求正LIMIT及原INTEGER范围；该限制已由[可选切片源码](#bound-terminal-output-scope)替代。新增ingress源码断言根节点、直接Project子节点及真实键身份，保留现有LIMIT与拒绝断言；本增量未编译、未运行测试，前述2026-11-24运行证据不覆盖该新增路径。

PG已解析排序表达式先经既有scalar映射取得真实当前作用域表达式，再按实际绑定表达式匹配 Project 的 Alias.child（直接列依据 ExprId），绑定到对应 Alias.to_attribute()。同源值有多个投影时选第一个真实匹配输出，保留其它输出各自ExprId；不按输出名、相同类型或ordinal猜测排序列。原native bind_order对实际Project输出核验比较事实；本增量不重做PG名称解析。uint64计数在转换INTEGER literal前校验offset及存在时的limit+offset≤INT32_MAX，不在C++重算行值或实现候选排序。

实际核读固定Spark4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`的AstBuilder.scala:1257–1268、1304–1323：query输出之后添加global Sort，再Offset，最后Limit；ResolveReferencesInSort.scala:53–69先按真实child.output解析，缺失属性才补列并在Sort外投影回原输出。这里复用已绑定PG源身份与永久节点，未移植Spark parser；普通无LIMIT直接列的缺列恢复见下段。当时的聚合/Join terminal、offset-only/LIMIT ALL 和零 LIMIT 的入口限制已由[输出作用域包](#bound-terminal-output-scope)替代；WITH TIES 后续按[标准节点组合](#bound-selection-lp)接入 LP；普通 LIMIT/OFFSET 的超 INTEGER LP 接线见[冻结 BIGINT 计数](#bound-frozen-slice-counts)；未资格复杂键和真实后端输入域仍有独立边界。相关后续归本adapter及[零域owner](spark-plan.md#source-free-zero-partition-boundary)，不能因隐藏直接键接通就宣称整个排序表达式族已支持。

普通Sort隐藏键沿已有[ResolveReferencesInSort](catalyst-rules.md#resolve-references-in-sort)的 `apply_bound` 接缝，复用同一个ColumnResolutionHelper缺列传播和Sort外原输出投影：PG的occurrence/column_id已解析，不再以名称或输出标签解析；可见直接Alias仍选原来的第一个真实输出身份，缺失键保留源ExprId并按集合补入孩子Project，重复排序项不重复补列。新增形状为 `Project(original output, Sort(Project(original expressions + missing attributes, child)))`；在补列后按实际扩宽输出取得native order证明。隐藏列在采样、Range Shuffle和DuckDB Order期间仍存在，末端DuckDB Project只恢复原公开属性。裁掉排序键后PP可不再表达该列的排序/Range属性，不能伪造可见排序键；真实分区顺序与局部有序流仍须保持。

隐藏直接键的历史增量允许正LIMIT及可选非负OFFSET，当时要求limit+offset≤INT32_MAX（后续 LP 范围见[冻结 BIGINT 计数](#bound-frozen-slice-counts)），LP保持原Limit.apply作用于 `Project(original output, Sort(expanded Project))`，不提前改成upper、不重排公开ExprId。原SpecialLimits按upper与topKSortFallbackThreshold的严格小于关系选择TopK；相等、超过或阈值0均保留原CollectLimit fallback，不强制TopK或换成另一套GlobalLimit规划。执行范围与顺序适配归[Collect/TopK owner](rdd-core.md#native-collect-limit-rdd)，该历史增量未开放的 Join/Aggregate、offset-only 和零 LIMIT 入口现见[后继作用域包](#bound-terminal-output-scope)；复杂键及 source-free 仍按实际资格限制。新增ingress源码断言覆盖上述LP形状/计数及拒绝边界；本增量未编译、未运行测试。

实际核读同一固定Spark的 `ColumnResolutionHelper.scala:43–100`、`ResolveReferencesInSort.scala:52–69`、`basicPhysicalOperators.scala:ProjectExec`、`ShuffleExchangeExec.scala:334–370`，以及 `AnalysisSuite.scala` 的“resolve sort references - filter/limit”两组补列断言与 `SQLQuerySuite.scala` 的SPARK-6145隐藏排序键案例。通用Analyzer保留名称解析/聚合/ALL/outer分派；新已绑定入口跳过这些PG已完成或本次未授权的解析，仅共用缺列传播与输出恢复。不新增执行阶段、消息字段或排序实现。新增ingress/共享helper源码断言及双Worker测试源码覆盖混合/多隐藏键、误导别名、重复键/输出、方向/NULL、非空/全过滤/空文件/field-ID映射及同一计划重放；完整结果期望由独立DuckDB SQL产生。**本增量未编译、未运行测试，未取得PG协议或Worker运行验收；关闭可选优化的必要Range Exchange/末端投影路径目前仅有源码覆盖。**

原 BIGINT 列加减整数常量排序键路径继续保留，可与直接列混排并沿原 Sort/TopK/CollectLimit 交接。已认证表达式域现由 [B03](catalyst-rules.md#optimizer-basic-sql-closure)扩展：完整已绑定算术及隐藏计算键可先在真实 Project 中生成槽；重复键复用、公开身份恢复及现有 Range 输入域资格均保留。LP 构造与全来源组合的运行资格分开，未运行的新增域不能引用早期 terminal 验证为证据。

必要物理准备在可选规则及 EnsureRequirements 之前处理已选 SortExec/TakeOrderedAndProjectExec：在原孩子（含 Filter）之后插入同 Task 的 DuckDB Project，生成新 ExprId 的内部键槽；现有排序/Range sampling、map routing 和 TopK 只消费这些真实槽。普通 Sort 外 Project 恢复原输出，TopK 保留原 final projectList/offset，候选阶段携带键。该适配不新增 Stage、协议或 C++ 行计算，不将 `b+1` 简化为 `b`；NULL 保留、BIGINT 溢出必须报错，过滤掉的行不提前计算排序表达式。准备幂等，关闭可选优化仍有此路径。

上游核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `SortExec.scala:createSorter`（RowOrdering/BindReferences 保留表达式）、`ShuffleExchangeExec.scala:prepareShuffleDependency`（sampling 与主 map 的 UnsafeProjection 均计算实际排序子表达式）、`limit.scala:TakeOrderedAndProjectExec.doExecute`（完整候选、最终 offset 后投影）；对照 `SortSuite.scala`、`TakeOrderedAndProjectSuite.scala`、`PlannerSuite.scala` 的排序/NULL、Sort+Limit 和阈值断言。与 Spark 的保留差异是本地表达式及排序由 DuckDB 2.0.0 执行，跨任务沿既有原生槽运输；不是移植 JVM comparator/codegen。现有 intrinsic kernel 拥有 NULL/溢出与恢复核验，本次不引入新算术实现。

本轮仅完成测试源码：ingress 的实际表达式/身份/拒绝边界（含 int4 常量拓宽及越界描述拒绝）、必要准备的局部/全局 Sort 与 TopK 槽和幂等、双 Worker 完整有序结果与独立 DuckDB SQL 对照、NULL/重复键、空文件/全过滤、LIMIT/OFFSET/相等及零阈值回退、安全边界值、正负溢出及先过滤再算键。关键预期分别来自上述 Spark 调用链、既有检查溢出算术合同和独立 SQL，不以 actual 推 expected。**按用户要求未编译、未运行任何测试；新增能力仍需匹配制品的运行验收。**

<a id="native-pg-bigint-project"></a>
#### BIGINT 计算列与排序的交接

Project 已由 [B03](catalyst-rules.md#optimizer-basic-sql-closure)接入完整已认证 scalar 域，包含嵌套 Add/Subtract/Multiply、限定除法、ABS、typed 字面量与 CASE/COALESCE/NULL 组合；真实定义、精度、环境、ANSI及输入作用域仍必要。原 `column_offset` 是兼容子路径，不再是所有计算列的资格边界；Join/聚合消费者仍独立核验真实输入和 producer。计算仍由 DuckDB Project 执行，无新增阶段、协议或行解释器。

PG 已将 ORDER BY 输出别名/序号展开成有源身份的表达式。adapter 按完整已绑定表达式的 `semantic_equals` 匹配 Project 中第一个真实 Alias.child，并使用其输出属性排序；不以输出标签猜测，也不因加减单调性改为按原列排序。相同计算值的多个公开输出保留不同 ExprId；常量/操作符/来源不同不被误配。未公开的排序表达式仍沿补源属性、内部键槽、最后恢复输出的原路径。SpecialLimits 保留原严格阈值、候选完整输出及 final offset/project，默认优化与关闭可选优化的必要执行路径一致。

Analyzer 与 Optimizer 的表达式校验现恢复各实际 native 算术定义并递归核对完整子树，不再只限根Alias/SortOrder中的offset形状；未绑定、失效定义与非BOOLEAN Filter仍拒绝。PG输出身份、缺列恢复及Sort/Limit装配的固定Spark依据保持，下方原增量证据只覆盖当时的限定域；B03实际改动和未运行范围归集中owner。

本增量测试源码覆盖：Add/Subtract × BIGINT/int4 常量、公开重复计算列和误导标签、匹配计算列与不同常量隐藏键、无 ORDER BY/普通 Sort/TopK/相等及零阈值回退、单/多分片、NULL、空文件/全过滤、安全边界值、正负溢出及先过滤移除溢出行；真实 Worker 有序结果对独立 DuckDB SQL，无 ORDER BY 只比较袋结果。另直接核查 Analyzer/Optimizer 拒绝未绑定定义和非 BOOLEAN Filter。**未编译、未运行测试、未取得 PG 或 Worker 运行验收；旧运行报告不覆盖新增路径。**

<a id="native-pg-bigint-filter"></a>
#### BIGINT 加减表达式的 WHERE 比较

WHERE 与 Join ON 使用同一已认证 scalar/比较构造和实际字段作用域，支持嵌套算术、显式 Cast/NULL 测试及 CASE/COALESCE 组合；不把算术值直接当 BOOLEAN。比较操作数沿用 [PG 比较类型绑定](#pg-comparison-binding)，随后恢复 native comparison 证明。原 BIGINT 列加减整数常量比较继续成立，其余原限制已由 [B03](catalyst-rules.md#optimizer-basic-sql-closure)中逐项资格替代；DOUBLE除法默认门禁按用户确认保留。

`compile_native_filter` 显式启用 `preserve_checked_arithmetic`；Join在原候选对域另以Required/Wrap保护完整谓词，BOOL子树保护由共用编译器继承。在恢复定义并替换真实槽后，对实际可抛错ANSI二元/unary及DATE算术复用 DuckDB `ExpressionBarrier::Wrap`。不把检查溢出的运算经比较移项消掉，不吞错误，也不关闭整个 DuckDB optimizer；屏障随原生树运输，无新 Task 字段。BOOL子树（含值位置比较及IN降低）也保护含checked算术的操作数，防止Project/CASE中的MoveConstants消掉错误；普通无比较算术Project保持既有优化合同。完整子树/来源/错误边界和未运行状态见[B03 owner](catalyst-rules.md#optimizer-basic-sql-closure)。

本轮实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `basicPhysicalOperators.scala:FilterExec`（BOOLEAN 谓词、IsNotNull 输出属性、真实 condition/child.output evaluator）、`Optimizer.scala:CombineFilters/PushPredicateThroughNonJoin`，以及 `FilterPushdownSuite.scala` 的冗余 Filter、非确定性拒绝和 SPARK-16164 逻辑顺序断言。保留原 CombineFilters 对 throwable 外谓词不合并的规则与本项目现有优化链；不在入口拆分、提前求值或人为重排 AND/OR。Spark 源码明确不保证查询谓词求值顺序；不能将同一 WHERE 内的书写顺序视为防溢出保证。局部计算继续由 DuckDB 2.0.0 拥有，核读其 `execute_conjunction.cpp` 的 selection/adaptive permutation、`filter_pushdown.cpp`/`pushdown_projection.cpp` 的屏障与投影移动约束，以及 `move_constants.cpp` 的整数比较移项、`expression_barrier.hpp` 和 `generic/barrier.cpp` 的原生屏障实现（原值引用、fallible 标记及 special NULL handling）；未移植 JVM predicate/codegen 或新故障恢复机制。此前“Filter 之后的 Project”边界与同一 WHERE 内 AND 子项是不同求值边界，不混用运行保证。

原 offset Filter 的比较/typed NULL/AND/OR/屏障/恢复及错误输入断言继续保留；B03按新资格更新先前对嵌套算术、乘法、NULL测试和Join/聚合输入的拒绝断言，并新增typed算术及实际相邻安全Filter域的Task源码断言。现有 Worker 场景仍由原入口和独立 DuckDB SQL核对袋结果、排序、极值和收尾。所有本轮修改均未编译、未运行；旧报告不覆盖新增域。

[现有ingress单测](../../modules/query/native_planning/tests/catalyst_query_test.cpp)新增LP形状/计数、误导标签下的真实ExprId、重复同值独立输出、方向/NULL、native order编译、无序LIMIT和拒绝边界；[正式spark-read场景](../../scripts/pg_spark_read.py)新增四条代表查询及拒绝后的有序读，保原双Worker、三源occurrence、NULL/重复数据与5s RPC预算。本次五项选择通过，其中ingress/native_read_planning/SpecialLimits/模块四主项及documentation六cases均通过；正式PG代表查询亦已通过，逐查询结果与限制归[应用owner](catalyst-catalog.md#pg-terminal-到现有-topkcollectlimit-执行链)。EXPLAIN的2Stage/3map+1Final只证明规划域，不是selected Attempt运行证据，region封装下也不能仅凭其顶层摘要声称实际TopK/Collect节点身份；该执行证明仍由原RDD/EP测试承担。

### 固定来源分片输入域

[SourcePartitionDomain](../../modules/query/plan/include/lemo/plan/source_partitions.hpp)仅借用固定ranges和empty标志，不能保留该同步视图；拒绝vector临时值。分片、打包、完整覆盖校验原算法移至domain入口，原FixedSource四个API保留签名、默认参数和函数地址兼容。未分配SourceId/ValueId/Task port，不构造不完整FixedSource。私有[fixed_source](../../modules/query/native_planning/src/fixed_source/fixed_source.cpp)共享原query固定schema/snapshot四项检查及physical footer转换；原错误身份、顺序、重复文件occurrence、rowgroup覆盖/预算和file_row_number碰撞保护保持。它不发现latest、不打开新reader，不改变metadata read pin所有者。

本批native Analyzer能力检查和collation组件仍只到原生表达式绑定边界；实际Session/PG入口选择及SparkPlan→运行图尚待接入，不能以组件测试宣称生产切换。

### Native read Analyzer 与固定 Scan 的查询装配

[读会话](../../modules/query/integration/src/native_read_session.cpp)创建 ReadAnalyzer，供 [QueryExecution](spark-plan.md#query-execution) 分析查询。规则顺序、固定点限制及计划复用时的检查由[分析器入口](catalyst-rules.md#analyzer-hybrid-entry)维护。前端已绑定的结果与分析器新增的转换分开核对，见 [CASE 与 COALESCE](catalyst-expressions.md#conditional-result-binding) 和[类型转换列表](catalyst-rules.md#native-read-type-coercion)。
<a id="native-read-analyzer-extensions"></a>
#### 查询级 Analyzer 扩展供给

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 `BaseSessionStateBuilder.scala:212–279` 将 resolution、hint、post-hoc resolution 和 check 扩展交给同一 Analyzer；本项目沿现有 `Analyzer` / `CheckAnalysis` 扩展点适配，不另建分析执行器或替换原默认批次。[NativeReadSessionOptions](../../modules/query/integration/include/lemo/cli/native_read_session.hpp) 已将四类列表交给真实 Session 的 ReadAnalyzer，规则与检查闭包按现有 Member/Trace、store/read 合同持有，调用方退出后仍由该查询保活。这里采用显式 C++ 列表，不迁入 JVM 插件加载或反射。

扩展规则不取得新的类型、目录或调度权威，不绕过原生输入资格与 CheckAnalysis。空扩展保持现有默认链；扩展异常沿原分析失败边界传播。实际读取固定 `SparkSessionExtensionSuite.scala:88–104,133–184` 的规则/检查注入及 hint 执行主题，两个上游文件的 SHA256 和 Git blob 均与固定移植索引一致；未运行上游测试。[native_read_session](../../modules/query/execution/tests/native_read_session_test.cpp) 增加真实 Session→QueryExecution→Analyzer 的阶段与注册顺序、空扩展隔离、四阶段失败及作用域恢复、错误扩展输出的资格拒绝、跨 GC 保活及末根释放断言。实现及断言已写入，尚未构建或运行本批测试。完整入口、目录/View、缓存与子查询组合仍按各自 owner 推进，不能以这一供给接口关闭完整 Analyzer 模块。进度关联 `CORE-ANALYZER-EXTENSIONS` / `T20`。

[make_native_read_analyzer_settings](../../modules/query/native_planning/include/lemo/native_planning/catalyst_analyzer_settings.hpp)接收同一真实SQLConf、CatalogManager、hint handler、名称resolver及共享Connection，返回原AnalyzerSettings；不替换Analyzer/Hybrid/CheckAnalysis。RuleExecutor沿真实SQLConf工厂，scope身份及case/ANSI配置漂移强制拒绝。每个native helper闭包各自强持Connection，包括被单独取出的coercion/cast/checker回调；不用无类型owner附件。[工厂实现](../../modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_settings.cpp)提供查询时钟、时间戳转换、目录解析及检查服务。读会话在激活的查询作用域内使用它们。视图查找依赖传入的 lookup，时间戳求值服务本身不能证明任意来源支持时间旅行。

[make_native_fixed_read_builder](../../modules/query/native_planning/include/lemo/native_planning/fixed_scan.hpp)按值取得入口已固定的 TableCatalog，内部共享不可变目录；每个occurrence独立builder/Scan/Batch，NativeFixedInput/Partition保持该owner及原PhysicalSourcePartition。batch消费分片时先完成原policy和覆盖校验再发布，失败沿BatchScanExec懒初始化重试，成功保持身份；不会提前分配SourceId/ValueId/port、重新发现latest、读取数据或取得read pin。schema/snapshot事实仍只有固定目录一份权威；需要 read pin 的来源由入口管理其生命周期。SparkPlan 构图和 Stage/Task 调度在 builder 之外，见[物理计划](spark-plan.md)与[调度](spark-scheduler.md)。

### NativeQuery grouping sets 的 LP 接入

本单元补齐标准 Aggregate 的入口，不扩 NativeQuery 协议，不改变 PP/执行资格。
绑定后入口按 `NativeQueryBlock.groups` 声明顺序和 `grouping_sets` 索引列表构造标准
`GroupingSets`，保留多键、计算键、重复集合及空集合，不再限定 `((key), ())`。
原始 GroupingSets 是待必要分析降低的标准占位表达式，不能据此宣称原始树已 resolved。
HAVING 沿 Aggregate 输出绑定；key-only 分组、未公开引用的聚合槽，以及无键/无函数的
全局 Aggregate 均保留，不补造 COUNT。

`GROUPING` 在投影、HAVING、ORDER BY 中递归收集，逐参数引用标准 Grouping 输出，
用标准 ShiftLeft/BitwiseOr 组合，再经原生绑定转换为 PG INTEGER；右端参数对应最低位。
普通 GROUP BY 的合法参数对应常量零。收集器也遍历 distinct_on 表达式，其选行组合接入见[选行合同](#bound-selection-lp)。

依据固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`grouping.scala`、`Analyzer.scala::ResolveGroupingAnalytics.constructAggregate` 和
`AnalysisSuite.scala` 的分组分析断言；PG 17.4 / `REL_17_4` 的
`execExprInterp.c::ExecEvalGroupingFunc` 及 `regress/sql/groupingsets.sql`。
本地 Grouping 保留已有原生 BIGINT 合同，PG int4 差异在输出表达式转换。
复用 `lower_native_grouping_sets` 的必要降低；其 grouping-id 位宽、共享求值资格及
函数/类型覆盖仍有边界，不把入口放开等同于任意大分组家族或所有表达式组合已经闭合。

`catalyst_query_ingress` 补充多键、集合顺序、重复/空集合、HAVING、key-only、
多参数位序、普通分组零值、全局空输出与非法参数的结构断言源码。
仅静态审查，不编译、不运行测试；下游执行和 AQE 未在本单元验证。

<a id="bound-controlled-value-window"></a>
### NthValue / Lead / Lag / NTile 的标准边界与 PG 控制差异

| PG 调用 | 直接标准映射及输出 | 必须保留的 PG 控制合同 |
|---|---|---|
| nth_value(value, offset) | 正 int4 Literal 用已有 NthValue 原生绑定；结果继承 value 类型/注释 | offset 按当前行求值，NULL 结果为 NULL，非正值是运行错误；value 取目标 frame 行；仍需特殊帧后续接入 |
| lead/lag(value [, offset [, default]]) | 可表示 int4 Literal（省略为 1）用已有 Lead/Lag；default 省略为同类型 NULL，保原生 offset 专用 frame | offset 可逐行/NULL；default 仅目标越界才求值；取值不受用户 frame 影响，但 PG 帧偏移初始化/NULL/负值检查不能删；安全常量 ROWS/GROUPS 后继见 LP-BOUND-108，一般初始化仍待接，Lag INT_MIN 不强做 int4 取反 |
| ntile(buckets) | 正 int4 Literal 用已有 NTile，native BIGINT 结果经标准 Project/Cast 导出 PG INTEGER | buckets 在 PG 分区状态尚未初始化时读取，NULL 当行返回 NULL且后续仍可尝试初始化，非正值是运行错误；不受用户 frame 影响 |

实读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`windowExpressions.scala` NthValue/FrameLessOffsetWindowFunction/Lead/Lag/NTile，及已读
DataFrameWindowFunctionsSuite 的导航/分桶断言。其原生绑定冻结 offset/buckets，NthValue/NTile
还要求正值；本地 `catalyst_value_window.cpp`、`nth_value.cpp` 与排名绑定的约束也已核对。
PG 17.4 / `REL_17_4` 的 `windowfuncs.c::window_nth_value/leadlag_common/window_ntile`
逐行控制、NULL/错误、越界默认值及初始化状态不同。另核 PG `pg_proc.dat` 的
Lead/Lag 无 prosupport，以及 `nodeWindowAgg.c` 的帧偏移初始化检查；该域仍列 LP-BOUND-09。
源算法只作为合同，不迁入 C++ 执行。

因此先用标准节点；没有合法冻结值证据时，使用限定这四个函数的
[BoundValueWindow](../../modules/query/native_planning/include/lemo/native_planning/catalyst_bound_value_window.hpp)
表达 PG 17.4 语义。其字段保函数名与完整参数，JSON 显式记录语义版本、控制求值域、NULL、
默认值与忽略 frame 策略；保守 nullable/throwable/non-deterministic，不伪造原生可执行定义。
未冻结的 foldable 控制也保留，不在 adapter 求值来提前冻结或提前触发 PG 运行错误；
不吞原生绑定失败改走该描述。First/Last value 已走标准映射，不纳入此 provider。

所有参数留在调用内。标准 Lead/Lag 使用已有专用 offset frame；PG 控制描述保原参数，
NTile 依 PG prosupport 按调用归一化；Lead/Lag 前端保留原 frame 偏移，LP 对未承接的
偏移初始化明确拒绝，不能因取值不依赖 frame 就删除这些求值/错误事实；NthValue 仍保 frame。
多个 Window spec 先分组，再按原槽序恢复输出；NTile 的 native/PG 类型转换也在该标准
Project 中完成，不泄漏辅助输出。native 继承类型与 PG 默认值类型不一致等组合仍有
LP-BOUND-07/10 边界，不以此宣称所有类型已经等价。

`controlled_value_window_lp_ingress` 补固定/动态/NULL/零/负/最小值/未冻结控制、可省参数、
默认值位置、专用 frame、导航帧初始化拒绝、描述克隆和交错分组输出转换的结构断言源码。
仅静态审查，未编译、未运行；未新增 PP/Worker 支持或测试运行证据。

<a id="bound-first-last-value"></a>
### First/Last value 的标准映射

固定 Spark FunctionRegistry 将 first_value/last_value 分别注册为 First/Last 别名，
不要求另一个值窗口关系节点。本 adapter 复用已有原生 First/Last 定义，并用标准
AggregateExpression 放入 Window；PG 固定为 RESPECT NULLS，显式绑定 ignore_nulls=false。
参数保留调用内，不能为了接线把值表达式提到更早的 Project。当前接入[静态 ROWS](#bound-static-rows-window)
及[冻结数值 RANGE](#bound-frozen-range-window)，原有 RANGE 前缀/整分区仍保 peer，整分区两种帧等价表示；特殊帧仍归 LP-BOUND-09。
结果继承参数的实际 native 类型/注释，SUM 内部 HUGEINT 不提前变为公开 DECIMAL；
复用最终公开类型桥，各公开 Alias 保独立身份。不扩 ordinary Aggregate 的 PG 函数白名单。

实读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`FunctionRegistry.scala` 别名、`FirstLastTestSuite.scala` 的 NULL/空状态断言；
PG 17.4 / `REL_17_4` 的 `windowfuncs.c::window_first_value/window_last_value`
按 frame head/tail 取值并保 NULL 的合同；本地 `bind_native_first/last`、NULL policy
认证与 `compile_native_basic_window_expression` 已核读。采用现有绑定，不迁移逐行状态算法。

这项对账收回“六个值窗口函数统一需要新 provider”的草稿假设：first/last_value 无需
新增类；NthValue/LeadLag/NTile 的控制差异已按[后续控制合同](#bound-controlled-value-window)接线，
完整 frame、导航帧初始化和类型组合仍未闭合。
`first_last_value_lp_ingress` 补类型、NULL policy、frame、参数位置、重复别名和内部返回桥
结构断言源码；未编译、未运行测试或验证 PP/执行的求值行为。

<a id="bound-window-functions"></a>
### Window 标准函数与聚合 FILTER

PercentRank/CumeDist 复用已有标准节点与固定原生定义，输出 DOUBLE。
PercentRank 用所需 ROWS 帧；CumeDist 用所需 RANGE 帧保完整 peer。
PG 的五种排名函数不受用户 frame 影响，frontend 按 PG prosupport 在每个调用上
归一化为无偏移/排除的载体，避免无 ORDER 默认完整帧使排名在描述入口被拒绝；
同一 WindowClause 的普通聚合仍保原帧。LP 构造再按标准函数所需帧表示。

Window 与 ordinary Aggregate 复用已有 24 名 canonical 注册，保统计、布尔及回归
参数元组，仍由原生 Binder 决定函数与结果类型；不把该注册等同于 PG 所有 OID/类型可达。
PG aggregate FILTER 用标准 AggregateExpression.filter 留在 Window 中，不把它改成
输入 Filter，也不把其参数提取到更早的 Project，以保拒绝行的参数求值边界。
本地已绑定 Window 接入不再经过 Spark SQL ExtractWindowExpressions 的 FILTER 语法拒绝，
该原规则的未绑定 Project/SQL 路径保持原合同；不新增关系节点、provider 或执行算法。

实读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`windowExpressions.scala` PercentRank/CumeDist 所需帧、`Analyzer.scala::ExtractWindowExpressions`
的 FILTER 拒绝与 `DataFrameWindowFunctionsSuite.scala` 分数排名/统计窗口断言。
PG 17.4 / `REL_17_4` 的 `windowfuncs.c` 分数排名公式及 prosupport、`regress/sql/window.sql`
的 FILTER、统计/布尔窗口语义已核读。DuckDB 2.0.0 `bind_window_expression.cpp` 的
aggregate 绑定与独立 Filter 字段，以及本地 `bind_native_catalyst_aggregate`/排名定义与
typed read 消费者已核读；不在 C++ 计算分数排名或聚合状态。

`window_function_lp_ingress` 补标准节点/帧、24 名 canonical 聚合有/无 FILTER、完整参数
及可溢出参数仍留在调用中的结构断言源码。未编译、未运行或验证 PP；剩余值导航、
特殊 frame/FILTER 组合与 PG 表达式/类型全集继续保留在 LP-BOUND-07/09/10。

<a id="bound-static-rows-window"></a>
### 静态 ROWS 帧到标准 Window

已有 NativeQuery 的 `start/end`、`start_offset/end_offset` 直接映射为标准
SpecifiedWindowFrame(RowFrame, lower, upper)：无界和 CURRENT ROW 使用原特殊边界，
PRECEDING/FOLLOWING 使用负/正 BIGINT Literal，零偏移保留为有符号零。
覆盖前缀、后缀、滑动、同点及逆序数值边界；INT64_MAX 范围内的偏移不按现有 EP 的 int4 域截断，
PP/执行不具备资格时由原下游明确拒绝。未新增协议、关系节点或执行算法。

固定 Spark 的默认 frame 校验拒绝数值 lower>upper，DuckDB 则把这些帧视为空帧。
adapter 通过现有 SpecifiedWindowFrame 的显式原生 ROWS 语义字段保留此差异；
真实边界比较事实仍由原生 GreaterThan/常量绑定提供，不把 greater=true 伪造为 false。
默认 Spark 路径及 RANGE 校验不放宽，原生语义随复制、规范化与重新绑定保留。
接口细节和源测试依据归[Window 表达式](catalyst-expressions.md#window-表达式规格与-frame)。

COUNT/普通聚合、first/last_value 与 NthValue 复用同一帧转换；排名/导航/NTile 沿各自
既有所需帧/忽略帧合同，不由此删除导航偏移初始化拒绝。数值 RANGE 的后继接入见[冻结偏移](#bound-frozen-range-window)；
固定 GROUPS 见 [LP-BOUND-55](#bound-groups-window)；EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；动态 ROWS/GROUPS 控制、非字面量 RANGE 偏移/日历语义仍属 LP-BOUND-09，不记作本项完成。

`static_rows_window_lp_ingress` 已补 12 类边界、五类函数、有/无 ORDER、DESC/NULL 策略、
重复公开槽、BIGINT 极值、超过 int4 的偏移及非法无界拒绝的结构断言源码；原 EXCLUDE 拒绝断言由 LP-BOUND-106 更新。
该入口不编译任务窗口，不以现有 PP 资格替代 LP 构造；按用户要求未编译、未运行测试，
未宣称正式 PG 或 Window 执行验收通过。

<a id="bound-typed-rows-window"></a>
### 固定 ROWS 偏移的表达式载体（LP-BOUND-54，已接线，运行未验）

PG REL_17_4 `parse_clause.c::transformFrameOffset` 将 ROWS 控制转换为 int8；
`native_window_value` 实际把它导出在 start_expression/end_expression 中，而非旧的
start_offset/end_offset 数值字段。原 LP-BOUND-21 只接受后者，固定整数的真实
表达式载体仍被 static_rows 门禁拒绝。本项只补该已有描述的静态整数域，不改
wire/ABI、默认 Spark frame、PP 或动态初始化协议。

入口接受 signed SMALLINT/INTEGER/BIGINT Literal 及仅含这些类型、每层均在目标
范围内的整数常量 Cast 链。先逐层证明形状/数值范围并拒绝负值，再由现有 scalar
和原生常量编译器验证实际 Cast 结果非 NULL、整型且等于被证明的值；不直接以
C++ 转换替代真实 kernel。随后复用[静态 ROWS](#bound-static-rows-window)的
正/负 BIGINT Literal 与原生空帧标记，两个边界按 lower/upper 顺序准备。
本项初始只处理上述字面量/Cast，未接一般控制；原生 total 常量函数/计算后继见
[LP-BOUND-89](#bound-total-constant-frame)。ROWS NULL、未证明安全的 Cast、非整数域、
动态/可抛错控制继续拒绝，导航安全常量控制后继见 [LP-BOUND-108](#bound-navigation-constant-frame)，一般初始化仍拒绝。

核读固定 Spark 4.0.1 windowExpressions.scala 的 foldable frame/RowFrame 合同；
BIGINT 和逆序空帧仍为 LP-BOUND-21 已记录的原生差异。PG window.sql 的 ROWS
滑动/前后边界，以及 DuckDB 2.0.0 bind_window_expression.cpp 的 BIGINT 控制、
test_window_rows.test/test_empty_frames.test 的 ROWS/空帧例已核读。
新增 ABI/参数签名、codec、整数和 Cast 链、int4 外/INT64_MAX、五类函数、
逆序帧及 NULL/负数/算术/越界 Cast/行引用拒绝断言源码；仍沿 LP 构造路径，
不能据此推断 PP 已支持宽偏移。按用户要求未编译、未运行测试、实际 PG 或 Window
执行。固定 GROUPS 的后继组合见 [LP-BOUND-55](#bound-groups-window)；EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；一般控制、日历与完整组合继续归 LP-BOUND-09/10。

<a id="bound-groups-window"></a>
### 固定 GROUPS 帧的标准组合（LP-BOUND-55，分区聚合场景已验证）

Spark 4.0.1 windowExpressions.scala 仅有 ROWS/RANGE；本项不新增 GROUPS LP
或 frame 类。沿固定 DenseRank 的连续 peer 序号与标准 Window/Project/Cast，
先按原 partition 和完整 ORDER（方向/NULL 策略）得到组号，再以升序组号上的
原生 RANGE 表达前后组距。相同 peer 规格共享该构造，不同键/方向不共享；
原窗口函数、FILTER 和参数不提到辅助排序前求值。原分区键/字段身份保留，
出口 Project 恢复原输入/窗口槽顺序并隐藏辅助字段。

组号及两侧数值偏移使用可跨 Task 直接存储的 DECIMAL(38,0)。
组数和偏移都在 signed BIGINT 域，DECIMAL 精确容纳两者之和或差。CURRENT ROW
自然覆盖同组全部 peer，无界、零偏移、超出分区的裁剪及数值逆序空帧由原 RANGE
保留；不能用物理行距离的 ROWS 冒充组距。初始范围只含已有无 EXCLUDE、无 calendar、
有真实 ORDER BY 的非负固定整数/范围安全 Cast；复用 LP-BOUND-54 的载体校验，
固定 NULL 见 [LP-BOUND-56](#bound-groups-null)，原生 total 常量树后继见
[LP-BOUND-89](#bound-total-constant-frame)；其余动态/可抛错控制仍拒绝；EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)。原 PG/Spark 所需的结构边界次序
校验保留；同类数值边界逆序仍可为空。导航初始化和其它帧路径不放宽。

实际核读固定 DuckDB 2.0.0 window_boundaries_state.cpp 的 GROUPS peer
FindPrevStart/FindNextStart 与 window_rank_function.cpp 的 DenseRank peer-mask
计数；PG REL_17_4 transformFrameOffset/window.sql 的 GROUPS 模式和 ORDER
要求；Spark 固定 DenseRank/SpecifiedWindowFrame/Window 合同。组合采用这些
机制的 peer 域，不迁移执行状态或另写分组内核。不新增 wire、LP 类、PP/Task
机制；现有 read/PP 仍按原资格校验。

新增 ABI/缓存 frame-unit 区分、codec、两层 Window 和隐藏身份、规格共享/分离、
多键 DESC/NULL、固定整数两载体、INT64_MAX、五类函数和拒绝断言源码；另写原生
GROUPS 与 DenseRank+DECIMAL(38,0) RANGE 的 SQL 公式对照，保重复和 NULL peer 行。
公式对照已补断言，规划层测试制品仍受已有编译错误阻塞。PG 双 Worker 夹具已验证分区 COUNT 窗口的
`GROUPS ... EXCLUDE TIES`，覆盖普通偏移和最大 BIGINT 偏移，并核对 Hash Shuffle、
三个结果 Task 及与原生 DuckDB 相同的完整行袋。一般初始化、非恒定 NULL 控制、
日历及完整组合仍归 LP-BOUND-09/10；其他排除模式见 [LP-BOUND-106](#bound-window-exclusion)。

<a id="bound-groups-null"></a>
### 固定 NULL GROUPS 控制（LP-BOUND-56，已接线，运行未验）

固定 DuckDB 2.0.0 window_boundaries_state.cpp 在 GROUPS 的四类
EXPR_PRECEDING/EXPR_FOLLOWING 起止分支中，将 NULL 分别取 peer_begin/peer_end；
ROWS 的对应四分支则抛 cannot be NULL。test_boundary_expr.test 保 ROWS NULL
拒绝例。本项沿这一区别补已绑定的 NULL Literal 或仅由 Cast 包裹的 NULL，
不把 ROWS/RANGE/导航的 NULL 都按同一策略改写。

本项初始仅 GROUPS 准备阶段允许该固定形状。原 scalar/原生常量编译器还须确认
foldable/deterministic 与实际结果为 NULL，变为非 NULL 的 Cast 拒绝；
[LP-BOUND-89](#bound-total-constant-frame) 后继允许经原生 total 证明的纯常量 NULL
树。其余函数/子查询/字段不能因将来可能返回 NULL 被提前执行。NULL 控制的单端组距变为零，
其余端保原值，然后复用 [LP-BOUND-55](#bound-groups-window) 的 DECIMAL(38,0) RANGE。
四种方向对应当前完整 peer，原结构边界检查仍在归零之前，不用归零放行原本非法
的帧次序。没有新 LP/provider/wire/PP 或初始化协议，ROWS NULL 继续明确拒绝。

新增 codec、单端/双端、整数/浮点/文本 NULL 的绑定 Cast 链、零组距与独立端点、
ROWS 不放宽的结构断言，以及保留原 NULL payload 的 ABI/既有参数签名断言源码。
原生 GROUPS NULL 与零距序号 RANGE 的对照只核公式，另写 ROWS NULL 错误对照；
都未执行，更不构成 Catalyst LP/PG/PP 运行认证。依用户要求未编译、未运行测试；
其余不具 total 证明的 NULL 控制仍拒绝。EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；一般日历及完整组合仍归 LP-BOUND-09/10。

<a id="bound-null-range"></a>
### 带类型的 NULL 数值 RANGE（LP-BOUND-57，LP 字段已接，下游拒绝，运行未验）

固定 DuckDB 2.0.0 window_boundaries_state.cpp 的四个 NULL RANGE 端点分支取
peer_begin/peer_end；bind_window_expression.cpp::BindRangeExpression 仍先绑定
ORDER +/- offset 并统一端点/ORDER 类型，拒绝未定型 SQLNULL。故仅带类型的 NULL
数值 Literal/Cast 进入本项；Cast 必须是 NULL-only 链、foldable/deterministic，
实际原生结果必须仍为数值 NULL。一般表达式、字段/函数/子查询不因此提前求值。

标准 SpecifiedWindowFrame(RangeFrame) 保留 NULL Literal 的实际类型，Preceding
无需对 NULL 值求负。原 native RANGE 语义与 WindowSpec 的逐端算术资格继续
登记；NULL 不能绕过不兼容 ORDER 类型，也不归零或无条件替换 CURRENT ROW。
例如 BIGINT 的 2^53 与 2^53+1 在 NULL DOUBLE 偏移导致的 DOUBLE ORDER 提升后
可能成为 peers，直接沿原 BIGINT ORDER 做 CURRENT ROW 会改变行域。保留类型，
让既有下游资格和原生绑定负责这一区别；不伪造类型提升或安全 Cast 证明。

此项只接 LP 构造字段，无 wire/provider/PP 改动。现有
native_basic_window_frame_supported/native_range_window_preceding 不接受 NULL
方向控制，read/Task 继续明确拒绝，不增加旧链 fallback，不宣称已可执行。
GROUPS 固定 NULL 的零组距规则仍独立，ROWS NULL 和导航初始化边界不放宽。
原生 total 数值树产生的带类型 NULL 后继见 [LP-BOUND-90](#bound-total-constant-range)，
沿同一 LP 字段和下游拒绝边界，不扩展其执行资格。

新增 ABI/codec、单端/双端、BIGINT/DOUBLE/DECIMAL 与 NULL Cast 类型、保留算术
资格/不兼容 ORDER 拒绝、现有下游拒绝的断言源码；另写 DOUBLE ORDER 提升的原生
SQL 反例，非 Catalyst LP 执行。核读固定 Spark SpecifiedWindowFrame，以及固定
DuckDB Binder/边界实现、test_boundary_expr.test 的 peer 帧/NULL ROWS 边界。
依用户要求未编译、运行任何测试或实际 PG/PP；原生窗口 NULL 执行资格、一般初始化、
EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；一般日历及完整组合仍归 LP-BOUND-09/10，父目标未关闭。

<a id="bound-remainder"></a>
### MOD / Remainder（LP-BOUND-78，源码已接，运行未验）

PG 已有 mod/余数白名单接标准 Remainder/DivModLike/BinaryArithmetic：保二元数值
输入、nullable=true、evalMode、ANSI failOnError、% symbol、mod FUNC_ALIAS 的 SQL
打印、换子与非交换身份。原生类型/DECIMAL 结果由固定 DuckDB 绑定，未复制 Spark 的
精度公式或 JVM integral.rem。PG 保留 ANSI 描述。Spark 关闭算术 ANSI 后允许
DivModLike 绑定 LEGACY，TRY_MOD 使用单独的条件表达式。

在既有固定 intrinsic 表追加 OperatorModuloFun；沿原绑定保真实 literal/计算类型
探针、显式原生 Cast 及原始参数事实。Remainder 另冻结 ieee_floating_point_ops 和
error_on_division_by_zero；两项参与身份/hash，恢复前必须一致，其它算术种类沿原值。
整数最小值 % -1 按固定 BinaryNumericDivideWrapper 报 Overflow，保留与 Spark 的
差异。原生 IEEE 重载按 fmod 产生 NaN，带方言的 SQL 浮点运算在零值时使用
[方言保护分支](#查询语义环境的固定与执行交接)。非 IEEE 重载和整数除零按原生设置执行。新增节点不获交换/重结合资格，错误候选域沿既有 barrier 保留。

编译前认证私有算术定义/设置，再编译真实参数。实际参数通过已认证 system.main.%
选中 overload 的原生 Binder，保 constant-NULL 裁剪与 FoldConstantArgument 行为；
非 NULL 调用保冻结内核和 bind data，只移入原生实际绑定后的两个参数，不凭准备后的
DOUBLE 参数重新选择另一种计算规则。结果域或参数域变化明确拒绝，不引入 C++ 余数
计算或 NULL 行求值器。两 read/共同类型探针沿现有 BinaryArithmetic 的私有资格，
不编译真实子查询；PG provisional NUMERIC 沿既有数值交接保原生 DECIMAL scale。

明确下游边界：某些 DECIMAL 范围需 DuckDB 转 DOUBLE，LP 绑定事实记录该真实域；
旧原生快照按准备后的参数类型恢复时若失去 DECIMAL 内核身份，既有 restored-kernel
资格明确拒绝，不能宣称这种下游路径已接通。此项不扩 PP 快照/协议来修补该缺口。

实际核读 Spark 4.0.1 固定提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
arithmetic.scala::Remainder/DivModLike、ArithmeticExpressionSuite 的余数/类型/错误场景、
FunctionRegistry 的 mod/% 注册；DuckDB 2.0.0 固定包 arithmetic.cpp 的 OperatorModuloFun、
DecimalModuloResolveTypes、DecimalArithmeticResultType、BindDivisionByZero/
BindBinaryFloatingPoint 与 zero/overflow wrappers，numeric_binary_operators.hpp、
operator_functions.hpp、test_mod.test、function_binder.cpp 和 FunctionSerializer/
BoundFunctionExpression 的参数/恢复合同。采用源节点结构，实际求值与配置按 DuckDB。

新增 remainder_lp_ingress 断言源码覆盖四组 IEEE/除零设置、独立负数/余数/分数/
signed zero/NULL 双向裁剪及原生类型对照、除零/整数溢出、设置漂移的 compile/read
拒绝、单次真实行槽、literal 事实失效、错误 kind/模式拒绝、provisional NUMERIC、
真实 IN 子查询探针、DECIMAL fallback 旧恢复拒绝及输入/arity。未编译、未执行测试；
全类型/环境/组合/执行与未接下游仍归 LP-BOUND-07/10，父问题未关闭。

<a id="bound-numeric-trunc"></a>
### 数值 TRUNC / ApplyFunctionExpression（LP-BOUND-77，源码已接，运行未验）

PG 已有数值 trunc 一/二参白名单接现有标准 ApplyFunctionExpression，定义由固定
DuckDB TruncFun 提供。固定 Spark FunctionRegistry 的 trunc 对应 TruncDate，
mathExpressions.scala 无同名数值节点，不把 PG 数值截断伪装为日期算子，也不新增
计算节点/PP/协议。原生数值、输入类型和精度语义由 DuckDB 负责，支持资格限 plain
complete 数值类型，精度按现有原生隐式转换事实准备 INTEGER，拒绝不合法的窄化。

整数一参为原生 NOP，二参负精度保向零截断；FLOAT/DOUBLE 保 std::trunc、signed
zero、NaN/infinity 和原生极端精度 fallback。DECIMAL 一参移除 scale，二参按固定
ResolveDecimalRoundPrecision 保 width/目标 scale 及原生 RoundPrecisionFunctionData。
DECIMAL 精度依赖类型解析，沿现有控制参数方式原生求值一次并冻结，原表达式以 GC
Member 跟踪；typed NULL 精度由固定 GetNonNullConstant 明确拒绝，不伪装为普遍
NULL 返回。普通整数/浮点精度继续是运行时参数，不提前求真实子查询/聚合值。

专用私有 TruncDefinition 存实际类型、原生槽模板快照和可选缓存精度。首次与恢复均
从 system.main.trunc 的实际选中 overload 核 fixed TruncFun callbacks/properties/
signature，重建并比较 build/dialect/payload/属性；直接保新原生绑定和 bind data。
compiler 对实际参数重绑，保默认 NULL 裁剪，认证结果类型/内核/FunctionData::Equals；
不会把 NULL value+错误 primitive precision 的合法 NULL 改成转换错误，也不消除
非 NULL 路径的错误。冻结精度只接受原表达式或相等的 INTEGER Literal，read/probe/
compiler 在使用结果类型前校验，改为不同精度即使返回类型不变也要求重绑。

两 read 只追加该私有 Apply 资格，generic 同名函数仍拒绝；共同类型探针仅使用计算
slot，不编译真实精度子查询。PG 未定精度的 NUMERIC 通过类型族交接，保留原生 DECIMAL scale；HUGEINT 输入沿既有宽整值公共交接，不在内部
先改成 DECIMAL 计算。不新增 SDK 声明出口，复用既有 core math 头。

实际核读 Spark 4.0.1 固定提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
ApplyFunctionExpression 全文、FunctionRegistry::trunc/date_trunc、TruncDate/TruncTimestamp
及 mathExpressions.scala；采用既有函数节点合同，不迁移其 SpecificInternalRow/JVM
求值。DuckDB 2.0.0 固定包 numeric.cpp 的 TruncFun/各数值内核、DECIMAL resolver/bind
及 RoundPrecisionFunctionData，test_trunc.test/test_trunc_precision.test，math_functions.hpp、
function.cpp/.hpp、function_binder.cpp 与 cast_rules.cpp 提供类型/NULL/错误依据。

新增 trunc_lp_ingress 断言源码覆盖 codec、独立值/类型/原生对照、负数/signed zero/
精度极值/非有限值、精确整数最小值、DECIMAL 类型及 NULL 精度拒绝、primitive NULL
裁剪、两原生行槽、冻结精度同型变更与等值折叠、PG provisional NUMERIC、IN 中真实
子查询探针、generic read 拒绝及输入/arity/转换错误。未编译、未执行测试，完整输入/
环境/组合与运行仍归 LP-BOUND-07/10，不能据有限接线关闭整个 SQL 表达式域。

<a id="bound-total-constant-range"></a>
### 数值 RANGE 的原生 total 常量控制（LP-BOUND-90，源码已接，运行未验）

沿现有 v20 start/end expression 补数值 RANGE 的纯常量树，不增加字段/版本、
LP 类、初始化阶段或 PP。保 LP-BOUND-60 的整数逐层范围证明与实际值认证、
LP-BOUND-57 的 NULL-only Cast 路径；除此之外，当前 scalar adapter 可绑定的
完整 plain 数值树，须先 Catalyst foldable/deterministic，再以实际原生编译结果
证明 IsFoldable、IsConsistent、非 IsVolatile、非 CanThrow，才执行常量 evaluator。
新树无 alias/注释；求值后复核原生结果类型不变，不把 DECIMAL/DOUBLE 改成整数。

冻结后复用原非负/有限值校验和 PRECEDING 原生 UnaryMinus/FOLLOWING 保值，
DECIMAL 精度/scale、小数与两侧实际类型独立保留。纯 NULL 结果保带类型 Literal，
不归零或改 CURRENT ROW；原下游拒绝保持。ORDER 字段身份、方向/NULL 策略及
WindowSpec 对原 ORDER±offset 的逐端资格仍独立检查；不替换实际 ORDER 类型，
不移植 Spark ORDER Cast 或 PG in_range。动态、可抛错/volatile/不一致树、非数值、
非有限浮点及负值继续拒绝。日历树、导航初始化沿原边界；EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)。

核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
SpecifiedWindowFrame::checkBoundary 与 Window/TypeCoercionSuite；固定 PG
REL_17_4 transformFrameOffset/window.sql 保 RANGE 实际控制类型。固定 DuckDB
2.0.0 BindRangeExpression 对 foldable offset 保真实 +/- binder 与端点类型，
Expression/BoundFunctionExpression/BoundCastExpression 提供纯度与错误资格，
window_boundaries_state/test_negative_range.test 保方向、NULL 与负值边界。
采用既有标准帧与原生常量服务，未迁移一般初始化状态或执行实现。

新增并注册 total_constant_range_lp_ingress：五类 aggregate/value Window、
BIGINT/DOUBLE/DECIMAL、COALESCE/显式安全 Cast、NULL/非 NULL、独立两端类型、
ASC/DESC/原 ORDER、前读与既有 consumer 的 NULL 拒绝；原生表达式窗口 SQL 与
精确带类型冻结窗口 SQL 对照，保重复/NULL peers。负数、NaN/Infinity、
abs(INT64_MIN) 在空/非空消费者及动态字段拒绝断言源码已补。原安全整数 Cast
矩阵保持，原生 total 的 BIGINT→DOUBLE 例移入新准入矩阵。未编译、运行测试，
SQL 对照未执行，且其源码不执行原建 Window LP/PG/PP；完整初始化/类型环境/
特殊帧和执行仍归 LP-BOUND-09/10，父目标未关闭。

<a id="bound-total-constant-frame"></a>
### ROWS/GROUPS 的原生 total 常量控制（LP-BOUND-89，源码已接，运行未验）

扩展已有 v20 start/end expression：原先仅接整数字面量/范围安全 Cast 链，以及
GROUPS 的 NULL 字面量/Cast。现在准入当前 scalar adapter 可绑定的 SMALLINT/
INTEGER/BIGINT 常量树：先核 Catalyst foldable/deterministic，再编译真实原生树，
要求 IsFoldable、IsConsistent、非 IsVolatile、非 CanThrow，才用原生 evaluator 冻结。
常量不能因一次值未出错而替代 total 证明；旧字面量/Cast 的逐层数值范围证明和
求值后原值复核保持，因此不回退已有安全窄化路径。新增树无 alias/注释。

结果须非负且可按 BIGINT 精确保留；ROWS 的 NULL 继续拒绝，GROUPS 的纯常量
NULL 沿已有零距离 peer 合同处理。特殊边界、每侧符号、反向空帧、native ROWS
profile 与 DenseRank/Project/DECIMAL(38,0) RANGE 的 GROUPS 组合不变；不增加协议字段、
LP 类、初始化阶段或 PP。动态列、可抛错/volatile/不一致/非 foldable 控制、导航帧
初始化与 RANGE/EXCLUDE 的剩余域继续拒绝或留原边界。

核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
SpecifiedWindowFrame::checkBoundary（要求 foldable）及 Window/Frame 类型；本项目
沿既有 native ROWS profile 适配 PG/DuckDB 的 int8 控制，不放宽默认 Spark int4。
PG REL_17_4 parse_clause.c::transformFrameOffset 将 ROWS/GROUPS 控制转换为 int8
并禁止变量；window.sql 有比较表达式控制的回归。固定 DuckDB 2.0.0
bind_window_expression.cpp、window_boundaries_state.cpp 保 BIGINT 边界、ROWS NULL
错误及 GROUPS NULL peer 行为，Expression/BoundFunctionExpression/Cast 拥有实际
纯度与错误元信息。只冻结已证明的纯常量，不移植一般初始化执行机制。

新增 total_constant_frame_lp_ingress 并注册到现有 window case 入口：五类 aggregate/
value Window、ROWS/GROUPS、COALESCE 与比较转 BIGINT、两侧符号/目标类型、
DenseRank 数量和前读、纯 NULL GROUPS、重复/NULL peers；原生表达式窗口 SQL 与
独立的冻结字面量窗口 SQL 对照。另保负值、ROWS NULL、动态列及 abs(INT64_MIN)
在空/非空消费者的显式拒绝。只补断言源码，未编译、未运行测试或实际 PG/PP
查询；SQL 对照也未执行，且其源码不执行新建的原 Window LP。完整初始化/类型/
特殊帧与执行仍归 LP-BOUND-09/10，父目标未关闭。

<a id="bound-mixed-total-quantifier"></a>
### 直接量词的原生 total 比较转换（LP-BOUND-88，入口与相关整数用例已验证）

扩展 LP-BOUND-86/87 的同类型门槛：直接 = ALL / <> ANY 及相关有序 ANY/ALL
继续使用标准 Boolean Project/ListQuery/InSubquery，允许原生证明为 total 的共同
比较类型转换。固定 DuckDB 2.0.0 bind_subquery_expression.cpp::BindExpression
以 TryGetMaxLogicalType 取得 ANY 目标，并对 owner 左值及 RHS 输出分别添加转换；
普通 BinaryComparison 的 Binder 在文本等类型上可能不同，不能拿普通比较的结果
替代该目标。本项先记录真实 ANY pair type，再核重建比较两侧均为该完整目标。

两侧只准原操作数自身或包住原操作数的一层原生 Cast。逐树 fast_equals 保原左值
与真实 RHS 输出身份。移动到 RHS 的每个 Cast 编译后须 IsConsistent、非 IsVolatile、非
CanThrow。原非叶左值仍先独立证明同样性质且不含子查询/祖先 OuterReference。

[PG 子查询绑定](#bound-in-subquery-types)确认左值是 INTEGER_LITERAL，且 DuckDB
`IntegerLiteral::FitsInType` 证明该值能放进目标整数类型时，允许在移动前用 DuckDB
求出该常量的转换结果。这样行谓词只读取已定型的常量，列、显式 Cast 和一般计算
均不能借此跳过安全检查。

没有通过证明的解析、窄化、DECIMAL/TIMESTAMP 等转换与普通比较/ANY 目标不一致
继续拒绝，不因 foldable 或一次值可转就开放。plain 类型、无注释/alias/嵌套与两侧
文本无 collation/default collation 条件保留。native BoundCastExpression::CastCanThrow
拥有转换安全性；adapter 不另造数值宽度或舍入规则。

扩展既有 total_leaf_quantified_lp_ingress 和 ordered_quantified_lp_ingress 断言源码：
BIGINT/DOUBLE 两种比较转换方向、原显式 Cast/COALESCE、实际 owner 捕获和相关
Filter、两侧目标类型与原生 total 属性、NULL/空集/重复 bag、2^53 舍入边界、公式
与独立原生量词 SQL 对照。保原同类型/无相关汇总、fallible 左值、文本解析、
DECIMAL 插入转换及后读拒绝。公式对照不执行原子查询 LP/PP。PG 相关查询的限定执行证据
见[子查询绑定](#bound-in-subquery-types)。来源继续固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e
的 InSubquery/ListQuery/OuterReference 以及 DuckDB 2.0.0 的量词和 Cast 源码/测试。
不新增协议、LP 类、执行阶段或 PP。一般 fallible/volatile owner、多列/嵌套与完整
类型及执行仍归 LP-BOUND-01/07/10，父目标未关闭。

<a id="bound-correlated-ordered-quantifier"></a>
### 相关有序 ANY/ALL 的 total 左值（LP-BOUND-87，入口与相关整数用例已验证）

补现有 v20 单列直接 <、<=、>、>= ANY/ALL 的相关 RHS 子域。原 dispatcher 无条件
送往 LP-BOUND-59 的无相关词法汇总，捕获检查因此拒绝相关 RHS。本项先递归收集
当前/祖先 owner 的真实外部捕获；无捕获时仍用原极值汇总，有捕获时沿
LP-BOUND-44/86 的标准 Boolean Project/ListQuery/InSubquery 保留原 RHS 与逐行比较。
不生成相关 materialized CTE，也不把相同 block ID 当跨 owner 缓存键。

左值继续要求同一完整 plain native 比较域、无注释/alias/嵌套、无 VARCHAR collation，
Literal/当前 owner 属性或实际原生确定/非易变/不抛错的 scalar 才准入。子查询、祖先
OuterReference、fallible/volatile 左值仍拒绝。异型比较与整数常量转换遵守
[直接量词的安全检查](#bound-mixed-total-quantifier)。ANY 量化该 BOOLEAN，ALL 在行谓词
和最终 membership 外各加 Not，保空集/NULL/重复语义。当前 owner 字段保 ExprId
变成捕获，原相关过滤和 ListQuery 外引用仍在同一词法关系树内。

固定 DuckDB 2.0.0 plan_subquery.cpp::PlanCorrelatedSubquery 对有序量词可采用
每次相关 RHS 执行的极值结果及 SINGLE delim join，其余 ANY 用相关 MARK；核读
其 correlated columns/NULL 与多列拒绝边界。本项目没有在这里移植该物理算法，
而是用已存在的标准 Boolean 子查询表达同一量词语义；total 左值证明保证从 owner
搬入行谓词不会改变空集上的错误或副作用。固定 Spark 4.0.1 / 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 InSubquery/ListQuery/OuterReference
合同继续承接，不新增 LP 类、wire/ABI、执行阶段、PP 或恢复状态。

扩展 ordered_quantified_lp_ingress 的断言源码：八种方向/量词、当前 owner 叶子/
COALESCE、同一真实 owner 身份的捕获出现项、原相关 Filter 与无 WithCTE 汇总、NULL/不同 owner 值、
空/NULL/重复 bag；按构造的 Filter 选行并对构造的 BOOLEAN 公式求值，再与独立
原生量词 SQL 对照。fallible 左值与后读拒绝保持，原无相关汇总矩阵仍在。
核读固定 test_correlated_any_all.test 及现有量词/属性源码；对照不执行原子查询
LP 或 PP。相关整数常量见[子查询绑定](#bound-in-subquery-types)。一般祖先/异型/多列/复杂 owner、完整
相关 lowering 与执行仍归 LP-BOUND-01/07/10，父目标不关闭。

<a id="bound-total-scalar-quantifier"></a>
### 直接等值量词的原生 total 计算左值（LP-BOUND-86，源码已接，运行未验）

本项扩展 LP-BOUND-79 同类型 = ALL / <> ANY：原 Literal/当前 owner 属性的 total
叶子路径保持，非叶子需实际 native 编译证明 IsConsistent、非 IsVolatile、非 CanThrow，
并先要求 Catalyst deterministic，排除子查询与祖先 OuterReference。类型仍完整、
无 alias/嵌套/注释、VARCHAR 无显式或默认 collation，ANY pair-type 不改变原域。
不因 foldable 或 deterministic 就认定安全，不求值真实行取得经验性“无异常”结论。

成熟机制仍为固定 DuckDB 2.0.0 的 MARK 三值量词及本项目 LP-BOUND-44 的标准
Boolean Project/ListQuery/InSubquery 组合；本项只是放宽已被实际内核资格证明的
计算域，没有新增 MARK LP/PP、owner staging、协议或缓存。确定且 total 的同域
左值搬到 RHS 行内不会增加可观察错误/副作用，空集仍保 ANY=FALSE/ALL=TRUE。
可能抛错或易变/不一致的计算继续需要完整 owner staging，不以重复求值替代它。

保留所证明的原始左表达式，构建行谓词后再核 EqualTo.left 与它 fast_equals，
右侧不允许新增 Cast。这让安全原始左 Cast/计算保自己的身份，阻止行比较绑定插入
未证明的转换。当前 owner 字段仍按原 ExprId 变成 captures，祖先/关系子查询不被
当作普通 scalar 执行；既有 IN/NOT IN、无相关 ordered extrema 及非直接 Boolean 入口保持；相关有序分派后继见 LP-BOUND-87。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
predicates.scala::InSubquery、subquery.scala::ListQuery 和 PredicateSuite；
DuckDB 2.0.0 plan_subquery.cpp 的 MARK/有序极值分界、bind_subquery_expression.cpp、
原 expression.cpp/BoundFunctionExpression 的 Consistent/Volatile/CanThrow
递归与内核错误标记，以及 execute_operator.cpp 的原生 COALESCE。复用现有
native_expression_properties（包含 aggregate 保守错误事实），不增加自定义 evaluator。

扩展 total_leaf_quantified_lp_ingress 的源码矩阵，原叶子与 COALESCE 左值分别覆盖
两种量词、NULL 左输入、实际 owner 捕获/常量、七种空/NULL/相等/不等/重复 RHS bag。
核行谓词仍有 Coalesce、原生 total 资格、字段身份及独立真值/原生 SQL oracle；
现有 fallible ABS/坏 Cast/异型拒绝及后读拒绝保持。公式只替换有限行值后求值，
不执行原子查询 LP/PP；依用户要求未编译、未运行测试。一般 owner/相关/异型/
嵌套及完整函数环境、实际执行仍归 LP-BOUND-01/07/10，父目标保持未完成。

<a id="bound-range-rendering"></a>
### Range SQL 重建与显示（LP-BOUND-85，源码已接，运行未验）

本项补固定 Spark basicLogicalOperators.scala::Range.toSQL/simpleString。
to_sql 取首个输出字段名，生成 Spark dialect 的 SELECT id AS `name` FROM
range(start,end,step[,numSlices]) 重建文本；缺省 slices 不输出，显式零/负值
和极值原样保留，不在显示接口做下游资格检查。simple_string 使用 Range (...)
及 splits=Some(n) 格式，按源忽略 max_fields，不读取输出字段、不暴露 ExprId。
既有 arg_string/as_code/JSON 字段描述保持原用途。

源 toSQL 对 output.head.name 是直接插值，并没有标识符转义；本接口保留该行为，
包含反引号的名字可能产生不能重解析的文本。这里不是安全 SQL 引用工具，也不是
业务执行入口；不把文本交 DuckDB/PG parser，不以它代替 owned LP。零列 Range
的 simple_string 可显示，to_sql 因缺少首列明确抛出 out_of_range，对应源 head
前提；不因此改变 Range 的构造、输出合法性、参数求值或 PP。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
basicLogicalOperators.scala:1006–1021 与既有 DataFrameRangeSuite 的重命名/数值
范围用例；这是节点文本合同，不宣称上游有完整 SQL roundtrip 保证。
rendering_contracts 断言源码接既有 range_planning_test main，覆盖缺省/显式 slices、
max_fields、首字段名及多输出、原始反引号插值、newInstance/clone、零输出异常、
signed 极值。依用户要求未编译、未运行测试；registry/PG、完整表达式域与真实
序列/PP 执行仍未认证，父目标继续推进。

<a id="bound-range-expression"></a>
### Range 的表达式构造（LP-BOUND-84，源码已接，运行未验）

补固定 Spark Range 的 1–4 个 Expression 参数构造域，新增上层
build_catalyst_range(connection,arguments) 入口；该入口现委托 Range::from_expressions，
由 LP companion 统一 to_long/to_int、参数顺序及结构化错误，最终仍由标准 Range 数值构造
保存 start/end/step/optional numSlices 和独立输出属性；不新增 LP 类、协议、
阶段、PG 语法或 PP。它是固定原生绑定适配入口，不是生产 PG FROM 函数名放行；
PG 已有冻结 generate_series 及 inclusive 终点/ordinality 继续沿 LP-BOUND-25。

按源从左至右处理参数：一参默认 start=0/step=1，两参默认 step=1，缺省 slices
仍是 None，不猜执行并行度。每个参数先要求已解析且 foldable，然后复用 native
literal-aware implicit cast 查询，绑定实际 Cast 并由空字段域编译器求值。
BIGINT 用于前三项、INTEGER 用于显式 slices；NULL 或错误类型拒绝，求值/溢出
异常直接传播。所有参数完成后才构造 Range，因此 step=0 不提前越过其它参数
的求值错误；源 LP 数值构造允许的零/负 slices 保留，下游资格仍独立拒绝。

原型依据固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
basicLogicalOperators.scala::Range.castAndEval/toLong/toInt 与构造委托，及
DataFrameRangeSuite 的数值/SQL range 构造边界。Spark 的 implicitCast/ANSI
策略改由固定 DuckDB 2.0.0 CastRules::ImplicitCast、BoundCastExpression 和现有
qualified native Cast/evaluate_constant 承接；字符串/整数 literal 特权和普通
计算类型分开，不能仅因 foldable 就先求值再放宽窄化。显式 Cast 保实际原生
转换结果；不复制 JVM 计算，也不将 NULL 参数冒充原生 table-function 空集。
本接口承接 Range 构造合同，并不声明完整 DuckDB range/generate_series 函数域。

新增 range_expression_lp_construction 断言源码进入正式 catalyst_query_test 的
类型场景入口，覆盖四种 arity/default、bound Add/整数拓宽/合格 literal 窄化、
字符串 literal、显式浮点 Cast、完整 signed 边界/BigInt 计数、标准 numeric LP
等价与独立 ExprId、零/负 slices、NULL/列输入/非法 arity/零步长/坏隐式类型、
求值顺序和原生转换/算术错误。源码亦核读固定 DuckDB cast_rules.cpp、
bound_cast_expression.cpp、numeric_casts.cpp 及字符串转整数的小数/指数测试。
未编译、未运行测试；函数 registry/PG 通用 FROM range 语法、完整表达式/类型及
实际生成/PP 执行仍未认证，父目标继续保留。

<a id="bound-range-histogram"></a>
### Range 直方图元数据（LP-BOUND-83，源码已接，运行未验）

本项补固定 Spark Range.computeHistogramStatistics/getRangeValue 分支，复用既有
StatisticsOptions.histogram_enabled/histogram_num_bins 与 Histogram/HistogramBin，
不新增协议、PP、数据采样或行生成。关闭选项保持无直方图统计；零 numElements
仍先返回空统计，不读取未用的 bin 配置。开启时沿 SQLConf 合同要求 bins>1；
INT32_MAX bins 对应 Scala inclusive percentile array 长度溢出，明确拒绝。

height=numElements.toDouble/bins，每个上分位索引分别乘 height；ceil 后按 JVM
Double.toInt 饱和，再按 INTEGER 回绕减一，NDV 的减法同样保回绕。正步长按
start+index*step，负步长反向取得 bin 值；中间 LONG 算术按低 64 位回绕，不在
C++ 使用有符号溢出。保源 BigInt 计数、负方向计数与超 LONG 计数的既有行为，
不将它们改成另一套生成算法。超 LONG 计数仍没有 min/max，但可有源算法直方图。

实际核读 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
basicLogicalOperators.scala:965–1115、SQLConf 的 histogram 开关/bin 检查、
BasicStatsEstimationSuite 的四组正负步长 bins/空范围/超 LONG 用例及
DataFrameRangeSuite；Spark pom 固定 Scala 2.13.16，并核该版本 Range.scala
对超过 Int.MaxValue 的 inclusive array 长度拒绝。只迁规划元数据，不移植 JVM
行循环，不新增 DuckDB 计算语义或采样权威。

既有 range_planning_test 新增 histogram_contracts，调用真实 CBO on/off 两个
统计 visitor，覆盖上游四组独立 bins、稀疏分箱、极端 step、INTEGER 饱和、
LONG 回绕、超 LONG 正负计数、newInstance、开关关闭及坏 bin/空统计顺序。
断言源码已接正式 main；未编译、未运行测试。Range 表达式构造后继见 LP-BOUND-84，PG/PP 执行及完整环境/组合不由本项认证，父目标保持未完成。

<a id="bound-v2-column-metadata"></a>
### DataSourceV2Relation 的普通 Column 元数据（LP-BOUND-82，源码已接，运行未验）

本项补同一来源节点的普通 Column → StructField → AttributeReference 合同。
固定 Spark CatalogV2Util.v2ColumnToStructField 先读取 metadata JSON，再取 name/
dataType/nullable，显式 comment 覆盖 JSON comment，最后编码已有 ColumnDefaultValue。
原有 JSON/default 一律拒绝删除；结构化 Metadata、顺序、实际 native 类型/嵌套注释、
NULL 性和 relation/newInstance 属性身份分别保留，不把附件当普通投影或业务行。

LP-BOUND-81 的私有 JSON 类型转换原样移到同一编译目标的 CatalogV2Util，新增
parse_column_metadata 窄 helper 供普通列与 metadata 列共用，没有第二套 JSON 规则、
新运行库/模块依赖或协议。metadata 列的真实逻辑名覆盖、冲突处理和 GC lazy 缓存
不变；普通列不额外注入 __metadata_col，保留提供者实际附件。JSON 格式/类型错误
直接抛出，不返回部分 schema，也不改成空 metadata 或吞掉未知键。

ColumnDefaultValue 仅携原始当前 SQL 和已经求值的 connector Literal。
EXISTS_DEFAULT 以现有 Catalyst Literal/native Value.ToSQLString 输出冻结常量，
CURRENT_DEFAULT 原样保 get_sql 文本，覆盖 JSON 中同名键；缺省 default 对象时
不抹除已有 JSON 键。保 source current/existence 的区别，不解析、不求值 SQL 文本，
不把当前时间/函数重新计算为另一份常量，也不增加初始化或 DML/回填执行。
原生格式保引号和 typed NULL 等现有 DuckDB 拼写，不保证 JVM SQL 文本逐字相同。
NULL 或类型不匹配的 provider literal 在读取/格式化前明确拒绝；field 的原类型和
nullable 不由默认值改写。generation/identity accessor 仍不在该上游转换中编码。

实际核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
CatalogV2Util.scala:529–559、StructField.withCurrentDefaultValue/withExistenceDefaultValue、
ResolveDefaultColumnsUtils 的两个键及 ColumnDefaultValue.java 的已冻结值合同；
同时核对 CatalogV2UtilSuite 的关系 factory、既有 Metadata.scala/MetadataSuite。
原生字面量格式沿固定 DuckDB 2.0.0 value.cpp::Value::ToSQLString，未复制格式算法。

column_metadata_contracts 断言源码覆盖普通列 JSON/comment 优先级、嵌套 metadata/
数组/NULL/复杂类型注释、真实关系 factory/newInstance、current SQL 不求值与冻结
整数/文本引号/typed NULL/小数默认值、JSON 键覆盖/保留、缺省 literal 和坏 JSON 拒绝。
同一正式测试仍包含 LP-BOUND-81 的隐藏字段/真实 AddMetadataColumns/GC/JSON 全类型
断言。依用户要求未编译、未运行测试；生产目录、PG/scan/PP、DML/default 回填与
完整组合执行不由本项认证，父目标未关闭。

<a id="bound-v2-metadata"></a>
### DataSourceV2Relation 的 metadata 输出（LP-BOUND-81，源码已接，运行未验）

本项补第一层标准来源节点合同：原 metadata_output 遇 SupportsMetadataColumns 即
拒绝，现在采用固定 Spark 的 MetadataColumnsHelper.asStruct/toAttributes、
MetadataAttribute.metadata、metadataOutputWithOutConflicts 与 lazy metadataOutput。
没有增加 PG 隐藏列语法、数据扫描、行元数据合成、PP 或协议，现有 provider/下游
资格仍分别受检，不把这个 LP 字段迁入写成实际元数据查询已可执行。

保留既有 SupportsMetadataColumns 的 shared_ptr 返回边界。MetadataColumn 是
仅含 name/AnnotatedType/nullable/comment/metadata JSON 的 final 不可变 owned
读描述，不携 GC 图引用或用户回调；LP 的 toAttributes 本来不读取 connector
transform，故这里不迁 Java transform/写接口，不新增另一份扫描计算权威。
标准 AttributeReference 保实际类型/注释/NULL 性，metadata JSON 合并后用真实
name 覆盖 __metadata_col，显式 comment 覆盖 JSON comment，逻辑名在冲突改名后保留。

JSON 转换限编译列附件，复用固定 DuckDB 归档的 yyjson，沿 Spark Metadata.fromJson
保字符串/布尔/Long/Double/NULL、嵌套对象及同类数组，空数组为 Long[]，重复键最后
胜出；JInt.toLong 按低 64 位转换，不让大整数先过 DOUBLE。数值 raw token 保整数/
浮点类别与嵌入 NUL；异型、NULL 元素或嵌套数组按源不支持类型拒绝。存储 NULL 的
preserve 布尔标记按源 Boolean unboxing 为 false，和缺失时默认 true/true/false 分开。
本项隐藏字段解析发生于关系首次 lazy metadata 输出，不是业务数据 codec、执行 kernel
或通用 Metadata.fromJson 公共入口；普通 Column 的 JSON/default 后继接线见 LP-BOUND-82。

metadata 输出用可追踪 Member 缓存，配置沿现有 SQLConf 在首次 lazy 计算时取 resolver
大小写选择。冲突按 provider 策略抑制或逐次加下划线；已在 output 暴露的 metadata
优先使用真实属性，with_metadata_columns 不重复追加，new_instance 给新 occurrence
独立 ExprId。解析或 provider 错误不发布部分缓存，失败可重试；不新增运行时恢复状态。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 实际核读
DataSourceV2Relation.scala、DataSourceV2Implicits.scala、MetadataColumn.java、
LogicalPlan.scala 的冲突 helper、namedExpressions.scala 的 MetadataAttribute、
Metadata.scala 与 MetadataSuite/MetadataColumnSuite（字段投影、数据列优先、星号
排除隐藏列、冲突及 metadata 实例去重）。C++ 值接口和 GC 缓存为必要的所有权适配。

扩展 data_source_v2_relation_test 的断言源码包含 resolver 双模式/rename 双策略、
稳定缓存/身份、logical name/JSON/comment/嵌套注释/NULL、真实 AddMetadataColumns、
newInstance、跨 frame Root/GC、JSON 全类型/大整数/数组/重复键/错误重试与 NULL
provider。复用现有 SDK yyjson 私有 include，没有新增运行依赖；按用户要求未编译、
未运行测试或 module-boundary 检查。真实 PG/scan/PP 和完整目录组合仍未认证；普通 Column JSON/default
源码接线另见 LP-BOUND-82，父目标不关闭。

<a id="bound-projectset-generate"></a>
### 单整数 ProjectSet 到标准 Generate（LP-BOUND-93）

单个无序号整数序列已接现有 GenerateExec 和流式整数 Worker 路径，按真实输入行计算控制参数并携带所需输入列。PG 聚焦断言验证空结果、LIMIT 0、NULL、零步长错误和基本展开。全局 ORDER BY 经现有通用 Range 采样与分桶，限定已准备绑定的同一 ProjectSet 父 RDD 及其确定性的 Project/Filter 链。PG 专项断言覆盖升序、降序重复行与空输入。实际 RDD 恰有一个分区且保有 SinglePartition 时，复用原 Sort 绑定执行全局排序，覆盖全局聚合的正常输入和空输入。Window 后的单整数 ProjectSet 通过现有 Generate 区域消费实际 Window 输出，PG 断言验证原始行序号随展开行透传并正确排序。

沿现有 v22+ ProjectSet 描述接 LP-BOUND-92 的内部整数 provider，不新增 wire、
SDK 或 PP。PG adapter 已导出的 BeforeGroup/BeforeWindow/AfterWindow/AfterOrder
分别在 WHERE 后聚合前、HAVING 后窗口前、窗口后、排序选行后插入标准 Generate。
原生三参 BIGINT 表函数保真实表达式；INTEGER 入参先做 native-bound BIGINT Cast，
公开 INTEGER 结果另经真实 INTEGER Cast/Project，不改生成 Attribute 的类型冒充转换。
重复 marker 读取同一个真实字段，公开别名独立；分组后优先读取实际分组输出，
GROUPING SETS 产生的 NULL 性不被原生成列覆盖。

AfterOrder 先把 ORDER/DISTINCT ON 键作为真实 Project 字段物化，完成 seed 排序/
代表行选择，再展开 Generate；公开投影、展开后的 Sort/WITH TIES/切片复用这些
字段，避免重复构造子查询或算术键。LIMIT/OFFSET 作用于展开行，不能提前截断 seed。
这只是构造期的表达式到字段身份映射，不保存结果值或引入运行缓存。

仍限已有固定 INTEGER/BIGINT 三参表达式、单非 ordinal 生成器和当前已准入的
确定性排序键；该 v22 固定参数域仍拒绝动态列参数，v28 行参数见 LP-BOUND-97。
并行 target、函数 lateral、非 ordinal ROWS FROM 的后继分别见 LP-BOUND-100、
98/99、101；未知类型仍拒绝。NULL/零步长/极值不在 adapter 求值或估行数；保留原生按输入行表函数
语义的表达式描述，不以 scalar LIST 或常量笛卡尔积代替。Analyzer/Before 复用
LP-BOUND-92 准入，After 接受单个无序号 ProjectSet 的整数 provider。

依据固定 Spark 4.0.1 Generate/Generator 的孩子、输出、复制和输入依赖合同，
PG REL_17_4 native target SRF 阶段及 tsrf.sql 的 GROUP/HAVING/Window/ORDER/
DISTINCT ON/切片案例；DuckDB 2.0.0 table/range.cpp 的三 BIGINT in-out provider
及既有 native query 分阶段分析桥。没有移植 PG 执行状态或 Spark eval/codegen。
新增 project_set_lp_ingress 断言源码覆盖四阶段、INTEGER/BIGINT、重复字段、分组
NULL 性、NULL/零步长不提前求值、隐藏排序键、标量子查询键复用、DISTINCT ON/
WITH TIES/切片位置及ordinality/非法作用域拒绝。独立原生 SQL 仅作阶段
行域参考，不能证明构造的 LP 可执行。原 LP 接线交付时未编译或运行测试。

<a id="bound-projectset-row-arguments-proposal"></a>
<a id="bound-projectset-row-arguments"></a>
#### Generate：v28 单 ProjectSet 的行参数（LP-BOUND-97，运行未验）

PG 的单个 INTEGER/BIGINT target generate_series 可使用所属阶段可见的列和原有
原有控制表达式；普通标量与显式 Cast 后继见 LP-BOUND-105，固定 FROM 保无行依赖。
前端 target 检查与 owned 参数导出同用行参数模式。后继同层并行、函数 lateral 与
有序嵌套/跨阶段接线分别见 LP-BOUND-100、98/99 和 103；整数参数算术见
LP-BOUND-104，普通标量和显式 Cast 见 LP-BOUND-105。aggregate/window/subquery 参数和
未准入类型仍拒绝；根参数须匹配 INTEGER/BIGINT。

当前描述直接复用 start/end/step/phase 与 outer-reference，不按能力选择版本。
普通非 lateral IntegerSeries 保固定参数；ordinal lateral 按 LP-BOUND-99 校验真实
当前左前缀。codec/分析准入、ABI 与缓存签名沿同一结构，参数字面值可以改变，
来源/字段/阶段/捕获身份不能偷换。

实际 LP 继续使用现有 Builder::project_set/private native integer provider，
三个真实表达式孩子在当前 child 输出域绑定并作真实 BIGINT Cast，生成结果按
需要另 Cast 回 INTEGER；不将描述中的原列名或声明 NULL 性当实际字段权威。
scalar 优先匹配实际分组输出 ExprId/描述，普通 Column 要求原 ExprId 在当前
visible 集合；缺失字段明确拒绝。BeforeGroup、BeforeWindow、AfterWindow、
AfterOrder 仍保原位置及排序键物化，切片作用于展开行。

原生分析桥的固定参数预探针只适用于独立控制；行参数跳过空域绑定/求常量，
放到真实 TABLE 输入中。BeforeGroup 参数按 seed Project 的携带字段身份绑定；
晚阶段额外收集仅供生成器使用的隐藏列/分组键，保到实际生成阶段，避免公开投影
不输出 id 就丢失 generate_series(1,id) 的依赖。没有新增执行阶段、缓存值、
PG Executor/SRF 状态或 scalar LIST；NULL/零步长/行数极值不在 LP 构造提前求值。
现有 Analyzer/Before 资格与 After 残留 Generate 拒绝保留，不扩 PP。

依据实际核读固定 Spark 4.0.1 Generate/Generator 的表达式孩子、references、输出
与换子，PG REL_17_4 nodeProjectSet.c/tsrf.sql 的逐外行参数/分组/窗口/排序边界，
DuckDB 2.0.0 range.cpp 的 BIGINT in-out 参数、NULL/零步长及跨输入行状态。
仅采用该行依赖与原生 provider；不移植其上游执行器或多 SRF zip。
断言源码覆盖四阶段/两类型/分组及仅隐藏参数列、v28/旧版/采样共存、ABI/cache、
真实引用/INTEGER Cast/非法作用域、零步长空消费者及具名下游拒绝，并补 PG
lemo_compile 描述断言。依用户要求未编译、运行测试或 SQL；完整组合与执行仍未验，
父目标未关闭。

<a id="bound-native-series-provider"></a>
### 标准 Generate 的内部整数 provider（LP-BOUND-92，准备合同已接，运行未验）

为现有单整数 ProjectSet 准备标准 Generator provider。实现仅在 native_planning
内部 cpp/private header，未新增 SDK/provider 注册、TypeKind、查询描述/版本或
执行合同；沿用户已授权的 LP 适配范围落实该内部准备。四阶段/marker 和 INTEGER
公开结果 Cast 的后续接线见 [LP-BOUND-93](#bound-projectset-generate)，不把准备
合同计作多 SRF/ROWS FROM zip 或函数 lateral 完成。

私有 Generator 只保存三个已归一为 plain BIGINT 的真实表达式孩子，具有标准
GENERATOR pattern、非 foldable/非 nullable 和保守 throwable；elementSchema
为单非 NULL BIGINT。输入规范化归其调用 owner，不冒充 native BIGINT 已变成
INTEGER 输出。仅有 traced Member 孩子，provider 字段不保存 Connection、
TableFunction 对象、bind data、回调、执行器、迭代状态或生成数据行。换子仍用同一私有类，
错误类型可在中间树表示，但 resolved/准入必须失败；普通 Generator 不能伪装。

绑定和两 read 先比 system.main.generate_series 三 BIGINT 的固定 builtin 身份。
沿现有 engine owner 捕获的 immutable identity，采用固定 DuckDB 2.0.0
TableFunction::operator== 覆盖签名/回调/标志，再单独核其未纳入 == 的 parallelism。
只查元数据，不调用 RangeFunctionBind/cardinality、不造 scalar LIST、不提前求值
或算行数；零步长、NULL 与极值原样保留。实际 in-out 内核的逐输入行、NULL 优先、
零步长和 inclusive/溢出边界仍归 DuckDB。固定 FROM 零步长沿现有 GenerateExec 交给该内核。裸测试 engine
在新建、未发布时显式捕获固定身份，生产仍沿原 engine owner，不新建状态权威。

分析和 Optimizer Before 接受仅这个内部 provider 的标准 Generate：校验 inner/
单列/非 NULL BIGINT、独立生成字段 ID、真实 child 输出作用域；允许标准 qualifier
及 passthrough 列裁剪，保 generator 对已裁剪输入列的真实依赖。两 read 检查真实
参数表达式，已有 ReplicateRows 分支不放宽。Optimizer After 仅准入固定 FROM 零步长及其单行种子。其他遗留该 Generate 仍明确报 unlowered。

核读固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
Generator/Generate 与 GeneratorExpressionSuite；PG REL_17_4 的 nodeProjectSet.c/
tsrf.sql；DuckDB 2.0.0 table/range.cpp、table_function.hpp/cpp 及表函数/NULL/
lateral/极值断言。采用源 Generator/Generate 结构和固定原生内核语义，未移植
Spark eval/codegen/terminate 或 PG SRF 执行状态。scalar range 的 LIST 容量与零
步长语义不替代此 in-out 表函数；裸常量表函数 SQL 可能在 bind 阶段报错，也不能
当作本 provider 的 runtime-demand 认证。

新增 integer_series_generator_lp_contract 并注册普通 case：标准 traits/schema、
真实孩子、零步长/NULL/完整 signed 端点不提前求值、独立输出、作用域/裁剪/
qualifier/换子、错误类型/outer/身份重叠及 After 拒绝；独立原生表函数 SQL 只核
其本身的 inclusive/NULL/错误。未编译、运行测试，SQL 也未执行；未执行新建
Generate LP、PG 或 PP，未认证生成行数容量/四阶段/输出 Cast/完整组合。其余
Generate 入口仍归 LP-BOUND-02/03/10，父目标未关闭。

<a id="bound-interval-extract"></a>
### 原生 LP 的 INTERVAL Extract 绑定（LP-BOUND-91，源码已接，PG 未接，运行未验）

补已有标准 Extract/RuntimeReplaceable 的原生 INTERVAL 输入域，仅扩
bind_native_extract_replacement 与其 DatePart family 绑定资格。现有原生 Literal/
AttributeReference/AnnotatedType 已可表达 INTERVAL，不新增 LP 类、TypeKind、
wire/ABI、PG 类型映射或 PP。PG date_extract 的来源白名单仍只有 DATE/TIMESTAMP/
TIME，通用描述尚无 INTERVAL；因此本项不是 PG SQL INTERVAL EXTRACT 接通。

固定 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
Extract.createExpr 对 interval 分派到 ExtractIntervalPart，节点仍保 field/source
显示参数与 replacement 单孩子；IntervalExpressionsSuite 保各分量/负值/秒小数
合同。这里保节点结构，计算和结果类型按固定 DuckDB 2.0.0 DatePartFun 的真实
INTERVAL overload。函数族 builtin 身份、完整 source 类型、签名、回调与 snapshot
恢复认证不放宽；不按重命名后的 year 等字符串猜内核。

原生 epoch 为 DOUBLE、其它已选字段为 BIGINT；seconds 仍为整数秒，microsecond
及 epoch 保分数信息。DuckDB 原生 interval 的 micros 可含 25 小时，day 提取只取
原 days 分量，hour 可为 25；不套用 Spark CalendarInterval 的跨天归一化。NULL
field/source 继续按真实 Binder 剪枝为 DOUBLE NULL，NULL field 不求值显示参数中
的可抛错 source。非 INTERVAL 的误换子、annotation/alias、非已支持来源类型和
原生不支持字段仍拒绝，PG 现有白名单/类型拒绝保持。

新增 interval_extract_lp_binding 并接现有 types 入口：固定上游年月/天/微秒真值、
负/混合分量、25 小时与分数 epoch，独立原生 EXTRACT SQL 对照、前后 read 与真实
ReplaceExpressions、原生行槽、换子后字段身份、DATE/INTERVAL 函数身份区分、
NULL 剪枝和错误域断言源码。只构造/编译表达式的测试源码，未运行任何测试、C++
编译或实际 PG/PP；没有执行真实关系输入或认证 INTERVAL 的查询描述/Task I/O。
PG 全类型接线、完整字段/组合及运行仍归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-temporal-extract"></a>
### TIMESTAMP / TIME EXTRACT（LP-BOUND-80，源码已接，运行未验）

本项将 LP-BOUND-76 的固定字段 Extract 扩展到当前公开的非时区 TIMESTAMP、TIME，
继续以标准 RuntimeReplaceable 的 field/source 原参数和单 replacement 表达；没有
新增 LP 类、协议、执行阶段或 PP。plain DATE 兼容路径保留，TIMESTAMPTZ、interval、
TIME_NS/TIME_TZ 及其它非本公开域类型仍明确拒绝，不把它们隐式转成 DATE。

私有 ExtractDefinition 增加实际输入 AnnotatedType，input_types、相等和恢复模板
均保该类型。system.main.date_part 所选 overload 仍与固定 DatePartFun 的同参数
选择比较 callbacks/properties/signature，DatePartBind 负责字段资格、抹去字段和
改成一元 BIGINT/DOUBLE。恢复依字段+原输入类型重新绑定并校验快照，编译用实际
TIME/TIMESTAMP 槽；改成不同类型必须重绑，不复用 DATE 的内核或类型探针。

PG exporter 放行相同三个输入 OID。固定 PG 17.4 / REL_17_4 `gram.y` 把 SQL
EXTRACT 标为 COERCE_SQL_SYNTAX；原 native_apply_expression 只回填 explicit-call
FuncExpr 的原生结果类型。本项仅为已观测的 pg_catalog.extract SQL-syntax 调用补
相同回填，原 funcid/ACL/依赖和显式/隐式 Cast 目的类型保持。结果仍经现有 native
描述分析与 native_declared_boundary，不新增第二个 resolver 或 wire 字段。

这保留 DuckDB 的实际输出类型：TIMESTAMP/TIME epoch 的 DOUBLE 小数不经过
DECIMAL(38,0)；second 为原生 BIGINT，而非沿 PG NUMERIC 的带小数 second。
新增时间输入要求 DTO 带原生分析后的结果类型，未准备的 provisional NUMERIC
明确拒绝；只有非 PG 的既有 DATE 固定声明保留独立 NUMERIC Cast。
NULL field/可证 NULL 源仍由原生默认 NULL 裁剪成 DOUBLE NULL，NULL 字段不编译
错误源；不改实际非 NULL 源的错误/字段校验或后续一元表达式改 NULL 的已绑定类型。

核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
Extract.createExpr/DatePart 与 DateFunctionsSuite，固定 DuckDB 2.0.0 的
DatePartFun、GetDateTypePartSpecifier、DatePartBind、秒/微秒/epoch 内核及
`test_date_part.test` 的 TIME/TIMESTAMP、NULL/infinity 依据。遵从原生计算，
不移植 Spark/PG 时间计算或增加时区状态权威。

扩展 date_extract_lp_ingress 断言源码包含独立值/类型/SQL oracle、分数 epoch、
秒/微秒、infinity/NULL 裁剪、原生行槽、错类型换子、IN 内实际标量子查询探针、
未准备 NUMERIC 与时区/无效字段拒绝。PG ABI 断言保输入与 DOUBLE/签名，现有
pg_native_query_scalars 场景新增非时区时间输入及 RowDescription 的 DOUBLE/BIGINT
OID 检查。以上均未编译、未运行测试或真实 PG/LP/PP；完整时区/interval、环境/组合
及执行验收仍归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-date-extract"></a>
### DATE EXTRACT / Extract 接线（LP-BOUND-76，源码已接，运行未验）

PG 既有 date_extract 固定 VARCHAR 字段字面量+DATE 输入接标准 Extract；field/source
保为原参数，唯一分析孩子为原生 replacement。本项初始仅接 plain DATE，拒绝特殊
annotations/alias/extension 和动态字段；TIMESTAMP/TIME 后继见
[LP-BOUND-80](#bound-temporal-extract)。不改 PG parser/描述版本，不扩 PP；时区/interval 等时间家族仍未闭合。

原生 FunctionBinder 先核所选 system.main.date_part internal overload，与固定
DatePartFun 通过相同实际参数类型选出的 overload 比较 callbacks/properties/signature，
不要求其它无关 overload 同时消失。对可折叠 DATE 源编译真实原生参数，让
FoldConstantArgument 按其 TryEvaluateScalar 判断 NULL；失败仍留作执行错误。
非折叠源/子查询只给 DATE slot，NULL field 时也不编译真实源。typed NULL 字段或源
按原生规则先裁剪为 DOUBLE NULL，包含未知字段+NULL 源的情况；不提前执行手写字段
映射/范围检查。未裁剪时交 DatePartBind 擦除固定字段，返回其原生一元 BIGINT/DOUBLE。

专用私有 ExtractDefinition 保存字段和类型槽绑定快照。恢复从固定 DatePart 入口
重新绑定，核单实际输入槽/无 bind info/结果类型（非 DATE 扩展见 LP-BOUND-80），再比较 build/dialect/payload 与原生
属性；直接使用该新绑定，不通过序列化后的 year 等名字再查一个可能变化的函数。
这保留 DatePartBind 原生改绑机制，不复制日期计算；常量裁剪已在首次绑定决定，
后续把已绑定一元源改写为 NULL 不改变其 BIGINT/DOUBLE 类型。nullable 沿 Apply
保守 true，包含非 NULL DATE infinity 返回 NULL 的原生情况。DOW 保 DuckDB Sunday=0，
不套既有 Spark DayOfWeek 的 +1，也不把原生 BIGINT 窄化为 INTEGER。

compiler/两 read 支持 Extract 的 replacement，原参数仍不冒充分析孩子。两 read 对
私有 Apply 认证，既有 ReplaceExpressions 剥掉 wrapper 后仍核同一资格；不开放
同名 generic 函数。共同类型探针只认证/重建槽模板，不编译真实子查询。PG 查询保留 DatePartBind 决定的 BIGINT 或 DOUBLE。
PG 对整数生成器的整棵参数树跳过逐项观察。LP 仅在绑定该参数期间接受待定 NUMERIC 的实际数值结果，
包括 DATE 提取和消费该值的 ABS、加法等。外层整数 CAST 直接消费绑定结果，
生成器入口仍校验整数域，普通投影不继承参数的放宽规则。
固定精度声明不能替代用户显式 CAST。TIMESTAMP/TIME 仍要求已准备的实际类型，见 LP-BOUND-80。

SDK 独立包按同一固定归档/校验和导出 core_functions/scalar/date_functions.hpp，
不改变引擎版本/二进制配方或修改旧只读 SDK。实际核读 Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 Extract/DatePart 与 DateFunctionsSuite，
及 DuckDB 2.0.0 固定包 date_part.cpp::DatePartBind/DatePartFun/日期字段内核、
date_part_specifier.cpp/.hpp、function_binder.cpp/.hpp 的 overload/NULL 裁剪和
FoldConstantArgument、date/test_date_part.test、date_functions.hpp。

新增 date_extract_lp_ingress 断言源码覆盖 codec、独立数值/类型/原生对照、DOW/
epoch/julian/infinity、typed NULL/NULL cast/未知字段+NULL 源/NULL 字段不吞执行边界、
单原生行槽、绑定后改 NULL、公共 NUMERIC Cast、真正 ReplaceExpressions、IN 中
真实子查询类型探针与 generic read 拒绝、动态/错误字段、错误 DATE、arity/输入域。
SDK 导出断言同步补齐。未编译、未运行测试/准备包；其余输入/环境/组合与执行仍归
LP-BOUND-07/10，不能据此宣称 Extract 全家族完成。

<a id="bound-extract-node"></a>
### Extract 主构造描述（LP-BOUND-75，节点源码已迁入，DATE 接线见 LP-BOUND-76）

本项按固定 Spark 的 Extract(field,source,replacement) 主构造接标准
RuntimeReplaceable/InheritAnalysisRules 节点。field/source 为独立 GC Member 参数，
仅 replacement 是分析孩子；参数展示不参与分析孩子的解析/引用。类型、NULL 性、
annotations 和 canonicalized 委托 replacement，原参数参与结构身份，语义身份经
replacement canonicalization。换子仅替换 replacement，保留原参数/alias tag。
默认 SQL 为 extract(field FROM source)，FUNC_ALIAS=date_part 时用逗号语法。

不在节点实现 DatePart 字段解析、JVM eval/codegen 或 DuckDB 计算，也不添加
Spark 的两参 createExpr 构造器/DatePartExpressionBuilder。该前置绑定仍归 adapter；
固定字段+DATE adapter/read/compiler 接线及原生资格见 [LP-BOUND-76](#bound-date-extract)，
其余输入域仍未接通。既有 ReplaceExpressions 可剥掉标准 wrapper；本节仅定义
节点主构造，不改 PP、协议或原有字段算子。

DATE 接线遵守固定 DuckDB 的常量敏感规则：DatePartFun 初始为 DOUBLE，
FunctionBinder 在 overload 选定后、bind callback 之前遇 typed NULL 参数时可裁剪为
DOUBLE NULL；普通固定字段+DATE slot 则经 DatePartBind 删除字段参数，改绑具体
一元函数并按字段产生 BIGINT 或 DOUBLE。不能把所有字段无条件改为现有 Year/Month
INTEGER 节点，或让类型探针编译真实子查询来判断 NULL；原生实际参数裁剪/字段拒绝、
恢复后的一元身份和 PG NUMERIC 公共输出交接见 LP-BOUND-76，其它时间输入域仍未接。

实际核读 Spark 4.0.1 固定提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
Extract 全文、Extract.createExpr/DatePart.parseExtractField/DatePartExpressionBuilder、
DateFunctionsSuite 的 extract/date_part 及 null-field(DoubleType) 场景；DuckDB 2.0.0
固定包 date_part.cpp::DatePartBind/DatePartFun、function_binder.cpp::BindScalarFunction
的 NULL 裁剪，以及 date/test_date_part.test。采用 Spark 主构造/参数-分析孩子边界，
主构造本身不提供原生绑定；限定 DATE 机制接线见 LP-BOUND-76。

现有 alias_resolution_test 增补 Extract 参数/单分析孩子、未解析原参数、类型/
NULL/annotations/引用、raw/semantic 身份、两种 SQL 语法、tag/换子、真正
ReplaceExpressions 及错误构造/arity 拒绝断言源码。未编译、未执行测试；限定 DATE adapter 见 LP-BOUND-76，
其余类型/环境/组合与运行仍属 LP-BOUND-07/10，不据节点存在关闭父问题。

<a id="bound-concat-ws"></a>
### CONCAT_WS / ConcatWs（LP-BOUND-74）

本项补已有 concat_ws 白名单，新增标准 ConcatWs/Expression/ImplicitCastInputTypes，
保 separator 在首、可变参数次序、child 类型/annotations 输出、仅 separator nullable，
不标 all-input nullIntolerant。孩子与私有定义由 GC Member 跟踪，定义参与复制/身份；
换子后类型或 arity 失配需要重绑。原生绑定前保源字符串/数组输入族的描述形状，
不据此声明数组 adapter 已完成；PG 当前入口拒绝嵌套/特殊 annotations/alias/extension。
分隔符与文本参数要求 plain VARCHAR，普通标量 value 按固定 DuckDB
BindConcatWSFunction 显式转 VARCHAR，复用现有 Cast 绑定/编译，不在 LP 格式化值。

托管 PG 和 Spark 均支持只传分隔符的 `CONCAT_WS`，零参数调用会被拒绝。
DuckDB 至少需要一个分隔符和一个值，查询入口为单参数调用补一个 VARCHAR NULL。
分隔符不为 NULL 时结果为空串，分隔符为 NULL 时结果为 NULL。
跳过 NULL values，空字符串仍占一个值，非空 separator 配全 NULL values 返回空串；
NULL separator 令函数结果 NULL，但函数执行器仍先求参数，不能用全参数 NULL 传播
消掉其它参数错误。字符串拼接、容量、求值和错误全交原生内核，不扩 PP/协议。

`MappedScalar` 校验 system.main.concat_ws 的内部单重载、固定 ConcatWsFun
callbacks/properties/variadic signature、所有 VARCHAR 槽和返回类型。其非空
ConcatWSBindData 记录各 value 是否为 list；当前入口全为标量，保原生 bind data，
显式声明 `ScalarBindData::CompareNative`。恢复前重绑模板比较 build/dialect/payload，
恢复后复核内核/各槽并对照原生 FunctionData::Equals；固定 FunctionSerializer 在无
专属 serialization callback 时重绑恢复，不增加自有 bind-data codec。
compiler、两 read 与共同类型探针统一认证，探针只用计算 VARCHAR slot，含真实
子查询/聚合时 read 也先核私有定义；generic concat_ws 不因同名同型获得资格。

实际上游证据：Spark 4.0.1 固定提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
stringExpressions.scala::ConcatWs、UTF8String.java::concatWs 和 StringFunctionsSuite
的 string concat_ws；DuckDB 2.0.0 固定包 concat_ws.cpp::BindConcatWSFunction/
ConcatWSFunction/ConcatWSBindData/ConcatWsFun、test_concat_ws.test、string_functions.hpp、
function.hpp/function_binder.cpp、bound_function_expression.cpp、function_serialization.hpp、
execute_function.cpp。采用 Spark 节点结构，原生参数下限/转换/执行按 DuckDB 适配。

concat_ws_lp_ingress 覆盖 codec、独立值/原生对照、NULL/空值/Unicode、标量
Cast、native bind data/行槽/nullable、换子/NUL/arity 失效、IN/LEAST、含真实标量
子查询的探针与 generic 门禁、NULL separator 不吞转换错误及输入拒绝。
`scalar_variadic_signature` 和 `scalar_variadic_restore` 覆盖长参数列表、跨连接恢复和嵌套的 SUBSTRING。
数组 adapter、全类型/环境/组合及执行仍归 LP-BOUND-07/10。

<a id="bound-reverse"></a>
### REVERSE / Reverse（LP-BOUND-73）

本项补已有 reverse 单参数白名单，Builder 使用标准 Reverse/UnaryExpression 与源 ImplicitCastInputTypes 标记，
保 child、同型/同 annotations 输出及 child nullable/nullIntolerant。原节点新增
可选原生定义，以 GC Member 跟踪并参加身份、复制、换子绑定有效性和原生计算属性；
未提供定义的现有字符串码点/数组适配仍走原路径。PG 文本入口只接 plain VARCHAR，
使用专用 DuckDB ReverseFun，BLOB/特殊 annotations/其余未合格化输入明确拒绝。
不改 parser/描述版本、不扩 PP，SDK 复用既有 core string 头。

保留差异：Spark UTF8String.reverse 按码点反转，DuckDB 非 ASCII 路径使用
Utf8Proc::GraphemeClusters 按字素簇反转，ASCII 走固定原生快速路径。因此组合字符
保持原生字素簇；以独立的前导组合字符为例，反转后可与相邻字符重新结合，连续两次
反转不保证回到原值，不增加 double-Reverse 消除规则。已绑定与现有码点适配的
函数身份不同，换子/规范化不能静默丢掉定义；LP 不实现第二套字符串计算。

绑定时校验 system.main.reverse 的 internal 单 overload、ReverseFun 固定
VARCHAR -> VARCHAR 签名/callbacks/properties、唯一原生槽和结果类型；恢复时重绑
类型模板比较 build/dialect/payload，核对重选内核。编译时将真实参数交给原生 Binder 重绑并校验结果，
允许严格函数按原生规则返回带类型的 NULL。compiler、两 read 与共同类型探针统一资格；
两 read 即使因子查询/聚合延后实际编译，也先认证私有定义，探针只用计算 VARCHAR
slot，不提前编译真实子查询。generic reverse/upper 同型定义明确拒绝。

实际上游证据：Spark 4.0.1 固定提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
collectionOperations.scala::Reverse、UTF8String.java::reverse、StringFunctionsSuite.scala
的 string reverse function；DuckDB 2.0.0 固定包 reverse.cpp::ReverseFun/
StrReverseASCII/StrReverseUnicode、test_reverse.test、utf8proc_wrapper.cpp/.hpp、
utf8proc.cpp 的 grapheme break（GB9 等）、core string 头、function.hpp 及
function_binder.cpp。采用 Spark 节点结构，PG 文本输入的实际字符单元按 DuckDB 适配。

reverse_lp_ingress 覆盖 codec、独立值/原生对照、组合字符/连续反转、NULL/
空串/错误/NUL、真实行槽、绑定和码点路径身份、换子/失效、IN/LEAST、真实标量子查询
探针及其 read 门禁、generic/错误输入拒绝。不据此声明 PG
运行、GC 运行、全类型/组合完成，完整边界仍归 LP-BOUND-07/10。

<a id="bound-right"></a>
### RIGHT / Right（LP-BOUND-72）

本项补已有 right 二参白名单，Builder 接标准 Right 的双参数 RuntimeReplaceable。
未绑定节点保 Spark 的 If(IsNull(str), typed NULL, If(len<=0, typed empty,
Substring(str, UnaryMinus(len,false), INT32_MAX))) 默认图；构造未解析源时延迟取得
源类型，不声明已绑定。已绑定入口的 replacement 使用标准 ApplyFunctionExpression
和专用原生 RIGHT 定义，换子从新参数重建；长度按 DuckDB BIGINT 隐式绑定。
只接 plain VARCHAR，BLOB、特殊 annotations 和其余未合格化类型明确拒绝。
不改 parser/描述版本、不扩 PP，SDK 复用既有 core string 头。

保留语义差异：Spark 对非正长度返回空串，DuckDB RightFun 的负长度去掉前端对应
码点数后返回后缀；INT64_MIN 特判为空，正 INT64_MAX 先按字符数 clamp，返回整串，
不沿用 LEFT 的 substring 范围错误。字符、NULL 和转换错误交固定原生内核，
不在 LP 实现第二套字符串计算；nullable 通过 replacement 沿 Apply 的保守元数据。

绑定时校验 system.main.right 的 internal 单 overload、RightFun 固定
VARCHAR/BIGINT -> VARCHAR 签名/callbacks/properties、槽位与结果类型；恢复时重建
模板比较 build/dialect/payload 并复核恢复内核，真实参数重绑保 typed NULL 常量裁剪。
compiler、两 read 与计算 VARCHAR slot 的共同类型探针统一资格，不提前编译子查询。
真实 ReplaceExpressions/canonicalization 可展开私有 body；standalone Apply 仍只开放
既有 LIKE、私有 LEFT/RIGHT。同步为 LEFT/RIGHT 的 replacement 提取增加本地方向分类，
在旧规则剥 wrapper 前拒绝 generic 或反方向定义；该分类不替代 backend 私有类与
固定内核认证，其余原生函数的分类为空，不开放按名字执行。

实际核读 Spark 4.0.1 固定提交 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
stringExpressions.scala::Right、StringFunctionsSuite.scala::left & right function、
finishAnalysis.scala::ReplaceExpressions；DuckDB 2.0.0 固定源码包 left_right.cpp 的
RightScalarFunction/RightFun、test_right.test、substring.cpp、core string 头、
function.hpp、function_binder.cpp，以及 bind_comparison_expression.cpp/cast_rules.cpp。
采用 Spark 节点/默认图和既有 replacement 规则，绑定求值/位宽/错误按 DuckDB 适配。

right_lp_ingress 覆盖 codec、原参数/body 身份、独立值/原生对照、负数/
INT64 极值/Unicode 码点/NULL/转换错误、真实行槽、ReplaceExpressions/canonical、
IN/LEAST、标量子查询长度探针、换子/NUL/失效、未解析构造及 generic/反方向/
grapheme/BLOB 拒绝；LEFT 同步增加反方向提取拒绝断言。
完整类型/环境/组合及执行仍归 LP-BOUND-07/10。

<a id="bound-left"></a>
### LEFT / Left（LP-BOUND-71）

本项补已有 left 二参白名单，Builder 接标准 Left 的双参数 RuntimeReplaceable
结构。未绑定节点保 Spark 的 Substring(str,1,len) 默认 replacement 而不声明 resolved；
已绑定文本入口的 replacement 使用标准 ApplyFunctionExpression 和专用原生 LEFT 定义，
保两份原参数身份。换子时从新参数重建 replacement，避免行槽绑定后仍引用旧属性。
原生 BIGINT 长度复用只读隐式转换探针，不把值先截为 Spark INTEGER。
只接 plain VARCHAR，BLOB/特殊 annotations 与其余未合格化类型明确拒绝。
不改 parser/描述版本，不扩 PP，SDK 复用既有 core string 头。

保留明确差异：Spark Left 默认 Substring 对负 len 返回空串，固定 DuckDB LeftFun
对负数返回去掉末尾相应码点数的前缀，INT64_MIN 仍按其加法/clamp 规则处理。
因此不能直接把已绑定 LEFT 展开为 Substring(str,1,len)，也不在 LP 手写另一套
长度/字符计算；正数、负数、Unicode 码点与 substring 支持范围错误交原生内核。
nullable/类型/annotations 通过 replacement，ApplyFunctionExpression 的 NULL 性
沿既有保守元数据，不声称引入新的精确 nullable 推断。

绑定时校验 system.main.left 的 internal 单 overload、固定 LeftFun
VARCHAR/BIGINT -> VARCHAR 签名/callbacks/properties、槽位与结果类型；恢复时重建
模板比较 build/dialect/payload，核对重选内核。真实参数重绑保 native typed NULL
常量裁剪及转换/范围错误；每份真实参数只进入原生函数一次。
compiler、两 read 和共同类型探针统一认证，探针只使用计算 VARCHAR slot，不编译
真实子查询/聚合参数。RuntimeReplaceable canonicalization/ReplaceExpressions 可以
保留该私有 ApplyFunctionExpression；read 只追加这一专用资格，不开放函数名入口。
generic LEFT/RIGHT/LEFT_GRAPHEME 即使同型也拒绝；[LP-BOUND-72](#bound-right)
同步加固 replacement 提取方向，在 canonicalization/旧规则剥 wrapper 前拒绝伪造；
独立构造的 generic body 仍被两 read 门禁拒绝。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 stringExpressions.scala::Left、
StringFunctionsSuite.scala::left & right function、finishAnalysis.scala::ReplaceExpressions；
DuckDB 2.0.0 固定源码包 left_right.cpp 的 LeftScalarFunction/LeftFun、test_left.test、
substring.cpp 的支持范围检查、core string 头、function.hpp、function_binder.cpp，
以及 bind_comparison_expression.cpp/cast_rules.cpp。采用 Spark 节点/默认结构与既有
replacement 规则，已绑定 replacement、位宽、求值和错误按 DuckDB 适配。

left_lp_ingress 覆盖 codec、RUNTIME_REPLACEABLE 标记/参数与 body 身份、
独立值/原生对照、负数/INT64_MIN/Unicode/NULL/范围和转换错误、实际行槽绑定、
真正 ReplaceExpressions 前后资格、canonical 值、IN/LEAST、含标量子查询的长度
探针、换子重建/NUL/绑定失效及 generic/错误方向/grapheme provider 与 BLOB 输入拒绝。
完整类型/环境/组合及执行仍归 LP-BOUND-07/10。

<a id="bound-rpad"></a>
### RPAD / StringRPad（LP-BOUND-70）

本项补已有 rpad 二/三参白名单，Builder 接标准 StringRPad(str,len,pad)。二参入口
及标准节点二参构造均保显式空格第三项，三参 Typed NULL 不替换为默认值；源类型、
引用、复制/绑定失效合同保留。长度复用 LP-BOUND-69 的原生 implicit-cast 只读探针，
保字面量资格与 INTEGER 计算槽，不无条件窄化普通 BIGINT/VARCHAR 列。
不改 parser/描述版本，不扩 PP；SDK 沿用现有 core string 头。

RPAD 只绑定 RpadFun 的 VARCHAR/INTEGER/VARCHAR -> VARCHAR
internal 单 overload，核完整签名/callbacks/properties、真实槽位及结果类型；
恢复时重建模板比较 build/dialect/payload，核对重选内核。
compiler、analyzer、optimizer 和共同类型探针共用该私有资格；类型探针不编译
真实标量子查询/聚合输入。generic RPAD/LPAD 及 LPAD 私有定义都不能冒充 RPAD，
防止相同参数类型下左右填充被偷换。真实参数重绑保 typed NULL 对另一错误参数的裁剪。

固定 RightPadFunction 先保源串前缀，再从右侧补 padding 的完整循环及末次前缀；
长度按 Unicode 码点，源过长仍截右侧，负长度按零处理。
空 pad 在无需补齐时可保值/截断，需补齐则报 Insufficient padding；Spark rpad 对
空 pad 返回原串前缀的差异采用 DuckDB。CheckPadResultSize 的容量错误在追加源串/
padding 前触发，不在 LP 自建字符、内存或错误算法。
plain 参数沿 PROPAGATE_COLLATIONS；特殊 collated/aliased/extension/annotated
参数资格仍明确拒绝，不称为完整 collation/类型迁移。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 PadExpressionBuilderBase/RPadExpressionBuilder/
StringRPad（含默认 pad）、StringExpressionsSuite.scala::RPAD 与 UTF8String.java::rpad；
DuckDB 2.0.0 固定源码包 pad.cpp 的 RightPadFunction/RpadFun、test_pad.test 的
右填充/UTF-8/空 pad/容量错误案例，core string 头、function.hpp、function_binder.cpp，
以及 bind_comparison_expression.cpp/cast_rules.cpp 的计算类型与字面量转换规则。
采用 Spark 三元节点/默认构造，实际绑定、求值和错误行为采用 DuckDB。

rpad_lp_ingress 覆盖 codec、默认第三项/二参标准构造、独立值与原生对照、
右填充/部分循环/Unicode截断/零负长度/NULL、长度字面量与计算列资格、空 pad/
转换/分配前容量错误、实际二/三列、IN/LEAST、标量子查询长度探针、尾部 NUL、
复制失效以及 generic/错误方向 provider 在编译/两 read 拒绝。
完整类型/环境/组合及执行仍归 LP-BOUND-07/10。

<a id="bound-lpad"></a>
### LPAD / StringLPad（LP-BOUND-69）

本项补已有 lpad 二/三参白名单，Builder 使用标准 StringLPad(str,len,pad) 三元节点。
二参按既有 query.cpp TextPad 合同及 Spark LPadExpressionBuilder 补显式空格第三项；
不调用不存在的 DuckDB 二参 builtin，也不把省略 pad 当 NULL。长度为原生 INTEGER，
源串/pad 为 plain VARCHAR；不改 parser/描述版本，不扩 PP，SDK 复用既有 core string 头。

长度参数由 `native_operand_binding_type` 保留字面量或已声明的宽度，再由 DuckDB
`FunctionBinder::BindFunction` 选择重载。入口按实际签名把允许的输入转为 INTEGER，
不会提前执行表达式。PG 的定宽 BIGINT 即使值很小也不能隐式缩窄，
普通 VARCHAR 列、超出范围的整数以及带类型的 NULL BIGINT 同样拒绝。
INTEGER 标量子查询仅作为类型 slot，
无需提前执行；其它未合格化表达式/annotations 仍按既有探针边界拒绝。

LPAD 只绑定 LpadFun 的 VARCHAR/INTEGER/VARCHAR -> VARCHAR 单
internal overload，核签名/callbacks/properties、槽位及结果类型；冻结/恢复时重建
模板比较 build/dialect/payload，核对重选内核。真实参数重绑保原生常量 NULL
裁剪。compiler、两 read 入口及共同类型探针统一认证，generic LPAD/RPAD 不能冒充。
永久节点保三子项、源类型、引用和复制合同；未绑定/换子类型失配不声明 resolved。

实际填充和截断以 Unicode 码点计长度，保 padding 的完整循环及末次前缀；
负长度按零处理，源过长截右侧。空 pad 仅在不需补齐时可截断/保值，补齐不足则
报 Insufficient padding；Spark UTF8String.lpad 对空 pad 返回原串的前缀，此差异明确
采用 DuckDB。容量错误沿原生 CheckPadResultSize，在分配前拒绝超过原生上限；
不在 LP 手写字符/分配算法或引入另一套截断/错误策略。
plain 参数沿 PROPAGATE_COLLATIONS；特殊 collated/aliased/extension/annotated
参数尚未合格化，明确拒绝，不声称完整 collation/类型域已覆盖。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 PadExpressionBuilderBase/LPadExpressionBuilder/
StringLPad、StringExpressionsSuite.scala::LPAD 与 UTF8String.java::lpad；DuckDB 2.0.0
固定源码包 pad.cpp、test_pad.test（含 UTF-8/空 pad/分配前容量错误）、core string
头 LpadFun、function.hpp、function_binder.cpp，以及
bind_comparison_expression.cpp::GetExpressionReturnType 和 cast_rules.cpp 的字面量/
BIGINT 转换规则。采用 Spark 三元节点/默认 padding，实际类型绑定、求值/错误采用 DuckDB。

lpad_lp_ingress 覆盖 codec、默认第三项、独立值/原生对照、Unicode/组合字符/
部分 pad 循环/截断/零负长度/NULL、字面量与列资格区别、空 pad/转换/容量错误、实际
二/三列、IN/LEAST、标量子查询长度探针、NUL padding、复制失效及 generic/错误方向拒绝。
RPAD 接线另见 LP-BOUND-70，完整类型/环境/组合及执行仍归 LP-BOUND-07/10。

<a id="trim-binding-contract"></a>
### TRIM 三种方向的参数与绑定

[物理候选](../../modules/query/native_planning/src/catalyst_binding/catalyst_callable.cpp)按方向、参数域和 DialectProfile::trim 选择 DuckDB 的 VARCHAR 重载。判断默认字符集时，先看前端是否已补第二个参数。

| 请求 | 绑定方式 | 裁剪范围 |
|---|---|---|
| PG 省略字符集 | 逻辑节点只有 srcStr。Expression 将输入槽 0 与固定空格映射到双参函数。 | 仅 U+0020，保留 NBSP 和 EM SPACE。 |
| [Spark CLI](../../modules/frontend/spark_sql/src/adapter.cpp) 省略字符集 | 前端补普通空格，进入显式双参路径。 | 仅 U+0020。 |
| 未标记、Spark 或 SparkRtrim 的原生单参请求 | Template 选择 DuckDB 单参重载。 | Unicode Zs，包括 NBSP 和 EM SPACE，保留制表符与换行。 |
| 各方言显式传入字符集 | Template 按 srcStr、trimStr 原序绑定双参函数。 | 按 Unicode 码点集合裁剪。空集合保留原值，显式 NULL 返回 NULL，即使源串为空。 |

标准节点保留输入身份、可选参数、方向、类型及 NULL 性，未绑定时不声明 resolved，改变类型须重新绑定。实际参数重绑保留常量 NULL 对另一参数非法日期 CAST 的双向裁剪，无 NULL 时保留转换错误。普通参数沿 PROPAGATE_COLLATIONS 传递，不推导默认排序键。特殊 collated、aliased、extension 或 annotated 参数仍拒绝。比较键开关 `lemo.sql.rtrim.enabled` 独立于三种标量函数。

编译器、分析器、优化器和公共类型探针共用专用 provider，核对完整重载族、签名、回调、属性、参数槽位和结果类型，拒绝同名通用函数或错误方向的定义。探针只使用计算所得的 VARCHAR 槽位。恢复时重建模板并比较 build、dialect 和 payload，再认证内核。跨方言恢复即使后端同为 NONE 也拒绝。三项复用 LP-BOUND-63 已导出的 SDK core string 头及现有表达式执行路径，未新增物理节点或修改 PG 描述版本。

<a id="bound-rtrim"></a>
### RTRIM / StringTrimRight（LP-BOUND-68）

StringTrimRight 对应 `TRIM(TRAILING characters FROM source)`，按[共同绑定规则](#trim-binding-contract)只裁右侧，保留左侧空格、Unicode 与 NUL。PG 单参 rtrim(x) 映射为 `main.rtrim(x, ' ')`。依据为 PostgreSQL 17.4 的 `src/backend/utils/adt/oracle_compat.c` 中的 rtrim1、rtrim、dotrim 及 `src/test/regress/sql/strings.sql` 的 TRAILING 用例。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 String2TrimExpression/StringTrimRight、
StringExpressionsSuite.scala::RTRIM、CollationSupport.java::StringTrimRight、
UTF8String.java::trimRight；DuckDB 2.0.0 固定源码包 trim.cpp 的 RtrimFun 与右侧
模板、test_trim.test 的右侧/字符集/NULL 案例、core string 头、function.hpp 及
function_binder.cpp。采用 Spark 标准节点、可选参数与方向。字符集由候选提供，实际求值交给 DuckDB。

rtrim_lp_ingress 断言源码覆盖 codec、一/二参、独立值与原生对照、默认字符差异、
左侧保留反例、显式字符集合/空串/NULL、双向 NULL/错误、实际列、IN/LEAST、
含标量子查询的类型探针、开头 NUL、SQL 显示、复制/绑定失效、generic 与两种错误
方向 provider 在编译/两 read 拒绝、非法 arity/类型和默认 nocase 下的原值匹配。
`type_rtrim_lp_ingress` 检查原生入口。`rtrim_dialect_restore` 核对四种身份各自在同环境恢复后的物理槽位和结果，
并验证未标记连接拒绝恢复 PG 绑定。
`pg_native_query_scalars_text` 的 `rtrim_dialect` 检查列输入和 EXPLAIN。
`spark_sql_session` 的 `rtrim_session_policy` 同时检查比较结果和标量输出。
完整类型、环境、组合及执行仍归 LP-BOUND-07/10。

<a id="bound-ltrim"></a>
### LTRIM / StringTrimLeft（LP-BOUND-67）

StringTrimLeft 对应 `TRIM(LEADING characters FROM source)`，按[共同绑定规则](#trim-binding-contract)只裁左侧，保留右侧空格、Unicode 与 NUL。PG 单参 ltrim(x) 映射为 `main.ltrim(x, ' ')`。依据为 PostgreSQL 17.4 的 `src/backend/utils/adt/oracle_compat.c` 中的 ltrim1、ltrim、dotrim 及 `src/test/regress/sql/strings.sql` 的 LEADING 和显式字符集用例。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 String2TrimExpression/StringTrimLeft、
StringExpressionsSuite.scala::LTRIM、CollationSupport.java::StringTrimLeft 和
UTF8String.java::trimLeft；DuckDB 2.0.0 固定源码包 trim.cpp 的 LtrimFun /
UnaryTrimFunction<true,false> / BinaryTrimFunction<true,false>、test_trim.test
的左侧/字符集/NULL 案例、core string 头、function.hpp 与 function_binder.cpp。
采用 Spark 标准节点、可选参数与方向。默认字符集由选中的候选提供，实际求值和错误处理交给 DuckDB。

ltrim_lp_ingress 断言源码覆盖 codec、一/二参及独立值/原生对照、默认差异和尾部
保留反例、显式字符集合/空串/NULL、双向 NULL/错误、实际一/二列、IN/LEAST、
含标量子查询的类型探针、尾部 NUL、SQL 显示、复制/绑定失效、generic 与错误方向
provider 在编译/两 read 拒绝、非法 arity/类型和默认 nocase 下的原值匹配。
`type_ltrim_lp_ingress` 检查原生入口。`ltrim_dialect_restore` 核对四种身份的物理槽位、结果和跨环境恢复拒绝。
`pg_native_query_scalars_text` 中的 `ltrim_dialect` 检查 PG 列输入和 EXPLAIN。RTRIM 见 LP-BOUND-68，完整类型、环境、组合及执行仍归 LP-BOUND-07/10。

<a id="bound-trim"></a>
### BTRIM / StringTrim（LP-BOUND-66）

StringTrim 对应 `TRIM(BOTH characters FROM source)`，按[共同绑定规则](#trim-binding-contract)裁剪两端。PG 单参 btrim(x) 映射为 `main.trim(x, ' ')`，不扩展 PG 特殊语法 `TRIM(... FROM ...)` 的准入范围。PostgreSQL 17.4 的 `src/backend/utils/adt/oracle_compat.c` 中，btrim1 向 dotrim 传入普通空格，相关用例见 `src/test/regress/sql/strings.sql`。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 stringExpressions.scala::String2TrimExpression/
StringTrim、StringExpressionsSuite.scala::TRIM、CollationSupport.java::StringTrim 和
UTF8String.java::trim；DuckDB 2.0.0 固定源码包的
extension/core_functions/scalar/string/trim.cpp、test_trim.test、core string 头 TrimFun，
function.hpp 的默认 collation properties 及 function_binder.cpp 的 collation/NULL 规则。
采用 Spark 的标准节点、可选参数与 SQL 角色，实际求值和错误处理沿用 DuckDB。

trim_lp_ingress 断言源码覆盖 codec、两种 arity/可选子项、独立值与原生对照、
Unicode Zs 与 tab/newline 反例、显式空集合/NULL、码点集合、双向 NULL/错误、
实际一/二列、IN/LEAST 与标量子查询类型探针、NUL 原生字段、SQL 显示、复制/失效
绑定、generic 伪造在编译/两 read 拒绝、非法 arity/类型、默认 nocase 下的原值字符匹配。
`trim_dialect_restore` 核对四种查询身份的物理重载、同环境恢复及 PG 到未标记环境的拒绝。
`pg_native_query_scalars_text` 的 `btrim_dialect` 核对前端 EXPLAIN 与列输入结果。
ltrim/rtrim 接线另见 LP-BOUND-67/68，完整类型、环境及组合仍归 LP-BOUND-07/10。

<a id="bound-replace"></a>
### REPLACE / StringReplace（LP-BOUND-65）

本项补已有 PG replace 三参白名单，Builder 使用标准 StringReplace(src,search,replacement)
三元节点，保顺序、引用、源结果类型及各子项身份。标准 LP 的 Spark 二参构造另生成
显式空串第三子项，仍需原生绑定才能 resolved；不改变 PG 三参 arity 或描述版本。
输入限定 plain VARCHAR，原生实现固定为 DuckDB ReplaceFun 的三 VARCHAR
到 VARCHAR 内核；不在 LP 手写替换算法，也不扩 PP 或 native 函数名白名单。

原生内核按原字节序从左向右处理非重叠命中，替换文本不会重新参与同一轮搜索；
空搜索串保留输入，空替换串删除命中，NULL 严格性仍覆盖空输入/无命中的情况。
所有文本计算和分配交 DuckDB，不在 LP 制定另一套容量或错误规则。
绑定时校验 internal entry、完整单 overload 签名/callbacks/properties、三真实槽位及
结果类型；恢复时重建模板核 snapshot 的 build/dialect/payload，核对重选内核。
同名 generic NativeScalarFunction 无法冒充该私有资格；compiler、analyzer、optimizer
及共同类型探针统一校验，类型探针仅用计算 VARCHAR slot，不求值真实子查询/聚合输入。

编译时用实际三个参数重新走已认证 native binder，保默认 NULL 常量裁剪；
任何位置的非法日期 Cast，若另有 NULL 则按原生裁剪，否则保留转换错误。
DuckDB ReplaceFun 的默认 PROPAGATE_COLLATIONS 不推入 collation keys，plain 参数
不因 default_collation=nocase 改为忽略大小写替换，因此不新增空 default-collation
门禁。显式 collated/aliased/extension/annotated 参数尚未合格化，仍明确拒绝；
不把该 plain 输入资格扩称为完整 collation 迁移。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 stringExpressions.scala::StringReplace
（含二参构造）、StringExpressionsSuite.scala::replace、CollationSupport.java::StringReplace
和 UTF8String.java::replace；DuckDB 2.0.0 固定源码包的
extension/core_functions/scalar/string/replace.cpp、test_replace.test、core string 头的
ReplaceFun、function.hpp 的默认 collation properties，以及 function_binder.cpp 的
PushArgumentCollations/PropagateReturnCollation/DEFAULT_NULL_HANDLING。
采用 Spark 三元节点及构造字段，实际文本替换、NULL 常量裁剪、内存/错误行为采用
DuckDB；额外 collation 域保持未覆盖。复用 LP-BOUND-63 已导出的 SDK core string 头。

replace_lp_ingress 覆盖 codec、标准三元/二参默认构造、独立值预期与原生对照、
非重叠/不重扫/空串/Unicode/NULL、三参位置的 NULL/错误、NUL 原生字段、实际三列、
IN/LEAST 组合和含标量子查询的类型探针、复制/失效绑定、generic 伪造在编译及两 read
入口拒绝、非法 arity/类型、nocase 默认环境下仍按原值区分大小写。
真实 PG、完整类型/环境/组合与执行验收仍归 LP-BOUND-07/10。

<a id="bound-instr"></a>
### STRPOS / StringInstr（LP-BOUND-64）

本项补已有 strpos 白名单，PG 内置 FuncExpr/Scalar 不改描述版本。
永久 LP 使用 Spark StringInstr(str,substr) 二元节点；专用 provider 绑定固定 DuckDB
system.main.strpos（InstrFun 的 alias）原生 VARCHAR/VARCHAR -> BIGINT 内核。
一基首次码点位置、未命中零、空 needle 为一及 NULL 交 DuckDB 计算，不在 LP
实现查找，不把 UTF-8 字节偏移或 grapheme 序号当结果。未绑定节点保留 Spark
INTEGER 描述而不声明 resolved；绑定后保留原生 BIGINT。

TextPosition 的 STRPOS 在 native_query_expression.cpp 使用 position_signature 的 INTEGER 返回类型，Builder
按同一边界显式包绑定 Cast(StringInstr AS INTEGER)。不把内核改为 32 位；
换子、引用、nullable/foldable/throwable 与计算类型随实际表达式和专用定义保留。
复用上项已导出的固定 core_functions/scalar/string_functions.hpp，不新增 SDK 出口。
不新增 PP 或 wire；下游未具备的组合仍按原门禁拒绝。

provider 核 internal entry、单 overload 的签名/callbacks/properties 与真实槽位类型；
恢复时重建当前模板、比较 build/dialect/payload 后认证恢复内核。
私有资格不能用同名 generic NativeScalarFunction 伪造；analyzer、optimizer、
真实 compiler 以及共同类型探针都认证同一 provider。共同类型查询仅用计算
BIGINT slot，不编译或求值真实的子查询/聚合输入。

实际子项通过原生 binder 重新绑定，保 typed NULL 的双向常量裁剪；另一输入的
非法日期 Cast 在有 NULL 时按原生裁剪，无 NULL 时仍报错。
原生 InstrFun 使用 PUSH_COMBINABLE_COLLATIONS，当前资格限定 plain VARCHAR、
无 annotations/alias/extension 及空 default collation；额外 collation-key 变换尚未
合格化时明确拒绝，不声称完整 collation 域已迁移。该环境门禁在恢复时也重查。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 stringExpressions.scala::StringInstr、
StringExpressionsSuite.scala::INSTR、CollationSupport.java::StringInstr 和
UTF8String.java::indexOf/indexOfEmpty；DuckDB 2.0.0 固定源码包的
extension/core_functions/scalar/string/instr.cpp（含 Unicode/ASCII 分支与 collation
属性）、test_instr.test/test_instr_utf8.test、core string 头的 InstrFun/StrposFun alias，
以及 function_binder.cpp 的常量 NULL 规则。采用 Spark 标准节点，结果位宽及求值
采用 DuckDB，PG alias 的 INTEGER Cast 保持既有 ABI；额外 collation 仍待资格补齐。

instr_lp_ingress 断言源码覆盖 codec、二元标准节点及外层 Cast、独立期望和原生对照、
中文/补充平面/组合字符、空 needle/未命中/首匹配、NULL/错误、NUL 原生字段、
实际列与 IN/LEAST/GREATEST 组合、含标量子查询的类型探针、失效绑定与 generic
伪造在编译/两 read 拒绝、arity/类型/default-collation 变化拒绝。
PG 列级嵌套调用见下节。完整环境、类型、组合及执行验收仍归 LP-BOUND-07/10。

<a id="bound-repeat"></a>
### REPEAT 文本（LP-BOUND-63）

本项承接 LP-BOUND-07 已有 repeat 白名单：PG 内置文本 repeat 已导出 Scalar，
Builder 补接标准 StringRepeat(str,times) 二元节点。输入为 plain VARCHAR 与整型计数；
计数通过绑定 Cast 到 DuckDB BIGINT，保持负数和完整 64 位域，不按 Spark INTEGER
截断。聚合等内部宽整数仍以实际类型进入 Cast，超范围按原生失败处理。
不新增描述字段、版本或 PP；现有表达式 consumer 可复用，未具备下游仍按既有门禁拒绝。

永久节点保两子项、源参数名、输入字符串类型/annotations、换子/复制与绑定合同。
未绑定节点不声明 resolved；换子类型不匹配需要重新绑定。专用 provider 复用现有
NativeExpressionFunction 快照机制，核验固定 RepeatFun 的全 overload family、
实际 text/BIGINT 内核及槽位/类型；同名 generic provider 不能冒充本项资格。
analyzer、optimizer 两入口及真实 compiler 均认证该私有 provider，包含延迟编译的 owner。
共同类型查询认证相同 provider 后使用计算类型 slot probe，不编译真实子项；
因此 repeat 作为 IN 左值可保留尚未下推的标量子查询输入。
运行恢复先重新绑定并比较快照，再认证恢复内核，不依赖函数名或仅靠保存的 bytes。

编译实际子项后重新走已认证 native binder，而非把真实参数简单塞进冻结模板。
保 DuckDB 的 typed NULL 常量裁剪及另一参数的异常行为：例如
repeat(NULL::VARCHAR, CAST('bad' AS BIGINT)) 与
repeat(CAST(CAST('bad' AS DATE) AS VARCHAR), NULL::BIGINT) 沿原生 binder 返回 NULL；
非 NULL 的非法 count 则报错。字符串容量/乘法溢出交原生实现，不在 LP 做文本计算，
不把失败改为空串或 NULL。

实际上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 stringExpressions.scala::StringRepeat、
StringExpressionsSuite.scala 的 repeat 案例、UTF8String.java::repeat；DuckDB 2.0.0
固定源码包的 extension/core_functions/scalar/string/repeat.cpp、
test/sql/function/string/test_repeat.test，以及 function_binder.cpp 的
DEFAULT_NULL_HANDLING/HasNullConstantArgument。采用 Spark 标准二元节点；
计数位宽、容量限制、常量 NULL 裁剪和实际错误采用 DuckDB，保留上述明确差异。
这里仅绑定 DuckDB 的文本重载，BLOB 和 LIST 重载不在范围内。
[Spark 前端](../../modules/frontend/spark_sql/src/adapter.cpp)先将 REPEAT 和 SPACE 的次数按 Spark 规则处理为 INTEGER，
再与 PG 共用下游的 VARCHAR、BIGINT 签名。原生入口不会将已是 BIGINT 的次数先缩窄。
正式 SDK 的现有 checksum staging 表增加 core_functions/scalar/string_functions.hpp，
固定归档 SHA256 为 762fdcb0da6c7fe2f9f1fb064984f0b6633338f729ea4fa7d7e3fbc520484454；
SDK 导出覆盖断言源码已补，不更换引擎版本、不修改旧只读 SDK，也未执行包准备。

repeat_lp_ingress 断言源码覆盖 codec、标准节点、Unicode/组合字符、零/负数/
空串配 BIGINT 极值、NULL/错误裁剪、溢出前拒绝、实际列与显式计数 Cast、
换子/失效绑定、IN/LEAST 组合与标量子查询类型探针、generic 同名伪造在编译/两 read 入口拒绝、非法 arity/类型。
PG 的 scalar_type_adaptation 用例核对列输入下 STRPOS 和 REPEAT 的 EXPLAIN 签名、
位置列的 int4 类型、嵌套结果和 NULL。完整环境、类型及组合验收仍归 LP-BOUND-07/10。

<a id="bound-in-list"></a>
### IN / NOT IN 列表（LP-BOUND-62，限定范围已验证）

PG 前端把 `ScalarArrayOpExpr` 的非空一维静态列表导出为 `in` 或 `not_in`，空数组直接导出布尔值。
动态数组、NULL 数组、多维数组和其他 scalar-array 运算仍拒绝。IN 子查询沿用独立路径。

PG [LP 入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)将左值与全部候选按原序交给
[局部标量绑定](../../modules/query/native_planning/src/catalyst_binding/local_scalar_binding.cpp)。
与条件表达式共用字面量转换和已绑定计算的类型槽位。DuckDB 2.0.0 的
`ExpressionBinder::ResolveCoalesceType` 对列表使用 `TryBindComparison` 并插入转换。
IN 和 NOT IN 的结果是 BOOLEAN，比较类型取自绑定后的操作数，逐项核对类型和参数个数。
例如 `7::BIGINT IN (8::SMALLINT, NULL::SMALLINT)` 保留 BIGINT 比较。
LP 将转换应用到原有子表达式，以标准 In 和外层 Not 保留顺序、重复项及三值逻辑。
非 PG 方言沿用原有列表类型合并回调。

Spark 4.0.1 predicates.scala 的 In.eval 在 NULL 左值/首次命中后跳过候选；
固定 DuckDB 2.0.0 execute_operator.cpp 则求值全部候选。既有 compiler 对有风险的
候选使用 Spark 短路分支，本项仅准入实际编译结果 IsConsistent、非 IsVolatile、
非 CanThrow 的候选，并要求原生比较绑定自身同样 total/deterministic，保证使用
既有原生 eager IN 路径。可折叠的确定性候选若可能抛错，须先成功求出同类型的常量。
无法证明安全的候选即使位于命中项或 NULL 左值之后也拒绝。左值保留实际表达式与一次求值。
显式 collation/不合格类型继续服从既有原生资格门禁，不扩函数名或执行内核。

本项实际检查的上游证据：Spark 4.0.1 固定提交
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 predicates.scala / PredicateSuite.scala
（IN/INSET 的 NULL、命中、空列表案例）；DuckDB 2.0.0 固定源码包
bind_operator_expression.cpp 的 ResolveCoalesceType、execute_operator.cpp 的 IN 求值，
以及 test_in_clause_simplification.test；PostgreSQL REL_17_4 parse_expr.c 的
transformAExprIn（ScalarArrayOpExpr 与含 Var 候选的布尔树分支）。原生适配采用
DuckDB 列表共同类型和三值结果；标准永久节点及 Spark 其它入口的短路语义保留。

[入口单测](../../modules/query/native_planning/tests/catalyst_query_test.cpp)的 `type_pg_in_list_binding`
对照 DuckDB 优化前的 SQL 计划检查每个操作数及实际求值结果。`type_in_list_lp_ingress` 覆盖
标准节点、重复值、文本、实际列槽和失败拒绝。[PG 回归](../../scripts/pg_native_query_scalars.py)
覆盖不同标度的 DECIMAL、NULL、计算常量和溢出候选，预备语句覆盖变更参数及 NULL。
完整候选类型域和含 Var 的混合分支仍归 LP-BOUND-07/10。

<a id="bound-calendar-range"></a>
### 固定日历 RANGE 端点（LP-BOUND-61，源码已接，运行未验）

现有 CalendarOffset/PG ABI 已保留月份、天、微秒、NULL 与表达式树，本项只接
operation=0 的有限、各分量非负字面量及 operation=1 的 typed NULL，不新增描述。
标准 SpecifiedWindowFrame(RangeFrame) 使用 Literal(INTERVAL)，保三个原生分量；
PRECEDING 通过既有 native UnaryMinus，FOLLOWING 保值，NULL 不取负、不归零。
不把一月换成三十天或固定微秒，也不在 adapter 执行日期加减。

WindowSpec 继续逐端绑定原 ORDER 与偏移的 + / -，允许合格端点的实际类型不同；
不提前改写 ORDER 类型、身份或 ASC/DESC/NULL 排序。DATE/TIMESTAMP 的后端沿既有
固定 interval consumer 和原生算术资格处理；其它 ORDER/PP 按原门禁拒绝，不扩执行域。
NULL INTERVAL 保类型和算术资格，但既有 basic consumer 仍拒绝 NULL 控制，属于
LP 字段接线，不宣称已可执行。RANGE 与数值端点混合仍须各自通过真实 ORDER 算术。

负分量或混合符号、infinity、scale/divide 树仍明确拒绝；固定加减/取负树后继见 [LP-BOUND-109](#bound-additive-calendar-range)，不能提前冻结
可能出错的一般表达式。混合符号的实际方向可能依赖日期，不能只用 interval 的固定
时长比较猜测合法性；固定 DuckDB FindTypedRangeBound 按实际 ORDER 与计算端点
检查方向。当前签名只存 signed Literal，PRECEDING(I) 与 FOLLOWING(-I) 可产生同一
原生值，不能独立恢复原方向；native_range_window_preceding 也明确拒绝 mixed-sign。
放开需保原方向的合同或经证明的标准组合，不能只删除各分量准入检查。非 RANGE、
EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；导航帧初始化及 ROWS/GROUPS 的原边界保持；通用日历求值仍归 LP-BOUND-09。
固定叶子无需另造 BoundCalendarOffset 或新帧类；不据此证明其余草稿都不需要。

核读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
SpecifiedWindowFrame foldable/interval 合同；PG 17.4 / REL_17_4
`parse_clause.c::transformFrameOffset`、`window.sql` 的日历 RANGE；DuckDB 2.0.0
`bind_window_expression.cpp`、`add.cpp`、`subtract.cpp` 与 `interval.cpp::Invert/Add`：
月份先按真实年/月推进并截到有效月末，再处理天和微秒，减法/取负保持分量。
同时核读 `test_range_optimisation.test` 的 DATE/INTERVAL 帧。复用现有原生执行内核，
没有改 PP、Worker 协议、会话/时区权威、初始化阶段或恢复状态。

新增 `calendar_range_window_lp_ingress` 断言源码覆盖 DATE/TIMESTAMP、ASC/DESC、
两端及单端、月/天/微秒/组合/零/分量上界、typed NULL、混合数值端点、实际类型和
资格、坏 ORDER/排除/表达式树/混合符号拒绝。PG ABI 断言确认分量与 NULL 参数签名。
另写原生 SQL 月末反例：2024-03-31 的一月 PRECEDING 含 02-29，三十天不含，
仅作为日历语义对照，不执行构造的 LP。未编译、运行测试或实际 PG/LP/PP；静态
consumer 资格不构成实际窗口执行认证，完整日历和类型/组合仍归 LP-BOUND-09/10。

<a id="bound-typed-range"></a>
### 安全整数 Cast 的 RANGE 端点（LP-BOUND-60，源码已接，运行未验）

PG 17.4 / REL_17_4 `parse_clause.c::transformFrameOffset` 按 in_range 支持函数
选择偏移类型并插入 `coerce_to_specific_type`；本 exporter 的
`native_window_value` 将实际表达式保留为 RANGE 的 start/end_expression。
旧入口只接数值 Literal 和 NULL-only Cast，因此显式或隐式的非 NULL 整数 Cast
仍会被拒绝。本项复用 ROWS/GROUPS 的整数叶子和逐层范围证明，限定
SMALLINT/INTEGER/BIGINT Literal/Cast 链，每一层均须可精确表示同一整数。

本项初始只接上述范围证明的非 NULL Cast；原生 total 常量树及安全浮点转换
后继见 [LP-BOUND-90](#bound-total-constant-range)。其余溢出中间 Cast、可抛错计算、
字段/子查询和无 total 证明的解析转换继续拒绝。合格链仍须 foldable/deterministic，使用
真实原生 Cast 的常量结果认证非 NULL、整数类型与精确数值，不以 C++ 转换替代。
最终 Literal 保原生结果类型；PRECEDING 沿既有原生 UnaryMinus，FOLLOWING 保值。
不把端点统一成 BIGINT，不改 ORDER/ASC/DESC/NULL 排序，逐端算术资格继续检查。
已有 NULL RANGE、ROWS/GROUPS、非负/有限值、特殊帧及无效 ORDER 门禁保持。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
`SpecifiedWindowFrame.checkBoundary` 接受 foldable 的合格边界；固定 DuckDB 2.0.0
`BindRangeExpression` 将 foldable offset 交真实 FunctionBinder，并保算术结果类型。
已核 PG `regress/sql/window.sql` 的 `2::int8`/`1::int2` ASC/DESC RANGE 用例，
以及 DuckDB `test_negative_range.test` 的两个方向错误边界。采用标准帧与现有
native Cast/算术，不移植 PG in_range 执行，不新增初始化协议、wire、LP 类或 PP。
既有基本 RANGE consumer 可按相同非 NULL 数值 Literal 资格承接；完整下游执行
仍按现有门禁，静态资格不构成实际可执行或通过认证。

`typed_range_window_lp_ingress` 断言源码覆盖安全窄化/宽化/嵌套、零、INT32/INT64
上界、两端与单端、ASC/DESC、最终类型/符号/算术资格和旧 consumer 资格；负数、
原矩阵的溢出中间层、一般算术和坏 ORDER 拒绝保持；安全浮点 Cast 后继见
[LP-BOUND-90](#bound-total-constant-range)。PG ABI 保留原 Cast 树，
NULL/整数参数沿既有签名匹配，改变 Cast 目标类型须使签名不同。未编译、未运行
测试或实际 PG/LP/PP；EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；一般控制的初始化、日历与完整类型仍归 LP-BOUND-09/10。

<a id="bound-frozen-range-window"></a>
### 冻结数值 RANGE 到标准 Window

PG 已绑定的 RANGE 数值字面量偏移映射到标准 SpecifiedWindowFrame(RangeFrame)：
PRECEDING 用原生 UnaryMinus 对已知非负 Literal 取负，FOLLOWING 保值，特殊边界仍用标准节点。
本项初始只对字面量符号做原生常量转换；安全整数 Cast 链的后继接线见
[LP-BOUND-60](#bound-typed-range)，原生 total 数值树见
[LP-BOUND-90](#bound-total-constant-range)；其余未证明安全的 Cast/计算及子查询控制仍拒绝；
带类型 NULL 的后继字段接线见 [LP-BOUND-57](#bound-null-range)，下游仍拒绝执行；负值、
非有限浮点明确拒绝；EXCLUDE 后继见 [LP-BOUND-106](#bound-window-exclusion)；固定日历端点后继接线见 [LP-BOUND-61](#bound-calendar-range)，
其余日历树仍拒绝。后续仍须补非字面量控制的初始化/错误时机，
不能据本项关闭全部 RANGE。

原生 RANGE 模式保留 ORDER 与两端实际偏移类型，允许不同数值类型及逆序空帧。
不执行 Spark WindowFrameTypeCoercion 的 ORDER Cast，也不伪造边界比较事实；
逐端 +、- 资格由已有 DuckDB 服务提供，第二端类型单独登记，旧第一端事实不能授权另一类型。
方向和 NULL 排序保留，DESC 的算术方向仍归原生 Window 后端；不在 adapter 修改全局 ORDER。
无 ORDER 的无偏移 peer 帧沿原整分区等价表示；有值偏移仍要求一个实际排序键。
既有 RANGE 前缀/整分区的等价表示保持，未扩 PP 或 Worker 支持。

实际核读固定 Spark 4.0.1 `windowExpressions.scala::SpecifiedWindowFrame`、
`TypeCoercionHelper.scala::WindowFrameTypeCoercion` 及 TypeCoercionSuite 的 coercion 断言；
固定 DuckDB 2.0.0 `bind_window_expression.cpp::BindRangeExpression` 的逐端函数绑定/方向/类型协调，
`test_negative_range.test`、`test_single_following_frame.test` 和 `test_range_optimisation.test`。
采用标准 Window/帧节点及 DuckDB 数值算术，原生语义差异显式存于帧；不新增公共 wire 或关系节点。

`frozen_range_window_lp_ingress` 已补 11 类帧、五类函数、整数 ORDER 配小数/异类型两端、
方向/NULL、重复输出、负值/NULL/无穷/非字面量、无排序/多排序/非法类型与失败后可用性断言源码。
`window_expression_test.cpp` 补两端资格和失效/重绑、克隆及 ROWS 隔离；
`window_frame_type_coercion_test.cpp` 补原生偏移不被 ORDER Cast 的对照。
按用户要求未编译、未运行测试，未声称 PG 正式入口或端点计算结果验收通过。

<a id="bound-window-input-keys"></a>
### Window 的输入与键合同

Window child 来自实际关系树，包括无 FROM 的 OneRowRelation，不要求一定有 fixed input。
分区/排序键按 Aggregate/HAVING 后的实际 child 作用域解析；确定性计算表达式提取到
子 Project 的 Alias/Attribute 并复用，重复分区键仍保留 tuple 中的顺序和次数，
foldable 键原样保留。排序绑定使用包含提取列的完整输入，公开输出恢复原字段/窗口槽，
不泄漏辅助键。不再在 LP 构造时调用完整 task-local Window compiler；函数绑定保留，
完整执行规格资格由原后继 read/PP 路径承担，没有因此开放 PP 键域。

PG 允许无 ORDER 的 row_number/rank/dense_rank，Spark 排名要求 orderSpec。
最小适配为内部常量排序：row_number 保未指定行序，rank/dense_rank 保所有行同 peer；
不添加公开 Sort 或用户可见顺序承诺。无 ORDER 的聚合 ROWS 前缀保原帧，
RANGE 无 ORDER 则全分区同 peer，沿既有 whole-partition 表达。

实读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`Analyzer.scala::ExtractWindowExpressions`（extractExpr/partition/order 与按 spec 分组），
`windowExpressions.scala` 及 `DataFrameWindowFunctionsSuite.scala` 的无 ORDER 拒绝、
提取别名与排名断言；PG 17.4 / `REL_17_4` 的 `windowfuncs.c` 排名/peer 机制及
`regress/sql/window.sql` 的无序排名、计算分区键用例。采用标准提取节点，PG 的无序排名
差异用标准常量组合表达，无新增 provider、协议或执行代码。

`window_scope_lp_ingress` 及原分区入口断言源码覆盖上述字段/身份/恢复关系；仅静态审查，
未编译、未运行。分数排名及 canonical 聚合/FILTER 的后续接入见[函数合同](#bound-window-functions)；
完整 Window 函数、帧、PG 目标身份及易变表达式共享合同继续按 LP-BOUND-07/09/10 补齐。

<a id="bound-materialized-cte-lp"></a>
### Materialized CTE 的词法定义与引用

PG frontend 在完整词法图的 Describe 和最终导出中保留 CTE 定义身份及 parent。
NativeQuery 的块分类保留旧值 0（普通查询块）和 1（带围栏 CTE），新增 2（普通 CTE 定义）。新读取器接受旧值，旧读取器不能消费值 2。
普通 CTE 的引用次数不产生围栏，由 Catalyst InlineCTE 决定是否内联。[分组自连接共享偏好](spark-plan.md#merge-cte-aggregates)仅影响多引用时的普通优化决策，强制内联仍有效。显式 MATERIALIZED
以及含 volatile 的 CTE（包括显式 NOT MATERIALIZED）继续保留共享约束。派生输入继续独立展开。
纯 SELECT 范围不接写入型 CTE，递归另列。

adapter 复用标准 WithCTE/CTERelationDef/CTERelationRef；定义按实际词法 owner 的
Builder 实例保存，定义体用独立 Builder，不污染引用方的字段/聚合/窗口槽。
同 owner 的多个引用共享定义 ID，各引用输出分配独立 ExprId；重复构造整个 owner
会获得不同定义，不能用全局 block ID 缓存捕获其它 occurrence 的外层字段。
嵌套引用回到其声明 owner，定义按 postorder block ID 先依赖后使用，未引用定义不补造执行。

固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`cteOperators.scala`、`InlineCTE.scala`、`PushdownPredicatesAndPruneColumnsForCTEDef.scala`
及 `InlineCTESuite.scala` 已核读。Spark 的普通 Def/Ref 可表达共享，但单引用或确定性
定义仍会被 InlineCTE 内联，underSubquery 也不是 PG 围栏；标准节点组合不携带禁止内联/
引用谓词下推的语义。因此最小扩展为 Def.materialized 布尔位，InlineCTE（含 alwaysInline）
及引用谓词/列下推尊重该位；复制、哈希/相等、JSON、规范化和临时信息清理保留它。
这是 PG 围栏适配，不增加运行时缓存、执行阶段或状态权威。

native read 的非递归 CTE 执行衔接沿既有 lowering 和 Shuffle：前置分析/优化校验按词法定义顺序核对 body 与引用，拒绝重复身份、孤立/前向/递归引用和输出类型不符；优化完成后必须消除 WithCTE/Def/Ref。[SparkOptimizer](../../modules/query/execution/src/spark_optimizer.cpp) 将读查询配置和分区选项交给 [ReplaceCTERefWithRepartition](../../modules/query/catalyst/src/optimizer/replace_cte_ref_with_repartition.cpp)。原生读路径为保留的定义标记 `NATIVE_CTE_ID`，有两种物化布局。

- 通常使用 `Repartition(1, shuffle=true)`，由 Gather 收齐定义的输出。
- 定义带物化标记、替换后的子树为确定性 Union、有效分区数大于 1，且输出非空并且每列都是 TINYINT、SMALLINT、INTEGER 或 BIGINT 时，使用空分区表达式的 RepartitionByExpression。它沿用查询分区数，产生 RoundRobin 布局。

窗口帧和窗口消费者准备后，[物理复用规则](../../modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp)先按词法定义 ID 核对物化边界。RoundRobin 分支还要求 `REBALANCE_PARTITIONS_BY_NONE`、Union 孩子、空键、未显式指定分区数或建议大小，且逻辑与物理分区数一致。同一 ID 的后续引用须通过生产计划等价检查，再由 Project 恢复各自输出身份。布局、计算或输出映射不符时拒绝。不同定义不因结构相同就共享这一生产者。

这一步独立于可选 Exchange 复用开关。[替换规则测试](../../modules/query/catalyst/tests/replace_cte_ref_with_repartition_test.cpp)分别断言整数 Union 的八分区 RoundRobin 和不合格字段回到 Gather。该断言不证明任意类型、查询形状或分布式运行均已验收。Shuffle 依赖、Attempt 选择、取消与释放仍沿用[原生 RDD 和 Stage 交接](rdd-core.md#native-rdd-stage-handoff)。

执行图沿消费者作用域区分普通未物化 Union/Broadcast 分支，但同一个实际 Shuffle 的 maps 生产域按实际 reader 身份统一；Generic、FinalAggregate、Window/WindowGroupLimit、TopK 和 Join 的实际读取切点使用同一规则。Exchange 缓存命中必须再次核对指定 maps computation 的 Exchange ID、端口、schema 和分区域，不允许用第一条边的 Exchange ID 配上另一份 computation。固定 Spark 4.0.1 `DAGScheduler.scala::getOrCreateShuffleMapStage` 按 `shuffleId` 复用生产 Stage，`DAGSchedulerSuite` 的 reused-shuffle fetch failure 场景保共享依赖的失败/回收边界；本项目保留既有 RDD/Job/Attempt 所有者，不搬迁其运行状态，未执行上游 JVM 测试。此前两个消费作用域会重复展开 Gather maps，随后按同一 reader 命中 Exchange 缓存，导致第二条读无生产域；独立 Union 消费夹具复现于 `runs/remote-tests/20261130t065059z-c6248cf1/nightly.html`，修正后五项 CTE 聚焦执行在 `runs/remote-tests/20261130t070040z-021daad3/nightly.html` 通过，含多分区扫描/聚合/Union 后聚合、跨 Union 消费和关闭可选复用的未物化对照。附加 `shared_shuffle` 运行测试在独立 Hash Aggregate 完整桶证明处失败，不能计为通过或宣称已完成运行中故障回归；原始日志随同一报告保留。2026-11-30 的 `catalyst_cte_pushdown`、`catalyst_replace_cte_repartition`、`native_cte_read`、`native_cte_planning` 和 `spark_native_preparations` 五项远端 Release 聚焦执行通过，见 `runs/remote-tests/20261130t060839z-0db9a6aa/nightly.html`。包含定义/引用同时保留围栏布局及重复优化、完整物理准备后共享身份、不同定义隔离、同 ID 冲突失败/下一次调用隔离、两种可选复用设置下的单次 source split 与取消前零分配；应用入口夹具构建真实 RDD/Stage，不执行数据 Task。原完整 `native_optimizer_read` 仍有旧默认批次顺序断言失败，见 `runs/remote-tests/20261130t060121z-d90605f4/report.json`，不计为通过。首个 Q2 复验已越过 WithCTE，但暴露上述跨作用域生产域错误（`runs/nightly/20261130t064110z-8b9de474/nightly.html`）；最新共享生产域修正后的 SF10 Q2 已越过该错误，但在 Range 采样准备的 `shared read/Exchange kind mismatch` 处失败（`runs/nightly/20261130t070838z-9f498ae8/nightly.html`，3.764 秒，零 Task，oracle 成功但未比较）。静态核查确认 general Range 包装会遮住原 Cartesian 的 PartitionPairs/Gather 资格；对应 checked-child 端口适配及三源共享 CTE 排序夹具已补；远端连接恢复后，最终候选在 `runs/remote-tests/20261130t075347z-5c9f8d9a/nightly.html` 的 `native_cte_planning` 通过，包含实际采样 Job 准入和篡改 pair 读取方式仍被拒绝的反例。该夹具在 Job 准入后主动取消，不执行数据 Task。最新正式制品的 SF10 Q2 见 `runs/nightly/20261130t075756z-1a5f08a1/nightly.html`：已越过该 Range 资格错误，准备 Job 派发 90 次 attempt；24.927 秒后 Worker 在 stage 10 / task 1 的 DuckDB prepare 阶段报 `native fragment projected schema mismatch`，oracle 成功但未比较，因此仍未完成 Q2 正确性验收。增强诊断制品在 `runs/nightly/20261130t083707z-b6a9e42f/nightly.html` 复现 25.248 秒失败，明确为 `port=1 expected_width=0 actual_width=1 actual=BIGINT`：`native_range_keys()` 在 Binder 后直接替换来源，尚未解析 `LogicalGet.types`，并非输入 BIGINT 与另一数值类型冲突。已在该调用方、替换之前补 `ResolveOperatorTypes()`，保留原类型及来源身份比较。实读固定 DuckDB 2.0.0 的 `LogicalGet::GetColumnBindings/ResolveTypes`、`LogicalOperator::ResolveOperatorTypes`、`Binder::Bind(LogicalPlanStatement&)` 和 `test/sql/function/blob/create_sort_key.test`；采用其原生类型解析及排序键，未改采样算法或添加 CAST。原拒绝分支保留有界端口/列序号/expected-actual 类型诊断。`native_fragment_ports` 的异构列裁剪、重排、重复列、NULL/重复行执行及伪造类型拒绝先通过；随后补的直接 Range sample、100% resample、保留输入的 map 使用原生 create_sort_key SQL 比较行袋，修复前在 `runs/remote-tests/20261130t084214z-2a528e31/nightly.html` 复现与 Q2 同型零宽度错误，修正后与 `native_cte_planning` 两项在 `runs/remote-tests/20261130t084454z-0b02eb1d/nightly.html` 通过。完整 `native_fragment_codec` 在端口合同之后的字段名称映射处失败（`runs/remote-tests/20261130t082942z-083f813f/nightly.html`），不计为通过；最终修复制品的 SF10 Q2 见 `runs/nightly/20261130t084925z-242075f5/nightly.html`：167.570 秒后失败，原投影恢复错误消失；stage 10 的 256 个采样 Task 全部选中完成，failed/retried attempts 均为零，生成 869 行准备输出。随后 Master 的 `NativeRangeSamplingInput::consume` 使用 managed runtime 连接执行 `read_parquet(result.artifact)`，被禁用文件系统访问的配置拒绝。oracle 成功但未比较，故整体 Q2 正确性仍未验收。准备结果的内部读取资格另沿现有 `PlanningJobExecutor` 本地交付所有权适配：`native_preparation_result_read.hpp::ResultReader` 在独立 DuckDB 实例保持 `enable_external_access=false`、关闭扩展自动安装/加载并锁定 SQL 配置；默认文件系统初始化后、创建读取连接前，按固定 DuckDB 2.0.0 `DBConfig::AddAllowedPath/CanAccessFile` 精确登记本次非 sealed、非 remote 的本地 artifact，不授权目录或修改规划 runtime。实读其 `SanitizeAllowedPath`、默认文件系统初始化与 `AddAllowedDatabasePath`、`allowed_paths` 设置实现及 `test/sql/settings/allowed_paths.test`；保留其精确文件白名单语义。Range 与 scalar 两处消费共用该私有读取器。读取连接直接使用隔离实例已锁定的配置，读取任务交付文件时无需写入规划会话设置；两处消费继续校验类型、布局、分区、基数及取消条件。scalar 原生 collection 继续由原 managed connection 分配并持有内存，隔离读取实例在消费者返回时释放，不新增 Task/行值协议。`native_preparation_result_read`、`native_preparation_planning` 和 `native_cte_planning` 三项在 `runs/remote-tests/20261130t101154z-40c58a87/nightly.html` 通过：覆盖带引号路径、精确文件可读而邻接文件及 SET 被拒绝、规划 runtime 仍禁读、NULL/重复行、collection 生命周期、无文件 sealed 空标记、错误结果描述、缺失文件后隔离及正式 scalar 0/1/2 行基数/取消。旧候选错误预置裸 LocalFileSystem 曾导致两项崩溃（`runs/remote-tests/20261130t100810z-3811eaee/nightly.html`）；最终候选已恢复 DuckDB 默认文件系统初始化顺序并通过上述检查，不计旧候选为通过。此前四个部署容器均已移除，oracle 日志收集 EOF 单独保留；2026-12-01 连接恢复后，原失败构建的资源 owner 已退出、容器仅 idle sleep，经正式清理入口核标签后移除（`runs/nightly/20261130t101337z-385f7275/build-cleanup-8ae3c498/nightly.html`）。最终基础包 `runs/nightly/20261201t033001z-05ec2bd0` 完成；单独 SF10 Q2 见 `runs/nightly/20261201t034050z-9cad1fea/nightly.html`，300.005 秒触发原 statement timeout，派发 292 次 attempt，取消时仍在 planning/preparation；oracle 成功但未比较，未确认已到准备结果读取边界，不以此宣称权限修复端到端通过。四个部署容器均移除。首次报告收集因同归档日志硬链接被拒绝，原始证据保留；校验内部常规目标后物化独立副本并通过正式 render 入口恢复报告，未重复 SQL 或放宽超时；相关 runner 检查见 `runs/test-runner/20261201T040113Z-4ddd91ef/report.json`；递归、跨相关 owner、完整 CTE 类型/表达式域、完整 AQE 及运行中故障注入仍不在本次限定验收内。


<a id="q2-shared-pair-domain"></a>2026-12-01 后续已定位并修复 Submit 结果未知时将仍注册 Worker 标为死亡、导致查询不再派发的问题，合同与固定上游依据归 [Master 注册存活性](../design/master.md#registered-submit-unknown)。新增 `master_submit_unknown` 修复前复现容量等待截止（`runs/remote-tests/20261201t075815z-e03b4b83/nightly.html`），修复后与状态、恢复、Busy 准入三项检查通过（`runs/remote-tests/20261201t080313z-164fd34f/nightly.html`）。配套 `master_dispatch_pipeline` 未通过，单独重跑仍为 `Resource temporarily unavailable`（`runs/remote-tests/20261201t080810z-9773a50a/nightly.html`）：其 260 个 fixture 后端各立即创建 8 个线程，超过正式容器 2048 PID 限额；保留验证缺口，本轮未修改该相邻夹具。正式基础包 `runs/nightly/20261201t080842z-826a291b` 的单独 SF10 Q2 报告为 `runs/nightly/20261201t081208z-5a10964b/nightly.html`：5 个 Submit 超时 Attempt 被退役后，Worker 继续派发，stage 10 的 256 个采样 Task 全部选中；SQL 于 174.811 秒在 `preparation.range` 报 `typed execution plan: incomplete/overlapping shared pair domain`，不再停到原 300 秒截止。该拒绝来自 `typed_execution.cpp` 的共享双输入分区域覆盖校验，输入域构造还是校验资格错误尚待专项定位，不能仅凭错误文本放宽校验。整体 Q2 仍未通过，oracle 成功但未比较；本次只闭合错误存活性子项，不继续修改共享分区域。四个部署容器均移除，oracle 日志收集 EOF 单列保留；原始事件和归档已保留，trace Task 关联不完整，不用 trace 摘要替代原始事件计数。


该共享 pair 域错误的后续修复限定于 general Range 的重采样 Cartesian 子计划：`NativeRangeSamplingInput::resample` 已按原分区身份选择偏斜分区、压紧 action Task ID，`validate_general_range_inputs` 也已传递 selected-domain 标记，但 `validate_partition_pairs` 未消费该标记，仍要求选中子集覆盖完整笛卡尔积。现在仅 Cartesian 子计划沿既有标记允许省略未选分区；共享表示的扫描仍验证域内边界、左右组所有权及无重复/重叠，具体块引用仍验证生产域和无重复/重叠。普通执行、初次 sketch 和 Hash 双输入继续要求原完整域，不增加执行阶段或协议。

固定上游依据为 Spark 4.0.1、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [Partitioner.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/Partitioner.scala) `RangePartitioner.rangeBounds`（imbalancedPartitions / reSampled）、[PartitionPruningRDD.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/PartitionPruningRDD.scala) `PruneDependency.getParents/compute`、[CartesianRDD.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/main/scala/org/apache/spark/rdd/CartesianRDD.scala) 的分区对与依赖，以及 [PartitionPruningRDDSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/core/src/test/scala/org/apache/spark/rdd/PartitionPruningRDDSuite.scala) 的原 parentSplit 身份和 pruned Union 场景。采用仅重采样偏斜原分区的语义；原生区间域证明和 Shuffle 表示为本项目适配，上游 JVM 测试未运行。

`native_cte_planning` 在真实 CTE Cartesian 初次采样 Job 中构造保留首尾原分区的 resample 计划：共享及具体块两种表示合法子集通过，初次 sketch 缺分区及重复 pair 输入仍拒绝。修复前同型错误见 `runs/remote-tests/20261201t083132z-05aca71d/nightly.html`，修复后在 `runs/remote-tests/20261201t083902z-ba76ef68/nightly.html` 通过。该夹具在 Job 准入后取消，不执行采样数据 Task。最终基础包 `runs/nightly/20261201t084104z-914c7a4c` 的单独 SF10 Q2 见 `runs/nightly/20261201t084432z-72c0321b/nightly.html`，源码摘要 `2a317b36750c957174883e7a07c9b3e309ce9d64e18097fd70b59b0494208973`：初次采样 stage 10 的 256 个 Task 全部选中，原 shared pair 域错误消失，SQL 于 211.099 秒在 `rdd.build` 报 `native RDD physical operator is not qualified: CartesianProduct`（`query_execution.cpp` 实际执行资格入口）。oracle 成功但未比较，整体 Q2 仍失败；当前保留事件只证明初次采样 Job 的数据 Task 完成，不据此宣称重采样数据 Job 已执行完成或全链共享 CTE 已验收。下一阻塞为该 CartesianProduct 实际计划的资格拒绝，最小重入材料为本次制品、编译日志/最终计划和对应资格调用链；该次未修改该相邻能力。四个部署容器均移除，oracle 日志收集 EOF 单列保留；本次只退出 Cartesian 重采样的 pair 覆盖子项。配套 `native_range_rdd_execution` 的旧夹具已按当前接口补显式 variant 参数和 CatalogManager 完整类型头，原断言不变；编译成功后在独立 Range 根节点资格 `native Range EP supports only its actual independent root leaf` 处失败，未到本次 Cartesian 重采样，不计为通过，未继续扩大修复范围。首个新增夹具曾漏清 sketch 的 sample_size，在协议维度校验失败（`runs/remote-tests/20261201t082754z-7e5148ca/nightly.html`）；修正夹具后才取得上述同型 RED，不能以首轮错误充当根因复现。


随后已核对并补齐 `QueryExecution::require_native_rdd_plan` 对 `CartesianProductExec` 的分支，递归准入左右实际子计划后进入原后端。原 `native_preparations.cpp::supported_internal_node` 已支持该节点，而最终 `to_rdd()` 的准入漏接导致上述通用拒绝；采样准备直接构造/降低 RDD，因此此前能执行采样但最终入口被拒绝。没有新增 Cartesian 执行机制：原后端继续校验同查询 Context/services、实际 producer、确定性 P/F、非缓存/非 checkpoint 及分区乘积容量，既有 Shuffle/map 和 M×N 依赖证明保持。

本次实读固定 Spark 4.0.1、提交 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [QueryExecution.scala.lazyToRdd](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala)、[CartesianProductExec.scala.doExecute](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/CartesianProductExec.scala) 与 [InnerJoinSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/joins/InnerJoinSuite.scala) 的 Cartesian 条件、NULL/多重匹配场景。采用 prepared plan 经两侧 RDD 执行的接线；保留本项目 native 准入、DuckDB 局部计算及既有 Shuffle，不移植 JVM 行缓存或修改计算/恢复职责，上游测试未执行。

新增 `spark_query_execution_native` 回归从真实 Analyzer/Optimizer/Planner 和 `QueryExecution.to_rdd` 进入，分别使用无条件 Cross 与跨两侧列的 OR/IS NULL 条件，核对实际 Cartesian、左右各 3 分区和 9 个分区对、两条依赖、无数据执行及重复 to_rdd 缓存。原生 RDD 保存 owned clone，按现有 `NativeCartesianPlanningRDD::prepare/clone_native_region` 契约检查语义等价，不要求 PP 指针同址。该组用例通过闭合工厂启用现有 `NativeSparkContext` 声明宿主，使用原生 ID/handle，关闭 push 和外部 driver、无 cleaner；其余夹具仍用原来源 Context。验证准备中发现原 fixture 无 Shuffle 声明服务（`runs/remote-tests/20261201t093659z-e2885c29/nightly.html`），接入后暴露新增测试误用指针等值（`runs/remote-tests/20261201t094341z-d01c3d00/nightly.html`）；诊断执行 `runs/remote-tests/20261201t094840z-b9f881ba/nightly.html` 确认仅同址断言失败，其余 3×3、依赖、惰性与缓存身份均符合。按源码 owned-clone 契约修正该测试，不把上述失败计为产品通过。配套 `native_cte_planning` 已在 `runs/remote-tests/20261201t094341z-d01c3d00/nightly.html` 通过；最终候选的两个 Cartesian 场景已在 `runs/remote-tests/20261201t095420z-9fca9fdd/nightly.html` 通过，但整项随后被旧 activation 错误文案断言阻断；已按 `QueryExecutionSession::activate_query` 实际抛出位置同步精确文案，保留失败缓存身份、零 SQLConf/分配等原断言。最终 `spark_query_execution_native` 整项在 `runs/remote-tests/20261201t095955z-881350ff/nightly.html` 通过，包含新增 Cartesian 两种场景及原失败边界；最终基础包 `runs/nightly/20261201t100122z-9fcbff62` 的单独 SF10 Q2 见 `runs/nightly/20261201t100440z-a76301e7/nightly.html`，源码摘要 `7874defb4816fd5f67c4f8f0b51a850b2f3b9f6bd30092f956b7e0abe69dccb2`：原 CartesianProduct 准入拒绝消失，最终 lowering 已到 `ep.contract`；208.191 秒后报 `native Range requires its completed actual partitioner and producer`，oracle 成功但未比较。拒绝位于 `native_rdd_execution_regions.cpp::validate_shuffle`，组合核对实际物理 Exchange、完成 Range binding 的 producer native core 和依赖 partitioner 身份；该次尚未区分具体失配项，未放宽这些证明。保留事件确认初次采样 stage 10 的 256 个 Task 全部选中；运行中观察到 prepare-1 的采样 stage 已选中 15 个 Task，但最终保留事件不足以确认第二 Job 全部完成，不扩大该声明。四个部署容器均移除，oracle 日志收集 EOF 单列保留；当前仅闭合 Cartesian 最终准入接线，整体 Q2 仍未通过。下一最小取证为本次制品的 Range binding/Exchange/producer/partitioner 身份链及具名失配诊断，未纳入本次实现。


上述 Range 身份错误已由当前源码及 Git 历史定位：`NativeRangeShuffleBinding::prepare` 保存原始 Exchange，`NativeShuffledPlanningRDD::prepare` 保存 owned clone；RDD 构造的校验已用 `fast_equals`，EP `validate_shuffle` 却要求两者同址。该比较随 2026-11-25 `569ba01cd` 的原生 Range Shuffle 接线进入，原 RDD 当时也已 clone；不是本次 Cartesian 修复引入。修复仅将 EP 这一处 Exchange 比较对齐为语义等价，保留完成 binding 自校验、producer native core、dependency partitioner、Context/services、handle 与 reducer 域的严格约束；后端 `range_shuffle(exchange)` 的原始节点身份查找不变，不引入跨查询或结构等价结果复用。

本次实读固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [ShuffleExchangeExec.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) `inputRDD/prepareShuffleDependency` 的实际 child RDD 与 RangePartitioner 绑定，以及 [ExchangeSuite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/core/src/test/scala/org/apache/spark/sql/execution/ExchangeSuite.scala) 的同结果 Exchange、不同分区声明和缓存投影差异场景。采用计划语义与实际依赖归属分开校验的约束；owned clone、完成 Range facts 和 EP 证明仍为本项目适配，不迁移 JVM Shuffle I/O，上游测试未执行。

`native_range_shuffle_execution` 通过正式注册的 `--range-shuffle` 选择现有 ordinary Sort 的 LocalRelation 生命周期，原 `native_range_rdd_execution` 保持原执行范围及其独立根节点资格验证缺口。新用例保留原 180 秒与 resource_4 预算，8 个升/降序 × 普通/空/过滤空/常量键场景完成实际采样 Job、binding 安装、RDD/EP lowering、两个真实 Worker 的 Shuffle 排序，并与独立 DuckDB SQL 按完整顺序比较 NULL/重复行及 reducer 收缩，最终在 `runs/remote-tests/20261201t103641z-a691b213/nightly.html` 通过（5.35 秒）。启用旧夹具发现两项准备缺口：优化器阶段注入的 SortOrder 未带排序能力，现沿 `CatalystExpressionCompiler::bind_order` 补齐原生资格；oracle 误用禁文件访问的 managed runtime，现改独立 DuckDB 实例，不修改生产安全配置。原始失败分别为 `runs/remote-tests/20261201t102627z-712ed309/nightly.html`（未解析计划拒绝）和 `runs/remote-tests/20261201t103142z-92061c73/nightly.html`（任务完成后 oracle 文件读取拒绝），均不计为通过。producer/partitioner 身份拒绝条件未改，本轮未新增其运行时故障注入。最终基础包 `runs/nightly/20261201t103828z-ba457ecc` 的单独 SF10 Q2 报告为 `runs/nightly/20261201t104154z-2e620930/nightly.html`，源码摘要 `4b5071307ff1eaee4bd9ec00463a17bd8af71064a7f1ff4b26fffbe1e5e3f8c8`：原 Range 拒绝消失，初次采样 Stage 10 选中 256 个 Task（内部 Query `9abac149424939bb46acbb0def31b1fb`），重采样选中 45 个（`38aa305b969188d644aa9fdc6eab2978`），两次准备各有 5 个 lost Attempt，均继续完成该选中域。主查询 `89c10900db4b3361903ab029d60d9bb6` 的任务事件从 SQL 起约 216.666 秒开始，Stage 10 的 256 个计划 Task 中已选中 214 个，末次选中在第 300.022 秒；随后按原 statement timeout 取消，SQL 总耗时 300.075 秒。主查询持续推进至截止，不能复述为此前 Worker 误判造成的闲置；准备阶段占用大部分预算、剩余执行未完成是当前边界，具体时间成本原因及优化尚未取证。本轮只闭合 Range owned-clone 资格误拒绝，整体 Q2 仍为 timeout，oracle 成功但未比较，主查询最终结果正确性未验收；未自动放宽预算或重复 SQL。原始各 Query 事件与报告已保留，四个部署容器均移除，oracle 日志收集 EOF 单列保留。


PG 17.4 / `REL_17_4` 的 `subselect.c::SS_process_ctes` 与 `regress/sql/subselect.sql`
已核读：volatile CTE 不可内联，默认多引用与用户选项影响保留；其物化执行算法不迁入 LP。
补充 `materialized_cte_lp_ingress`、InlineCTE/CTE pushdown/NormalizePlan 的结构断言源码，
仅静态审查，未编译或运行；不能据此宣称 PP 共享执行、递归或任意相关/易变表达式已验证。

<a id="bound-selection-lp"></a>
### DISTINCT ON / WITH TIES 的标准选行组合

固定 Spark 没有直接等价的 PG DISTINCT ON / FETCH WITH TIES 节点。本 adapter 用已有
标准 Window、Filter、Sort、Project 组合，不新增关系节点或执行协议：DISTINCT ON
按键分区，用 RowNumber=1 取首行；WITH TIES 用全局 Rank≤offset+count 保留截止 peer，
再以同序 RowNumber>offset 去掉前缀。无 ORDER 的 DISTINCT ON 内部使用常量排序，
只保证每组一行，不承诺具体代表或公开顺序。显式方向与 NULL 排序保留，末端恢复全局排序。

只把选行键物化到前置 Project 并按绑定描述复用槽，公开键复用该身份；无关公开表达式
保留到过滤/切片之后，普通 DISTINCT 则先对其公开输出去重。辅助键/排名不泄漏公开输出。
PG int8 常量计数由已有原生 BIGINT 排名比较表达，offset+count 超界时截止值饱和至
INT64_MAX；不把 Spark Limit 的 int4 字面量合同扩成另一个协议。零 count 用标准 Limit(0)，
无上界只保 offset。普通查询的一般计数表达式见 LP-BOUND-94，动态 WITH TIES 仍有 LP-BOUND-04 边界。

源码依据：固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`windowExpressions.scala` RowNumber/Rank 与 `DataFrameWindowFunctionsSuite.scala` 的排名过滤、
重复与 NULL 断言；采用其节点/排名合同，结果类型保已有 DuckDB 原生 BIGINT 绑定。
PG 17.4 / `REL_17_4` 的 `nodeUnique.c::ExecUnique`（有序组首行）、
`nodeLimit.c::ExecLimit`（offset、零 count、同值延伸）和 `regress/sql/select_distinct_on.sql`、
`limit.sql` 已核读。此处适配方言语义，不移植 PG/Spark 的逐行执行循环。

`selection_lp_ingress` 仅补结构断言源码：键/输出求值位置、排序方向/NULL、隐藏键/零列、
两类排名截止、offset、zero/unbounded、int8 极值和普通 DISTINCT/两者组合。
未编译、未运行测试或上游 suite；任意 PG 表达式/类型及易变目标身份全集仍待闭合，
不以本单元认定全部选行组合已验证或 PP/执行可用。

<a id="bound-acyclic-recursive-keyword"></a>
#### WITH RECURSIVE 的无自引用 CTE（源码已接线，运行未验）

LP-BOUND-58 只消除 PG SELECT 入口把 `Query.hasRecursive` 当作真实递归的
误拒绝。PG **17.4 / REL_17_4** 的 `analyze.c::transformSelectStmt` 从 WITH
关键字复制该值；`parse_cte.c::transformWithClause` 先把每个 `cterecursive`
置 false，依赖扫描只有发现自身引用才置 true，并对前向依赖排序。
因此无自引用的 `WITH RECURSIVE` 沿既有非递归输入与标准
`WithCTE/CTERelationDef/CTERelationRef` 路径，不产生 UnionLoop。
该历史增量沿用当时的非物化展开规则；当前普通 CTE 导出见[词法定义与引用](#bound-materialized-cte-lp)。

本历史增量的 `query_scope` 仍逐一定义检查 `cterecursive`，包括未被主查询引用的定义；
该历史增量保留的 `self_reference` 拒绝后由 LP-BOUND-95 替换为受限符号接线。
所有导出与分析路径先构造这些
作用域，再进入权限检查；本项仅从后者移除关键字判断，保留 SELECT、写 CTE、
rowMarks、RLS、security qualifiers/barrier 与权限门禁。INSERT 的保留 CTE
声明合同不改。未新增描述字段、wire 版本、递归 LP 接线或 PP 能力。

固定 Spark **4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e** 的
`CTESubstitution.scala::resolveCTERelations/resolveWithCTERelations` 也将允许递归
和实际递归引用区分，`cteOperators.scala` 的普通 Def/Ref 合同保持。
本项目采用 PG 已绑定并排序的词法图，不照搬 Spark unresolved 名称解析。
DuckDB **2.0.0** 的 `bind_basetableref.cpp` 对已注册的递归或物化绑定走 LogicalCTERef，
本项复用已有普通查询描述；没有迁移 DuckDB 递归执行机制。
同时核读 PG `with.sql` 的 RECURSIVE/前向依赖用例和 DuckDB
`test_recursive_cte_union_all.test` 的真实递归用例；后者的后续接线见 LP-BOUND-95。

现有 `pg_native_query_scopes.py` 新增实际 PG `lemo_compile` 描述相等断言源码：
默认、物化、显式不物化、无环前向依赖与派生查询内部的关键字，分别比较普通 WITH
等价描述；真实自引用/未使用定义/嵌套递归的历史拒绝断言已由 LP-BOUND-95 更新
为描述断言，未编译或运行。SEARCH/CYCLE 和完整相关/易变组合仍归 LP-BOUND-06/10。

<a id="bound-recursive-cte"></a>
#### 真实递归 CTE 到标准 Loop（LP-BOUND-95，v26 已接 LP，运行未验）

按本轮确认扩展 NativeQuery v26/composition 18、PG ABI 和缓存签名：set block
增加 recursive 标记，input 新增 RecursiveReference kind 与 loop 所属 block ID。
left/right 保锚点/递归项，UnionAll/UnionDistinct 保重复策略；source/query 为零，
loop 是符号而非依赖回边。无自引用 WITH RECURSIVE 含义保留。
PG 先登记定义身份再处理其项，自引用不进入普通 children，完整导出后绑定符号 ID；
每轮 metadata/probe 重建也重新绑定，保原权限、来源、子查询、词法 parent 与预算。
SEARCH/CYCLE 在导出前拒绝，不丢掉其元数据。

DTO 对每个递归 owner 核锚点零自引用、递归项恰一引用、owner/字段位置/类型和
可空工作表 schema；按实际有限图再核作用域、nullable Join 分支、子查询和
aggregate/grouping 等位置。未绑定、跨 owner、工作表当普通 query、重复引用、
锚点引用和真实图循环拒绝。普通 query 依赖仍为前序 ID，不能拿符号放宽图遍历。

原生分析桥构造固定 DuckDB RecursiveCTENode 和 BaseTableRef 工作表，不传 SQL
文本重解析。先绑定锚点作为计算类型，再登记工作表、绑定递归项并 Cast 回锚点域，
不复用普通 set 的两侧共同类型。PG 递归根不作普通 set 的部分探针；用完整图的
Binder 观察更新声明，analysis-only set observer 也保自己的词法定义。v26 内部块
保真实 native 结果类型，最终公开结果桥仍单独处理；未知公开类型继续要求显式 Cast。

LP builder 复用 WithCTE/CTERelationDef/CTERelationRef、UnionLoop/UnionLoopRef。
同 owner 共享一个定义及 Loop ID，外部 occurrence 和工作表字段独立实例化；
生成工作表实际类型来自锚点，不取 PG 声明冒充计算类型。工作表字段保守可空，
不能把第一轮非 NULL 事实传播到可能产生 NULL 的后续轮。UNION ALL 保原锚点与
前轮输入；UNION DISTINCT 用 Distinct(anchor) 和
Except(term, UnionLoopRef(accumulated=true), isAll=false)，按累计历史去重，
不能只对最终结果去重。不引入默认迭代截断或新的迭代/恢复状态。

本单元接单次自引用、合法标准位置的 UNION ALL/UNION DISTINCT、列别名、外部
重复引用和同层非递归依赖。SEARCH/CYCLE、多工作表引用、互递归、USING KEY、
递归根 ORDER/切片及未准入的相关/函数/类型继续拒绝；aggregate/grouping 位置仍
按标准 Spark 限制，不声称 DuckDB 支持的所有递归位置已开放。已有 native read/
compiler 对未支持 CTE/Loop 的下游资格仍明确拒绝；构造 LP 不因 PP 缺失而提前拒绝，
也不新增 PP、Task 或执行阶段。

源码依据为 Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
cteOperators.scala、ResolveWithCTE.scala 与 ResolveRecursiveCTESuite 的别名/
ALL 用例（DISTINCT 另核主实现）；PG REL_17_4 parse_cte.c/with.sql 的单次引用、
依赖和位置检查；DuckDB 2.0.0 bind_recursive_cte_node.cpp、RecursiveCTENode/
BaseTableRef 与 UNION ALL/DISTINCT 的递归 suites。采用标准节点与原生锚点类型，
适配仅为有限 owned 描述、身份/NULL 性和前端绑定，不导入上游执行器。

新增 codec/ABI/缓存签名、原生类型分析和 LP 断言源码：当前布局、重复 occurrence、
Loop/Def 同 ID、前轮/累计历史、NULL 性、锚点真实 DOUBLE、递归 DOUBLE 项 Cast 回
INTEGER、克隆及版本/owner/schema/多引用/锚点/非法位置拒绝。实际 PG lemo_compile
断言源码改为核 v26 描述，含未使用定义、嵌套查询和同层依赖；不执行递归 LP。
按用户要求未编译、未运行测试、SQL 或依赖准备，无运行报告；完整相关/类型和执行
仍归 LP-BOUND-06/07/10，不以本单元关闭整个父目标。

<a id="bound-lateral-inputs"></a>
#### LATERAL 派生子查询到标准 LateralJoin（源码已写入，未运行）

现有 [NativeQuery v24 输入标记](protocols/bound-plan.md#v24-lateral-inputs)和 PG input ABI
现在携带 lateral 权限。PG `native_scope_permissions` 放行 RTE_SUBQUERY 及 LP-BOUND-99 的 ordinal series 标记，
仍执行权限检查并拒绝 RLS、security qualifiers/barrier；单整数函数先经 LP-BOUND-98
规范化为派生 Query；直接带标记的 RTE_VALUES 与其它函数输入仍拒绝，前者不是普通
lateral VALUES SQL 的解析形状。
派生查询内部的相关 VALUES 行已接 [LP-BOUND-31](#bound-lateral-values)。
有 lateral 的查询进入完整词法图导出/分析，按原 parent/depth 和 occurrence/field ID 保存引用。
不从一个普通外引用猜测 lateral 授权。

LP builder 按实际 Join 树先构造左侧，再给右侧 lateral 派生输入提供真实可见前缀；
非 lateral 输入仍只可见原祖先域。INNER/LEFT 的右子树含 lateral input 时用标准
`LateralJoin(left, LateralSubquery(right), kind, condition)`，right 可以是已准入的派生 LP、
复合 Join 子树或嵌套 lateral；LEFT 只按原节点将 right 输出置可空。无实际左侧相关性的
RIGHT/FULL 输入保持普通 Join；非法左侧依赖在 DTO 前缀校验拒绝，不换成别种 Join。

右计划的实际 OuterReference 显式递归进入嵌套子查询收集。当前边界左侧字段作为普通
outerAttrs 属性，祖先捕获保留 OuterReference，右子树内部生产的字段不能泄漏成外层捕获；
这样内层 LateralJoin 不会把祖先字段当作 missing input。原有 alias/ExprId、实际 native
类型、NULL 性和零列输出保持，不制造相关值的全局缓存或额外执行阶段。

原生 Analyzer 与 Optimizer Before 独立校验左/右计划、捕获元数据、实际字段作用域和
BOOLEAN ON；Optimizer After 对残留 LateralJoin 明确拒绝，要求既有降低完成。
不新增 PP/Generate/DependentJoin 或 Task 支持，未接通的下游继续按原门禁失败。

源码依据：Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的
`basicLogicalOperators.scala::LateralJoin`、`subquery.scala::LateralSubquery`、
`Analyzer.scala::ResolveSubquery` 及 `ResolveSubquerySuite` 的限定名、去重和嵌套案例；
PG **17.4 / REL_17_4** 的 `parse_clause.c::transformRangeSubselect`、FROM/Join 可见性和
`regress/sql/join.sql` 的 INNER/LEFT、前缀与错误案例；DuckDB **v2.0.0** 固定归档的
`bind_joinref.cpp`、`bind_subqueryref.cpp` 与 `lateral_in_right_side_of_join.test`。
采用 Spark 节点合同，复用 PG 已完成的合法绑定和 DuckDB 原生相关列语义；不移植
Spark Resolver 对某些 outer-outer lateral 名称解析的限制，也不宣称该 Resolver 已扩展。
现有 DuckDB 分析桥按实际相关列绑定 derived input，v24 描述在进入桥前验证授权/前缀。

新增 codec、ABI/缓存签名、Binder 分析和 LP 源码断言覆盖 INNER/LEFT、无相关的
RIGHT/FULL、坏标记/版本/owner/自身与前向引用、复合右树、嵌套捕获、过滤关系和零列。
**未编译、未运行测试，无运行报告**；PG 实际 parser/Portal、完整降低、优化关闭、
PP/Worker 行为及更广 RHS 表达式域均未认证。

<a id="bound-lateral-series-proposal"></a>
<a id="bound-lateral-series"></a>
#### LateralJoin：单整数函数输入规范化（LP-BOUND-98，运行未验）

PG 标记 lateral 的单个 INTEGER/BIGINT generate_series 已沿现有 QueryScope
入口规范化为一列派生 SELECT ProjectSet。parse_clause 对显式 LATERAL 或当前层
交叉引用设置同一标记；两者复用现有 v24/v28 及标准 Generate/LateralJoin，不增
协议字段、版本、ABI 或 PP。固定参数显式 LATERAL 用既有 v24，实际行捕获选 v28；
非 lateral 的固定 FROM series 保原 Range 路径，不能据此开放其它 FROM 行参数。

先用固定 builtin OID 和既有受限参数 grammar 认证；ordinality 后继见 LP-BOUND-99，
非 ordinal 多函数后继见 LP-BOUND-101。未知类型、算术、aggregate/window/subquery
或嵌套 SRF 参数仍拒绝。成功后复制原
FuncExpr，以 IncrementVarSublevelsUp(...,1,0) 增加一层 Query，保原 varno/attno/
varnullingrels。子 Query 没有业务 FROM，hasTargetSRFs=true，保原输出列名/位置；
只清 functions/funcordinality 并切 RTE_SUBQUERY，原 RTE 序号、alias/eref、lateral、
权限与安全字段不移动/清空。重新建 scope 或缓存重绑遇到已规范化 RTE，不重复增层。

原函数 OID 在 lemo_pg_prepare_native_query 建 scope 前已保存并检查，后继依赖、
PlannedStmt 和 Portal 重绑继续使用这份原 ACL 身份；合成子 Query 也保存真实调用
身份，不以合成节点代替原权限权威。类型刷新走原 refresh_derived_var；父子
owner/字段实例、左前缀授权和祖先捕获走已有完整词法图，没有按名重绑或随机/数据缓存。
INNER/CROSS/LEFT 沿原节点构造，LEFT 空 RHS 的 NULL 扩展归标准 LateralJoin。

采用固定 PG REL_17_4 prepjointree.c::preprocess_function_rtes 的函数 RTE→
子 Query 表示及 rewriteManip.c 的增层合同，并核 parse_clause 与 rangefuncs.sql
的隐式/嵌套 lateral。差异是只包装固定整数 builtin，保安全字段，不运行 PG
常量求值、SQL SRF 内联或 Executor。LP 复用固定 Spark 4.0.1 LateralJoin/Generate
合同，行输入依赖与 NULL/零步长计算归固定 DuckDB 2.0.0 provider；不改本地计算。

断言源码将函数写法与显式派生 SELECT ProjectSet 的完整描述逐字比较，包含
显式/隐式、INTEGER/BIGINT、别名、LEFT/ON/NULL 控制、连续函数和祖先捕获，
另核固定 LATERAL 的 v24。补 generic/custom 两模式的多次 Bind/Describe（不 Execute）
保参数变化/NULL 与缓存幂等、原函数 EXECUTE ACL 撤销拒绝，以及 zip/
算术入口拒绝（ordinality 后继见 LP-BOUND-99）。现有 LP fixture 加强标准 LateralJoin/Generate、捕获、LEFT 可空性
及 After 残留拒绝断言；原有非 lateral FROM 执行断言保留。
按用户要求未编译、运行测试/SQL 或准备依赖，没有运行报告；真实入口/ACL/缓存、
完整类型/相关组合与执行仍未验，下游未资格仍明确拒绝，父目标不关闭。

<a id="generate-broadcast-01"></a>
**GENERATE-BROADCAST-01（Task，分布式规划，L2 专项分析，待分配，待核实并同步总览）**

本地 PG 用例 [cross_join_series_sources](../../scripts/pg_resident_read_cases.py) 要求固定参数
`CROSS JOIN LATERAL generate_series(1,3)` 与派生 SELECT 均返回六行。基线
`de340949`（报告 `20261228T064337Z-630e32a9`）和 PG 分析类型改动后
（`20261228T063909Z-908ee098`）均在第一条 SQL 收到 `0A000`，
[qualify_broadcast_parent](../../modules/query/spark_task/src/native_rdd_planning.cpp)
要求已去关联且带序号的完整构建侧。第二种写法未执行。已复现测试失败，规划选路与执行准入哪一侧违反合同仍有证据缺口。

下一步由分布式规划维护者对照两种写法的优化计划、广播侧及关闭广播后的计划，
确定合法执行路径和最小修改范围后转 L1。验收须独立检查两条 SQL 的六行结果及现有
LEFT 空输入补 NULL 行为。未修改广播准入，关联参数和新增生成器能力不在此项范围。

<a id="bound-lateral-ordinality-proposal"></a>
<a id="bound-lateral-ordinality"></a>
#### Generate/LateralJoin：函数 WITH ORDINALITY（LP-BOUND-99）

v29/composition 21 开放已有 IntegerSeries input 的 lateral+ordinality 组合，
复用 generator/ordinality/lateral/schema 字段，不追加字段。PG 保真实
RTE_FUNCTION/funcordinality 为该输入的权威，直接导出已有输入描述；不为第二列
捏造 SQL 函数或用 RowNumber 代替计数。非 ordinal 函数仍走 LP-BOUND-98 的派生
Query 规范化；非 lateral 的固定 FROM series 仍走 v22 Range 路径。

新域限单个 builtin INTEGER/BIGINT generate_series，参数只可引用当前合法左前缀，
复用既有纯 CASE/COALESCE、比较及无损 Cast 语法。祖先捕获后继见 [LP-BOUND-107](#bound-ordinal-ancestor)，多函数见 LP-BOUND-102；其余参数域仍保边界。validate_lateral_scopes 按实际 Join 树认证 occurrence/field 身份：
仅 INNER/LEFT 将局部左子树加入右侧域，自身、后方和 RIGHT/FULL 非法依赖拒绝。
保原函数 ACL、别名/列位置及缓存签名。

Builder 将实际左字段包成标准 OuterReference，既有 lateral_captures 递归收集
Generator 参数；RHS 使用标准 Generate + LateralJoin。内部 provider 的 ordinal
模式进入 schema/annotations、复制换子、semantic equality/hash，不保存计数状态。
生成字段为两个独立非 NULL BIGINT，INTEGER value 用真实 Cast 返回原类型；LEFT
由标准 LateralJoin 将两列置可空。编号属于函数输出，外层 Filter 保在其外侧。

原生 TABLE 桥仍用于元信息分析。标准 Catalyst 去相关将单整数序列参数改绑到实际域输入，GenerateExec 将域列随流式序列携带，DuckDB 据此逐输入重置序号。现有 Broadcast 完整构建端发布生成结果，标准 LEFT Join 负责 ON 条件和无匹配补 NULL。PG 断言覆盖相同参数的不同左行、降序原始序号及 NULL 参数。

源码依据：Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
`basicLogicalOperators.scala::Generate/LateralJoin` 的多列元素与 LEFT NULL 扩展；
PG 17.4 / REL_17_4 `parse_clause.c`、`rangefuncs.sql` 的原 RTE/编号列及过滤保编号；
DuckDB 2.0.0 固定归档 `physical_tableinout_function.cpp`、`plan_get.cpp`、
`bind_table_function.cpp`、`pushdown_get.cpp`、`ordinality_inout.test`。
已核 projected_input 分支每新输入行将 current_ordinality_idx 重置为 1，输出批后
累计；无 projected_input 分支不能据此承诺逐行重置。采用标准关系合同与原生绑定，
不移植计数内核；完整执行、大行数、错误及恢复行为未认证。

断言源码覆盖 v29 codec/旧版、ABI/值重绑签名、前缀/模式/类型拒绝及原祖先边界（后继见 LP-BOUND-107）、
INTEGER/BIGINT、INNER/LEFT NULL 性、provider 复制/身份、分析及 After 拒绝；
PG 描述用例包含显式/隐式、别名、过滤、降序、NULL/空/零步长控制及两种缓存模式
Bind/Describe。按用户要求未编译、运行测试/SQL 或准备依赖，无运行报告。
父 LP-BOUND-02/03 仍保多函数、完整参数域及降低/执行缺口。

<a id="bound-parallel-projectset-proposal"></a>
<a id="bound-parallel-projectset"></a>
#### Generate：同层并行整数 ProjectSet（LP-BOUND-100，运行未验）

PG 的同层同阶段 INTEGER/BIGINT target SRF 已沿 v30 描述接标准关系组合。
单项仍使用同一当前布局。不同调用按独立槽导出，长度 2、3 的序列
并行产生 3 行且短侧补 NULL，不用串行 Generate 的 6 行笛卡尔积代替。

已读 PG REL_17_4 nodeProjectSet.c::ExecProjectSRF 与 tsrf.sql 的同长/异长、空集、
嵌套/分阶段案例：同一次 ProjectSet 取仍有输出的最长侧，耗尽侧补 NULL，全部
耗尽才不输出。另读 planner.c::make_sort_input_target 与分组/窗口输入构造，
tlist.c::split_pathtarget_at_srfs 的按 SRF 深度分层及 sortgroupref 身份规则。
其中 GROUP/Window 与排序不总是同一步，不能把不同阶段的调用强行并行展开。
DuckDB 2.0.0 physical_unnest.cpp 亦以最长输入长度迭代并补 NULL；这里只取该关系
语义，不将 integer series 改为可能提前物化的 scalar LIST 或移植 Unnest 内核。

v30/composition 22：在现有单 ProjectSet 后追加可选的额外整数
generator 序列，保一个明确共享 phase；marker 复用现有整数槽扩成 1..N，
类型逐槽校验，ABI 同步追加 count/pointer，签名逐槽保身份/参数结构。仅额外
序列为空或非空均使用当前布局。PG 按真实调用与 sortgroupref
登记实例：仅结构相同且 sortgroupref 相同或一方未标注时复用槽；冲突的非零
sortgroupref 即使调用文本相同也保独立实例，不能仅按 SQL 文本去重。全组须属于同一已有阶段，PG 逐实例核对后才准入。

LP 复用 LP-BOUND-99 的两列整数 provider：每个调用用标准 Generate 产生 value
和内部 1-based BIGINT ordinal，在 RHS 按 ordinal 做标准 FullOuter Join，后续
分支以 COALESCE(已有序号, 新序号) 继续合并。由标准 Join 负责 NULL padding，
最后 Project 去掉内部序号并对各 INTEGER value 做真实 Cast；再沿标准
LateralSubquery/LateralJoin 接所属阶段的真实输入及捕获。长度 2/3 得到
(value1,value2) 的 (1,10),(2,11),(NULL,12)；全部空则 RHS 空，不制造默认行。
Spark 4.0.1 固定 Generate/Join::computeOutput/LateralJoin 提供对应字段及空值合同。
三路以上每轮都要保合并后的序号，不能继续只拿第一路序号匹配，否则第一路
耗尽后其它长侧会错误拆成多行。序号在每个函数输出内唯一，FullOuter 合并后
每个位置仍至多一行，键域为各路键域的并集；全部空时并集为空。此构造期
不推算实际行数或求值参数。这是一种标准关系组合，不新增 zip 节点、计数器、
PP、Task 或执行内核。

元信息桥按同一 ordinal/FullOuter 关系构造 native AST，并限 analysis-only；已读
DuckDB 2.0.0 flatten_dependent_join.cpp::PushDownFullOuterJoin 的双侧域传递和
coalesce 域输出，及 plan_joinref.cpp 的 lateral 入口。该桥尚未运行验证，
源码阅读不证明 native metadata 绑定或逐输入重置已运行通过。After 对残留
Generate/LateralJoin 继续拒绝，保零步长、NULL、空输入及参数错误的未执行边界。

本单元范围限 INTEGER/BIGINT、已准入纯参数及同层同阶段 target SRF；嵌套与
跨阶段整数 target 后继见 LP-BOUND-103，其它函数/类型继续拒绝；非 ordinal 整数 ROWS FROM 后继见
LP-BOUND-101。生成参数、
词法捕获和隐藏携带列均扫描全部槽；每个槽保阶段输入、真实转换和独立输出身份。
旧单项路径仍用原 Generate，多个槽才进入本组合；不把本单元计为新关系算子。

已补 codec/ABI/签名、分析/LP 及 PG 描述断言源码，含三路、异长/NULL/空/零步长
控制、重复引用与冲突 sortgroupref、逐槽类型/NULL 性、四阶段、排序/切片、
旧版/坏槽/非法参数/混合阶段拒绝及 generic/custom Bind/Describe（不 Execute）。
DuckDB scalar LIST/unnest 仅作断言源码中的独立并行结果 oracle，不进入生产 LP；
测试也区分该 oracle 与未执行的标准 LP。核对相同 Generate/Lateral 合同时，修正
既有 LP98/99 断言只沿普通 plan children 扫描、遗漏 RHS 子查询树的静态测试问题。
按用户要求未编译、运行测试/SQL 或准备依赖，无运行报告。LP-BOUND-02 的嵌套/
多阶段、公开组合 ordinal、其它函数域和完整降低/执行仍未完成，父目标不关闭。

<a id="bound-rows-from-series"></a>
#### Generate/LateralJoin：整数 ROWS FROM 输入（LP-BOUND-101，运行未验）

PG 已绑定的非 ordinality ROWS FROM 中，2..32 个 INTEGER/BIGINT generate_series
现在规范化为一个派生 SELECT ProjectSet，保原函数顺序与输出列位置。显式/
隐式 LATERAL 都沿原 RTE 标记，固定非 lateral 多函数也沿此路径；原单函数固定
FROM Range 路径及单函数 WITH ORDINALITY 的 v22/v29 接线保留。

每项用固定 builtin OID、单输出列及原有纯参数 grammar 校验，然后复制 FuncExpr，
以 IncrementVarSublevelsUp(...,1,0) 增加恰好一层 Query；保 varno/attno/
varnullingrels、函数和 Cast 身份。合成 Query 没有业务 FROM、聚合、窗口或排序，
全部 target 同处一个既有 ProjectSet 阶段。原 RTE index、alias/eref、lateral、
权限与安全字段保持，只在全项校验成功后切为 RTE_SUBQUERY 并清 functions。
重复 scope/Portal 重绑遇到已转换 RTE 不再增层。

复用既有 v30 额外 generator/槽位、标准 Generate + ordinal FullOuter/Coalesce
和 LateralJoin，不追加协议/ABI/LP 类或 PP。相同且可复用的调用仍按现有实例规则
合并，公开列位置与别名分别保留，使用单项描述。
父层 LEFT 及 ON 语义仍归标准 Join/LateralJoin，短侧补 NULL 归并行 ProjectSet；
全部函数为空时不生成 RHS 行。当前前缀及已有祖先捕获沿完整 query 图校验。
多函数 WITH ORDINALITY 的后继见 LP-BOUND-102，不由此非 ordinal 规范化路径
丢弃其标记；未知函数、列定义及原不支持的参数仍拒绝。

原函数权限在规范化前采集并检查；合成 Query 保原调用 OID，缓存依赖与 Portal
重查沿已有原权限列表，不用合成节点覆盖原权威。源码依据为固定 PG REL_17_4
parse_clause.c 的 lateral 标记、nodeFunctionscan.c::FunctionNext 的按位置耗尽/
NULL padding/全空与原 ordinal、rangefuncs.sql 的多函数/相关及 LEFT 案例，以及
prepjointree.c 的函数 RTE→子查询表示。这里将固定纯整数函数适配到已有 ProjectSet，
不声称 PG inliner 本身会内联多项 C builtin，也不迁入其 tuplestore、倒扫、rescan
或 Executor。DuckDB 2.0.0 的并行/相关域事实与 Spark 4.0.1 标准节点依据沿
LP-BOUND-100；其 native AST 仍限分析，未资格执行明确拒绝。

PG 断言源码逐字比较 ROWS FROM 与显式派生 ProjectSet 的完整描述，包含固定/
显式与隐式 LATERAL、混合 INTEGER/BIGINT、三路、重复项、NULL/空/零步长、
LEFT/ON、祖先捕获及别名；另含 generic/custom 多次 Bind/Describe（不 Execute）、
分别撤销两种整数 builtin EXECUTE 后的权限拒绝、多项 ordinality/未知函数/
算术/超额输入拒绝。按用户限制未编译、运行测试/SQL 或准备依赖，无运行报告。
公开组合 ordinal 后继见 LP-BOUND-102；完整参数/函数域、嵌套/多阶段 SRF
和执行仍未完成，父目标保留。

<a id="bound-rows-from-ordinality-proposal"></a>
<a id="bound-rows-from-ordinality"></a>
#### Generate/LateralJoin：多函数统一 ordinality（LP-BOUND-102，运行未验）

多函数 ROWS FROM WITH ORDINALITY 已沿 v31/composition 23 接标准并行生成组合。
每个 input 的既有 sample 字段后追加 input_additional_generators 数量与有序的
既有 generator 描述，C ABI input 同步追加 count/pointer。不增加 ProjectSet
字段或生成槽 marker。数组只允许 IntegerSeries + 主 generator.ordinality=true，
总函数数 2..32，额外项 ordinality=false；主项标记描述整个输入的公开统一序号。
数组始终编码，非 ordinal 派生路径保留。

PG 保原 RTE_FUNCTION/functions/funcordinality、位置、别名及权限身份，直接导出
每个函数的真实类型和三参描述，末列为统一 BIGINT ordinal。函数继续限固定
builtin INTEGER/BIGINT，显式/隐式 LATERAL 的参数只可取当前合法左前缀及既有
纯控制；祖先捕获后继见 [LP-BOUND-107](#bound-ordinal-ancestor)，其它函数/参数仍有边界。固定非 lateral 多函数也可描述，但不能
捕获行。单函数固定 Range、单函数 v29、非 ordinal v30/LP-BOUND-101 路径保留。

LP 已抽取并复用 LP-BOUND-100 的标准并行生成组合，每路 Generate 的内部序号
经 FullOuter/Coalesce 合成一个真实位置；追加公开 Alias 输出该位置，不再丢弃。
每路 value 保自己的 INTEGER/BIGINT 与短侧 NULL，LEFT 由外层标准节点扩展所有
右字段。各路序号均为唯一的 1..长度，因此统一位置为 1..最长长度；全部为空时
没有 RHS 行，不制造 ordinal=0 或额外默认行。公开过滤仍在编号之后，保原编号。
统一位置的实际值非 NULL；LP 合并表达式沿标准 FullOuter/Coalesce 的保守 nullable
注释，不通过重标 Attribute 或未经证明的 KnownNotNull 假造更强字段事实。

现已实际核读 PG REL_17_4 nodeFunctionscan.c::FunctionNext 的最长侧/全空、
最后一列 ordinal 及非 NULL 标记，rangefuncs.sql 的多函数 ordinality、LEFT、
过滤保编号和相关案例；Spark 4.0.1 固定 Generate/Join/LateralJoin 字段合同与
DuckDB 2.0.0 的逐输入 ordinal 和 FullOuter 相关域依据沿 LP-BOUND-99/100。
不迁入 PG tuplestore/倒扫/重扫状态，也不实现新的计数器、PP 或执行阶段。

codec/ABI/逐项签名、全部参数的前缀与类型校验、PG 原 RTE、共享标准 LP 和
native 元信息桥均已写入。新原生 AST 路仅供分析，固定非 lateral 多项也不放开
未资格执行；After 继续拒绝残留 Generate/LateralJoin。无新计数内核或 PP。

断言源码覆盖三路、两类型、原字段位置和别名、固定/相关、LEFT、过滤位于
编号外侧、数组/模式/Schema/旧版/自身/未来/RIGHT/FULL 非法依赖拒绝，及 ABI
值重绑/逐项类型签名。PG 描述用例保原 RTE、末列 ordinal、NULL/空/零步长控制、
重复项、后续项参数的左前缀、祖先边界（后继见 LP-BOUND-107）、generic/custom Bind/Describe（不 Execute）
与逐函数 ACL 拒绝。结构断言核真实合并 Alias，无 Window/RowNumber 和假 non-NULL
标记；这些均不能证明实际输出序号已运行验证。按用户要求未编译、运行测试/SQL
或准备依赖，无运行报告。完整参数/函数域、嵌套/多阶段和执行仍未完成，父目标保留。

<a id="bound-generator-scalar-arguments"></a>
#### Generate 参数复用普通标量域（LP-BOUND-105，源码已接，运行未验）

生成器不再维护另一份函数名、内部类型和仅无损 Cast 的白名单。PG 参数遍历只检查
额外的固定/行模式、函数来源及纯度：Const/外参和现有普通标量形状可继续导出，
非固定参数可引用真实 Var；catalog 之外或 VOLATILE 的未内联调用、set-returning
函数、Aggref/WindowFunc/GroupingFunc/SubLink/SubPlan 仍拒绝。安全 immutable SQL
函数只沿原内联和原权限身份合同，不增加函数执行入口。target 嵌套 SRF 仍先按
LP-BOUND-103 分层，每层实际导出参数只读更早层；FROM 嵌套 SRF 不由此放行。

实际名称、参数数量、类型/重载及转换继续由 owned_expr、native_scalar_contract
和现有标量 Binder/Compiler 决定，不以 PG 的 pure 标记直接执行任意 builtin。
ArrayExpr 仅能沿既有平面 IN-list 导出；不是新增数组参数/公共 LIST 类型。已有
除法门禁保留；未登记函数、类型及标量组合仍可由原入口明确拒绝。根 start/end/step
仍匹配 INTEGER/BIGINT 的描述和实际生成器资格，内部可以使用已有文本、数值等
标量类型。ABI/codec 无新增字段、版本或旁路；参数树保 64 层和 100000 项预算。

owned 侧复用公共标量合同，保普通形状校验和实际绑定类型；metadata 的观察及
未定型 NUMERIC 标记仍受原 analysis-only 校验，不成为执行函数。原固定输入不可
引用行，ordinal LATERAL 不可捕获祖先或越过真实左前缀，target 参数保本阶段及
更早层可见字段；即使包在 abs/CASE/Cast 内也递归核验。aggregate/window/subquery
标记不能借普通 Scalar 混入参数。

LP 继续用标准表达式与 Generate/Range：abs/mod、length/ascii、组合文本表达式、
CASE 及显式数值 Cast 复用已有 provider 和类型边界。比如长度别名保原已建立的
INTEGER 结果边界，普通数值 Cast 保真实 native 转换及错误，不能把参数提前在 C++
解释。固定控制仍走原生 fold/evaluate；行控制留在真实输入域。未新增求值阶段、
本地内核、状态权威或 PP，残留 Generate/LateralJoin 的后读门禁保持。

固定上游依据：PG REL_17_4 nodeFuncs.c 的 expression_tree_walker（CASE 的可空 arg）
及 List/CoerceViaIO 结构递归；
execSRF.c::ExecEvalFuncArgs/setArgsValid（逐输入参数值及续行复用）；DuckDB 2.0.0
expression_executor.cpp::EvaluateScalar/TryEvaluateScalar 与 execute_function.cpp 的
实际函数/孩子求值。TryEvaluateScalar 的失败不是成功值或安全基数证明，内部异常
仍透传。Spark 4.0.1 固定 29434ea766b0fc3c3bf6eaadb43a8f931133649e Generate 保
原表达式孩子和实际输入/生成输出合同。此处复用既有普通标量实现，不声称重新迁移
所有 scalar 家族；NULL/错误及复杂求值组合仍缺实际运行证据。

新增 codec/ABI/cache、八类参数/四阶段 LP 与元数据、固定 abs/NULL、前层 nullable
槽、未来/越界/未知/子查询标记拒绝的断言源码。PG 描述含单/并行/ordinal/嵌套与
CASE/COALESCE/GREATEST/LEAST/动态 IN-list、数值及文本 I/O 转换、generic/custom Bind/Describe，并保对聚合、窗口、子查询、
易变调用和除法的拒绝。依用户要求未编译、准备依赖、执行任何测试或 SQL；只做
源码及独立静态审查。完整函数/类型/表达式组合与执行继续归 LP-BOUND-02/03/07/10。

<a id="bound-generator-integer-arithmetic"></a>
#### Generate 参数的整数加减乘（LP-BOUND-104，源码已接，运行未验）

PG 参数 grammar 及 owned 校验准入二元整数 `+`、`-`、`*`。PG 必须是 catalog
内 strict 运算函数，结果和两侧均为 SMALLINT/INTEGER/BIGINT；根 start/end/step
仍与 INTEGER/BIGINT 序列类型匹配，已有无损 Cast 和控制条件规则保留。固定 FROM、
行 target、单/并行 LATERAL ordinal 输入、ROWS FROM 及前层 target SRF 值共用该
校验链，不新增描述字段、版本、内核或 PP。除法、一般函数、非整数算术及 PG 一元
运算参数不由此放行；原词法 owner、阶段、左前缀和更早完整层限制继续递归检查。

计算复用现有标准 Add/Subtract/Multiply 与 DuckDB 绑定定义。INTEGER 运算先在
实际 INTEGER 域求值，后置 BIGINT provider 转换，不能先扩宽两个操作数来掩盖
中间溢出；BIGINT 同样保原生检查。NULL 保原运算传播。冻结 FROM 控制仍由原生
常量求值后构造既有 Range；行参数及前层槽保持真实 TABLE/Generate 输入，
不给未消费的行提前求值，也不在 C++ 解释表达式。元数据桥既有 TryEvaluateScalar
失败不能成为安全基数证明；零步长、空输入与错误求值仍沿原入口，不增加执行资格。

上游依据为 PG REL_17_4 `int.c::int4pl/int4mi/int4mul` 与 int4 回归的 INT_MIN
溢出案例；Spark 4.0.1 固定 29434ea766b0fc3c3bf6eaadb43a8f931133649e 的
Generate 字段/子计划合同；DuckDB 2.0.0 `function/scalar/operator/arithmetic.cpp`
及 add/subtract/multiply.hpp 的 checked 运算与同型返回定义，
`test_arithmetic_aliases.test`、`test_type_resolution.test` 的 NULL/混合整型用例。
采用成熟原生机制，PG 仅界定解析来源，实际计算语义归 DuckDB；没有逐函数 C++ 替代。

断言源码覆盖两种根类型/三运算/四阶段、原运算在转换下方、固定控制基数 5/1/6、
NULL 与 INTEGER 溢出、更早层 padding 字段、非法 Boolean/arity/越界引用、ABI
缓存运算符变化、PG 函数与派生形状等价、ordinal/并行输入和 generic/custom
Bind/Describe。依用户要求未编译、准备依赖、运行任何测试或 SQL；本项仅源码及
静态审查，不是运行验收。一般函数/完整参数域和执行继续归 LP-BOUND-02/03/07/10。

<a id="bound-projectset-layers-proposal"></a>
#### Generate：嵌套和跨阶段整数 target SRF（LP-BOUND-103，源码已写入，未运行）

block 保首 project_set，追加有序 additional_project_sets；每层仍用四个 phase、主
生成器及同层 additional_generators。C ABI 同步追加 count/pointer，当前 wire 始终
写该数组长度，无版本选择或旧布局解释。阶段非递减，最多 32 层、合计 32 个函数。
既有 marker 槽按层及层内顺序展开，参数只能引用更早完整层、合法行/祖先捕获和
原 INTEGER/BIGINT 纯条件/无损转换 grammar。自引用、同层互引、未来槽、跨 owner、
阶段顺序、类型和预算错误拒绝；后继整数参数加减乘见 LP-BOUND-104，普通标量参数见 LP-BOUND-105。

PG REL_17_4 的 tlist.c::split_pathtarget_at_srfs / split_pathtarget_walker /
add_sp_item_to_pathtarget 是分层及 sortgroupref 身份依据；同时核读 planner.c
的分组/窗口/排序目标构造。适配保输入表达式的可用身份：GROUP/窗口键已输出时
停止递归，Var/Aggref/GroupingFunc/WindowFunc/PlaceHolderVar 保既有处理；其余
整数 SRF 递归按子 SRF 最大深度加一分层。相同调用只在兼容 sortgroupref 和可见
阶段复用；GROUP 之前只生成过、却不是 GROUP 输出的同文本调用，后续需独立实例。
排序/去重引用 SRF 时同步其它调用，未引用的纯目标可置于排序之后。这里采用限定
语义分层，不移入 PG 的 PlannerInfo、成本模型、PP 或 Executor，也不改 ACL 身份。
FROM 函数参数的嵌套 SRF 仍拒绝，新增范围只属于 target。

每层复用标准 Generate；同层多个调用复用真实 ordinal 的 FullOuter/Coalesce/
LateralJoin，短侧补 NULL，全空不增加默认行。后层从前层实际字段绑定，不重算前层
函数；经过 Aggregate 后只可读真实存活的 GROUP 输出。AfterOrder 先统一物化隐藏
ORDER/子查询键并完成 seed 代表行选择，再逐层展开，最终 LIMIT/OFFSET 留在展开域
之后；早期阶段已生成的排序键保原真实身份。Spark 固定
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的 basicLogicalOperators.scala::Generate、
Join、LateralJoin 提供节点合同；未新增 LP 节点、计数内核、Task/Stage 或 PP。

原生元数据桥按相同层序构造 TABLE 输入并携带已产生槽。全部多层新路限分析，
即使每层只有一项也拒绝未资格执行；后读门仍拒绝残留 Generate/LateralJoin。
DuckDB 2.0.0 继续拥有局部生成/类型绑定；没有 C++ 行计算或 eager LIST。

独立语义依据含 PG regress/expected/tsrf.out：
`generate_series(1,generate_series(1,3))` 输出 1,1,2,1,2,3；与独立 2..4 同列时，
内层与独立调用先 zip，外层按每个输入再次展开，共 6 行，独立值依次为 2,3,3,4,4,4。
不能把全部调用放入单个 zip 或变成同层笛卡尔积。nodeProjectSet.c 的逐输入需求、
耗尽补 NULL 和全空跳过规则沿现有 provider/标准组合保留。

新增 codec/ABI/cache、两类型/同层并行+嵌套、跨 GROUP 实际字段、顺序/槽/预算拒绝、
分析类型与执行拒绝断言源码；PG 描述覆盖分组前后实例、窗口、ORDER/DISTINCT ON/
LIMIT、NULL/零步长、generic/custom Bind/Describe。依用户限制未编译、准备依赖或
运行任何测试/SQL。源码接线与静态审查不证明结果、错误时机或执行资格已验收；通用
函数/完整参数域与 PP 执行仍留 LP-BOUND-03/07/10。

<a id="bound-scalar-subquery-types"></a>
#### ScalarSubquery / OuterReference 的实际 native 输出类型（源码已写入，未运行）

`Builder::scalar` 将已验证的 scalar subquery 与 outer-reference marker 作为真实绑定引用，
与已有 Column/aggregate/quantified RHS slot 一样，不再要求实际类型等于 PG 临时声明。
标准 ScalarSubquery 仍从 child 第一列取得类型/注释且 nullable=true；标准 OuterReference
仍取得实际词法 owner 的属性、ExprId、类型和注释。尤其是 integer SUM 的内部 HUGEINT，
可以穿过标量子查询、派生输入和多层外部引用进入其真实消费者，不提前 Cast 到 PG NUMERIC。

DTO 的 marker 声明、子查询单列宽度、词法 parent/depth 和 owner input 签名检查均保留；
adapter 仍只按真实 visible 字段身份捕获外部引用。Exists/IN 的 BOOLEAN 合同不改变，
明确 Cast 留在用户指定的消费者。最终公开结果仍仅沿已有 HUGEINT→DECIMAL(38,0) 桥；
一般 DECIMAL 精度/scale 差异不能借 marker 自动舍入，不兼容公开类型仍拒绝。
本项不改变标量 0/1/>1 行的执行合同，不新增子查询降低、PP 或参数描述；残留相关表达式
在 Optimizer After 仍按原门禁拒绝。

实际核读 Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`** 的
`expressions/subquery.scala::ScalarSubquery` 与 `namedExpressions.scala::OuterReference`，
以及 `SubquerySuite` 的标量零行/算术及相关 SUM 案例；本地永久类已保留这些访问器合同，
此次修正的是 adapter 的后置声明比较。DuckDB **v2.0.0** 固定归档
`bind_subquery_expression.cpp` 同样以 bound child 类型作为 scalar return_type，
按实际 correlated-column 信息保词法关联；`test_scalar_subquery.test` 和
`test_correlated_subquery.test` 的 NULL、嵌套和聚合相关案例作为语义边界依据。

新增源码断言含直接 scalar SUM、算术消费、显式转换、零行/空聚合形状、Exists 对照、
DECIMAL scale 的拒绝与显式转换、两层 OuterReference 的实际类型/身份，以及伪造声明、
错误作用域、单列宽度和后续合法绑定。**未编译、未运行测试，无运行报告**；断言仅验证
LP/绑定结构，没有执行 scalar 子查询或证明相关 PP/Worker 结果。

<a id="bound-in-subquery-types"></a>
### IN/NOT IN 与直接 ANY/ALL 的原生比较类型

PG [子查询入口](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)
按固定 DuckDB 2.0.0 `bind_subquery_expression.cpp` 的顺序确定每一对操作数的比较类型。
左侧字面量经[局部 Binder](../../modules/query/native_planning/src/catalyst_binding/local_scalar_binding.cpp)
用 `ConstantExpression::FromValue` 恢复声明所需的转换，再由 `GetExpressionReturnType` 区分
字面量与已定型的值。显式 CAST、计算结果和列保留实际类型。右侧始终使用已绑定的子查询输出类型，
即使该列只投影一个常量。比如 `7 IN (SELECT 8::SMALLINT)` 在 SMALLINT 域比较，
`40000` 和 `(3+4)` 与同一列则用 INTEGER。非 PG 入口保留按类型绑定的路径。

[无相关有序量词](#bound-ordered-quantifier)用此类型对齐左值和极值。
[投影行谓词的直接量词](#bound-mixed-total-quantifier)另需证明移动求值位置的安全性。
普通比较、列表 IN 和集合操作各自的类型合并规则不能代替子查询绑定。

PG 的 =ANY 与 <>ALL 保留标准 InSubquery/ListQuery 和 Not 包装，RHS 用标准 Project/Alias
对齐列，LHS Cast 留在外层字段域；不把外层字段放进 RHS Project。对每个已对应位置，
由 DuckDB `TryGetMaxLogicalType` 推导实际公共类型并合并注释，再用原生 Cast binder 转换。
不兼容类型明确拒绝。

quantified RHS 描述槽与普通已绑定字段一样，继承真实子计划输出的类型；PG 描述仍由
DTO 校验宽度、类型声明及槽位置。SUM 的内部 HUGEINT 可在任一侧参与比较，不先改成公开
DECIMAL(38,0)；明确写入描述的 Cast 仍保留，不因 native 对齐删除用户转换。
公共输出桥仍留最终结果边界。本项不扩任意 ANY/ALL 运算符、行量化模型或 PP。

类型算法由 engine 的 `find_native_subquery_comparison_type` 统一提供，现有
InTypeCoercion.wider_two 仍保留 literal-aware probe、Normalize 和资格范围，复用同一原生 pair 服务。
原生 API 返回 false 仅表示无共同类型；不完整输入和事务/引擎错误传播，不当作优化不适用。

实际核读固定 Spark 4.0.1 `TypeCoercionHelper.scala::InTypeCoercion` 的逐列 Cast/Project，
本地对应 helper/真实 InSubquery/ListQuery 字段与复制校验；固定 DuckDB 2.0.0
`bind_subquery_expression.cpp` 的标准 ANY 逐列 TryGetMaxLogicalType，及
`subquery_row_in_any.test`、`test_multi_column_mark_join_nulls.test` 的混合类型、NULL、空集/row 语义。
沿标准节点适配类型，不新增关系节点、协议、求值器或另一条执行链。

`duckdb_subquery_comparison_coercion` 已补整数/decimal/日期/浮点、typed NULL、空集与 NOT IN，
逐列 tuple 类型/槽拒绝、左右 SUM 原生 HUGEINT、类型拒绝后恢复的断言源码。
标量对照把实际构造的 Cast 放回已知常量夹具，以原生 In 求值对独立 DuckDB SQL；
这不经过 PP、不执行原始 InSubquery LP，不能当作子查询执行验收。
`type_pg_quantified_binding` 直接对照 DuckDB 的 `BoundSubqueryExpression::GetChildTargets`，
覆盖整数范围、计算和显式转换、文本、DECIMAL、拒绝后恢复以及三种 LP 形态。
PG 端到端用例 `literal_quantified_targets` 对照含重复、NULL 和空集的相关查询结果。
完整 PG 组合、易变计算和全部字面量类型仍归 LP-BOUND-01/07/10。

### 集合操作的 LP 类型对齐

标准合同为固定 Spark 4.0.1 的 SetOperation、Union、Intersect、Except：按位置/等宽同类型，
两侧身份独立，ALL 由真实节点保留，UNION DISTINCT 使用 Distinct(Union)。
Union 合并 NULL 性，Intersect 取两侧 nullable 的交集，Except 继承左侧；不在 adapter 复写这些节点合同。
全部六种 kind 的每个位置都按实际两侧的 DuckDB 类型求共同类型并合并类型注释，
再由原生 Cast binder 对齐分支；PG 声明的输出类型不决定集合的内部计算和比较域。
既有 native HUGEINT 与公开 DECIMAL(38,0) 返回桥继续核对，非法配对拒绝，公开导出转换留在最终边界；
普通公开类型不兼容时明确拒绝，不为迎合 PG 声明在集合内部加入可能改变去重语义的 Cast。
不以 HASH/排序/PP 资格阻止 LP，公共类型自身为 DECIMAL 时的必要分支转换仍保留。

实读固定 Spark `basicLogicalOperators.scala` 与 `TypeCoercionSuite.scala` 的
WidenSetOperationTypes（Union/Except/Intersect、decimal 与输出引用）断言；
实读 DuckDB 2.0.0 `bind_setop_node.cpp` 的逐位置 ForceMaxLogicalType，复用本地
`find_native_set_operation_type` 与 `widen_set_operation_test.cpp` 的类型服务/反例断言。
类型算法保已有 DuckDB 适配，不移植 JVM 类型规则，不新增协议或执行实现。
`duckdb_set_common_types` 新增普通 INTEGER/BIGINT、DECIMAL 精度/scale、DATE/TIMESTAMP、FLOAT/DOUBLE、
typed NULL 的六种 kind 结构断言，对照实际 DuckDB SQL 的输出类型；另检查 DOUBLE 精确整数边界（2^53）附近的 BIGINT 普通列
不会被 PG 的 DOUBLE 声明提前转换，以及公开类型拒绝后仍能构造派生集合。仅写入测试源码，未编译、未运行。
共享 native 返回桥夹具的 DOUBLE profile 现在显式保留分支 Cast，不再用 PG 输出声明隐式改变内部类型。
Cast 的 NULL 性仍沿用现有保守 true，不把节点的 NULL 性合并合同宣称为转换前精确非 NULL 证明。
`set_native_return_bridge` 补齐五种 kind 的混合 BIGINT、typed NULL、真实 DECIMAL、
不对称 NULL性、嵌套/派生、ALL/Distinct、导出位置和坏配对断言源码；未编译、未运行。

<a id="bound-pg-lp-coverage"></a>
### 已绑定 PG 查询到标准 LP：两层对账

本节先以固定 Spark LP 建立节点合同，再核对 PG adapter，不以已经遇到的 SQL 场景
定义 LP。目标仅到算子定义、语义字段、输出/作用域及等价接线；PP、物理策略、Task
和运行能力不构成 LP 准入条件。用户要求不编译、不运行测试；本节证据为源码静态核对。

核对对象为 `2ec82d2d23821c993c5c9bed68c2fc455f73e0db` 上的当前工作区差异。
下文“本轮”默认表示未交付的本地代码，不表示远端 main 或部署已具备；
明确标为已交付的独立子项除外。完成一个可独立
交付的算子单元后，按用户授权单独提交并推送 main；发布前再核对远端新增内容。
现有各项是源码接入状态，不是运行通过清单，也不代表所有表达式/组合已经等价。

**固定标准与证据入口。** Spark **4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`**：
[基本 LP 节点](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala)、
[CTE 节点](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/cteOperators.scala)、
[LocalRelation](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/LocalRelation.scala)、
[DataSourceV2Relation](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/execution/datasources/v2/DataSourceV2Relation.scala)。
本次实际读取上述文件和 analysis/unresolved.scala 的 ResolvedInlineTable，并核对 LogicalPlan、hints、object、pythonLogicalOperators、
v2Commands 的范围分类；查询了固定 commit 的 logical 包文件目录。下表不声称审计了
Spark 全部命令、对象 API、Python 或 streaming 实现。源码字段对照与整个 Analyzer/
规则组合的等价证明分开，后者尚未完成。basicLogicalOperators 的 39 个及 cteOperators
的 6 个 case-class 声明已在下表或不适用表中具名分类；名称覆盖检查只证明清单不漏名，
不替代逐项语义核对。

<a id="spark-lp-node-map"></a>
#### 第一层：Spark LP → 我们的节点合同

状态：**已承接**表示指定字段、输出和核心结构约束有源码对应；**部分**表示存在节点
但合同/表达式边界有明确差异；**不适用**仅指本次“PG 已绑定批处理关系查询”入口无需
产生该节点，不表示可删除 Spark 节点。字段不存在、接线不存在、尚未核实分别标明。

本地基本节点见 [basic_logical_operators.hpp](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/basic_logical_operators.hpp)
及 [基础实现](../../modules/query/catalyst/src/plans/logical/basic_logical_operators.cpp)；
集合、Join、Window、Generate 的输出/约束分别核对
[set_operations.cpp](../../modules/query/catalyst/src/plans/logical/set_operations.cpp)、
[join.cpp](../../modules/query/catalyst/src/plans/logical/join.cpp)、
[window.cpp](../../modules/query/catalyst/src/plans/logical/window.cpp)、
[generate.cpp](../../modules/query/catalyst/src/plans/logical/generate.cpp)，Union 另核
[union.cpp](../../modules/query/catalyst/src/plans/logical/union.cpp)，LateralJoin 另核
[observation_lateral.cpp](../../modules/query/catalyst/src/plans/logical/observation_lateral.cpp)。
表中“接线”只说明 adapter 使用情况，不能替代下一层的 PG 等价核对。

| Spark 节点 | 本地节点及字段、输出、约束核对 | 定义 / 接线状态 |
|---|---|---|
| Project | projectList/child；按 NamedExpression 顺序输出；保 Alias/ExprId；resolved 不容纳未提取的 aggregate/generator/window | 已承接；targetList 接线存在 |
| Filter | condition/child；BOOLEAN 条件，输出为 child；谓词约束归 Filter | 已承接；WHERE/HAVING 分别放置 |
| SubqueryAlias | identifier/child；更新 qualifier，保输出 ExprId 与顺序 | 已承接；各 FROM occurrence 独立 |
| Join | left/right/type/condition/hint；普通 Join 拼接输出，outer 侧置 nullable；semi/anti 输出左侧；duplicateResolved 校验身份不交叉 | 已承接；PG DTO 只导出 Inner/Left/Right/Full，Cross 用 Inner+TRUE |
| LateralJoin | left、LateralSubquery、type、condition；Inner/Left/Cross；Left 右侧 nullable，独立输出身份 | v24 派生/复合/嵌套 RHS 已接 LP-BOUND-27，内部相关 VALUES 见 LP-BOUND-31；普通 lateral VALUES SQL 复用该派生路径；单整数函数规范化见 LP-BOUND-98，ordinality 见 LP-BOUND-99，ordinal 祖先捕获见 LP-BOUND-107、非 ordinal 整数 ROWS FROM 见 LP-BOUND-101，其余函数输入仍拒绝，运行未验 |
| Union | children/byName/allowMissingCol；对应列对齐并合并 NULL 性，位置语义与按名语义分开 | 已承接；PG 只接按位置 Union，ALL 不去重 |
| Intersect | left/right/isAll；等宽同类型且身份独立；左字段身份，NULL 性为左右 AND | 已承接；ALL/DISTINCT 均有接线 |
| Except | left/right/isAll；等宽同类型且身份独立；输出与约束归左侧 | 已承接；ALL/DISTINCT 均有接线 |
| Distinct | child；输出不变，去重整个输出元组 | 已承接；普通 DISTINCT 与 UNION DISTINCT 组合使用 |
| Aggregate | groupingExpressions/aggregateExpressions/hint；输出为具名结果；组内表达式作用域与 BOOLEAN FILTER 分离；空 group 的 maxRows 为 1 | 已承接结构；函数/类型承接仍是有限集合 |
| Expand | projections/output/child；输出显式给定，生成字段和 references 独立，不继承不成立的 child 约束 | 已承接；grouping analytics 降低产生，不由 PG 伪造展开行 |
| Window | windowExpressions/partitionSpec/orderSpec/hint；输出 child + 具名窗口结果，producedAttributes 只含新窗口字段 | 输入/键 LP-BOUND-17、函数 LP-BOUND-18、静态 ROWS LP-BOUND-21、冻结数值 RANGE LP-BOUND-22、固定 GROUPS LP-BOUND-55、原生 total 常量控制 LP-BOUND-89/90 已接线；完整函数/特殊帧仍待接 |
| Generate | generator/unrequiredChildIndex/outer/qualifier/generatorOutput/child；required child + generated，outer 时生成列 nullable，校验元素宽度 | 标准关系节点已承接，内部整数 provider/分析准入见 LP-BOUND-92，单 ProjectSet 四阶段见 LP-BOUND-93、v28 行参数见 LP-BOUND-97、函数 lateral ordinality 见 LP-BOUND-99、并行 target 见 LP-BOUND-100、嵌套与跨阶段整数 target 见 LP-BOUND-103；冻结 FROM 整数 series 使用 Range 组合（LP-BOUND-25）；多生成器归 LP-BOUND-02 |
| Sort | order/global/hint/child；输出不变；保方向、NULL 顺序、outputOrdering | 已承接；PG 终端 global Sort 接线 |
| GlobalLimit | limitExpr/child；输出不变、全局上界 | v25 一般计数表达式已接 LP-BOUND-94，使用原生 BIGINT profile；默认 Spark profile 仍 int4，动态 WITH TIES 及未资格下游继续拒绝，运行未验 |
| LocalLimit | limitExpr/child；输出不变、分区内上界 | v25 与 GlobalLimit 共用同一计数表达式，组成标准 Limit；资格与拒绝边界同上，运行未验 |
| Offset | offsetExpr/child；输出不变；计数表达式独立 | v25 DTO 已保一般 offset 表达式，独立于输入行绑定并按原生 BIGINT 域构造标准 Offset，先 Offset 后 Limit；见 LP-BOUND-94，运行未验 |
| Range | start/end/step/numSlices/output；BIGINT 身份列、终点排除、step 非零 | 已承接；合格冻结 INTEGER/BIGINT FROM 序列用 Range/Project/Union 适配 inclusive 终点及 ordinality，见 LP-BOUND-25；不是任意动态 generator；节点直方图元数据见 LP-BOUND-83 |
| Sample | lower/upper/withReplacement/seed/child；输出不变，fraction 容差校验；replacement 时不继承 child 行上界 | v27 mapped BERNOULLI 已接标准 Sample，见 LP-BOUND-96；SYSTEM/自定义方法及未资格下游明确拒绝，运行未验 |
| OneRowRelation | 无字段输入、逻辑一行，支持无 FROM 的 Project/Aggregate | 已承接；无 FROM 接线存在 |
| LocalRelation | 显式 output、不可变 native data；newInstance 分配新身份，数据宽度/类型校验 | 已承接；常量 VALUES 可物化，非可物化值不应被拒绝 |
| ResolvedInlineTable（analysis/unresolved.scala） | rows/output；标准普通单元 foldable，保持显式输出列，不要求已执行物化 | 已接常量 VALUES 未物化路径；非恒定行使用标准 Project/Union 组合 |
| DataSourceV2Relation | table/output/catalog/identifier/options；表输出身份与 occurrence 分离 | 已承接所用表接缝；metadata 输出见 LP-BOUND-81、普通 Column JSON/default 见 LP-BOUND-82；PG mapped relation 接线，非所有 connector/扫描语义证明 |
| DataSourceV2ScanRelation | relation/scan/output/partitioning/ordering；扫描输出契约校验 | 节点存在；扫描准备产生，PG 不应提前选择 Scan/PP |
| CTERelationDef | child/id/originalPlanWithPredicates/underSubquery；输出归 child；PG materialized fence 是必要最小扩展 | 已接线 LP-BOUND-16；复制/规范化及 InlineCTE/引用下推保 fence，运行未验 |
| CTERelationRef | cteId/resolved/output/isStreaming/stats/recursive；引用输出可独立实例化 | materialized 引用已接线 LP-BOUND-16；共享定义 ID、各 occurrence 分配新字段 ID |
| WithCTE | plan/cteDefs；公开输出只取 plan，不拼接定义输出 | 已按词法 owner 实例接线 LP-BOUND-16，重复 owner 不按全局 block ID 合并；复杂组合仍待核对 |
| UnionLoop | id/anchor/recursion/limit；两分支、继承 UnionBase 输出 | v26 单自引用接线见 LP-BOUND-95，保锚点类型与 ALL/DISTINCT；无自引用关键字见 LP-BOUND-58；完整域和执行仍归 LP-BOUND-06 |
| UnionLoopRef | loopId/output/accumulated；叶引用不递归遍历；newInstance 新字段身份 | v26 符号工作表已接 LP-BOUND-95，保前轮/累计历史及独立字段；完整域与执行仍归 LP-BOUND-06 |
| DomainJoin | domainAttrs/child/joinType/condition；相关域字段与 child 输出合同 | 节点存在，属相关改写的中间 LP；不要求 PG adapter 直接生成 |
| WindowGroupLimit | partition/order/rankLike/positive limit；输出保 child | 节点存在，属可选优化产生；不是 LP 入口必备输出 |
| Deduplicate | keys/child；输出保 child；PG 整行 DISTINCT 已有 Distinct，不用此节点冒充 DISTINCT ON | 节点存在；本次直接 PG 映射不适用 |
| Repartition | numPartitions/shuffle/child；输出保 child | 节点存在；PG 已绑定查询无该请求，直接映射不适用 |
| RepartitionByExpression | partitionExpressions/optNumPartitions/optAdvisorySize/child；输出保 child | 节点存在；同上，不能为了后端可执行由 adapter 注入 |
| RebalancePartitions | partitionExpressions/分区配置/child；输出保 child | 节点存在；本次 PG 直接映射不适用 |
| ResolvedHint | hint/child，输出保 child | 节点存在；PG 无 Spark hint 语法，入口不适用 |
| ReturnAnswer | child；输出保 child，查询包装 | 节点存在；不是 PG 关系语义缺口 |
| Subquery（关系包装） | child/correlated；输出保 child | 节点存在；与 ScalarSubquery 等表达式不是同一概念，不能以包装代替量化语义 |

补充节点入口：
[CTE](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/cte_operators.hpp)、
[LocalRelation](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/local_relation.hpp)、
[Range](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/range.hpp)、
[DomainJoin](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/domain_join.hpp)、
[关系 Subquery](../../modules/query/catalyst/include/lemo/catalyst/plans/logical/subquery.hpp)。

以下是固定 basicLogicalOperators/CTE 清单中余下的明确分类，不算缺少 PG 接线：

| Spark 节点/家族 | 本地状态与本次不适用理由 |
|---|---|
| UnresolvedWith、UnresolvedHint、WithWindowDefinition | 本地有定义；PG 已解析 CTE/窗口名，不再做第二次名称绑定 |
| View | 本地有定义；PG rewrite 后审查其等价查询及安全语义，不重复解释 View 文本 |
| DataFrameDropColumns | DataFrame API 解析节点，PG 已绑定 targetList 已给出最终投影；未据此要求新增节点 |
| Pivot、Unpivot、Transpose | 本地有对应定义；本次 PG Query 无这些语法节点，重写后关系结构按通用映射处理 |
| Tail | 本地有定义；Spark Dataset API，PG FETCH/LIMIT 不等于 Tail |
| CollectMetrics | 本地有定义；观察指标 API，不是本次 PG 关系查询语义 |
| AsOfJoin | 本地有定义；PG 17.4 无同名原生 JOIN 类型；普通不等值连接由 Join 条件承接 |
| DeduplicateWithinWatermark、StreamingDataSourceV2Relation/ScanRelation、EventTimeWatermark | 纯 streaming/水位合同，排除；批量 Deduplicate 另列于上表 |
| InsertIntoDir、MergeRows、V2 写入/DDL/命令、SQL scripting | 写入/管理/脚本语义，不在本次 SELECT 范围 |
| object.scala、Python logical operators、ScriptTransformation | Dataset 对象、跨语言和脚本 API，不由 PG 已绑定树产生；未审其完整实现 |
| Limit/OffsetAndLimit/LimitAndOffset 等 object、SetOperation/UnionBase 等 abstract base | 组合工厂/提取器/基类，不另计为缺失关系算子 |

<a id="pg-bound-lp-map"></a>
#### 第二层：PG 已绑定树 → 描述 → adapter → LP

源码链路为 PG 17.4 已绑定 Query →
[plan_adapter.c](../../modules/frontend/postgres/src/pg/plan_adapter.c) 的
`native_scope_value/owned_expr/native_window_value/native_block_terminal` →
[pg_adapter.cpp](../../modules/frontend/postgres/src/pg_adapter.cpp) →
[NativeQuery](../../modules/query/plan/include/lemo/plan/native_query.hpp) /
[native_values 校验](../../modules/query/plan/src/native_values.cpp) →
[Builder::build_block/terminal/build_set](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp)、
[aggregate/window](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_analytics.cpp)、
[scalar](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp)、
[values/expand_series](../../modules/query/native_planning/src/catalyst_ingress/catalyst_query_inputs.cpp)。
PG 权限检查保留；安全/锁定不能当成可随意删掉的字段。

| PG 已绑定结构 | 等价承接方式 | 当前代码事实及剩余缺口 |
|---|---|---|
| RTE_RELATION + 已绑定列 | DataSourceV2Relation + SubqueryAlias；按 occurrence/field ID 找 Attribute | 已接 mapped source；v27 BERNOULLI 采样描述见 LP-BOUND-96，SYSTEM/自定义方法拒绝，不能算所有来源全域完成 |
| targetList / Var / resjunk | Project/Alias，按位置给公开输出；隐藏键在内部携带 | 已接非空投影；同名列不按名称重绑；零列 Project 已补准入（见 LP-BOUND-11）；最终类型/NULL 注释及全部类型仍未闭合 |
| quals / HAVING | 分别在 Aggregate 前后 Filter | 已接；组后只能引用组/聚合实际输出 |
| JoinExpr / USING / NATURAL / comma FROM | 标准 Join；PG 已绑定等值条件/合并列应落到条件和 Project；comma 用 Inner+TRUE | 四类 Join 有接线；[绑定后合并列的结构断言](#bound-merged-join-columns)已补，未运行；PG parser/alias 展开、全部 USING/NATURAL 组合与执行仍未全证 |
| RTE_SUBQUERY | 子 Builder 独立身份，再按父输入位置映射 | 已接；深层 scope/类型注释是剩余核对项 |
| LATERAL subquery | LateralSubquery/OuterReference + LateralJoin | v24 派生输入及复合/嵌套 RHS 已接 LP（LP-BOUND-27），内部相关 VALUES 见 LP-BOUND-31；普通 lateral VALUES SQL 复用该派生路径；单整数函数 lateral 见 LP-BOUND-98、ordinality 见 LP-BOUND-99、非 ordinal 整数 ROWS FROM 见 LP-BOUND-101，其余函数仍拒绝，运行未验，完整降低与执行另行资格核验 |
| UNION/INTERSECT/EXCEPT、ALL | 按位置 Project 对齐后用标准集合节点；UNION DISTINCT 为 Distinct(Union) | 六种集合 kind 均使用标准节点；全部列的 DuckDB 共同类型绑定覆盖六种 kind（LP-BOUND-14），公开不兼容明确拒绝；运行未验 |
| GROUP BY / Aggref | Aggregate + AggregateExpression；保 DISTINCT、FILTER、全参数元组 | 已登记函数接线；有有限函数/类型门禁，不是所有 PG aggregate |
| ROLLUP/CUBE/GROUPING SETS / GROUPING | 有序 grouping-set 描述 → GroupingSets 表达式 → 标准 Expand/Aggregate 降低；Grouping 位组合 | 本轮多键、重复/空集合、HAVING、多参数接入；共享求值和所有表达式组合尚未证明 |
| windowClause / WindowFunc | 标准 Window；提取键并保公开 slot 身份 | LP-BOUND-17/18 补输入/键、分数排名与 canonical 聚合/FILTER；完整函数/帧及专属 provider 最小性仍归下节 |
| DISTINCT | 标准 Distinct，去重公开结果元组 | 已接；不能把隐藏排序键加进 DISTINCT 域 |
| DISTINCT ON | 标准 Window(RowNumber) → Filter(row=1) → Sort/公开 Project | 已接线（LP-BOUND-15），运行未验；无 ORDER 不承诺选哪行，键先物化、无关输出留选行之后；完整易变描述仍归 LP-BOUND-07/10 |
| WITH TIES | 标准 Window(Rank/RowNumber) → Filter(rank≤offset+limit、row>offset) → Sort/公开 Project | 已接线（LP-BOUND-15），运行未验；LIMIT 0 单独处理，不以普通 Limit 截断 peer，int8 截止比较饱和防溢出 |
| limitCount / limitOffset | 标准 GlobalLimit/LocalLimit/Offset，计数表达式应保其语义 | 当前 DTO 仅 int8 值，PG native_slice_value 只接整数常量/外参及少量转换/一元负号；一般表达式和子查询缺失 |
| RTE_VALUES | 常量 ResolvedInlineTable/可选 LocalRelation；非恒定行 Project/OneRowRelation + Union ALL | 已接无 evaluator 和非恒定单元的标准 LP 路径；普通 lateral VALUES SQL 的派生内部相关行见 LP-BOUND-31；直接带标记 RTE_VALUES 不由本入口放行；未定型 numeric 及未登记表达式仍缺失 |
| RTE_FUNCTION / ordinality | 标准 Generate；冻结无依赖整数序列复用 Range/Project | 冻结 inclusive integer generate_series 及 WITH ORDINALITY 已接标准组合（LP-BOUND-25），运行未验；单整数函数 lateral 见 LP-BOUND-98/99，非 ordinal 整数 ROWS FROM 见 LP-BOUND-101，多函数统一 ordinal 见 LP-BOUND-102；一般函数/参数与执行仍缺失 |
| target SRF / ProjectSet | 标准 Generate；保 BeforeGroup/BeforeWindow/AfterWindow/AfterOrder 位置 | 单 series/phase 已经 LP-BOUND-92/93 接标准 Generate，四阶段及真实 INTEGER Cast 运行未验；限定整数同层 zip/NULL padding 见 LP-BOUND-100，嵌套与跨阶段描述见 LP-BOUND-103，均运行未验；一般函数/参数与执行仍留 LP-BOUND-02 |
| 普通 CTE | WithCTE/Def/Ref；不要求物化者可内联为独立子计划 | 已接线 LP-BOUND-16；保 PG 显式物化和 volatile 围栏及词法 owner，普通多引用交给 Catalyst；完整表达式与相关组合仍待核对 |
| recursive CTE | UnionLoop/UnionLoopRef；递归 DISTINCT 用标准 Distinct/Except 对累计历史去重 | v26 recursive UNION/符号工作表已接标准 LP（LP-BOUND-95）；无自引用关键字见 LP-BOUND-58，SEARCH/CYCLE、多引用和完整域/执行仍归 LP-BOUND-06 |
| EXPR/EXISTS SubLink | ScalarSubquery / Exists + OuterReference | 普通形式已接；实际 native 类型穿透 scalar/outer 引用见 LP-BOUND-26，运行未验；ARRAY/ROWCOMPARE/MULTIEXPR 等仍缺描述/分类 |
| ANY/ALL SubLink | 已绑定 testexpr、量词和 RHS 关系应整体保留 | DTO 已有 Any/All/test；按序 =ANY / <>ALL 用 IN/NOT IN（LP-BOUND-23）；非直接 Boolean test 接标准组合（LP-BOUND-44）；无相关单列有序比较见 LP-BOUND-59（下游拒绝），同类型 total 叶子的 =ALL / <>ANY 见 LP-BOUND-79，原生证明的计算左值见 LP-BOUND-86，相关有序 total 左值见 LP-BOUND-87，原生 total 混合比较转换见 LP-BOUND-88，其余直接比较仍拒绝 |
| Const/Param/OpExpr/FuncExpr/CASE/COALESCE/NullTest 等 | Literal、Cast、标准表达式或 provider 函数身份；不保存 SQL 文本重解析 | 部分：已登记标量 fallback 到 ApplyFunctionExpression；未登记函数、常量依赖绑定、数组/复合/域/排序规则和全部 PG 节点未完成全量映射 |
| RowMark / RLS / securityQuals / security_barrier | 先界定是否排除锁定查询；安全条件及求值隔离不能消失 | 当前明确拒绝，非“已支持”；RLS/安全 View 仍是关系 SELECT 的覆盖边界，不能以无 PP 自动归为不适用 |
| DDL / 事务 / 管理 / 修改型 CTE / INSERT 等 | 不适用本次只读批处理关系查询目标 | 仅此类明确排除；INSERT 既有实现不在此次补齐范围 |

<a id="bound-merged-join-columns"></a>
#### USING/NATURAL 合并列的绑定后 Join 合同（断言源码已补，运行未验）

此项补 LP-BOUND-10 的结构断言，不新增 Join 形状或改变入口准入。固定 Spark
4.0.1 `basicLogicalOperators.scala::Join.computeOutput` 与
`Analyzer.scala::ResolveNaturalAndUsingJoin/commonNaturalJoinProcessing` 保 outer
两侧 NULL 扩展，FULL 合并键使用标准 Coalesce；PlanParserSuite 保四类 USING/
NATURAL Join 解析。PG REL_17_4 `parse_clause.c::buildMergedJoinVar` 先确定共同
类型，INNER 优先未强转 Var、LEFT 取左、RIGHT 取右、FULL 用 Coalesce；
`regress/sql/join.sql` 保同名列、别名、四类连接与连锁 FULL USING 示例。
DuckDB 2.0.0 `bind_joinref.cpp` 在各侧作用域绑定 USING 比较并按连接类型标记
null-extended。实际名解析与 PG/DuckDB 类型差异仍归各自边界，不重复跑 Spark
未解析 UsingJoin/NaturalJoin 来解释已经绑定的 PG 树。

现有 `owned_expr` 在当前 query 与外部 owner 分别用 flatten_join_alias_vars
展开 JOIN Var；后续列继续按 occurrence/field ID 绑定。`Builder::scalar_value`
从真实 visible Join output 返回属性，因此保留 outer NULL 扩展和实际类型，
不能直接返回仍带 base schema 非空事实的 attributes_ 记录。Cast/Coalesce 保
已绑定结果，最终 Project 保公开顺序、重名与独立输出身份。

`merged_join_columns` 新增 codec、Analyzer/Optimizer Before/After 断言：
INTEGER/BIGINT 四类合并键选择、Cast 后的真实字段、FULL 两侧可空身份、同名
payload 输出、原生标量编译、两次 FULL 的嵌套 Coalesce/三来源域。右侧独有键与
全 NULL 的值断言仅在替换成常量后的 Coalesce 上求值，不执行 Join。夹具是已经
展开的 PG 描述，不能证明真实 PG parser/flatten_join_alias_vars 的运行；按用户
要求未编译、运行任何测试或 PG/PP 链路，缺少运行证据，不关闭 LP-BOUND-10。

#### 第二层的表达式与类型边界

以 PG `REL_17_4` [primnodes.h](https://github.com/postgres/postgres/blob/REL_17_4/src/include/nodes/primnodes.h)
的表达式声明核对 `owned_expr`，并对照 `Builder::scalar_value`。以下登记直接分支及
缺分支的类别；若节点可能被 PG 必要改写消除，必须再确认实际入口，不把名字搜索
当成可达缺陷。Spark 侧仍以 Literal/Attribute/Alias/Cast/标准标量表达式、
AggregateExpression、WindowExpression 与 SubqueryExpression 家族为先。

| PG 表达式或结构 | 当前承接 / 约束 | 分类 |
|---|---|---|
| Var | occurrence/field ID；外层 Var 变 OuterReference；JOIN alias Var 先展开 | 部分；whole-row/system attribute 不在普通列合同内 |
| Const | 类型化 Literal，NUMERIC 有 typmod/非有限值限制 | 部分；有 PG type ID 不代表每类 literal 已接入 LP |
| Param | PARAM_EXTERN 在实际适配时取 Portal 参数值；验证模板用 NULL；PARAM_SUBLINK 映射 RHS slot | 部分；不是通用执行期 Param/InitPlan 协议，不能接受 PARAM_EXEC 冒充外参 |
| Aggref / GroupingFunc | aggregate slot / GROUPING marker → AggregateExpression/Grouping 组合 | 部分；aggregate 名称、元数、排序/ordered-set 等合同仍受既有门禁 |
| WindowFunc | window slot → WindowExpression，保窗口定义 | 部分；已接函数名单与本轮帧扩展，不等于任意窗口 UDF |
| OpExpr | 认证 pg_catalog/strict 的有限比较/算术及 LIKE/mod 映射 | 部分；自定义 operator/opclass 不是仅换名字就等价 |
| DistinctExpr / NullIfExpr | distinct_from/null_if → 标准 NULL-aware 表达式/函数 | 已有分支；各类型等价仍受绑定范围限制 |
| ScalarArrayOpExpr | 仅 =ANY、<>ALL 的 IN/NOT IN；ArrayExpr 或常量数组被展开 | 部分；一般 ANY/ALL、运行期数组、多维数组不完整 |
| BoolExpr | And/Or/Not，BOOLEAN 类型核对 | 有直接标准节点映射；短路/易变组合属于共享求值核对 |
| NullTest / BooleanTest | 标准 NULL 谓词及 NULL-safe 比较组合 | 非 row 形式有映射；row NULL test 明确拒绝 |
| FuncExpr | 已登记 pg_catalog 函数/转换；SQL 函数必要展开另有前置逻辑 | 部分；未登记 UDF、易变/权限/重载语义不可按通用名字放行 |
| RelabelType / CoerceViaIO | 前者保必要显式 cast；后者仅若干 text/integer/date 等签名 | 部分；不是所有 PG cast、collation 或 domain 的等价转换 |
| CaseExpr / CaseWhen / CaseTestExpr | CaseWhen + 已绑定条件/结果；simple CASE 参数经上下文展开 | native 共同结果类型及分支内 Cast 见 [LP-BOUND-28](#bound-conditional-results)；simple CASE 参数一次求值及嵌套作用域尚未完整证明 |
| CoalesceExpr / MinMaxExpr | Coalesce / greatest/least，保已绑定参数次序与类型 | 有分支；text 要求 C collation，类型/NULL 规则仍须按函数核对 |
| SubLink | 四类 descriptor → ScalarSubquery、Exists、InSubquery/Not | 部分；量词一般谓词与 ARRAY/ROWCOMPARE 等类型未接 |
| SubscriptingRef / FieldSelect / FieldStore / ArrayExpr（独立值）/ RowExpr / RowCompareExpr | owned_expr 无通用直接分支，DTO 类型也未覆盖完整数组/复合域 | 未实现；不能以 Spark 已有数组/结构表达式代替 PG 接线证明 |
| ArrayCoerceExpr / ConvertRowtypeExpr / CollateExpr / CoerceToDomain / CoerceToDomainValue | 无对应直接分支；需区分 PG 改写后可消除者与必须保留的 cast/约束 | 缺失或待核实；domain 检查/排序规则不能静默删除 |
| SQLValueFunction / XmlExpr / JsonValueExpr / JsonConstructorExpr / JsonIsPredicate / JsonExpr / NextValueExpr | 无通用直接分支 | 未实现；时间/会话、XML/JSON、sequence 语义须单独登记，不归 PP |
| NamedArgExpr | 无直接 owned_expr 分支 | 待核实：先查 PG 已绑定函数参数规范化，再确定最小适配 |
| SubPlan / AlternativeSubPlan | 不应进入本合同；业务前端交 Query/SubLink，不交 PG 物理子计划 | 不适用；SubPlan 已明确拒绝，不能导入 PG Executor |
| WindowFuncRunCondition | PG 优化产生的辅助信息，当前有 runCondition 则拒绝 | 待核实原绑定入口是否出现；不把该优化字段当新关系节点 |
| TableFunc / JsonTablePath / JsonTablePlan / JsonTablePathScan / JsonTableSiblingJoin | XMLTABLE/JSON_TABLE 的关系/路径描述，不是普通 scalar | 来源映射尚缺，归表函数来源单元；关联 JSON 元数据不另当关系算子 |
| Expr 基类、JsonFormat / JsonReturning / JsonBehavior 等附属元数据 | 基类/JSON 描述字段，不是独立关系算子；JSON 所属表达式接线仍缺 | 已分类，不能因字段不是算子就删除其语义 |
| Alias / RangeVar / TargetEntry / RangeTblRef / JoinExpr / FromExpr | 名称/target/from 容器；PG 绑定或结构 adapter 消费 | 已分类；不是还要新增一套 scalar LP 节点 |
| IntoClause / MergeSupportFunc / MergeAction / SetToDefault / CurrentOfExpr / InferenceElem / OnConflictExpr | 写入、MERGE、游标更新/冲突目标等所属语义 | 不适用本次只读关系目标，不以此宣称全部 PG 表达式支持 |

PG 类型入口实际只在 `owned_type` 登记 int2/int4/int8、numeric、boolean、text、date、
float4/float8、uuid、bytea、timestamp、time、timestamptz。后继 `LogicalType/LogicalSchema`、
`decode_duckdb_type`、literal、Cast、函数和公开输出还须分别相符；登记不等于贯通。
PG numeric 的无界/特殊值及 precision>38、非 C collation、数组/复合/域/enum、
普通 INTERVAL 值等没有完整入口合同；RANGE 日历描述是特殊通路，不能当作普通
INTERVAL 类型已经支持。类型声明与 native 返回值桥接的差异应显式记录，不应因
节点名已经对应就宣称所有 PG 已绑定 Query 可无损进入 LP。

<a id="lp-extension-review"></a>
#### 本轮扩展对账：不得把新增类直接当作最小等价解

| 本轮改动 | 与 Spark 合同的差异、可复用标准结构 | 结论 |
|---|---|---|
| CTERelationDef.materialized | Spark 原节点无 mandatory fence；PG 共享/强制物化语义仍用 WithCTE/Def/Ref，仅需保 fence，不能由 adapter 选执行阶段 | 必要差异已按固定源码核对；fence 与两个重写保护已接线 LP-BOUND-16，运行及完整共享表达式组合未验 |
| BoundIntegerSeries | 标准 Range 终点排除、PG inclusive；参数 NULL、零步长/溢出及 ordinality 也不能靠 Range 名称推定等价；标准 Generate 可承载 provider Generator | 有具体差异依据；仅定义+接线，仍须对账标准组合可覆盖的范围，未证明此扩展对任意表函数成立 |
| BoundValueWindow | 标准 Window 已存在；First/Last 可按固定 registry 别名直接绑定；NthValue/LeadLag/NTile 的固定控制合同与 PG 动态/NULL 控制不同 | LP-BOUND-19 已让 first/last_value 走标准 AggregateExpression，不需统一 provider；其余四函数按 LP-BOUND-20 分为标准冻结控制与 PG 运行控制描述；特殊帧/类型组合仍不视为闭合 |
| BoundWindowFrame / BoundCalendarOffset | 标准 SpecifiedWindowFrame 有 ROWS/RANGE；PG GROUPS/EXCLUDE、动态偏移不同；月份/天/微秒不等同固定时长；普通帧/算术已有标准表达式 | 本轮保留完整描述；尚未证明所有新类/所有分支都是最小扩展，固定 GROUPS 已用标准 DenseRank/RANGE 组合接 LP-BOUND-55，固定 interval 叶子用标准 Literal/RangeFrame 接 LP-BOUND-61；EXCLUDE 后继见 LP-BOUND-106；其余动态/interval 树差异仍需划界 |
| Window 的 aggregate FILTER | AggregateExpression 已有 FILTER 字段；Spark ExtractWindowExpressions 拒绝该形状，PG 支持且不能先过滤 Window 输入行 | 属 PG 表达式准入差异，无需新关系节点；LP-BOUND-18 用标准字段保 FILTER 与参数作用域，运行/全部表达式等价未验 |
| PG int8 LIMIT/OFFSET | 标准三个关系节点均已有表达式字段；默认 Spark Analyzer int4，不等于 LP 只能容纳 int4 | 本轮 native Analyzer profile 是准入适配；不授权本次连带修改后继 EliminateLimits/PP，不把那些未接当成本目标缺口 |

本节源证据：固定 Spark `windowExpressions.scala` / `Analyzer.ExtractWindowExpressions` /
`cteOperators.scala`；PG 17.4 `nodeProjectSet.c`、`int8.c`、`nodeWindowAgg.c`、
`windowfuncs.c`、`nodeUnique.c`、`nodeLimit.c`、`nodeRecursiveunion.c` 及
`regress/sql/window.sql`、`with.sql`。此前确已读取相关段落；本次没有重跑上游测试，
未把 Spark 的拒绝策略当作 PG 语义不能表达的证明。

<a id="bound-conditional-results"></a>
#### CASE/COALESCE：按 native 共同结果类型补 Cast

LP-BOUND-28 复用标准 `CaseWhen` / `Coalesce`；bound ingress 与既有
Conditional/FunctionArgument coercion 回调共用同一 type-only 查询，避免两套
类型策略。CASE 从 ELSE 开始按 THEN 顺序合并，COALESCE 从首参数开始；
均沿 DuckDB `TryGetMaxLogicalType` 和 literal binding type 选择，不套用集合操作
或比较的类型算法。结果 Cast 留在原分支内部，不提前求值；BOOLEAN WHEN 门禁
和显式用户 Cast 保留。同型路径沿既有合同；需要异型合并时仍拒绝未资格化的
嵌套/注释/别名类型和非默认 collation，以及没有 native 共同类型的输入。

实际 scalar-subquery/outer-reference 以 computed typed reference 参与类型查询，
不执行其内容，也不把它们当整数字面量。条件结果允许内部 HUGEINT 对应 PG
NUMERIC(38,0)，仅末端沿已有公开 Cast 导出；其它公开类型不一致仍明确拒绝。
未改变 simple CASE 参数展开、一次求值、函数全集、协议或 PP 支持范围。

依据为 Spark 4.0.1 `TypeCoercionHelper.scala` 的 `CaseWhenTypeCoercion` /
`FunctionArgumentConversion` 及 `TypeCoercionSuite` 的 CASE/COALESCE 案例；
DuckDB 2.0.0 `bind_case_expression.cpp`、`bind_operator_expression.cpp`
（`ResolveCoalesceType`）及 `case_short_circuit.test`、`case_varchar.test`。
采用 Spark 标准节点及分支内 Cast 结构，类型顺序和准入按 DuckDB；PG 已绑定
BOOLEAN 条件继续要求显式成立，不复制 DuckDB parser 的隐式 BOOLEAN 转换。
`catalyst_query_test.cpp` 补混合整数/DECIMAL、NULL、未选坏 Cast、公开类型拒绝
及 scalar SUM 保宽断言源码。依用户要求未编译、未运行，不能据此宣称执行等价。

<a id="bound-case-conversion"></a>
#### UPPER/LOWER：补标准表达式的 bound 入口

LP-BOUND-29 将已通过 PG 名称/ACL/类型检查的 `upper` / `lower` scalar 描述
直接接到现有标准 `Upper` / `Lower` 和私有 native case-conversion provider。
未新增 LP 类、协议、函数内核或 PP；原来 descriptor codec 和 DuckDB analysis
Binder 已接受名称，两处 LP read validator 也已认证该 provider，本次补齐
`Builder::scalar_value` 的缺失分派。要求单个已绑定 VARCHAR 参数，保实际引用
身份、NULL 性和嵌套调用顺序；同名未知函数不能通过本已有名称准入门禁。

实际读取固定 Spark 4.0.1 `stringExpressions.scala` 的两类及
`SimplifyStringCaseConversionSuite`；采用标准 Unary/NULL-intolerant 节点结构。
字符转换按 DuckDB 2.0.0 `caseconvert.cpp` 的 `UpperFun` / `LowerFun`，
UTF-8 码点映射和 NULL/空串依据 `test_caseconvert.test`，不复刻 Spark JVM/ICU
映射，也不使用旧兼容 scalar contract 的 ASCII `translate` 内核。已有 PG
C character-classification/collation 准入条件保留，非默认 collation 和完整
PG locale 兼容未纳入。跨 Unicode 的嵌套转换由既有 optimizer 按 native
资格决定，入口不自行消去调用。

比较与条件类型归并在探测 `Upper` / `Lower` 的绑定类型时复用同一 native provider，
通过 DuckDB 已验证的表达式模板区分计算所得 VARCHAR 与字符串字面量。探测不求值实参，
NULL 传播由原表达式负责。PG 标量回归覆盖非空、NULL 与字面量比较；本地 SF 0.01
的原版 Q24 在 AQE 开启和关闭时均与 DuckDB 参考结果一致。

`catalyst_query_test.cpp` 补 codec→实际 LP→双读边界、Unicode/空/NULL 的
独立 DuckDB SQL 对照、Filter/Sort/重复 Project 身份、双层调用、scalar
subquery 元信息及类型/arity 拒绝断言源码。依用户要求未编译或运行，
不据下游已有 compiler 宣称 PP 已端到端支持；实际 PP 准入仍独立判断。

<a id="bound-text-length"></a>
#### LENGTH/CHAR_LENGTH/OCTET_LENGTH：标准节点与 PG 结果边界

LP-BOUND-30 将 bound scalar 的 `length` / `char_length` 接到已有标准 `Length`，
`octet_length` 接到 `OctetLength`；复用私有 native string-unary provider 和两处
LP read validator，不新增关系节点、函数内核、协议或 PP。实际 VARCHAR 按
Unicode 码点计字符（不按 grapheme），字节长度使用 DuckDB `strlen`。
`length(bytea)` / `octet_length(bytea)` 对实际 BLOB 使用 `octet_length`；
analysis Binder 同步映射这两个 BLOB 名称，避免绑定不存在的 DuckDB
`length(BLOB)` / `strlen(BLOB)`。`char_length` 入口仍要求 VARCHAR，不准入
原生 LIST/BIT 的其它 `length` 重载，也不把 BLOB 当 UTF-8 文本解释。

节点内部类型仍为 DuckDB BIGINT。PG 别名在既有 `query.cpp` analysis 路径
保留 INTEGER ABI，本次在标准节点外放同样的 checked `Cast(INTEGER)`，
NULL 和溢出沿 DuckDB Cast；不是把 native 节点的结果伪报成 INTEGER。
外层显式用户 Cast 保留，伪造的其它别名返回声明仍拒绝。这是已有 PG
公开签名的适配，未更改[原始长度节点](catalyst-expressions.md#string-unary)
的 native 类型策略。

实际核读固定 Spark 4.0.1 `stringExpressions.scala` 的 Length/OctetLength
及 `StringExpressionsSuite` 的 length for string/binary 主题；采用标准
Unary/NULL-intolerant 结构。数值计算和返回类型依据 DuckDB 2.0.0
`length.cpp` 的 `StringLengthOperator` / `StrLenOperator` 及
`LengthFun` / `OctetLengthFun` / `StrlenFun`，字符/NULL 主题见
`test_length.test`。现有 codec、Binder observation 和 PG 名称/权限准入不变。

`analysis_test.cpp` 补 VARCHAR/BLOB 实际 metadata INTEGER 断言；
`catalyst_query_test.cpp` 补 codec→节点/双读边界、Unicode/组合字符/空/NULL/
非法 UTF-8 二进制的独立 SQL 对照、Filter/Sort/重复输出/分组键、参数类型/
arity 及伪返回类型拒绝断言源码。依用户要求未编译或运行，未证明完整 PG
和 PP/Worker 执行；其它字符串函数及通用类型域仍归 LP-BOUND-07/10。

<a id="bound-lateral-values"></a>
#### LATERAL 派生查询内的相关 VALUES 行

LP-BOUND-31 沿现有 v24 派生输入补 `LATERAL (VALUES (left.k), (left.k), (NULL))`。
未增加 wire 字段/版本或放宽 input_lateral 的 kind：只有 Existing 派生 query 可
带该标记，内层 VALUES input 不带 lateral 标记；其单元通过原 `OuterReference`
的 parent/depth 保存引用。当前描述完整
前缀校验继续扫描行表达式，拒绝当前 owner 的非 lateral 捕获、自身/未来字段
及 RIGHT/FULL 的非法左侧依赖，局部 Column 仍不能充当空作用域行引用。

PG 17.4 `analyze.c::transformValuesClause` 只有 current-level Var 才将内层
VALUES RTE 标为 lateral；普通外引用在 enclosing derived Query 中，不能用
内层 r->lateral 判定是否需要词法环境。本次 `native_prepare_values_rte` 对行中
显式外层 Var 使用已有完整图 describe/observation 路径，保父域分析和列类型，
不另造去掉 parent 的独立 VALUES 探针。含 SubLink 的旧路径同样保留，权限/
security 和未准入函数、类型、公有结果桥门禁不放宽。

**普通 SQL 与直接 RTE 标记的区别。** 固定 PG REL_17_4 `gram.y` 的
`values_clause` 生成 SelectStmt，`LATERAL_P select_with_parens` 生成
RangeSubselect；`parse_clause.c::transformRangeSubselect` 再以原 lateral 标记
创建 RTE_SUBQUERY。故 `FROM t, LATERAL (VALUES (t.k)) v(k)` 正是本项已接的
外层 lateral 派生 query + 内层无 lateral 标记 VALUES，而不是当前 DTO 禁止的
同层 lateral VALUES input。`analyze.c::transformValuesClause` 说明普通 VALUES
没有同层 FROM namespace；直接 current-level Var 标记的例外涉及 CREATE RULE
NEW/OLD。该例外不属于本次普通只读 PG SELECT 入口，不能据其拒绝推断上述 SQL
缺接线，也不为它放宽 v24。固定 `regress/sql/join.sql` 的 lateral(values(x))、
多行及 outer-join 例已核读；现有 `lateral_values_query_fixture` 的形状/LP/ABI/
codec 断言覆盖的是该解析形状，尚未实际执行 PG parser 或完整 SQL 链路。

LP 复用现有 `Builder::values`：OuterReference 不 foldable，故逐行使用
Project/OneRowRelation，多行用标准 Union（ALL）保重复、NULL 和发生次数；
不会放入 foldable ResolvedInlineTable，也不缓存/提前物化相关值。外层仍为
LateralJoin/LateralSubquery，捕获取实际左属性并去重，保原 output ExprId 和
LEFT NULL 扩展。没有新增 LP 类、DependentJoin、PP 或 Task 机制；After 阶段
对未降低的 LateralJoin 仍明确拒绝。

实际核读 Spark 4.0.1 `LateralJoin` / `LateralSubquery`、
`ResolveInlineTables.scala` / `util/EvaluateUnresolvedInlineTable.scala` 的
foldable 限制；标准 Project/OneRowRelation/Union 定义沿 LP-BOUND-12。
PG REL_17_4 的 `transformValuesClause`、`parse_clause.c::transformRangeSubselect`
和 `join.sql` 的 lateral VALUES 多行/祖先/Join alias 示例；DuckDB 2.0.0
`bind_expressionlistref.cpp` 的真实表达式绑定、逐列类型及 Cast 与已核 lateral
binder。采用既有非恒定行适配，不把 Spark inline-table 可求值范围放宽到外引用。

codec/ABI/缓存签名、整图 Binder 和 LP 断言源码覆盖 INNER/LEFT、重复/NULL/
单行、真实左字段捕获、独立行输出身份及非 lateral/自引用/非法 Join/旧版拒绝。
依用户要求未编译、运行测试或实际 PG/PP 执行；函数 lateral、
完整表达式域、祖先组合和执行仍保 LP-BOUND-03/07/10 的未完成边界。

<a id="bound-bit-length"></a>
#### BIT_LENGTH：标准节点与 bytea 准入

LP-BOUND-32 在既有 VARCHAR/BLOB 类型域接 `bit_length`：PG 仅按既有
pg_catalog 名称、格式、ACL/依赖准入导出，公有 scalar contract 限一个参数，
LP 直接生成已存在的标准 `BitLength` 并认证原 native provider。其原生结果仍为
BIGINT，外层 checked INTEGER Cast 沿现有 TextMeasure/PG ABI；非 VARCHAR/BLOB
和原 BIT 类型的其它重载不因此开放。未新增 wire 字段、LP 类、内核或 PP。

实际核读固定 Spark 4.0.1 `stringExpressions.scala::BitLength` 与
`StringExpressionsSuite` 的 string/binary 长度案例，保 Unary/NULL-intolerant
和按字节计位结构。计算由 DuckDB 2.0.0 `BitLenOperator` / `BitLengthFun`
承担；`test_bit_length.test` 的 NULL、空、1–4 字节 UTF-8 及 arity 错误为依据。
PG REL_17_4 `pg_proc.dat` 的 text/bytea 两种函数返回 int4；BLOB 复用已有
`0011-bit-length-blob.patch` 的原生重载，未修改依赖或构建配方，不转文本。

`analysis_test.cpp` 增加 bit_length 的实际 INTEGER 描述断言；既有长度 LP
断言增加标准 BitLength、Unicode/空/NULL/非法 UTF-8 二进制、Filter/Sort/
分组键、独立重复输出及零/多参数拒绝。值预期用独立 native 字节长度 × 8
计算，不以相同 bit_length provider 自证。依用户要求未编译/运行；其它 scalar
及完整 PG/PP 行为仍归 LP-BOUND-07/10，不以本接线关闭整个类型/函数域。

<a id="bound-concat"></a>
#### CONCAT 与 ||：标准 Concat 的两个 native 调用身份

LP-BOUND-33 接 `concat` function 和 text/bytea `||` operator 到现有标准
`Concat`。PG OpExpr 保 pg_catalog、strict、双参数和 TEXT/BYTEA 结果门禁，
导出单独注册的 `concat_operator` scalar 身份；普通 concat 沿已有函数准入。
原 C ABI/codec 的名称字段和缓存签名保留区别，无新增 wire 字段/版本。函数
跳过 NULL，operator 传播 NULL，不能把两者合成同一 nullable/function 描述。

已准入的普通值如整数、BOOLEAN、DATE/实际 HUGEINT 结果，先用 native-bound
VARCHAR Cast 准备；显式用户 Cast 保留，子查询不在入口编译/执行。既有 provider
按原生共同域继续准备字符串/BLOB：全部 BLOB 的 operator 保 BLOB，function
总是转为 VARCHAR。数组、嵌套/别名及完整自定义类型域不借此开放；函数至少
一个参数，operator 恰两个参数，不把标准节点内部空参数恒等元当 SQL concat()
支持。BLOB 仍作为原生字节或原生文本 Cast 处理，不经 PG 字符串拼接内核。

采用固定 Spark 4.0.1 `collectionOperations.scala::Concat` 的有序 children、
类型准备、复制及 CONCAT 模式；`StringExpressionsSuite` 的 concat/NULL/类型
主题为标准结构依据。NULL 与类型策略按 DuckDB 2.0.0 `concat.cpp` 的
`ResolveConcatTypesInternal`、`ConcatFun`/`ConcatOperatorFun` 及 string/blob
concat 测试；PG REL_17_4 `pg_proc.dat` 的 concat(non-strict)/textcat/byteacat/
textanycat/anytextcat 作为前端身份依据。native BOOLEAN 等文本转换不复刻 PG
输出函数的格式；与全局 DuckDB 计算语义保持一致。未新增 LP 类、内核或 PP。

断言源码含 codec→两种标准 Concat provider、NULL/空串/Unicode/BLOB、普通
值 Cast、变参次序、嵌套不同 NULL policy 不在入口扁平化、Filter/Sort/重复
输出身份、scalar SUM 实际 HUGEINT 转文本、metadata 与 ABI 缓存签名差异，
以及零/多参数拒绝。依用户要求未编译、运行测试或真实 PG/PP 链路；SQL
VARIADIC array、完整函数/类型及默认 resolver 仍归 LP-BOUND-07/10。










<a id="bound-power"></a>
#### POWER/POW → 标准 Pow（已接线，运行未验）

LP-BOUND-53 按固定 Spark 4.0.1 `mathExpressions.scala::Pow` 与
MathExpressionsSuite.pow，保标准二元 Pow、left=base/right=exponent 和复制重建；
FUNC_ALIAS 分别保公开 power/pow。PG REL_17_4 `pg_proc.dat` 两名称各有
float8/float8 与 numeric/numeric 重载；仅补 catalog 名称白名单及二参 scalar
合同（末尾追加 NumericBinary），原分析入口观察真实 DOUBLE。显式公开 Cast
独立，错误 NUMERIC 计算声明仍拒绝，原始动态 DECIMAL/FLOAT 与 SUM/HUGEINT
不因 PG 临时声明被收窄；不是所有 PG 数值函数已开放。

值及错误沿固定 DuckDB 2.0.0/native-20 `numeric.cpp::PowOperatorFun` 的
DOUBLE/DOUBLE → DOUBLE、BindIEEEFloatingBinary 与 std::pow；关闭 IEEE
时 0 的负次幂报原生错误，开启则按 IEEE。负底数分数幂、NaN、无穷和带符号零
沿原生内核，不移植 Spark StrictMath 的逐 bit 执行。核读 `test_pow.test` 的
动态列、参数次序、pow/power 别名、IEEE 开关与零负次幂用例；不新增单调性推断。

复用 LP-BOUND-52 的私有二元数学资格与完整参数绑定 helper，限定为显式 Pow/
Logarithm 两类。实际参数再经原 native Binder，保任一侧恒定 NULL 的裁剪、
callback/properties/signature、实际输入/结果类型、IEEE 和完整快照认证；
不缓存实际子值。现有标准 Pow 因此也沿该原生实参路径，不再套用通用二元数学
的 Spark 左 NULL 保护；其它二元数学和 EulerNumber 自然构造不变。单参 LOG/
LOG10、LN 的路径不变。无 wire、新依赖、计算内核、执行阶段或 PP 扩展。

新增双别名 ABI/analysis/codec、节点与 clone、两 IEEE 模式、次序/负幂/NaN/
无穷/带符号零、任一侧 NULL 加失败 Cast、同型换子重绑、动态异型列、宽 SUM
子查询及公开 Cast/类型/元数拒绝断言源码。依用户要求未编译、未运行测试或
真实 PG/PP；现有双参 LOG 断言继续覆盖共享 helper，尚未执行。完整函数/类型
和组合执行继续归 LP-BOUND-07/10，父目标保持未完成。

<a id="bound-logarithm"></a>
#### 双参数 LOG → 标准 Logarithm（已接线，运行未验）

LP-BOUND-52 按固定 Spark 4.0.1 `mathExpressions.scala::Logarithm` 与
MathExpressionsSuite 的 binary log 合同，保 `left=base,right=value`、标准节点与
clone/重建；不沿用 Spark 非正定义域返回 NULL 或 StrictMath 逐 bit 结果。
实际计算沿 DuckDB 2.0.0/native-20 `numeric.cpp::LogFun::GetFunctions` 的双参数
DOUBLE 重载：IEEE 开启按原生 log10(value)/log10(base)，关闭保留定义域及
base=1 除零错误。二元重载没有一元 log10 的单调性注释，不由入口添加。
固定 `test_pg_math.test` 的 log(2,64)=6、base<1 和错误，以及 IEEE 用例已核读。

PG REL_17_4 catalog 的双 numeric `log` 原序透传，原分析入口观察原生 DOUBLE；
scalar contract 的 log 扩到 1..2 参数并追加 NumericLogarithm family，log10 仍仅一参。
原始类型与实际 SUM/HUGEINT 保在节点内，native binder 负责 DOUBLE Cast；显式
公开 Cast 独立，不新增 NUMERIC 声明占位例外。无 wire、阶段、依赖或 PP 扩展。

编译显式双参数 Logarithm 时，先认证既有私有 binary-math provider 的输入类型、
完整 snapshot/build/dialect/kernel 及 IEEE 环境，再对实际参数调用原 native scalar
binder，核对结果类型和函数 callback/properties/signature，或只接受 typed NULL。
固定 FunctionBinder 的 HasNullConstantArgument 会裁剪任一恒定 NULL 参数，
即使另一侧是失败 Cast；因此本路径不套用通用二元数学的 Spark 逐侧 NULL 保护，
也不以仅替换 type-slot 模板代替实际绑定。definition 不存参数值，换子节点重新
绑定。Pow 的同类实际参数接线见 LP-BOUND-53；其它 binary math 与 EulerNumber 自然对数构造保持原路径。

新增 ABI/codec/analysis、标准节点/clone、base/value 顺序、两 IEEE 模式、定义域/
非有限/带符号零、两侧 NULL 加失败 Cast、同类型换子重绑、动态异型列、宽 SUM
子查询和公开 Cast/错误类型/参数拒绝断言源码。依用户要求未编译、未运行测试或
真实 PG/PP；值对照只写入测试，尚无执行证据。完整函数/类型与组合执行继续归
LP-BOUND-07/10，父目标保持未完成。

<a id="bound-log10"></a>
#### 单参数 LOG / LOG10：标准 Log10 与两个公开别名

LP-BOUND-51 将 PG catalog 显式单参数 `log` / `log10` 接到同一标准 Log10
和既有 unary-math provider。FUNC_ALIAS 保调用名，绑定/clone 后 pretty_name
仍为 log 或 log10，func_name 与实际计算保持 log10；不接到自然对数 Log。
实际核读固定 Spark 4.0.1 `mathExpressions.scala::Log10/UnaryLogExpression`
和 MathExpressionsSuite.log10，保标准结构/复制/渐近线，不移植 ≤0 的 NULL 截断。

固定 DuckDB 2.0.0 `numeric.cpp::Log10Fun/LogFun/Log10Operator/
IEEELog10Operator/BindIEEEFloatingUnary` 明定单参数 log 与 log10 共用 base-ten
内核，双参数 log 则是独立 base,x 重载；functions.json 和 test_pg_math.test
的 log(100)/log10(100)=2 对照也已核读。两入口统一用 canonical log10 绑定，
原生输入转换/DOUBLE 结果、NULL/NaN/Infinity 沿 kernel；IEEE 开启时零为
负 Infinity、负数为 NaN，关闭时分别报原生错误。继承固定 IEEE/完整类型/
kind/build/dialect/payload 资格，不保证与 Spark StrictMath 逐 bit 一致。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 的 log/log10 均有单参 float8/numeric
重载；catalog SQL 包装不走用户函数展开（expand_sql_functions 只展开非 catalog），
原 native preparation 继续观察真实 DOUBLE。显式公开 Cast 独立，错误 NUMERIC
计算声明拒绝；不加占位例外，不收窄实际 SUM/HUGEINT 输入。单参数
映射保持本项合同；双参数 LOG 的独立标准 Logarithm 接线见 LP-BOUND-52。
不把整个对数家族写成完成。本项无新 family、wire、依赖、内核、阶段或 PP。

两入口新增 ABI/codec/analysis、别名/clone、自然与 base-ten 区分、固定100→2
例、数值类型/小 Decimal、两 IEEE 模式的零/负/非有限/NULL/错误、动态列/
原 compiler、COALESCE/宽 SUM 子查询及公开 Cast/声明/参数拒绝断言源码。
依用户要求未编译、未运行测试/真实 PG/PP；旧 unary-math 证据不认证新入口，
完整函数/类型与执行认证继续归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-ln"></a>
#### LN：标准 Log 的自然对数入口

LP-BOUND-50 将 PG catalog 显式 `ln` 及 NumericUnary 一参数合同接到标准
Log/UnaryLogExpression 和已有 unary-math provider。实际核读固定 Spark
4.0.1 `mathExpressions.scala::UnaryLogExpression/Log` 与 MathExpressionsSuite.log：
节点默认 prettyName=ln、funcName=log、渐近线0；保结构、复制和显示身份。
实际函数固定为 DuckDB 自然对数 ln，不能按 funcName 误接其单参数 log/log10。
LN 入口不混入其它底数；单参 PG log/log10 的独立 Log10 接线见 LP-BOUND-51，dlog1/numeric_ln 与多参对数不由 LN 放行。

固定 DuckDB 2.0.0 `numeric.cpp::LnFun/LnOperator/IEEELnOperator/
BindIEEEFloatingUnary`、`test_pg_math.test`、`test_invalid_math.test` 与
`ieee_floating_points.test` 是值/错误依据。实际 numeric 输入由原生 binder
转 DOUBLE，结果 DOUBLE；正数/NULL/NaN/Infinity 沿内核。IEEE 模式零为
负 Infinity、负数为 NaN；关闭时零/负数报原生错误。Spark 对 ≤0 的 NULL
截断不加入本项目计算，也不承诺 StrictMath 逐 bit 一致。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 有 float8/numeric ln overload；
native preparation 观察并声明真实 DOUBLE。内层不沿用 PG numeric 返回型，
不新增通用 NUMERIC 占位例外；外部显式 Cast 和最终输出继续强校验。实际
SUM 子查询的 HUGEINT 输入保留到 provider 内转换，不提前插入公开 DECIMAL
bridge 或编译子查询。原私有 provider 的 IEEE/kind/完整类型/build/dialect/
payload 冻结和恢复校验复用，无新 family、协议、内核、阶段、依赖或 PP。

新增 ABI/codec/analysis、Log/clone 显示身份、原生自然/base-ten 区分、数值
类型、两 IEEE 模式的值/域错误、±0/NaN/Infinity/NULL、小 Decimal、动态列/
原 compiler、COALESCE 与宽 SUM 子查询、环境变化/公开 Cast/坏声明和
参数/文本拒绝断言源码。依用户要求未编译、未运行测试或真实 PG/PP；旧
unary-math 证据不认证新入口。完整函数/类型与运行认证仍归 LP-BOUND-07/10，
父目标未关闭。

<a id="bound-round-controls"></a>
#### ROUND：普通数值的完整精度参数与原生绑定期 NULL 剪枝

LP-BOUND-49 在 LP-BOUND-48 上继续接线。默认/冻结精度仍优先用标准 Round；
DECIMAL 的 foldable INTEGER 精度也复用原 RoundBase 缓存，因为原生 Decimal
返回类型必须在绑定期按该常量确定。signed integral（含真实 HUGEINT）、
FLOAT/DOUBLE 的非冻结 INTEGER 精度用固定 Spark 4.0.1
`ApplyFunctionExpression.scala` 的标准 function/children/inputTypes/resultType/
nullable/deterministic/foldable 结构，保两个实际参数。该源 JVM eval 会遍历
所有孩子；本项目不移植 InternalRow/produceResult，计算及短路按 DuckDB。
DECIMAL 动态精度与原生一样拒绝；unsigned/alias/注释/非整数等完整类型域仍归
LP-BOUND-07，不用默认窄化或字符串转换替代。

实际核读固定 DuckDB 2.0.0 `numeric.cpp::RoundFun`、
`function_binder.cpp::HasNullConstantArgument/BindScalarFunction`、
`execute_function.cpp` 和 `test_round.test/test_round_integers.test`。普通返回
类型固定，可保运行期 precision。NULL 剪枝还发生在函数绑定期：数值常量
NULL 可剪掉坏精度，computed NULL 精度也可剪掉坏数值；只替换类型模板槽位
不足以保后者。既有 Apply 编译接缝现在仅对专用 Round provider，以完整已
编译参数再次调用固定 builtin binder；它拥有纯常量折叠、NULL/错误和剩余
运行期 value→precision 顺序。没有框架数值计算、新初始化阶段或 PP 改动。

专用 callable 在原 provider owner 内带私有标记，核 system.main 内部
RoundFun 完整 family 的 callback/properties/signature、两原始槽与固定结果
类型；定义只冻结类型槽，不嵌入实际常量参数/结果。恢复先重绑比 native
snapshot/build/dialect，再核原生根；完整参数绑定后再核实际 kernel/类型，
只允许同一两参内核或原生 typed NULL。同名 generic callable 不获两处 read
准入；其它 LIKE/Substring/通用 callable 的准入和编译路径不变。
因此同类型孩子替换不能读旧折叠值，类型探测也不把函数结果当整数 Literal；
实际 SUM/HUGEINT 和尚未降低的子查询只参与类型资格，不提前编译或执行。

新增/更新 ABI、codec、analysis、两处前读/后读、动态字段/参数顺序、
clone/同类型孩子替换、独立原生 SQL 的 computed/NULL/特殊值对照、同名
伪准入拒绝、混合消费者、foldable Decimal 与原生动态 Decimal 拒绝、
SUM/HUGEINT 子查询和环境变化断言源码。对照只覆盖标量和元数据，不执行
原始子查询 LP 或认证物理数据读取。依用户要求未编译、未运行测试/真实 PG/PP；
完整类型及运行认证继续归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-round"></a>
#### ROUND：标准 Round 与已冻结精度

LP-BOUND-48 将既有 `round` 一/二参数描述接到标准 Round 与已有
RoundBase provider，保数值 child、INTEGER scale、默认 scale=0、ANSI/context
及 HALF_UP 身份；未新增函数内核、协议/版本、执行阶段或 PP。实际核读固定
Spark 4.0.1 `mathExpressions.scala::RoundBase/Round` 和 MathExpressionsSuite
的 round/bround/floor/ceil 与整数溢出主题。具体计算采用固定 DuckDB 2.0.0
RoundFun/RoundOperatorPrecision/RoundIntegerOperator/ResolveDecimalRoundPrecision，
及既有 native-20 的 0008/0009 Decimal bind-state/NULL-precision 补丁；
`test_round.test`、`test_round_integers.test` 为正常、负精度与 checked overflow 依据。

已冻结 INTEGER/NULL Literal 与安全的单层 integral-literal INTEGER Cast
优先保标准 Round 路径。原 RoundBase 先缓存 scale，而固定 DuckDB 的
FoldConstantArgument/HasNullConstantArgument 和 executor 有 NULL 短路，故
不能把普通数值的一般 precision 全部放进该缓存。后续 [LP-BOUND-49](#bound-round-controls)
已用专用标准 ApplyFunctionExpression 保完整 primitive 参数；DECIMAL 的
foldable precision 沿原生类型解析要求复用 RoundBase。非 foldable Decimal
及未准入类型仍拒绝。反向 NULL precision 保原 provider typed NULL；孩子
描述/类型仍须合法。完整类型/运行继续归 LP-BOUND-07/10。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 的 float8/numeric overload 和既有
FuncExpr 无结果 NUMERIC typmod 的事实继续适用。ROUND 按实参绑定精度和进位宽度，外部 Cast
与最终输出仍强校验。整数 SUM 的真实 HUGEINT 结果保持到公开 bridge；
不能在比较/条件消费者前收窄。RoundBase 类型探针先认证冻结 provider，只返回
实际计算类型槽，不编译真实数值孩子/子查询，也不恢复整数 Literal 特权。

整数、FLOAT/DOUBLE 与 DECIMAL 结果类型、half-away ties、负精度、进位、
非有限/负零/NULL 与 overflow 均归 native kernel；不套用 Spark Decimal 公式
或 ANSI=false 环绕值。新增 ABI/codec/analysis、标准节点/clone、默认及 int4
极值精度、原生 SQL 对照、NULL/错误顺序与控制拒绝、动态数值列、混合
CASE/COALESCE/LEAST/GREATEST/IN、SUM/HUGEINT 子查询及声明边界断言源码。
依用户要求未编译、未运行测试/真实 PG/PP；旧 RoundBase 报告不外推新入口，
普通数值/Decimal 精度的后续范围见 LP-BOUND-49；完整类型及执行资格仍未闭合，父目标未关闭。

<a id="bound-exp"></a>
#### EXP：标准 Exp 与原生溢出/下溢

LP-BOUND-47 将 PG catalog 显式 `exp`、NumericUnary 一参数合同接到标准
Exp 与既有 unary-math provider。实际核读固定 Spark 4.0.1
`mathExpressions.scala::Exp` 和 MathExpressionsSuite.exp，保具体节点与复制
结构；固定 DuckDB 2.0.0 `numeric.cpp::ExpOperator/ExpFun` 直接用 `std::exp`，
`test_pg_math.test` 有 exp(1) 对照。采用 DuckDB DOUBLE 类型与值域，不承诺
和 Spark StrictMath 逐 bit 一致，也不改为其他指数/幂函数。

原生 binder 保真实数值孩子并在定义内部完成到 DOUBLE 的转换。正负有限数、
±0、NULL、NaN、±Infinity 和溢出/下溢沿 native kernel；大正数可产生 Infinity，
大负数可下溢为正零，不套用 PG numeric 计算精度/范围或另造 LP 异常。
固定源明确未给 Exp 添加单调性注解（部分平台 libm 相邻 double 可逆序）；
入口不新增该性质或基于数学公式推导排序保证。IEEE 不切换 Exp 内核，但
provider 仍沿统一 IEEE/kind/完整类型/build/dialect/payload 冻结和恢复资格。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 的 exp 有 float8/numeric overload；
既有 native preparation 观察为 DOUBLE，不能把原 numeric 返回声明当计算
结果。保真实 SUM/HUGEINT 输入和外层显式公开 Cast；错误 NUMERIC 描述拒绝，
不新增占位例外。只准入 catalog 显式 exp，未开放 dexp/numeric_exp 别名。
无新 family、wire、版本、内核、依赖、执行阶段或 PP。

新增 ABI/codec/analysis、clone、数值类型、两 IEEE 设置原生 SQL 对照、
溢出/下溢/零附近/NULL/非有限、绑定后环境变化拒绝、动态列/原 compiler、
COALESCE 与宽 SUM 子查询、公开 Cast/坏声明及参数/文本拒绝断言源码。
依用户要求未编译、未运行测试或真实 PG/PP；旧 unary-math 证据不认证新入口。
完整函数/类型与运行认证继续归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-cbrt"></a>
#### CBRT：标准 Cbrt 与原生负数域

LP-BOUND-46 将 PG catalog 的显式 `cbrt`、已有 NumericUnary scalar 元信息
接到标准 Cbrt 与既有 unary-math provider。实际核读固定 Spark 4.0.1
`mathExpressions.scala::Cbrt` / MathExpressionsSuite.cbrt，保具体 UnaryMath
节点及复制结构；固定 DuckDB 2.0.0 `numeric.cpp::CbRtOperator/CbrtFun`
直接使用 `std::cbrt`，`test_pg_math.test` 有 cbrt(27) 对照。
不是以分数次幂代替立方根，负数保实数结果；实际参数转换由原生 binder
负责，INTEGER/FLOAT/DECIMAL 结果为 DOUBLE，NULL/NaN/±Infinity/负零沿
native kernel。不在 C++ LP 层计算业务值或添加负数错误/NULL 截断。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 的 cbrt 为 float8→float8，
原 native preparation、显式参数/公开结果 Cast 和实际子查询类型路径继续
复用。只新增 cbrt 的一参数合同与 PG catalog 显式调用，未开放 dcbrt 或
其它别名/操作符。没有新 family、wire、版本、内核、依赖、阶段或 PP。
provider 原有 IEEE/kind/完整类型/build/dialect/payload 冻结与恢复资格不变；
CBRT 内核不按 IEEE 切换，两个设置下值域相同，但定义仍沿统一环境身份校验。

新增 ABI/codec/analysis、clone、多 numeric 类型、正负/NULL/非有限/负零、
两 IEEE 设置原生 SQL 对照、绑定后环境变化拒绝、动态列/现有 compiler、
COALESCE 与 SUM/HUGEINT 子查询、公开 Cast/坏声明及参数/文本拒绝断言源码。
依用户要求未编译、未运行测试或真实 PG/PP；旧 unary-math 证据不认证新入口。
完整函数/类型与运行认证继续归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-sqrt"></a>
#### SQRT：标准 Sqrt 与 IEEE 绑定环境

LP-BOUND-45 将 PG catalog 的显式 `sqrt` 调用、scalar 元数/数值元信息接到
标准 Sqrt 和已有 unary-math provider。ScalarFamily 只在末尾追加内部
NumericUnary 分类，helper 通过真实 native signature 得到类型；没有新 wire
字段/版本、依赖、函数内核、求值阶段或 PP。PG 其它别名/平方根操作符未因此准入。

实际核读固定 Spark 4.0.1 `mathExpressions.scala::Sqrt` 和 MathExpressionsSuite
的正常/负数/NULL 主题，保具体 UnaryMath 节点结构。固定 DuckDB 2.0.0
`numeric.cpp::SqrtFun/SqrtOperator/IEEESqrtOperator/BindIEEEFloatingUnary` 为
值/错误依据，`test_pg_math.test`、`test_invalid_math.test` 和
`ieee_floating_points.test` 明定两种模式。实际输入转换归原生 binder，
INTEGER/FLOAT/DECIMAL 均得到 DOUBLE；负数在 IEEE 模式为 NaN，非 IEEE
模式报原生错误，NULL/NaN/Infinity/负零沿 native kernel，不在 LP 截断为 NULL。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 同时有 float8/numeric sqrt overload；
既有 native preparation 观察后将输出声明固定为真实 DOUBLE，LP 不沿用原
numeric overload 的结果类型，也不新增通用 NUMERIC 占位例外。显式公开 Cast
仍在 Sqrt 外层；伪造 NUMERIC 计算声明拒绝。真实 SUM 子查询的 HUGEINT 输入
保留到 provider 内部的原生转换，不先插入公开 DECIMAL bridge。

已有私有 provider 将 IEEE、kind、参数/结果完整类型、build/dialect/payload
纳入冻结定义；恢复先拒绝环境变化，再核 kernel/snapshot，入口复用相同资格。
新增 ABI/codec/analysis、clone、数值类型、两种 IEEE 模式的原生 SQL 对照、
域错误/NULL/非有限/负零、动态列/原 compiler、COALESCE 与 SUM 子查询、
显式 Cast/坏声明和参数/文本拒绝断言源码。依用户要求未编译、未运行测试或
真实 PG/PP；旧 unary-math 报告不外推新入口。其它函数/完整类型与执行认证
继续归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-quantified-predicate"></a>
#### 非直接 ANY/ALL testexpr：BOOLEAN 投影与标准 InSubquery

LP-BOUND-44 承接既有 v20 testexpr 的非直接形状。旧按序 `= ANY` /
`<> ALL` 仍沿 LP-BOUND-23 的左右分域、native ANY pair 类型算法；其它已由
`query.cpp` 分析桥包装成 BOOLEAN 行谓词的形状，LP 现在用标准
`Project(testexpr)`、`ListQuery`、`InSubquery(TRUE, …)` 表达 ANY；ALL 用
`NOT InSubquery(TRUE, Project(NOT testexpr))`，保 FALSE/TRUE/UNKNOWN 与空集
ANY=FALSE、ALL=TRUE，不把 NULL 当 FALSE 或用 EXISTS 代替三值 membership。

标准节点依据为固定 Spark 4.0.1 的 `predicates.scala::InSubquery`、
`subquery.scala::ListQuery`、TypeCoercionHelper.InTypeCoercion；核读
PredicateSuite 的 IN/NULL/empty 断言和当前节点/provider/read 合同。
固定 DuckDB 2.0.0 `bind_subquery_expression.cpp` 与 `test_any_all.test`、
`test_multi_column_mark_join_nulls.test` 是量化/NULL/空集依据；具体非直接
包装与求值位置沿本项目既有 `query.cpp` 真实 bridge，不另造 evaluator。
BOOLEAN test 内比较由已有 scalar 原生比较绑定，不能将它的比较类型误当
直接 ANY 的 TryGetMaxLogicalType。保原始 RHS 全部字段，投影只输出一个
BOOLEAN；重复/非顺序/子集槽、RHS 已准入计算和 Boolean 组合不再被裸槽门禁拒绝。

绑定 test 时区分 owner 的实际 visible 字段与 RHS 输出，owner 字段在新
Project 中成为 OuterReference，以实际 ExprId 收集 ListQuery captures；
原祖先/子查询和聚合输出仍走既有词法资格，不求值真实数据。直接单列
比较通常不沿本 BOOLEAN 行投影路径接入：bridge 的直接路径在 owner 绑定左值，
不能擅自搬到每条 RHS 行上改变 volatile、空集或错误的求值边界。无相关单列
有序比较的后继标准汇总路径见 LP-BOUND-59（下游拒绝）；直接等值量词的 total 叶子见 LP-BOUND-79，原生 total 计算左值见 LP-BOUND-86，其余仍拒绝。
没有新 wire/版本、LP 类、执行阶段、函数内核或 PP；后读边界继续拒绝未降低
的相关/存在量化子查询，不能把 LP 接线当作下游已经可执行。

新增 codec/两处前读、标准 Boolean 节点及双重 Not、独立 native SQL 三值
代数、空/NULL/真假组合、实际 owner 捕获、RHS 计算/子集与非法槽、直接比较
拒绝断言源码。对照仅将真实构造的行谓词放到有限常量 bag 中求值，未执行
原始子查询 LP。依用户要求未编译、未运行测试或真实 PG/PP；直接有序无相关子域
的后继 LP 接线见 LP-BOUND-59，等值 total 叶子见 LP-BOUND-79、原生 total 计算左值见 LP-BOUND-86；其余一般直接 ANY/ALL、
完整 owner/volatile/嵌套组合和运行资格仍归 LP-BOUND-01/07/10，父目标未关闭。

<a id="bound-sign"></a>
#### SIGN：标准 Signum 与 PG TINYINT 声明边界

LP-BOUND-43 将既有 `sign` scalar 接到标准 Signum 与 unary-math provider，
FUNC_ALIAS 保留 sign 显示名，计算身份仍为 Signum/native sign。固定 Spark
4.0.1 `mathExpressions.scala::Signum`、MathExpressionsSuite 的 signum 与
interval 主题是节点依据；固定 DuckDB 2.0.0 `numeric.cpp::SignFun/SignOperator`
及 `test_pg_math.test` 是原生依据。numeric overload 返回 TINYINT，DECIMAL
由原生 binder 转换；±0、NaN 返回 0，NULL 传播，非零按符号返回 ±1。
不采用 Spark DOUBLE/JDK signum 值域；INTERVAL 无原生 overload，仍拒绝。

固定 PostgreSQL REL_17_4 `pg_proc.dat` 的 sign 原有 float8/numeric 返回值
由既有 native preparation 观察真实类型后改写。PG 无 TINYINT OID，
`plan_adapter.c::native_apply_expression` 已保留显式 SMALLINT RelabelType。
PG 的 SMALLINT 内层描述只有在已绑定的 Signum 紧接 SMALLINT Cast 时才能对应
原生 TINYINT。不能依赖其它消费者或更外层的转换掩盖声明冲突。

条件/比较共同类型探测先认证 Signum 的冻结 provider，再返回其计算类型槽；
不编译真实子查询/aggregate 输入，也不把函数结果当 INTEGER_LITERAL。
测试 helper 的 NumericSign 改用真实 native signature，显式转换独立保留。
新增 ABI/codec/analysis、别名 clone、多 numeric 类型、NULL/NaN/Infinity/零、
原生 SQL 对照、动态列与现有 compiler、CASE/COALESCE/LEAST/GREATEST/IN、
SUM/HUGEINT 子查询、声明边界和参数/文本拒绝断言源码。依用户要求未编译、
未运行测试或真实 PG/PP；完整类型/函数和运行资格继续归 LP-BOUND-07/10。

<a id="bound-ceil"></a>
#### CEIL/CEILING：标准 Ceil 与显示别名

LP-BOUND-42 将 PG 已有 `ceil` / `ceiling` scalar 描述接到同一标准 Ceil 节点
与既有 unary-math provider。FUNC_ALIAS tag 保原调用名，绑定和 clone 后
pretty_name 仍为相应别名，func_name 和真实计算保持 ceil。两处 read/compiler
已有对应资格，未新增 LP/PP、协议、函数内核或初始化执行阶段。

实际核读固定 Spark 4.0.1 `mathExpressions.scala::Ceil` 及 MathExpressionsSuite
的 ceil 主题，保具体 UnaryMath 结构。固定 DuckDB 2.0.0 `numeric.cpp::CeilFun/
CeilOperator/CeilDecimalOperator/GenericRoundFunctionDecimalResolveTypes` 与
`test_floor_ceil.test` 是类型和值依据，`functions.json` 明定 ceiling 为 ceil
别名。无 integral overload，输入转换由原生 binder 决定，不能把整数调用
直接消去；FLOAT/DOUBLE 保浮点结果、DECIMAL 保原 width/scale0，不采用
Spark LONG/Decimal p−s+1 的计算类型。测试构造 helper 的 NumericIntegral
统一用实际 native signature；不再保 CEIL 的旧整数恒等假设。

沿 LP-BOUND-41 的 PG `pg_proc.dat` / `exprTypmod(FuncExpr)` 证据，
ceil/ceiling 的未定精度结果按 NUMERIC 类型族绑定，保留实际原生 DECIMAL 结果，
外层显式 Cast 和最终输出 Schema 强校验不变，不放宽其它函数或固定类型
不匹配。别名只影响显示，不改已冻结 provider 的 kind、输入、输出及环境身份。

断言源码对两个入口补 ABI/codec/analysis、别名/clone、多 numeric 类型、
NULL/NaN/Infinity/负零、原生 SQL 类型和值、动态 Decimal、混合 COALESCE、
通用 NUMERIC 与外部 Cast、最终类型拒绝、Scalar SUM/HUGEINT 真实输入与
子查询不提前编译，以及参数/文本类型拒绝。依用户要求未编译/运行任何
测试或真实 PG/PP；其它数学函数/完整类型与运行认证继续留 LP-BOUND-07/10，
父目标未关闭。

<a id="bound-floor"></a>
#### FLOOR：原生返回类型与 NUMERIC 声明边界

LP-BOUND-41 将 PG 已有 `floor` scalar 描述接到标准 Floor 与已有 unary-math
provider；read/compiler 的原生定义资格和恢复路径复用，无新 LP/PP、wire、
计算内核或参数求值。测试构造 helper 的 FLOOR 不再把 signed integral 当
恒等式，而由实际 native signature 提供结果；CEIL 配对接线及 helper 续接见 LP-BOUND-42。

实际核读固定 Spark 4.0.1 `mathExpressions.scala::Floor` / MathExpressionsSuite
的 floor 断言，保具体 UnaryMath 节点/child/复制等结构。计算按固定 DuckDB
2.0.0 `numeric.cpp::FloorFun/FloorOperator/FloorDecimalOperator/
GenericRoundFunctionDecimalResolveTypes` 与 `test_floor_ceil.test`：没有 integral
FLOOR overload，不能直接消去整数调用；输入转换由原生 binder 决定，
FLOAT/DOUBLE 保浮点结果（包括 native NaN/Infinity/负零），DECIMAL 返回
原 width、scale 0，不采用 Spark LONG 或 p−s+1 公式，不插 C++ 舍入器。

固定 PG 17.4 `pg_proc.dat` 有 float8/numeric 两个 FLOOR 重载；
`nodeFuncs.c::exprTypmod(FuncExpr)` 只识别 length-coercion，普通函数结果
无 typmod。FLOOR 使用 NUMERIC 类型族保留 provider 的真实结果类型。
外层显式 Cast 和最终输出 Schema 继续独立校验。直接伪装最终 38,0 而没有
显式转换的描述仍拒绝。CEIL/CEILING 见 LP-BOUND-42。

断言源码补 codec/analysis、FLOAT/DOUBLE/DECIMAL、零尺度/大数/整数、NULL/
NaN/Infinity/负零的独立原生 SQL 类型和值对照、动态 Decimal/异型 COALESCE、
Scalar SUM 的实际 HUGEINT 输入及不提前编译子查询、PG ABI 的 provisional
NUMERIC 与外部 Cast 区分、固定输出不匹配拒绝和参数/类型拒绝。依用户要求
未编译/运行任何测试或真实 PG/PP；原 unary-math 旧证据不认证本次 bound
入口。完整函数类型/输出与运行认证继续留 LP-BOUND-07/10，父目标未关闭。

<a id="bound-chr"></a>
#### CHR：Unicode codepoint 与原生整数参数准入

LP-BOUND-40 将 pg_catalog `chr` 显式调用接入既有名称准入，新增内部
Character scalar family 及一参数 `chr` 名称合同（不添加 wire 字段/版本）。
PG 17.4 `pg_proc.dat::chr(int4)` 返回 text；metadata 复用 native function
Binder，adapter 构造已有标准 Chr/provider，结果 VARCHAR。测试构造 helper
也按 integral candidate 保参数类型，不把它误归要求文本输入的字符串变换。

实际核读固定 Spark 4.0.1 `stringExpressions.scala::Chr` 和
`StringExpressionsSuite`：保独立 Unary/ImplicitCast/DefaultStringProducing
节点，计算不沿用 Spark LONG 的负数空串及低八位截断。固定 DuckDB 2.0.0
`chr.cpp::ChrOperator/GetCodepoint/ChrFun` / `test_ascii.test` 用 INTEGER
Unicode codepoint，0 保 NUL，补充平面完整保留，负数、surrogate 和越界由
原生抛 Invalid UTF8 Codepoint；无 C++ 编码器、数据 codec 或错误替代策略。

普通 integral 表达式交已有 provider 选择原生 overload，不能为普通 BIGINT
列/显式 BIGINT Cast 擅自窄化。字面量有独立的原生绑定资格：依据固定
`ExpressionBinder::GetExpressionReturnType`、`cast_rules.cpp::ImplicitCast`
和 `CastFunctionSet::ImplicitCastCost`，仅非 NULL integral Literal 用真实
INTEGER_LITERAL 类型资格查询；符合者在 LP 显式 Cast 到 INTEGER，超范围
拒绝。查询行、参数或子查询不在构造时求值，也不以字面量特例放宽一般列。

共同类型探针先恢复核验不可变 Chr provider，再发布 VARCHAR 计算类型槽；
不会把函数结果当 STRING_LITERAL 或编译真实子查询孩子。原 read/compiler/
provider 的环境、签名和恢复校验复用；没有新增 PP 或扩函数/类型全域。
断言源码包含 ABI/codec/analysis、标准节点、NUL/Unicode/NULL/非法值的原生
SQL 对照、宽字面量与 typed BIGINT 的区分、动态列编译、错误参数/类型、
混合 COALESCE 拒绝和子查询输入 IN 的 metadata 路径。依用户要求未编译/
运行测试或真实 PG/PP；完整表达式/类型/输出及运行认证继续留 LP-BOUND-07/10，
父目标未关闭。

<a id="bound-ascii"></a>
#### ASCII：已有标准节点的 PG bound 入口

LP-BOUND-39 将 PG pg_catalog `ascii` 显式调用加入既有名称准入，并登记
一参数 `ascii` scalar contract，复用 text-measure 的 INTEGER metadata 边界。
Adapter 只接 VARCHAR 实际孩子，直接构造标准 Ascii 并调用已有 string-unary
provider；返回本来就是 INTEGER，不额外套 Length 的 BIGINT→INTEGER Cast。
共同类型探针仅恢复核验该 provider 的类型槽定义，以实际 INTEGER 计算类型
参与异型 CASE/COALESCE/LEAST/GREATEST/IN，不编译真实子查询孩子。
两处 read 与 compiler 已支持该原生 provider，本项无需新增 LP/PP、协议版本
或计算内核。CHR 及其它函数的 PG 接线不由本项开放。

实际核读固定 Spark 4.0.1 `stringExpressions.scala::Ascii` 与
`StringExpressionsSuite` 的 Ascii 断言、PG 17.4 `pg_proc.dat::ascii(text)`
(int4 返回)，以及固定 DuckDB 2.0.0 `ascii.cpp::AsciiOperator/ASCIIFun` 和
`test_ascii.test`。语义为首个 Unicode codepoint（含补充平面），空串 0，
NULL 传播，不是首个 UTF-8 字节。无 C++ 字符解码器或自定非法 UTF-8 修复；
原 provider 保输入/结果类型、NULL事实、内核/快照和绑定环境的恢复检查。

断言源码补 ABI/codec/analysis 的 INTEGER 与 Unicode 字段、标准节点、
空串/NULL/组合字符/补充平面、动态列编译与行输入 NUL、独立原生 SQL 对照，
异型消费者及 scalar-subquery 输入的元信息路径，以及零/多参和直接
INTEGER/BLOB 输入拒绝。预期来自固定源码与原生 oracle，
不是本次实际运行结果。依用户要求未编译/运行测试或真实 PG/PP；完整函数
注册/类型/非法编码域与执行认证仍留 LP-BOUND-07/10，父目标未关闭。

<a id="bound-greatest"></a>
#### GREATEST：独立标准节点与最大值原生绑定

LP-BOUND-38 补固定 Spark 4.0.1 `arithmetic.scala::Greatest` 的具体节点，和
Least 并列于 `least.hpp/.cpp`：n-ary 孩子、全孩子可空才 nullable、foldable、
类型诊断、复制/Trace/参数身份及 canonical 只收集同类 Greatest；不能把
嵌套 Least 当作同类展开。固定 ArithmeticExpressionSuite 的 `function greatest`
实际覆盖整数、字符串、NULL、浮点及宽度边界；TypeCoercionHelper 的 Greatest
分支与无字符串提升的原 finder 调用已逐项对照并承接到已有 C++ helper。
不移植 Spark JVM 值比较/代码生成，局部计算仍归 DuckDB。

PG 已有 MinMaxExpr → `greatest` scalar 描述。adapter 复用 extremum 的
原生共同类型/显式 Cast，并保 GREATEST 结果及内部 SUM/HUGEINT；单参数用
已绑定同型 Cast 保计算类型和单次输入求值，不能重新获得 literal 的转换/
窄化资格。多参数发独立标准 Greatest，两处 read 和 compiler 认证该节点。

固定 DuckDB 2.0.0 `least.cpp::GreatestFun/GetLeastGreatestFunctions<GreaterOp>/
LeastGreatestResolveTypes/LeastGreatestFunction` 和 `test_least_greatest.test`、
`least_greatest_types.test` 是共同类型、最大值、NULL skip、原向量单参分支及
内核资格依据。原 provider 提炼为按固定 builtin 类型实例化的私有模板，
LeastFun/GreatestFun 分别核 system.main 中对应 internal family 的完整
callbacks/properties/signatures，再允许 resolver；核真实返回类型、原始槽序
和重绑语义事实。两个节点只复用同形 type-only 事实（NativeGreatestBinding
为别名），具体类始终拥有运算身份，不靠函数字符串或共享事实把两者等同。

准入与 LEAST 相同：plain complete scalar、非 nested/alias/annotation；
VARCHAR 无显式或默认 collation。INTEGER 的源 canonical gather/order 已接，
其它已绑定域保序/分组；未扩通用优化重排、V2 pushdown、PP、wire 或依赖。
DuckDB 的向量 NULL、NaN、比较、sort-key state、内存及异常均保原生职责。

断言源码补 codec/analysis、混合宽度、DECIMAL/FLOAT/DOUBLE/NaN、Unicode/
日期时间/UUID/BLOB、全 NULL、动态列、原生 SQL 对照、single/nested singleton
绑定分类、SUM 宽类型、复制/canonical 同类与跨类反例；engine 夹具另覆盖
伪造 builtin resolver 在调用前拒绝、恢复后可用、native 事实失效，原 coercion
夹具补 Greatest 的真实列槽/NULL/原生批次路径。依用户要求未编译/运行任何
测试或真实 PG/PP，不能以 LEAST 旧证据认证新节点。完整类型与执行认证继续
留 LP-BOUND-07/10，父目标未关闭。

<a id="bound-least"></a>
#### LEAST：原生共同类型与标准 n-ary 节点

LP-BOUND-37 接 PG 既有 MinMaxExpr/`least` 描述到标准 Least。实际核读固定
Spark 4.0.1 `arithmetic.scala::Least` 与 ArithmeticExpressionSuite 的 NULL/
类型/nullable/n-ary 断言，保大于一个孩子的节点合同、全 NULL 才 nullable、
孩子身份及 native binding。DuckDB 2.0.0 `least.cpp::LeastGreatestResolveTypes/
LeastGreatestFunction` 与 `test_least_greatest.test`、`least_greatest_types.test`
规定共同类型、NULL 跳过及各原生内核；单参数直接引用原向量，故 adapter
用已绑定同型 Cast 包装该实际孩子，保计算绑定类型；不把函数结果重新当作
字面量，也不伪造第二次求值或放宽标准 Least 的参数个数校验。

异型参数复用已存在 native function-argument common-type 查询并显式 Cast；
已经同型的实际计算结果直接保留，不把整个参数表达式拿去提前求值。原生
provider 从 INTEGER 扩至 plain、complete、非 nested/alias/annotation 的同型
标量：仍在调用 bind callback 前核 system.main.least 的 internal 标记及完整
family/callbacks/properties/signatures，之后核真实结果类型与所有原始槽。
DuckDB 的 sort-key fallback/local state 也由其绑定和执行器拥有，没有增加
C++ 比较内核、数据 codec、PP 或 wire。VARCHAR 要求无显式 collation、空
默认 collation，未资格域仍明确拒绝。恢复按当前 arity/环境重绑并核事实。

新增原生域只获计算资格，不自动扩大 canonical 等价证明：已绑定 INTEGER
沿原源 FIFO flatten/stable ordering；其它已绑定类型用普通逐孩子 canonical
复制，保参数顺序与分组，避免以计算可绑定就推断浮点 signed-zero 等选择/
重排等价。原未绑定 Spark 节点的 canonical 行为不变。原 INTEGER 常量限值
规则不扩成其它类型。实际 SUM/HUGEINT 穿过 Least，公开 NUMERIC 桥仍在最终
边界；条件共同类型探针识别其为实际计算结果。

断言源码覆盖单参数、mixed INTEGER/BIGINT、DECIMAL/FLOAT/DOUBLE/NaN、
Unicode/DATE/TIME/TIMESTAMP/UUID/BLOB、全 NULL、动态列及显式 Cast、嵌套
singleton 的 VARCHAR 拒绝与整数不窄化、环境
拒绝、codec/analysis、SUM 宽类型和非 INTEGER canonical 保序。原 engine
INTEGER 测试保留；原 DOUBLE 拒绝断言依据新增固定原生资格改为绑定/值断言，
不沿用旧报告认证新制品。依用户要求未编译/运行测试或真实 PG/PP。GREATEST
标准节点及入口另见 LP-BOUND-38；完整类型与
执行认证继续归 LP-BOUND-07/10，父目标未关闭。

<a id="bound-nullif"></a>
#### NULLIF：标准 replacement 节点与左参数结果类型

LP-BOUND-36 补固定 Spark 4.0.1 `nullExpressions.scala::NullIf(left,right,
replacement)` 的主构造节点：继承 RuntimeReplaceable/InheritAnalysisRules，
真正树孩子仅 replacement，原始左右参数用于 parameters/SQL/身份/JSON 与
Trace；替换孩子保原参数，canonicalization 沿 replacement。本次入口是已绑定
LP，不新增 Spark unresolved initializer、ALWAYS_INLINE_COMMON_EXPR 配置或
With 的执行降低；显式 With replacement 仍受已有未降低表达式门禁。

PG 已有 NullIfExpr → `null_if` 描述与二参数合同，复用 wire 和 native Binder
元信息。adapter 将原参数留在标准节点，并按固定 DuckDB 2.0.0
`default_functions.cpp` 的 `nullif(a,b) AS CASE WHEN a=b THEN NULL ELSE a END`
构造标准 If/EqualTo/Literal：比较分支复用 [PG 比较类型绑定](#pg-comparison-binding)
和显式 Cast，返回分支保原左参数类型，不把 equality 的共同类型误作结果类型。
NULL 条件由 CASE 当未满足，NULL/NaN/错误及实际向量执行归 DuckDB；不套用
Spark 默认 With 共享求值策略，不承诺 volatile 左参数只求值一次。

两处 read 校验标准 replacement 的实际树；compiler 复用现有 CASE/比较/
Cast 路径，不增加 PP、通用 callable 准入或协议字段。条件共同类型探针将
NullIf 当实际计算结果，避免把孩子中的 literal 类型当作结果。Scalar SUM
的实际 HUGEINT 继续穿过 NULLIF，既有公开 DECIMAL(38,0) 桥仅留最终边界；
显式业务 Cast 保留，左参数 annotations 未资格域明确拒绝。

依据实际核读上述固定 Spark 节点和 RuntimeReplaceable/With 合同、固定 DuckDB
macro 及 `test/sql/function/generic/test_null_if.test`（嵌套、字符串、子查询）。
固定 Spark NullExpressionsSuite / RewriteWithExpressionSuite 已核读相关结构，
其中没有专门 NullIf case，未将其算成 NullIf 执行证明。新增断言源码覆盖
codec/标准包装/复制与替换、INT4/BIGINT/DOUBLE/DECIMAL、Unicode/NaN/NULL、
VARCHAR/整数比较保左类型、动态列编译、转换错误、COALESCE 消费、scalar SUM
内部宽类型和分析元信息。入口单测已验证标准替换节点及比较类型，PG 标量用例已核对
含 NULL 的列值和异型整数比较结果。完整函数与类型、单次求值配置和执行认证
仍归 LP-BOUND-07/10。

<a id="bound-sample-admission"></a>
<a id="bound-sample-bernoulli-proposal"></a>
#### Sample：v27 BERNOULLI 来源接线（LP-BOUND-96，运行未验）

固定 Spark 4.0.1 `basicLogicalOperators.scala::Sample` 与 RandomSampler 的标准
lower/upper/withReplacement/seed/child、Double fraction、1e-6 容差、输出与
replacement 上界合同已由本地 Sample 承接。本单元将 PG mapped foreign-table
BERNOULLI 接入该标准节点，不扩展 PP 或移植 PG 采样执行器。

固定 PG REL_17_4 原本在 transformFromClauseItem 拒绝所有 foreign TABLESAMPLE，
因此 adapter 单独加字段不能接实际入口。现有 portal-engine patch 增加窄
external_tablesample_hook：普通 PG 表/物化视图/分区表保原检查和转换；foreign
只有安装的回调允许时才继续，并在 GetTsmRoutine 前按 relation ID 与固定
F_BERNOULLI（pg_proc.dat OID 3313）认证 mapped 来源/方法。SYSTEM/自定义方法和
未映射 foreign 来源在执行 metadata handler 前拒绝；权限、RLS、来源和原函数
权限检查仍沿既有链，callback 冲突明确拒绝。

获准 foreign 来源的控制表达式经 transformExpr 保原类型和显式 Cast，不执行
PG TSM 的 FLOAT4 百分比或 FLOAT8 种子转换，避免 parse-analysis 丢精度。未知
类型控制按百分比 DOUBLE / 种子 NUMERIC 推导，已声明外参保原公共类型。
PG 补丁 SHA 已由原 bootstrap/component identity 纳入依赖身份；未来消费本改动
需要正式入口准备匹配的 PG，旧已构建依赖不具备新回调，本轮未准备或构建依赖。

v27/composition 19 在来源 occurrence 保唯一 BERNOULLI 方法、percentage owned
表达式和 optional repeatable。可与既有递归/lateral/
切片组合；ABI 与缓存签名核对控制结构及种子是否存在，参数值可变。描述只允许
base source，不允许派生/VALUES/generator/工作表伪装采样输入；控制不能引用
本地/外层行、子查询、聚合、窗口或内部输出 marker。未知函数沿已有准入拒绝。

原生独立控制 Binder 在空行作用域保完整表达式、先确认所有控制 foldable，再由
DuckDB 原生 evaluator 求常量；百分比按 DOUBLE 有限 [0,100] 认证，种子采用固定
DuckDB PEG TransformSampleSeed 的 idx_t 转换，NULL/非法范围/非恒定控制拒绝，
optional_idx 的保留缺省值明确拒绝。采用固定 SampleOptions/TableRef sample
表达原生绑定 AST，显式 REPEATABLE 同时保 seed/repeatable；schema-only 分析
不求控制或消费随机数，不能将参数 NULL 占位当执行 NULL。

LP 在真实 source 和 occurrence alias 之间构造 Sample(0,percentage/100,false,
seed,child)，因此采样位于 WHERE/Join/聚合之前并保 child 字段身份。缺省种子
只在每次 native LP 构造时取 DuckDB RandomEngine::Get 的一次 NextRandomInteger，
描述/cache/Describe 保缺省；显式 0 与缺省分开，完整 idx_t bits 用 memcpy 保进
标准 int64 seed。同一节点复制保字段与种子；不新建随机状态权威或执行阶段。
当前 read Before/analysis 对 Sample 给出具名 unsupported 诊断，0/100、空消费者
也不绕过实际控制准入；没有 Sample PP/Task 资格，不声称已执行采样。

依据实际核读 Spark 固定节点、PG parse_clause/bernoulli/system/tablesample 回归、
DuckDB 2.0.0 PEG/BoundFunctionExpression foldability/SampleOptions/plan_sample 和
same_seed_same_sample.test；只采用行采样关系语义，不承诺随机序列与 Spark 或
PG 的行集合一致。断言源码覆盖 当前 codec/ABI/缓存签名、0/25/100、缺省与
显式种子/复制、NULL/越界/行引用、分析占位、PG descriptor 与 SYSTEM/下游拒绝。
按用户要求未编译、运行测试或 SQL；完整方法、类型和执行仍未认证，父目标未关闭。

<a id="bound-substring"></a>
#### SUBSTRING：标准三元节点与原生文本切片

LP-BOUND-35 补固定 Spark `stringExpressions.scala::Substring` 的三元永久节点、
输入类型检查、孩子替换/身份/Trace 和标准 NULL/foldable 结构；计算不移植
UTF8String/ByteArray/Java codegen。PG 已有 text substring 的显式及 SQL
`FROM/FOR` 描述，复用原 wire/元信息准入，不增加字段或协议版本。
Adapter 将有符号整数控制显式 Cast 到 BIGINT；二参调用补 BIGINT
`4294967295`，依据固定 DuckDB `SubstringFunction` 的省略长度分支，而非
Spark 的 INT32_MAX。三个真实孩子保留，构造 LP 不提前求值。

值/错误采用 DuckDB 2.0.0 `substring.cpp::SubstringStartEnd/SubstringUnicode/
SubstringFunction/SubstringBind/SubstringFun`：零起点占一个位置、负长度向前
取、负起点从末尾算、UTF-8 按码点，NULL 传播；控制越支持范围由原生报错。
这与 Spark 的零起点、负长度和 int4 控制语义有意不同。实际核读固定 Spark
`StringExpressionsSuite::Substring` 与 DuckDB `test_substring.test`、
`test_substring_utf8.test`、`test_substring_oob.cpp`，不以概念近似代替源码。

物理重载声明要求空默认排序规则，核对 system.main 内部 family、全
callbacks/properties/signatures 和 VARCHAR/BIGINT/BIGINT 槽；恢复重绑比较
快照，再核原生根形状。标准节点和两处 read/compiler 均要求该证明，同名
通用 callable 不获资格。仅 plain VARCHAR、无 annotations/alias/collation、
空 default_collation；固定 DuckDB family 无 BLOB 签名，BLOB/regex substring
及其它非整数控制明确拒绝，不擅自加 binary 内核或 connector pushdown。

断言源码包含 codec、标准节点、int4/int2 显式 Cast、二参默认、零/负/Unicode/
NULL/边界错误、动态列编译及替换、原生 SQL 对照、同名伪造拒绝和环境变化；
analysis 断言保 VARCHAR 元信息。编译时填入已验证模板的三个真实参数，保留原有求值顺序。全集函数/类型与执行认证继续
留 LP-BOUND-07/10，父目标未关闭。

<a id="bound-like"></a>
#### LIKE/NOT LIKE：固定字符与完整 ESCAPE 表达式

LP-BOUND-34 接既有 `like` / `not_like` 的二/三参数 bound 描述。缺省反斜杠和
单字节 ASCII Literal ESCAPE 复用标准 `Like` 与原生 provider；NOT LIKE 用
标准 `Not` 保三值逻辑。空/NULL/动态或非 ASCII ESCAPE 不能塞进 Spark 的
固定 Char 字段，故用已有标准 `ApplyFunctionExpression` 保存全部三个孩子，
仅绑定固定 DuckDB `like_escape` builtin，再由同一 Not 表达否定。没有新增
LP 类、wire 字段/版本、regex 内核、PP 或通用 UDF 准入。

固定 ESCAPE、动态 ESCAPE 和 MultiLike 的单项匹配都经同一张物理表选择内核。MultiLike 的否定匹配使用 `not_like_escape`；普通 NOT LIKE 仍使用外层 Not。
动态 ESCAPE 的内部私有类别标记只能由专用工厂发布。绑定及恢复核对 system.main 内部目录、完整 builtin
callback/properties/signature、BOOLEAN 结果和三个 VARCHAR 原始槽；两处
read validator 只接受该私有证明。原通用 scalar factory 即使绑定同名函数也
不获此 read 准入。原 generic callable 的其它绑定/恢复路径不变。
输入仍要求 plain VARCHAR、无注释/alias/collation，default_collation 为空；
恢复重绑和快照检查保留环境约束，不提前求值模式、escape 或子查询。

实际核读固定 Spark 4.0.1 `regexpExpressions.scala::Like` /
`expressionToEscapeChar`（只接受单字符字面量）及 `RegexpExpressionsSuite`；
动态形状采用同版本 `ApplyFunctionExpression.scala` 的真实参数/类型/NULL/
foldable 结构，不移植 InternalRow 或 JVM 执行。值/错误依据 DuckDB 2.0.0
`like.cpp::GetEscapeChar/LikeEscapeFunction/LikeEscapeFun` 的原生三参执行和
`test_like.test` / `test_like_escape.test`：空 escape 与 NUL byte 不同，NULL
返回未知，多字节 escape 及被访问到的尾 escape 由原生报错，提前失配可为
FALSE，不能预先扫描模式统一抛错，也不沿用 Spark Java regex 限制。

断言源码含默认/ASCII 标准 Like、空/NULL/动态三参、UTF-8、非法 escape/
尾模式/提前失配、NOT、行输入替换后的 NUL/空 escape 独立 SQL 对照、
BOOLEAN metadata 与 ABI 缓存签名、同名 generic factory 拒绝和环境变更。
ILIKE/RLIKE、完整 collation/
函数/类型及运行认证继续留 LP-BOUND-07/10，不据此关闭整个 regex 家族。

#### LP 描述的单一当前布局（源码已修正，未运行）

NativeQuery 已删除查询版本字段、内层版本号、功能选版及历史解码分支。所有当前字段
始终编码；可选值用存在标记或零长度表示。PG adapter、缓存签名和原生入口直接
检查语义字段。下文历史单元的 vNN 名称只标识开发批次，不代表仍支持对应 wire。
原生片段、Statement 和分析包装各自合同没有因此扩展。不扩 PP；只做源码自查和
独立静态审查，未编译、运行测试或 SQL。

LP-BOUND-10 的共享 PG 描述断言 `pg_native_query_checks.py::assert_composition`
校验当前 LEMO 查询与 composition 标识、两项 envelope，以及 relation/block/root、
inputs/projections 数量。查询描述不再携版本号或按功能选择布局；helper 不维护版本
矩阵，仍只是局部结构断言，不冒充完整 codec/语义验证。

`test_native_query_oracle.py` 补当前头、错误标识、额外载荷、空 payload 和坏 root
断言源码。仅覆盖 helper 合同的描述片段不声称通过生产解码。未运行 tooling 或
真实 PG 场景，也未编译；完整语义与组合证据继续归 LP-BOUND-10。

<a id="bound-total-leaf-quantifier"></a>
#### 直接 = ALL / <> ANY 的 total 叶子（LP-BOUND-79，运行未验）

本项补现有 v20 单列直接量词：左侧绑定后必须是 Literal 或本 owner 的实际
AttributeReference，左右实际 native 类型相同且 ANY pair-type 不再转换。
类型须完整、无 alias/嵌套/注释；VARCHAR 无显式或默认 collation。绑定实际行比较后
再确认两侧没有 Cast。该初始子域的普通计算/显式 Cast 后继仅在 LP-BOUND-86 的实际原生 total 证明下放行；
左侧子查询、祖先 OuterReference、异型比较和未证明的计算仍拒绝，不以 deterministic/foldable 代替 total 证明。

复用 LP-BOUND-44 的标准 Project/ListQuery/InSubquery：<> ANY 将不等行谓词与
TRUE 做三值 membership；= ALL 对等值行谓词内外各加 Not。NULL 不当 FALSE，
空集分别返回 FALSE/TRUE，重复 RHS 行不改变真值。owner 叶子按实际 ExprId 变成
OuterReference，RHS 原有的相关捕获继续由 ListQuery 收集。叶子读取没有抛错或
易变计算，且比较无转换，因此搬入 RHS 行内不改变可观察的左值求值；并不承诺一般
左表达式可逐行求值，也没有把直接量词套到仅适用有序比较的极值汇总。

固定 DuckDB 2.0.0 的 `plan_subquery.cpp::IsExtremumRewriteValid` 只准有序比较，
其余 ANY 的 MARK join 保 TRUE/FALSE/NULL；`bind_subquery_expression.cpp` 保
ANY pair-type。核读 `test_scalar_any_all.test`、`test_uncorrelated_all_subquery.test`、
`test_uncorrelated_any_subquery.test`、`test_correlated_any_all.test` 的等值/不等值、
NULL、空集及捕获案例。固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
的 `predicates.scala::InSubquery`、`subquery.scala::ListQuery` 与 PredicateSuite
承接标准节点/NULL 合同。这里沿既有 Boolean 包装适配其有限 total 子域，未移植
DuckDB MARK 物理算子；不新增协议、LP 类、执行阶段、缓存或 PP。

`total_leaf_quantified_lp_ingress` 断言源码覆盖 codec/两处前读、双重 Not、
无 Cast 比较、owner 捕获身份、NULL 左值、七种空/NULL/相等/不等/重复 bag 的
独立真值及原生 SQL 对照、计算/显式 Cast/异型拒绝和后读拒绝。对照只在构造的
Boolean 公式中替换有限行值，不执行原子查询 LP；依用户要求未编译、未运行测试。
完整类型、复杂 owner/相关/嵌套组合与执行仍归 LP-BOUND-01/07/10，父目标未关闭。

<a id="bound-ordered-quantifier"></a>
#### 无相关 RHS 的有序 ANY/ALL（LP 入口已验证，下游仍有限制）

LP-BOUND-59 接现有 v20 描述的单列直接 `<、<=、>、>= ANY/ALL`，采用固定
DuckDB 2.0.0 `plan_subquery.cpp::IsExtremumRewriteValid/PlanExtremumRewrite`。
ANY 的大于类取 MIN、小于类取 MAX；ALL 先按原生规则否定比较符号，再在结果外 Not。
对 RHS 保原生 MIN/MAX、COUNT(*)、COUNT(value) 三个汇总，不把所有 NULL 当空集，
也不把量词改成简单 EXISTS。CaseWhen 依次判断总数 NULL、总数为零、已按 native 比较域转换的左值 NULL、
实际比较成功、总数大于非 NULL 数，最终 FALSE；空集在左侧普通计算前返回。
原生源码可在不同分支使用左表达式副本，本项不引入“左侧一律先算一次”的新规则。

使用标准 Aggregate/CaseWhen/ScalarSubquery/WithCTE/Def/Ref。DuckDB 在原生计划中
用 CrossProduct 携带三列；本 LP 表达式入口用已有 mandatory lexical CTE fence 保留
一份 RHS Aggregate，三个单列 ScalarSubquery 读取同一个定义，避免三次展开 RHS。
每个表达式 occurrence 新建定义和引用字段身份，既有 materialized CTE 先于这些
依赖消费者包入同一词法 WithCTE；不跨 owner 或不同 occurrence 合并，也不添加运行时
缓存/执行实现。这是表达式入口的结构适配，不声称直接移植 DuckDB 物理算法或有性能收益。

按实际 native ANY pair-type 选择比较域，原生 aggregate 的真实返回类型再 Cast 到
该域；MIN/MAX 和 COUNT(value) 输入仍为原始 RHS 值。限无 alias/嵌套/类型注释的
完整标量类型，VARCHAR 必须无显式或默认 collation；未证明的排序内核不冒充可用。
外部捕获检查递归进入 RHS 子查询，拒绝对当前或祖先 owner 字段的依赖，不把 RHS 内部
自己的局部相关误当作外部捕获。左侧限已准入的确定性标量或实际组/窗口结果槽，
含子查询或易变计算者仍要求完整 owner staging，不据此放宽。既有 IN/NOT IN 与
非直接 Boolean test 路径不改；等值量词 total 叶子见 LP-BOUND-79，原生 total 计算见 LP-BOUND-86，相关有序 total 左值后继见 LP-BOUND-87，其余直接比较、tuple 和完整类型继续归 LP-BOUND-01/07。

现有 read Analyzer 仍拒绝该 WithCTE/子查询组合，不扩 PP 或执行准入；LP 构造本身
不受 PP 缺失阻止。没有新增 wire/ABI 字段或版本，没有新增执行阶段或恢复状态。
固定 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`cteOperators.scala`、`subquery.scala`、CaseWhen/Aggregate 合同及现有 materialized fence
由既有标准节点承接；DuckDB 的 `bind_subquery_expression.cpp` 保 pair 类型、
`plan_subquery.cpp` 保极值/空/NULL/ALL 机制，`test_any_all.test` 保量词真值依据。

新增 `ordered_quantified_lp_ingress` 断言源码覆盖八种方向/量词、三个私有汇总槽、
共享定义和独立 occurrence、fence 不内联、codec、空/NULL/混合 RHS 的公式与原生量词
独立对照，以及空集跳过 NULL/可出错左值、相关/其余量词的原拒绝及下游拒绝；相关有序 total 左值后继见 LP-BOUND-87。
公式检查仅替换汇总结果后求值，不执行原 LP/CTE/PP。比较类型的独立验证见[子查询绑定](#bound-in-subquery-types)。
复杂 owner/volatile/多列、完整类型与优化执行仍未闭合，不据此关闭父问题。

<a id="bound-pg-lp-gaps"></a>
<a id="bound-additive-calendar-range"></a>
#### 日历 RANGE 的固定加减取负树（LP-BOUND-109，源码已接，运行未验）

既有 CalendarOffset 已描述 add/subtract/negate，原 LP 仅准入 finite literal/NULL。
现复用标准 Add/Subtract/UnaryMinus 和固定原生算术 Binder/evaluator，逐层得到真实
INTERVAL Literal；不新增协议、版本、LP 类、阶段或 PP。与固定叶子一样，最终
非 NULL 偏移的 months/days/micros 必须全部非负，PRECEDING 再用原生取负；混合符号
最终值仍不凭 30 天比较猜方向。原 ORDER±offset 逐端资格和实际类型、DESC、NULL
排序、EXCLUDE、端点 NULL 的下游拒绝继续保留。

固定 DuckDB 2.0.0 的 AddOperator(interval_t)、SubtractOperator(interval_t) 分别检查
INT32 months/days 和 INT64 micros，NegateOperator(interval_t) 逐分量调用 checked
negate。适配器仅按这些固定内核的边界证明每次运算不会溢出，实际结果全部由原生
内核计算；不在 host 拼出 interval 结果、不归一月份/天/微秒。每层检查之后才求值，
不能用“溢出后相减能抵消”的最终值放行；两个孩子都先认证，NULL 不能掩盖未证明
的危险子树。复用现有有界深度/规模，scale/divide、infinity 和未证明的树继续拒绝。

实际核读固定 DuckDB add.cpp/subtract.cpp/arithmetic.cpp 的上述内核，以及
interval/test_interval.test 的月份/天加减、test_interval_addition.test 的日期月历、
test_interval_negation_overflow.test 的最小值拒绝；固定 Spark 4.0.1
29434ea766b0fc3c3bf6eaadb43a8f931133649e 的标准帧/算术节点继续沿用。
采用 DuckDB INTERVAL 运算语义，不移植其执行器或泛化为通用日期求值层。

测试源码扩展原 calendar_range_window_lp_ingress：加/减/取负/嵌套/NULL、MIN-MIN
归零、DATE/TIMESTAMP、双端/DESC、各分量溢出及空域下的危险中间值拒绝；PG 描述
补加减/取负/NULL 树。仅静态检查和独立审查，未编译、准备依赖、运行测试或 SQL。
一般日历树、初始化、类型/组合与执行仍归 LP-BOUND-09/10，父问题未关闭。

<a id="bound-navigation-constant-frame"></a>
#### Lead/Lag 的无可观察效果帧控制（LP-BOUND-108，源码已接，运行未验）

原入口一概拒绝 navigation 的帧偏移。现复用 LP-BOUND-89 的原生常量证明，
准入 ROWS/GROUPS 的非负、非 NULL 固定计数、范围安全整数 Cast 与原生证明为
foldable/consistent/非 volatile/不抛错的常量树；两端各自检查，保 signed BIGINT 域。
GROUPS 偏移须有 ORDER，原帧边界结构也校验。不具这些证明的动态、NULL、负值、
可抛错控制以及 RANGE/calendar 初始化继续拒绝，不能删掉其求值或错误事实。

控制通过同一真实 native Binder/evaluator 认证后没有剩余可观察初始化效果。
仅 Lead/Lag 取值可忽略用户 frame，LP 保其标准 offset-only required frame；不附加
无用途的 Window/DenseRank、不新增初始化节点、协议/版本、阶段或 PP。

已核读固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
Lead/Lag/FrameLessOffsetWindowFunction 合同及现有 native 适配；其专用帧保留。
PG 17.4 nodeWindowAgg.c 在首轮 WindowAgg 中计算 start/endOffset，检查 NULL 和负值，
因此不能因函数忽略帧而抹去一般控制的初始化。固定 DuckDB 2.0.0
bind_window_expression.cpp 绑定真实边界，window_executor.cpp 注册 StartExpr/EndExpr
求值；本项仅采用共同无错误、无副作用的常量域，不移植任何执行器或状态机。
采用的是已有常量资格服务，未核读全部导航/窗口执行路径，运行语义未认证。

新增两函数×两单位×空/非空输入×两控制载体的 codec→LP 与单 Window/required-frame
断言源码，动态字段与 abs(INT64_MIN) 拒绝；既有 NULL/负数拒绝断言改为实际资格
错误位置。PG 描述加入固定/COALESCE/显式 Cast 及 BIGINT 极值。依用户要求未编译、
准备依赖、运行测试或 SQL；一般初始化、剩余帧/类型/组合及执行仍留 LP-BOUND-09/10。

<a id="bound-ordinal-ancestor"></a>
#### Ordinal LATERAL 的祖先字段（LP-BOUND-107，源码已接，运行未验）

复用当前单布局的 parent、外部引用深度及输入 lateral/ordinality，不增加字段或版本。
PG raw RTE_FUNCTION 的单整数 series 及 ROWS FROM WITH ORDINALITY 允许已有普通纯
参数引用合法祖先；不再用独立 PG walker 或 DTO 入口把全部祖先引用一概拒绝。
当前普通 Column 仍按本层 Join 树的真实左前缀检查；OuterReference 的孩子属于
祖先，由原有签名/深度/完整 owner 图校验，不能把它误当作本层同 relation ID。

LP Builder 复用已绑定的真实祖先字段。OuterReference 是 leaf，转换当前前缀
Attribute 时不会再包裹或重绑它；内层 LateralSubquery 的祖先捕获保持 outer，
到其声明层才成为普通 outerAttrs 字段。已有捕获 helper 排除右子树内部生产的
字段，按实际 ExprId 去重，不依赖相同名字。单路 Generate 及多路 ordinal zip
仍使用原标准节点组合；类型、NULL padding、公开统一 ordinal 和 LEFT 扩展不变。

源码依据：固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
的 LateralJoin/OuterReference 及 ResolveSubquerySuite；其测试明确保留跨两层
lateral 外部字段访问的未支持例，本项采用标准节点表达，不宣称逐字继承该限制。
方言采用固定 DuckDB 2.0.0 bind_subqueryref.cpp 的相关字段移交、
Binder::MoveCorrelatedExpressions/MergeCorrelatedColumns，以及 range_function_lateral.test
的关联范围函数/NULL/连续字段合同。PG 17.4 parse_clause.c 的函数 lateral 作用域、
prepjointree.c::preprocess_function_rtes 和 rangefuncs.sql 的 ordinality 合同已核读；
不迁入其 executor 或函数求值。没有新 PP/Task，现有 analysis-only 和 After 拒绝保持。

新增完整父图的一至三层深度、单/多函数、INTEGER/BIGINT、LEFT、局部+祖先同名字段、codec/Describe/
实际捕获身份断言源码，以及非法父层 self、RIGHT/FULL、缺 LATERAL 的拒绝断言。
PG 原祖先拒绝例改为描述准入，另加局部/祖先混合与多函数输入；未编译、准备依赖、
运行测试或 SQL。任意 SRF/类型、其它参数域及执行仍归 LP-BOUND-02/03/07/10。

<a id="bound-window-exclusion"></a>
#### Window EXCLUDE 的帧合同（LP-BOUND-106）

PG 已有 `NativeQueryWindow.exclusion` / ABI / 当前单布局 wire，原 adapter 已保留
CURRENT ROW、GROUP、TIES；本单元不新增描述字段、版本或 PP。
在标准 `SpecifiedWindowFrame` 上追加默认 NoOthers 的最小方言属性，默认 Spark
合同不变。属性参与相等/哈希、SQL/JSON、普通复制、边界换子、原生比较重绑和
RANGE 类型转换；不把排除实现成聚合后减值，避免 NULL、空帧、非可逆聚合和 peer
语义丢失。既有原生 window Binder 将属性交给 DuckDB 的 WindowExcludeMode。

现已准入的固定 ROWS、GROUPS 和冻结 RANGE（含既有合格日历叶子）保留排除模式。
GROUPS 继续用 DenseRank→DECIMAL(38,0) RANGE；同序 rank 相等当且仅当原 ORDER 是 peer，
所以 GROUP/TIES 使用同一 peer 域，辅助 DenseRank 自身不带排除。
排名/NTILE 沿 PG prosupport 归一化，通用 Analyzer 必需帧比较也包含排除属性；Lead/Lag 沿原 offset-only fake frame，不把用户
排除属性附到这些不消费帧的函数上；手工伪造的排除排名/offset 帧明确拒绝。
InferWindowGroupLimit、LimitPushDownThroughWindow、OptimizeWindowFunctions 及 read/既有执行入口
候选拒绝检查保守限定 NoOthers，未证明的优化不应用，原始 Window 仍可保留。

上游依据：Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e`
的 `windowExpressions.scala::SpecifiedWindowFrame` 没有 EXCLUDE，保留其默认节点与
边界合同；排除属性是 DuckDB 方言所需扩展。已核读 DuckDB 2.0.0 固定源码的
`window_aggregator.cpp::InitSubFrames`、`test_window_exclude.test_slow` 和
`test_value_exclude.test`，以及 PG 17.4 `nodeWindowAgg.c` 的帧成员/peer 排除检查。
采用其 CURRENT ROW 去本行、GROUP 去全部 peers、TIES 保本行去其它 peers 的合同；
不移植执行循环或另写状态内核。未核读其全部窗口执行器，不宣称全部迁移。

帧身份/复制/比较绑定、规则守卫、三单位×四模式×五函数的 codec→LP→原生绑定及
PG 描述断言源码已补，完整矩阵尚未验证。分区 COUNT 的 GROUPS EXCLUDE TIES 已按
[LP-BOUND-55](#bound-groups-window) 验证。其他动态初始化、复杂日历、类型和组合的
执行验收归 LP-BOUND-09/10。

<a id="bound-dynamic-ties-decision"></a>
#### 动态 WITH TIES：独立适配后续项（LP-BOUND-04）

当前已确认先逐项 1:1 翻译 Spark 非 streaming LP，范围与清单归
[LP owner](catalyst-logical-plan.md#全量-lp-翻译范围与逐项清单)。不新增 FetchWithTies
或计数初始化执行阶段；动态 WITH TIES 保持 PG、NativeQuery 和 LP adapter 的拒绝。
普通动态 LIMIT/OFFSET 与冻结 WITH TIES 的已有接线保持原范围。

固定 PG 17.4 `nodeLimit.c::ExecLimit/recompute_limits` 先求 OFFSET 再求 LIMIT，
随后读取 child；表达式 NULL OFFSET 为 0、NULL LIMIT 无上界、负值报错、零计数为空，
rescan 重新初始化。已核读同版 limit.sql 的 NULL 表达式与 WITH TIES 用例。
直接把动态计数代入 Rank/Filter 不能证明求值次数、空输入和错误时机等价；
本地物理子查询准备位于 executed_plan 之后，也不能单独证明已有 LP 初始化合同。
后续恢复 PG 适配时再形成方案，不把此项纳入 Spark LP 定义翻译的完成条件。

#### 真实缺口与下一交付单元

这些缺口归本节维护；总览待同步，不再另建第二份 backlog。分类为“未实现目标”或
“证据缺口”，状态均未关闭；没有运行复现的风险不写成已发生缺陷。

| 编号 | 分类 / 缺口所在层 | 真实缺口与源码依据 | 最小下一单元及完成条件 |
|---|---|---|---|
| LP-BOUND-01 | 未实现目标；adapter | 非直接 Boolean testexpr 已接 LP-BOUND-44；无相关单列有序直接比较已接 LP-BOUND-59（下游拒绝）；同类型 total 叶子的 =ALL / <>ANY 见 LP-BOUND-79，原生证明的计算左值见 LP-BOUND-86，相关有序 total 左值见 LP-BOUND-87，原生 total 混合比较转换见 LP-BOUND-88；其它直接量词及完整 owner/volatile/嵌套组合未闭合 | 先核标准 SubqueryExpression/Join 组合，再接完整 testexpr、量词、空集与 NULL 语义；不提前做 PP |
| LP-BOUND-02 | 部分接线；限定整数分层已接，一般函数/参数仍缺 | 单 ProjectSet 的内部 provider 和四阶段/marker/INTEGER Cast 见 LP-BOUND-92/93，行参数见 LP-BOUND-97，同层同阶段并行项见 LP-BOUND-100；非 ordinal 整数 ROWS FROM 见 LP-BOUND-101；公开组合 ordinal 见 LP-BOUND-102；嵌套/跨阶段整数 target 后继见 LP-BOUND-103，运行未验；限定加减乘见 LP-BOUND-104、普通标量参数见 LP-BOUND-105；其它函数/参数仍拒绝，运行未验 | 限定整数层级描述见 LP-BOUND-103；不以多层笛卡尔 Generate 代替同层 zip；不扩 PP |
| LP-BOUND-03 | 部分接线；adapter/作用域 | v24 派生子查询/复合右树和嵌套捕获见 LP-BOUND-27，普通 lateral VALUES SQL 的内部相关行见 LP-BOUND-31；单整数函数见 LP-BOUND-98、ordinality 见 LP-BOUND-99、非 ordinal 整数 ROWS FROM 见 LP-BOUND-101，其余函数仍拒绝，直接带标记 RTE_VALUES 不纳入普通 SELECT 缺口 | 继续补同一标准 LateralJoin 的函数域、完整表达式及降低证据，不把当前接线写成全域执行完成 |
| LP-BOUND-04 | 部分接线；动态 WITH TIES 保留独立后续范围，执行仍缺 | 冻结 BIGINT 见 LP-BOUND-24，一般表达式的 v25/标准 Limit/Offset 见 LP-BOUND-94；动态计数的一次求值/空输入边界见[范围说明](#bound-dynamic-ties-decision) | 当前仅按固定 Spark 翻译 LP，本项不顺带新增语义节点或初始化；保留三处拒绝及 PP 门禁，单遍 Resolver 和完整表达式/类型域未扩 |
| LP-BOUND-05 | BERNOULLI LP 已接；其它方法与执行未接 | v27/pinned PG 解析回调/标准 Sample 见 LP-BOUND-96；SYSTEM 不冒充行采样 | [来源控制与拒绝边界](#bound-sample-admission)；不扩 PP，运行未验 |
| LP-BOUND-06 | 部分接线；完整递归域与执行仍缺 | 物化定义见 LP-BOUND-16，无自引用关键字见 LP-BOUND-58，v26 单自引用 ALL/DISTINCT 标准 Loop 接线见 LP-BOUND-95 | 保 SEARCH/CYCLE、多工作表/互递归、相关/类型与执行门禁，不把节点和单域接线当成全域完成 |
| LP-BOUND-07 | 未实现目标+证据缺口；表达式/类型 | 按下表逐项查阅受限分支。[IN 列表](#bound-in-list)见 LP-BOUND-62，文本函数见 LP-BOUND-63–74（含[三种 TRIM](#trim-binding-contract)），[日期](#bound-date-extract)、[时间](#bound-temporal-extract)和 [INTERVAL](#bound-interval-extract) 提取见 LP-BOUND-76、80、91，数值 [TRUNC](#bound-numeric-trunc) 和 [MOD](#bound-remainder) 见 LP-BOUND-77、78。INTERVAL 的原生 LP 绑定不覆盖 PG。仍缺完整类型、时区、组合及 PG 节点清单。 | 逐项核查 provider、类型和求值语义。IN 的风险候选明确拒绝，已有 Builder 分支不能证明执行覆盖。 |
| LP-BOUND-08 | 待界定覆盖；前端安全合同 | rowMarks/RLS/security qualifiers/barrier 被明确拒绝 | 区分带锁查询的范围与纯关系安全过滤/隔离；不能删除安全字段或把它误归 PP 缺口 |
| LP-BOUND-09 | 未实现目标+证据缺口；特殊帧及剩余扩展 | 值窗口已按 LP-BOUND-19/20 收敛；特殊 BoundWindowFrame/CalendarOffset 与整数序列 provider 草稿仍未完成标准组合/最小性核对，导航安全常量控制见 LP-BOUND-108，一般帧偏移初始化仍未承接；固定 GROUPS 标准组合见 LP-BOUND-55，原生 total 常量 ROWS/GROUPS 控制见 LP-BOUND-89、数值 RANGE 控制见 LP-BOUND-90，固定日历叶子见 LP-BOUND-61；固定 additive 日历树见 LP-BOUND-109，其余日历树仍未承接；现已准入帧的 EXCLUDE 后继见 LP-BOUND-106 | 保留初始化求值/错误、剩余 GROUPS/日历等真实差异，先核标准组合与最小字段，再独立接线；不把未发布草稿视为完成 |
| LP-BOUND-92 | 固定 FROM 零步长已接线；标准 Generate 的整数 provider | 三个 traced BIGINT 控制、固定原生 in-out 身份；仅固定 FROM 零步长及单行种子获 After 准入，通过既有 GenerateExec/Task 交接 | PG 聚焦断言覆盖 LIMIT 0、WHERE false、NULL 优先和实际读取报错（含序号）；ProjectSet 见 LP-BOUND-93 |
| LP-BOUND-93 | 已接线；单整数 ProjectSet，PG 聚焦场景已验证 | 四阶段标准 Generate、真实 INTEGER Cast、marker/分组 NULL 性与 AfterOrder 物化键；不扩协议/PP | 四阶段/排序/窗口/分组/切片/拒绝断言源码已补，完整四阶段矩阵未运行；行参数后续见 LP-BOUND-97；单整数函数后继见 LP-BOUND-98；多 SRF、其它函数及完整四阶段运行矩阵仍有独立验证边界 |
| LP-BOUND-94 | 已接线；v25 一般 LIMIT/OFFSET，运行未验 | owned 表达式/ABI/codec/签名、原生 count profile、标准节点和未知统计；不扩 PP | NULL/算术/独立子查询/身份/作用域/旧版/拒绝断言源码已补，未运行；动态 WITH TIES 与执行未接 |
| LP-BOUND-109 | 源码已接；固定 additive 日历 RANGE，运行未验 | 逐层按固定原生分量内核证明不溢出，复用标准算术/真实 INTERVAL Literal，保最终方向和 NULL，无新 wire/PP | 加减取负/嵌套/各分量边界/空域/DATE与TIMESTAMP/双端/DESC/PG 描述断言源码已补，未运行；其它树与执行仍留父问题 |
| LP-BOUND-108 | 源码已接；Lead/Lag 的安全常量 ROWS/GROUPS 帧控制，运行未验 | 复用非负非 NULL/原生 total 常量证明，保 offset-only required frame，无新协议/阶段/PP | 双函数/单位/空域/载体/极值/错误资格和 PG 描述断言源码已补，未运行；一般初始化与执行仍归 LP-BOUND-09/10 |
| LP-BOUND-107 | 源码已接；ordinal LATERAL 祖先捕获，运行未验 | 复用现有 parent/OuterReference/完整词法图校验，标准 Generate/LateralJoin 保局部与祖先真实身份，无新 wire/PP | 单/多函数/双整数/LEFT/同名字段/codec/分析/LP/PG 描述和拒绝断言源码已补，未运行；一般函数及执行仍留父目标 |
| LP-BOUND-106 | 源码已接；已验证分区 COUNT 的 GROUPS EXCLUDE TIES（见 LP-BOUND-55） | 默认标准帧追加排除属性，既有 ROWS/GROUPS/冻结 RANGE 保 peer/空帧，原生绑定及复制/规则/read 守卫同步，无新 wire/PP | 三单位/四模式/五函数、帧身份/复制/规则与 PG 描述断言源码已补，未运行；一般初始化及执行仍归 LP-BOUND-09/10 |
| LP-BOUND-105 | 源码已接；Generate 复用普通标量参数，运行未验 | PG 只守额外纯度/作用域，owned/实际绑定复用既有标量/类型/Cast 合同；固定/行/更早层与前缀守卫保留，无新协议/PP/内核 | codec/ABI/分析/LP/PG 描述、八类参数及拒绝断言源码已补，未运行；普通标量自身未准入域与执行仍保留 |
| LP-BOUND-104 | 源码已接；Generate 参数整数加减乘，运行未验 | PG/owned 共用整数二元准入，复用标准 Add/Subtract/Multiply 与实际类型后置转换；固定/行/前层 SRF、ordinal/并行入口沿原作用域，不扩 PP | codec/ABI/cache/分析/LP/PG 描述断言源码已补，未编译或运行；除法/一般函数/完整类型域与执行仍未接 |
| LP-BOUND-103 | 源码已接；嵌套与跨阶段整数 target SRF，运行未验 | 当前单布局有序层/ABI/cache，PG 按可用表达式与深度导出，逐层标准 Generate 与同层 zip，真实跨 GROUP 字段，AfterOrder 键只物化一次；不扩 PP | codec/ABI/分析/LP/PG 描述及缓存断言源码已补，未编译或运行；通用函数、完整参数域与执行仍未接 |
| LP-BOUND-102 | 已接线；v31 多函数输入统一 ordinality，运行未验 | 原 PG RTE/逐项输入数组与前缀校验，标准 Generate/FullOuter/Coalesce 的真实位置末列；保守 NULL 注释、不扩 PP | codec/ABI/签名/分析/LP/PG 描述及逐函数 ACL 断言源码已补，未运行；完整参数/函数、嵌套/多阶段及执行仍未接 |
| LP-BOUND-101 | 已接线；非 ordinal 整数 ROWS FROM，运行未验 | 多函数 RTE 规范化为同阶段派生 ProjectSet，复用 v30/标准并行 Generate 组合和原 LATERAL/权限身份；无新增协议/PP | 描述等价、别名/LEFT/捕获、generic/custom Bind/Describe、双 builtin ACL 及拒绝断言源码已补，未运行；公开 ordinal 后继见 LP-BOUND-102，一般函数与执行未接 |
| LP-BOUND-100 | 已接线；v30 同层同阶段并行整数 target SRF，运行未验 | 逐槽描述/ABI/签名，标准 Generate/FullOuter Join/Coalesce/LateralJoin 保短侧 NULL padding；不扩 PP | codec/ABI/cache/分析/LP/PG 描述断言源码已补；函数表后继见 LP-BOUND-101；嵌套/多阶段整数 target 后继见 LP-BOUND-103；其它函数及执行仍拒绝 |
| LP-BOUND-99 | 已接线；v29 函数 LATERAL WITH ORDINALITY，运行未验 | 当前左前缀单 INTEGER/BIGINT series，标准两列 Generate/LateralJoin；复用字段，无新 PP | codec/ABI/cache/分析/LP/PG 描述断言源码已补，未运行；祖先捕获见 LP-BOUND-107、多函数见 LP-BOUND-102；其它函数及执行仍拒绝 |
| LP-BOUND-98 | 已接线；单 INTEGER/BIGINT 函数 LATERAL，运行未验 | PG 函数 RTE 规范化为既有派生 ProjectSet/Generate/LateralJoin，复用 v24/v28；保 ACL/别名/增层，无新协议/PP | 完整描述等价、generic/custom Bind/Describe、ACL/拒绝及标准 LP 断言源码已补；ordinality 后继见 LP-BOUND-99；zip/其它参数与执行仍未接 |
| LP-BOUND-97 | 已接线；v28 单 ProjectSet 行参数，运行未验 | 复用标准 Generate/原生三参数孩子，保四阶段字段与真实类型；不追加字段/PP | codec/ABI/cache/分析/LP/PG 描述断言源码已补；单整数函数后继见 LP-BOUND-98；多 SRF/其它函数与执行仍未接 |
| LP-BOUND-96 | 已接线；v27 mapped BERNOULLI，运行未验 | PG 窄解析回调、描述/ABI/codec/签名、独立原生常量控制与标准 Sample；不扩 PP | 断言源码已补；SYSTEM/自定义方法、未知控制及未资格消费者拒绝，未构建新 PG 依赖 |
| LP-BOUND-95 | 已接线；v26 真实递归 CTE，运行未验 | 有限符号工作表、原生锚点域、共享 Def/Loop、前轮/累计 Ref 和 Distinct/Except；不扩 PP | codec/ABI/签名/类型/字段/拒绝/PG 描述断言源码已补，未运行；完整域与执行仍未接 |
| LP-BOUND-91 | 节点原生绑定已接；INTERVAL Extract，PG 未接，运行未验 | 固定 DatePart INTERVAL family、原 source 类型与 snapshot 身份，保整数秒/分数 epoch/原生分量；不扩描述/PG/PP | 上游值/负分量/25h/NULL/行槽/换子/规则/read 与原生 SQL 对照断言源码已补，未运行；PG 通用 INTERVAL 描述及完整执行仍未认证 |
| LP-BOUND-90 | 已接线；数值 RANGE 的原生 total 常量控制，运行未验 | 原生纯度/非抛错证明后冻结精确类型，保双端、NULL 与原 ORDER 资格；不扩协议/PP | 五函数/三数值域/双端/方向/前读/SQL 对照及风险控制拒绝断言源码已补，未运行；一般初始化/日历树/特殊帧和执行仍未认证 |
| LP-BOUND-89 | 已接线；ROWS/GROUPS 的原生 total 常量控制，运行未验 | 原生 foldable/consistent/非volatile/非抛错证明后冻结，保 ROWS NULL 拒绝与 GROUPS NULL peer；不扩协议/PP | 五类函数/两种单位/双端/身份/前读/独立 SQL 对照及错误拒绝断言源码已补，未运行；一般初始化/特殊帧及执行仍未认证 |
| LP-BOUND-88 | 已接线；直接量词的原生 total 混合比较转换，入口用例已验证 | ANY 目标与实际比较类型、双侧原操作数身份及插入 Cast 的原生 total 证明；不扩协议/PP | 双方向 BIGINT/DOUBLE、显式/计算左值、捕获/相关过滤、NULL/空重复 bag 与拒绝断言通过；一般类型/owner 与完整执行仍未认证 |
| LP-BOUND-87 | 已接线；相关单列有序 ANY/ALL 的 total 左值，入口用例已验证 | 标准 Boolean Project/ListQuery/InSubquery 保原相关过滤与捕获，无相关仍沿极值汇总；不扩协议/PP | 八方向量词/原生total左值/身份/NULL与空重复bag/公式oracle及拒绝断言通过；一般相关lowering与完整执行仍未认证 |
| LP-BOUND-86 | 已接线；直接 =ALL / <>ANY 的原生 total 计算左值，运行未验 | 同域原生确定/非易变/不抛错资格，原左表达式身份复核，复用标准三值组合；不扩 PP/协议 | COALESCE/叶子、NULL/空 bag/真实捕获/原生证明及错误拒绝断言源码已补，未运行；一般 owner/异型/嵌套与执行仍未认证 |
| LP-BOUND-85 | 节点文本合同已接；Range toSQL/simpleString，运行未验 | 源首输出名/optional slices/Some(n) 与显式缺首列边界；不解析或执行重建文本，不扩 PP | 默认/显式/重命名/复制/极值/零列及原始插值断言源码已补，未运行；registry/PG和完整执行仍未认证 |
| LP-BOUND-84 | 构造适配已接；Range 1–4 Expression 参数，运行未验 | 源 foldable/default/顺序/NULL 合同接固定 native 隐式转换和常量求值，输出标准数值 Range；不扩协议/PG/PP | arity/default/算术/Cast/极值/身份/错误及求值顺序断言源码已补，未运行；registry/PG通用函数与完整执行仍未认证 |
| LP-BOUND-83 | 节点合同已接；Range histogram 元数据，运行未验 | 固定 Spark 分位 bins/反向值、JVM INTEGER 饱和及 LONG 回绕，复用现有统计选项，不扩 PP | 上游四组 bins/真实双 visitor/稀疏与极值/开关/坏配置断言源码已补，未运行；表达式构造与完整执行仍未认证 |
| LP-BOUND-82 | 节点合同已接；普通 V2 Column JSON/default 注释，运行未验 | 共用 catalog JSON helper、comment/default 覆盖顺序、current SQL 与冻结 existence literal 保源区分；不求值、不扩 PG/scan/PP | factory/newInstance/JSON/typed NULL/默认文本不求值与错误边界断言源码已补，未运行；生产 provider、DML/default 回填和完整组合执行仍未认证 |
| LP-BOUND-81 | 节点合同已接；DataSourceV2Relation metadata 输出，运行未验 | owned 读描述/JSON/标记、resolver 冲突策略、GC lazy 字段及实例身份，复用 AddMetadataColumns；不新增 PG/scan/PP | 双策略/双 resolver、JSON/NULL/GC/真实规则及拒绝断言源码已补，未运行；普通 Column JSON/default 源码见 LP-BOUND-82；生产 provider/扫描及执行仍未认证 |
| LP-BOUND-80 | 已接线；非时区 TIMESTAMP/TIME Extract，运行未验 | 标准 Extract/private DatePart 保实际输入类型、NULL 裁剪和 BIGINT/DOUBLE；SQL-syntax PG 元数据回填保分数结果，不扩协议/PP | 独立值/类型/行槽/子查询/ABI/错误拒绝与 PG 输出 OID 断言源码已补，未运行；时区/interval、完整环境/组合及执行仍归 LP-BOUND-07/10 |
| LP-BOUND-79 | 已接线；直接 =ALL / <>ANY 的同类型 total 叶子，运行未验 | 标准 Boolean Project/ListQuery/InSubquery 保空集/NULL 与 owner 捕获；无转换叶子资格，不扩协议/PP | codec/前读/三值代数/独立 oracle/身份及拒绝断言源码已补，未运行；一般 owner/异型/嵌套及执行仍归 LP-BOUND-01/07/10 |
| LP-BOUND-78 | 已接线；MOD 标准 Remainder，运行未验 | 固定原生余数/类型协调、IEEE/除零冻结事实、实际 NULL 裁剪及非交换身份；不扩协议/PP | 四组设置/独立值/类型/极值/NULL/错误/行槽/改写/子查询与拒绝断言源码已补，未运行；DECIMAL fallback 旧快照拒绝及全类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-77 | 已接线；数值 TRUNC 专用 ApplyFunctionExpression，运行未验 | 固定原生数值内核/DECIMAL 冻结精度与 bind data、primitive 动态精度及 NULL 裁剪，provisional 类型交接；不冒充 TruncDate，不扩协议/PP | codec/独立值/极值/NULL/DECIMAL/行槽/冻结改写/子查询/拒绝断言源码已补，未运行；全类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-76 | 已接线；固定字段/DATE EXTRACT，运行未验 | 标准 Extract、原生 NULL 裁剪及固定字段一元 BIGINT/DOUBLE、私有重绑资格和生成器原生控制类型，固定 NUMERIC 兼容转换仅用于非 PG 描述 | codec/独立值/类型/NULL/错误/行槽/改写/真正规则/子查询/拒绝与 SDK 导出断言源码已补，未运行；其它时间输入及全类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-75 | 节点描述已迁入；Extract 主构造，DATE adapter 见 LP-BOUND-76 | field/source 独立 GC 参数、replacement 唯一分析孩子、SQL alias/身份/换子与既有剥离；不扩 PP/协议 | 元数据/单孩子/未解析原参数/引用/身份/SQL/换子/真正规则与拒绝断言源码已补，未运行；DATE 常量敏感绑定与公共类型交接见 LP-BOUND-76，其余类型/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-74 | 已接线；CONCAT_WS 标准 ConcatWs，运行未验 | 可变参数/仅 separator NULL 性、标量 value 原生 Cast、私有变参内核及原生 bind data 恢复资格；不扩协议/PP | codec/独立值/NULL/空值/行槽/换子/组合/子查询与拒绝断言源码已补；数组 adapter/全类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-73 | 已接线；REVERSE 标准 Reverse，运行未验 | 单参数/同型/NULL 与专用原生字素簇定义，保留现有码点/数组路径身份；两 read 与探针先认证，不扩协议/PP | codec/独立值/组合字符/连续反转/空串/NULL/错误/行槽/换子/组合/子查询与伪造拒绝断言源码已补；全类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-72 | 已接线；RIGHT 标准 Right/RuntimeReplaceable，运行未验 | 双参数/默认 If 与 Substring 图，私有原生 BIGINT replacement 保负数及极值，LEFT/RIGHT 提取前校验方向；不扩协议/PP | codec/独立值/码点/NULL/错误/行槽/真正规则/canonical/组合/子查询/未解析构造与伪造拒绝断言源码已补；完整类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-71 | 已接线；LEFT 标准 Left/RuntimeReplaceable，运行未验 | 双参数/默认 Substring 结构，绑定为专用原生 replacement 保 BIGINT/负长度，旧 replacement 规则后仍认证；不扩协议/PP | codec/独立值/负数/码点/NULL/错误/行槽/真正规则/canonical/组合/子查询及伪造拒绝断言源码已补；完整类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-70 | 已接线；RPAD 标准 StringRPad，运行未验 | 三元/默认空格，原生 INTEGER 资格与固定右填充/NULL 裁剪/错误；不扩协议/PP | codec/独立值/Unicode/长度资格/空 pad与容量错误/列/组合/子查询及错误方向拒绝断言源码已补；完整类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-69 | 已接线；LPAD 标准 StringLPad，运行未验 | 三元/默认空格与原生 INTEGER 字面量资格，固定左填充内核/NULL 裁剪/错误；不扩协议/PP | codec/独立值/Unicode/类型资格/空 pad与容量错误/列/组合/子查询及资格拒绝断言源码已补；RPAD 接线见 LP-BOUND-70，完整类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-68 | [RTRIM / StringTrimRight](#bound-rtrim) | 单参按方言选择空格集合，双参共享显式字符集重载，保留开头与 NULL 裁剪 | codec/独立值/开头反例/NULL/错误/列/组合/子查询及两种错误方向拒绝断言源码已补；完整类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-67 | [LTRIM / StringTrimLeft](#bound-ltrim) | 单参按方言选择空格集合，双参共享显式字符集重载，保留尾部与 NULL 裁剪 | codec/独立值/尾部反例/NULL/错误/列/组合/子查询及错误方向拒绝断言源码已补；rtrim 接线见 LP-BOUND-68，完整类型/环境/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-66 | [BTRIM / StringTrim](#bound-trim)，已通过本地限定回归 | 单参按方言策略选择，显式字符集共享双参重载，保留 NULL 裁剪和类型探针 | 已核对四种身份的绑定及恢复、PG 列输入和 Spark CLI。LTRIM、RTRIM 另见 LP-BOUND-67/68，完整类型、环境及组合仍归 LP-BOUND-07/10 |
| LP-BOUND-65 | 已接线；REPLACE 标准 StringReplace，运行未验 | 三元节点/二参 LP 默认构造，固定原生文本内核与实际参数 NULL 裁剪，统一资格/类型探针；不扩协议/PP | codec/独立值/Unicode/NULL/三参错误/实际列/组合/子查询/复制及资格拒绝断言源码已补；完整类型/collation/组合及执行仍归 LP-BOUND-07/10 |
| LP-BOUND-64 | [STRPOS / StringInstr](#bound-instr) | 原生 BIGINT 码点位置与显式 INTEGER alias Cast；真实参数 NULL 裁剪，统一资格/类型探针，不扩协议/PP | codec/独立真值/Unicode/NULL/错误/实际列/组合/子查询及资格拒绝断言源码已补；完整 collation/类型/组合及执行仍归 LP-BOUND-07/10 |
| LP-BOUND-63 | [文本 REPEAT / StringRepeat](#bound-repeat) | BIGINT 计数与固定原生文本内核；真实参数重新绑定保 NULL 裁剪和错误；两 read 门禁，不扩协议/PP | codec/值/NULL/容量错误/列/复制/资格拒绝断言源码已补；完整环境/类型/组合及执行仍归 LP-BOUND-07/10 |
| LP-BOUND-62 | [IN/NOT IN 列表](#bound-in-list)，限定范围已验证 | PG 由 DuckDB Binder 决定比较类型，保留标准 In/Not 和候选求值安全校验 | 入口单测和 PG 列表、预备语句回归通过。完整类型与组合仍归 LP-BOUND-07/10 |
| LP-BOUND-61 | 部分接线；固定日历 RANGE，运行未验 | 标准 Literal(INTERVAL) 保月份/天/微秒与 NULL，逐端算术资格；复用既有 consumer，NULL 下游仍拒绝 | ABI/codec/类型/方向/双端/边界/混合端点/月末反例及拒绝断言源码已补；混合符号、一般树/初始化、完整执行仍归 LP-BOUND-09/10 |
| LP-BOUND-60 | 已接线；安全整数 Cast 的 RANGE 端点，运行未验 | 逐层范围证明与真实原生 Cast 结果认证，保两端实际类型/符号和原算术资格；无协议/PP 扩展 | ABI/codec/参数签名/窄化宽化嵌套/极值/双端方向及拒绝断言源码已补；一般初始化和完整执行仍归 LP-BOUND-09/10 |
| LP-BOUND-59 | 部分接线；无相关有序 ANY/ALL，入口用例已验证 | 标准 Aggregate/CaseWhen 与词法共享 RHS 汇总保空/NULL/比较方向；无协议/PP 扩展，下游仍拒绝 | 八类结构/公式/身份/fence/拒绝断言源码已补；其它量词/相关/复杂 owner/类型仍归 LP-BOUND-01/07/10 |
| LP-BOUND-58 | 已接线；无自引用 WITH RECURSIVE，运行未验 | PG 关键字与实际自引用区分，保已绑定前向依赖和现有 CTE 路径；真实递归后续见 LP-BOUND-95 | 五类描述等价断言保留，旧三类拒绝断言由后续更新；完整递归/PP 仍归 LP-BOUND-06 |
| LP-BOUND-57 | 部分接线；NULL 数值 RANGE 的 LP 字段，下游拒绝，运行未验 | 保 NULL 端点类型与算术资格，不归零/偷换 peer 域；无 PP 扩展 | ABI/codec/两端/类型/错误 ORDER/原生反例与下游拒绝断言源码已补；执行资格及一般初始化仍归 LP-BOUND-09/10 |
| LP-BOUND-56 | 已接线；固定 NULL GROUPS 控制，运行未验 | 仅 NULL Literal/Cast 归零到当前 peer；实际 Cast 结果认证，ROWS 拒绝不变 | ABI/codec/参数签名/双端/混合端及原生公式与 ROWS 拒绝断言源码已补；EXCLUDE 见 LP-BOUND-106；一般初始化、日历与执行仍归 LP-BOUND-09/10 |
| LP-BOUND-55 | 固定 GROUPS；已验证分区 COUNT 的 EXCLUDE TIES | 标准 DenseRank/Project/DECIMAL(38,0) RANGE 保完整 peer 距离、极值与隐藏身份，不扩 PP | ABI/codec/共享分离/多键NULL/极值/五函数/公式与拒绝断言源码已补；固定 NULL 见 LP-BOUND-56；EXCLUDE 见 LP-BOUND-106；一般初始化、日历及执行仍归 LP-BOUND-09/10 |
| LP-BOUND-54 | 已接线；固定 ROWS 的表达式载体，运行未验 | signed Literal/范围安全整数 Cast 链复用标准 BIGINT 帧；无 wire/PP 扩展 | ABI/codec/参数签名/极值/五函数/逆序及拒绝断言源码已补；固定 GROUPS 见 LP-BOUND-55；EXCLUDE 见 LP-BOUND-106；一般控制仍归 LP-BOUND-09/10 |
| LP-BOUND-53 | 已接线；POWER/POW 标准 Pow，运行未验 | 原生 DOUBLE/IEEE 与真实 base,exponent；实际参数 NULL 裁剪，不扩 PP | 双别名 ABI/analysis/codec/特殊值/换子/动态列/宽 SUM/拒绝断言源码已补；完整类型与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-52 | 已接线；双参 LOG 标准 Logarithm，运行未验 | base,value 原序、原生 DOUBLE/IEEE 与实际参数 NULL 裁剪；不扩 PP | ABI/codec/analysis/特殊值/NULL重绑/动态列/宽 SUM/拒绝断言源码已补；完整类型与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-51 | 已接线；单参 LOG/LOG10 标准 Log10，运行未验 | base-ten 原生 DOUBLE/IEEE 与公开别名；双参见 LP-BOUND-52 | 双入口 ABI/codec/analysis/特殊值/动态/宽 SUM/拒绝断言源码已补；完整类型/运行仍归 LP-BOUND-07/10 |
| LP-BOUND-50 | 已接线；LN 标准 Log，运行未验 | 自然 ln 与 log10 明确区分，原生 DOUBLE/IEEE 域和冻结环境资格 | ABI/codec/analysis/模式与域错误/动态/宽 SUM/拒绝断言源码已补；完整函数/类型与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-49 | 已接线；ROUND primitive 完整 precision 与 Decimal foldable，运行未验 | 标准 ApplyFunctionExpression 专用原生证明与完整参数 binder 保 NULL/错误/顺序；冻结仍用 Round | ABI/codec/analysis/标量对照/动态参数/混合/宽 SUM/拒绝断言源码已补；原生不支持的动态 Decimal 拒绝，完整类型/运行仍归 LP-BOUND-07/10 |
| LP-BOUND-48 | 部分接线；ROUND 标准 Round，运行未验 | 已冻结 int4/NULL 精度与安全字面量 Cast；原生类型/进位/溢出和认证计算槽 | ABI/codec/analysis/原生对照/混合与宽 SUM/NULL和控制拒绝断言源码已补；普通数值/Decimal 控制的后续接线见 LP-BOUND-49，完整类型/运行仍归 LP-BOUND-07/10 |
| LP-BOUND-47 | 已接线；EXP 标准 Exp，运行未验 | 原生 DOUBLE、std::exp 溢出/下溢与冻结环境资格，不另造单调性 | ABI/codec/analysis/特殊值/动态列/宽 SUM 子查询与拒绝断言源码已补；完整函数/类型与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-46 | 已接线；CBRT 标准 Cbrt，运行未验 | 原生 std::cbrt 负数域与 DOUBLE 类型，统一冻结环境资格 | ABI/codec/analysis/特殊值/动态列/宽 SUM 子查询与拒绝断言源码已补；完整函数/类型与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-45 | 已接线；SQRT 标准 Sqrt，运行未验 | 原生 DOUBLE、两种 IEEE 域行为及冻结环境资格；PG numeric overload 结果不冒充计算类型 | ABI/codec/analysis/原生对照/域错误/动态列/SUM 子查询与拒绝断言源码已补；完整类型/函数与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-44 | 部分接线；非直接 ANY/ALL Boolean test，运行未验 | 标准 Project/ListQuery/InSubquery/Not 保三值与空集，实际 owner 字段成为 captures | codec/前读/Boolean 代数/计算槽/捕获/拒绝断言源码已补；直接有序无相关子域见 LP-BOUND-59；其余量词及完整组合仍归 LP-BOUND-01/07/10 |
| LP-BOUND-43 | 已接线；SIGN 标准 Signum，运行未验 | 原生 TINYINT 与 PG 显式 SMALLINT 边界，混合消费者用认证类型槽 | ABI/codec/analysis/特殊值/动态列/宽 SUM 子查询与拒绝断言源码已补；父范围仍归 LP-BOUND-07/10 |
| LP-BOUND-42 | 已接线；CEIL/CEILING 标准 Ceil，运行未验 | 按原生类型和通用数值结果规则校验，别名经 tag 保留，最终输出严格校验 | 双入口 ABI/codec/analysis/别名/多类型/特殊值/动态与宽 SUM 子查询断言源码已补；完整函数/类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-41 | 已接线；FLOOR 标准节点与原生结果，运行未验 | 保留浮点或 Decimal 原生结果和真实输入，数值声明、显式 Cast 与最终输出独立校验 | ABI/codec/analysis/多类型/NULL/非有限/动态/混合与宽 SUM 子查询断言源码已补；其它数学函数/完整类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-40 | 已接线；CHR codepoint 标准节点入口，运行未验 | 原生 INTEGER overload、字面量转换资格与显式 Cast；保 VARCHAR 计算类型，普通宽列不窄化 | ABI/codec/analysis/Unicode/NUL/NULL/错误/动态/字面量与子查询组合断言源码已补；完整类型、输出与运行仍归 LP-BOUND-07/10 |
| LP-BOUND-39 | 已接线；ASCII 标准节点入口，运行未验 | PG 名称/scalar 合同接既有 Ascii/provider，保 VARCHAR→INTEGER 和 codepoint/NULL 语义 | ABI/codec/analysis/Unicode/空/NUL/动态及拒绝断言源码已补；CHR、完整函数/类型和执行仍归 LP-BOUND-07/10 |
| LP-BOUND-38 | 已接线；GREATEST 独立标准节点，运行未验 | 独立 Greatest 类与固定 GreaterOp 内核；共同类型、单参数计算身份和 canonical 边界对齐 LEAST | 多类型/NULL/动态/codec/analysis/嵌套/宽 SUM/canonical 与未知内核拒绝断言源码已补；完整类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-37 | 已接线；LEAST 原生共同类型，运行未验 | 同型 plain 标量复用标准 Least/provider，异型显式 Cast、单参数恒等；非 INTEGER canonical 保序 | codec/analysis/多类型/NULL/动态/环境/宽 SUM 与重排边界断言源码已补；完整类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-36 | NULLIF 标准 replacement 节点，入口与 PG 标量用例已验证 | 固定 DuckDB CASE macro、比较分支原生 Cast，返回保原左类型；原始参数和 replacement 独立 | codec/NULL/多类型/错误/动态/复制/条件消费与 SUM 宽类型断言源码已补；With 初始化配置、完整类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-35 | 已接线；SUBSTRING 标准三元节点，运行未验 | plain 文本与 BIGINT 控制接专用固定原生证明，二参默认按 DuckDB，保零/负/NULL/错误 | codec/节点/原生对照/动态与伪造拒绝断言源码已补；BLOB/regex/完整类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-34 | 已接线；LIKE/NOT LIKE 与完整 ESCAPE 表达式，运行未验 | 固定字符接标准 Like，其余三参接标准 ApplyFunctionExpression 的专用原生证明；Not 保未知逻辑 | metadata/ABI/codec/原生值与错误/NUL区别/同名拒绝及环境断言源码已补；其它regex/collation/执行仍归 LP-BOUND-07/10 |
| LP-BOUND-33 | 已接线；CONCAT / text与bytea的 ||，运行未验 | 独立 scalar 身份接标准 Concat Function/Operator provider，保 NULL policy、实际参数 Cast 和 BLOB 域 | metadata/ABI签名/codec/LP/NULL/Unicode/变参/子查询与拒绝断言源码已补；完整函数类型和执行仍归 LP-BOUND-07/10 |
| LP-BOUND-32 | 已接线；BIT_LENGTH，运行未验 | PG 名称/scalar contract 接标准 BitLength，复用原生 UTF-8 字节/BLOB 内核和公开 INTEGER Cast | metadata/LP/Unicode字节对照、关系消费、NULL及arity拒绝断言源码已补；其它 scalar/类型与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-31 | 已接线；派生 LATERAL 中的相关 VALUES，运行未验 | v24 完整 parent/prefix 保行内 OuterReference；标准逐行 Project/Union 不求值，前端使用整图分析 | codec/ABI/分析/捕获/重复/NULL/单行及拒绝断言源码已补；函数 lateral、完整类型与执行仍归 LP-BOUND-03/07/10 |
| LP-BOUND-30 | 已接线；LENGTH/CHAR_LENGTH/OCTET_LENGTH，运行未验 | 标准 Length/OctetLength + 原生 BIGINT provider，外层 checked INTEGER Cast 保既有 PG ABI；BLOB 分析与 LP 同步使用字节内核 | metadata/codec/两读边界/Unicode与字节对照、关系消费及拒绝断言源码已补；完整 scalar 域与执行仍归 LP-BOUND-07/10 |
| LP-BOUND-29 | 已接线；UPPER/LOWER bound 入口，运行未验 | 原标准 Upper/Lower 和 native provider 直接承接注册 scalar，保 Unicode/NULL/实际字段，不新增协议/PP | codec/两读边界/Unicode 对照、重复身份、嵌套/子查询和拒绝断言源码已补；locale/完整 scalar 域仍归 LP-BOUND-07/10 |
| LP-BOUND-28 | 已接线；CASE/COALESCE 共同结果类型，运行未验 | 标准节点的异型结果复用 native coercion 查询并在分支内 Cast；实际子查询类型参与、HUGEINT 留内部 | 混合类型/NULL/短路/拒绝及 scalar SUM 断言源码已补；simple CASE 一次求值与完整类型/表达式域仍归 LP-BOUND-07/10 |
| LP-BOUND-27 | 已接线；LATERAL 派生输入，运行未验 | v24/ABI 保显式标记和真实左前缀；标准 LateralJoin/Subquery 承接复合与嵌套 RHS，捕获/NULL/身份由实际字段构造 | codec/ABI/分析及 LP 断言含左右域、版本/owner/前向拒绝、嵌套/复合/零列；不新增 PP，普通 lateral VALUES 见 LP-BOUND-31；函数及完整执行仍归 LP-BOUND-03/07/10 |
| LP-BOUND-26 | 已接线；ScalarSubquery/OuterReference 实际类型，运行未验 | 标准访问器沿实际 child/词法属性取得 native 类型，adapter 不以 PG 临时声明收窄；显式 Cast、DTO/作用域和公开桥保持 | 结构断言含 scalar SUM/消费/空域、DECIMAL、两层引用身份及坏签名/宽度/作用域；未执行子查询，通用量词及相关组合仍归 LP-BOUND-01/07/10 |
| LP-BOUND-25 | 已接线；冻结 FROM 序列的 ordinality，运行未验 | 复用 Range/Project、DuckDB HUGEINT 中间运算与原常量表/Union，保全局 1-based BIGINT ordinal；不新增 Generator/PP | 结构及标量对照断言含方向、NULL/空/零步长、INT64 边界、最大序号尾行与身份；ProjectSet、多生成器和动态相关域仍归 LP-BOUND-02/03/09 |
| LP-BOUND-24 | 已接线；普通冻结 LIMIT/OFFSET，运行未验 | 标准 Global/LocalLimit/Offset 保独立非负 BIGINT 计数，原 int4 域不变；native 分析显式配置、宽统计与三条 int4 规则保守处理，不扩 PP | 结构断言含 int4/INT64 边界、零/无上界、混合及规则/统计/拒绝；动态计数、单遍 Resolver 和相关组合仍留 LP-BOUND-04/01 |
| LP-BOUND-23 | 已接线；IN/NOT IN 比较类型，入口用例已验证 | 标准 InSubquery/ListQuery/Project/Cast 按 DuckDB pair 类型对齐；RHS 槽继承真实 native 输出，保内部 HUGEINT 与明确 Cast | 已补 primitive/NULL/空集/NOT IN、tuple 类型与槽、两侧 SUM 及拒绝恢复断言源码；未执行完整子查询 LP，任意量词/类型全集仍归 LP-BOUND-01/07/10 |
| LP-BOUND-22 | 已接线；冻结数值 RANGE，运行未验 | 标准 RANGE 保符号、两端实际数值类型及逆序空帧；逐端原生 ORDER 算术资格替代 Spark ORDER Cast，默认 Spark/ROWS 不变 | 已补小数/异类型、方向/NULL、资格失效重绑与明确拒绝断言源码；带类型 NULL 见 LP-BOUND-57、安全整数 Cast 见 LP-BOUND-60、固定日历见 LP-BOUND-61；其它非字面量/初始化、日历树、动态 GROUPS 仍归 LP-BOUND-09，不新增 PP |
| LP-BOUND-21 | 已接线；静态 ROWS，运行未验 | 标准 SpecifiedWindowFrame 保 signed BIGINT 边界；显式原生 ROWS 语义承接逆序空帧，默认 Spark/RANGE 校验不变 | 结构断言含 12 类边界、五类函数、排序/无排序、复制重绑与 int4 外偏移；表达式载体见 LP-BOUND-54；固定 GROUPS 见 LP-BOUND-55；EXCLUDE 见 LP-BOUND-106；动态控制、一般 RANGE 仍归 LP-BOUND-09，不新增 PP |
| LP-BOUND-20 | 已接线；NthValue/Lead/Lag/NTile 控制，运行未验 | 冻结的合法 int4 控制复用标准节点；NTILE 用 Project/Cast 暴露 INTEGER；动态/NULL/非正/未冻结控制及 Lag 最小值用限定四函数的 PG 描述，参数不在 adapter 求值 | 结构断言含标准/PG 路由、可空控制、运行错误事实、导航默认值位置、忽略帧及多 spec 输出转换；特殊帧与 native/公开类型对齐仍归 LP-BOUND-07/09/10 |
| LP-BOUND-19 | 已接线；first/last_value 标准映射，运行未验 | 复用 Spark First/Last 别名与已有原生绑定，固定 RESPECT NULLS；参数保调用内、基本 ROWS/RANGE 前缀与整分区帧、实际返回类型及公开桥保留 | 结构断言覆盖多类型、重复公开别名、NULL policy、参数位置与 SUM 的内部 HUGEINT；四种控制接线见 LP-BOUND-20；完整特殊帧仍归 LP-BOUND-09 |
| LP-BOUND-18 | 已接线；Window 函数表达，运行未验 | 标准 PercentRank/CumeDist 保 DOUBLE 和所需 ROWS/RANGE peer 帧；复用 ordinary Aggregate 的 24 名 canonical 注册及 AggregateExpression.FILTER，参数不提前越过 FILTER 求值 | 结构断言覆盖两种分数排名有序/无序、统计/布尔/回归聚合及 FILTER；PG OID/名称/类型白名单仍有 LP-BOUND-07，值窗口控制见 LP-BOUND-20；特殊帧仍归 LP-BOUND-09 |
| LP-BOUND-17 | 已接线；Window 输入与键，运行未验 | OneRowRelation 可作 child；非恒定计算键用 Project 提取、确定性键复用，常量原样保留；无 ORDER 排名用内部常量顺序；不在入口编译完整 task-local Window | 结构断言含无 FROM/三种排名、计算键重复/方向/NULL、隐藏键恢复与无序聚合帧；函数/完整帧与易变描述仍归 LP-BOUND-07/09/10 |
| LP-BOUND-16 | 已接线；materialized CTE，完整执行受阻 | 复用现有 materialized 描述与标准 WithCTE/Def/Ref；仅扩 Def fence，按词法 owner 实例共享、各引用新身份；PG volatile 即使 NOT MATERIALIZED 也保共享 | 结构、共享执行及准备读取聚焦证据见[原正文](#bound-materialized-cte-lp)。Cartesian 子集/准入及 Range owned-clone 校验已修，聚焦通过；最新 SF10 Q2 已进入主查询执行，约 216.7 秒后开始主任务，Stage 10 已选中 214/256 个 Task，原 300 秒预算触发 timeout，oracle 未比较。报告、当前边界与未验范围见[Q2 收尾](#q2-shared-pair-domain)，整体正确性仍未验收 |
| LP-BOUND-15 | 已接线；DISTINCT ON/WITH TIES，运行未验 | 用标准 Window/Filter/Sort/Project 保分组首行与完整 peer；选行键物化复用，非键输出留末端；int8 计数用原生 BIGINT 排名比较 | 结构断言覆盖隐藏键/零列、排序/NULL、offset/zero/unbounded、普通 DISTINCT 及两者组合；一般计数表达式归 LP-BOUND-04，完整易变目标身份仍归 LP-BOUND-07/10 |
| LP-BOUND-14 | 已接线；集合操作，运行未验 | 六种 set kind 的全部列统一按实际两侧绑定 DuckDB 共同类型；保 ALL、位置/身份/NULL性，既有 HUGEINT 导出桥留最终边界，普通公开类型不兼容明确拒绝 | 结构断言含混合类型、NULL性不对称、嵌套/派生及错误配对；普通表达式/类型全集仍归 LP-BOUND-07，PP 资格独立 |
| LP-BOUND-13 | 已接线；Aggregate/grouping，运行未验 | 保留声明键序与完整集合列表，接 HAVING、多参数 GROUPING、key-only/空全局 Aggregate；不扩协议 | 标准节点/位序结构断言与静态审查；聚合函数/类型、grouping-id 位宽及共享求值组合仍归 LP-BOUND-07/10，不等同于全域完成 |
| LP-BOUND-12 | 已接线；VALUES，运行未验 | 标准 inline-table 的 foldable 合同保留；PG 非恒定行用 Project/OneRowRelation/Union，evaluator 仅决定可选常量物化 | 结构断言与静态审查；派生 LATERAL 相关行见 LP-BOUND-31，其余 lateral 域归 LP-BOUND-03，未知函数/类型归 LP-BOUND-07；不以 PP 能力作为准入条件 |
| LP-BOUND-11 | 已接线；描述/输出，运行未验 | PG 零列 SELECT 复用既有 Project/OneRowRelation；去掉输出/派生 Schema 非空门禁，保留存储及来源 Schema 校验 | 独立交付零列查询、派生输入及零列集合操作的 DTO/ABI/LP 接线；结构断言已补、静态审查，不编译不运行；执行不在本子项范围 |
| LP-BOUND-10 | 证据缺口；组合与输出合同 | 节点字段已映射不等于所有 PG 组合等价；绑定后 Join 合并列结构断言已补未运行；复杂 Join/隐藏字段/注释/CTE 共享尚未全证 | 针对各映射补结构级输入/输出/作用域断言及静态审查；遵守不编译、不运行测试，不用 PP/执行阻止 LP 接入 |

对账本身不追认任意量化子查询或其它草稿已完成。既有未提交改动保留，
不以这份清单追认其全部正确或全部已交付。后续逐算子采用“固定标准节点合同 →
PG 等价映射 → 必要最小差异 → 配套结构断言/静态审查 → 单独提交并 push main”顺序。

零列 Project 的固定依据是 Spark 4.0.1 `Project(projectList, child)` / OneRowRelation
合同，以及 PG 17.4 可保留的空 targetList。固定 DuckDB 2.0.0
`bind_select_node.cpp` 拒绝空 SELECT list；现有 Describe 类型准备因此仅在 analysis-only
AST 内携带命名的 INTEGER 行标记，并在结果出口严格核对名称/类型/宽度后剥离。
NativeQuery、PG 公开 Schema、实际 Catalyst LP 均为零列，未在业务 LP 注入假常量。
该适配不执行查询，也不改变 Worker/PP；普通非空输出保持原路径。

### 原生优化器的子查询递归边界

固定 Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`Optimizer.scala::OptimizeSubqueries` 将表达式子查询包装成 `Subquery`，递归调用同一
优化器，再消费其 child；`PullupCorrelatedPredicatesSuite` 保留相关标量子查询的
去关联及重复优化合同。原生读校验识别优化器根部的该包装，在 Before/After 两阶段
继续递归检查 child，不赋予额外外引用作用域，也不将包装作为可执行算子。
内部不支持节点、越界列和残留外引用仍按原合同拒绝。此适配不表示一般相关子查询
的 PP/EP 或 Q6 已端到端通过；新增独立选择 `native_optimizer_subquery_boundary`（复用原测试程序）覆盖边界保留、
真实 OptimizeSubqueries 递归调用及非法 child/嵌套包装/外引用拒绝，运行状态以本次报告为准。

递归 `Subquery` 根部的 Before/After 校验允许去关联产生的 `DomainJoin` 中间节点，
独立检查其 child、域字段身份与作用域、Inner/LeftOuter 条件合同；合成域字段不冒充
child 输入。外层普通计划仍拒绝残留 `DomainJoin`，由现有
`RewriteCorrelatedScalarSubquery → rewrite_domain_joins` 负责消除，不新增 PP/EP 算子。
该阶段合同依据上述固定 Spark `Optimizer.scala`、`DecorrelateInnerQuery.scala`，
对应测试补入 `native_optimizer_subquery_boundary`；Q6 实际运行状态以报告为准。

`catalyst_grouping_ingress` 独立选择现有 `grouping_lp_ingress` 断言，沿用原 30 秒超时；
完整 `catalyst_query_ingress` 保留原场景，不以独立项通过代表完整入口通过。

<a id="native-q6-folding-validation"></a>
**LP-Q6-FOLDING-01（Task，Component: 原生优化器接缝，工作线待分配，L1，待同步总览）。**
2026-11-27 SF10/Q6 在补齐上述递归边界后越过原拒绝，仍在外层
`Operator Optimization before Inferring Filters / ConstantFolding` 的规则输出校验失败：
先前 resolved 的计划变为 unresolved，尚无 Task 派发。此为运行症状，尚未定位首个
失效节点/表达式，不据此认定 ConstantFolding 算法本身错误。源码指纹
`f09dd86aae276943c3072a30a8985b90f3fbf88ca004bae575b24cb9ecd5ae86`，
trace `20261127t102643z-31b3d5bf`；oracle 跳过，不构成结果等价验证。
下一步核对该规则前后首个失效表达式、绑定身份和类型，完成条件为明确根因及边界反例，
再按确认范围修复；不以子查询边界测试通过关闭 Q6 整体问题。

**LP-INGRESS-TIMEOUT-01（Task，Component: 原生查询接入测试，工作线待分配，L1，待同步总览）。**
同轮完整 `catalyst_query_ingress` 在既有 30 秒限额超时（测试记录
`20261127t101748z-9c0c120f`），未定位内部场景；独立 GROUPING 断言在同限额内通过
（`20261127t102150z-e30ea9cb`）。下一步先定位完整入口卡住的场景；不扩大超时或删除场景。


<a id="pg-e2e-demand-20261214"></a>
### PG E2E 求值与门禁差异（2026-12-14）

PG-E2E-DEMAND-01：本轮剩余 39 组修复与限定验收已完成；不再作为本轮活动待办。
范围为基线 `8ff90e5b2` 的剩余 39 组 E2E；不扩展公共协议、通用条件需求执行器或新类型家族。
普通任务内计算、裁剪和计算错误按固定 DuckDB 2.0.0 独立参考校准；PG 解析、ACL、公开类型、
参数 SQLSTATE 和 Portal 边界继续保留。不能用 actual 生成 expected，不能将全部旧失败视为预期过期。

已落实的边界：

- `UnresolvedOrdinal` 保留为待后续 Analyzer 解析的语法标记；常量切片复用已有安全整数、溢出及 NULL 证明，
  不提前执行可能失败的算术。空 Coalesced Broadcast 包装先认证合法空父节点，再回退普通父节点比较。
- 关联 LIMIT/OFFSET 的行号窗口包含父投影引入的关联域，避免有序 ANY 的外层值共用计数。
  缺少等价键映射的复合外层谓词保留在域窗口下方；已有纯外层谓词和无关联切片路径保留。
  COUNT 空输入修正拓宽可空性后，窗口表达式、分区和排序字段同步同一 ExprId 的实际 child 可空性。
- 算术、窗口、量化子查询及普通计算用例直接执行固定 DuckDB 参考，核对行数、值、NULL、顺序或 bag、
  OID 和 DECIMAL typmod。基数错误只接受对应的任务内原生错误或现有 `21000 + SCALAR_SUBQUERY_TOO_MANY_ROWS`。
  负参数保留既有 PG SQLSTATE；内联 VALUES 的常量失败保留 Analyzer 的 42000。
- `WITH TIES` 是固定 DuckDB parser 未提供的 PG 语法扩展，继续使用独立 PG 参考。
  参数夹具保留四行及三个 peers，使用相同 peer 值避免 OFFSET 截断不同值时的非唯一 membership。
  原整数 SUM 标量子查询公开 signature 拒绝边界仍保留，不借修复普通 MIN 的旧门禁扩展该能力。
- `null_when_skips_branch` 原查询继续执行；全局 Spark `SimplifyConditionals` 已消除永不成立的 NULL WHEN，
  该夹具 id 为唯一非 NULL 的 0–22，输入子查询的 `c.id<0` 为空、外层自匹配唯一；
  因此固定 DuckDB 独立计算本夹具上静态等价的 `SELECT id, CAST(7 AS BIGINT)`，并记录 reference SQL 和依据。
  不为独立 DuckDB 全语句去关联提前触发的死分支错误增加强制求值或物化。
- 相同结果的 IF/CASE 仅能消除已有独立无错误证明的条件。逻辑 ScalarSubquery 的计划不属于普通表达式孩子，
  其 row-level `throwable=false` 不证明基数或计划执行无错误；含 `PLAN_EXPRESSION` 的条件保守保留，
  并由真实两行标量子查询结构断言和 `case_predicate_cardinality` E2E 验证候选路径。字面 NULL WHEN 的不可达分支规则不变。
- 共享夹具收到身份匹配的失败响应后，先给予既有退出宽限期完成 finally 清理，再强制回收。
  失败状态不变；宽限等待自身也在强制回收 finally 内，断连、协议异常和超时仍走终止路径，未确认清理仍阻止替换。共享 CTE 回放统一比较数值文本，
  不再把 Parquet 数值元组与 PG wire 字符串列表的容器差异报成计算错误。

源码依据实际核对：Spark 4.0.1 `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
`DecorrelateInnerQuery.scala`、`DecorrelateInnerQuerySuite.scala`、`expressions.scala::SimplifyConditionals`、
`SimplifyConditionalSuite.scala`、`CollationTypeCoercion.scala` 和 `basicPhysicalOperators.scala::CoalesceExec`；
固定 DuckDB 2.0.0 归档 SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00` 的
`flatten_dependent_join.cpp::PushDownLimit/PushDownWindow`、`bind_select_node.cpp::BindLimitValue` 及相关 scalar、
ANY/ALL 和 correlated window 测试。采用全部关联 delimiter key 分区、原生窗口及安全常量规则，
在现有 Catalyst 域映射中保守保留未能直接替代的外层表达式条件；未迁移完整 DuckDB 去关联器，未运行上游测试。

验收证据：`runs/test-runner/20261214T140923Z-a86b57c5` 在同一最终候选上完成 39/39 组 E2E、
331/331 个子用例，两个子查询规则 UT（7 个子用例）及映射读取/CTE 两个 IT 全部通过。
`runs/test-runner/20261214T140813Z-fc65fc8f` 补充条件优化 IT（结构及真实原生求值）、67 个夹具用例和最后两组 E2E；
`runs/test-runner/20261214T135402Z-e2b90f85` 的去相关 UT 与全局聚合切片组通过。
报告保留源码、制品与依赖摘要；`runs/e2e-repair-final-source.json` 固定本次实现和测试文件摘要。
原始失败与迭代证据保留：`20261214T132805Z-0536ccd2` 为 25/39 组通过，`20261214T135519Z-bb59523c` 为 37/39 组通过。

验证限本机正式 PG 入口、master 与双 Worker，不表示完整 518 组 E2E 重跑、任意条件求值需求或真实多机均通过。
历史偶发提交超时仍归 [MASTER-E2E-SUBMIT-01](../design/master.md#e2e-submit-confirmation-20261214)，
未因后续正常运行而宣布根治。当前无新增执行器、公共协议、依赖版本或恢复权威。

发布整合验证：修复提交 `bac1cf2a1` 合入 main `726f00aa1` 后的候选为 `a46184c3c`。
`runs/test-runner/20261214T143619Z-9e44b543` 完成 7 个 UT 入口（99 个用例）、4 个 IT 入口（6 个用例）及两个工程检查，均通过；
44 组 E2E 中 43 组通过，349 个子用例中 348 个通过。
唯一失败为上述 MASTER-E2E-SUBMIT-01 的提交确认超时，已追加同 Attempt 发布/丢失证据并保留现场。
本次发布保留该已告知的未解决项，不将修复分支原 39/39 结果外推为整合候选全绿。
