# DuckDB 1.4.3 类型、计算与扩展机制源码梳理

日期：2026-10-26。lemo核对基线`ec9b781`（运行源码仍为`2b6053b`）。本次只读源码并整理文档，未构建DuckDB、运行oracle或引擎测试，未修改实现。本文保存固定版本源码事实及接入分析，不定义第二套总体设计；目标契约见[标准设计](../design/README.md#type-computation-contract)，现有差异见[迁移清单](../reference/type-semantics-differences.md#semantic-baseline-migration)。

当前依赖及适配差异见 [DuckDB 2.0.0 升级审计](duckdb-2-upgrade-audit.md)，公共类型范围由[类型设计](../design/types.md)维护。

## 1. 材料与结论边界

核对当时仓库 `bootstrap_duckdb.py` 固定的 v1.4.3 源码归档，实际SHA256为`b6a2afd09d9cf07e50d5cd07077df7f7697b61cca2eb00754f5adf89a1ae6c64`，与脚本一致。只将选定源码解包到临时阅读目录，未改变现有`.deps/`、库文件或构建环境。下列源码链接均固定到v1.4.3，行号由已校验归档核对；不是依据最新文档推断旧版本接口。

主要结论：DuckDB将逻辑类型、向量表示、绑定、逻辑算子、物理算子和pipeline分开；类型与局部计算行为通过这些机制共同实现。它有函数、类型登记、CAST、table function、优化器和逻辑扩展算子等接口，但这些接口的适用范围与稳定性不同。lemo应先识别能力属于哪一层，再决定复用与适配，不能把所有扩展归为UDF或一律判定必须改内核。

## 2. 类型如何定义：逻辑描述与实际表示

[LogicalType/LogicalTypeId](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/common/types.hpp#L183)表达逻辑类型；[ExtraTypeInfo及其子类](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/common/extra_type_info.hpp#L71)承载Decimal宽度/scale、字符串collation、LIST子类型、STRUCT有序子字段、ARRAY长度等参数。类型不是仅一个枚举，也不是把SQL类型名字符串传到执行端再解析。

[LogicalType::GetInternalType](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/types.cpp#L57)将逻辑类型映射为PhysicalType。例如DATE和INTEGER都以INT32承载；多种时间类型以INT64承载；DECIMAL按精度选择INT16/32/64/128，边界为4/9/18/38位。这些值来自`common/types/decimal.hpp`，不是把Decimal一律按128位计算。相同底层表示不表示转换、比较和运算语义相同。

[Vector/UnifiedVectorFormat](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/common/types/vector.hpp#L29)进一步处理批量数据、有效位及selection；常量、flat、dictionary等向量布局不能让扩展回调假定数据总是连续flat数组。NULL值通过有效位表达，逻辑类型本身没有lemo式字段nullable布尔参数；DuckDB也存在SQLNULL/UNKNOWN等绑定阶段类型，不能把它们直接当成持久Schema里的无类型值。

嵌套类型依赖子向量：父NULL、子NULL与空LIST是不同状态。lemo未来递归类型描述要映射这些结构，同时保留自己的稳定字段身份、类型参数和可空性契约；不能直接复制DuckDB的内部枚举或序列化对象作为服务协议。

### 固定版本类型全集与映射

以下按v1.4.3源码枚举逐项列出：**50个LogicalTypeId、21个PhysicalType**，包含绑定期占位、内部状态及INVALID；这是源码全集，不是50种对用户开放的SQL列类型，也不代表lemo支持全部类型。依据为[types.hpp](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/common/types.hpp#L61)与[GetInternalType](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/types.cpp#L57)。数值ID只供核对固定源码，不可直接作为lemo公共协议编码。

| LogicalTypeId | 固定源码ID | PhysicalType | 含义/边界 |
|---|---|---|---|
| `INVALID` | 0 | INVALID | 无效标记 |
| `SQLNULL` | 1 | INT32 | NULL字面量绑定类型；并非非NULL整数，NULL仍由有效位表示 |
| `UNKNOWN` | 2 | INVALID | 未解析参数类型 |
| `ANY` | 3 | INVALID | 泛型函数签名占位 |
| `USER` | 4 | UNKNOWN | 待解析的用户命名类型，绑定后解析为实际类型 |
| `TEMPLATE` | 5 | INVALID | 函数绑定期模板占位 |
| `BOOLEAN` | 10 | BOOL | 布尔值 |
| `TINYINT` | 11 | INT8 | 有符号整数 |
| `SMALLINT` | 12 | INT16 | 有符号整数 |
| `INTEGER` | 13 | INT32 | 有符号整数 |
| `BIGINT` | 14 | INT64 | 有符号整数 |
| `DATE` | 15 | INT32 | 日期 |
| `TIME` | 16 | INT64 | 日内时间；TIME_NS为纳秒精度 |
| `TIMESTAMP_SEC` | 17 | INT64 | 时间戳，精度依次为秒/毫秒/微秒/纳秒 |
| `TIMESTAMP_MS` | 18 | INT64 | 时间戳，精度依次为秒/毫秒/微秒/纳秒 |
| `TIMESTAMP` | 19 | INT64 | 时间戳，精度依次为秒/毫秒/微秒/纳秒 |
| `TIMESTAMP_NS` | 20 | INT64 | 时间戳，精度依次为秒/毫秒/微秒/纳秒 |
| `DECIMAL` | 21 | INT16 / INT32 / INT64 / INT128 | 精度1–4 / 5–9 / 10–18 / 19–38；需width/scale |
| `FLOAT` | 22 | FLOAT | 单精度浮点 |
| `DOUBLE` | 23 | DOUBLE | 双精度浮点 |
| `CHAR` | 24 | VARCHAR | 兼容/内部枚举项，不据此承诺独立定长补空格语义 |
| `VARCHAR` | 25 | VARCHAR | 文本 |
| `BLOB` | 26 | VARCHAR | 二进制值，底层VARCHAR不意味着文本语义 |
| `INTERVAL` | 27 | INTERVAL | 时间间隔 |
| `UTINYINT` | 28 | UINT8 | 无符号整数 |
| `USMALLINT` | 29 | UINT16 | 无符号整数 |
| `UINTEGER` | 30 | UINT32 | 无符号整数 |
| `UBIGINT` | 31 | UINT64 | 无符号整数 |
| `TIMESTAMP_TZ` | 32 | INT64 | 带时区语义的时间戳/时间；INT64本身不描述全部会话语义 |
| `TIME_TZ` | 34 | INT64 | 带时区语义的时间戳/时间；INT64本身不描述全部会话语义 |
| `TIME_NS` | 35 | INT64 | 日内时间；TIME_NS为纳秒精度 |
| `BIT` | 36 | VARCHAR | 位串，区别于物理BIT有效位 |
| `STRING_LITERAL` | 37 | INVALID | 绑定期字面量类型 |
| `INTEGER_LITERAL` | 38 | INVALID | 绑定期字面量类型 |
| `BIGNUM` | 39 | VARCHAR | 变长大整数 |
| `UHUGEINT` | 49 | UINT128 | 无符号整数 |
| `HUGEINT` | 50 | INT128 | 有符号整数 |
| `POINTER` | 51 | UINT32 / UINT64 | 内部指针，取决于指针宽度；不作为公共业务字段 |
| `VALIDITY` | 53 | BIT | 内部有效位 |
| `UUID` | 54 | INT128 | UUID |
| `STRUCT` | 100 | STRUCT | 有序字段/联合值/变体，具体结构由类型参数与实现决定 |
| `LIST` | 101 | LIST | 变长列表/键值映射，携带子类型 |
| `MAP` | 102 | LIST | 变长列表/键值映射，携带子类型 |
| `TABLE` | 103 | INVALID | 内部表/函数绑定描述 |
| `ENUM` | 104 | UINT8 / UINT16 / UINT32 | 由枚举字典大小选择；缺少type info时INVALID |
| `AGGREGATE_STATE` | 105 | VARCHAR | 内部聚合状态逻辑类型；不是通用跨Task状态ABI |
| `LAMBDA` | 106 | INVALID | 内部表/函数绑定描述 |
| `UNION` | 107 | STRUCT | 有序字段/联合值/变体，具体结构由类型参数与实现决定 |
| `ARRAY` | 108 | ARRAY | 定长数组，携带元素类型和长度 |
| `VARIANT` | 109 | STRUCT | 有序字段/联合值/变体，具体结构由类型参数与实现决定 |

其中DECIMAL和ENUM需要完整类型参数才能得到有效物理表示；缺少参数不是一种可执行业务类型。MAP使用LIST类表示，UNION/VARIANT使用STRUCT类表示，不说明它们在逻辑操作上相互等价。

| PhysicalType | 固定源码ID | 用途 |
|---|---|---|
| `BOOL` | 1 | 布尔底层表示 |
| `UINT8` | 2 | 整数底层表示 |
| `INT8` | 3 | 整数底层表示 |
| `UINT16` | 4 | 整数底层表示 |
| `INT16` | 5 | 整数底层表示 |
| `UINT32` | 6 | 整数底层表示 |
| `INT32` | 7 | 整数底层表示 |
| `UINT64` | 8 | 整数底层表示 |
| `INT64` | 9 | 整数底层表示 |
| `FLOAT` | 11 | 单精度浮点 |
| `DOUBLE` | 12 | 双精度浮点 |
| `INTERVAL` | 21 | 间隔表示 |
| `LIST` | 23 | 变长列表类表示 |
| `STRUCT` | 24 | 结构体类表示 |
| `ARRAY` | 29 | 定长数组类表示 |
| `VARCHAR` | 200 | 变长字符串/字节表示，可承载多种逻辑语义 |
| `UINT128` | 203 | 整数底层表示 |
| `INT128` | 204 | 整数底层表示 |
| `UNKNOWN` | 205 | 未解析用户类型的物理标记 |
| `BIT` | 206 | 位打包表示，用于有效位等内部用途 |
| `INVALID` | 255 | 无可用物理表示 |

JSON不在LogicalTypeId中，它是带JSON alias的VARCHAR；`LogicalType::HASH`也不是单独LogicalTypeId，而是UBIGINT的常量别名。源码中被注释掉的PhysicalType候选（如STRING、BINARY、DECIMAL）不计入上述21项。不能从注释名称推断当前存在该物理枚举。

物理类型影响执行向量表示和计算分派，也参与存储转换，但不等于Parquet等文件编码，更不等于Hash Join等物理算子。DATE与INTEGER同为INT32仍有不同运算语义；DECIMAL(18,2)可用整数1234表示12.34，scale来自逻辑类型。master主要维护逻辑键域与分布契约，Worker/DuckDB管理对应底层表示。

新增类型先区分接入已有原生类型、基于已有表示的语义类型、新底层表示三类。第一类通常不需重写计算，但仍须贯通Catalog、PG参数/Describe/返回、公共计划、格式读写和恢复；按投影、比较、排序、分组/Shuffle等能力分阶段准入，不支持的用途在提交前拒绝。

### 类型扩展存在三种不同情况

| 情况 | DuckDB源码机制 | 对lemo的意义 |
|---|---|---|
| 接通已有原生类型 | 构造已有LogicalType及参数，例如DECIMAL/LIST/STRUCT | 主要补公共描述、PG、格式、计划和操作能力；通常不需要新增DuckDB物理类型 |
| 命名类型或基于已有表示的语义扩展 | ExtensionLoader::RegisterType接收一个LogicalType，可带modifier binder；另注册CAST及函数 | 名称登记不自动提供新比较/Hash/存储语义，也不自动解决PG注册；按实际扩展实现核对 |
| 新增底层表示 | 当前LogicalTypeId/PhysicalType以及向量、Hash等有核心分派 | RegisterType不分配一个任意新PhysicalType；若现有表示和扩展接口确实不足，需评估核心修改的影响 |

真实例子是JSON：[LogicalType::JSON](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/types.cpp#L1841)构造带JSON alias的VARCHAR；[JSON扩展LoadInternal](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/json/json_extension.cpp#L34)登记类型、CAST、标量/table函数及其他入口。JSON语义不是另加一个JSON物理枚举就完成，也不能只登记alias而省略校验和函数。[ExtensionLoader::RegisterType/RegisterCastFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/extension/extension_loader.cpp#L205)提供登记入口；[Binder::BindLogicalTypeInternal](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/statement/bind_create.cpp#L368)递归解析嵌套用户类型，并处理Catalog中的类型和modifier绑定。

## 3. 表达式如何定型：不是单一共同类型公式

普通函数的关键链路如下：

```text
参数表达式与候选签名
  → FunctionBinder按implicit cast cost选择重载
  → 模板/参数化类型解析及函数bind回调
  → collation处理、插入参数CAST
  → 明确return_type与bind_info的BoundFunctionExpression
  → 表达式执行器调用向量函数
```

[FunctionBinder::BindFunctionCost](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/function_binder.cpp#L49)计算重载转换代价；[CastFunctionSet](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/cast/cast_function_set.hpp#L40)区分显式CAST实现与implicit cast cost（负值表示不允许隐式转换）。有显式转换函数不等于绑定时允许隐式转换；CAST能处理NULL也不等于任意非NULL值可转换。

[BindScalarFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/function_binder.cpp#L647)可调用函数专属bind回调修改精确参数、结果类型和绑定数据，然后插入CAST。不同表达式有不同规则：[TryBindComparison](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/expression/bind_comparison_expression.cpp#L61)专门处理比较共同域及Decimal等细节；[BindDecimalArithmetic](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/scalar/operator/arithmetic.cpp#L192)推导加减/取模的精度、scale、输入类型和溢出检查；[BindDecimalSum](https://github.com/duckdb/duckdb/blob/v1.4.3/extension/core_functions/aggregate/distributive/sum.cpp#L204)按实际Decimal输入绑定聚合实现和DECIMAL(38,s)结果。不能把MaxLogicalType当作所有算术、比较、UNION和函数的通用结果公式。

由此得到的接入要求是：公共契约要记录“调用哪种规则、输入/输出/CAST是什么”，并与固定原生规则对应。是否提取对应自有推导、通过原生binder校验，或对特定入口增加适配，应逐能力确定；本次不选择把DuckDB binder引入frontend，既有不链接DuckDB的模块边界保持。

### NULL、错误及确定性是执行与优化属性

[函数属性定义](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/function.hpp#L40)区分DEFAULT_NULL_HANDLING/SPECIAL_HANDLING及CONSISTENT/VOLATILE/CONSISTENT_WITHIN_QUERY；BaseScalarFunction另记录errors和collation处理。[ScalarFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/scalar_function.hpp#L125)包含执行、bind、local state、统计、序列化等回调。[BoundFunctionExpression](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/expression/bound_function_expression.cpp#L21)据此判断易变性、可折叠性、可抛错与NULL传播；这些属性影响优化，不只是说明文字。

FunctionBinder的Catalog重载入口还会对默认NULL处理的SQLNULL/可折叠NULL参数提前返回NULL常量。直接调用一个具体ScalarFunction绑定路径与走Catalog重载入口并非完全相同。SPECIAL_HANDLING表示需要特殊NULL处理，不能简单推断其结果一定非NULL；lemo的nullable与错误求值要求仍要显式核对。

### UDF批量入口、逐值实现与向量实现

这里的“标量函数”表示每个输入行产生一个结果值，并不意味着执行器逐行交付数据。DuckDB原生标量执行回调`scalar_function_t(DataChunk &, ExpressionState &, Vector &)`接收批次；“向量接口”“内部批量算法”和“SIMD”是三个不同层次。

| 写法 | 实际路径 | 批量/向量化边界 |
|---|---|---|
| 内置函数 | 表达式执行器调用对应原生实现 | 通常处理向量，内部可能循环、常量优化或专用实现，不保证每一步SIMD |
| 逐值C++ UDF | UDFWrapper包装普通函数指针，批量回调中经Unary/Binary/TernaryExecutor调用逐值函数 | 外部仍是批量执行，函数主体仍逐值；不因数据多就自动改成批量算法 |
| 向量C++ UDF | 自定义scalar_function_t直接处理输入chunk和输出vector | 函数自己负责批量算法，并按注册契约处理NULL、常量/flat/dictionary及selection；必要时才展开，不无条件复制所有输入 |
| 安全展开SQL UDF | 编译期展开成已有表达式 | 使用展开后表达式的实现，无独立的逐值函数回调；依赖、权限、求值次数仍需保留 |
| UDAF | initialize/update/combine/finalize等状态接口 | 批量更新与状态合并有独立规则，不能简单套用标量向量接口；跨Task状态另有公共编码 |

源码依据：[UDFWrapper::CreateScalarFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/udf_function.hpp#L21)及其[UnaryUDFExecutor/CreateUnaryFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/udf_function.hpp#L138)。此便利包装器只支持其已实现的参数数量/类型，本版本按参数数目分派到一/二/三参；并非所有签名都能直接套用模板。高级向量回调有自己的签名注册途径，不因此受限于同一逐值模板。

注册方式和具体实现决定内部处理路径，不是按数据量设置一个“逐行/向量执行器”自动切换阈值。CASE/过滤可能只选择部分行，常量向量可能只需计算一次，批次也可能很小；这些是同一批量执行模型里的具体路径，不能承诺逐值函数对每个物理输入位置恰好调用一次，也不能把任意函数自动改写为SIMD。NULL策略、确定性及错误属性会影响哪些值真正被求值。

lemo目前通用UDF注册尚未实现。“已有批量执行链路”和“已支持用户注册UDF”须分开。设计上可同时提供简单逐值接口和高级向量接口，统一精确签名、NULL、错误、实现摘要与恢复契约。首批适合已有类型、确定性、无外部副作用的原生标量；基础注册/PG接入建好后增加同类函数才会更容易。SQL UDF须先解决安全展开，UDAF须另补稳定状态与merge，动态库/其他语言后置；本次不开放任何入口。

## 4. 算子如何定义、优化与执行

```text
已绑定表达式 + LogicalOperator树
  → DuckDB局部Optimizer
  → ResolveOperatorTypes / ColumnBindingResolver
  → PhysicalPlanGenerator选择本地算法
  → PhysicalOperator树
  → pipeline、source/operator/sink状态
  → DataChunk结果
```

[LogicalOperator](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/planner/logical_operator.hpp#L28)持有children、expressions、输出types和基数；子类定义ResolveTypes及ColumnBinding。以[LogicalProjection::ResolveTypes](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/operator/logical_projection.cpp#L15)为例，它读取已绑定表达式的return_type生成输出类型；这不是重新解析PG表达式或重新推导所有运算。

[PhysicalPlanGenerator::CreatePlan](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_plan_generator.cpp#L70)按逻辑算子种类分派；[CreatePlan(LogicalAggregate)](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_plan/plan_aggregate.cpp#L235)根据分组形状、函数simple_update及分区/统计等条件选择ungrouped、partitioned、perfect hash或普通hash聚合。这些都是Task内部算法，源码中的partitioned aggregate不能等同于lemo跨Worker Shuffle聚合。

[PhysicalOperator](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/execution/physical_operator.hpp#L38)提供中间operator的Execute、source的GetData和sink的Sink/Combine/Finalize等状态接口；[PhysicalProjection::Execute](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/projection/physical_projection.cpp#L28)通过ExpressionExecutor计算一个输入chunk。[BuildPipelines](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/physical_operator.cpp#L208)建立本地pipeline及阻塞sink依赖。新增物理算子需要同时处理输出、局部/全局状态、并行度、资源和pipeline；不能只增加一个名称。

### 扩展接口确实存在，但各有边界

| 能力 | 已核对入口 | 范围与限制 |
|---|---|---|
| 标量函数/重载 | ExtensionLoader::RegisterFunction + ScalarFunction | 参数/结果、bind与向量执行；不是任意关系算子或新物理表示 |
| 聚合函数 | AggregateFunction及UDFWrapper回调 | 状态size/init/update/combine/finalize/destructor等；进程内状态与跨Task持久编码不同 |
| table function | TableFunction、RegisterFunction(TableFunction) | 绑定输出列/类型、scan与local/global state及相关pushdown接口；不是普遍替代Join/Window的接口 |
| CAST/命名类型 | RegisterCastFunction、RegisterType | 有显式注册能力；不自动接通PG/公共协议或全部键操作 |
| 局部优化规则 | OptimizerExtension | pre/post optimizer回调可修改逻辑树；需证明保持Task输入域/输出契约，不承担master全局AQE |
| 自定义逻辑/物理算子 | LogicalExtensionOperator::CreatePlan | 可由扩展节点生成物理算子；ColumnBinding、types、pipeline和序列化仍需实现及验证 |
| 语法/语句绑定 | ParserExtension、OperatorExtension::Bind | 只影响DuckDB自身解析/绑定路径；不自动扩展PG入口；planner中的operator扩展还有特定异常回退调用条件 |

接口依据：[AggregateFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/aggregate_function.hpp#L188)、[TableFunction](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/function/table_function.hpp#L330)、[OptimizerExtension](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/optimizer/optimizer_extension.hpp#L34)、[LogicalExtensionOperator](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/planner/operator/logical_extension_operator.hpp#L18)、[ParserExtension](https://github.com/duckdb/duckdb/blob/v1.4.3/src/include/duckdb/parser/parser_extension.hpp#L82)、[Planner的OperatorExtension调用点](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/planner.cpp#L64)。[扩展算子反序列化](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/operator/logical_extension_operator.cpp#L28)按extension name查找已注册实现，不存在实现即报错。这些C++接口不能据此宣称是跨版本稳定插件ABI；本项目当前固定头文件/库版本，升级需重新核对。

## 5. lemo当前到底复用了什么

| lemo当前代码 | 已复用机制 | 不自动得到的能力 |
|---|---|---|
| `common/schema.hpp`及`worker/local_plan.cpp::type` | 9种公共类型到原生LogicalType的显式映射 | 其他原生类型、嵌套Schema和每种格式读写 |
| `common/expression.cpp`与PG converter | 自有表达式定型、CAST、NULL/结果签名 | 不会因Worker使用DuckDB就自动与原生binder一致；需审计重复规则与兼容补偿 |
| `worker/local_plan.cpp::Adapter` | 直接构造Bound表达式和LogicalOperator；部分函数通过FunctionBinder绑定 | 没有完整重跑DuckDB SQL解析/绑定，不能依靠后续ResolveTypes纠正已经错误的比较域 |
| `executor/native_plan.cpp::DuckDBExecutor::query` | LogicalPlanStatement→PendingQuery→本地优化/物理规划/执行→chunk | 不重新规划跨Worker分布、不拥有来源快照/Attempt/发布权威 |
| `executor/output_writer.cpp`与`master/cluster/registry.cpp` | 原生VectorOperations::Hash与固定DuckDB/Hash注册检查 | 全部类型在比较/分组/Hash/排序路径上的一致性尚未由此证明 |
| Catalog和外部格式适配 | 公共Schema的保存和来源映射 | DuckDB Catalog类型注册不等于lemo Catalog的持久类型、PG OID或权限映射 |

这里最需要纠正的认识是：**原生计划接入复用了原生算子和执行器，但不等于完整复用了原生binder的全部定型规则。** [Binder::Bind(LogicalPlanStatement)](https://github.com/duckdb/duckdb/blob/v1.4.3/src/planner/binder/statement/bind_logical_plan.cpp#L20)主要接收已有计划/types并分配绑定上下文，没有从SQL重新绑定整个表达式树；之后[ClientContext局部优化与物理规划](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/client_context.cpp#L396)继续正常执行。

当前Worker对根输出宽度和类型有检查，也有函数/日期/文本等显式补偿；这些是已有接入措施，不构成所有语义已经统一的证明。反过来，不需要为此退回业务SQL再生成或引入另一个前端规划器。

## 6. 扩展能力时怎么选路径

1. **先查固定原生机制。** 能力属于类型表示、绑定规则、函数、逻辑算子还是本地物理算法？列出具体源码与已存在入口。
2. **已有能力优先接入。** 公共描述稳定表达其类型/函数/算子语义；PG准确接入，Worker绑定，master只增加必要分布要求和状态规则。
3. **组合或扩展接口。** 等价表达式组合、向量函数、table function、优化器或LogicalExtensionOperator按用途选择；证明NULL、错误、求值次数和输入输出域，不能只看接口名称。
4. **接口不足再评估源码扩展。** 新物理表示或现有核心分派无法表达的能力，须有具体阻碍、最小补丁、升级成本与替代方案。本次不新增补丁或冻结ABI。

例如：新增TIMESTAMP接入，首先是映射已有原生类型、时间精度/上下文与PG协议；新增一个数值函数，先查原生重载/bind；新增本地关系语义，先查已有LogicalOperator或逻辑扩展节点；新增分布式Join策略仍由master实现。以上仅举选路方式，不构成已选择的实施切片。

## 7. 接下来的最小工作

本次源码梳理完成后，进入现有类型/表达式审计，而不是立即新增类型。优先建立“公共规则→DuckDB实际bind入口→PG接入点→Worker实际调用路径”的对应表，选择算术/比较/CAST和SUM/AVG作为第一组，检查常量、列、参数与结果描述。分布式键审计再沿[VectorOperations::Hash](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/vector_operations/vector_hash.cpp#L484)和本地比较/分组实现核对特殊值及类型转换。

每条差异先区分：有意保留的兼容例外、公共推导重复、未经过对应binder的接入缺口、真正缺少的原生能力。只有第一种需要兼容决策；不能把所有缺口都当成架构重选。方案和验收沿[路线图](../development/roadmap.md#type-semantics-stages)，首个新增能力及旧行为迁移仍待按需求决定。

验证范围：源码归档校验、上述入口及调用关系阅读、lemo接入对照、文档内容/链接/diff检查。没有插件编译/加载、原生oracle、数值边界或多分区运行证据；本结论不宣称扩展接口已在lemo验证可用。
