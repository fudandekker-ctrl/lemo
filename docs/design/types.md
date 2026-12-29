# 类型系统设计

本文细化[标准设计的类型与计算契约](README.md#type-computation-contract)，不建立另一套总体架构。实际公共类型和协议支持见[能力矩阵](../development/capabilities.md)；未明确的类型扩展只规定目标与接入前提。

## 1. 语义基准与职责

默认采用固定DuckDB 2.0.0的类型和任务内计算语义；PG 17.4负责协议、会话、解析绑定、权限和前端规范化，adapter交接owned查询语义。C++ master保留Spark方向的全局规划、Dataset/RDD/Stage/Task/Shuffle、调度、恢复和AQE；C++ 规划框架负责全局关系改写、物理策略和分布式计划。固定 DuckDB 内核在规划期提供类型与表达式等原生语义，在 Task 内执行局部计算。

PG已经完成的常量折叠、历史数值/文本规则及无符号整数的PG兼容映射是必须显式登记的边界，不能宣称三套引擎完全同义。已登记差异与待明确行为由[差异清单](../reference/type-semantics-differences.md#semantic-baseline-migration)维护；未开放的语法、类型、函数或格式明确拒绝。

多方言的目标采用[DuckDB 侧语义与编译期实现绑定](planning/spark-framework.md#dialect-semantic-binding)：frontend 决定方言，DuckDB 及其版本化扩展统一提供相应计算语义；类型和优化所需事实在逻辑优化前确定，执行使用固定定义。该目标尚未完整实现，不改变本节当前默认基准和已登记兼容边界；类型语义身份、逻辑参数与物理表示不因名称相同或宽度相同而混为一体。

<a id="2-逻辑类型物理表示与公共schema"></a>
<a id="type-model"></a>
## 2. 逻辑类型、计算类型与存储类型

### 三层模型与映射规则（设计目标）

| 类型 | 回答的问题 | 定义与责任 |
|---|---|---|
| 逻辑类型 `LogicalType` | 字段或公开表达式的值具有什么含义？ | Lemo 定义与方言、引擎和文件格式无关的值域及参数，包括精度、标度、时间单位等。Catalog 用它描述表字段，字段身份、可空性和其他持久约束由 Schema 保留 |
| 计算类型 `ComputeType` | 引擎按什么类型绑定和执行运算？ | 直接采用完整的 `duckdb::LogicalType`，包括类型参数。表达式、键和聚合签名使用原生计算类型，内部中间值无需取得公共逻辑类型 |
| 存储类型 `StorageType` | 物化后如何无损恢复数据？ | 表格式适配层或 Shuffle 描述各自的存储载体、编码和恢复所需的类型标记。具体表示取决于格式、版本和用途 |

三层分别使用独立的枚举或类，各自的 Schema 也不能隐式互换。即使名称相同，跨层也须显式映射并校验。计算层直接复用 DuckDB 的类型定义，存储适配可借用原生向量，但存储描述与计算签名在 Lemo 接口上必须可区分。协议使用稳定编码，解码时按目标层校验，不能把协议枚举用作各层共用的类型。

**方言与逻辑类型。** `PgType`、`SparkType` 表示前端各自的类型。前端将声明映射为逻辑类型及约束，再将表字段或查询结果映射为当前方言可见的类型。例如，同一逻辑字符串列可以在 PG 中显示为 `text`，在 Spark SQL 中显示为 `string`。若声明还限制长度，必须保留并执行该约束，无法保证时拒绝声明。可见类型允许无损拓宽，不能据此反推或修改[表字段定义](metadata.md#catalog-column-types)。

**逻辑类型与计算类型。** 多个逻辑类型可以共用计算类型。绑定时保留影响语义的逻辑参数和约束。若运算语义依赖方言，将方言作为[计算语义绑定](planning/spark-framework.md#dialect-semantic-binding)的输入，固定所需转换和结果类型。计算类型和存储类型的定义不随调用方言变化。返回结果时使用已绑定的输出声明，不能单凭计算载荷推断方言类型。

**存储选择与读写。** 新表按逻辑类型、字段约束和目标格式的内建规则选择存储表示。读取已有数据以固定版本的实际存储描述为准。对准入值域内的值，写出再读取必须保留值、精度、NULL 和计算所需的类型身份。缺少必要标记、标记冲突或值域不兼容时明确拒绝。Shuffle 可直接在内部计算类型与存储类型之间映射，不经过前端或 Catalog。

### 当前实现与公共 Schema

后端计算计划使用 `duckdb::LogicalType`，在引擎接口中也称为 `ComputeType`。其复制不携带 Connection、Binder 或运行状态。DuckDB 的 `PhysicalType` 描述内存载荷，由引擎内部及原生向量适配使用。例如 `BIGINT`、`TIME` 和 `TIMESTAMP` 都可使用 `INT64`，但单位、合法运算和文件类型仍由完整描述决定。

PG 与 Catalog 保留 `lemo::LogicalType` 作为声明和兼容编码。接入时核对字段身份、名称、可空性和声明，后续计算、投影、运行时分区过滤及写入分区键使用 DuckDB 原生类型。分析阶段读取尚无精度的 PG NUMERIC 声明时，`declared_type` 以 DuckDB 的 UNKNOWN 表示缺少定型信息，不能把它传给执行槽、字面量或显式 CAST。绑定后的属性、函数签名和恢复检查始终使用实际计算类型。EP 核对扫描列时将 Catalog 声明解码后与实际属性比较，保留排序规则。

Catalog 的[表描述与固定读取](metadata.md#catalog-column-types)已分别使用 `LogicalType` 和 `StorageType`。两者使用独立枚举，覆盖下表 19 种标量，在协议边界校验参数并拒绝内部嵌套类型。表定义只使用逻辑字段，存储字段用于解释具体版本。两者都不持有方言类型。

[元数据写请求和视图](metadata.md#catalog-column-types)、[来源与写入目标](../../modules/query/plan/include/lemo/plan/source_binding.hpp)、[语句结果](../../modules/query/plan/include/lemo/plan/statement.hpp)和[公开结果描述](../../modules/query/api/protocol/include/lemo/protocol/result_batch.hpp)都使用 `LogicalSchema`。PG 的预备语句与 Spark SQL 的描述、结果检查使用相同的字段身份、类型参数和可空性规则。[分析结果](../../modules/query/plan/include/lemo/plan/native_analysis.hpp)将引擎类型名与可选的 `LogicalType` 分开，只有引擎表示的中间值可以没有公共类型。公开结果只允许既有的可空性放宽。

[逻辑类型与存储类型](../../modules/foundation/common/include/lemo/common/table_types.hpp)有各自的枚举和字段类，不能隐式互换。建表和加列请求、`TableDefinition.schema`、`NativeQueryInput.schema`、`NativeQueryBlock.output_schema`、表达式声明和统计信息使用逻辑类型。文件的 `parquet_read_schema`、Task 输入与输出、广播与缓存布局使用 `StorageSchema`。`TableOutput` 同时保留目标表的逻辑定义与固定版本的写入布局，逐字段核对身份、可空性和允许的映射。

默认标量映射由 `scalar_type_mappings` 显式列出逻辑类型与存储类型的配对。[引擎适配](../../modules/engine/duckdb/src/types.cpp)为每一对关联唯一的 DuckDB 类型标识，编译时检查重复和遗漏。公共声明和存储描述分别直接与原生类型转换，Shuffle 无需先构造公共逻辑字段。反向映射检查完整类型、别名、扩展信息、DECIMAL 参数和排序规则，仅凭类型编号或物理宽度相同无法确认兼容。

[校验](../../modules/foundation/common/src/schema.cpp)区分逻辑声明、表文件标量和 Task 存储树。存储树在解码前检查深度、节点数、字段名及每个标量的参数，不依赖 SQL 类型字符串。PG 和 Catalog 的标量声明按原样存取时使用 `scalar_storage_schema` 和 `logical_scalar_schema`。涉及拓宽或版本标记时按[受管表规则](managed-tables.md#内表逻辑类型与-parquet-存储类型)映射。[传输协议](../reference/protocols/transport.md)保留原消息名及编号，接收端根据字段用途选择解码入口。

公共标量使用稳定的 `kind/precision/scale` 编码，非 Decimal 类型的两个参数必须为 0。内部 Task 存储还可递归描述 `InternalStruct` 的具名字段和 `InternalList` 的单个无名子类型，两者均未作为公共 SQL 类型开放。`LogicalField` 与 `StorageField` 分别保存字段 ID、名称和 nullable。字段的 nullable 表示是否允许 NULL，表达式的 nullable 表示结果是否可能为 NULL，实际值是否为 NULL 由有效位或协议标记表达。

| 公共 kind / ID | 计算类型（DuckDB LogicalType） | DuckDB 内存表示 | PG 可见类型 / OID |
|---|---|---|---|
| BigInt / 0 | BIGINT | INT64 | bigint / 20 |
| Decimal / 1 | DECIMAL(p,s)，p≤38 | INT16/INT32/INT64/INT128，按精度 | numeric(p,s) / 1700 |
| Boolean / 2 | BOOLEAN | BOOL | boolean / 16 |
| Varchar / 3 | VARCHAR | VARCHAR | text / 25，当前C collation |
| Date / 4 | DATE | INT32 | date / 1082 |
| Integer / 5 | INTEGER | INT32 | integer / 23 |
| Double / 6 | DOUBLE | DOUBLE | double precision / 701 |
| SmallInt / 7 | SMALLINT | INT16 | smallint / 21 |
| Float / 8 | FLOAT | FLOAT | real / 700 |
| Uuid / 9 | UUID | INT128 | uuid / 2950 |
| Blob / 10 | BLOB | VARCHAR | bytea / 17 |
| Timestamp / 11 | TIMESTAMP，微秒无时区 | INT64 | timestamp / 1114 |
| Time / 12 | TIME，微秒日内时间 | INT64 | time / 1083 |
| TimestampTz / 13 | TIMESTAMP WITH TIME ZONE，UTC时间点 | INT64 | timestamptz / 1184 |
| TinyInt / 14 | TINYINT | INT8 | 显式拓宽为smallint / 21 |
| UTinyInt / 15 | UTINYINT | UINT8 | 显式拓宽为smallint / 21 |
| USmallInt / 16 | USMALLINT | UINT16 | 显式拓宽为integer / 23 |
| UInteger / 17 | UINTEGER | UINT32 | 显式拓宽为bigint / 20 |
| UBigInt / 18 | UBIGINT | UINT64 | 显式拓宽为numeric(20,0) / 1700 |

[`duckdb/types.hpp`](../../modules/engine/duckdb/include/lemo/duckdb/types.hpp) 声明 `decode_duckdb_type/encode_duckdb_type`，用于公共标量与原生计算类型互换。Worker 可直接从存储描述恢复原生列类型，`encode_duckdb_storage_type` 负责生成存储类型。编码要求完整类型及精确往返相等；不接受静默丢失 alias、collation、嵌套结构或宽整数。PhysicalPlan 校验使用原生 `IsComplete()`，不再将所有内存类型先压入19种kind；区域选择仍核对拟暴露边能否物化，实际 Stage/片段编码再次核对。内存能描述某类型不表示当前协议、Parquet、PG或算子已支持它。

日历窗口偏移值由 `common/calendar_offset.hpp` 的 `CalendarOffset` 描述，原生查询使用；现有线协议名称及编码不变。整数序列的含端点基数准入由 `common/integer_series.hpp` 接收已绑定字面量参数，保留 NULL、零步长和有符号行索引边界。

NativeQuery 和 Catalog 值是接入/交接描述，不作为另一套 DuckDB LP。表达式与聚合的定型交给固定 DuckDB Binder；common/protocol 不复制精度、scale 或提升公式。PG adapter 导出已绑定声明和显式 CAST，不链接 DuckDB；测试辅助推导不成为生产类型权威。

表达式绑定优先借用当前事务上下文；没有借用上下文时，备用元数据数据库与连接仅在本次绑定作用域内持有，嵌套绑定复用该上下文。数据库须在线程仍运行时析构，不能依赖线程退出时它与 DuckDB 分配器内部 TLS 的跨库析构顺序。此生命周期约束不改变表达式定型或查询调度策略。

查询和任务解码负责结构、版本、类型参数、字段引用及声明一致性；固定 DuckDB Binder 检查具体函数与参数的计算签名，片段重建再次核对固定输入及输出类型。非法声明必须在候选发布前拒绝，不通过隐式结果 CAST 掩盖不匹配。元数据分析上下文不得读取业务行或自动加载外部扩展；绑定上下文不跨其所有者生命周期保存。

PG 输出声明与计算类型分开。DuckDB Binder 决定聚合、窗口和普通表达式的实际类型。直接投影、带排序或 DISTINCT 的整数 SUM 都保留 HUGEINT，分析时不为 PG 套用私有转换函数。用户显式 CAST 按原位置绑定。SIGN 通过相邻的 SMALLINT 转换公开 TINYINT，FLOOR、CEIL 和 TRUNC 复用通用数值结果校验。文本长度、位置和时间字段的公开约定见[绑定参考](../reference/planning-kernel.md)。与 DISTINCT 混合产生的共享 CTE/单行聚合分支同样留在闭合区域，详见[聚合收尾](planning/operators.md#global-aggregate-finalize)。

PG adapter 根据 DuckDB 观察到的计算类型装配表达式。整数 SUM 的公开转换还要核对 PG 已绑定的有符号整数重载。每个查询块按输出位置记录符合条件的 HUGEINT，派生列和标量子查询按词法层级找到所属查询块，再引用对应的输出位置，集合操作要求每个分支的对应列都符合条件。仅有 HUGEINT 类型不能取得公开转换资格。内层声明不提前转换，即使组合表达式的值超过 38 位，外层仍能以原生 HUGEINT 计算。PG 的 NUMERIC(38,0) 输出标记只提供声明。LP 在根查询完成后为这类结果添加受检转换，集合分支仅核对声明，不能提前缩窄。Describe 和 Portal 共用 PG 结果 typmod 映射，包括 DECIMAL 的已声明精度及 UBIGINT 的 NUMERIC(20,0)。

物理列仅描述固定DuckDB实现，不成为公共wire编码。原生源码完整枚举、向量形式与扩展入口见[源码梳理](../work-items/duckdb-type-compute-source-review.md)。

### 计算类型与分布式交接

普通标量在 Shuffle 边界保留同名计算类型。[Shuffle 适配](../../modules/query/native_fragment/include/lemo/native_planning/state.hpp)通过 `native_boundary_storage_type` 生成独立的 `StorageType`。底层 `native_boundary_vector_type` 给出 DuckDB 向量绑定所需的原生载体，原始计算签名随现有文件元数据校验。HUGEINT/UHUGEINT 使用 UUID 16 字节载体，受限嵌套列递归映射，合格 AggregateState 使用已证明的原生标量或结构布局。此映射是可逆 I/O 适配，不向计算计划引入 UUID 业务运算，也不新增公共类型支持。复用分区还须核对原始键类型和比较语义。

2026-11-25 对 `edb8d5a90` 的静态核查：真实 RDD 边界由 [NativeRDDOutputLayout](../../modules/query/spark_task/src/native_rdd_planning_bindings.cpp) 生成；[Task 协议](../../modules/cluster/protocol/src/task.cpp)编码字段 ID、名称、kind/参数、内部结构及 nullable；[state.cpp](../../modules/query/native_fragment/src/state.cpp)保存并校验原始类型、边界版本与构建身份。特殊值缺少已验证文件元数据或类型不符时拒绝解码。普通标量编码要求完整类型精确往返，不能静默丢弃 collation/alias。

[Worker 普通输出与原生路由](../../modules/cluster/worker/src/fragment_execution.cpp)对特殊值采用存储适配后 Hash；分布式路由不要求与单机 Hash Join 的内部桶号相同，但所有参与同一分布合同的生产者必须对等价值一致分桶。[Hash 合同复用](../../modules/query/plan/src/physical_properties.cpp)比较引擎版本、算法、桶映射、完整键类型及比较语义。[Range Writer](../../modules/cluster/worker/src/duckdb_shuffle_writer.cpp)先按原始输入路由，再转换存储载体，不能按 UUID 业务顺序替代宽整数数值顺序。上述是已读路径，不代表所有模式和恢复组合已运行验证；剩余证据见[类型交接待办](#type-boundary-followups)。

### 与 Spark 类型的对应边界

下表对照上游 Spark 的类型类别。Lemo 的 Spark SQL 入口实际接受的类型名与描述名见[公共类型对照表](../development/capabilities.md#public-scalar-types)，对照关系不保证计算语义兼容。固定依据为 Spark 4.0.1 / `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [DataType.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/types/DataType.scala)、[TimestampType](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/types/TimestampType.scala) 与 [TimestampNTZType](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/api/src/main/scala/org/apache/spark/sql/types/TimestampNTZType.scala)。本次读取类型定义，未核对 Spark 全部函数、转换、Hash 和对应测试。

| 当前公共类型（共19种） | Spark 类型类别 | 等价范围限制 |
|---|---|---|
| Boolean | BooleanType | 表示对应不替代逐操作语义核验 |
| TinyInt / SmallInt / Integer / BigInt | ByteType / ShortType / IntegerType / LongType | PG 来源拓宽和溢出规则另受原合同约束 |
| UTinyInt / USmallInt / UInteger / UBigInt | 无直接内建无符号整数类型 | 不能用同宽有符号整数替代 |
| Decimal | DecimalType | 精度、scale、提升、舍入和溢出须分别核验 |
| Float / Double | FloatType / DoubleType | NaN、正负零、CAST 和错误语义不能从名称推导 |
| Varchar / Blob | StringType / BinaryType | 文本 collation、长度及 CHAR 规则不自动等价 |
| Uuid / Time | 无直接内建 UUID/独立 TIME 类型 | 不退成文本或整数后宣称同义 |
| Date | DateType | 当前公开值域和日期操作准入分别核对 |
| Timestamp | TimestampNTZType | 均为微秒无时区类别，不保证全部值域/函数同义 |
| TimestampTz | TimestampType | 均为微秒时间点类别，不保存输入时区身份，不保证全部解析/显示同义 |

Spark ArrayType/MapType/StructType、Interval 家族、VariantType、CharType/VarcharType 及 UDT 不能由上述标量对应推导为已开放。DuckDB 内存类型可表达、跨 Task 可无损交接、公共列可读写返回是三个独立完成条件；后端仍以 DuckDB 为计算语义权威。

## 3. 映射、值与计算边界

### 从来源到客户端

1. Catalog固定Schema、字段身份和来源引用；Reader检查实际文件Schema，不以第一个文件的类型掩盖后续不一致。原生来源类型与PG可见类型分别表达。
   Iceberg 的 Parquet 字段 ID 映射保留表 Schema 的必需字段约束，缺少必需字段时拒绝读取。字段存在且类型匹配仍不能证明扫描值非空，因此 Catalyst 对这类扫描输出保守标记为可空，保留依赖实际 NULL 值的表达式。
2. PG绑定到准确的OID/typmod；外表声明与来源映射不符时拒绝，重新准备不能绕过检查。分析期Describe与执行期Portal必须给出一致结果类型，不通过Describe提交计算任务。
3. 对没有直接PG等价物的5种整数，在原生Input之后生成显式无损拓宽Project；infer与实际构图共用映射。来源Schema不变，字段身份和NULL保持，后续PG业务表达式使用拓宽后的计算域。原生计算结果为 TINYINT（如 SIGN）时同样保留显式 SMALLINT CAST；不能只修改 PG 结果 OID 而省略实际计划转换。
4. 公共表达式固定类型、CAST和结果Schema，master保持这些合同并决定分布；Worker核对原生绑定/输入/输出Schema。不能让Worker按同名SQL函数重新猜测语义。
5. Task输出、Shuffle和最终Parquet必须无损保存所声明类型。ResultStream使用有类型Schema及规范结果单元格，PG构造原生Datum，再按客户端文本/二进制格式输出。传输文本不是业务类型降为VARCHAR的许可。

UBIGINT最大值18446744073709551615超出BIGINT，必须完整进入Decimal(20,0)，不能经DOUBLE中转。PG外表只接受numeric(20,0)。该映射保证来源值精确，不保证后续PG表达式具有原始窄/无符号域的溢出行为；表达式、SUM/AVG 和混型提升仍按 PG 映射、原生 Binder 与实际片段分别准入，不能由来源类型推导原始整数域的计算行为。详细范围见[整数记录](../work-items/integer-types.md)。

Parquet Reader 从文件 schema 解释无符号 64 位整数。带现代 `INTEGER(64, false)` 标注的 `INT64` 和带兼容 `UINT_64` 标注的 `INT64` 均绑定为 `UBIGINT`；两种标注同时存在时必须一致。无注解的普通 `INT64` 仍绑定为 `BIGINT`。公共来源登记和 Worker 使用正常 Parquet 绑定得到的类型，固定表 Schema 仍须与实际文件兼容。 无符号 64 位列只使用按声明类型排序的 min_value/max_value，忽略按有符号顺序记录的旧 min/max。

### NULL、空与二进制

NULL、空文本、空BLOB、有Schema的零行关系是不同状态；未来空集合、NULL集合及包含NULL的集合也必须分别定义。普通比较使用三值逻辑；NULL安全比较、分组等价与Join匹配规则分别表达。COUNT空输入为0，其他聚合按其合同返回NULL等结果，不能统一用默认零值替代。

BLOB原生计算保留任意字节、NUL和高位字节；PG先解析bytea Datum，计划常量使用逐字节有检查转义。结果以`\x`加十六进制传输，空BLOB与NULL分开；不依赖bytea_output或UTF-8解释。常量/参数和结果有不同大小限制，见[BLOB边界](../work-items/blob-type.md)。异常、溢出、取消或超限不能伪装成NULL、空批次或EOF。

直接 NULL 常量的 CAST 按固定 DuckDB 的 NULL 传播处理，不因目标精度缩小而建立额外错误验收物化；普通 nullable 列及可能失败的子表达式仍须验收。证据与执行测试见 [Q2 NULL 转换记录](../work-items/q2-null-cast-acceptance-20261028.md)。

### 时间、精度与方言

TIMESTAMP与TIMESTAMPTZ使用不同逻辑合同：前者无时区，后者保存UTC时间点，不保留输入偏移量或命名时区。PG的2000纪元与DuckDB的1970纪元不能直接混用整数；适配器按历法字段和微秒规范化。BC标记的位置显式转换；TIMESTAMPTZ有限结果明确带+00，PG再按会话TimeZone/DateStyle显示。TIME保留24:00:00，与00:00:00不同。

时间来源映射固定微秒，PG外表接受缺省精度或6；低精度声明拒绝，不静默舍入来源。两引擎有限时间范围不完全一致，越界在对应解析/CAST/结果输入边界明确失败，不截断、饱和或变成NULL。PG已折叠的常量与运行时列不是天然等价，不能据常量成功宣称时间函数族或运行时精度归约已支持。

Parquet 毫秒时间读入时由 DuckDB 精确扩为微秒。公共来源登记与 Worker 文件绑定将旧 INT96 绑定为日期和纳秒日内时间，由现有公共 Schema 或实际文件类型校验拒绝，避免默认微秒解码截掉尾数。标准纳秒时间也超出当前公共类型范围。Iceberg 提交新文件仍校验原始微秒单位和 UTC 标志。

Parquet Reader 在解析 footer 的列类型时检查现代或旧式 DECIMAL 标注，拒绝精度超过 DuckDB 精确上限 38 的文件。两种标注同时存在时必须一致。文件声明的原生 `DOUBLE` 走现有浮点路径。类型检查复用正常读取所需的 footer，来源登记和 Worker 无需为此另查 `parquet_schema()`。

DATE也有独立准入边界：当前PG DATE字面量/参数只接受公元1—9999年的有限ISO日期；不能把这个限制套用为所有Parquet来源日期的统一值域，也不能据DATE类型存在宣称日期无穷、BC、提取及跨时间类型转换都已完整兼容。各操作仍按已声明能力及范围检查执行。

### 分布式键、向量与函数

Join、GroupBy、Distinct和排序仍由master组织Exchange/Stage，Worker执行分区内运算。分区前固定共同键域和CAST，等价值必须同桶；NULL分组同桶不意味着普通Join匹配NULL。当前原生Hash标识为`duckdb_hash_2_0_0`，范围桶是排序布局估计，不能用显示串或单位错误的整数改变顺序。AQE与重放不得重解释类型或混用Hash实现。

DuckDB通常按DataChunk/Vector执行，可使用flat/constant/dictionary及有效位；向量化不等于每个函数内部都有SIMD，也不等于所有路径不逐值处理。标量UDF可由向量执行包装后逐值调用，复杂函数可以自行处理批次；PG解析/折叠、计划/调度和结果协议也不是向量计算。类型接入不等于新增UDF注册或UDAF支持；函数签名、NULL/可失败性、实现版本及UDAF跨Task稳定状态仍遵守[函数扩展前置契约](#函数扩展的前置契约目标尚未实现)。

## 类型合同的校验与错误归属

| 边界 | 校验内容 | 不替代的保证 |
|---|---|---|
| 公共 Schema/表达式 | 稳定 kind/参数、字段身份、完整类型/nullable 与合法结构 | Schema 有效不表示某个运算或所有格式已支持该类型 |
| PG 接入与结果描述 | 原绑定类型与公共推导一致，显式表达兼容拓宽/CAST，Describe 与 Portal 签名一致 | OID、显示名或相同物理宽度不能证明语义相同 |
| Worker 原生绑定/输出批次 | 固定计划在当前 DuckDB 绑定；检查实际列数、类型及声明非空合同 | 不重复逐值证明所有原生算术，也不扩大全局求值域 |
| Parquet 与结果读取 | 文件 Schema 与固定存储映射匹配，恢复后核对目标类型，按规范单元格编码并区分 NULL/空/EOF | 显示为文本不表示业务类型变为 VARCHAR；文件可读不证明完整 SQL 操作集可用 |
| 客户端返回 | PG Datum 输入、文本/二进制编码及当前准入范围检查 | 客户端转换失败仍是消费错误，不能跳过该行或据此重新执行 |

类型不兼容在拥有信息的最早边界明确拒绝；跨任务聚合状态、Hash 键及版本要求仍由各自合同检查。DuckDB 原生错误与 lemo 显式兼容守卫分开，错误不能伪装成 NULL、零行或 EOF。批次句柄只在提供者声明的借用范围内有效，不能跨 RPC 或异步回调保存其指针。

当前类型能力仍分散在公共校验、PG 映射、原生绑定及格式/结果适配中；尚无统一的逐类型/逐操作能力注册表。后续若收敛注册，须先明确谁维护来源、比较/Hash、状态编码与客户端能力，不改变既有语义或用一个“支持类型”布尔值替代整个链路。具体源码入口见[查询执行源码导航](../reference/modules.md#查询执行源码导航)。

公共结果描述可以比内部计算证明保守：例如 PG 表达式结果 nullable=true，而 COUNT 在内部已证明非空。`ResultContract` 保留这种公开视图，终端编码仅允许 nullable=false→true，内部 ValueId/类型/比较域/非空证明及中间输入输出不变；禁止无证明的反向收窄。该适配不引入新 kind，也不通过放松 Gateway 描述相等性解决差异。实现与验收见[公共结果边界](planning/compilation.md#公共结果边界可空性与名称对齐)。

<a id="4-为什么剩余类型暂不实现"></a>
## 4. 类型扩展的表示约束

未完整开放多数是 lemo 公共编码、存储往返或 PG 边界尚未闭合，并非 DuckDB 缺少原生类型。LIST/ARRAY/MAP/STRUCT、宽整数、INTERVAL、ENUM 等已有原生类型；有类型枚举仍不证明所有函数或格式支持。类型扩展必须证明来源、Shuffle、持久输出与客户端之间的无损表示；仅验证 DuckDB 内存 SELECT 不足以覆盖文件往返。下表保留既有[原生类型分析](../work-items/duckdb-type-compute-source-review.md)提出的表示风险与设计前提，属于待闭合问题，不将历史探针观测推广为当前版本所有路径的运行结论。

| 类型 | 表示风险或设计缺口 | 接入前须明确 |
|---|---|---|
| HUGEINT / UHUGEINT | 默认 Parquet 往返变 DOUBLE；公共 Decimal 上限38位。HUGEINT/UHUGEINT 已有内部精确值信封及等值分组证明 | 公共表示、完整运算/排序键能力与 PG 结果/参数映射仍须单独补齐；内部信封见[物理计划](planning/operators.md#内部宽整数与已展开-groupingsets)，不能借 DOUBLE 或截到 Decimal38 |
| BIGNUM / VARINT | Parquet变VARCHAR，公共类型没有变长大整数及其范围/资源合同 | 独立类型身份、精确编码、PG表示和算术/比较能力；不能仅保留十进制显示串 |
| BIT | Parquet变VARCHAR，位串身份及长度合同丢失 | 无损存储元信息、PG varbit/长度映射和比较/Hash规则 |
| INTERVAL | 1微秒经当前Parquet写读变成零 | 无损月/日/微秒三分量表示及PG映射；确认比较/Hash归一化和时间算术，不用固定秒数替代月份 |
| TIME_TZ / TIMETZ | Parquet写读丢偏移量，12:00+05:30成为12:00+00 | 同时保存本地时间和偏移量，并证明比较、排序、Hash及PG二进制等价 |
| TIME_NS | Parquet变VARCHAR，PG TIME只有微秒 | 纳秒存储身份、无损PG表示及精度运算合同 |
| TIMESTAMP_NS / TIMESTAMP_TZ_NS | TIMESTAMP_NS已有历史Parquet九位精度观察；TIMESTAMP_TZ_NS文件往返尚未核实。PG timestamp只有6位 | 单独决定PG公开表示/协议、绑定和精度运算；不能截断成微秒后宣称接通 |
| TIMESTAMP_SEC / TIMESTAMP_MS | Parquet读取提升为已有TIMESTAMP；值可读，独立秒/毫秒类型身份不能保持 | 若确需独立kind，保存/恢复精度身份；仅值读取继续用现有微秒类型，不重复造假身份 |
| LIST / ARRAY / STRUCT / TUPLE / MAP | 公共DataType尚未开放递归元素/字段、固定长度和嵌套NULL；内部InternalStruct不等于一般公共支持 | 递归Schema、字段/元素身份与边界、全部持久编码、PG数组/复合或其他明确表示及逐操作能力 |
| UNION / VARIANT | 除递归结构外还缺变体标签、缺失/NULL和值访问合同 | 标签/Schema演进、编码及比较/Hash能力门禁；不能因为物理上类似STRUCT就等同处理 |
| ENUM | 字典、类型身份、顺序和元信息版本未定义 | 稳定字典与类型权威、演进/恢复及PG映射；不传裸物理码或退成文本 |
| CHAR | 固定DuckDB兼容/内部枚举不等于独立PG bpchar语义 | 有实际定长补空格需求时单独定义；当前继续只声明VARCHAR能力 |

SQLNULL/UNKNOWN/ANY/USER/TEMPLATE/STRING_LITERAL/INTEGER_LITERAL/TABLE/LAMBDA/POINTER/VALIDITY/AGGREGATE_STATE属于绑定、内部或执行专用用途，不列作待开放业务列。SQL NULL由具体类型和nullable承载；JSON等扩展别名也不能仅凭底层VARCHAR就宣称语义/函数族已接通。

## 5. 将来扩展时的准入与依赖

新类型可以只开放部分操作，但必须分别声明来源/落盘、参数/结果、CAST、比较、Hash/分组/Join、排序、聚合和各格式读写能力；未支持项在适当准入边界拒绝。当前能力仍由各构造器/白名单/switch检查，尚无统一能力注册表，不能把本节写成已实现注册系统。

兼容路径按依赖推进：先确定无损表示及PG边界，再定公共参数/子结构和稳定编码，随后接原生绑定与操作，最后验证分布/持久重放。INTERVAL可作为未来无损存储切片的候选；纳秒、大整数、嵌套/枚举各需独立合同。此处只记录前提，不排期、不继续实现，也不预选新的文件格式或建立旁路执行链路。

新增公共 kind 只能追加稳定 ID。现有共享线协议的 0–18 保持原义，19 和 20 分别保留给 Task 内部 STRUCT 和 LIST。新类型须跳过已占用编号，分别核对逻辑与存储端的编号、默认配对及格式专属规则。多种逻辑类型共用一种文件表示时，由格式适配器结合字段标记恢复，不能向默认配对表加入歧义反向映射。查询、Task 和结果协议须声明相应能力要求，具体版本由协议参考维护。解码、表达式、派发及持久输出均须核对类型身份、精度、Hash 和函数实现版本，接收端明确拒绝未知能力，不由本节承诺混版本运行。

<a id="type-system-goals"></a>
### 类型体系重构与统一

目标是让新增方言复用同一份表定义，让存储格式变化不改变计算语义。沿用 [EPIC-DIALECT-BASE](planning/spark-framework.md#dialect-semantic-binding) 和[统一看板](../development/spark-tracker/index.html)，以下为同级事项。Component 为类型与方言，工作线为类型完善。既有能力核实与具体实现分别验收，保留 T47、T48、T49 和 DIALECT-PG-TYPES 的证据与范围。

| 事项 | 交付边界 | 完成条件 |
|---|---|---|
| <a id="type-logical"></a>TYPE-LOGICAL · Feature | 统一 19 种公共标量的逻辑类型和参数，迁移 Catalog 及公共查询描述 | 同一字段跨方言保持身份、值域和约束。逻辑 Schema 无法接收计算专用类型和内部存储类型，既有表定义往返一致 |
| <a id="type-compute"></a>TYPE-COMPUTE · Feature | 复用 DuckDB 原生类型和 Binder，显式映射输入及公开结果 | 逻辑参数在绑定时生效。原生中间结果独立存在，表达式、算子及聚合签名不靠物理宽度或公共枚举推断 |
| <a id="type-storage"></a>TYPE-STORAGE · Feature | 隔离表、文件与 Shuffle 的存储描述，区分默认写入选择与固定版本读取 | 合法值、精度、单位、NULL 和原始类型身份无损恢复。拒绝不兼容类型、错配标记和超出声明域的值 |
| <a id="type-adapter"></a>TYPE-ADAPTER · Feature | 限定前端声明、参数与结果映射，复用方言已有类型描述 | PG 的 Describe、Portal、实际结果一致，现有 Spark SQL 入口沿用同一逻辑 Schema，不能准确表达的类型明确拒绝 |
| <a id="type-consistency"></a>TYPE-CONSISTENCY · Task | 核对声明、绑定、执行、物化和返回，清理跨层通用描述 | 编译期隔离与实际转换均有证据。既有协议、历史文件、计算及已支持的分布、重试和恢复路径分项验收 |

第一步覆盖 TYPE-LOGICAL 和 TYPE-STORAGE 的表描述、固定读取及对应的提交校验。依据 iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9` 的 `SchemaField`、`json_serde.cc` 和 `SchemaJsonTest.RoundTrip`，读取字段 ID、名称、类型、可空性与文档。字段文档中的版本化标记是 [Lemo 受管表约定](managed-tables.md#内表逻辑类型与-parquet-存储类型)。DuckDB 2.0.0 的 `types.hpp`、`types.cpp`、`vector.cpp` 和 `test_logical_type_immutable.cpp` 用于核对计算类型与向量表示的分界，计算绑定尚未在这一步改造。

写请求、视图和公开查询描述迁移时，按 PostgreSQL 17.4 的 `exec_describe_statement_message`、`SendRowDescriptionMessage` 和 `prepare.sql` 核对预备语句的结果描述与协议类型参数。DuckDB 2.0.0 的 `PreparedStatement` 和 `BaseQueryResult` 使用完整计算类型。Lemo 在适配层转换公开字段，描述与取数共用逻辑合同。建表与加列、查询声明、统计、物化和恢复沿用上述边界。另核对 DuckDB 2.0.0 的 `LogicalType::EqualsIncludingCollation`、`LIST`、`STRUCT`、`Vector::Reference` 和 `test_parquet_schema_incompatible_nested_types.test`，对载体相同而签名不同的情况保留完整类型核验。迁移保留已有协议编号和编码，优先使用显式边界转换。以上目标不增加 SQL 类型、复杂类型操作、存储格式或方言运算规则。排序默认值与函数实现选择另循[方言绑定设计](planning/spark-framework.md#dialect-semantic-binding)。

### 五项目标集成前的本地验证

基于 `6a3883037079` 的本地 Debug 工作树已接入五项目标。编译期检查逻辑、计算和存储描述不能隐式互换，保留 Protobuf 原有类型编号。以下为按改动范围分轮取得的证据。上游源码和测试用于核对合同，未执行上游测试。

| 入口和报告编号 | 验证范围与限制 |
|---|---|
| `20261224T055149Z-5bbacc0c`、`20261224T055421Z-c0053bf2` | 19 种标量、参数及异常类型、表达式与聚合绑定、协议、文件、Shuffle、AQE 和恢复。扩大回归通过 120/121 个入口，NDV 双 Worker 断言失败，后续单列复验 |
| `20261224T061456Z-8bf5094b`、`20261224T062454Z-b9f9cb7c` | 修正同型字段配对后 25 个入口通过。再用同一逻辑 TIME 和不同合法存储布局补测固定扫描及超限回退，核对匹配、拒绝、事务身份与读取清理 |
| `20261224T062147Z-5d04cfc5` | PG 类型参数、预备语句、Describe 与 Portal 分批返回通过。NDV 17/17 通过，旧夹具出现过参与者波动，主线已[修正双 Worker 参与验证](../reference/optimizer-statistics.md#ndv-map-placement)。另有热 Join 取消用例未触发取消 |
| `20261224T062617Z-29f248f5`、`20261224T062923Z-a3e0783f` | 复现 PG 夹具误用 EXPLAIN Stage 编号。按运行时结果作业与派发记录同步后，同一制品和输入下的 Portal、取消和连接恢复均通过。集成采用主线按实际执行计划与派发记录匹配的夹具 |

按各入口最近一次完整结果去重，共覆盖 59 个 UT、71 个 IT、9 个 E2E 和 2 个工程检查入口。225 个具名 E2E 场景包含 PG 建表、加列、分区、协议和 Spark SQL 目录、视图、写入，未逐条统计 SQL。证据限于已选本地场景，不代表全量回归、远端部署、任意历史版本或所有类型与算子的组合。

<a id="type-boundary-followups"></a>
### 类型交接待办与证据缺口

类型任务沿[三个方言交付目标](planning/spark-framework.md#dialect-semantic-binding)归属，不再单列泛化的类型完善Epic。共用类型及特殊交接核实归方言基础能力；原公共类型扩展选型按Spark兼容需求归Spark方言，PG专属类型映射与结果一致性归PG方言。沿[统一任务委托流程](../README.md#task-delegation)先核实公共19种标量和已承诺的内部HUGEINT/UHUGEINT、受限STRUCT及聚合状态交接，保留既有编号、承诺、实现和限定验证成果；具体方案由执行者推进中补充。

核实须分别记录已实现、已验证、明确受限与待核实，覆盖原承诺适用的操作和边界，不将“类型已接入”扩大为所有操作或格式均已支持，也不把缺报告、无法访问旧报告或无同名声明直接判为未实现。先复用适用证据；确认原目标内的实现缺口后登记关联Bug/Feature，确认必要证据缺口后登记关联补证Task，按目标归入对应方言Epic及实际委托推进。若原目标已有充分证据，可提交该任务验收关闭，无需制造新的开发工作；这不表示对应方言Epic已经整体完成。新增公共类型独立建Feature，不作为既定类型核实任务的关闭前提。原目标内必要缺口处理完毕、支持边界回到原owner且无未裁决事项后，才可核定该任务收尾完成；未核实项不能靠改写支持范围消除。

主 owner 为本文；处理层级均为 L2 专项分析，接收人待分配，未排期。记录不授权实现或运行产品验证。基线为 `edb8d5a90`（2026-11-25 静态核查）；本次未确认 Hash/排序产品缺陷，未运行引擎或恢复测试。

| 标识/分类/状态 | 已知依据与反证 | 剩余范围、最小下一步与完成条件 |
|---|---|---|
| TYPE-CAPABILITY-MATRIX / 证据缺口 / 待核实 | [公共类型对照表](../development/capabilities.md#public-scalar-types)已列出 19 种标量的方言名称和受管存储映射，[操作范围](../development/capabilities.md#type-operations)区分已有用例和运行证据 | 19 种类型已有非空边界或代表值的 Parquet 往返验证。继续逐类型核实参数与结果、CAST 源和目标组合、比较与 Hash 分发的一致性、Join、分组、排序和聚合。共用核实归基础能力，Spark 类型及 Parquet 合同关联 TYPE-PUBLIC-EXTENSION，PG 专属合同关联 DIALECT-PG-TYPES。确认缺口另列任务，不先建立新注册框架 |
| TYPE-BOUNDARY-CONSISTENCY / 证据缺口 / 待核实 | 常规Writer与原生路由均对特殊值先适配后Hash，Range先路由后适配，分区复用检查完整类型合同；暂未发现前述载体改变顺序/分桶的可操作缺陷 | [复合键回归](../../modules/query/native_planning/tests/batch_execution_test.cpp)对常规 Writer、原生 COPY 和原生存储逐桶核对 DuckDB Hash 和行内容，限于含 NULL 的 DECIMAL(38,9)、VARCHAR、UBIGINT 组合。复用消费者仍需核对。对照原承诺判断宽整数、受限STRUCT及合格聚合状态的值/身份无损恢复、同合同路由、Range顺序和错配拒绝是否闭合；具体缺口另列关联修补或补证任务，只覆盖适用AQE、Attempt重试及受支持恢复，不扩大能力声明 |
| TYPE-PUBLIC-EXTENSION / 未实现目标 / 目标与原则明确、具体范围待核 | 第4节列出表示约束；内部宽值/STRUCT已有适配反证，不能归结为DuckDB不支持。历史Parquet探针不是固定2.0.0全路径验证 | 原编号保留，按Spark方言目标核实类型映射、Parquet精度和类型身份，保留公共类型扩展选型及INTERVAL候选但不预定首包；具体缺口确认后形成独立实现范围，无损表示/公共Schema/前端边界/操作准入及版本由执行者调查，共用机制关联基础能力 |
| DIALECT-PG-TYPES / 证据缺口 / 待核实 | 已有PG类型映射和兼容例外，不等于全部PG类型与计算语义兼容；本项未新增产品验证结论 | 归PG方言，核实类型、numeric精度、OID/typmod、参数/CAST、Describe/Portal和实际返回，区分既有DuckDB基准与PG例外，明确保留或迁移范围；保留原成果，确认缺口另列实现或补证任务 |

[原生边界单元测试](../../modules/query/native_fragment/tests/buffer_contract_test.cpp)检查宽整数极值与 NULL 往返、原始身份错配与缺失元数据拒绝、嵌套值的存储和路由资格，以及 NULL STRUCT 隐藏子字段的 Hash 一致性。[批次执行集成测试](../../modules/query/native_planning/tests/batch_execution_test.cpp)通过[文件读取夹具](../../modules/query/native_planning/tests/state_codec_contracts.hpp)检查损坏页、文件元数据和过滤投影。这些用例不覆盖所有 Writer、Range 和跨阶段分区复用路径。

## 函数扩展的前置契约（目标，尚未实现）

一般 SQL UDF 注册、原生 UDF 和 UDAF 尚未开放；已有受控 SQL 表达式内联的范围见[函数准入](../reference/sql-foundations.md#函数内联与尚未实现的扩展)。下面保留一般扩展的有效设计前提，不定义当前签名、不排定实现批次，也不授权新运行时或插件加载。当前拒绝范围由[能力矩阵](../development/capabilities.md)维护。

新增计算类型和函数沿用 DuckDB 2.0.0 的 `ExtensionLoader` 接口。已有原生类型直接复用。确需增加类型时通过 `RegisterType` 注册，标量、聚合及窗口函数使用 `RegisterFunction`。转换由 `RegisterCastFunction` 注册，默认代价 -1 表示只允许显式转换。允许隐式转换时必须明确方向和代价。现有共同类型规则不足时使用 `RegisterCombineTypesRule`，由 DuckDB 统一处理类型合并。上游参照 `src/main/extension/extension_loader.cpp`、`extension/json/json_extension.cpp`、`extension/json/json_functions.cpp` 和 `test/sql/json/test_json_cast.test`。

注册归单机引擎初始化，master 分析与规划、worker 执行和恢复使用同一份受控实现。必须在冻结绑定环境前完成注册，并能识别和拒绝版本或实现不一致。现有表达式快照不能单独证明未来扩展的实现身份。接入新的公共类型还须分别完成 PG、Catalog、Shuffle 及存储边界的表示验证。这里规定后续接入方式，当前未开放外部扩展加载或任意 UDF 注册。

| 路径 | 开放之前需要闭合的条件 |
|---|---|
| 安全 SQL 表达式函数 | PG 保有命名空间、注册、绑定、权限和缓存依赖；只有完成分析/ACL 且可证明安全展开的既有表达式树才能交给 adapter。核对参数求值次数、strict NULL、输出 typmod、确定性和递归依赖；不向 Worker 重发函数体 SQL，不把残留任意 FuncExpr 当成已支持 |
| 原生 C++ 标量函数 | 固定函数身份/实现摘要、精确入出类型、逐参数 NULL 策略、结果 nullable、确定性/状态性、错误与取消行为。计划携带解析后的身份，不携带函数指针；Worker 执行前和恢复重放都核对同一实现 |
| UDAF | 除签名外，定义 initialize/update/combine/finalize/析构、稳定的跨 Task 状态编码与版本、空输入/全 NULL、DISTINCT/FILTER 和可合并性。DuckDB 进程内 combine 不等于已具备跨 Task 状态协议；没有合并证明则完整组执行或拒绝 |

原生函数优先研究静态注册和固定 DuckDB 向量函数接口；逐值包装与批量回调都不能自动证明 SIMD 或另一套执行器已实现。有状态实例按 Task 隔离，长回调须协作处理中断，失败/取消后析构并沿 Attempt 围栏丢弃未发布输出。外部副作用需要独立的执行与重试契约；非确定性不能随意复制或常量折叠，重试也不承诺外部 exactly-once。

函数定义和版本的持久权威、PG 名称/ACL 映射、替换/撤权失效尚需明确；已固定的保存计划不能静默换实现。动态库分发、其他语言、环境和隔离须单独决策，不能从本节推导加载器或 Python 进程执行已获批准。

验证应覆盖重载/替换/撤权、参数与 NULL 违约、求值次数、嵌套、取消和资源释放、发布前错误、Worker 未知实现及持久重放。固定 Spark 注册/表达式展开机制与 DuckDB 原生接口的对照见[源码梳理](../work-items/duckdb-type-compute-source-review.md)；PG 可解析或标记 IMMUTABLE 不足以证明安全内联，须保留原函数 ACL、依赖和实际参数需求。

## 6. 实现与验证入口

逐类型、逐操作与各格式的实际支持见[能力矩阵](../development/capabilities.md)，接口编码由协议参考维护。验证须覆盖来源/文件往返、参数与结果、NULL、精度与溢出，以及比较/Hash/排序的一致性；内核类型存在或公共 kind 已定义均不代表整条链路支持。实际测试选择见[测试规则](../testing/README.md)。
