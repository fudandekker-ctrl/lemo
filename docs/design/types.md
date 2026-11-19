# 类型系统设计

本文细化[标准设计的类型与计算契约](README.md#type-computation-contract)，不建立另一套总体架构。实际公共类型和协议支持见[能力矩阵](../development/capabilities.md)；未明确的类型扩展只规定目标与接入前提。

## 1. 语义基准与职责

默认采用固定DuckDB 2.0.0的类型和任务内计算语义；PG 17.4负责协议、会话、解析绑定、权限和前端规范化，adapter交接owned查询语义。C++ master保留Spark方向的全局规划、Dataset/RDD/Stage/Task/Shuffle、调度、恢复和AQE；固定DuckDB内核承担master关系规划与Task局部执行。这里没有一套JVM Spark DataType在生产链路中传递，Spark机制也不代替公共类型合同。

PG已经完成的常量折叠、历史数值/文本规则及无符号整数的PG兼容映射是必须显式登记的边界，不能宣称三套引擎完全同义。已登记差异与待明确行为由[差异清单](../reference/type-semantics-differences.md#semantic-baseline-migration)维护；未开放的语法、类型、函数或格式明确拒绝。

## 2. 逻辑类型、物理表示与公共Schema

逻辑类型决定值域、精度、合法CAST、函数重载、比较/排序/Hash、聚合状态和客户端描述，不只影响存储。物理表示决定向量载荷、读取/写出和执行模板；同一物理表示可以承载不同逻辑语义。例如VARCHAR/BLOB共享物理VARCHAR，BIGINT/TIME/TIMESTAMP共享INT64，都不能因此互换比较、单位或协议含义。

后端计算计划统一使用固定 DuckDB 的 `LogicalType`：原生 LP、分布式 PhysicalPlan 的列/Hash/Generator/聚合状态签名，以及 Worker 构图后的树 Schema、输出 Writer 和结果流均保存原生类型值。`LogicalType` 的复制不携带 Connection、Binder 或运行状态；字段 ID、nullable、比较域及分布合同继续由 cspark 拥有。

公共`DataType`仅作为 PG 接入描述、协议与持久 Schema 的稳定表示，使用自有kind及必要参数，不序列化DuckDB枚举、对象、指针或内存布局。当前仅有`kind/precision/scale`，非Decimal参数必须为0；`ColumnField`另存字段ID、名称及nullable，表达式也携带结果类型/nullable。nullable表示是否可能缺失，真实值是否NULL由独立有效位/协议标记表达。嵌套类型未来还需要递归子类型和各层NULL合同，当前结构不足以表达。

| 公共kind / ID | DuckDB逻辑类型 | DuckDB物理表示 | PG可见类型 / OID |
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

`duckdb/types.hpp` 的 `decode_duckdb_type/encode_duckdb_type` 是唯一标量编码边界：接入和 Worker 输入绑定时恢复 `LogicalType`，生成任务、物化文件或公开结果描述时编码。编码要求完整类型及精确往返相等；不接受静默丢失 alias、collation、嵌套结构或宽整数。PhysicalPlan 校验使用原生 `IsComplete()`，不再将所有内存类型先压入19种kind；区域选择仍核对拟暴露边能否物化，实际 Stage/片段编码再次核对。内存能描述某类型不表示当前协议、Parquet、PG或算子已支持它。

日历窗口偏移值由 `common/calendar_offset.hpp` 的 `CalendarOffset` 描述，原生查询使用；现有线协议名称及编码不变。整数序列的含端点基数准入由 `common/integer_series.hpp` 接收已绑定字面量参数，保留 NULL、零步长和有符号行索引边界。

NativeQuery 和 Catalog 值是接入/交接描述，不作为另一套 DuckDB LP。表达式与聚合的定型交给固定 DuckDB Binder；common/protocol 不复制精度、scale 或提升公式。PG adapter 导出已绑定声明和显式 CAST，不链接 DuckDB；测试辅助推导不成为生产类型权威。

表达式绑定优先借用当前事务上下文；没有借用上下文时，备用元数据数据库与连接仅在本次绑定作用域内持有，嵌套绑定复用该上下文。数据库须在线程仍运行时析构，不能依赖线程退出时它与 DuckDB 分配器内部 TLS 的跨库析构顺序。此生命周期约束不改变表达式定型或查询调度策略。

查询和任务解码负责结构、版本、类型参数、字段引用及声明一致性；固定 DuckDB Binder 检查具体函数与参数的计算签名，片段重建再次核对固定输入及输出类型。非法声明必须在候选发布前拒绝，不通过隐式结果 CAST 掩盖不匹配。元数据分析上下文不得读取业务行或自动加载外部扩展；绑定上下文不跨其所有者生命周期保存。

显式兼容合同继续保留：整数 SUM 的公开 DECIMAL(38,0) 检查型 CAST、SIGN/整数 FLOOR/CEIL/TRUNC 的已登记公开结果域、文本长度/日期提取的 INTEGER 结果及私有守卫的 NULL/身份合同。它们是已登记的边界适配，不是另一套通用类型提升。原生整数 SUM 仍使用 HUGEINT，仅在最终受检公开边界转换。不含本层排序、DISTINCT 或分层求值的直接公开有符号整数 SUM（普通及窗口）在 Describe 和执行共用的原生查询绑定入口建立该边界；内部表达式继续按原生类型求值。与 DISTINCT 混合产生的共享 CTE/单行聚合分支同样留在闭合区域，详见[聚合收尾](planning/operators.md#global-aggregate-finalize)。

物理列仅描述固定DuckDB实现，不成为公共wire编码。原生源码完整枚举、向量形式与扩展入口见[源码梳理](../work-items/duckdb-type-compute-source-review.md)。

## 3. 映射、值与计算边界

### 从来源到客户端

1. Catalog固定Schema、字段身份和来源引用；Reader检查实际文件Schema，不以第一个文件的类型掩盖后续不一致。原生来源类型与PG可见类型分别表达。
2. PG绑定到准确的OID/typmod；外表声明与来源映射不符时拒绝，重新准备不能绕过检查。分析期Describe与执行期Portal必须给出一致结果类型，不通过Describe提交计算任务。
3. 对没有直接PG等价物的5种整数，在原生Input之后生成显式无损拓宽Project；infer与实际构图共用映射。来源Schema不变，字段身份和NULL保持，后续PG业务表达式使用拓宽后的计算域。原生计算结果为 TINYINT（如 SIGN）时同样保留显式 SMALLINT CAST；不能只修改 PG 结果 OID 而省略实际计划转换。
4. 公共表达式固定类型、CAST和结果Schema，master保持这些合同并决定分布；Worker核对原生绑定/输入/输出Schema。不能让Worker按同名SQL函数重新猜测语义。
5. Task输出、Shuffle和最终Parquet必须无损保存所声明类型。ResultStream使用有类型Schema及规范结果单元格，PG构造原生Datum，再按客户端文本/二进制格式输出。传输文本不是业务类型降为VARCHAR的许可。

UBIGINT最大值18446744073709551615超出BIGINT，必须完整进入Decimal(20,0)，不能经DOUBLE中转。PG外表只接受numeric(20,0)。该映射保证来源值精确，不保证后续PG表达式具有原始窄/无符号域的溢出行为；表达式、SUM/AVG 和混型提升仍按 PG 映射、原生 Binder 与实际片段分别准入，不能由来源类型推导原始整数域的计算行为。详细范围见[整数记录](../work-items/integer-types.md)。

### NULL、空与二进制

NULL、空文本、空BLOB、有Schema的零行关系是不同状态；未来空集合、NULL集合及包含NULL的集合也必须分别定义。普通比较使用三值逻辑；NULL安全比较、分组等价与Join匹配规则分别表达。COUNT空输入为0，其他聚合按其合同返回NULL等结果，不能统一用默认零值替代。

BLOB原生计算保留任意字节、NUL和高位字节；PG先解析bytea Datum，计划常量使用逐字节有检查转义。结果以`\x`加十六进制传输，空BLOB与NULL分开；不依赖bytea_output或UTF-8解释。常量/参数和结果有不同大小限制，见[BLOB边界](../work-items/blob-type.md)。异常、溢出、取消或超限不能伪装成NULL、空批次或EOF。

直接 NULL 常量的 CAST 按固定 DuckDB 的 NULL 传播处理，不因目标精度缩小而建立额外错误验收物化；普通 nullable 列及可能失败的子表达式仍须验收。证据与执行测试见 [Q2 NULL 转换记录](../work-items/q2-null-cast-acceptance-20261028.md)。

### 时间、精度与方言

TIMESTAMP与TIMESTAMPTZ使用不同逻辑合同：前者无时区，后者保存UTC时间点，不保留输入偏移量或命名时区。PG的2000纪元与DuckDB的1970纪元不能直接混用整数；适配器按历法字段和微秒规范化。BC标记的位置显式转换；TIMESTAMPTZ有限结果明确带+00，PG再按会话TimeZone/DateStyle显示。TIME保留24:00:00，与00:00:00不同。

时间来源映射固定微秒，PG外表接受缺省精度或6；低精度声明拒绝，不静默舍入来源。两引擎有限时间范围不完全一致，越界在对应解析/CAST/结果输入边界明确失败，不截断、饱和或变成NULL。PG已折叠的常量与运行时列不是天然等价，不能据常量成功宣称时间函数族或运行时精度归约已支持。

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
| Parquet 与结果读取 | 文件 Schema 与公共类型匹配，按规范单元格编码，区分 NULL/空/EOF | 显示为文本不表示业务类型变为 VARCHAR；文件可读不证明完整 SQL 操作集可用 |
| 客户端返回 | PG Datum 输入、文本/二进制编码及当前准入范围检查 | 客户端转换失败仍是消费错误，不能跳过该行或据此重新执行 |

类型不兼容在拥有信息的最早边界明确拒绝；跨任务聚合状态、Hash 键及版本要求仍由各自合同检查。DuckDB 原生错误与 cspark 显式兼容守卫分开，错误不能伪装成 NULL、零行或 EOF。批次句柄只在提供者声明的借用范围内有效，不能跨 RPC 或异步回调保存其指针。

当前类型能力仍分散在公共校验、PG 映射、原生绑定及格式/结果适配中；尚无统一的逐类型/逐操作能力注册表。后续若收敛注册，须先明确谁维护来源、比较/Hash、状态编码与客户端能力，不改变既有语义或用一个“支持类型”布尔值替代整个链路。具体源码入口见[查询执行源码导航](../reference/modules.md#查询执行源码导航)。

公共结果描述可以比内部计算证明保守：例如 PG 表达式结果 nullable=true，而 COUNT 在内部已证明非空。`ResultContract` 保留这种公开视图，终端编码仅允许 nullable=false→true，内部 ValueId/类型/比较域/非空证明及中间输入输出不变；禁止无证明的反向收窄。该适配不引入新 kind，也不通过放松 Gateway 描述相等性解决差异。实现与验收见[公共结果边界](planning/compilation.md#公共结果边界可空性与名称对齐)。

<a id="4-为什么剩余类型暂不实现"></a>
## 4. 类型扩展的表示约束

类型扩展必须证明来源、Shuffle、持久输出与客户端之间的无损表示；仅验证 DuckDB 内存 SELECT 不足以覆盖文件往返。下表保留既有[原生类型分析](../work-items/duckdb-type-compute-source-review.md)提出的表示风险与设计前提，属于待闭合问题，不将历史探针观测推广为当前版本所有路径的运行结论。

| 类型 | 表示风险或设计缺口 | 接入前须明确 |
|---|---|---|
| HUGEINT / UHUGEINT | 默认 Parquet 往返变 DOUBLE；公共 Decimal 上限38位。HUGEINT/UHUGEINT 已有内部精确值信封及等值分组证明 | 公共表示、完整运算/排序键能力与 PG 结果/参数映射仍须单独补齐；内部信封见[物理计划](planning/operators.md#内部宽整数与已展开-groupingsets)，不能借 DOUBLE 或截到 Decimal38 |
| BIGNUM / VARINT | Parquet变VARCHAR，公共类型没有变长大整数及其范围/资源合同 | 独立类型身份、精确编码、PG表示和算术/比较能力；不能仅保留十进制显示串 |
| BIT | Parquet变VARCHAR，位串身份及长度合同丢失 | 无损存储元信息、PG varbit/长度映射和比较/Hash规则 |
| INTERVAL | 1微秒经当前Parquet写读变成零 | 无损月/日/微秒三分量表示及PG映射；确认比较/Hash归一化和时间算术，不用固定秒数替代月份 |
| TIME_TZ / TIMETZ | Parquet写读丢偏移量，12:00+05:30成为12:00+00 | 同时保存本地时间和偏移量，并证明比较、排序、Hash及PG二进制等价 |
| TIME_NS | Parquet变VARCHAR，PG TIME只有微秒 | 纳秒存储身份、无损PG表示及精度运算合同 |
| TIMESTAMP_NS | Parquet可保留9位，但PG timestamp只有6位 | 单独决定PG公开表示/协议、绑定和精度运算；不能截断成微秒后宣称接通 |
| TIMESTAMP_SEC / TIMESTAMP_MS | Parquet读取提升为已有TIMESTAMP；值可读，独立秒/毫秒类型身份不能保持 | 若确需独立kind，保存/恢复精度身份；仅值读取继续用现有微秒类型，不重复造假身份 |
| LIST / ARRAY / STRUCT / MAP | DataType不能描述递归元素/字段、固定长度和嵌套NULL | 递归Schema、字段/元素身份与边界、全部持久编码、PG数组/复合或其他明确表示及逐操作能力 |
| UNION / VARIANT | 除递归结构外还缺变体标签、缺失/NULL和值访问合同 | 标签/Schema演进、编码及比较/Hash能力门禁；不能因为物理上类似STRUCT就等同处理 |
| ENUM | 字典、类型身份、顺序和元信息版本未定义 | 稳定字典与类型权威、演进/恢复及PG映射；不传裸物理码或退成文本 |
| CHAR | 固定DuckDB兼容/内部枚举不等于独立PG bpchar语义 | 有实际定长补空格需求时单独定义；当前继续只声明VARCHAR能力 |

SQLNULL/UNKNOWN/ANY/USER/TEMPLATE/STRING_LITERAL/INTEGER_LITERAL/TABLE/LAMBDA/POINTER/VALIDITY/AGGREGATE_STATE属于绑定、内部或执行专用用途，不列作待开放业务列。SQL NULL由具体类型和nullable承载；JSON等扩展别名也不能仅凭底层VARCHAR就宣称语义/函数族已接通。

## 5. 将来扩展时的准入与依赖

新类型可以只开放部分操作，但必须分别声明来源/落盘、参数/结果、CAST、比较、Hash/分组/Join、排序、聚合和各格式读写能力；未支持项在适当准入边界拒绝。当前能力仍由各构造器/白名单/switch检查，尚无统一能力注册表，不能把本节写成已实现注册系统。

兼容路径按依赖推进：先确定无损表示及PG边界，再定公共参数/子结构和稳定编码，随后接原生绑定与操作，最后验证分布/持久重放。INTERVAL可作为未来无损存储切片的候选；纳秒、大整数、嵌套/枚举各需独立合同。此处只记录前提，不排期、不继续实现，也不预选新的文件格式或建立旁路执行链路。

新增公共 kind 只能追加稳定 ID，并在相应查询、Task 和结果协议中声明能力要求；具体版本由协议参考维护。解码、表达式、派发及持久输出均须核对类型身份、精度、Hash 和函数实现版本，接收端明确拒绝未知能力，不由本节承诺混版本运行。

## 函数扩展的前置契约（目标，尚未实现）

一般 SQL UDF 注册、原生 UDF 和 UDAF 尚未开放；已有受控 SQL 表达式内联的范围见[函数准入](../reference/sql-foundations.md#函数内联与尚未实现的扩展)。下面保留一般扩展的有效设计前提，不定义当前签名、不排定实现批次，也不授权新运行时或插件加载。当前拒绝范围由[能力矩阵](../development/capabilities.md)维护。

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
