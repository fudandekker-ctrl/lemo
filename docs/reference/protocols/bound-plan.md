# NativeQuery 与 SourceBinding 交接值

## 当前格式与交接

查询和来源分别使用 NativeQuery 与 SourceBinding。

| 值 | 内容 | 不包含 |
|---|---|---|
| NativeQuery | owned 查询作用域、关系/字段身份、表达式、参数及结果 Schema；由生产编译入口转换为 Catalyst LP，沿用 DuckDB 的原生计算语义绑定 | 历史算子图、旧线性 Scan/Project 树、Worker 运行状态 |
| SourceBinding | 来源名称、Schema、可选固定 SourceSnapshot | 可执行查询、物理文件清单、优化或调度决策 |
| StatementPlan | 一个 NativeQuery、单个可选目标 SourceBinding，以及相应写入模式的约束 | 嵌套写入、PG 本地执行授权、事务提交权威 |

实现入口为 [NativeQuery](../../../modules/query/plan/include/lemo/plan/native_query.hpp)、[来源绑定](../../../modules/query/plan/include/lemo/plan/source_binding.hpp)和 [Statement](../../../modules/query/plan/include/lemo/plan/statement.hpp)。权限和来源刷新由 [frontend–master](frontend-master.md)合同维护。

## 查询编码

NativeQuery 使用 `LEMO_NATIVE_QUERY "PAYLOAD"`。PAYLOAD 以 `LEMO_NATIVE_COMPOSITION` 开始。
未指定方言的旧查询下一行直接写 `relations N`，保留原有字节和连接语义。
指定方言时先写唯一的方言标记。Spark SQL 默认写入 `dialect spark_4_0_1_v1`。仅开启 `lemo.sql.rtrim.enabled` 时写入 `dialect spark_4_0_1_rtrim_v1`，关闭或重置恢复原编码。两个 Spark 版本都允许下一行显式设置 ANSI。PG 适配器写入
`dialect postgres_17_4_v1`。PG 的分析和执行共用入口映射，Portal 绑定须与缓存模板的方言相同。
仅 Spark 可紧跟一行 `spark_arithmetic_v1 0` 或 `spark_arithmetic_v1 1`，表示对除零策略的显式 ANSI 开关。未设置时省略，沿用方言默认值及原编码。其他值、重复字段、未知版本或跨方言使用均拒绝。分析请求和执行请求使用同一字段。已设置的请求需要支持该字段的读取端。
版本号表示查询要求和映射版本，不保证目标引擎所有语义已兼容。标记
不改变查询块布局。未知标记、重复标记或未识别版本一律拒绝。分析模板、可执行查询和写入源查询
共用该编码，缓存键包含完整查询描述。其他可选字段和数组仍显式写存在标记或长度。
旧读取端拒绝无法识别的标记。带方言的查询需配套更新 frontend、master 和 Worker。更新后重新生成缓存描述。
具体设置与执行交接见[查询语义环境](../planning-kernel.md#查询语义环境的固定与执行交接)。

PG 执行请求的计算表达式、聚合和窗口结果使用与[完整分析模板](frontend-master.md#共享原生类型分析)相同的 `infer` 编码。
无 typmod 的 NUMERIC 写为 `infer 1 none`，已声明 `NUMERIC(38,0)` 写为 `infer 1 38 0`。
一元减号直接携带一个操作数。PG 计算节点不再读取旧的三整数格式。
执行请求的所有输入和输出 Schema、字段引用、字面量及显式 CAST 目标仍需具体类型。
待推导表达式可以投影到具体 NUMERIC 字段，字段声明不触发隐式舍入。
LP 使用已绑定的计算类型，最终公开输出单独核对。Portal 重绑须保留计算声明及聚合、窗口槽位身份。

具体表达与功能准入以代码校验和[能力矩阵](../../development/capabilities.md)为准。

结果 Schema 唯一由 `native_blocks[native_root - 1].output_schema` 拥有；全局来源描述不另存副本。现有校验继续要求根身份、块内投影、Schema 和类型相符。编译与 Statement 读取同一根签名，不提供旧顶层结果 Schema 回退。

分析模板由 `native_analysis_only` 隔离，不能进入执行编码、Statement 或编译入口。
原生片段及分析请求/结果属于各自包装合同，不参与查询功能布局选择。

文本读写上限 4 MiB；RPC 与 PG C ABI 使用更窄的 512 KiB 预算。所有当前字段、
结果 Schema 和作用域必须通过校验；分析 magic 不能通过生产查询解码入口。

网络 `NativeQuery` 消息仅包含独立 native payload，不保留旧图/线性字段，也不能混入 SourceBinding。内部协议要求匹配构建的 frontend/master，不提供旧查询消息与新消息混用的滚动兼容保证。

<a id="ordered-projectset-layers"></a>
### 有序整数 target SRF 层

每个 block 的首 project_set 与 additional_generators 后始终编码
`additional_project_sets N`；N 为 0..31。后续每层依次写 phase、主 generator、
additional_generators 数量及各项。没有首层时 N 必须为零；总计不超过 32 个函数。
阶段非递减，marker 按层和层内顺序统一编号。参数引用只可取已完成的更早层，
不能引用同层、自身或未来槽。跨 Aggregate 的字段存活由实际 GROUP 输出认证。
所有层均参与作用域/前缀/递归/切片扫描及缓存签名比较。

PG C ABI block 追加 additional_project_sets count / additional_project_set pointer。
双方需匹配构建，不保旧描述。多层原生 TABLE 路径一律 analysis-only，不增加 PP
执行资格。机制与未运行边界见 [LP-BOUND-103](../planning-kernel.md#bound-projectset-layers-proposal)。

<a id="v31-combined-input-ordinality"></a>
### 多函数输入的统一 ordinality

每个 input 的 input_sample 及可选控制之后编码
`input_additional_generators N`，随后依次携 N 个既有 generator 描述，N 为 0..31。
该数组只允许 IntegerSeries
且主 generator.ordinality=true，无 source/query，合计 2..32 个函数；额外项
ordinality=false。此处主项的 ordinal 标记属于整个输入的公开统一序号。

schema 前 N+1 列逐项匹配函数 INTEGER/BIGINT 类型并允许 NULL padding，末列为
非 NULL BIGINT 的真实 ordinal 事实。LP 合并表达式仍保标准 FullOuter/Coalesce 的
保守 nullable 注释，不以改字段标记证明非 NULL。LATERAL 的全部参数只可取合法
当前左前缀，非 lateral 只可用固定纯控制；祖先、自身/未来/非法 RIGHT/FULL 依赖
和未准入参数拒绝。原单项 input、ProjectSet 描述及 marker 不变。

PG ABI input 追加 additional_generators count / additional_generator pointer，需
匹配的 frontend/master 构建。PG 保真实函数 RTE 与 funcordinality，不合成额外
SQL 表达式。缓存签名逐项比较类型/模式/参数结构与顺序；值重绑沿原规则。
标准 Generate/FullOuter/Coalesce 输出真实合并位置，过滤仍在编号外侧；原生 AST
新路限分析，含固定非 lateral 多项也拒绝未资格执行，不扩 PP。接线和证据边界见
[LP-BOUND-102](../planning-kernel.md#bound-rows-from-ordinality)。

<a id="v30-parallel-projectset"></a>
### 同层同阶段并行整数 target SRF

每个 block 的 project_set（含主 generator）之后、
with_ties 之前追加 `additional_generators N`，随后顺序携 N 个既有 generator
描述；N 为 0..31，没有 project_set 时必须为 0。原主项加额外项最多 32 个，全部共用同一 phase，不允许 target 项输出
ordinality。

既有 `__lemo_native_series_value` marker 的 integer/ABI slot 扩为 1..N+1，
逐槽匹配类型；多项输出保 NULL padding 的可空性。每项参数仍沿现有受限纯
INTEGER/BIGINT grammar、实际阶段和词法 scope 校验，只能引用更早完整层，不能引用同层生成槽。
PG C ABI ProjectSet 追加 additional_generators count / additional_generator pointer，
双方需匹配构建；缓存签名比较宽度、顺序、逐槽类型和参数结构，值重绑保原规则。

PG 保同层/同阶段及 sortgroupref 实例；嵌套与跨阶段整数 target SRF
见上文有序层，其它函数拒绝。非 ordinal 整数 ROWS FROM 复用此派生 ProjectSet，未追加字段，
原 RTE/权限与其它拒绝边界见 [LP-BOUND-101](../planning-kernel.md#bound-rows-from-series)。标准 LP 用 Generate 内部 ordinal + FullOuter Join/Coalesce
并行合并，并由 LateralJoin 关联所属阶段输入。native AST 新路仅供分析，
未资格执行继续拒绝，不新增 PP。机制和未运行边界见
[LP-BOUND-100](../planning-kernel.md#bound-parallel-projectset)。

<a id="v29-lateral-ordinality"></a>
### 函数 LATERAL WITH ORDINALITY

IntegerSeries、lateral=true、generator.ordinality=true 表示关联函数输入及其公开
序号。既有两列 schema/value/ordinality 描述不变，可组合采样、递归和 ProjectSet 行参数。

参数准入当前 Join 树合法左前缀或真实祖先域中的 INTEGER/BIGINT 列与既有受限纯标量语法；
自身/未来/RIGHT/FULL 非法依赖拒绝；祖先 OuterReference 沿 parent 深度及完整词法图认证，接线见 [LP-BOUND-107](../planning-kernel.md#bound-ordinal-ancestor)。PG 保原函数 RTE
和权限身份，不合成第二个 SQL 输出表达式。缓存签名保模式、参数身份和结构。
原生 TABLE 新路仅作分析，执行拒绝；标准 Generate/LateralJoin 未降低时继续拒绝。
源码接线、类型和上游/未运行边界见 [LP-BOUND-99](../planning-kernel.md#bound-lateral-ordinality)。

<a id="v28-row-projectset"></a>
### 单 ProjectSet 行参数

ProjectSet 的 start/end/step 可以包含行 Column 或合法 outer-reference。
根参数仍须匹配 INTEGER/BIGINT，内部复用既有纯条件/比较/无损 Cast
语法。范围与列身份校验沿当前 query、lexical owner 和实际 LP 阶段可见字段；
aggregate/window/subquery 及未准入算术不能进入参数；更早层 SRF 通过显式槽引用。
整数二元加减乘复用已有 expression，类型/作用域与未运行边界见
[LP-BOUND-104](../planning-kernel.md#bound-generator-integer-arithmetic)；复用普通标量和显式
转换的参数见 [LP-BOUND-105](../planning-kernel.md#bound-generator-scalar-arguments)，均不新增字段。

只有 ProjectSet 进入行模式，FROM IntegerSeries 参数仍固定；缓存签名沿已有
完整 generator 参数结构，不能把列来源/字段/捕获/phase 改变当参数值更新。
可组合既有 Sample、递归、lateral 和切片字段。
分析桥把行控制绑定到真实 TABLE input，不在独立空行作用域求常量；标准 LP
复用 Generate/provider。实际资格、下游拒绝与未运行边界见
[LP-BOUND-97](../planning-kernel.md#bound-projectset-row-arguments)，不扩 PP。

<a id="v27-bernoulli-sample"></a>
### 来源 BERNOULLI 采样

每个 input 的 input_loop 后编码 input_sample 0|1；有采样
时接 sample_method 1、percentage 表达式、sample_repeatable 0|1 与可选种子表达式。
1 仅为固定 BERNOULLI，所有其它方法拒绝。可组合既有递归/lateral/切片字段。

采样仅准入 Existing base source occurrence，禁止 query/VALUES/generator/工作表。
控制不能捕获行、子查询、聚合或窗口；描述校验保结构，实际原生常量绑定认证
DOUBLE [0,100] 百分比与 idx_t 种子、NULL/非法/非恒定控制拒绝。缺省 REPEATABLE
不能编码为 0：描述与 schema-only Binder 保缺省，实际标准 LP 构造才取得一次
原生随机种子。缓存签名保控制结构、是否有种子，允许参数值变更。

PG ABI input 增 sample 指针，sample 含 method/percentage/repeatable；需匹配的
frontend/master 构建。PG 依赖还需同一 portal patch 的新解析回调，不承诺旧已构建
依赖可使用新入口；所有后续准备仍走正式入口。本次源码接线与下游拒绝见
[LP-BOUND-96](../planning-kernel.md#bound-sample-admission)，不扩 PP，运行未验。

<a id="v26-recursive-cte"></a>
### 递归 UNION 与符号工作表

每个 input 的 `input_lateral` 之后编码 `input_loop ID`，
在 block 的 `with_ties` 之后追加 `recursive 0|1`。

input kind 3 为 RecursiveReference：source/query 为零、loop 指向 recursive
UnionAll/UnionDistinct owner block；这是符号绑定，普通 query 依赖仍要求前序 ID。
别名和 schema 保位置/身份，字段类型与 owner 声明一致且工作表字段为可空；实际
计算类型由原生锚点绑定，不能用该声明取代。校验锚点零引用、项恰一引用、作用域和
合法位置，拒绝跨 owner、逃逸、多引用、坏 schema 和图循环。递归根 ORDER/切片
及 SEARCH/CYCLE 等没有对应承接的形状仍拒绝。

PG ABI 对 block 追加 recursive、input 追加 loop；frontend/master 仍需匹配构建，
不承诺新旧二进制 ABI 混用。analysis-only 使用同一描述和固定 RecursiveCTENode
绑定，不执行循环；标准 LP 和下游拒绝边界见 [LP-BOUND-95](../planning-kernel.md#bound-recursive-cte)。

<a id="v25-expression-slice"></a>
### 一般 LIMIT/OFFSET 表达式

每个 block 的 `slice` 数值行之后、`windows` 之前
依次追加两个 `slice_expression 0|1`，分别是 limit 与 offset；为 1 时紧随既有
owned expression 编码。每一角色只能有
冻结数值或表达式一种权威；offset 的数值默认零，has_slice 必须成立。根表达式
类型为 BIGINT，不在 codec 求值。input_lateral 不因此授予 lateral 权限。

计数禁止当前行/直接外引用及 aggregate/window；集合根的计数子查询按固定 Binder
限制拒绝。SELECT scalar RHS 不得捕获其图外字段，
可保其内部词法相关作用域。普通计数表达式、原始 NULL 与异常由原生准入/准备
负责；动态 WITH TIES 明确拒绝。PG block ABI 追加同名两指针，frontend/master
按现有匹配构建合同一起升级，不承诺跨新旧二进制 ABI 混用。LP、NULL 初始化
与下游拒绝边界见 [LP-BOUND-94](../planning-kernel.md#bound-expression-slice)。

<a id="v24-lateral-inputs"></a>
### LATERAL 派生输入

每个 input 的 generator 描述后编码 `input_lateral 0|1`。

派生路径的标记只允许 Existing/nonmaterialized derived query，子块 parent 必须是当前 owner；
不把普通输入隐式变成 lateral，也不允许直接给 VALUES input 加该标记；整数序列关联序号输入见上文独立准入。
普通 PG `LATERAL (VALUES (...))` 解析为 lateral RTE_SUBQUERY 包含 VALUES，
复用本项派生 query；直接带标记的 RTE_VALUES 与该普通 SQL 形状不同。
派生 query 内的 VALUES 单元可以保原有 parent/depth 的显式 OuterReference；
它们仍由同一完整图前缀校验授权，不改变上述 input kind 合同，接线见
[LP-BOUND-31](../planning-kernel.md#bound-lateral-values)。

当前 owner 的外部引用只可捕获 Join 树给出的合法左侧前缀。自身、未来输入、
非 lateral 派生输入对当前 owner 的捕获，以及 RIGHT/FULL 的非法左侧依赖均拒绝。
前缀校验遍历完整 RHS 查询图，包括嵌套子查询、表达式和窗口元数据。
字段继续由 occurrence/field ID 与词法 parent/depth 标识，不新增名称解析或执行状态。

PG C ABI 的 input 同步增加 0/1 lateral 字段；查询缓存签名比较该字段。
PG 权限检查、RLS/security barrier 拒绝保持原合同。双方仍要求匹配构建，
本项没有执行协议滚动兼容、编译或运行验收。LP 接线及验证边界见
[标准 LateralJoin 适配](../planning-kernel.md#bound-lateral-inputs)。

## 来源元数据编码

SourceBinding 的文本 magic 为 `LEMO_SOURCE_BINDING 1`，顺序携带引用来源名、Schema 字段数、各字段 ID/名称/类型/precision/scale/NULL 性，以及快照存在标记 `0|1`。标记为 `1` 时紧跟 `table_id`、`catalog_revision`、`metadata_uri` 和 `snapshot_id`。名称、Schema 和快照使用来源描述校验；解码最多 10000 字段，文本预算 512 KiB，拒绝 NUL、截断和尾随内容。

网络使用独立 `SourceBinding` 消息。来源固定身份不等于物理文件绑定；master 按固定 Schema/快照解析实际输入，重试不追随 latest。读取来源或 INSERT 目标的元数据与编译查询分别交接。

## Statement 编码

SELECT 直接使用 NativeQuery 编码。带目标的语句使用 `LEMO_STATEMENT VERSION COMMAND "NATIVE_QUERY" "SOURCE_BINDING"`，整体不超过 512 KiB，随后按版本编码附加字段。

| 版本与命令 | 附加字段 |
|---|---|
| 2 INSERT | 无，用于追加 |
| 3 INSERT | 非空整数分区值列表 |
| 4 DELETE / 5 UPDATE | 等值谓词的字段 ID 和整数值 |
| 6 REWRITE / 7 REWRITE | 固定文件列表；v7 在文件数之前携带分区值 |
| 8 INSERT | 表示类型化覆盖范围的 NativeQuery |
| 9 IMPORT | 输入文件数（1–10,000），随后按出现顺序逐项保存带引号的路径 |
| 10 IMPORT | 同样的列表编码，限定一个输入文件。解码时由版本恢复 `preserve_import_file=true` |

目标须有有效固定快照。编解码均应用模式专用的目标、输入 Schema 和字段校验。导入只允许完整复制声明的输入，不能与覆盖、重写或行级修改组合。路径及提交约束见[作业文件导入](frontend-master.md#作业文件导入)。完整准入以 [Statement 编解码器](../../../modules/query/plan/src/statement.cpp)为准；其文本版本与 [SubmitWritePlan 请求版本](frontend-master.md#计划提交与固定来源)分别校验。

## 测试隔离

旧 BoundPlan、测试兼容库和历史 NativeQuery 布局均已删除。有价值的单表、Join、聚合、排序、来源身份及错误边界测试直接构造当前查询块或 PG 查询块 ABI，调用生产校验、编解码与 master 编译器；不存在测试专用旧查询执行路径。

### 零列关系输出

NativeQuery block 的 output Schema 以及引用它的派生 input Schema 可以为空，
以保留 PG 的零列 SELECT；目标数组在零输出时可为空指针。现有计数字段编码不变，
NativeAnalysisResult 也允许零个公开字段。来源/存储 Schema、VALUES 列定义和生成器
Schema 继续遵守各自非空校验；不全局放宽 validate_schema。类型准备的私有行标记
不会进入协议公开字段或 Catalyst LP，见[零列 Project 对账](../planning-kernel.md#bound-pg-lp-gaps)。

PG 标记 lateral 的单个非 ordinal 整数 generate_series 先规范化为一列派生 ProjectSet，
保持派生输入合同；参数可有实际行捕获。此适配不增字段，权限、
增层/别名、拒绝与未运行边界见 [LP-BOUND-98](../planning-kernel.md#bound-lateral-series)。

函数 WITH ORDINALITY 的当前左前缀入口另用 [关联序号输入](#v29-lateral-ordinality)。

保存 Statement v9 的命令为 `IMPORT`，依次保存完整复制 NativeQuery、固定目标 SourceBinding、输入出现数量与带引号路径。至多10000个出现，允许重复路径以保留重复数据；仍受512 KiB Statement 大小限制。该模式不与任何其他写入模式混用。其文本协议和 [SubmitWritePlan v9](frontend-master.md#作业文件导入)分别校验；旧解码器拒绝版本9。

保真单文件追加使用 Statement v10 `IMPORT`，保留v9的载荷顺序，但必须恰好一个输入出现；独立模式位由版本决定。该值经完整模式校验后才能提交，不能在普通INSERT或其他写入上附加保真语义。
