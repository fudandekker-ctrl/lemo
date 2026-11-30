# NativeQuery 与 SourceBinding 交接值

## 当前格式与交接

查询和来源分别使用 NativeQuery 与 SourceBinding。

| 值 | 内容 | 不包含 |
|---|---|---|
| NativeQuery | owned 查询作用域、关系/字段身份、表达式、参数及结果 Schema；交固定 DuckDB Binder/Planner/Optimizer | 历史算子图、旧线性 Scan/Project 树、Worker 运行状态 |
| SourceBinding | 来源名称、Schema、可选固定 SourceSnapshot | 可执行查询、物理文件清单、优化或调度决策 |
| StatementPlan | 一个 NativeQuery 及单个可选 SourceBinding INSERT 目标 | 嵌套 INSERT、PG 本地执行授权 |

实现入口为 [NativeQuery](../../../modules/query/plan/include/lemo/plan/native_query.hpp)、[来源绑定](../../../modules/query/plan/include/lemo/plan/source_binding.hpp)和 [Statement](../../../modules/query/plan/include/lemo/plan/statement.hpp)。权限和来源刷新由 [frontend–master](frontend-master.md)合同维护。

## 查询编码

NativeQuery 使用 `LEMO_NATIVE_QUERY VERSION "PAYLOAD"`，准入版本为查询块结构的 native v9–v31。v1–v8 解码明确拒绝；查询块统一交原生 Binder。具体表达与功能准入以代码校验和[能力矩阵](../../development/capabilities.md)为准。

结果 Schema 唯一由 `native_blocks[native_root - 1].output_schema` 拥有；全局来源描述不另存副本。现有校验继续要求根身份、块内投影、Schema 和类型相符。编译与 Statement 读取同一根签名，不提供旧顶层结果 Schema 回退；现有文本/Protobuf 载荷和版本不变，因为编码原本只保存块内 Schema。

版本准入使用载荷的 `native_query_version` 和内层 composition 版本。原生片段及分析请求/结果分别校验其版本。分析模板由 `native_analysis_only` 隔离，不能进入执行编码、Statement 或编译入口。

文本读写上限 4 MiB；RPC 与 PG C ABI 使用更窄的 512 KiB 预算。native 版本、内层版本、结果 Schema 和作用域必须相互一致；分析模板不能作为执行查询。旧 `LEMO_BOUND_PLAN`、native v1 的历史包装以及分析 magic 均不能通过生产查询解码入口。

网络 `NativeQuery` 消息仅包含独立 native payload，不保留旧图/线性字段，也不能混入 SourceBinding。内部协议要求匹配构建的 frontend/master，不提供旧查询消息与新消息混用的滚动兼容保证。

<a id="v31-combined-input-ordinality"></a>
### v31：多函数输入的统一 ordinality

v31/composition 23 在每个 input 的既有 input_sample 及可选控制之后追加
`input_additional_generators N`，随后依次携 N 个既有 generator 描述，N 为 0..31。
至少一处 N>0 才选 v31；v9–v30 不写该字段，保原解释。该数组只允许 IntegerSeries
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
### v30：同层同阶段并行整数 target SRF

v30/composition 22 在每个 block 的既有 project_set（含主 generator）之后、
with_ties 之前追加 `additional_generators N`，随后顺序携 N 个既有 generator
描述；N 为 0..31，没有 project_set 时必须为 0。至少一个 block 的 N>0 才用
v30。原主项加额外项最多 32 个，全部共用同一 phase，不允许 target 项输出
ordinality。v9–v29 不写新字段，原解释保留；v30 可组合既有各项已准入功能。

既有 `__cspark_native_series_value` marker 的 integer/ABI slot 扩为 1..N+1，
逐槽匹配类型；多项输出保 NULL padding 的可空性。每项参数仍沿现有受限纯
INTEGER/BIGINT grammar、实际阶段和词法 scope 校验，不能引用另一生成槽。
PG C ABI ProjectSet 追加 additional_generators count / additional_generator pointer，
双方需匹配构建；缓存签名比较宽度、顺序、逐槽类型和参数结构，值重绑保原规则。

PG 保同层/同阶段及 sortgroupref 实例，混合阶段、嵌套 SRF
和其它函数拒绝。非 ordinal 整数 ROWS FROM 复用此派生 ProjectSet，未追加字段，
原 RTE/权限与其它拒绝边界见 [LP-BOUND-101](../planning-kernel.md#bound-rows-from-series)。标准 LP 用 Generate 内部 ordinal + FullOuter Join/Coalesce
并行合并，并由 LateralJoin 关联所属阶段输入。native AST 新路仅供分析，
未资格执行继续拒绝，不新增 PP。机制和未运行边界见
[LP-BOUND-100](../planning-kernel.md#bound-parallel-projectset)。

<a id="v29-lateral-ordinality"></a>
### v29：函数 LATERAL WITH ORDINALITY

v29/composition 21 复用 v28 字段顺序，无新增字段或 ABI 字段。至少一个 input
同时为 IntegerSeries、lateral=true、generator.ordinality=true 时才选 v29；
既有两列 schema/value/ordinality 描述不变。v9–v28 保原解释；v29 不能用来放宽
其它固定 FROM 或 ProjectSet 域。可组合已有采样、递归和 ProjectSet 行参数。

参数仅准入当前 Join 树合法左前缀的 INTEGER/BIGINT 列与已有受限纯条件语法；
自身/未来/RIGHT/FULL 非法依赖及祖先 OuterReference 拒绝。PG 保原函数 RTE
和权限身份，不合成第二个 SQL 输出表达式。缓存签名保模式、参数身份和结构。
原生 TABLE 新路仅作分析，执行拒绝；标准 Generate/LateralJoin 未降低时继续拒绝。
源码接线、类型和上游/未运行边界见 [LP-BOUND-99](../planning-kernel.md#bound-lateral-ordinality)。

<a id="v28-row-projectset"></a>
### v28：单 ProjectSet 行参数

v28/composition 20 复用 v27 字段顺序，无新增字段。ProjectSet 的 start/end/step
中有行 Column 或合法 outer-reference 时才选 v28；v9–v27 固定参数准入与旧字节
解释保留。根参数仍须匹配 INTEGER/BIGINT，内部复用既有纯条件/比较/无损 Cast
语法。范围与列身份校验沿当前 query、lexical owner 和实际 LP 阶段可见字段；
aggregate/window/subquery/嵌套 SRF 及未认证算术不能进入参数。

只有 ProjectSet 进入行模式，FROM IntegerSeries 参数仍固定；缓存签名沿已有
完整 generator 参数结构，不能把列来源/字段/捕获/phase 改变当参数值更新。
v28 可组合既有 v27 Sample、递归、lateral 和切片字段；不增加 ABI 字段。
分析桥把行控制绑定到真实 TABLE input，不在独立空行作用域求常量；标准 LP
复用 Generate/provider。实际资格、下游拒绝与未运行边界见
[LP-BOUND-97](../planning-kernel.md#bound-projectset-row-arguments)，不扩 PP。

<a id="v27-bernoulli-sample"></a>
### v27：来源 BERNOULLI 采样

v27/composition 19 在每个 input 的 input_loop 后追加 input_sample 0|1；有采样
时接 sample_method 1、percentage 表达式、sample_repeatable 0|1 与可选种子表达式。
1 仅为固定 BERNOULLI，所有其它方法拒绝。至少一处采样才使用 v27；v9–v26
不写新字段、原字节解释保留。v27 可组合既有递归/lateral/切片字段。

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
### v26：递归 UNION 与符号工作表

v26（composition 18）在每个 input 的 `input_lateral` 之后追加 `input_loop ID`，
在 block 的 `with_ties` 之后追加 `recursive 0|1`。仅存在 recursive UNION 时
使用 v26；旧 v9–v25 不写新字段，含义/字节解释保留。v26 可组合原 v25 等字段。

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
### v25：一般 LIMIT/OFFSET 表达式

v25（内层 composition 17）在每个 block 的 `slice` 数值行之后、`windows` 之前
依次追加两个 `slice_expression 0|1`，分别是 limit 与 offset；为 1 时紧随既有
owned expression 编码。至少一个 block 有表达式时才选 v25。每一角色只能有
冻结数值或表达式一种权威；offset 的数值默认零，has_slice 必须成立。根表达式
类型为 BIGINT，不在 codec 求值。v9–v24 不写字段且默认空，原字节解释保留。
v25 继续编码 v24 input_lateral（可全 false），不因此授予 lateral 权限。

计数禁止当前行/直接外引用及 aggregate/window；集合根的计数子查询按固定 Binder
限制拒绝。SELECT scalar RHS 不得捕获其图外字段，
可保其内部词法相关作用域。普通计数表达式、原始 NULL 与异常由原生准入/准备
负责；动态 WITH TIES 明确拒绝。PG block ABI 追加同名两指针，frontend/master
按现有匹配构建合同一起升级，不承诺跨新旧二进制 ABI 混用。LP、NULL 初始化
与下游拒绝边界见 [LP-BOUND-94](../planning-kernel.md#bound-expression-slice)。

<a id="v24-lateral-inputs"></a>
### v24：LATERAL 派生输入

v24（内层 composition 16）在每个 input 的现有 generator 描述后增加
`input_lateral 0|1`。至少一个 input 标记 lateral 才使用 v24；v9–v23 不写该字段，
解码保持默认 false。v24 可同时携带 v23 WITH TIES 等既有字段，不改变其意义。
标记只允许 Existing/nonmaterialized derived query，子块 parent 必须是当前 owner；
不把普通输入隐式变成 lateral，也不允许直接给 VALUES/整数序列 input 加该标记。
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

SourceBinding 的文本 magic 为 `CSPARK_SOURCE_BINDING 1`，顺序携带引用来源名、Schema 字段数、各字段 ID/名称/类型/precision/scale/NULL 性，以及可选 table_id、catalog_revision、metadata_uri、snapshot_id。名称、Schema 和快照使用来源描述校验；解码最多 10000 字段，文本预算 512 KiB，拒绝 NUL、截断和尾随内容。

网络使用独立 `SourceBinding` 消息。来源固定身份不等于物理文件绑定；master 按固定 Schema/快照解析实际输入，重试不追随 latest。来源与 INSERT 目标的元数据读者不制造查询树。

## Statement 编码

SELECT 直接使用 NativeQuery 编码。INSERT 使用 `CSPARK_STATEMENT 2 INSERT "NATIVE_QUERY" "SOURCE_BINDING"`，整体不超过 512 KiB。输入结果宽度/类型必须匹配目标 Schema，目标须有有效固定快照。旧 Statement v1 不再受支持。

## 测试隔离

旧 BoundPlan、测试兼容库和 NativeQuery v1–v8 均已删除。有价值的单表、Join、聚合、排序、来源身份及错误边界测试直接构造当前查询块或 PG 查询块 ABI，调用生产校验、编解码与 master 编译器；不存在测试专用旧查询执行路径。

### 零列关系输出

NativeQuery block 的 output Schema 以及引用它的派生 input Schema 可以为空，
以保留 PG 的零列 SELECT；目标数组在零输出时可为空指针。现有计数字段编码不变，
NativeAnalysisResult 也允许零个公开字段。来源/存储 Schema、VALUES 列定义和生成器
Schema 继续遵守各自非空校验；不全局放宽 validate_schema。类型准备的私有行标记
不会进入协议公开字段或 Catalyst LP，见[零列 Project 对账](../planning-kernel.md#bound-pg-lp-gaps)。

PG 标记 lateral 的单个非 ordinal 整数 generate_series 先规范化为一列派生 ProjectSet，
保持该 v24 输入合同；参数有实际行捕获时沿 v28。此适配不增字段或版本，权限、
增层/别名、拒绝与未运行边界见 [LP-BOUND-98](../planning-kernel.md#bound-lateral-series)。

函数 WITH ORDINALITY 的当前左前缀入口另用 [v29](#v29-lateral-ordinality)。
