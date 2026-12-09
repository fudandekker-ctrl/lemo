# 原生流式整数生成器与 ProjectSet

本文保留 M2 整数生成器迁移的协议、实现和当时的验收，并记录后续分布式展开。当前 SQL 准入与分布范围见[能力矩阵](../development/capabilities.md)，M2 的整体切换见[迁移跟踪](native-planning-completion.md)。

## 合同与边界

本节的 Query22、Composition14、格式 16 和 Task24 对应该次 M2 实现。

保留旧单SRF范围：INTEGER/BIGINT generate_series的2/3个固定或外部参数，受限安全CASE/COALESCE等参数表达式；
FROM单生成器可WITH ORDINALITY，目标单SRF由显式seed阶段展开。
不扩大多目标SRF、ROWS FROM zip、行相关LATERAL、嵌套生成器、其他类型/任意table function。
PG保留原函数EXECUTE权限与缓存重绑定身份。

Query22/Composition14携带整数生成器输入及ProjectSet阶段：BeforeGroup、BeforeWindow、AfterWindow、AfterOrder。
分组键、窗口键与ORDER/DISTINCT ON是否引用生成列决定展开位置；不能统一把展开移到所有DISTINCT/排序之前。
DISTINCT ON无显式ORDER时先展开再选每组一行（AfterWindow）；显式ORDER且未引用SRF时先选seed再展开（AfterOrder）。
未指定tie顺序时不承诺某个生成值胜出。标量wrapper/CAST和同结构重复SRF投影可复用单个展开，多个不同SRF仍拒绝。
LIMIT/OFFSET消费展开后的行。空seed不初始化，NULL参数先使生成器为空，零步长在实际输入行消费时拒绝；
输出未使用也不能把有实际seed的生成器初始化错误优化消失。

公共builder使用固定DuckDB native streaming table-in-out，输入为显式seed投影的三BIGINT列。
不使用scalar generate_series LIST加UNNEST冒充流式，不复制旧v70生成状态或延迟guard。
真实图包含受严格验证的builtin身份时为format16/Task24并闭合完整Single域；优化消除后按剩余图选协议。
固定来源仍只由sourceproxy识别，生成器GET不伪装SourceData；范围来源及覆盖权威不变。

## 上游与本项目证据

已读固定DuckDB2.0.0 `src/function/table/range.cpp`：RangeFunctionBind、GenerateRangeParameters和RangeFunction；
输入参数NULL优先、零步长初始化检查、逐chunk生成与inclusive边界。
`test/sql/table_function/range_non_foldable.test`、`range_cardinality_extremes.test`说明非foldable输入与空/极大范围边界；
`test/fuzzer/sqlsmith/generate_series_overflow.test`的scalar LIST容量限制说明它不适合作为流式替代。
此前已核PG17.4 `src/test/regress/sql/tsrf.sql`及`planner.c::make_sort_input_target`：
未被DISTINCT/ORDER引用的SRF可推迟到选seed/排序后，被引用时应先展开。
本项目旧`modules/query/runtime/master/tests/project_set_demand_test.cpp`检查emptyseed、NULL、unusedCOUNT、seed错误先行、LIMIT0/1；
`test_pg_resident.py`原integer-series/grouping-series范围作为迁移清单，不照搬旧物化实现。

## 本批验证范围

新增`pg_native_generators`与`native_generator_network`聚焦入口，分别复用真实PG常驻流程及两个真实Worker。
选择source-free、双file重复/NULL固定seed、FROM ordinality、聚合/分组key、窗口key、普通DISTINCT、
DISTINCT ON两种展开阶段、CTE/set、LIMIT0/1/OFFSET、极大range前缀、NULL/empty/step0、
generic/custom缓存参数、Describe INTEGER/BIGINT与ordinality、原函数ACL撤销、失败后重用。
网络严格断言actualformat16/Task24/Single/单Task及旧Worker23派发前拒绝；优化消除不强求新cap。

## 当前构造与有界准入

固定DuckDB2.0.0 `src/planner/binder/tableref/bind_table_function.cpp`支持
TABLE_PARAMETER_FUNCTION与bind_operator：Binder先绑定完整seed SubqueryExpression，
私有工厂从input_plan接官方generate_series LogicalGet，再以Projection(bind_index)保持公共Binder列身份。
`modules/query/execution/src/physical_plan/plan_get.cpp`和`modules/query/execution/src/operator/projection/physical_tableinout_function.cpp`
保留三参数与projected_input透传列的官方执行路径；后者逐seed重复透传字段。
本项目`worker/local_plan.cpp`已有同GET+null binddata机制，本批复用官方projected_input保留seed。
私有TABLE函数仅注册于编译连接，bind_operator立即消除，最终payload只有官方GET/Projection；
不是lateral Join，不引入自有生成状态，原始SQL准入不开放内部函数，fragment核官方callback身份。
已搜索固定源码，除Binder分派/表函数copy/equality外未发现上游内置bind_operator实例或专属测试；
不声称迁入上游端到端工厂实现，本项目聚焦用例承担该窄Binder扩展验证。

支持域沿既有`integer_series_cardinality`总行数<=INT64_MAX。
公共builder仅为固定无源三参数借DuckDB Binder/TryEvaluateScalar取得常量后复用纯准入检查；
临时LocalPlanNode不进入计算图，执行仍是官方in-out。NULL优先、零步长按消费需求处理；
无法折叠不作为范围合法证明，表达式错误保留原生消费位置。
完整MIN..MAX的2^64行继续明确拒绝；1..INT64MAX配LIMIT1属于支持域，不能整LIST物化。

## 未采用构造与反例证据

`20261029T205113Z-8ee77d59`显示parsed lateral被去关联成Comparison INNER Join和去重Aggregate，
无ORDER输出顺序改变；`20261029T205752Z-c8d311aa`中1..INT64MAX、LIMIT1在64MiB/0B下OOM。
这些反例促成当前TABLE factory/official GET构造，不能作为当前路径仍保留lateral的描述。
固定range.cpp完整2^64行的idx_t越界反例保留为范围拒绝依据，不把完整范围变空当作成功。

## 已选验证证据与剩余范围

- `runs/test-runner/20261029T210123Z-8a0bd749/report.json`：native_fragment通过，覆盖四seed阶段、
  严格顺序/offset、支持域巨大range LIMIT1（64MiB内存、0B spill）及实际恢复。
- `runs/test-runner/20261029T210531Z-787eaa57/report.json`：pg_native_generators和native_analysis通过，
  前者含真实PG核心SQL、generic/custom参数、权限撤销和Describe；该轮网络专项未通过，不称整轮全通过。
- `runs/test-runner/20261029T210323Z-64120b88/report.json`：旧Subquery/raw/table网络、PG Subquery及模块检查
  所选交互通过；该轮其他新专项失败，不称整轮全通过。

- `runs/test-runner/20261029T210820Z-518d0b89/report.json`：native_generator_network通过（2.06秒），
  覆盖七个owned Query22变体、真实生成器表输出（目标字段ID107/509）、文件下载摘要/Schema、
  source-free与双file重复/NULL固定seed、零步长错误、空域及巨大range LIMIT1，旧Worker23派发前拒绝。

以上完成本批选定范围，不是全部旧能力矩阵、所有生成器类型、生产多机或容量验收。
整体M2旧矩阵审计、M5/M6/M7及main合并前最终门槛仍保留。
未迁移的SRF范围仍明确拒绝。

## 动态 seed 的元素位置切片

在已物化 seed 上用原生 HUGEINT 整数算术按元素位置拆为最多八个连续子区间，各子区间仍由 DuckDB v2.0.0 的同一个 generate_series 实现执行。原 seed 只构建一次，投影携带原输入字段、seed 身份和已消费位置；每 seed ordinality 加位置偏移，全局 ordinality 则按 seed/元素位置调用已有分布式编号。NULL、零步长、空方向与超出 BIGINT 编号域的参数交给原生 slice 0，其他切片为空。只准入原生规范参数/投影布局，不修改 seeded_generator 的完整输入和逐 seed 编号证明。

本次补充实际读取固定 DuckDB v2.0.0 的 `src/function/table/range.cpp::GenerateRangeParameters`、`modules/query/execution/src/operator/projection/physical_tableinout_function.cpp::Execute/GetOperatorState` 与 `src/planner/operator/logical_get.cpp::GetColumnBindings`：保留 inclusive 区间、原生参数错误和携带投影逐 seed 重置编号的语义。沿用已有 Spark RangeExec 元素位置拆分方向，不声称迁移 Spark 的运行时或恢复机制。验证见 `20261104T063045Z-34923e95` 的 pg_distributed_generators：16个场景通过，包含表达式 seed、逐 seed 投影、连续 ordinality、正/负方向、极值、空/NULL 与双 Worker。全局窗口/类型身份的后续修复不改变该序列制品路径；未证明的布局与前端参数形态仍保留原准入。
