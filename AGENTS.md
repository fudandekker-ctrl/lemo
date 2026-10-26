# Repository Guidelines

## Architecture Commitments — Read First

The authoritative architecture is `docs/design/README.md`, especially its C++ Spark target, plan evolution and architecture change policy. Treat the confirmed architecture as a constraint for implementation, not as an open runtime-selection question on every task.

- cspark continuously migrates the corresponding Spark SQL planning/optimization, distributed planning, RDD/Stage/Task/Shuffle, scheduling/recovery and AQE capabilities into C++. Existing C++ master/worker code is the evolving implementation, not a placeholder to replace with JVM Spark.
- PG owns protocol/session, parsing, binding, permissions and frontend compilation; the adapter converts PG descriptions into owned C++ relational semantics. C++ master owns distributed physical planning and AQE; DuckDB owns task-local optimization and execution. PG plan choices must not freeze distributed implementation choices.
- Do not silently introduce JVM Spark/Catalyst, replace the C++ runtime with Spark Driver/Executor, add a JNI production path, regenerate business SQL as the normal execution contract, or create a parallel scheduler/optimizer. JVM tools in explicit interoperability tests do not change the production architecture.
- Missing operators, CTE/subquery conversion or limited AQE coverage are implementation gaps, not evidence by themselves that the architecture must be replaced. Trace the current call chain and relevant pinned Spark/DuckDB source before proposing a structural change.
- Report concrete correctness, feasibility or boundary conflicts candidly. A proposal to change an established architecture must identify the violated contract, source/reproduction evidence, impact and smallest compatible alternative; discuss it with the user before implementing that change. This is not a ban on finding problems. Ordinary operators/types/functions and compatible converter helpers proceed within the authorized slice without renewed architecture approval.
- Keep target design, current implementation and validation separate. Maintain a capability-to-source-to-test correspondence; similar class names or a passing small fixture do not prove a full Spark capability migration. Do not add speculative base classes or duplicate plan systems merely to resemble Spark's class hierarchy.

## Execution Discipline

Batch independent read-only checks. Make the smallest complete change within the assigned slice. During iteration run focused affected tests; finish code, documentation and environment checks before one final scope-appropriate regression. Reuse unchanged validated artifacts, do not repeat quick checks covered by acceptance, and separate bootstrap/environment failures from actual test failures. A documentation-only change does not require another engine regression.

## Project Structure & Module Organization

`cspark` is a C++17 execution prototype embedding DuckDB. Public interfaces live in `include/cspark/<module>/`, implementations in `src/<module>/`, and C++ tests in `tests/<module>/`. Existing roles are frontend, master, worker, catalog and transaction; shared modules are common, protocol, plan, transport, storage, executor and table. `src/master/{cluster,planning,scheduling,query,recovery}/` owns computation control. Worker owns registration, task service and a `WorkerNode` execution core with one shared DuckDB instance and per-task connections. Transport hosts generic RPC/files without depending on Worker execution. CLI composes roles and injects fixed-source resolvers; the PG compiler callback is compatibility-only; master and worker do not depend on frontend. Source ownership and current exceptions are recorded in `docs/modules.md`; the authoritative architecture remains `docs/design/README.md`. Protocol documentation lives in `docs/`, dependency installation in `scripts/`; `.deps/`, `build/` and `runs/` contain ignored generated files.

## Build, Test, and Development Commands

Run these commands from the repository root:

```sh
python3 scripts/bootstrap_duckdb.py --cpp
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
CSPARK_PRIVATE_PG_DEBUG=1 ./build/cspark self-test runs/demo
```

Bootstrap installs checksum-pinned DuckDB v1.4.3 for macOS or Linux amd64/arm64; the historical Ubuntu 24.04 ARM64 VM baseline is verified, while the new M02 native-plan path is currently verified only on macOS ARM64. New Linux native-plan/resident frontend execution and physical multi-host runtime remain unverified. The resident frontend requires checksum-pinned PostgreSQL 17.4 plus the replayable Portal core patch, provisioned in `.deps/pg-portal`; business queries bypass PG Executor and must not use CustomScan. Keep the vanilla `.deps/pg` installation for historical fixtures. Python is used for provisioning and explicit historical fixtures, not normal query execution. `src/frontend/pg/` is PG C integration, with an exception-safe C ABI to C++ and no DuckDB dependency. Normal C++ compilation uses `CSPARK_FRONTEND_DSN` through libpq; private PG requires `CSPARK_PRIVATE_PG_DEBUG=1`. The parser-only frontend is removed; normal PG emits BoundPlan v4 operator graphs supporting multi-source inner equi Joins, right-broadcast predicate-free/non-equi inner Nested Loop (LocalPlan v4), LEFT/RIGHT/FULL and PG-generated anti joins (LocalPlan v5), INTERSECT/EXCEPT with DISTINCT/ALL semantics on gathered complete inputs (LocalPlan v6), unordered whole-partition SUM/COUNT/MIN/MAX windows (LocalPlan v7) and AVG plus numeric ABS (LocalPlan v8), RANK windows with explicit peer ordering (LocalPlan v9), cumulative ROWS/RANGE and window STDDEV_SAMP (v10), DENSE_RANK/ROW_NUMBER and multiple ranking outputs (v11), multiple equality conditions, grouped/global SUM/COUNT/MIN/MAX, complete-group STDDEV_SAMP and single-expression COUNT DISTINCT (LocalPlan v3), HAVING, global Sort and Limit/Offset; DECIMAL sources retain precision/scale; DOUBLE, numeric arithmetic/CAST, CASE/COALESCE and AVG are supported by the shared converter. DATE +/- INTEGER days returns DATE (v5); AVG and division return DOUBLE; DECIMAL AVG uses complete-group native Average (LocalPlan v4), while other numeric AVG retains the existing SUM/COUNT expansion. Whitelisted scalar expressions support fixed-list IN/NOT IN, NOT, text SUBSTRING/CONCAT and LIKE/NOT LIKE with ESCAPE; dynamic arrays and generic any-to-text conversion still reject. Converter fixes result OID/typmod before cached Describe; Portal uses the same public Schema. Ordinary FROM subqueries and safely inlined nonrecursive CTEs are supported within existing operators (nonvolatile SELECT, single reference by default or explicit NOT MATERIALIZED). Materialized CTEs, correlated/expression subqueries, offset/GROUPS/EXCLUDE frames and other ranking functions, source-less Result and general functions/non-numeric casts still reject; differences are tracked in docs/type-semantics-differences.md. New operators follow docs/development/operator-extension.md; global Sort/Limit currently gather to one Task. Resident PG supports restricted full-column, exact-type autocommit INSERT SELECT into registered internal Parquet tables; VALUES, RETURNING, UPDATE/DELETE, explicit or multi-statement write transactions remain rejected. Preserve older PG installations when the Portal patch changes and provision a fresh dependency directory. Install SQLite development headers/library for the Catalog target. CMake builds the library, executable, and tests. CTest runs executor, multiprocess aggregation, and network join checks; the demonstration retains generated Parquet files. See `README.md` for custom inputs and platform limitations.

## Coding Style & Naming Conventions

Start with `docs/design/README.md`, the single authoritative architecture document. It defines service roles, internal module responsibilities, core abstractions, state ownership, cross-role contracts, and mature design references. It does not prescribe source changes or implementation order; implementers analyze the current code within their assigned scope. `docs/work-items/README.md` indexes historical deliveries and verification; completed cards do not authorize or define new work. Follow the user-assigned slice and relevant current protocol documents, respect file ownership, and distinguish target design, implementation, and verification. Update the standard design rather than introducing parallel architecture drafts.

Use four-space indentation and C++17. Use `snake_case` for functions and variables, `PascalCase` for classes, and trailing underscores for private members. Wrap DuckDB handles with RAII. Compiler warnings include `-Wall -Wextra -Wpedantic`; no standalone formatter or linter is configured. Keep changes focused on one behavior.

## Testing Guidelines

CTest is the test runner; no coverage percentage is required. Follow `docs/testing.md` for impact-based selection, tier/area labels, split network scenarios, and integration acceptance. A code commit alone does not require a repository-wide run; slice delivery runs the complete affected scope, while main integration follows the evidence-reuse/full-regression criteria in `docs/testing.md`. A merge with identical validated runtime sources and only verified test/documentation differences may reuse branch evidence and run affected interfaces/new test entries; runtime conflicts, new feature combinations or uncertain impact require the full suite once. Shared protocol/type or global build changes with uncertain impact also require full regression. Never omit an affected system test just because it is slow. Use `-R '^executor$'`, `-R '^task_protocol$'`, `-R '^scheduler_retry$'`, `-R '^pg_resident$'`, `-R '^pg_resident_catalog$'`, or `-R '^network_dag_recovery$'` / `-R '^network_resume_(recompute|budget)$'` for focused checks. `network_cluster` retains the remaining broad execution/failure suite; the full historical coverage includes all split network entries. Finish code, documentation, and environment checks before one final scope-appropriate regression. Preview test registration and labels first; a filtered green run is not a full-suite result. Do not repeat quick checks already covered by final acceptance. Separate bootstrap failures from test failures. Cover NULL handling, precision, task publication, attempt selection, malformed protocols, cancellation, and real worker failures. Keep fault injection inside test workers. Extend existing tests instead of duplicating implementation details.

Run `python3 scripts/check_module_boundaries.py` when changing module ownership or includes. CMake also rejects forbidden transitive role dependencies. Shared plan/protocol code must not include role implementations; master may use the Worker client, never the Worker service. Cross-role convenience APIs belong to `cli`, not to frontend, Catalog or transaction libraries.

## Commit & Pull Request Guidelines

Use imperative commit subjects such as `Add file shuffle aggregation`; the initial Git baseline has no older commit convention to preserve. Keep commits focused on complete changes. Pull requests should explain behavior, validation, relevant issues, and limitations. Distinguish loopback network verification from physical multi-host testing; neither proves Spark compatibility.

## Security & Configuration

Do not commit credentials or generated query data. Keep DuckDB version and checksum changes explicit. Quote SQL paths with `sql_string()` and invoke worker processes without a shell.

当前窗口增量：LocalPlan v10 已支持无偏移 UNBOUNDED PRECEDING→CURRENT ROW 的 ROWS/RANGE 累计聚合与窗口 STDDEV_SAMP；完整分区聚合可带排序。类型/NULL/字段身份不变，仍 Gather 后原生执行。v19已追加固定BIGINT/外部整数参数的ROWS显式移动帧，见标准设计与能力矩阵；RANGE值偏移、纯排名偏移、GROUPS/EXCLUDE及共享计算仍未开放。

当前排名增量：LocalPlan v11 已接 DENSE_RANK/ROW_NUMBER 与同 spec 多排名结果；v18 已接同 spec 排名与聚合的单 native Window，含完整分区/无偏移累计 ROWS/RANGE。v19已有聚合ROWS移动帧；其他排名、RANGE值偏移/纯排名偏移/GROUPS/EXCLUDE及窗口FILTER/DISTINCT仍拒绝。分组集/有界子查询已有v12—v15，后续能力与验收见 docs/development/sql-capabilities.md 和标准设计；共享计算继续暂缓。

当前连续补齐增量（起点 fdc9b32）：LocalPlan v12 显式 GroupingSets/ROLLUP/CUBE/GROUPING，v13 非关联标量基数节点，v14 受限等值关联全局聚合/EXISTS转换及LeftSemiJoin，v15 非关联单列等号IN/NOT IN的LeftMarkJoin（三值逻辑）已接入。共享计算/物化CTE继续暂缓；一般关联Apply、跨消费子节点IN表达式及其他未覆盖子计划仍拒绝。比较DECIMAL共同宽度按固定DuckDB封顶38、保留scale与有检查CAST，真实值溢出仍报错。当前实现/最终验收以docs/development/README.md和本轮architecture-evolution记录为准，不把历史拒绝清单当作新能力门禁。

当前数学增量：LocalPlan v20 已接 FLOOR、CEIL/CEILING、TRUNC、SIGN、MOD及%，有DECIMAL固定scale、NULL/除零/最小整数保护与协议门禁。动态DECIMAL TRUNC scale（含Param占位）、DOUBLE双参数TRUNC/DOUBLE MOD及其他数学函数仍拒绝；能力和验收以 docs/development/sql-capabilities.md 为准。

当前类型增量：LocalPlan v21 已贯通 SMALLINT（TypeKind追加7、PG OID21、Parquet16位、数值提升/检查缩窄、计划持久化与结果），真实Portal二进制参数/返回及算子组合已专项验证；Iceberg无对应16位类型，未静默扩成int。其他新类型及内部表事务写入等未验证能力仍以能力矩阵为准。

当前浮点增量：LocalPlan v22贯通REAL/FLOAT32（TypeKind8、PG OID700、Parquet/native/计划/结果）；Float到Double精确扩大，SUM/AVG沿DOUBLE，NaN不保证payload，Iceberg Float写入暂拒绝。验证与差异以标准设计、能力矩阵和最新切片记录为准。

当前布尔聚合增量：BOOL_AND/EVERY、BOOL_OR按固定Spark替换为既有Min/Max，BOOLEAN来源/结果和NULL语义保留；Partial/Merge、DISTINCT/FILTER/ROLLUP、混合移动窗口已专项验证，无新wire版本。窗口FILTER/DISTINCT仍拒绝。

当前统计增量：LocalPlan v23新增VAR_SAMP/VAR_POP/STDDEV_POP，接VARIANCE/STDDEV别名及四种统计单参数DISTINCT；结果nullable DOUBLE，仍完整组Hash/Gather或窗口原生执行，拒绝scalar统计Partial/Merge。NULL/单值/空组、FILTER/ROLLUP/Join/混合移动窗口与错误交付已专项验证；NaN/legacy等Spark差异见类型语义文档。窗口FILTER/DISTINCT及多参数统计仍拒绝。

当前排序增量：LocalPlan v24新增Partition LocalTopK，master对单消费者直接Sort→有限Limit先按limit+offset取候选，再Gather做原全局Sort/Limit；原Global作用域不变。阈值/加法溢出/无限LIMIT/已证明Single等回退；输出身份、NULL/重复/Offset、预编译与错误交付已专项验证。AQE行袋coalesce对候选片段暂拒绝；跨Project、一般分布排序及共享计算未因此开放。

当前日期增量：LocalPlan v25接DATE固定九字段EXTRACT（year/month/day/quarter/doy/dow/isodow/week/isoyear），结果INTEGER、严格NULL；ISO周、PG无0年与DOW编号保留，非有限日期报错且发布前验收，函数EXECUTE撤权/预编译专项通过。动态/Param字段、epoch、DATE_PART→TIMESTAMP、时间戳/interval仍拒绝，范围/差异与验证见标准设计和能力矩阵。

当前前端权限增量：PG Portal ABI 2在Query/PlannedStmt保留转换前函数OID，各层原始Query先捕获、每Portal启动重检EXECUTE，涵盖普通/已准备、嵌套、INSERT SELECT及DECLARE CURSOR。该元数据不进入C++计划，LocalPlan仍v25。当前独立依赖`.deps/pg-function-acl`，旧ABI1安装/部署保留，升级需新目录；console/bootstrap/module均按ABI2校验。函数/游标与前端13项范围验证见最新记录，不宣称审计插件或混合ABI兼容。

当前日期别名增量：pg_catalog.date_part(text,date)按九个固定字段映射到现有v25 DATE提取后返回DOUBLE/OID701；ABI2保留原函数EXECUTE权限。未开放TIMESTAMP、动态字段或一般SQL UDF内联。

当前比较增量：LocalPlan v26支持IS DISTINCT FROM / IS NOT DISTINCT FROM，BOOLEAN NOT NULL；沿原Scalar及DuckDB原生比较，原始等号函数权限保持。NULL安全Join同型直接列键已沿既有Hash/Broadcast，完整谓词及NULL匹配保持；安全计算/扩宽CAST键已有下文增量；可失败键移动及复合分布键仍待补。

当前布尔测试增量：IS [NOT] TRUE/FALSE/UNKNOWN已支持，均BOOLEAN NOT NULL；TRUE/FALSE沿v26 NULL安全比较，UNKNOWN沿原NULL检查，保持BOOLEAN输入与原始函数权限。

当前文本填充增量：LocalPlan v27支持文本LPAD/RPAD的2/3参数，Unicode码点计长、严格NULL、空填充与非正长度语义；非空填充按PG UTF8分配上界报错。BINARY填充、一般UDF及共享计算未开放。

当前NULLIF增量：LocalPlan v28固定内置两参数表达式，返回第一自有类型且nullable=true；Worker对已求值向量使用固定比较，独立结果有效位、原始等号权限及C排序规则保持。未开放通用With、UDF注册或共享计算。

当前行内极值增量：LocalPlan v29支持GREATEST/LEAST，忽略NULL、全NULL返回NULL，nullable为参数AND；公共类型显式转换，C排序规则和精确域错误保持。保留PG单参数形式，不是聚合MIN/MAX或UDF扩展。

当前分隔连接增量：LocalPlan v30支持文本CONCAT_WS，nullable仅由分隔符决定；NULL内容跳过、空串保留。新managed frontend bootstrap注册pg_catalog.concat_ws(text)精确重载（builtin_compatibility_revision=1），需新frontend目录，核心ABI2不变；数组和通用转文本未开放。

当前计算键增量：InnerJoin安全计算/扩宽CAST键可经现有私有Project接Hash/Broadcast，整个谓词必须通过已有可失败求值门禁；原字段身份/公开Schema保持。PG已有输入Project边界不撤回，可失败键/残余不提前；无新协议版本或共享计算。

当前结果标签增量：PG允许重复结果标签，GraphAdapter最终投影保持内部名称唯一，Portal从PG原目标列表按位置恢复标签；字段ID/类型不变、无新wire版本。仅BoundPlan不能恢复原SQL同名标签；来源Schema仍要求名称唯一。

当前多参数计数增量：LocalPlan v31为Count增加2—10000 typed参数向量，普通/去重完整组Hash/Gather执行，任意参数NULL排除；不新增公共STRUCT。fresh frontend兼容revision2新增多参数count签名并拒绝PG Executor，ABI2不变。FILTER在PG规划前降低typed CASE。窗口多参数、向量partial/merge及Expand去重仍未开放，详见标准设计/最新验收。

当前窗口多参数计数增量：LocalPlan v32已接Count参数向量到原WindowAggregate/WindowRows/WindowRange和混合排名，编码沿v31，窗口向量最低32；复用revision2签名/ABI2。窗口DISTINCT/FILTER按固定Spark仍拒绝，RANGE值偏移/GROUPS/EXCLUDE、向量partial/merge和共享计算未开放。

当前普通多参数COUNT分布增量：非DISTINCT向量在既有零/单键Aggregate中可降低为全参数NULL谓词CASE，沿Count partial→SUM merge/零归一化；可失败参数只物化整CASE。DISTINCT/complete-only混合、多键及GroupingSets保持完整组；窗口仍原Gather。无新wire版本，验证见最新记录。

当前多键分组增量：普通Aggregate的私有聚合规格已改为groups向量，partial/merge保留全部键与状态偏移，沿原首键Hash。支持既有标量可合并状态；DISTINCT/原生AVG/统计及GroupingSets不变，超验收投影宽度预算回退Complete。无新wire版本；最新原始case子集及范围验收见记录。

当前预去重增量：纯分组/整行DISTINCT的有键无状态Aggregate已接分区内按全部键去重，再沿原首键Hash及完整键merge；空输入零行，常量/NULL不制造额外行。无新wire版本，聚合DISTINCT、GroupingSets、任意子集Deduplicate及共享计算不随此开放，验收见最新记录。

当前统计增量：LocalPlan v33支持COVAR_SAMP/COVAR_POP两个DOUBLE参数、成对NULL排除、完整组普通/DISTINCT/FILTER及现有完整/累计/移动ROWS窗口。结果nullable DOUBLE，零对NULL、一对sample NULL/population0；协方差不接单标量partial/merge，窗口DISTINCT/FILTER仍拒绝。Portal ABI2及frontend兼容revision2不变，统计多字段状态合并、回归族和共享计算未开放；CORR见下文v34增量。

当前相关系数增量：LocalPlan v34支持CORR两个DOUBLE参数，成对NULL排除，nullable DOUBLE，普通/DISTINCT/FILTER/GroupingSets及既有窗口；单对与零方差按PG契约NULL，Worker只规范Correlation原生NaN结果列。同spec窗口先统一计算再投影，其他统计/排名不变。统计多字段partial/merge、回归族及共享计算未开放，差异和验证见标准设计/最新记录。

当前SQL整批验收：运行时3117538默认20秒原始78/99，Q88单独延长后累计79；前序回退0、mismatch0、非超时错误0。20条重复CTE首门禁仍受共享/物化CTE暂缓边界限制，99/99未完成。完整原始99对该最终制品只跑一次，收尾仅文档不重复引擎回归；当前实现/专项与后续未完成能力见docs/work-items/architecture-evolution.md#sql-capabilities-final及能力矩阵。

授权更新（2026-10-26，优先于前文历史暂缓描述）：用户已明确解除共享计算/物化CTE暂缓，授权按两步方案实现。第一步对齐固定Spark确定性多引用CTE安全内联，第二步查询内共享生产者/物化边界/引用字段映射及调度、AQE、恢复验证。不得把第一步内联冒称共享物化已完成。非递归、无副作用白名单仍保持，原始SQL/来源类型/比较标准不变；沿既有BoundPlan、Dataset/RDD、LocalPlan和输出权威演进。

当前共享根增量：BoundPlan v5在原LocalPlan图追加shared_roots，保留完整关系根与身份；Dataset/RDD将其降低为中立物化Stage，消费者不同布局读取同一生产者。Task/ExecutionPlan格式不变。PG现对显式MATERIALIZED、不可变且无副作用的非递归SELECT输出v5共享根；默认确定性多引用和NOT MATERIALIZED继续安全内联为v4。QueryScope/RTE_CTE/CteScan与参数/类型/权限已贯通并有PG停止后的保存DAG恢复证据；不开放volatile/一般STABLE/UDF或通用自动公共子计划复用，原始SQL空关系门禁及超时仍须继续补齐，不能声称99/99。

当前空关系增量：LocalPlan v35追加带Schema的Empty叶节点，允许经验证的零输入类型化Task；旧版本/legacy零输入仍拒绝。PG只将可证明恒假的无来源Result转换为空关系，不开放非空literal/VALUES；保留原始类型/权限准入与Describe。BoundPlan图在内嵌v35时可无来源，Gateway无来源时不请求空read_context，Submit仍校验principal。Dataset/RDD固定一个空关系分区，消费时沿原Stage端口物化；Worker原生LogicalEmptyResult，不借用任意来源表/文件。Q4/Q11/Q74已越过旧门禁，原始结果和默认/延长上限证据分别报告，不冒称99/99。
