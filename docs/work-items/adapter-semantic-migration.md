# adapter 全量关系职责迁移：盘点与实施记录

2026-10-28。基线为合并后的 main `f1fa8f4`。新 worktree 为
`/Users/dekker/.codex/worktrees/adapter-semantic-migration/cspark`，分支
`codex/adapter-semantic-migration`。本页记录源码盘点、方案及实施证据。**职责迁移已完成，旧改写路径已退出并删除；验证结果及七项基线夹具失败见文末最终记录**。

## 用户范围与完成条件

adapter 只负责 PG 到 owned 语义翻译。将剩余通用关系改写全部迁到 master，必要时完善 owned 表示；保留现有 SQL、NULL、重复行、权限及错误求值边界。分阶段实现，但只有全部旧改写路径退出并删除才完成。不得把增加几个子集、更改文件归属、前端调用 master 库或新增长期回退路径作为完成。

原 main 的 `.DS_Store`、其他 worktree 和依赖均未修改。本树已配置独立构建并进行下述开发验证，未提交、未推送。

## 基线调用链（迁移前）

`cspark_pg_convert_query` 在 PG 初始规划前执行 `prepare_derived_projections`、
`capture_sort_demands`、`prepare_query` 和 `convert_scope`。
`prepare_query` 递归处理词法子层，随后 `decorrelate_query` 将 SubLink 改成 PG 的
Join/聚合/窗口/CTE。原始函数 ACL 在这些变换前保存。

PG 初始 Plan 经 `graph_plan` / `owned_expr` 导出纯 C 描述，随后
`GraphAdapter::build` 仍会生成新的关系子图。前端最终调用 `validate_bound_plan`，
再执行 `limit_deferred_values`、`limit_scalar_projections` 并再次校验。

master `plan_bound_graph` 的顺序是
`lower_bound_subqueries` → `lower_zero_limit_inputs` → `optimize_bound_graph`。
必须降低不能由可选优化开关跳过。

## 旧路径退出清单

以下为迁移前按实际函数及生成行为建立的盘点；对应旧关系改写实现现均已删除，逐项源码退出审计已完成，最终运行验收另记。

| 路径 | 旧通用变换 | master 应拥有的结果 / adapter 保留的输入 |
|---|---|---|
| `decorrelate_scalar_existing`、`empty_aggregate_value`、`append_semantic_join`、`group_constant_result` | 普通/聚合标量的分组、回接、缺组值和外层分组补偿 | 原子查询及消费位置；master 构造候选、计数、存在标记、回接及默认值 |
| `decorrelate_comparison_exists`、`decorrelate_boolean_exists` | 比较/布尔 EXISTS 分解及关系组合 | EXISTS 与原谓词、词法外部绑定；master 选择等价关系 |
| `decorrelate_quantified`、`decorrelate_relation_quantified` | ANY/ALL 改写、聚合比较结果和 NULL/空集处理 | 量词、测试表达式、输出绑定、truth-only 消费合同 |
| `correlated_ordered_relation`、`correlated_distinct_relation`、`correlated_slice_relation`、`correlated_global_slice` | 每关联域的去重、编号、排序、截断、WITH TIES | 原 DISTINCT/ORDER/LIMIT/OFFSET；master 处理每域操作和边界检查 |
| `decorrelate_domain`、`domain_lower`、`domain_from`、`domain_slice` 及 CTE/set helpers | 参数域构造、递归传播、NULL-safe 回接、空全局聚合恢复 | 原作用域和共享生产者身份；master 构造域及关系 |
| `lift_nested_scalar`、`lift_aggregate_input`、`nested_aggregate_relation`、`nested_error_relation` | 将嵌套基数/切片错误转为状态，选择实际消费的首个错误 | 原消费顺序及已采用的求值边界；master 生成错误状态及守卫 |
| `move_grouped_local_having`、`stamp_aggregate_producer` | 移动 HAVING、构造聚合输入与行序号 | 原输入/分组/HAVING、PG 需求证明；master 决定关系改写 |
| `inline_safe_ctes`、`inline_control_projection`、`prepare_derived_projections` | CTE/派生投影内联 | 词法引用、共享/物化边界；PG 已做的原生规划可以翻译，不在 adapter 再实现通用内联 |
| `standalone_target_series` | 目标 SRF 转 FROM、构造聚合/去重 seed | ProjectSet 的已绑定生成器及输入；master 降低，保留生成前后的去重和分组顺序 |
| `graph_first_row` 与 `graph_plan` 的 Unique 分支 | DISTINCT ON 转 ROW_NUMBER/Filter/Project，普通去重转分组 | 原去重键、输入顺序、输出；master 降低首行选择 |
| C++ `build` 的 EXISTS/ScalarSubquery 分支 | LIMIT、COUNT/MIN、标量候选及延迟守卫 | 原子查询生产者和消费；master 统一降低 |
| C++ `attach_params` | 克隆生产者、Cross/Mark Join、候选/计数字段附加 | 有身份的生产者及消费绑定；master 接合关系 |
| C++ `aggregate` | AVG 分解、聚合状态复用、FILTER 转 CASE、结果投影和 HAVING 接合 | 类型化聚合调用及 FILTER；master 分解并保留短路/NULL保护 |
| C++ `limit_deferred_values`、`limit_scalar_projections` | VALUES 前缀裁剪、守卫投影与排序/截断交换 | 原有限消费者和共享边界；master 做有证明的需求降低 |

`normalize_numeric`、`reconcile_group_casts` 等不能按函数名整块删除：其中包括合法 PG coercion、类型变化后的重绑定和 Describe 签名维护，也混有分组保持逻辑。需要逐分支区分“PG 表示修复”与“关系变换”。`owned_expr` 中的聚合/窗口表达式适配同理。

允许留在 adapter 的职责：PG 类型/OID/slot/词法绑定解析、来源身份、原始 ACL/缓存依赖、合法 coercion 和 PG 专用表达式适配、SQL 明确要求的排序/截断/物化语义翻译。不能以“语义转换”名义保留上表的等价关系生成。

## 基线表示的具体缺口（迁移前）

源码为 `tests/legacy/include/cspark/plan/bound_plan.hpp`、`tests/legacy/plan/bound_graph.cpp`、
`tests/legacy/plan/bound_subquery.cpp`、`src/frontend/pg/plan_adapter.c::register_correlated_scalar` 和
`register_mark_subplan`。

- `BoundScalarSubquery` 只有 id/root/参数类型，没有量词、词法父层或消费需求描述。
- v6 校验只允许 RHS 的 Input/Project/Filter 及一个受限全局聚合，明确拒绝嵌套子查询；主图的消费只允许 Project/Filter。
- PG 导出相关标量时明确拒绝已有相关参数上下文；Mark 导出明确拒绝 parParam/args。删除前置去关联后，原已支持的嵌套/量词形状会在这里失败。
- 整个 `BoundOperatorGraph` 先通过 `validate_local_plan`。新增未降低关系不能伪装为已经可执行的节点。
- 原错误需求证明不只是 SQL 的 LIMIT 数字：`capture_sort_demands`、`sort_plan_demand`、`distinct_plan_demand`、`aggregate_transition_binding` 还记录 PG 初始规划的完整阻塞/流式边界。迁移必须保存已采用的证明，不能让 master 用结果等价代替错误等价。

## 表示补充方向与授权边界

建议将 BoundPlan 的编译期语义合同扩展为显式作用域和消费描述，区分“可由 master 降低的合法语义”与“可下发的合法 LocalPlan”。这是跨 frontend、plan、master 的校验及编码契约变化；不能仅放宽 v6 的 RHS 白名单。

最小方案仍以 PG PlannedStmt/Plan 为入口，不引入 SQL 重解析或 Query 主执行旁路；Query 只补充原绑定、类型及消费信息。沿现有 BoundPlan 拓展编译期描述，不引入新生产运行时：

1. 为生产者、词法作用域和消费点分配 owned 身份，引用明确指向作用域及类型化字段；消除 PG PARAM_EXEC 数字的跨域含义。
2. 表示 Scalar/Exists/Any/All、原测试表达式、聚合调用/FILTER、去重选首行、ProjectSet、共享根和每域切片。复用现有类型/表达式和关系存储，具体 wire 版本在实现时核对。
3. 将 PG 专属需求判定转换为有限的 owned 证明值，记录其消费/生产者身份；不跨进程携带 nodeToString、PG OID/指针或可再规划 SQL。
4. master 先做强制语义降低，完成域传播、候选/基数、空输入恢复、错误状态及有限需求保护，再做可选 RBO/CBO；关闭优化仍执行相同 SQL 合同。
5. 降低后严格禁止剩余编译期描述进入 Worker；Worker 继续既有局部算子，不增加逐行 Apply、PG Executor 或新的恢复权威。
6. 老格式按旧合同读取，新格式旧 reader 明确拒绝；校验预算、作用域去环、类型/nullable、消费身份及副本独立性。不能用“下游会修复”跳过出站合法性检查。

用户随后澄清并确认：adapter 做准确翻译，自有逻辑计划表达不足则补表示，master 处理不足则补规则。此前将一句“好的”当成同意具体 BoundPlan 方案的解释已撤回。上述具体编码/结构仍是候选，不作为预先指定的新模型；只按实际缺口做最小补充。当前有限需求迁移完全复用既有表示，没有增加 BoundPlan/LocalPlan 版本。

## 本次实际读取的上游

Spark 固定 **4.0.1**，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：
[DecorrelateInnerQuery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala)
的域/外部引用、字段去重、集合操作映射、每域 LIMIT/OFFSET 与全局聚合空值补偿相关段落；
[对应 Suite](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuerySuite.scala)
的测试框架和等值关联计划断言。只读取了工具展示的相关段落，未审计全部文件，未运行上游测试。

DuckDB 固定 **2.0.0**：
[flatten_dependent_join.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/planner/subquery/flatten_dependent_join.cpp)
的关联绑定/父级别名、域键 NULL-safe 条件、递归 dispatch、聚合 special NULL handling 和可失败表达式相关段落；
[scalar 测试](https://github.com/duckdb/duckdb/blob/v2.0.0/test/sql/subquery/scalar/test_scalar_subquery.test)
的零行/NULL、多行错误、嵌套和相关聚合场景。未运行测试，也未全面审计 CTE、窗口或错误恢复路径。

PG 固定 **17.4**，本地源码
`/Users/dekker/code/ai/cspark/.deps/pg/postgresql-17.4`：读取
`subselect.c::build_subplan` 的 parParam/args 位置绑定，
`nodeSubplan.c::ExecScanSubPlan` 的重扫、Scalar/EXISTS/ANY/ALL、空集/NULL/多行错误合同，
以及 `src/test/regress/sql/subselect.sql` 开头的相关和非相关测试片段。未运行 PG 上游回归。

拟采用域传播、稳定绑定、每域排序/切片及缺组恢复机制；保留项目自己的 PG 需求证明和按消费点错误合同，不直接采用上游提前抛错的物理执行。具体实现分支及失败处理还须按上表逐项补充对应源码和测试证据。

下载原始文件先遇到本机 TLS EOF/reset，未下载成功；随后用只读网页工具读取上述官方固定版本源码。该情况是取证环境问题，没有产品测试失败，不能声称本地已保存完整源码快照。

## 实施及验收安排

阶段一完成 owned 作用域/消费/高层关系表示、codec、校验和 PG 翻译；在 master 对应降低覆盖之前不切换已支持 SQL。
阶段二在 master 实现全部对应关系与错误边界，按同一退出清单迁移并删除旧生成路径。
阶段三核对 adapter 不再做通用关系改写，删除临时准入和旧 helper，冻结生产制品后运行一次最终范围验收。

迭代验证按真实改动选择 `bound_subquery`、`pg_adapter` 和相应现有 resident 专项。
最终至少覆盖作用域/codec、关闭优化、标量/量词/域/嵌套/聚合需求、VALUES/SRF、窗口有限消费、CTE/set、NULL/重复行、权限/参数/Describe 及两 Worker 的真实交接。
候选入口已从 CMake 源码查到，但尚未配置新树并逐项核对实际注册。
最终需根据真实实现补充 exact 名单和恢复/兼容证据；通用语义影响无法可靠限定时按仓库规则执行完整回归一次，不能沿用前片 9 项作为本轮完整范围。

退出检查不能只用关键词扫描：还需逐项核对前后语义图、原 SQL 对照、错误保护及物理图无未消解描述；不得删旧 SQL、改预期为拒绝或增加前端回退来达成绿色结果。


## 已实施：有限消费改写归 master（开发阶段）

`master/planning/semantic_demand.cpp` 统一拥有延迟错误 VALUES 前缀裁剪和标量守卫 Project/Sort/Limit 变换。
前端的 `limit_deferred_values`、`limit_scalar_projections`、私有 VALUES 集合及无用遍历函数已删除；
此前 `subquery_lowering.cpp` 里的重复投影改写也删除。主链顺序为子查询降低 → 消费需求降低 → LIMIT 0 输入删除 → 可选优化。
这两项不再依赖是否存在 v6 子查询，也不受可选优化开关控制。共享根、独占消费者、完整排序需求、LIMIT/OFFSET 前缀及有类型的原消费表达式沿原条件保持。

master 从既有 VALUES 表达式识别显式延迟守卫，不另存前端瞬态集合，不增加 wire 字段。
能力拒绝用 `PlanningCapabilityError` 与损坏计划分开，并在查询服务映射为原有 0A000。
这是迁出前端检查后必需的错误交接；若保留普通异常，原不支持形状会错误地变为 XX000。

### 固定上游对照及保留差异

实际读取 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的
[Optimizer.scala::LimitPushDown](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)
中条件化移动、保留上层 Limit 和 Offset 前缀相加，以及
[LimitPushdownSuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/LimitPushdownSuite.scala)
的 UNION、Join 条件及全局聚合行数对照。采用“按算子证明移动、保留最终消费者”的职责和约束；本阶段迁移项目原有规则，并没有声称迁移 Spark 的全部 LIMIT 策略。PG 兼容错误需求仍有更严格的共享/Filter/Sort 约束。

### 合并基线的 OFFSET 错误及修复

首次 resident 验证在两条既有 SQL 上发现跳过行的多行错误没有触发：

```sql
SELECT id, CASE WHEN id=0 THEN (SELECT id FROM business.items) ELSE 7 END
FROM business.items LIMIT 1 OFFSET 1;
VALUES ((SELECT id FROM business.items)), (7) LIMIT 1 OFFSET 1;
```

将准确的 `git archive f1fa8f4` 解包到本任务 runs 下，独立构建后运行原始同名入口，也复现同样失败。
因此不是本阶段迁移引入；但阻碍保持已有错误边界，必须修复后继续核验。

实际读取固定 DuckDB 2.0.0 的
[limit_pushdown.cpp](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/limit_pushdown.cpp)
完整文件及
[test/optimizer/limit_pushdown.test](https://github.com/duckdb/duckdb/blob/v2.0.0/test/optimizer/limit_pushdown.test)
完整测试：OFFSET 会穿过普通投影，只对 volatile 表达式保护被跳过行的求值次数；CAN_THROW 本身不构成该规则的围栏。
Worker 对 `__cspark_scalar_value`、`__cspark_deferred_error`、`__cspark_slice_bounds` 沿项目既有窗口守卫模式设置原生 VOLATILE 属性，限定为显式兼容检查，不给普通业务表达式增加物化或围栏，也没有更改 DuckDB 依赖源码/版本。
新增 Worker 测试验证三种守卫在跳过行上仍报错且 LIMIT 0 不求值；既有 CASE/NULL/typed/chunk 测试保留。
未运行上游测试；并未审计 DuckDB 全部投影/TopN 改写。

### 开发验证与实际限制

准备了本树独立 `build`，只读复用 main 的固定 DuckDB 2.0.0、补丁摘要匹配的 PG 17.4 和 Python 依赖。
源码归属检查通过（235 个源/头文件）。构建通过，C 编译仍有两处既有不兼容指针类型警告，未借机清理。

- `pg_adapter`：首次 1/1 通过；后续仅删除其无调用 helper，无相关行为变化。
- `bound_subquery`：最新新增需求测试 1/1 通过，0.43 秒。覆盖输入副本、codec 后降低、VALUES 前缀/排序/OFFSET/LIMIT 0、共享根、能力错误分类和关闭可选优化。
- `worker_local_plan`：新增三守卫 OFFSET/LIMIT 0 及原有全入口 1/1 通过，8.92 秒。
- `pg_scalar_consumers`、`pg_deferred_scalar`：修正 Worker 围栏与 master 能力错误映射后，均通过此前失败及后续 SQL 断言，随后在 `check_bound_recovery` 的磁盘 `.selected` 断言失败。完整 CTest 结果仍为失败，不能记作通过。
- `pg_values_subqueries`：实际 SQL 断言后同样在恢复 helper 的 `.selected` 断言失败。准确基线独立构建也复现同一位置，见 `baseline-values.log`。

恢复 helper 仍要求已退役的磁盘 selected 状态。没有恢复旧状态权威、删断言或将该完整入口改记通过；其与当前内存执行态的契约对齐尚待处理。

首次 `pg_values_subqueries` 因未构建 `typed_recovery_fixture` 提前失败；补建后才暴露上述真实夹具断言。
基线第一次 resident 运行缺少归档树的 runs 目录，补目录后复验。两项都是验证环境问题，原日志保留。

证据保存在 `runs/adapter-semantic-migration/evidence/`：开发构建/首次失败/基线对照/修复后日志及 `stage-manifest.json`。
独立基线源码、构建与制品分别在同目录上级的 `baseline-source/`、`baseline-build/`，未清理。
当前没有执行最终完整回归：生产迁移还未完成，不能提前消耗最终验收或宣布全量职责迁移成功。

## 全量整合进展（2026-10-29，待最终验收）

C 层通用域去关联、嵌套错误改写、量词分解、CTE/派生内联、SRF seed 和 Unique 生成路径已删除；`prepare_query` 仅保留递归与子链接状态维护。C++ adapter 的候选接合、AVG/聚合复用、FILTER 降低、窗口排序函数拆解、系列常量折叠与有限消费者改写已迁到 master。

BoundPlan v7 保留原子查询种类、完整词法捕获、共享定义归属、去重、切片、聚合调用/FILTER、ProjectSet 和 PG 已确定的输入需求证明。master 强制降低这些语义，然后才执行可选关系优化；旧 v6 的受限等值 Candidate 实现已删除，统一使用域传播与 NULL-safe 回接。编译期图经过独立结构 witness 与作用域校验，Worker 仍只接收严格可执行 LocalPlan。

域实现保留空全局聚合补偿、每域排序/切片、量词三值逻辑、重复外行回接、按消费点延迟基数错误，以及共享 CTE 的定义域和完整错误边界。排序需求证明保留在原 PG Sort 的对应消费位置，不能把仅兑现已知顺序的 Sort 当成新增阻塞。聚合输入需求与 transition 顺序单独保存。

恢复夹具已按 main 现行内存执行态对齐，不恢复已退役的磁盘状态权威，详见[夹具记录](adapter-recovery-fixture.md)。全部真实 SQL、恢复及最终范围验收仍需记录实际结果；不能以静态删除或 native 定向测试替代。


### 窗口需求判定同阶段迁移

`GraphAdapter::build` 中 filtered/partitioned finite consumer 的完整需求证明检查也已迁到同一 master pass，
包括原字段重映射、共享消费计数、Sort 与窗口 partition/order 的一致性、NTILE/index/offset/aggregate 参数失败检查，
以及已具备证明的输出 Filter 所需 LocalPlan v69 标记。adapter 不再决定这些后端有限消费者是否可实现；
master 保持原有门禁和 0A000 分类，没有开放原本不支持的形状。

追加开发验证精确注册 `pg_adapter`、`bound_subquery`、`pg_window_prefix`、`pg_ntile` 四项后执行：
前三项通过（0.42 / 0.50 / 7.14 秒），`pg_ntile` 通过前面的 SQL 断言后在同一旧 `.selected` 恢复断言失败，
故该入口仍不记通过。最新日志为 `window-tests.log`，不是整轮最终验收。
模块边界和 diff 检查再次通过；本阶段尚有前述完整迁移与恢复夹具证据缺口。

### 全量实现的补充上游证据

实际补读 Spark 4.0.1 固定 commit 的 `DecorrelateInnerQuery.scala` 631–758 及 Suite 604–684：每域 row_number、offset/limit、窗口 partition 和聚合 keys；`Average.scala` 的 SUM/COUNT 求值及 `RewritePredicateSubquery`/`RewriteSubquerySuite` 的 Mark/量词处理；logical Window 与 DataFrameWindowFunctionsSuite 的排序函数表示。
DuckDB 2.0.0 `flatten_dependent_join.cpp` 148–251、299–399 涵盖 capture alias、NULL-safe domain keys、CTE owner、分阶段传播与编号；scalar tests 64–171 涵盖嵌套、NULL、多行和相关聚合。
PG 17.4 本地 `subselect.c::build_subplan`、`nodeSubplan.c::ExecScanSubPlan` 255–410 和 `subselect.sql` 79–115 用于捕获、量词、空集和多行合同；`nodeCtescan.c` 用于 producer/rescan 身份；`nodeLimit.c::recompute_limits` 及 `limit.sql` 157–196 用于先 OFFSET 后 LIMIT、NULL 与 WITH TIES。
还核对 `execExpr` 聚合 FILTER 先于输入、`aggregates.sql` 的 FILTER 除零例、int/int8 series 的零步长/溢出及 `tsrf.sql` 的生成与分组/排序位置。

采用上游域传播、完整捕获、NULL-safe 回接、每域排名和聚合状态机制；保留本项目已采用的 PG 真实 Plan 需求证明、延迟错误数据及完整共享生产者求值。不引入 PG Executor、运行时 Apply 或新恢复权威。这里只记录实际读取相关源码与测试，未运行上游套件，也不宣称已审计全部上游调度/恢复或全部优化规则。

### 2026-10-29 整合开发验证

整合构建通过。12 个新旧聚焦入口首次 10 通过，暴露两个问题：WITH TIES 大整数端点的 DecimalLiteral 缺少小数点（已修），旧 v6 post-aggregate 计算应拒绝但 general lowering 接受（校验器补旧合同，v7 不受旧子集限制）。
真实 PG 专项先发现 blocking proof 出站未提升 v7，再发现 RBO 消费证明后删除 owner；已集中修复格式选择并在必须降低后、可选优化前清理已消费证明，严格验证可执行图。
`pg_domain_adoption` 随后实际完成执行并产出逐案 JSON，非等值关联、量词三值逻辑、窗口、每域 slice 及参数绑定已有通过证据，但仍有分组常量键、集合分支和共享 EXISTS 差异待修；此入口仍失败，不能作为最终验收。
日志和具体 SQL 见 `runs/pg-resident-veoc32mz/domain-adoption.json`，开发日志 `/tmp/cspark-semantic-*.log`。最终验收前还将冻结制品、保存证据与注册快照；当前未提交、未推送。

### 环境与后续聚焦结果

测试 Python 初始复用 main `.deps/iceberg-tools`，其 DuckDB 实际为1.4.3；生产固定库为2.0.0。
`pg_floating_range` 的产品 SQL 已返回完整peer组，但Python native_peer断言返回3/2/1，属于oracle环境漂移。
本worktree独立虚拟环境保留77个包的版本，仅DuckDB切到仓库固定2.0.0；原main环境未改。
版本/hash锁定及最小peer/Moto/PyIceberg预检已保存 `evidence/python-test-environment.json`。
重配新Python后 `pg_floating_range` 完整通过，不改产品预期。

真实开发专项已先后取得 `pg_domain_adoption`、`pg_quantified_subquery`、`pg_scalar_boundary`、
`pg_boolean_exists`、`pg_comparison_exists`、`pg_scalar_consumers`、`pg_deferred_scalar`、
`pg_values_subqueries`、`pg_integer_series`、`pg_count_domains`、`pg_regr_demand`、`pg_aggregate_demand`、
窗口前缀/初始化/NTILE/排名/lag-lead/frames、日历/时间RANGE及函数/类型专项通过记录。
这些是不同开发制品上的聚焦证据，不能合并声称最终制品完整通过；代码仍在修复相关分组绑定与ProjectSet初始化需求。

有限域回接必须保留原K+OFFSET消费前缀；NULL-safe唯一域回接的bag等价不能替代错误消费次序。
真实PG17.4 OFFSET对照确认：被跳过外行的标量基数错误仍需保留，未使用“跳过行屏蔽守卫”的错误假设。
新增native与真实SQL回归记录这一边界；固定源码适配不为普通业务表达式新增全量物化。

### 最终回归选择与环境预检

通用必须降低及公共编译表示影响所有SQL计划，组合行为无法可靠限定为少数模块。
最终冻结制品计划只执行一次当前完整CTest集合，而非再叠加quick/delivery；
失败或新修复后仅补对应失效证据。已核对实际注册111项，原缺失的8个可选入口全部补齐：
HDFS bridge、metadata loop、console diagnostics/resident、external catalog、Hudi COW/distributed、Iceberg scan。
不会以漏注册缩小完整回归。

只读复用main的固定生产DuckDB/PG、metadata binary/JAR/扩展及Iceberg输入；
Hudi旧oracle class缺少--session，按现行源码在本worktree独立编译，不覆盖main。
新oracle session启动与Python/扩展LOAD/fixture引用预检通过；依赖411条artifact大小mtime保持不变。
完整记录在 `evidence/optional-dependency-preflight.json`、`isolated-hudi-oracle.json`、
`optional-registration-configured.json` 和 `registration-current.json`。
当前仍未执行该最终回归；剩余聚焦修复完成后才冻结制品并运行。

### 最后需求边界与版本

ProjectSet 的零步长不能作为独立系列提前初始化：动态空seed不报错，有seed时即使生成值未使用也必须报错。
master 用精确初始化Filter保留此需求，错误状态4使用LocalPlan v70；NULL参数仍严格零行，
普通非零系列不新增守卫或物化。旧版本字面状态4拒绝，旧reader拒绝v70。
`project_set_demand` 11场景、`domain_prefix`、`local_plan`、`worker_local_plan` 在统一build14上4/4通过（7.08秒）。

保留原已支持的相关group-cast引用需要完整类型/分组槽绑定，不能以MIN/BOOL_OR替代原分组值。
隔离PG已证实普通相关CAST分组查询的23行结果；ROLLUP的完整CAST捕获仍在按真实PG槽位证据补齐。
原应拒绝的复杂ROLLUP消费不能因宽泛FD叶子扩key产生重复行；对应能力门禁必须由master保留。
最后两项真实SQL修复通过后才冻结生产制品执行完整回归。

### 旧原生测试断言的基线核对

`typed_execution` mode1 曾要求未使用的overflow列在下游Filter false时仍报错。
准确 `f1fa8f4` 归档独立构建同一target，在固定DuckDB2.0.0上复现相同失败；
6个相关源码逐字节核对、构建与运行日志保存在 `evidence/baseline-typed-*`。
该断言违背现行[关系语义](../reference/sql-semantics.md)的普通未消费计算可由任务内裁剪合同。
仅将mode1运行期预期改为empty bag；mode3实际消费narrowing仍须报错。
既有bound_plan结构断言继续要求master不移动/删除fallible Project；没有新增普通表达式执行围栏。

### 分组捕获与长期对照

PG17.4 `parse_agg.c` 的完整非Var组表达式只在本层匹配，且Plan的透明投影/`Agg.chain`会使同一绑定呈现不同slot。
在本项目采用的数值coercion后，相关完整group-cast必须恢复成既有group slot/type，不能保留其底层source叶子作为新增组键。
adapter只在同一词法作用域、完整表达式与真实分组slot有证明时建立owned捕获；
同一PG参数的不同完整模板各有独立位置与类型（保32参数预算），不全局改变原参数类型。
裸未分组引用继续由PG分组检查拒绝；不生成MIN/BOOL_OR替代或关系图改写。

长期对照 `scripts/sql_group_capture_cases.py` 覆盖普通分组、ROLLUP、GROUPING SETS、重复sets、
同base参数双模板的普通/ROLLUP/分离sets，共7例。固定DuckDB2.0.0通过派生输入给原cast结果命名后计算oracle，
仍由DuckDB处理CAST、COUNT、GROUPING及重复行，没有用Python手算分组结果。
隔离真实cspark编译/执行7例全部一致；现已接入原 `pg_correlated_subquery` 完整入口，待统一制品验证。

前述native普通表达式测试已改为reject/consume严格对照并实际完整通过 `typed_execution`（44.76秒）。
这不修改生产错误围栏；master结构保守检查、实际消费narrowing、共享生产者及显式错误守卫断言全部保留。

### 最后旧准入边界

在参数化Scalar的顶层分组路径保留原 totality 准入：RHS grouping sets、未证明total的聚合状态/捕获、
以及完整RHS/共享CTE的普通fallible表达式继续拒绝。其依据为准确基线的
`decorrelate_scalar_existing`、`unsafe_grouped_expression` 与 `grouped_correlation_keys`；
只是将能力判断迁到master，不保留C改写或旧Candidate，也不把该限制施加到global/nonaggregate域。
五条原负例隔离执行均保持0A000，同制品7条group capture正例再次通过；
原完整关联入口将核对它们与所有既有正例、参数、权限及恢复夹具的交互。

## 最终记录（2026-10-29）

### 交付实现与退出结论

adapter 保留 PG 绑定、类型/coercion、来源、词法捕获和消费语义翻译。
旧 C 去关联/域、量词分解、嵌套错误关系、CTE/derived 内联、HAVING/聚合输入搬移、SRF seed、Unique关系生成及废弃sort-demand证明链均已删除；
旧 C++ AVG/状态复用、FILTER、Mark/Scalar接合、VALUES seed、窗口拆解、系列折叠及有限消费改写均已迁出。
没有前端调用master库、旧Candidate、长期fallback或PG业务Executor后备。
保留的分组/Var/typmod修复只建立已绑定PG表达式与owned字段/作用域的准确映射，不生成通用关系子图。

master 必须降低独立于可选RBO/CBO；包括聚合、窗口、去重、ProjectSet/series、slice、
消费者规范化、独立/参数化子查询、Mark、域、共享CTE与显式错误需求。
降低结束清空编译期元数据并校验严格可执行图，再进入可选关系优化和既有分布式执行。
BoundPlan v7与LocalPlan v70的精确合同分别由协议文档维护；v1–v6保存格式按旧合同读取。

### 实际验证

只执行一次完整注册集合：**112项，102通过、10失败，412.29秒**。
真实失败修复及直接影响的补验完成后，累计可复用证据为 **105项通过、7项基线夹具失败**，不是“112项全绿”。

直接补齐的三个完整入口：`pg_expression_exists`（Timestamp DISTINCT）、`bound_plan_contracts`（固定DuckDB2.0 Arrow API）、
`pg_resident`（完整SQL/Describe/权限/Portal/取消/Worker替换/断连与master-loss边界，最终109.74秒）。
作用域/聚合来源回归 `bound_subquery`、负数slice准入 `slice_semantics` 和关联域控制 `pg_domain_adoption` 也已补验通过。
完整关联入口包含7项group capture、3项跨Join谓词、Q32/Q92与PG停止后owned计划执行/活Coordinator恢复检查。

完整运行后仅两个生产函数族变化：
1. 旧grouped-aggregate准入仅识别实际聚合状态，原生PG去重/Unique不误触门禁；已接受计划的降低IR不变。
2. 非捕获负slice恢复原编译0A000，参数化slice及非负/NULL/ties路径不变。
其余补丁为测试准备或观察契约对齐，未更改Worker、协议、调度或存储生产机制。
因此按行为复用未受影响的完整运行证据，不因提交再重复完整/quick/delivery。
源文件、二进制SHA、112项注册、各入口最新结果及复用说明在
`runs/adapter-semantic-migration/evidence/delivery-evidence.json`；首次完整日志为`final-ctest.log`，定向补验为`gap-*.log`。

### 七项未绿的既有边界

| 入口 | 当前失败点 |
|---|---|
| `cluster_service` | 读取已退役的query `stages.log` |
| `bound_aggregation_network` | 要求旧query持久AQE计划 |
| `bound_plan_network` | 要求旧query task磁盘状态 |
| `iceberg_scan`、`s3_scan` | 读取旧Coordinator `tasks/*.remote`请求快照 |
| `s3_table_write` | 等待旧query `*.selected`后再kill，Coordinator已正常结束 |
| `hudi_distributed` | native writer确已暂停，但旧`dispatch/tasks/*.remote`为空，夹具无法取得请求 |

上述七项均在准确`f1fa8f4`生产源码、同固定依赖环境下复现相同故障类别；
生产/构建260文件及对应测试逐字节核对，详见`baseline-legacy-*.json`、`baseline-legacy-hudi-result.json`与
`legacy-fixture-classification.md`。首次baseline缺bridge的bootstrap错误单独记录，修环境后才记真实复现。
这些入口不算通过，也不能据此宣称完成了相应故障注入后的存储/调度验收。
本轮不扩展到重写这些无关夹具，更不恢复已退役的查询磁盘权威。
`insert.context`和Hudi native receipts/epoch等表提交持久保证仍保留，未混同或降级。

### 上游与差异、实际限制

采用实际核对的Spark4.0.1固定commit域/NULL-safe回接/排名、PG17.4词法绑定/求值边界、
DuckDB2.0.0任务内计算与显式守卫机制；精确文件、函数和相关测试已列在本页取证章节。
保留本项目的PG PlannedStmt入口、owned编译表示、延迟错误数据和内存查询权威，
不导入JVM Spark、运行时Apply或PG业务Executor。未运行上游测试，也不声称审计或迁移全部上游优化/恢复机制。

默认PG的AQE crash夹具明确用伴随query导出的完整诊断及第二query实际gated TaskSpec验证；
没有伪称kill前同query完整phase可观测，也没有成功旧查询重启恢复的声明。
这是现有观测API的验证范围，详见[夹具记录](adapter-recovery-fixture.md)。

当前交付在独立worktree/分支，未推送；main及其它工作树、依赖安装和已有证据未被覆盖。

## main 集成与补验（2026-10-29）

源提交 `31d5e12` 合入 main `90237a7`。本轮开始时来源 checkout 已不在 Git worktree 清单，原路径仅有管理名称标记；原 `runs/adapter-semantic-migration/evidence/` 不在原位置。本轮读取提交内交付记录核对105通过/7项基线失败的边界，未声称重新审计已不可见的原始汇总制品。已提交记录和本轮新证据保留，其他 worktree不清理。

### 合并冲突与采用差异

- 删除旧adapter关系生成链，保留main的Q9安全AVG能力：将原 `demand_safe_aggregate` 类型域判定逐字迁至master `subquery_lowering.cpp`，同时用于fallible与demand-safe检查，不恢复adapter fallback。实际读取本机固定DuckDB2.0.0归档 `extension/core_functions/aggregate/algebraic/avg.cpp::GetAverageAggregate/BindDecimalAvg`，核对INT32/INT64到hugeint聚合状态。原5<=DECIMAL precision<=18的证明、边界与测试沿[TPC-DS记录](tpcds-small-audit-20261028.md)，没有改AVG算法或扩大准入。其他迁移的固定上游依据沿本页原取证章节，本轮未重新全面审计上游。
- 保留main规划阶段invalid_argument的0A000映射，并纳入迁移新增的PlanningCapabilityError；ClusterQueryError、Worker错误和原生发布未知状态的顺序保留。
- AQE/master-loss夹具采用迁移分支的伴随query诊断与真实阻塞TaskSpec，同时保留main的完整selected-task域检查、零行交付和显式Worker query清理；不恢复查询重启权威。类型化执行使用迁移分支的已消费/未消费成对断言。
- 迁移分支新增的12个core测试声明合并入已有core列表，避免统一入口只读取第一组声明而误报未分类；未改变测试语义或测试入口实现。第一次list因此失败，修正声明后再进入验证，未漏注册缩小选择。

### 新增交互与实际补验

所有准备、注册与执行均经 `scripts/run_tests.py`，先list，独立本checkout `build/test-runner`，jobs=4/build-jobs=4。不机械重复105项、全仓或quick。

1. 首组选8项：module_boundaries、pg_adapter、bound_subquery、pg_conditional_decimal_avg、pg_quantified_subquery、plan_service、typed_execution、pg_resident。前7通过；resident在statement_timeout后的empty_registry检查中连接诊断接口超时。保留首次日志，不把它直接归为环境或产品缺陷。报告 `runs/test-runner/20261029T001109Z-de8f3093/report.json`，现场 `runs/pg-resident-afzb_nd7/`；此时完整AQE观察等前段检查已通过，但不算resident完整通过。
2. main先前已修复原7项旧夹具，因此这些是组合证据缺口：补验cluster_service、bound_aggregation_network、bound_plan_network、iceberg_scan、s3_scan、s3_table_write、hudi_distributed，同时仅补跑未通过的pg_resident。8/8通过，183.50秒；resident 111.07秒，未放宽超时/强度/数据或断言。首次诊断连接超时未复现，原因仍未确定。报告 `runs/test-runner/20261029T001410Z-d8a8b031/report.json`。Hudi/oracle和Iceberg fixture经统一入口独立准备，没有覆盖他处安装。

两轮共有cspark/cspark_pg制品SHA一致；15个不同入口最终有效结果均通过，不表述为单轮15/15或新一次全仓通过。源码diff、冲突清理、Python语法及模块边界检查通过。新记录仅文档收尾，不再重复测试。未运行全部TPC-DS、上游测试、真实远程存储、Linux或物理多机验证。当前本机模拟存储及既有故障夹具通过不外推为生产可用性。

合并后删除来源本地分支；来源worktree已于本轮开始前消失，本轮不再删除其管理目录或其他现场。main原有两个未跟踪DS_Store文件保留，不推送。
