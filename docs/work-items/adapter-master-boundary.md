# adapter 到 master 的关系改写职责迁移

日期：2026-10-28。基线 `01bf88d`（三个工作分支已合入 main）。独立 worktree：`architecture-boundaries/cspark`，分支 `codex/architecture-boundaries`。

## 状态与范围

用户确认方向：adapter 忠实翻译 PG 绑定语义；master RBO 承担去关联等通用等价改写，CBO/物理规划选择实现。逐项处理问题，本工作只处理第一项。用户随后确认按首片方案实施。现已实现 BoundPlan v6、前端语义导出、master 必须降低及 Worker 未消解描述拒绝；最终验收已完成，30 个选中测试的最终有效结果均通过（首次夹具/环境失败及补验见末节）。原建议段落保留为迁移设计，以下实际实现与验证以末节为准。

原 main 中未提交的基准文档、脚本和制品未复制、修改或清理。新 worktree 从 main 已提交状态创建；没有复制旧构建、PG 安装或后台进程。

其他讨论结论保持：Gather 本身不是另建的 Shuffle；成本问题分准确度和估错保护两线；暂不做 HA/重启接续；AQE 异常允许 SQL 失败并保留日志人工处理；固定 slot 资源另列待办，本轮不实施。

## 现有调用链与实际缺口

| 边界 | 实际实现 | 迁移影响 |
|---|---|---|
| 分析/定型 | `plan_adapter.c::cspark_pg_convert_query` → `prepare_query` → `decorrelate_query`，随后 `convert_scope` 定型 | 去关联发生在 PG 初始规划前，不能仅在最终导出时删调用，否则类型检查和原 Plan 形状同时变化 |
| 新旧入口 | `decorrelate_scalar` 先调用 `decorrelate_scalar_existing`，剩余 SubLink 才进 `decorrelate_domain` | 当前一份图由不同规则生成，不是两份执行计划；不能把迁移实现成第三条长期后备路径 |
| PG 初始规划 | `cspark_pg_plan_business` → 原 planner；保存输出签名、顺序和权限依赖 | 保持此入口，不以重新解析 SQL 或全面 Query 直出替换 |
| C 描述 | `graph_plan` 导出 InitPlan；`register_mark_subplan` 拒绝 `parParam/args`；`owned_expr` 处理 Param/SubPlan | 原参数化 SubPlan 的外层绑定没有完整导出通道；简单删除前置改写会在这里失败 |
| owned 图 | `pg_operator_graph.cpp` 生成已有 ScalarSubquery/Mark/聚合/Join；部分标量基数已在这里降低 | C++ adapter 也有关系重写，不是只迁移 C 文件就完成职责划分 |
| 公共结构 | `BoundOperatorGraph` 复用 `LocalPlan`；`BoundExpression` 的列引用绑定直接输入序号及字段 ID | 缺少可供 master 处理的词法外层引用与相关子查询消费身份；不能借现有 relation_id 冒充外层层级 |
| master | `plan_bound_graph` 在 `lower_zero_limit_inputs` 后调用 `optimize_bound_graph`，再选物理实现 | 应在普通关系规则和物理降低前消解相关语义，避免未处理引用进入局部执行 |
| 公共校验 | BoundPlan v4/v5 调用 `validate_local_plan`，codec 仅接受既定格式 | 未执行关系语义不能偷偷塞进旧 LocalPlan，需显式的边界扩展 |

源码：上述文件位于 `src/frontend/pg/`、`src/frontend/pg_operator_graph.cpp`、`include/cspark/{common,plan}/`、`tests/legacy/plan/bound_graph.cpp` 与 `tests/legacy/master/relational.cpp`。

## 本次实际读取的固定上游证据

### Spark 4.0.1

固定 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`，通过官方 raw 源码读取：

- [expressions/subquery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/subquery.scala)：SubqueryExpression 的 plan/outerAttrs/exprId，ScalarSubquery 的 nullable/needSingleJoin；关系阶段保留未执行子查询，不拿它当普通局部列。
- [DecorrelateInnerQuery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuery.scala)：apply/decorrelate、参数域及 NULL-safe 回接、聚合空输入处理、按域切片。
- [DecorrelateInnerQuerySuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/DecorrelateInnerQuerySuite.scala)：实际读了等值 Filter、聚合可/不可拉起的对照，以及窗口、LIMIT 相关段落；未运行 Spark 测试，未全面审计全部规则。

采用方向：在 owned 关系层保留子查询/外部绑定，由 master 消解并显式重映射字段；最终仍生成项目已有关系算子。差异：不引入 JVM/Catalyst 对象，也不引入运行时逐行 Apply；Spark 关系等价规则不能替代项目已采用的 PG 按需报错合同。

### PostgreSQL 17.4

实际读取主工作区固定 PG 源码 `src/backend/optimizer/plan/subselect.c` 的 `build_subplan` 参数构造段，以及 `src/include/nodes/primnodes.h` 的 SubPlan 合同：`parParam` 与 `args` 一一对应输入绑定；`paramIds` 是 testexpr 输出引用，`setParam` 是结果输出，三者不可混同。

采用方向：adapter 在 PG 对象存活时解析完整绑定关系，导出独立语义身份，不把 PARAM_EXEC 编号作为跨作用域公共字段。PG 执行业务 SubPlan、原内存布局和参数运行栈不迁移。该阶段未新读 PG 全部执行/回归路径；原工作项记录不能代替后续实施所需的针对性源码与测试检查。

### DuckDB（方案阶段）

本基线已经采用 2.0.0。方案阶段尚未取得对应源码，实施前已补充固定源码检查，见末节。旧讨论中的 1.4.3 不作为本次新实现证据。未新增 DuckDB 算子或依赖。

## 已确认的最小公共契约

在现有 BoundPlan owned 关系合同中追加只供 master 消解的子查询语义，采用新外层版本；不把未执行关系语义扩展为 Worker LocalPlan 的新执行能力。具体版本号在实现时以最新格式核对，不手工占用 LocalPlan 版本。

最小需要表达：

1. 子查询身份、类型化单列输出、所属消费表达式；首片仅 Scalar。
2. RHS 关系图与明确的作用域身份，包含各自字段和来源；继续使用已有类型化表达式/关系值，不新增 SQL 文本解释器或第二套基础类型。
3. 外层绑定表：子查询参数身份 → 外部作用域/字段/类型；PG 参数编号在 adapter 内结束。两个子查询的相同 PG 参数号不可串绑。
4. 消费点仍在原 CASE/COALESCE/投影位置；零行 NULL、多行错误使用现有按需基数守卫，不在 RHS 提前抛错。
5. 明确预算、去环、作用域合法性、类型/nullable 和非泄漏校验；解码与 owner 克隆不得共享可变 PG 或表达式对象。

新语义导入 master 后先进行必须的语义降低，再进入可选 RBO/CBO。关闭优化不能跳过正确执行所需的去关联；失败须明确报错，不回退 PG Executor，也不重解析原 SQL。

master 降低后要求无未消解的子查询/外层引用；Worker 仍接收既有类型化 LocalPlan 和 Task。原 v4/v5 保存计划按原合同读取。旧 reader 遇到新格式明确拒绝，不能把新语义伪装成旧版本。外层格式采用 v6，并更新公共 codec/校验、PG 窄 ABI 与 master 入口；这是用户确认后实施的合同变化。

### 为什么不采用几种更小的表面改法

- 不把 PG Query/OID、nodeToString 或 SQL 文本传给 master：违反跨进程 owned 语义和不重新解析的边界。
- 不让 frontend 链接 master 规划库：换调用位置不等于把优化职责移到 master 进程。
- 不在 frontend 先生成最终 Join，再让 master 识别形状“优化”：仍由 adapter 完成实际去关联，未实现职责迁移。
- 不直接将 DomainJoin 运行时下发 Worker：扩展执行与恢复范围，超出最小语义迁移。
- 不一次替换所有子查询：旧路径涉及可失败聚合、窗口、分组集、祖先域和已有错误状态，必须按证明完整切换。

## 首个实施切片

限定单层、纯 RHS、等值相关、普通非聚合单列标量查询，外层为普通关系输入。包括零/一/多行、NULL 键、重复外层、CASE/COALESCE 未消费保护；不包含分组外层、CTE 作用域共享、嵌套相关、RHS 切片/窗口/聚合及一般可失败 RHS。

```sql
SELECT a.id, (SELECT b.value FROM b WHERE b.id = a.id) FROM a;
```

adapter 为此类只导出上述原语义；master 对纯等值键生成按键候选及基数，回接原外袋，保留严格等号不匹配 NULL，最终消费使用原基数守卫。原多行及重复 NULL 都算多行，不用 MIN 候选掩盖基数。域外形状维持现有能力，不删原 SQL 或改成拒绝。

该切片完成须删除此类对应的前端关系生成行为，而非仅增加开关或先生成 Join 再传给 master；其他旧转换作为尚未迁移范围明确记录。更通用参数域按后续切片迁移，不同时推进成本、Gather 或资源工作。

## 原方案的验证计划

以下为实施前制定的计划；当时仅有文档变更，尚未配置本树构建。实际实施、环境及验证结果以末节为准。

实现阶段先预览实际 CTest 注册，按最终行为选择：

- BoundPlan/描述 codec：外层绑定 round-trip、重复/悬空/跨作用域字段、版本拒绝、预算/去环、旧 v4/v5 读取。
- master 规则：生成前后类型/nullable、NULL/重复、零/一/多行及空外层；关闭可选优化仍可正确执行，未消解引用不进入 Worker。
- PG 主路径：独立 PG oracle 对照、Simple/Extended、参数绑定与 Describe、CASE/COALESCE 保护、原列/函数权限；不同 Portal 不串绑定。
- 实际分布式执行与保存图恢复：至少两 Worker 的重复/NULL 输入及选中输出，原保存计划/回执恢复不依赖 PG 存活；不承诺 master 会话自动接续。
- 按实际影响复用 `pg_adapter`、`bound_plan`、`local_plan`、`typed_execution`、`pg_correlated_subquery`/标量消费专项及相应恢复入口；不是预先把整模块标签全部纳入。

先完成代码、文档和环境预检，迭代只跑聚焦测试；最终填补受影响交互证据。公共变化影响不能可靠界定时才运行一次完整回归并记录原因。不为提交或合并机械重复测试。环境/bootstrap 和产品失败分开记录。

本工作未提交、未推送；当前实际实现与验证见下文。

## 首片实际实现

- PG `master_scalar_shape` 仅选择根查询单个普通关系输入、单层单关系纯 RHS、直接同类型 Var 等值关联、非聚合标量；参数及结果为 SMALLINT/INTEGER/BIGINT/BOOLEAN/VARCHAR。保留原 Query/SubPlan，不在该路径生成 Join/分组/域 CTE。复杂外层/CTE/切片/窗口/分组及未迁移类型继续走旧转换。
- `register_correlated_scalar` 在 PG 对象有效时将 parParam/args 按位置翻译，消除 PG 参数编号；C++ adapter 生成类型化编译期描述和独立 RHS 根，不生成该类去关联结果。
- `BoundPlan v6` 在既有图上保存 scoped 参数类型及 RHS 根，主/辅助输出严格校验；两个保留标量身份只承载未执行语义。没有新增 LocalPlan 执行节点/版本，也没有 PG 对象/SQL 文本跨进程。
- `master/planning/subquery_lowering.cpp` 是可选优化之前的必须步骤，提取严格等值绑定，保留纯本地 Filter/Project，生成按键候选 MIN 与 COUNT(*)，LEFT JOIN 回接原外袋；基数守卫留在 CASE/COALESCE 原消费位置。计数包含重复/NULL，缺匹配时计数为 0、标量为 NULL。可失败 RHS 不因此放行。
- 有限消费的守卫位置沿用原 adapter 已有的独占 Project/Sort/Limit 证明，移植到 master 供新路径使用；旧路径的原保护暂未删除。不宣称所有错误需求规则已统一，不引入一般行掩码或运行时 Apply。
- PG 折叠成空输入或消去消费时，前端结构性清理无人消费描述/私有节点；原 ACL 与依赖仍由 PG 保留。旧 v4/v5 的输出端口身份保持原格式，不追加 id=0 限制。
- Worker 与 SQL 渲染明确拒绝未消解描述；master 必须消解后才允许物理规划。保存恢复读取现有最终 ExecutionPlan/选中回执，不重跑去关联、解析 SQL 或依赖 PG 存活。

### 补充固定 DuckDB 2.0 源码证据

为本树独立准备官方 2.0.0 库（macOS universal 归档 SHA256 `14cd63180614cfd961f7959146ecd9087527ff20b67311efdc3fa1c29c18204d`）和源码归档（SHA256 `7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00`）。读取归档中的 `planner/binder/query_node/plan_subquery.cpp` 标量 FIRST/COUNT 与 SINGLE Join 降低，`execution/expression_executor/execute_case.cpp` 的选择向量分支执行，以及 `test/sql/subquery/scalar/test_scalar_subquery.test` 的多行/条件标量相关部分。采用候选与基数分离、原生条件分支求值；保留项目的按消费点报错，不直接照搬 SINGLE Join 提前异常。不运行上游完整测试，未审计 DuckDB 全部去关联或执行路径。

### 开发期环境与失败

原树 DuckDB 1.4.3 未修改。新 worktree 使用 `.deps/duckdb-2`、独立 Python DuckDB 2.0 venv；PyArrow 等夹具依赖只读复用旧 venv。PG 模块复用补丁摘要匹配的现有 PG 17.4 安装，不替换原安装或停止原服务。

直接 release 下载先遭遇 TLS EOF；改用官方 release API、分块下载并核对仓库固定摘要，源码归档同样核对。属于 bootstrap 故障，不是产品失败。各阶段日志在 `runs/adapter-master-boundary/`。

初次手工编译 master 文件发现迁入保护函数的成员名未改，修正后通过。真实 PG 编译探针发现 typed NULL 包装影响私有描述身份，规范化后通过；探针脚本首次放置在初始化之前也有夹具失败，原日志保留，不计运行验收。

开发聚焦 `pg_correlated_subquery / pg_scalar_consumers / pg_deferred_scalar / pg_adapter / bound_subquery` 为 5/5 通过（65.03 秒）。正式新专项第一次暴露 WHERE false 后残留无人消费描述，修复后继续验证；第二次仅测试把 explain 中保留的原 BoundPlan 误当物理段，改为单独核对物理段不存在未消解标记，原语义与执行断言不变。第三次 `pg_scalar_boundary` 通过（12.36 秒），包括独立 PG 对照、参数/ACL、两个注册 Worker、停 PG 后三种保存恢复场景。该结果是开发制品，最后代码检查又补充旧输出端口兼容、ID/名称预算及 Worker 拒绝反例，不能当作最终验收。

最终验收以最后冻结制品另列如下；不将开发通过拼接为最终完整通过。新增专项复用现有 gate，在测试协调器中 SIGKILL，并覆盖输出保留、Worker 重启后丢输出 lineage 修复及 Attempt 预算拒绝；没有新增生产故障注入。

### 最终验收范围

冻结生产代码后选定 30 个 CTest：公共格式/表达式与模块边界、master 编译/降低、Worker 原生绑定、PG 主链与已有标量/相关查询、分布式保存图及恢复。注册快照、选择理由、日志与制品摘要保存在 `runs/adapter-master-boundary/`。不运行无关存储、资源或 HA 全模块测试。

验收中新增 `worker_local_plan` 反例首次失败，原因是夹具只创建延迟执行对象，没有触发原生绑定；改为调用 executor.query 后，单独重跑通过（8.59 秒）。生产代码未改，其他选中测试继续执行。保留首次日志及修正后独立 JUnit，不将首次结果改写成全套一次通过。

最终结果：选中 **30 项，最终有效结果 30/30 通过**。首次整组选中运行 430.69 秒，为 26 项通过、1 项上述夹具失败、3 项环境失败。后者为 pg_bound_plan / pg_relational / pg_aggregation 的 Iceberg 路径找不到本树 httpfs 扩展；执行仓库原有固定摘要 bootstrap，准备 DuckDB 2.0.0 的 avro/iceberg/httpfs 后，仅补跑这三项，3/3 通过（22.07 秒）。未更改测试语义或生产实现来绕过失败，原失败日志保留。

保存最终 `final-summary.json`、三份 JUnit 和 `artifact-sha256.json`；核对生产代码/二进制摘要在验收中未变化。最终代码完整构建、模块边界检查（234 个源/头文件）、Python 语法与 diff 检查通过；变更 Markdown 的本地文件链接通过。对整份已存在文档运行临时简化 anchor 检查时出现旧链接/标题标点误报，不以该简化检查宣称全库 anchor 验证；本次新增文档入口均指向存在的文件。

本专项通过不代表全部子查询迁移、全部 CTest 或上游测试已通过；未做性能基准、生产规模或 HA 验收。实现仍是第一问题的第一片，旧范围尚未迁移。所有改动保留在 `codex/architecture-boundaries` worktree，未提交、未推送。

## 后续迁移入口

首片已提交为 `73668b3`，上述当时未提交表述保留历史语境。后续剩余职责清单及外层INNER JOIN投影范围迁移见[第二片记录](adapter-join-boundary.md)；不代表第一议题全量完成。
