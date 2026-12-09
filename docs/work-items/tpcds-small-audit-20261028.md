# TPC-DS 本地 SF 0.01 能力核对（2026-10-28）

以下结果限定于该日 Debug 制品与 SF0.01。现行本机 TPC-DS 入口及工作量见[Runner 指南](../testing/runner.md)中的 `tpcds-local` 场景。

## 范围与制品

- 分支 `codex/tpcds-small-audit`，基线 `f1fa8f4ad580741405479e5e164b1b01d6e2b2ce`；独立 worktree，未修改引擎源码。
- 本机常驻 PG 17.4 + C++ master + 两个 Worker，DuckDB/Python DuckDB 2.0.0；独立 Debug 构建。
- 24 表、278020 行；SF 0.01 不是每表几行，而是保留完整 Schema 的小规模数据。
- SQL 使用仓库 query-manifest 固定的 99 条 DuckDB 1.4.3 原文，2.0.0 生成数据。新生成器有 20 条 SQL 文本摘要不同，原件及 generator-manifest 保留；Schema 完全一致。未放宽 SQL/Schema 校验。

## 验证选择与结果

本次目标是查询覆盖调查，不改变运行行为，因此只做独立构建、原始 99 查询基线和失败项诊断；不运行无关 CTest 全仓回归。runner 未注册到 CTest，直接执行该脚本，不声称 CTest 通过。每条 SQL 30 秒，frontend RPC 30 秒，AQE on，其余 runner 默认配置。

- 来源映射 24/24；DuckDB 参考 99/99；lemo 编译 98/99。
- 95 条执行成功并精确比较一致：87 条顺序一致、8 条袋一致；27 条为空集合，不能充分证明非空连接贡献。
- Q9：编译拒绝；Q33/Q60/Q95：30 秒执行超时；没有观察到结果差异。
- 不将超时记作不支持，不将小数据成功外推为容量、性能或全 SQL 兼容。

复现（在此 worktree）：

```sh
.deps/tpcds-python/bin/python scripts/tpcds_baseline.py \
  --output runs/tpcds-small-baseline-fixed-sql --dataset runs/tpcds-sf001-v2 \
  --binary build/lemo --module build/lemo_pg.so \
  --deps /Users/dekker/code/ai/lemo/.deps/pg-test-20261028-91a68f1e \
  --timeout 30 --frontend-rpc-timeout-ms 30000
```

output 必须换成新目录。首次环境预检：系统 Python 过旧，改用现有 Python 3.12 新建独立环境；生成 SQL 摘要不符在执行前被拦截，保留首次日志并恢复固定原文后运行，均不算产品查询失败。

原始证据：`runs/tpcds-small-baseline-fixed-sql/report.json`、同名 `.log`、逐条 actual/oracle JSON；数据 `runs/tpcds-sf001-v2/`。证据不随 Git 自动分发。

## 缺口与支持路径（分析，尚未实施）

### Q9：条件标量生产者

调用链：PG 导出计划 → `modules/frontend/postgres/src/pg_operator_graph.cpp::fallible_subgraph` 把 AVG 等非 COUNT/MIN/MAX 聚合标为可能失败 → `attach_params` 检测 CASE 条件消费并拒绝。当前公共标量守卫只延迟基数检查，不延迟整个 RHS，见[契约](../reference/sql-foundations.md#deferred-scalar-v58)。

最小正确方向是先定义非关联标量 RHS 的需求域：只有被需求的分支才执行生产者，保留零行 NULL、单行值、多行错误，以及聚合/转换错误边界。按既定职责，adapter 交接绑定和消费边界，master 负责关系降低与调度，Worker 负责局部短路；不能只删除门禁或把任意 SUM/AVG 宣称安全。跨 Stage 需求传播涉及执行机制，应先形成契约并讨论；可先调查 Q9 固定 DECIMAL 输入是否存在可证明安全的窄化子集，但尚无证明。

已从固定 DuckDB 2.0.0 源码归档实际读取 `execute_case.cpp`（选择向量分支求值）、`plan_subquery.cpp::PlanUncorrelatedSubquery`（精确单行证明，否则 FIRST/COUNT 和基数检查）、`sum.cpp::DecimalSumOperation`（DECIMAL 溢出错误），以及 uncorrelated scalar/coalesce 测试。其非关联子查询 CrossProduct 降低不等于跨 Stage 按需生产；不能宣称直接迁移即可满足本项目现有契约。固定源码保留于 `.deps/duckdb-evidence/`，没有改动依赖。

### Q33/Q60/Q95：执行超时

三条均通过编译。Q60 首轮保存计划的 Stage 12/24 有连续三层 `NestedLoopJoin` 且 predicate=0，分别读取 store_sales/catalog_sales 等输入；任务约 28.5 秒后因语句期限取消。计划同时记录 relational 阶段 stop=pass-budget、16 轮；这是执行膨胀/规则未收敛的线索，不是已证明的唯一根因，也不能据此把三条都归为同一缺陷。

现有 `relational_optimizer.cpp::push_join_predicates` 每次找到一个可改写位置即返回；`run_phase` 每条规则每轮调用一次，默认 `max_passes=16`。需要对比原 BoundPlan、优化后关系图和慢 Stage，核对连接条件是否仍在下游 Filter、是否被 Project/共享根/可失败边界阻挡，以及轮次预算是否在完成必要下推前耗尽。优先修复完整遍历/收敛或谓词交接，再检查 Hash Join 选择；不能先改成无条件 Hash Join或仅调大 SQL 超时。

上游对照实际读取 Spark 4.0.1 commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e` 的 [RuleExecutor.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala) 和 [Optimizer.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)：批次固定点及预算停止、树遍历下推。后续实现应保留字段身份、NULL/重复行、共享根和可失败表达式边界；本次未读取对应 Spark 测试、未迁移机制。

## 60 秒聚焦复核与收尾

同一构建、同一数据/SQL，仅把每条期限与 frontend RPC 改为 60 秒，启用 telemetry，选 `--query 33 --query 60 --query 95`，输出 `runs/tpcds-timeout-diagnosis/`。三条参考执行成功，三条编译成功，三条执行均再次超时；没有取得这三条的正确性结论。并非新一轮 99 查询结果，不与首轮混算。

保存的原 BoundPlan、计划及任务事件在该目录的 `qNN-bound.plan`、`retained-plans/` 和 `telemetry/`。Q33/Q60 都在 Stage 12/24 的无谓词三级 NestedLoopJoin 卡住，接近 58 秒后取消；Q95 的 Stage 12 也含三级无谓词 NestedLoopJoin，且有共享 CTE、自连接及双 IN 消费，其他片段须继续核对。三条计划均记录 pass-budget。**这些是共同的直接诊断线索，尚未通过改变优化器后消失的对照实验确认因果。**

建议下一实现切片先处理 Q33/Q60 的谓词交接与优化器规则遍历/收敛，并用 Q95 验证共享 CTE/IN 交互；Q9 独立形成按需生产者契约后实施。验收应包含原 SQL、非空连接、小型重复/NULL/错误边界，以及大图多位置规则收敛；实现前补读 Spark 对应规则测试和本项目相关专项，不把本次源码调查当成机制已迁移。

构建成功（有 DuckDB 头文件弃用警告）；文档新增本地链接与 `git diff --check` 通过。构建配置/摘要另存 `runs/tpcds-build-provenance.json`。测试启动的服务均由 runner 退出清理；未停止其他会话服务。没有修改引擎实现，没有运行无关回归，文档未提交、未推送。独立 worktree 与分支保留供后续实现。

## 逐条首轮结果

| 查询 | 执行 | 比较/首个错误 | 返回行数 |
|---|---|---|---|
| Q01 | succeeded | ordered_equal | 100 |
| Q02 | succeeded | ordered_equal | 1974 |
| Q03 | succeeded | ordered_equal | 0 |
| Q04 | succeeded | ordered_equal | 0 |
| Q05 | succeeded | ordered_equal | 100 |
| Q06 | succeeded | ordered_equal | 2 |
| Q07 | succeeded | ordered_equal | 56 |
| Q08 | succeeded | ordered_equal | 0 |
| Q09 | not_run | lemo: conditional fallible scalar producer requires deferred relation execution | — |
| Q10 | succeeded | ordered_equal | 0 |
| Q11 | succeeded | ordered_equal | 0 |
| Q12 | succeeded | ordered_equal | 14 |
| Q13 | succeeded | bag_equal | 1 |
| Q14 | succeeded | ordered_equal | 100 |
| Q15 | succeeded | ordered_equal | 7 |
| Q16 | succeeded | ordered_equal | 1 |
| Q17 | succeeded | ordered_equal | 3 |
| Q18 | succeeded | ordered_equal | 45 |
| Q19 | succeeded | ordered_equal | 0 |
| Q20 | succeeded | ordered_equal | 24 |
| Q21 | succeeded | ordered_equal | 5 |
| Q22 | succeeded | ordered_equal | 100 |
| Q23 | succeeded | ordered_equal | 0 |
| Q24 | succeeded | ordered_equal | 0 |
| Q25 | succeeded | ordered_equal | 0 |
| Q26 | succeeded | ordered_equal | 30 |
| Q27 | succeeded | ordered_equal | 100 |
| Q28 | succeeded | bag_equal | 1 |
| Q29 | succeeded | ordered_equal | 0 |
| Q30 | succeeded | ordered_equal | 4 |
| Q31 | succeeded | ordered_equal | 0 |
| Q32 | succeeded | bag_equal | 1 |
| Q33 | failed | canceling statement due to statement timeout | — |
| Q34 | succeeded | ordered_equal | 2 |
| Q35 | succeeded | ordered_equal | 12 |
| Q36 | succeeded | ordered_equal | 60 |
| Q37 | succeeded | ordered_equal | 0 |
| Q38 | succeeded | bag_equal | 1 |
| Q39 | succeeded | ordered_equal | 0 |
| Q40 | succeeded | ordered_equal | 7 |
| Q41 | succeeded | ordered_equal | 0 |
| Q42 | succeeded | ordered_equal | 1 |
| Q43 | succeeded | ordered_equal | 1 |
| Q44 | succeeded | ordered_equal | 0 |
| Q45 | succeeded | ordered_equal | 17 |
| Q46 | succeeded | ordered_equal | 93 |
| Q47 | succeeded | ordered_equal | 100 |
| Q48 | succeeded | bag_equal | 1 |
| Q49 | succeeded | ordered_equal | 0 |
| Q50 | succeeded | ordered_equal | 1 |
| Q51 | succeeded | ordered_equal | 100 |
| Q52 | succeeded | ordered_equal | 1 |
| Q53 | succeeded | ordered_equal | 4 |
| Q54 | succeeded | ordered_equal | 0 |
| Q55 | succeeded | ordered_equal | 1 |
| Q56 | succeeded | ordered_equal | 3 |
| Q57 | succeeded | ordered_equal | 100 |
| Q58 | succeeded | ordered_equal | 0 |
| Q59 | succeeded | ordered_equal | 100 |
| Q60 | failed | canceling statement due to statement timeout | — |
| Q61 | succeeded | ordered_equal | 1 |
| Q62 | succeeded | ordered_equal | 6 |
| Q63 | succeeded | ordered_equal | 10 |
| Q64 | succeeded | ordered_equal | 0 |
| Q65 | succeeded | ordered_equal | 0 |
| Q66 | succeeded | ordered_equal | 1 |
| Q67 | succeeded | ordered_equal | 100 |
| Q68 | succeeded | ordered_equal | 16 |
| Q69 | succeeded | ordered_equal | 8 |
| Q70 | succeeded | ordered_equal | 3 |
| Q71 | succeeded | ordered_equal | 9 |
| Q72 | succeeded | ordered_equal | 6 |
| Q73 | succeeded | ordered_equal | 1 |
| Q74 | succeeded | ordered_equal | 0 |
| Q75 | succeeded | ordered_equal | 9 |
| Q76 | succeeded | ordered_equal | 100 |
| Q77 | succeeded | ordered_equal | 7 |
| Q78 | succeeded | ordered_equal | 100 |
| Q79 | succeeded | ordered_equal | 89 |
| Q80 | succeeded | ordered_equal | 32 |
| Q81 | succeeded | ordered_equal | 9 |
| Q82 | succeeded | ordered_equal | 0 |
| Q83 | succeeded | ordered_equal | 0 |
| Q84 | succeeded | ordered_equal | 0 |
| Q85 | succeeded | ordered_equal | 0 |
| Q86 | succeeded | ordered_equal | 65 |
| Q87 | succeeded | bag_equal | 1 |
| Q88 | succeeded | bag_equal | 1 |
| Q89 | succeeded | ordered_equal | 21 |
| Q90 | succeeded | ordered_equal | 1 |
| Q91 | succeeded | ordered_equal | 0 |
| Q92 | succeeded | ordered_equal | 1 |
| Q93 | succeeded | ordered_equal | 0 |
| Q94 | succeeded | ordered_equal | 1 |
| Q95 | failed | canceling statement due to statement timeout | — |
| Q96 | succeeded | ordered_equal | 1 |
| Q97 | succeeded | bag_equal | 1 |
| Q98 | succeeded | ordered_equal | 25 |
| Q99 | succeeded | ordered_equal | 6 |

<a id="q9-fix"></a>

## Q9 修复（同一分支，2026-10-28）

用户后续指定先修 Q9。本节是上述首轮基线之后的实现与验证，不追改首轮 95/99。实现只修改 adapter 的聚合安全分类，不改 AVG 状态、数值结果、公共计划格式、master 调度或 Worker 执行；不是按需生产者机制的实现。

### 源码证据与采用范围

固定 DuckDB **2.0.0**（复用现有校验归档 `v2.0.0-source.tar.gz`）实际读取：

- `extension/core_functions/aggregate/algebraic/avg.cpp`：`BindDecimalAvg` 按 DECIMAL 内部类型选实现；INT32/INT64 用 `AvgState<hugeint_t>` / `IntegerAverageOperationHugeint`，带 uint64 行数、NULL 空组与 scale 除法，输出 DOUBLE。
- `extension/core_functions/include/core_functions/aggregate/sum_helpers.hpp::AddToHugeint`：正常单值、常量批次及累加路径；AVG Combine 合并状态，不引入额外数值宽度。
- `test/sql/aggregate/aggregates/test_avg.test`、`test_bigint_avg.test`：实际阅读 NULL/空组及大整数精度用例；仅阅读，未运行上游测试套件。
- 之前已读的 CASE 选择向量与标量子查询基数源码继续适用。`decimal_avg.cpp` 的 `decimal_average` 是另一个函数，**没有用它替换 avg**。

对 5<=p<=18 的 DECIMAL，单值原始整数绝对值 <10^18，UINT64_MAX 个值总绝对量 <2^124，严格落在有符号 128 位范围。最终 count 非零时除以 count*10^scale，不产生溢出；空/全 NULL 保持 NULL。p<=4 绑定 INT64 累加，p>=19 绑定 HUGEINT 输入，都不能沿用这个证明。证明按类型域，不根据本次数据、统计信息或当前分支取值猜测安全。

`demand_safe_aggregate` 将该窄子集和原 COUNT/MIN/MAX 分类共用在 `fallible_subgraph` 与 `demand_safe_relation`。参数、FILTER、排序键、投影和输入子图的既有错误检查保留。普通兼容适配未改变状态权威、求值契约或恢复机制；Q9 原来的 DECIMAL(7,2) AVG 因此可提前生产，外层 CASE 仍走既有 Worker 选择求值。

### 选定验收与边界

- 原始 Q9：`runs/q9-development/report.json`，同一 SF 0.01 数据/固定 SQL，编译、执行、参考均成功，五列 DOUBLE 精确 bag_equal，返回一行非空值。运行源码与最终制品等价，后续只加测试/文档，不重复 Q9。
- `pg_adapter`：通过，0.35 秒，日志 `runs/q9-focused-tests.log`。
- 新注册 `pg_conditional_decimal_avg`：最终通过，33.24 秒，日志 `runs/q9-acceptance-final.log`；注册与标签 `runs/q9-final-registration.json`。固定查询/类型、空/全 NULL、CASE 两分支、COALESCE、VALUES、DISTINCT/FILTER 共 75 条，与 DuckDB DOUBLE 精确比较，不使用容差；p=5/7/9/18 与最大 scale，正负类型边界；另有 6 类门禁与未选/选中多行标量两条检查。原始 SQL/结果在对应 `pg-resident-*/conditional-decimal-avg-acceptance.json`。
- 首次 fixture 使用科学记数文本插入 DECIMAL 被拒绝，改成精确十进制文本；首次旧恢复专项缺少 typed_recovery_fixture，补构建该目标。两项是测试/环境问题，不是 Q9 产品失败。
- 首个独立入口运行有一次超时，保留 `runs/q9-acceptance.log`；最终隔离入口通过。未把首次超时记录改成成功。
- `pg_deferred_scalar` / `pg_exists_subquery` 曾运行失败，具体与基线对照见下。不能报告三个既有专项全部通过。

影响只在带已证明安全 AVG 的消费分类；未改通用执行或协议。验收复用已有 Q9/pg_adapter，仅补新入口和旧失败核对；不追加全仓 CTest、其他 98 条或 Q33/Q60/Q95，未验证更大数据、性能和完整按需 RHS。没有新增模块依赖/include，不触发模块边界变更检查。文档与本地链接、Python 语法、diff 静态检查在收尾核对。改动未提交、未推送。

### 旧失败的基线复核

从 `git archive HEAD` 提取未修改基线 `f1fa8f4` 到独立 `.deps/q9-baseline-source/`，使用相同 DuckDB、PG 和 Debug 参数重新构建 lemo/lemo_pg/typed_recovery_fixture，再运行该快照的原始脚本：

- `--case deferred-scalar` 同样在 `VALUES ((SELECT id FROM business.items)),(7) LIMIT 1 OFFSET 1` 返回 7 而断言期望 XX000 处失败。
- `--case exists-subquery` 同样在旧恢复 helper 查找 `.selected` 持久化文件时失败。

日志 `runs/q9-baseline-deferred-scalar.log`、`runs/q9-baseline-exists-subquery.log`、`runs/q9-baseline-results.json`。这两项均在未修改制品复现，未将其纳入 Q9 修复，不宣称已修复或验收通过。最终测试入口独立注册，旧专项正文保持原样。最终新增场景证据 `runs/pg-resident-um9b0olg/conditional-decimal-avg-acceptance.json`，75 条精确一致；首次新增场景也已完成，后续旧断言失败不等于新增场景失败。

<a id="timeout-root-cause"></a>

## 三条超时的进一步诊断（2026-10-28，只读分析）

**纠正初始定位：16 轮优化预算不是这些大笛卡尔积的直接成因。** 原因位于前端通用参数域转换：无关联的 IN/ANY 也被接入 domain fallback，复制整个外层 FROM 域并清除 WHERE，再分组产生参数集合。原 SQL 的正常等值连接/过滤仍在真正外层路径，没有证据表明 Worker 丢了原连接条件；膨胀发生于额外生成的参数域分支。

### 调用链与触发

`modules/frontend/postgres/src/pg/plan_adapter.c::decorrelate_scalar` 先调用既有转换，剩余 SubLink 统一进入 `decorrelate_domain`（3576–3580）。`decorrelate_quantified` 只处理 RHS 真正含外层引用的 ANY/ALL，因此本例的非关联 IN 会保留下来。

`decorrelate_domain` 最初收集 RHS 的外层引用（3050），但随后无论 RHS 是否关联，都把比较左值加入 refs（3058）；非关联 `item.i_manufact_id IN (SELECT i_manufact_id FROM item ...)` 因这个左值而获得非空参数集合。3065 复制 `context->domain_input` 的完整外层来源并清除 `jointree->quals`，3066 按参数字段分组，3100 附加 domain 计算结果，3103–3106 再 LEFT JOIN 回原外层，按 TRUE/UNKNOWN 计数恢复三值逻辑。

这不是 SQL 语义上真需要遍历的连接空间。为了取得 item 字段的参数集合，却先计算了 `store_sales × date_dim × customer_address × item`。原始 BoundPlan 中即可看到无谓词 NestedLoopJoin→Aggregate；`modules/cluster/worker/src/local_plan.cpp:1268` 按该计划直接绑定 DuckDB LogicalCrossProduct，没有在这里遗失谓词。

### 规模和慢任务

以下是 manifest 实际行数相乘的逻辑组合数，**不是已完成行数、已写盘数据量或物理内存占用**：

| 查询/参数域分支 | 行数组合 | 笛卡尔积逻辑组合数 |
|---|---|---:|
| Q33/Q60 store_sales 分支 | 28,810 × 73,049 × 500 × 180 | 189,408,752,100,000 |
| Q33/Q60 catalog_sales 分支 | 14,313 × 73,049 × 500 × 180 | 94,099,530,330,000 |
| Q33/Q60 web_sales 分支 | 7,212 × 73,049 × 500 × 180 | 47,414,644,920,000 |
| Q95 每个外层参数域 | 7,212 × 73,049 × 500 × 1 | 263,414,694,000 |

SF 0.01 的 date_dim 仍有 73,049 行。Q33/Q60 各三个销售分支，Q95 有两次 IN 消费产生的参数域，还叠加 ws_wh 自连接/共享消费。实际 60 秒日志：Q33/Q60 Stage 12/24 在约 58 秒后取消，Q95 Stage 12 在约 59 秒后取消。这些都是生成参数域中的无谓词连接片段；并非主要卡在最终 ORDER BY、LIMIT 或返回结果。未取得全程原生算子 profiling，不能量化每个算子的完整 CPU 分摊。

### 纯规划对照：排除仅增加轮次即可解决

未改生产源码、未重跑引擎 SQL。诊断辅助程序直接读取之前保存的三条 BoundPlan，调用当前未修改的 `optimize_bound_graph`；仅在该独立程序里分别设置 max_passes=16/64，保存诊断、规则改写列表、来源字段可读树和输出 BoundPlan。文件 `runs/timeout-root-cause/`（summary.json、qNN-16/64.txt/.bound）；不提交辅助程序，不改变默认参数。

| 查询 | 默认 16 轮 | 64 上限时收敛轮次 | 无条件 NestedLoopJoin 数量（前→后） |
|---|---|---:|---:|
| Q33 | pass-budget | 38 | 12→12 |
| Q60 | pass-budget | 38 | 12→12 |
| Q95 | pass-budget | 18 | 8→8 |

更长迭代主要继续合并 Project，不能凭空恢复被 domain 构造移除的谓词。现有关系优化器也不具备“参数域投影只依赖 item，消除其余来源但保留空输入语义”的证明规则，`total_region` 还对 Aggregate/共享根设置边界。因此仅调大轮数或 SQL 超时不是合适的直接修复。

### 建议修复边界（尚未实施）

先区分“RHS 真正引用外层字段”和“IN 左操作数位于外层”：非关联 ANY/ALL 应保留已有 PG SubPlan/Mark 或合法的 SEMI 关系路径，不因比较左值而构造整个外层参数域。对真正关联子查询才使用受控 domain 机制；不能无条件把复制域缩成单表或补回所有 WHERE，后者可能引入循环依赖、改变 NULL/空输入、outer join 和可失败表达式的需求域。

本次实际对照固定 PG17.4 本地 `src/backend/optimizer/plan/subselect.c::convert_ANY_sublink_to_join`（1254）：分别收集 RHS 的外层 relids 与 testexpr 的左侧 relids，按可用关系检查后生成 JOIN_SEMI；它没有为普通 IN 先构造完整外层笛卡尔参数域。已有 lemo `graph_mark` 接入 ANY/ALL SubPlan（约4538起），因此先核对并复用已有路径，不新增引擎/服务。上游对应测试尚未补读、实现和三条修复后执行尚未进行；上述方向不是已验收修复。

本轮只检查既有超时证据、读取源码和做三条纯规划对照，不修改 Q9 实现或其他生产代码，也未重跑 99 条。文档与 diff 检查通过，既有未提交改动保留。

<a id="in-subquery-fix"></a>

## 按固定开源机制修复非关联 IN 路由（2026-10-28）

### 实际读取的开源源码与测试

- Spark **4.0.1**，commit `29434ea766b0fc3c3bf6eaadb43a8f931133649e`：[subquery.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/subquery.scala)，实际阅读 `RewritePredicateSubquery` 的 buildJoin、属性去重、Filter IN→LeftSemi、NOT IN→NULL-aware LeftAnti，以及嵌套消费→ExistenceJoin；关联 domain 只用于相应关联关系。
- 同提交 [RewriteSubquerySuite.scala](https://github.com/apache/spark/blob/29434ea766b0fc3c3bf6eaadb43a8f931133649e/sql/catalyst/src/test/scala/org/apache/spark/sql/catalyst/optimizer/RewriteSubquerySuite.scala)，实际阅读整文件：列裁剪后 LeftSemi、OR 中 NOT IN 的 NULL-aware ExistenceJoin、普通 Filter 不变、聚合左操作数先投影再接关系。
- 固定 PostgreSQL **17.4** 本地源码 `src/backend/optimizer/plan/subselect.c::convert_ANY_sublink_to_join`，分别取得 RHS parent relids 与 testexpr outer relids、检查 available_rels/volatile 后构造 JOIN_SEMI；实际阅读 `src/test/regress/sql/subselect.sql` 的非关联/嵌套/关联 IN、行值 NOT IN、NULL 跨类型匹配用例。此处沿项目固定来源绑定/权限和 PG 初始计划接口复用这些已有机制，不更改 PG 依赖。
- GitHub raw 的终端下载连接被重置，改用浏览工具读取上述精确 commit 原文；没有保存一份未经核对的替代版本。上游测试只做源码阅读，未运行 Spark 或 PG 全套。

### 本项目采用和保留的差异

`decorrelate_domain` 在读取 ANY/ALL 比较左值之前，先判断 RHS 是否真正含当前外层引用；非关联 RHS 直接保留 SubLink，进入既有 PG 初始计划→owned graph→master/Worker 路径。采用上游对左右引用的区分及 SEMI/标记消费分流，撤销错误的通用域转换拦截，不新增通用优化器或逐题分支。

本次实际三条 TPC-DS 计划，PG 选择了右侧按连接键去重后 INNER JOIN 的等价形态；不把它报告为保存计划中一定存在 LeftSemi。保留字段/来源身份和右侧去重，NULL/重复不能放大左侧袋。投影、OR、NOT、ANY/ALL 仍沿已有 nullable Mark，而不是照搬 Spark ExistenceJoin 的非空布尔表示；这项差异维持本项目现有 SQL 三值逻辑契约。真正关联 RHS 的既有 domain/其他受控转换不变。没有改 BoundPlan/Task wire、调度权威、Worker 算法、取消或恢复协议；不是宣称完整 Spark 子查询规则已迁移。

错误路径仍由原绑定/表达式白名单、权限检查、局部计算错误传播和消费门禁负责；无新失败/恢复状态。取消仍沿原语句期限→查询取消，不能因本次成功推断全恢复/故障矩阵已验证。

### 验证选择与结果

修改影响 ANY/ALL 的非关联路由。配置并核对 `runs/in-subquery-fix/registration.json`，选 `pg_adapter` 和 `pg_quantified_subquery`；新增测试直接扩展后者，没有重跑其他模块层级。最终源码在开发三条运行后未再改变，因此复用其 SQL 验收证据，仅补测试/文档。

- `pg_adapter` **通过**，0.08 秒。
- `pg_quantified_subquery` **通过**，27.45 秒；保留原 115 条跨类型/比较算子、NULL/空输入/重复/CTE查询；新增 15 条多来源 IN/NOT IN、投影、OR、空外层、嵌套 IN、共享 MATERIALIZED CTE、ANY/ALL及真正关联 RHS，对比 DuckDB 精确结果。13 条非关联用例还编译并断言无生成参数域标记。日志 `runs/in-subquery-fix/acceptance.log`；明细 `runs/pg-resident-3m5d7eby/in-subquery-routing-acceptance.json` 与 `quantified-subquery-acceptance.json`。
- 原始 Q33/Q60/Q95，SF 0.01、30 秒语句期限：编译/执行/参考均成功，全部 ordered_equal；分别 **1.063 / 1.138 / 0.846 秒**，返回 13 / 18 / 1 行。报告 `runs/in-subquery-fix/tpcds-development/report.json`；先前同数据 60 秒均超时。单次 Debug 本机观测，仅证明退化被解除，不作稳定性能结论。
- 三条实际来源关系数由 **27/27/17 → 15/15/9**；优化后的无条件 NestedLoopJoin 均为 **0**，原来为 12/12/8。明细 `runs/in-subquery-fix/plan-comparison.json`，原 BoundPlan 与优化后可读树均保留。Q33/Q60 仍可达到16轮优化上限却已能正确完成，再次说明该上限不是此处超时的直接根因。
- 对固定99条原文做 DuckDB语法树只读盘点，含 ANY/ALL 子查询的9条为 Q14/33/45/56/58/60/70/83/95。排除已验三条，补跑其余六条：**6/6 编译、执行、参考及 ordered_equal 全通过**，`runs/in-subquery-fix/tpcds-affected/report.json`。按查询复用形成此次受影响集合9/9，没有重跑同制品完整99条，不拼接旧版本成绩宣称最终99条回归通过。

本轮构建、Python语法、差异与改动文档本地链接静态检查通过。没有新增 include 或模块依赖，不触发边界迁移检查。未验证物理多机、SF1/更大数据、全部上游优化分支或更广关联域裁剪。Q9此前改动保留，但本轮没有重复其无 ANY/ALL 的原始SQL。全部本轮服务由 runner 停止；没有停止其他会话服务。改动未提交、未推送。
