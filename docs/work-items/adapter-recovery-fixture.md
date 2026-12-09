# Saved BoundPlan 故障夹具对齐

本文保留 2026-10-28 的夹具迁移依据及后续默认入口的故障观测检查。查询重启、结果归档与表提交的现行操作边界见[恢复指南](../guides/recovery.md)。

## 依据与范围

[master 标准契约](../design/master.md)及[执行态内存化记录](query-state-memory-only-20261028.md)已经明确：选中输出、Task/Attempt 与 Stage round 仅在活 Coordinator 内有效；进程死亡失败，诊断 ExecutionPlan 不可用于续跑。旧 `check_bound_recovery` 在 PG 停止后杀 Coordinator、寻找磁盘 `.selected` 并调用已删除的 `resume-query`，因此不能观察当前承诺。

实际检查 `NetworkSchedulerBackend::refresh` 的固定地址健康探测、新 incarnation fencing 与输出失效；`TaskSetManager` 的 reserve 前身份/预算与 lineage attempt 限制；`DAGScheduler` 的输出失效及 FetchFailed 依赖修复；CLI 删除恢复命令后的 usage 返回码；`typed_execution_test.cpp` 的活 Coordinator diamond 单分区修复断言。此处没有实现新算子、优化或恢复机制，没有新迁移上游算法，也没有运行上游测试。迁移主体的固定上游证据归[主工作项](adapter-semantic-migration.md)。

## 测试调整

- PG 已停止时读取 saved BoundPlan，经 `compile_bound_graph` 执行；支持现有 v5/v6 及本轮 raw v7，不能将原始语义图直接当执行图。
- selected：活 Coordinator 继续使用已选输出，结果按 multiset 比较，要求没有修复 attempt。
- restart-lineage：在结果消费者准入前删除 owned Worker 输出并在原地址重启该 Worker。测试 gate 拒绝旧 incarnation 候选；生产 backend 自行发现新 incarnation 并撤销旧输出，生产 DAG 自行修复。要求原 producer attempt 失效、恰好一次 producer 修复及正确结果；别名/标量图还核对完整前置任务集合。消费者在旧输入失效后可能出现 FetchFailed 及同轮兄弟任务取消，其重试与前置 producer 修复分开核对：每项必须有对应失败/取消/丢失的原 attempt、仅重试一次且 Stage round 前进。
- budget：相同失效路径、max_attempts=1，要求 producer 选择已撤销、consumer attempt0 明确 FetchFailed，随后以精确 `attempt limit reached after fetch failure` 错误拒绝，无 attempt1、无最终结果。max_attempts=1 时生产 TaskSetManager 先在消费者耗尽预算处终止，不会再进入 producer lineage 分配边界。
- coordinator-death：同一 producer gate 杀 Coordinator，要求旧 `resume-query` 返回不支持命令的 usage 诊断及 code2，诊断计划不变、没有结果和完成报告。
- 所有模式拒绝 `tasks/`、`.selected/.reservation/.remote`、execution.context、stage-rounds、coordinator.lock 等旧磁盘权威。正常退出后仅导出测试观察 `test-attempts`，它不参与恢复。

测试故障注入只在 Python/测试 fixture。旧 argc5/argc6 fixture 路径保持原行为；生产运行时未增加故障开关或恢复入口。

## 验证状态

编写时 Python 语法与相关 diff whitespace 检查通过；真实构建和聚焦运行由主代理统一，结果归主工作项。建议首先 `typed_recovery_fixture` 构建及 `pg_values_subqueries`，随后 `pg_deferred_scalar`、`pg_scalar_consumers`、`pg_ntile` 覆盖 shared、独立 scalar、source-less 的四个模式。此记录不把尚未运行的入口标为通过。

2026-10-29 开发验证：`pg_scalar_consumers` 的 `runs/pg-resident-0pdxeetp/scalar-consumers-pg-recovery-restart-lineage/test-attempts` 显示全部15个前置任务恰好修复一次，结果 stage 的两个原消费者分别 FetchFailed/取消后在下一 round 重试。旧集合断言错误地把这两个消费者计作额外 producer。修正断言已用同一份保存报告核对通过：15个前置集合精确相等，2个消费者都有对应退役 attempt 且 round 前进。此为已有失败证据的断言核对，不是新版夹具的真实运行通过；新版四模式仍由主代理统一验证。


同轮 budget 故障定位：`runs/pg-resident-le1d09mh/scalar-consumers-pg-recovery-budget/test-attempts` 保留所有 producer 的失效、结果 consumer attempt0 的 FetchFailed，且没有 attempt1。`TaskSetManager` 在 consumer `tries >= max_attempts` 时先产生 terminal FetchFailed，诊断为 `attempt limit reached after fetch failure`；先前期待的 `during lineage recovery` 在该 max=1 故障序列中不可达。夹具改为精确校验前述错误与因果记录，保留相同 Worker 重启/输出删除和无新 attempt/结果断言，不接受任意错误。

## 默认 PG 入口的 AQE/master-loss 夹具

`test_pg_aqe_recovery.py` 保留真实 Exchange 提交 gate 和 SIGKILL。
当前完整 phase 诊断只在查询终态导出，不能把清理异常后生成的文件说成 kill 前证据。
夹具先用同一固定 Worker/SQL 的伴随 Portal（Execute1持有）保存并核对
input snapshot、proof、output/stage/coordinator install 和 activation；完整行袋仍需一致。
第二个真实查询通过实际 TaskSpec 验证单 consumer 汇入三个原 Exchange blocks，
kill 前后直接 RPC 确认该 consumer 均未到达 Worker。master SIGKILL 后要求 PG 08006、
CLI `resume-query` 明确退出2、不产生结果，原 advisory hashes 保持不变。
调用者另一个 held Portal 的08006及PG本地会话可用检查保留。

伴随与crash的query ID分开保存，`crash_same_query_phase_diagnostics_verified=false`；
不宣称验证了kill前同query的完整内存phase，也不宣称支持旧查询重启恢复。
表提交 `insert.context`、Hudi native receipts/epoch等持久保证不属于退役查询状态，不做删除或降级。
