# Stage/Task/Worker 执行契约收敛

本文记录 2026-10-24 基于 `f477481` 的执行契约收敛及当时的验证结果。下文的 LocalPlan 和 LegacyTaskComputation 对应该次交付。现行格式与校验见[执行计划协议](../reference/protocols/execution-plan.md)及[任务协议](../reference/protocols/task.md)。

## 范围

Dataset/RDD 已在前轮分开。本轮让正常 Stage/Task 只用局部计划及显式端口，隔离历史算子专用字段和 Worker SQL 执行；调度与 Attempt 生命周期沿用现有机制。不扩展算子、类型、AQE、存储或前端能力。

## 实现

- `plan/plan.hpp`：Stage 默认 LocalPlan，Schema 来自片段；历史 Stage/Task 字段分别集中为 LegacyStageComputation/LegacyPlanTask，不再默认填入 raw/partial_sum Schema。
- `protocol/task.hpp`：TaskSpec 的 SQL、Schema、左右边界、旧分区规则进入 LegacyTaskComputation；线格式、版本、结果身份和命名不变。
- `plan/typed_execution.cpp`：派发前拒绝正常 Stage/Task 的兼容载荷，保留每任务片段覆盖及端口布局；不能通过转换静默丢弃旧字段。
- `worker/fragment_execution.cpp`：只接收 LocalPlan、LocalInputBinding、输出布局与执行资源。`worker/legacy_task_execution.cpp` 承接旧 SQL 和现有 WriteTable。
- `worker/task_execution.cpp`：两种兼容入口共用输入检查、来源 bridge、取消、候选目录清理、完整 Manifest 和原子发布，计算函数只返回候选输出。
- 兼容构造器及夹具显式设置旧 Schema 和任务分区参数；旧保存计划继续解码，不引入第二个 Dataset/RDD 图编译器。模块检查阻止正常 Stage 编译器和片段执行器访问旧 SQL 字段或专用算子。

## 验证计划与证据

公共内存类型和所有任务共同执行入口发生变化，影响横跨计算、表写、来源读取与恢复，因此最终运行完整主构建 CTest，并验收独立元信息服务。开发先运行协议、Worker、类型化图及调度/检查点聚焦检查；已覆盖检查不在最终验收后重复。

构建迁移期间出现成员移动后的编译错误及聚合初始化警告，已逐项修复；不是 bootstrap 故障。最终主构建无新增编译警告；独立元信息构建成功，保留原有依赖 dylib 的 macOS 目标版本链接警告。

- 首轮聚焦 6/7，11.75 秒：新增混用字段拒绝测试捕获了错误的异常类别，产品已按预期抛出现有协议 runtime_error。改成检查原异常类型及具体错误消息，不放松拒绝条件。日志 `runs/task-contract-focused.log`。
- 修正后 Worker 聚焦 1/1，1.63 秒，日志 `runs/task-contract-worker-recheck.log`。
- 主构建完整回归 68/68，744.64 秒；注册 68 项，无过滤、串行，一次完成。日志 `runs/task-contract-full-regression.log`。
- 独立元信息服务完整验收 2/2，1.36 秒，日志 `runs/task-contract-metadata-acceptance.log`。
- 模块职责检查通过，203 个源码/头文件；本轮文档本地链接 173 个及差异格式检查通过。

机器可读结果和全部主测试名称见本地 `runs/task-contract-validation.json`；测试原始失败保留，不改写为首轮全绿。最终完整回归已覆盖开发聚焦集合，不再重复 quick。

## 保留边界

WriteTable 仍使用已有显式表写契约及 SQL 兼容计算，未改写为普通片段输出；发布回执与恢复继续依赖原表写标记。本轮隔离其实现，不声称已删除全部旧操作。TaskSpec 默认旧操作用于保留 v1 调用方，正常 Stage 默认 LocalPlan，正常编译器与派发均显式使用 LocalPlan。

验证仅针对本机 macOS ARM64 及回环进程网络；不构成 Linux、物理多机或性能容量结论。
