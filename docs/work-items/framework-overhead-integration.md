# 框架开销与AQE观测 main集成

集成基线：main `58f806b`，来源 `codex/framework-overhead` 截至 `bf46c49`。保留main的LocalPlan v35—v37、CLI任务/准入期限、AGENTS原则与roadmap文档整理，合入增量AQE写入、规范编码/验证快照复用、精确计划比较、控制阶段计时及AQE trace/metrics、默认开启的AQE opt-out。

## 冲突与行为

CLI两边新增的NetworkOptions合并为一个execution_options，任务/准入期限与--aqe on|off均传给同一查询服务。文档保留main的当前结论与来源分支新增证据，不用旧版本正文覆盖main。正常执行仅跳过关闭策略下的新AQE决策，已提交修订的恢复重放与输出选择不跳过。

来源分支最后开关切片只有构建及原始Q88开关对照，没有新恢复回归；前一制品完整60项初跑59通过，s3_table_write词法路径断言修正后单项通过，不能写成最后开关制品完整60/60。上述是来源交付记录，不替代本次合并制品验证。

## 验证范围

增加执行上下文v1默认开启/v2关闭、非法布尔/字段/尾部拒绝测试；扩展现有typed_recovery夹具以测试专用环境选择关闭策略，runner支持--aqe off并检查保存策略，不修改生产故障入口或预算。默认开启沿现有注册typed_recovery；关闭策略另跑完整19种SIGKILL/Worker重启/重算/共享/表/原预算场景。

运行时代码在CLI有冲突且与main新SQL能力组合，不能仅复用旧分支验收；预检后对最终制品一次运行当前注册完整68项CTest，并运行独立metadata构建的测试及关闭AQE恢复矩阵。原始99不重跑，不重新声称稳定性能提升。结果如下。

## 清理

只清理完整合入且干净的分支/worktree。operator-architecture-review有未提交代码，保留；stash不删除。来源框架worktree在本次验证开始前已由外部操作移除，分支提交仍保留，将在合并完成后删除已合并分支。来源runs报告当前主目录不可见，不宣称重新审计了历史性能制品；本次证据单独保存在runs/framework-main-integration。

## 最终结果

- 主仓库一次无过滤完整CTest：68/68通过，832.00秒，包含默认开启的typed_recovery 19种场景及网络恢复矩阵。
- 独立metadata构建：2/2通过，0.80秒。
- 显式关闭AQE的typed_recovery：19/19通过；13个成功恢复的coordinator-timings.json均保留aqe_enabled=false，另外6个原预算耗尽场景按原断言拒绝，无越权Attempt。关闭策略不能只由保存字节推断，已实际经历SIGKILL及恢复。
- CLI默认/显式on/off与main超时参数组合启动5/5，非法开关/期限5/5拒绝。执行上下文合法/非法策略检查随coordinator_checkpoint通过。
- 模块边界216文件、Python语法、本地文档链接及差异检查通过。运行源码、测试、可执行程序与PG模块在最终验收期间摘要不变；无新增失败或bootstrap故障。

证据汇总：[summary.json](../../runs/framework-main-integration/summary.json)，构建/完整CTest/metadata/关闭恢复/CLI日志与冻结输入摘要在同目录。验证限macOS ARM64单机真实多进程，不代表物理多机、Linux、稳定性能基准或原始99的新整批结果。

清理时新出现的codex/type-design worktree属于另一专项，保留；架构评审worktree未提交代码和原stash也保留。框架分支在提交确认完整合入后删除，不推送。
