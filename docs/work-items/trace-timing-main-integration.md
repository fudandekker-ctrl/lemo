# Trace分段与框架开销优化 main集成

日期：2026-10-26。main基线`de2d981`，来源`codex/trace-timing`截至`c6212e2`，包含8个提交：TPC-DS/AQE诊断、全周期计时、统计批量校验、Stage完成局部校验、Portal复用适配句柄、来源元信息直接校验、旧版绑定入口Schema复用、RemoteTask外层校验去除重复编码。

## 合并处理

仅交付索引文本冲突，保留双方记录；运行源码自动合并后核对PG时段记录/Portal句柄所有权、main类型与LAG/LEAD转换、Stage输出选择、TaskSpec/远端外层协议校验及计时覆盖。main的19种公共类型、LocalPlan v45、Hash/Range、USING/NATURAL、排名帧、DISTINCT ON、LAG/LEAD及AQE开关保持。没有新增类型、协议版本或新的执行/恢复权威。

RemoteTask仍由encode/decode_task_spec检查内部类型化任务；共享私有envelope检查外层输入引用、fallback、broadcast、publication、registration/native context，不提供公开unchecked入口。Stage完成的局部校验不取代计划建立/变更时完整校验、Attempt及发布裁决。

## 复用来源证据

已读取[最后切片记录](framework-attempt-overhead.md)及其原始report/comparison/focused-tests日志：Q93/Q01/Q14/Q64/Q88五条SQL精确比较通过，两侧SQL摘要、来源映射及data manifest一致；来源build/cspark与cspark_pg.so SHA-256与optimized报告一致。最后切片task_protocol、worker_local_plan、master_control、stage_statistics、network_resume_mirror 5/5通过（9.71秒）。此前切片实际失败、修复及验证边界按各自记录保留，不将它们等同于当前main完整验收。

单轮SQL端到端并非每条都提速；编解码回放CPU收益只证明局部成本，不作为新main稳定性能收益。本次不重跑五条、原始99、性能回放或恢复矩阵。

## 本次检查与限制

用户明确“不用跑测试”。本次构建通过；模块归属/include边界218文件、三个Python脚本语法、文档链接/锚点及差异检查通过。CTest仅预览74项注册，没有执行任何测试。运行代码相对来源又包含main并行类型/算子，因此来源结果不证明合并后的联合行为或回归无退化；main既有未复验风险不由此次合并抹去。

来源证据和原build目录已移入main runs：各framework-*与trace-tpcds99目录保留原始内容；原build保存在runs/trace-timing-main-integration/source-build，仅作制品证据，原CMake绝对路径不是新部署。原日志中的绝对checkout引用保持原样，不重写冻结证据。迁移映射见preserved-artifacts.json；[本次来源核对](../../runs/trace-timing-main-integration/source-evidence-check.json)、构建日志及注册快照位于同目录。

确认来源工作区干净、没有使用其路径的运行进程、提交完整合入后清理来源分支/worktree。其他分支和stash保留，仅本地提交，不推送。
