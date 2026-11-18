---
name: cspark-delivery
description: Use when preparing cspark handoff, integrating completed changes, assessing final-artifact evidence, or performing authorized commits, pull requests, merges and pushes. Delivery preparation does not itself authorize publication, deployment or cleanup.
---

# cspark 集成与交付

读取当前 checkout 的 [AGENTS.md](../../AGENTS.md)、[交付与合并证据规则](../../docs/testing/README.md#合并与证据复用)、[文档维护规则](../../docs/README.md#内容维护规则)。本 skill 核对最终交付边界，不新增固定 delivery 测试套餐、发布工具或另一份架构政策。

## 确定交付物与操作边界

明确本次交付的行为、源码/制品、目标分支或 PR，以及用户已授权的整理、提交、创建 PR、合并、推送、部署或归档操作。沿用当前会话同范围授权，不反复确认；“整理交付”不能自动推导推送、合并或部署，历史授权也不适用于新任务。目标不明且影响操作时先澄清，不能猜一个远端分支发布。

先核对 Git 状态、base/HEAD、index、未跟踪文件和相关在用进程/制品；区分本次、已有和他人工作，不把整个工作区自动当作交付内容。评估修改归属与相互依赖，按完整行为边界选择内容；不能可靠分离时报告问题，不 reset、覆盖或擅自 stash 他人工作。

只要求交付核查时保持只读。用户明确要求不构建/不测试时遵守限制，核对可读证据并如实报告未验证，不把发布授权解释成运行验证授权，也不虚构通过。新发现风险可说明及建议，不以 skill 要求自行扩大操作。

## 对照最终制品核对证据

对照最终源码或制品与已验收基线，说明相关源码、依赖和构建配置、测试实现和命令、模块交接有哪些变化。按[合并与证据复用规则](../../docs/testing/README.md#合并与证据复用)判断哪些证据仍适用、哪些边界需要补验。已获授权的补验按需使用 [cspark-testing](../cspark-testing/SKILL.md)，环境准备使用 [cspark-environment](../cspark-environment/SKILL.md)。

最终用户摘要和 PR 描述突出最终状态、相关限制及必要报告链接；原始失败、中断与复测证据分别保留以便追溯，不必把中间排查流水账塞进正文。简洁展示不等于覆盖原始记录，也不省略影响最终结论的失败或未验证项。

核对新增或改变合同、能力说明、命令及限制是否更新唯一 owner，移除过时结论，使用 [cspark-documentation](../cspark-documentation/SKILL.md)。需要审查具体缺陷时使用 [cspark-review](../cspark-review/SKILL.md)，不把无 finding 或文档零提示当成生产就绪证明。不要为了交付新增一次性状态文档。

## 执行已经授权的 Git 操作

操作前核对实际目标及将纳入的完整 diff，包括已有暂存内容和新增文件；排除凭据、生成查询数据与无关改动。提交按完整行为边界组织，使用祈使主题；不把提交成功说成测试成功。

合并或冲突解决须保留双方有效行为并核对交互，不以“选一边”默认解决。若需要新公共协议、执行阶段、核心职责或恢复语义，先按 [cspark-design](../cspark-design/SKILL.md)说明扩展；不能把实质新设计隐藏在冲突解决中。普通已授权兼容集成不重复审批。

发布前重新核对目标状态；远端新增提交时先分析差异，不强推覆盖或擅自扩大集成。只推用户授权的引用，不附带其他分支或 tags。提交、push、PR、merge 分别报告实际结果；push 超时等不确定结果先只读核验远端引用/平台状态，不盲目重复或宣称成功。远端若已前进，判断目标提交是否按预期进入其历史，而非要求永远与本地 HEAD 相等。

创建或接续 PR 时遵守宿主的工件关联要求；描述以最终问题和行为为准，包含实际验证及限制，不携带放弃方案的流水账。外部评论、审批和合并仍按对应授权处理。

## 收尾与交付结论

报告实际变化和最终源码/制品身份、所选验证与可点击报告、复用证据及适用范围、未验证或失败项、文档同步情况、提交/PR/合并/推送/部署各自状态。没有执行的操作明确未执行；不把本地结果外推到真实多机或生产。

本地任务完成不自动授权清理 worktree、停止活动服务或归档 nightly。已授权清理时按[产物保留边界](../../docs/testing/README.md#测试产物的保留边界)核对未提交/未推送工作、活跃进程、在用依赖和未解决故障，保留必要轻量证据；不默认搬走或删除整个 runs/build/.deps。夹具既有的正常清理按其 owner 执行，不额外阻止。
