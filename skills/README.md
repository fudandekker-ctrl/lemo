# lemo 项目 skills

本目录统一维护本项目的代理工作方法。项目事实、架构合同、命令和配置仍由[文档索引](../docs/README.md)指向的 owner 维护；skill 不复制这些正文，也不扩大用户授权。

## 按主任务选择

先按用户当前要得到的结果选择主 skill，遇到具体配套问题再按需读取其他 skill。同一任务可以跨阶段使用多个 skill，但不因出现链接就遍历全部内容，也不重复加载已经读过且未变化的指导。读取配套方法不扩大执行授权。

| 当前任务 | 主入口 | 需要时再读取 |
|---|---|---|
| 准备依赖、构建开发制品或判断准备缺项 | [cspark-environment](cspark-environment/SKILL.md) | 原因尚不明确时用 diagnose；测试选择用 testing |
| 为需求或机制问题形成方案、分析取舍 | [cspark-design](cspark-design/SKILL.md) | 验证计划用 testing；设计结论归位用 documentation |
| 选择测试、三阶段执行或判断证据是否充分 | [cspark-testing](cspark-testing/SKILL.md) | 准备缺项用 environment；失败原因不明确时用 diagnose |
| 完整 nightly，或 lemo 99 SQL 单轮并复用历史 Spark | [cspark-testing 的 nightly 专项](cspark-testing/references/nightly.md) | 经 testing 分流，区分完整观测和单轮快照，遵守专项授权与基线证据合同，不自动叠加普通回归 |
| 采集选定 TPC-DS SQL 的 RPC trace | [cspark-testing 的 trace 入口](cspark-testing/references/nightly.md#判断本次操作) | 运行流程见 [runner 的 trace 专项](../docs/testing/runner.md#选定-sql-的-rpc-trace-诊断)；仅解释已有 trace 时按需使用 performance 或 diagnose，只读现有证据 |
| 审查文档设计符合性，或复核完成状态、失效结论与过期待办 | [cspark-documentation](cspark-documentation/SKILL.md) | 状态复核与过期清理使用该 skill 的专门模式；改变设计决策用 design，验证范围用 testing |
| 审查 diff、commit、PR，或明确范围的现有模块/项目快照 | [cspark-review](cspark-review/SKILL.md) | 先区分改动审查与现状审计；修复交付按风险使用独立 agent 和固定源码环境 |
| 从架构/设计/实现/文档/产品视角巡检、复核已有问题或记录设计偏差 | [cspark-audit](cspark-audit/SKILL.md) | 缺陷判定用 review；问题归属用 documentation；不自动修复或创建定时任务 |
| 修复或分流已有待办，或从待办选择一个独立问题并闭环 | [cspark-fix](cspark-fix/SKILL.md) | 沿唯一 owner 的处理层级修复或转交；一轮不要求产生改动，不自动发布 |
| 定位错误、错误结果、超时或挂起的原因 | [cspark-diagnose](cspark-diagnose/SKILL.md) | 准备问题用 environment；测量归因用 performance；修复方案用 design |
| 解释性能数据、找测量瓶颈或设计公平比较 | [cspark-performance](cspark-performance/SKILL.md) | 异常原因用 diagnose；机制方案用 design；运行验证用 testing |
| 整理最终交付、集成或执行已授权的 Git 发布 | [cspark-delivery](cspark-delivery/SKILL.md) | 验证缺口用 testing；具体缺陷审查用 review；文档同步用 documentation |
| 盘点磁盘占用、定点清理大文件、测试现场、闲置 worktree 或共享缓存 | [cspark-cleanup](cspark-cleanup/SKILL.md) | 依赖准备状态不明时用 environment；保留政策由测试文档维护 |

例如“挑一个待办修复”直接从 fix 进入已有问题正文；原因不清时再按需用 diagnose，不因需要核对源码而先启动 audit。“巡检找问题并记录”用 audit，“审查 PR”用 review，后两者不自动转入修复或测试。“编译很慢”先用 environment 区分准备阶段，需要测量和比较时再用 performance。“只分析报告”保持只读；明确授权的本地离线执行与禁止联网分别判断。

## 使用与维护

每个 skill 使用 `<name>/SKILL.md`，必要时添加 `agents/openai.yaml` 或有实际用途的辅助资源。默认不增加执行脚本；已有仓库工具能完成的操作继续调用原入口。

修改时核对 owner、触发条件、授权和终态交付，先做不连接远端的情景验证；涉及真实执行机制时另按[测试规则](../docs/testing/README.md)选择验证。不要把一次故障的修复步骤变成永久禁令。

本目录是随仓库版本维护的来源，不等于已经安装到个人 skill 目录。当前会话可直接按文件路径读取；其他会话由仓库 AGENTS.md 引导读取。个人安装另行处理，不在不同 checkout 间建立会漂移的全局引用。

内置 `/review` 是否实际读取项目 skill 需要单独验证，不能据文件、链接或离线情景通过推断已接入。`agents/openai.yaml` 是 skill 的界面元数据，不是另建的专用 agent。
