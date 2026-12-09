---
name: lemo-environment
description: Use when assessing or preparing lemo development dependencies, building project artifacts, reusing verified dependency packages, or diagnosing preparation failures. Read-only assessment stays read-only; test selection and nightly workflows belong to lemo-testing.
---

# lemo 环境准备

在当前 checkout 读取 [AGENTS.md](../../AGENTS.md) 与[统一入口](../../docs/testing/runner.md)，按需读取其中的[环境隔离](../../docs/testing/runner.md#环境与隔离)和[依赖复用](../../docs/testing/runner.md#编译缓存与固定依赖复用)。本 skill 负责准备范围与状态判断；版本、路径、工具链、具体参数和回执格式由 owner 与工具维护。

## 先确定准备到哪一层

| 用户目标 | 选择与终点 |
|---|---|
| 分析缺项、讨论准备方案 | 只读现有配置、来源和报告；不自行安装、准备、构建或远端预检 |
| 仅日常 C++/PG 依赖环境 | `python3 scripts/prepare_dev.py --dependencies-only`；等价环境阶段由 owner 维护，不配置或编译项目 |
| 准备日常 C++/PG 开发制品 | `python3 scripts/prepare_dev.py`；准备所需依赖并增量构建，不自动测试 |
| 仅构建已有环境 | 日常 C++/PG 使用 `python3 scripts/prepare_dev.py --phase build`；缺少或过期依赖立即报告，不把 build-only 静默切换为组合准备 |
| 指定测试的环境或独立 metadata | 先确定实际所需目标，按 runner 选择环境或构建模式，可用 `--list` 预览；不为 metadata 单独准备引擎全套 |
| 选择或运行测试、nightly 准备与部署 | 使用 [lemo-testing](../lemo-testing/SKILL.md)；nightly 三阶段授权、安装就绪和现成制品规则由其专项负责，不套用普通本地组合准备 |

沿用明确的任务授权。普通准备中默认组合模式所需的依赖构建按 owner 执行；用户已限定“仅环境”“仅构建”“离线”时遵守限定，缺条件就报告最小下一步，不自行扩大阶段。只准备环境仍可能构建依赖，不等于完全不运行编译器；若用户明确禁止一切编译，不得触发编译；可按 owner 校验或无编译导入已有匹配材料，没有合格材料时报告缺项，不切换到源码构建。

## 核对来源并使用既有入口

先检查 checkout、Git 状态、请求目标、已有回执及活动构建所有权，保护未提交工作。区分主工程和独立 metadata 工具链；目录存在或远端挂载存在不代表来源匹配或制品就绪。

使用统一入口及内部来源校验，不手工拼 bootstrap/CMake/CTest/pip。`--list` 是可选选择预览，不是阶段前置条件；远端基础包、安装环境和执行测试按 runner 的三个脚本处理，不增加独立预检。模式和精确目标以当前 owner 为准。

远端增量构建先核对 runner owner 中已有的 workspace 与源码同步机制。不能因完整流程耗时而另写临时 SSH/Docker 编排，重新处理用户、挂载、权限、资源锁或清理。入口缺少必要模式时，说明具体缺项并在授权范围内扩展原入口；未实现的模式不得用临时脚本冒充。执行前说明正式入口、复用目录的所有权依据及实际会运行的阶段，具体命令见 owner。

优先消费校验通过的独立依赖包及增量构建；合法只读迁入或归档导入交给 runner，不能借用其他 checkout 的 build、对象文件或可写依赖，也不建立跨 checkout 符号链接。来源、工具链、配方、实际文件或权限不匹配时保留现场并报告，不原地修补已发布包、不绕过校验。需要恢复或更换包时按 owner 和任务范围确定方案，不能把“恢复”当作覆盖损坏现场的理由。

保留默认缓存及构建类型，按 runner 分别控制构建与测试预算；不以删除整套 build、清理全局缓存或绕过来源校验作为准备捷径；构建类型、优化等级和缓存策略可以通过正式参数选择。默认无法满足任务的依赖/工具链调整，先说明依据、影响与最小替代方案。用户明确要求的配置选择仍按现有政策处理。

## 判断失败与交付状态

启动前说明目标、阶段和复用依据。等待已启动准备终态并同步进展；区分工具缺项、下载/认证、来源校验、配置、编译和链接失败，保留实际日志与本次报告，不归为产品测试失败。依赖校验失败后先定位，按授权修复或报告阻塞，不无依据地循环重建。

交付说明：请求与完成的阶段、目标/工具链范围、依赖包复用或构建状态、项目制品是否就绪、本次报告链接和剩余阻塞。依赖就绪不等于项目编译成功，项目构建成功不等于测试通过；依赖包命中不等于 ccache 命中，也不保证链接或整个准备耗时。准备授权不自动包含测试、部署、归档、提交或推送。
