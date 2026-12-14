---
name: lemo-testing
description: Use when selecting or executing lemo verification, reviewing test evidence, diagnosing validation failures, or handling nightly, single-round TPC-DS and selected SQL RPC trace workflows. Analysis and historical-report requests do not authorize execution.
---

# lemo 测试与证据

在当前 checkout 读取 [AGENTS.md](../../AGENTS.md)、[测试规则](../../docs/testing/README.md#1-选择规则)与[统一入口](../../docs/testing/runner.md)。本 skill 提供判断方法；测试名称、注册、命令参数、配置、证据复用及清理政策由 owner 维护，不在这里建立第二份清单。

模块直接 UT 完善任务先读[统一验收标准与模块待办入口](../../docs/testing/README.md#module-ut-standard)，从现有事项总览找到同编号任务的当前基线，再按下述方法选择证据；不在 skill 内维护第二份规则或模块状态。

涉及测试设计、选择或符合性核查时，先使用[三层验收标准](../../docs/testing/README.md#test-layer-standards)、[分层原则](../../docs/testing/README.md#按边界分层)及[通用用例要求](../../docs/testing/README.md#case-design-requirements)确定行为边界和缺少的证据；新增或迁移按[验收流程](../../docs/testing/README.md#test-contribution)检查注册与具名结果。此处只规定使用方法，不复制标准；静态核查与实际运行分别报告。

## 先分流

- nightly 就绪状态核查、显式准备、运行、报告解释或归档，以及 lemo TPC-DS 99 条单轮对照和选定 SQL 的 RPC trace：读取 [nightly 专项](references/nightly.md)，按其独立模式、授权与证据合同处理，不自动叠加普通回归。
- 普通改动验证：按下方方法选择证据，必要准备与执行遵守 runner 的当前模式。
- 讨论方案、只读核查或历史报告解释：仅分析，不自行构建或测试。用户限定离线时，不执行会连接远端的预检。

nightly 的编译打包、安装部署、执行测试及产物复用按当前 owner 处理，不增加独立预检；普通测试也沿用同范围的准备与构建授权，不为每次构建重新询问。用户只要求核查就绪状态时，查阅已有制品、回执和部署状态。用户明确限定只测试或不构建时，按对应入口消费已有匹配制品，缺项则报告。

nightly、单轮对照及 trace 的远端资源模式按专项的[共享与独占规则](references/nightly.md#共享所有权与失败)选择。

## 从行为选择证据

先检查 Git 状态、最终制品及相关源码/断言，保护已有工作。给出简短选择依据：

| 改变的行为与消费者 | 必须观察的正常及失败边界 | 可复用证据及适用条件 | 本次仍缺的验证 |
|---|---|---|---|

从用户行为和内部正确性合同追踪调用链。文件路径与标签只用于定位候选；读取实际断言，区分 UT 合同、真实模块交接、正式入口及环境专项。公共头文件不自动要求全量；共享 helper 按受影响调用类别和错误检测/隔离路径选择，不能只验证一个方便的调用者。语义结果、NULL/空/重复、顺序、跨分区以及取消/恢复按实际变化选择。

复用证据时核对制品/相关源码、依赖配置、命令场景和测试实现。仅 commit 或 merge 身份变化不使全部证据失效；交互变化或冲突解决改变行为时补验。不同版本局部成功不能拼成最终制品全仓通过。

迭代用聚焦场景；最终补齐所选集合的证据缺口。已覆盖的 quick 不重复跑，不为提交或合并自动加整层/全模块。影响无法可靠限定时说明原因，选择完整回归；不能靠漏注册缩小范围。

## 执行、失败和交付

本机执行 UT 时，先查 runner guide 的[本机 UT 执行约定](../../docs/testing/runner.md#local-ut-defaults)，按适用机器采用其中的默认参数；具体数值只在该文档维护，不将本机约定用于其他机器、远端或 nightly。

启动前说明行为、场景与已有证据，按行为选择集合（`--list` 为可选预览），再按 owner 执行所属阶段，内部完成必要检查。日常 C++/PG 构建使用 `prepare_dev.py`；不自行拼装 bootstrap/CMake/CTest/pip。仅文档改动按 [lemo-documentation](../lemo-documentation/SKILL.md#检查与交付)执行文档 runner 检查及内容、链接和 diff 核对。

保留资源预算、串行限制、超时、数据量和故障条件。等待已启动任务终态并及时同步状态。区分准备/来源校验失败、测试夹具失败和产品断言失败；来源预检未通过不能报告产品失败或产品通过。按新增变化与未解决问题决定复验，不靠缩小负载或放宽断言换取通过。

普通测试按[测试报告格式](../../docs/testing/README.md#测试报告格式)交付。核对实际选择、UT/IT/E2E 与工程检查的分层结果、跳过和未执行状态，以及 E2E 的入口、具名场景和 SQL 用例计数或采集覆盖。附本次原始报告链接，复用证据时标明来源。Nightly 按专项报告交付。提交、推送及归档按各自授权处理。
