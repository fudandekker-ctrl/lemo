# Agent Working Agreement

This file defines how agents work in this repository. Detailed policies have one owning document; the reminders below do not replace those contracts.

| Topic | Owning document |
|---|---|
| Architecture, execution boundaries and design choices | [Standard design](docs/design/README.md) and its detailed contracts |
| Source ownership and module dependencies | [Module reference](docs/reference/modules.md) |
| Build preparation, dependencies, test commands and nightly procedure | [Runner guide](docs/testing/runner.md) |
| Verification selection, evidence and artifact retention | [Testing rules](docs/testing/README.md) |
| Document ownership and maintenance | [Document index](docs/README.md#内容维护规则) |
| Goals, issues and overview synchronization | [Issue recording workflow](docs/README.md#issue-recording-workflow) |

Review changes against these owners and the authorized scope; report implementation and verification separately.

## Before making changes

- 日常讨论中的“前端”默认指 [DuckDB Frontend](docs/design/frontend.md#duckdb-frontend)。新 SQL 能力和前端验收以此为主线。PG、Spark SQL 是尚不成熟的实验性兼容入口，涉及其行为时保留针对性验证。后端的 Spark 规划、调度和 AQE 不受这一分类影响。
- 前端原则上不依赖引擎。仅 DuckDB Frontend 可私有依赖固定 DuckDB 做解析和绑定。业务表元信息来自独立 Catalog，查询经 Master 提交，禁止在前端直接读取业务文件或执行用户查询。
- Establish the user-assigned scope from the request and existing authorization; ask only when it is unclear or must expand. Inspect relevant source, dependencies and Git state; preserve existing uncommitted work.
- Select the primary workflow by the requested outcome using the [project skill index](skills/README.md#按主任务选择); load supporting skills only when their specific work is needed.
- Read the [standard design](docs/design/README.md) and the detailed contracts relevant to the task. Check [module ownership](docs/reference/modules.md) before changing module boundaries or dependencies.
- Use the [document index](docs/README.md) to find authoritative information. Historical work items and past authorizations do not authorize new work.
- Batch independent read-only checks; perform dependent or risky operations in sequence.

## 从核查到实现的范围确认

- 用户要求查看、梳理、评估或逐项检查时，默认先做只读核查，不自行转入实现、重构、构建或测试。逐项说明源码依据、当前行为与已支持范围、已确认缺口及尚未核实的问题，并提出最小可独立交付的实现范围、涉及模块和必要验证。不得把设计目标或静态判断写成已实现、已验证的能力。
- 核查结论与实现授权分开。先提交上述结论和最小范围，等用户确认后再实现；若用户已明确确认同一范围，不重复索要确认。“通用实现”“补齐能力”等目标不授权顺带完成整个功能家族或相邻能力。确认后的范围内，调用方、实现、校验、测试和文档应按完整行为边界成批修改，不为每个普通配套改动重新询问。
- 实现中发现需要新增执行阶段、修改公共协议，或连带补齐其他能力时，先说明必要性、源码或复现依据、影响、最小替代方案，以及对原范围和验证成本的变化，讨论并取得用户对扩展范围的确认后再实施。不能以实现方便、顺手修复或追求完整为由自行扩大；可以独立交付的后续项明确列出，不自动纳入本次工作。

## Open-source implementation evidence

- Before implementing new operators, optimizer rules, scheduling, Shuffle, resource management, recovery or table-format capabilities, or fixing mechanism-level problems, inspect the existing project call chain, data structures, invariants and tests, then inspect the corresponding pinned upstream source and tests before editing implementation code.
- Prefer Spark for relational optimization, distributed planning, Stage/Task, scheduling, Shuffle and AQE; DuckDB for task-local execution, expressions, types, aggregate states and spill; PostgreSQL for frontend integration, binding, permissions and Portal behavior; and the relevant format specification and official implementation for table formats and storage protocols. Use existing dependency sources first; use official repositories and documentation when external lookup is needed.
- Before implementation, identify the upstream project and exact version or commit, relevant files/classes/functions and tests, normal execution, failure and recovery behavior, and what this project will adopt or adapt and why. A progress update is sufficient for a small fix; record complex work in its owning work item. Names, conceptual descriptions, memory or claims of being "Spark-like" are not source evidence.
- Where an applicable mature upstream mechanism exists, preserve its essential semantics, state transitions and correctness constraints, making only the adaptations needed by the established project architecture. Do not import upstream language, process layout or dependencies in ways that change this project's assigned responsibilities.
- If no applicable implementation is found, or a departure is necessary, first report the search scope, concrete incompatibility, smallest compatible alternative and impact, then discuss the proposed departure. Failure to find source is not proof that upstream lacks the capability. Ordinary compatible adaptation within the authorized scope does not require repeated approval; changes to core mechanisms, state authority or recovery semantics require discussion first.
- Delivery reports for these changes must include open-source evidence and differences: source actually inspected, mechanisms adopted, retained differences and verification scope. Explicitly mark uninspected areas; do not claim the corresponding mechanism has been migrated without source evidence.

## Making changes

- For fixing a recorded issue or choosing one todo to repair, start with [lemo-fix](skills/lemo-fix/SKILL.md); it owns the repair workflow and routes diagnosis, verification, review and issue closure as needed.

- For performance analysis, comparison planning or optimization claims, read the project [lemo-performance skill](skills/lemo-performance/SKILL.md); separate comparable measurements, causal hypotheses and proven gains.

- For failure investigation, read the project [lemo-diagnose skill](skills/lemo-diagnose/SKILL.md); separate observed symptoms, causal hypotheses and verified fixes, within the authorized scope.

- For design proposals, mechanism analysis or architecture tradeoffs, read the project [lemo-design skill](skills/lemo-design/SKILL.md); forming a design does not authorize implementation.

- Make the smallest complete change that satisfies the task. Investigate missing capabilities along the existing implementation before proposing structural changes.
- Follow the scope-confirmation rules above and the [architecture change policy](docs/design/README.md#architecture-change-policy). Changes to core responsibilities, the main execution path, public contracts or core runtime dependencies require evidence, impact and the smallest compatible alternative, then discussion before implementation. Ordinary compatible work within the authorized scope does not require repeated approval.
- Preserve the [single-engine execution boundary](docs/design/README.md#single-engine-execution-boundary): DuckDB owns local computation, aggregate state, memory management and spill. Task boundaries do not authorize a generic codec or row/value serde layer; Shuffle owns intermediate transport and materialization. The owning design defines native batch handoff, routing, adapter evidence and separate final-result/table-write contracts.
- For documentation review or maintenance, read the project [lemo-documentation skill](skills/lemo-documentation/SKILL.md); distinguish semantic review from static checks.
- Follow the [document maintenance rules](docs/README.md#内容维护规则): update the existing owner, link rather than duplicate, remove superseded conclusions, and distinguish experiments from current capabilities.

## Code Review Rules

- For periodic snapshot audits, existing-issue reassessment or design-drift checks, read [lemo-audit](skills/lemo-audit/SKILL.md); preserve scoped coverage and use the owning issue document rather than creating a second backlog. Audit requests do not automatically authorize fixes, tests or scheduling.

- For code reviews, read the project [lemo-review skill](skills/lemo-review/SKILL.md); distinguish change reviews from explicitly scoped module/repository audits and read only the relevant owners. Review is read-only unless additional actions are authorized.
- Follow the review skill's independent-agent and snapshot-isolation requirements for repair delivery; delegation for that review is part of this workflow. An unresolved repair may end with an evidence-based handoff under the [issue handling levels](docs/README.md#issue-handling-levels), without a code change or publication.
- Prioritize concrete behavior and contract regressions: unique state authority, legal plans with optional optimizations disabled, and affected failure/cleanup boundaries. Follow existing owners rather than introducing a second rule list.
- Report actionable findings with triggering conditions, impact and precise current locations. Check safe counterexamples; do not infer a data-path violation from serializer names or report unrelated pre-existing issues as newly introduced defects.
- Separate confirmed defects from evidence gaps; no findings is allowed and does not prove complete correctness. A skill link alone does not prove every built-in review entry has loaded it.

## Protecting work and artifacts

- For disk-space assessment or targeted cleanup of generated artifacts, worktrees and dependency caches, use [lemo-cleanup](skills/lemo-cleanup/SKILL.md); inventory shared caches as well as checkout-local files, within the user's authorized deletion scope.
- Protect uncommitted work, active processes, deployed data and dependencies/builds still in use. Assess generated artifacts by ownership and current use, rather than treating every `.deps/`, `build/` or `runs/` directory as either disposable or permanent. For test evidence and worktree retirement, follow the [artifact retention scope](docs/testing/README.md#测试产物的保留边界).
- 任务收尾时清理本任务生成的历史中间产物。同一 worktree、同一用途的大体积临时副本默认只留最新仍需使用的一份，成功测试的临时数据库和复制模块按夹具规则及时清理。已修复问题的旧输入、输出、spill、诊断制品及临时源码副本按保留边界回收，保留必要证据。清理前核对活动任务、运行锁、进程和引用，收尾报告实际回收量及保留原因。
- Keep dependency versions and checksums explicit. Follow the relevant deployment guide when upgrading; retain the installation and recovery material needed for the actual rollback window, rather than every historical copy.
- Do not commit credentials or generated query data. Do not push unless authorized.

## Verification and delivery

- 新增、修改或核查 UT、IT、E2E 时，遵循[三层验收标准](docs/testing/README.md#test-layer-standards)、[分层原则](docs/testing/README.md#按边界分层)及[通用用例要求](docs/testing/README.md#case-design-requirements)；新增或迁移再按[测试新增与验收流程](docs/testing/README.md#test-contribution)完成具名用例、注册、自检和评审。标准正文只在测试规范维护；静态符合性与运行验证分别报告。

- 远端准备与测试沿用正式入口已有的 workspace、源码同步和容器生命周期管理。先核实已有复用能力；缺少模式时按授权扩展原入口，不为提速另写临时 SSH/Docker 编排。执行前说明使用的入口、复用依据和运行阶段。

- For handoff, integration or authorized Git publication, read the project [lemo-delivery skill](skills/lemo-delivery/SKILL.md); report final-artifact evidence and each operation status without adding automatic delivery regressions.

- For dependency assessment or development preparation/builds, read the project [lemo-environment skill](skills/lemo-environment/SKILL.md); it does not replace test selection or the nightly workflow.
- For verification selection, execution, evidence review or nightly work, read the project [lemo-testing skill](skills/lemo-testing/SKILL.md), which routes nightly requests to its dedicated reference. Project skills are maintained in [skills/](skills/README.md); detailed policies remain in their existing owners.

- MUST use `python3 scripts/prepare_dev.py` for daily C++/PG builds (`--dependencies-only` for development dependencies only). Remote packaged testing uses exactly three stages: `python3 scripts/build_package.py`, `python3 scripts/install_deploy.py`, then `python3 scripts/run_tests.py` with the installed deployment. Each stage owns its internal checks; do not insert a separately invoked precheck. Local test selection, preparation and execution remain in `run_tests.py`. Follow the [runner guide](docs/testing/runner.md) for modes, managed builds, dependency provenance and separate `--build-jobs` / `--jobs` budgets. Do not bypass these entries with ad hoc bootstrap/CMake/CTest/pip commands, dependency symlinks, another checkout's build, unsafe cache overrides or unverified dependency substitutions. Explain exceptional toolchain work before departing from the default; fix or extend the runner when a required path is missing. Runner internals and isolated contract fixtures are not a second caller entry point.
- Select exact suites/tests/cases (`--list` is an optional selection preview, not a required precheck) by affected behavior under the [testing rules](docs/testing/README.md#1-选择规则). Before execution, name the changed behavior, selected scenarios and reusable evidence. Iterate with focused checks; prepare code, documentation and environment before one final scope-appropriate regression. Fill evidence gaps rather than repeating checks solely for a commit or merge; acceptance that covers quick needs no extra quick run. Broaden only for changed artifacts, failures, unresolved risks or repository requirements; explain when impact cannot be bounded and full regression is needed.
- Preserve resource accounting, `RUN_SERIAL`, fault intensity, data sizes and timeouts. Never mutate another checkout's dependencies; explicit dependency overrides must be read-only and provenance-checked under the runner guide.
- Separate environment/bootstrap failures from product failures. Documentation-only changes use the runner's `documentation` check plus content, local-link and diff review, without engine regression; advisory findings do not prove source agreement. Ownership/include changes require the [module-boundary check](docs/reference/modules.md).
- After every test run, include a clickable link to the actual report in the user-facing result (HTML when available, otherwise report.json). A test summary without its report link is incomplete.
- Report the actual artifact, selected verification scope, results, remaining uncertainty and commit/push status. Distinguish design from implementation, and implementation from validation; do not extrapolate beyond the tested artifact or environment.
- Keep commits focused on complete behavior boundaries and use imperative subjects.

## Coding conventions

- Use C++17 in the main build, four-space indentation, `snake_case` functions/variables, `PascalCase` classes and trailing underscores for private members. Manage DuckDB resources with RAII.
- Extend existing tests for real behavior and failure boundaries; keep fault injection in test workers.
- Quote SQL paths with `sql_string()` and launch workers without a shell.

## Nightly test requests

- 远端打包测试只按三个阶段执行，命令和参数以 [runner guide](docs/testing/runner.md#nightly-测试与显式归档) 为准：`build_package.py` 编译并生成完整、校验通过的基础包；`install_deploy.py` 安装包、准备固定数据及配置并启动所需服务，成功即表示环境已就绪；`run_tests.py --nightly-deployment <目录>` 直接驱动测试并生成报告，不隐式构建或部署。不得在阶段之间增加独立的 `--check-only`、环境监察或预检命令。
- 编译类型、优化等级、构建并发、缓存和部署规模等通过对应脚本参数选择。未指定时沿用 owner 的默认值；不得为了绕过来源、认证、数据或容量失败自动改变参数、换旧制品或缩小测试。每个阶段自行完成其成功条件所需的检查，失败就在该阶段非零退出并保留报告，不把检查失败伪装成成功。
- 用户说“跑 nightly test”时，默认 SF10、完整 99 SQL、双引擎、R0 预热及 R1–R3；用户明确指定单轮或历史 Spark 时走相应专项。运行授权包含必要的编译打包和安装部署，无需为普通准备再次询问；已有匹配基础包或就绪部署时复用相应阶段产物。用户明确只要求修改脚本、不验证时，不构建、部署或执行测试。
- 部署目录记录制品、实例和资源所有权，部署退出后仍保留运行资源。测试只消费该次部署，不重新分配实例；需要取消时用执行入口的 `--cleanup-deployment` 释放该部署。不操作其他任务的进程、容器、依赖或制品。
- 跑完展示本次 `nightly.html` 并报告 SQL 实际结果；成功不自动归档。只有用户明确说“保存 / 保留 / 归档”时才执行 `--retain-nightly <该次目录>`。单轮、失败、中断或局部结果不得伪装成完整 nightly。
- 测试启动后保持本轮任务活跃，持续等待进程终态，约每 60 秒同步阶段、进度与异常；不得以“已启动”结束。终态后核对实际结果和清理状态，打开报告并提供可点击链接。只有用户明确要求脱离跟进时才交接运行。
