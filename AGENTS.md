# Agent Working Agreement

This file defines how agents work in this repository. Project architecture, interfaces, capabilities and document ownership are maintained in the linked documents.

## Before making changes

- Confirm the user-assigned scope. Inspect relevant source, dependencies and Git state; preserve existing uncommitted work.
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

- Make the smallest complete change that satisfies the task. Explain any necessary scope expansion before proceeding beyond the assigned scope.
- Work within the established architecture and technology choices. Do not independently change core responsibilities, the main execution path, public contracts or core runtime dependencies. If such a change is necessary, present source or reproduction evidence, impact and the smallest compatible alternative, then discuss it with the user.
- Investigate missing capabilities along the existing implementation before proposing structural changes. Ordinary compatible implementation work within the authorized scope does not require repeated approval.
- Preserve the [single-engine execution boundary](docs/design/README.md#single-engine-execution-boundary): provide fixed inputs and native pipelines, then consume outputs. Do not reimplement or intercept DuckDB local computation, aggregate buffers, memory management or spill, or inject transport pack/unpack, per-row serialization, reparsing or avoidable materialization into its computation pipeline. Prefer native vector/batch references at actual Task I/O boundaries. Necessary semantic or distributed-routing adapters must state why native facilities are insufficient, identify the owning boundary and correctness constraints, and provide focused correctness and performance evidence before adoption; existing scalar adapters are not precedent. Do not claim an optimization is free of regressions or that relocating serde eliminated its cost.
- A Task boundary is not a serialization or materialization boundary. Exchange native column batches between local computations; only Shuffle owns intermediate transport and materialization during computation. Do not add a generic Task I/O codec or per-row/per-value Vector, BinarySerializer/Deserializer, BLOB envelope, or equivalent serde layer around native columns, even outside the DuckDB operator graph. Shuffle consumes native batches, computes partition routing at its batch boundary without injecting custom row functions into DuckDB, and uses its column/batch storage encoding; final result delivery and table writes retain their separate output contracts. Unsupported optional state layouts must retain a legal complete-aggregate plan rather than silently enabling row serde.
- Follow the [document maintenance rules](docs/README.md#内容维护规则). Update the owning document when behavior or contracts change; link to existing conclusions instead of copying them. Prefer editing the existing owner; add a document only for a durable question it cannot hold. Remove superseded conclusions and disposable process records instead of appending updates or automatically archiving them. Review duplicate ownership and distinguish experiments from current capabilities at delivery.

## Protecting work and artifacts

- Protect uncommitted work, active processes, deployed data and dependencies/builds still in use. Assess generated artifacts by ownership and current use, rather than treating every `.deps/`, `build/` or `runs/` directory as either disposable or permanent. For test evidence and worktree retirement, follow the [artifact retention scope](docs/testing/README.md#测试产物的保留边界).
- Keep dependency versions and checksums explicit. Follow the relevant deployment guide when upgrading; retain the installation and recovery material needed for the actual rollback window, rather than every historical copy.
- Do not commit credentials or generated query data. Do not push unless authorized.

## Verification and delivery

- MUST use `python3 scripts/prepare_dev.py` for daily C++/PG builds; use `--dependencies-only` when only the environment is needed. Do not invent bootstrap/CMake commands, point at another worktree's dependencies/build, disable caching, or change build type as a preparation shortcut. The default consumes an independent user-level dependency package and delegates to the runner. Use the runner directly for affected-test selection and execution; it uses the same package path. Root CMake configuration requires the runner's managed-build option. Exceptional dependency/toolchain work must state why the default cannot satisfy the assigned task. See [dependency reuse and preparation](docs/testing/runner.md).
- Use `python3 scripts/run_tests.py` for every test-environment preparation, registration check and test run. Start with `--list`; choose `--suite`, exact `--tests` and, where supported, `--case` by affected behavior. Use `--check-only` for read-only preflight and `--prepare-only` for preparation/build without execution. Do not bypass this entry point with ad hoc `ctest`, dependency symlinks, `pip` or bootstrap commands; fix or extend the runner when a required path is missing. Calls inside the runner and its isolated contract fixtures are implementation details, not a second user entry point.
- Control build and test concurrency through the runner's separate `--build-jobs` and `--jobs` parameters. Keep its resource accounting and existing `RUN_SERIAL` constraints; do not override fault intensity, data sizes or timeouts to obtain a pass. Never reuse another active checkout's build directory or mutate its dependencies. Explicit dependency overrides are read-only and must pass provenance checks.
- Select verification by affected behavior and contracts using the [testing rules](docs/testing/README.md). During iteration, run focused affected tests; prepare code, documentation, build and environment before one final scope-appropriate regression.
- Before running tests, name the changed behavior, selected scenarios and reusable evidence. At delivery or merge, fill only evidence gaps for the final artifact and affected interactions; do not run whole module tiers or repeat suites merely because a commit or merge occurred. Use full regression when the impact cannot be reliably bounded, and record why.
- Preview test registration and labels. Do not repeat quick checks covered by acceptance; broaden verification only for changed artifacts, failures, unresolved risks or an explicit repository requirement.
- Separate environment/bootstrap failures from product failures. Documentation-only changes require content, local-link and diff checks, not engine regression. Use the runner’s `documentation` check and review its advisory findings; it does not prove source/document agreement. Run the module-boundary check when changing ownership or includes, as specified in the module reference.
- After every test run, include a clickable link to the actual report in the user-facing result (HTML when available, otherwise report.json). A test summary without its report link is incomplete.
- Report the actual artifact, selected verification scope, results, remaining uncertainty and commit/push status. Distinguish design from implementation, and implementation from validation; do not extrapolate beyond the tested artifact or environment.
- Keep commits focused on complete behavior boundaries and use imperative subjects.

## Coding conventions

- Use C++17 in the main build, four-space indentation, `snake_case` functions/variables, `PascalCase` classes and trailing underscores for private members. Manage DuckDB resources with RAII.
- Extend existing tests for real behavior and failure boundaries; keep fault injection in test workers.
- Quote SQL paths with `sql_string()` and launch workers without a shell.

## Nightly test requests

- 用户说“跑 nightly test”时，按 [Nightly 流程](docs/testing/runner.md#nightly-测试与显式归档)执行 `python3 scripts/run_tests.py --nightly --list`，核验制品与配置；按下述规则完成必要准备后，通过 `--check-only` 预检，再运行 `--nightly`。固定为 SF10、完整 99 SQL、双引擎、R0 预热及 R1–R3；不得用 4 条修复验证代替。默认使用仓库内置远程站点与驱动，无需每次另写脚本；配置或认证失效先报告缺项，不复用旧结果或擅自更换规模。
- 跑完展示 `nightly.html`，报告 SQL 实际结果；运行成功不自动归档。只有用户明确说“保存 / 保留 / 归档”该次结果，才执行 `--retain-nightly <该次目录>`，纳入测试文档、历史和趋势。运行授权不包含保存授权；失败、预检、局部结果不伪装成完整 nightly。

- 用户要求跑 nightly 即包含完成该次测试所需的环境准备与构建授权，无需另行询问。代理先核验已登记制品，匹配则复用；缺失、不完整或与当前构建输入不匹配时，自动串联既有 `--nightly --prepare-only`，成功后再执行只读预检与 `--nightly`。各阶段保持独立：`--list` / `--check-only` 不构建，测试执行阶段不隐式编译；不得因配置、认证、容量或数据校验失败而盲目重建、改用旧制品或降低测试规模。用户显式指定准备目录或要求只预检、只测试、不构建时遵从该范围，制品不合格则报告，不自动替换。
- 测试启动后必须保持本轮任务活跃，持续等待进程终态；约每 60 秒读取状态并在聊天中同步阶段、进度与异常，不能以“已启动”结束回复，不能让用户再询问进度。工具返回 session/cell ID 表示仍在运行，继续等待；不要用后台启动加最终回复替代跟进。完成或失败后主动核对实际结果、清理状态，打开报告并发送可点击的报告链接与结论；失败/中断也必须链接状态报告。不得用旧测试报告代替本次报告。只有用户明确要求脱离跟进时才交接运行。
