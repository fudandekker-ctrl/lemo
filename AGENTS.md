# Agent Working Agreement

This file defines how agents work in this repository. Project architecture, interfaces, capabilities and document ownership are maintained in the linked documents.

## Before making changes

- Confirm the user-assigned scope. Inspect relevant source, dependencies and Git state; preserve existing uncommitted work.
- Read the [standard design](docs/design/README.md) and the detailed contracts relevant to the task. Check [module ownership](docs/reference/modules.md) before changing module boundaries or dependencies.
- Use the [document index](docs/README.md) to find authoritative information. Historical work items and past authorizations do not authorize new work.
- Batch independent read-only checks; perform dependent or risky operations in sequence.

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
- Report the actual artifact, selected verification scope, results, remaining uncertainty and commit/push status. Distinguish design from implementation, and implementation from validation; do not extrapolate beyond the tested artifact or environment.
- Keep commits focused on complete behavior boundaries and use imperative subjects.

## Coding conventions

- Use C++17 in the main build, four-space indentation, `snake_case` functions/variables, `PascalCase` classes and trailing underscores for private members. Manage DuckDB resources with RAII.
- Extend existing tests for real behavior and failure boundaries; keep fault injection in test workers.
- Quote SQL paths with `sql_string()` and launch workers without a shell.
