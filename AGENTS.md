# Repository Guidelines

## Architecture principles

- Read [the standard design](docs/design/README.md) first. It is the authoritative architecture; implement within the user-assigned scope and existing C++ runtime.
- PG owns protocol/session, parsing, binding, permissions and initial planning. The adapter converts PG descriptions into owned C++ relational semantics. C++ master owns relation optimization, distributed physical planning, scheduling, recovery and AQE. Worker/DuckDB owns task-local optimization and execution.
- Preserve Dataset/RDD/Stage/Task/Shuffle, stable field identities, types, NULL semantics, evaluation boundaries and output authority. PG physical choices must not freeze master implementation choices; task-local optimization must preserve global contracts.
- Do not silently introduce JVM Spark/Catalyst/JNI production execution, business SQL regeneration as the normal contract, or a parallel planner/scheduler. Missing capabilities are implementation gaps; trace current code and pinned upstream sources before proposing structural changes.
- Architecture changes require the violated contract, source or reproduction evidence, impact and smallest compatible alternative, then discussion with the user. Ordinary compatible operators, types, functions and converter helpers proceed within the authorized slice.
- Keep target design, current implementation and validation distinct. A matching class name or small passing fixture does not prove a complete Spark capability migration.

## Documentation responsibilities

- `README.md`: project overview and build/deployment/use entry points.
- `docs/design/`: role ownership, invariants and cross-module contracts; frontend detail refines the overall design.
- `docs/modules.md`: current source/build ownership and explicit exceptions.
- `docs/development/roadmap.md`: stages, dependencies and acceptance conditions; `docs/development/README.md`: current progress and blockers; `docs/development/sql-capabilities.md`: supported capabilities and remaining limits.
- Protocol and usage documents describe current interfaces and compatibility. `docs/testing.md` owns validation selection rules.
- `docs/work-items/` and `docs/history/` preserve baseline-specific delivery evidence. They do not authorize new work or define current limits.
- Maintain one current conclusion per responsibility and link to it. Update obsolete text in place; do not append correction trails, temporary authorizations, capability histories or test counts to this file. Do not create a parallel overall design.

## Execution and verification

- Batch independent read-only checks. Make the smallest complete change for the assigned behavior; explain any necessary scope expansion.
- Inspect current source, dependencies, Git state and applicable contracts before implementation. Preserve others' uncommitted work.
- During iteration run focused affected tests. Finish code, documentation, build and environment checks before one final scope-appropriate regression. Preview test registration and labels; filtered success is not full-suite success.
- Follow `docs/testing.md` for affected system scenarios and integration evidence reuse. Do not repeat quick checks covered by acceptance. Broaden verification only for changed artifacts, failures, unresolved risk or an explicit repository requirement.
- Separate environment/bootstrap failures from real test failures. Documentation-only changes require content, local-link and diff checks, not engine regression.
- Report the actual artifact, selected scope, results and remaining uncertainty. Loopback/multiprocess evidence is not physical multi-host, Linux, capacity or full Spark compatibility proof.

## Source and dependency boundaries

- Public interfaces live in `include/cspark/<module>/`, implementations in `src/<module>/`, tests in `tests/<module>/`. `src/master/{cluster,planning,scheduling,query,recovery}/` owns computation control.
- Shared plan/protocol code must not include role implementations. Master uses the Worker client, never the Worker service. Frontend must not link DuckDB or backend role implementations. Transport handles generic RPC/files, not task execution.
- CLI composes roles and injects source resolvers. Cross-role convenience APIs belong there. Catalog owns metadata publication; transaction owns business commit/recovery; native external table systems retain their own authority.
- Run `python3 scripts/check_module_boundaries.py` when changing ownership or includes. CMake also checks transitive role dependencies. See `docs/modules.md` for exact targets and the independent C++23 metadata build.
- Keep dependency versions/checksums explicit. PG core or compatibility deployment changes require a fresh supported deployment directory; preserve old installations. Normal queries use resident PG; private PG is an explicit debug fixture. Business execution bypasses PG Executor/CustomScan.
- `.deps/`, `build/` and `runs/` are generated directories, not automatically disposable; retain active artifacts and reproducibility evidence.

## Coding and delivery

- Use C++17 in the main build, four-space indentation, `snake_case` functions/variables, `PascalCase` classes and trailing underscores for private members. Wrap DuckDB resources with RAII.
- Extend existing tests for real behavior and failure boundaries; keep fault injection in test workers. Preserve precision, NULL/empty/duplicate semantics, cancellation, publication and Attempt isolation.
- Use focused commits at complete behavior boundaries and imperative subjects. Report commit/push status; do not push unless authorized.
- Do not commit credentials or generated query data. Quote SQL paths with `sql_string()` and launch workers without a shell.

Build and deployment commands are maintained in `README.md`; test commands and coverage rules are maintained in `docs/testing.md`.
