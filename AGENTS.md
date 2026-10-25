# Repository Guidelines

## Architecture Commitments — Read First

The authoritative architecture is `docs/design/README.md`, especially its C++ Spark target, plan evolution and architecture change policy. Treat the confirmed architecture as a constraint for implementation, not as an open runtime-selection question on every task.

- cspark continuously migrates the corresponding Spark SQL planning/optimization, distributed planning, RDD/Stage/Task/Shuffle, scheduling/recovery and AQE capabilities into C++. Existing C++ master/worker code is the evolving implementation, not a placeholder to replace with JVM Spark.
- PG owns protocol/session, parsing, binding, permissions and frontend compilation; the adapter converts PG descriptions into owned C++ relational semantics. C++ master owns distributed physical planning and AQE; DuckDB owns task-local optimization and execution. PG plan choices must not freeze distributed implementation choices.
- Do not silently introduce JVM Spark/Catalyst, replace the C++ runtime with Spark Driver/Executor, add a JNI production path, regenerate business SQL as the normal execution contract, or create a parallel scheduler/optimizer. JVM tools in explicit interoperability tests do not change the production architecture.
- Missing operators, CTE/subquery conversion or limited AQE coverage are implementation gaps, not evidence by themselves that the architecture must be replaced. Trace the current call chain and relevant pinned Spark/DuckDB source before proposing a structural change.
- Report concrete correctness, feasibility or boundary conflicts candidly. A proposal to change an established architecture must identify the violated contract, source/reproduction evidence, impact and smallest compatible alternative; discuss it with the user before implementing that change. This is not a ban on finding problems. Ordinary operators/types/functions and compatible converter helpers proceed within the authorized slice without renewed architecture approval.
- Keep target design, current implementation and validation separate. Maintain a capability-to-source-to-test correspondence; similar class names or a passing small fixture do not prove a full Spark capability migration. Do not add speculative base classes or duplicate plan systems merely to resemble Spark's class hierarchy.

## Execution Discipline

Batch independent read-only checks. Make the smallest complete change within the assigned slice. During iteration run focused affected tests; finish code, documentation and environment checks before one final scope-appropriate regression. Reuse unchanged validated artifacts, do not repeat quick checks covered by acceptance, and separate bootstrap/environment failures from actual test failures. A documentation-only change does not require another engine regression.

## Project Structure & Module Organization

`cspark` is a C++17 execution prototype embedding DuckDB. Public interfaces live in `include/cspark/<module>/`, implementations in `src/<module>/`, and C++ tests in `tests/<module>/`. Existing roles are frontend, master, worker, catalog and transaction; shared modules are common, protocol, plan, transport, storage, executor and table. `src/master/{cluster,planning,scheduling,query,recovery}/` owns computation control. Worker owns registration, task service and a `WorkerNode` execution core with one shared DuckDB instance and per-task connections. Transport hosts generic RPC/files without depending on Worker execution. CLI composes roles and injects fixed-source resolvers; the PG compiler callback is compatibility-only; master and worker do not depend on frontend. Source ownership and current exceptions are recorded in `docs/modules.md`; the authoritative architecture remains `docs/design/README.md`. Protocol documentation lives in `docs/`, dependency installation in `scripts/`; `.deps/`, `build/` and `runs/` contain ignored generated files.

## Build, Test, and Development Commands

Run these commands from the repository root:

```sh
python3 scripts/bootstrap_duckdb.py --cpp
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
CSPARK_PRIVATE_PG_DEBUG=1 ./build/cspark self-test runs/demo
```

Bootstrap installs checksum-pinned DuckDB v1.4.3 for macOS or Linux amd64/arm64; the historical Ubuntu 24.04 ARM64 VM baseline is verified, while the new M02 native-plan path is currently verified only on macOS ARM64. New Linux native-plan/resident frontend execution and physical multi-host runtime remain unverified. The resident frontend requires checksum-pinned PostgreSQL 17.4 plus the replayable Portal core patch, provisioned in `.deps/pg-portal`; business queries bypass PG Executor and must not use CustomScan. Keep the vanilla `.deps/pg` installation for historical fixtures. Python is used for provisioning and explicit historical fixtures, not normal query execution. `src/frontend/pg/` is PG C integration, with an exception-safe C ABI to C++ and no DuckDB dependency. Normal C++ compilation uses `CSPARK_FRONTEND_DSN` through libpq; private PG requires `CSPARK_PRIVATE_PG_DEBUG=1`. The parser-only frontend is removed; normal PG emits BoundPlan v4 operator graphs supporting multi-source inner equi Joins, multiple equality conditions, grouped/global SUM/COUNT/MIN/MAX, complete-group STDDEV_SAMP and single-expression COUNT DISTINCT (LocalPlan v3), HAVING, global Sort and Limit/Offset; DECIMAL sources retain precision/scale; DOUBLE, numeric arithmetic/CAST, CASE/COALESCE and AVG are supported by the shared converter. AVG and division return DOUBLE. Whitelisted scalar expressions support fixed-list IN/NOT IN, NOT, text SUBSTRING/CONCAT and LIKE/NOT LIKE with ESCAPE; dynamic arrays and generic any-to-text conversion still reject. Converter fixes result OID/typmod before cached Describe; Portal uses the same public Schema. Ordinary FROM subqueries and safely inlined nonrecursive CTEs are supported within existing operators (nonvolatile SELECT, single reference by default or explicit NOT MATERIALIZED). Materialized CTEs, correlated/expression subqueries, windows, outer Joins and general functions/non-numeric casts still reject; differences are tracked in docs/type-semantics-differences.md. New operators follow docs/development/operator-extension.md; global Sort/Limit currently gather to one Task. Resident PG supports restricted full-column, exact-type autocommit INSERT SELECT into registered internal Parquet tables; VALUES, RETURNING, UPDATE/DELETE, explicit or multi-statement write transactions remain rejected. Preserve older PG installations when the Portal patch changes and provision a fresh dependency directory. Install SQLite development headers/library for the Catalog target. CMake builds the library, executable, and tests. CTest runs executor, multiprocess aggregation, and network join checks; the demonstration retains generated Parquet files. See `README.md` for custom inputs and platform limitations.

## Coding Style & Naming Conventions

Start with `docs/design/README.md`, the single authoritative architecture document. It defines service roles, internal module responsibilities, core abstractions, state ownership, cross-role contracts, and mature design references. It does not prescribe source changes or implementation order; implementers analyze the current code within their assigned scope. `docs/work-items/README.md` indexes historical deliveries and verification; completed cards do not authorize or define new work. Follow the user-assigned slice and relevant current protocol documents, respect file ownership, and distinguish target design, implementation, and verification. Update the standard design rather than introducing parallel architecture drafts.

Use four-space indentation and C++17. Use `snake_case` for functions and variables, `PascalCase` for classes, and trailing underscores for private members. Wrap DuckDB handles with RAII. Compiler warnings include `-Wall -Wextra -Wpedantic`; no standalone formatter or linter is configured. Keep changes focused on one behavior.

## Testing Guidelines

CTest is the test runner; no coverage percentage is required. Follow `docs/testing.md` for impact-based selection, tier/area labels, split network scenarios, and integration acceptance. A code commit alone does not require a repository-wide run; slice delivery runs the complete affected scope, while main integration follows the evidence-reuse/full-regression criteria in `docs/testing.md`. A merge with identical validated runtime sources and only verified test/documentation differences may reuse branch evidence and run affected interfaces/new test entries; runtime conflicts, new feature combinations or uncertain impact require the full suite once. Shared protocol/type or global build changes with uncertain impact also require full regression. Never omit an affected system test just because it is slow. Use `-R '^executor$'`, `-R '^task_protocol$'`, `-R '^scheduler_retry$'`, `-R '^pg_resident$'`, `-R '^pg_resident_catalog$'`, or `-R '^network_dag_recovery$'` / `-R '^network_resume_(recompute|budget)$'` for focused checks. `network_cluster` retains the remaining broad execution/failure suite; the full historical coverage includes all split network entries. Finish code, documentation, and environment checks before one final scope-appropriate regression. Preview test registration and labels first; a filtered green run is not a full-suite result. Do not repeat quick checks already covered by final acceptance. Separate bootstrap failures from test failures. Cover NULL handling, precision, task publication, attempt selection, malformed protocols, cancellation, and real worker failures. Keep fault injection inside test workers. Extend existing tests instead of duplicating implementation details.

Run `python3 scripts/check_module_boundaries.py` when changing module ownership or includes. CMake also rejects forbidden transitive role dependencies. Shared plan/protocol code must not include role implementations; master may use the Worker client, never the Worker service. Cross-role convenience APIs belong to `cli`, not to frontend, Catalog or transaction libraries.

## Commit & Pull Request Guidelines

Use imperative commit subjects such as `Add file shuffle aggregation`; the initial Git baseline has no older commit convention to preserve. Keep commits focused on complete changes. Pull requests should explain behavior, validation, relevant issues, and limitations. Distinguish loopback network verification from physical multi-host testing; neither proves Spark compatibility.

## Security & Configuration

Do not commit credentials or generated query data. Keep DuckDB version and checksum changes explicit. Quote SQL paths with `sql_string()` and invoke worker processes without a shell.
