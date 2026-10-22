# Repository Guidelines

## Project Structure & Module Organization

`cspark` is a C++17 execution prototype embedding DuckDB. Source modules and public headers mirror each other in `src/<module>/` and `include/cspark/<module>/`: `common` owns types/expressions, `frontend` owns the sole real-PG SQL bridge, `plan` owns typed plans and lowering, `executor` wraps DuckDB, `runtime` owns tasks/workers/scheduling, `catalog` owns metadata and RPC, `table` owns scans/table formats, `storage` owns object access/publication, `transaction` owns append/recovery, and `cli` provides the executable. Each has an explicit CMake target; frontend must not be linked into workers or Catalog. Tests mirror their owning modules in `tests/<module>/`, live PG glue in `tools/pg_frontend/`, console in `tools/console/`, protocol documentation in `docs/`, and dependency installation in `scripts/`. `.deps/`, `build/`, and `runs/` contain ignored generated files. Historical delivery cards may reference pre-move paths.

## Build, Test, and Development Commands

Run these commands from the repository root:

```sh
python3 scripts/bootstrap_duckdb.py
python3 scripts/bootstrap_pg.py
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
./build/cspark self-test runs/demo
```

Bootstrap installs checksum-pinned DuckDB v1.4.3 for macOS or Linux amd64/arm64; Ubuntu 24.04 ARM64 VM build and tests are verified; Linux amd64 and physical multi-host runtime remain unverified. The unified frontend requires checksum-pinned PostgreSQL 17.4 and Python at runtime. The parser-only frontend is removed; single-table queries are supported, while Join, DECIMAL sources/arithmetic and INSERT SELECT explicitly reject. Install SQLite development headers/library for the Catalog target. CMake builds the library, executable, and tests. CTest runs executor, multiprocess aggregation, and network join checks; the demonstration retains generated Parquet files. See `README.md` for custom inputs and platform limitations.

## Coding Style & Naming Conventions

Start with `docs/design/README.md`, the single authoritative architecture document. It defines confirmed responsibilities, abstractions, current implementation gaps, and handoff rules. `docs/work-items/README.md` indexes historical deliveries and verification; completed cards do not authorize or define new work. Follow the user-assigned slice and relevant current protocol documents, respect file ownership, and distinguish target design, implementation, and verification. Update the standard design rather than introducing parallel architecture drafts.

Use four-space indentation and C++17. Use `snake_case` for functions and variables, `PascalCase` for classes, and trailing underscores for private members. Wrap DuckDB handles with RAII. Compiler warnings include `-Wall -Wextra -Wpedantic`; no standalone formatter or linter is configured. Keep changes focused on one behavior.

## Testing Guidelines

CTest is the test runner; no coverage percentage is required. Use `-R '^executor$'`, `-R '^task_protocol$'`, `-R '^scheduler_retry$'`, or `-R '^network_cluster$'` for focused checks. Finish code, documentation, and environment checks before one final scope-appropriate full regression. Separate bootstrap failures from test failures. Cover NULL handling, precision, task publication, attempt selection, malformed protocols, cancellation, and real worker failures. Keep fault injection inside test workers. Extend existing tests instead of duplicating implementation details.

## Commit & Pull Request Guidelines

Use imperative commit subjects such as `Add file shuffle aggregation`; the initial Git baseline has no older commit convention to preserve. Keep commits focused on complete changes. Pull requests should explain behavior, validation, relevant issues, and limitations. Distinguish loopback network verification from physical multi-host testing; neither proves Spark compatibility.

## Security & Configuration

Do not commit credentials or generated query data. Keep DuckDB version and checksum changes explicit. Quote SQL paths with `sql_string()` and invoke worker processes without a shell.
