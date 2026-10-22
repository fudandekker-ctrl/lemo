# P01 real PostgreSQL planner experiment

Run from the repository root (Python 3.9+, C compiler, make, tar, bison/flex):

```sh
python3 experiments/pg_frontend/run.py
```

The first run downloads and checks PostgreSQL **17.4**, builds it in `.deps/p01/` with `--without-icu --without-readline --without-zlib`, compiles the C extension in a fresh `runs/p01/run-*/extension`, initializes a new database, starts PG with a private Unix socket and no TCP listener, validates exports, and stops that database in `finally`. It never searches for or connects to an existing database. Repeating the command uses the checked dependency installation but creates fresh database/build/output directories. `--deps PATH`, `--run-dir PATH` (fresh), and `--prepare-only` are supported. Runtime logs and machine-readable `result.json` remain under runs. Failures exit nonzero; inspect configure/build/install logs for environment preparation and extension-build/postgres logs for compiler/server failures.

Source: https://ftp.postgresql.org/pub/source/v17.4/postgresql-17.4.tar.bz2

SHA-256: `c4605b73fea11963406699f949b966e5d173a7ee0ccaef8938dec0ca8a995fe7` (official adjacent `.sha256`). This experiment pins an old release for reproducibility; it is a private local experiment, not a production deployment recommendation.

## What is actually reused

`cspark_export(text)` runs **pg_parse_query → pg_analyze_and_rewrite_fixedparams → pg_plan_query** inside the PG backend. It checks analyzed, bound expressions before optimization, then walks the actual `PlannedStmt`, `SeqScan`, `Agg`, and expression structures. It does not parse EXPLAIN text or deparse expressions. EXPLAIN JSON is saved only as independent evidence. PG's ordinary single-node cost model and ANALYZE statistics choose the plan; network costs and distributed properties are absent.

The fixture maps `orders-fixture / revision 7` to `p01.catalog_orders`, with stable field identities, names, types and nullability in `fixtures/catalog.json`. Only this mapping is accepted. It simulates Catalog input; no production Catalog connection or concurrent revision protocol exists. The database uses C locale/UTF-8 and builtin pg_catalog operator and aggregate identities. External JSON exports contain no OID, PG pointer, or backend layout. Required scan fields conservatively retain all five fixture fields, including filter-only dependencies; pruning is deferred.

Supported format version 1 is a project or plain SUM aggregate over one sequential scan, with optional SQL three-valued comparison/boolean/IS NULL filters. Types are int32/int64/text/boolean/date; int32 SUM produces int64, int64 SUM produces PG unbounded exact numeric. Nullable outputs conservatively use true, including NOT NULL source columns; SUM ignores NULL and returns NULL for empty/all-null inputs. This is an explicit PG numeric semantic boundary, **not** a claim of DuckDB DECIMAL equivalence. Decimal SUM input, functions, other aggregates, joins, grouping, sorting, limits, CTEs and unknown expressions/types/plan nodes are rejected. OUTER_VAR aggregate child slots are resolved through the scan targetlist into stable field IDs.

`validate.py` validates experiment JSON independently of PG and rejects unknown versions, relation/expression/type nodes, invalid column/type bindings, unexpected properties including OIDs, malformed SUM outputs, and missing scan dependencies. `fixtures/filter_plan.json` is a checked-in semantic export; live output must match it. Each passing query is compiled twice and compared, and each invocation reinitializes the private database. The driver separately checks PG empty/all-null SUM results; it does not execute the exported plan or compare DuckDB/distributed results.

No production headers, plan/task/network protocol, root build, or compile_sql entry point is changed. Before production integration, agree a public typed plan/semantic contract, fixed snapshot mapping and capability validation; resolve numeric overflow/precision, collation, distributed cost/search, and runtime execution separately.
