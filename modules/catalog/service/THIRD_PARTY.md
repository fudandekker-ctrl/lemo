# Third-party implementation references and dependencies

- Apache iceberg-cpp `62c5c2f81b1d31622e343890b4cd0ba7d2a9eca9`: directly linked TableMetadata, SqlCatalog, scan, Append, Overwrite and Transaction implementations. Original LICENSE and NOTICE are in `licenses/` and remain in the downloaded source.
- Apache Doris `96abadcc8fd3887847b45ee3858e5e8e62907af8` (`3.0.8-rc02`): CatalogMgr management model. `catalog_manager.*` adapts stable ID/name dual indexes, reconstruction on reload, duplicate checks, serialized create/rename/drop and lifecycle ownership. C++ code is written for lemo SQLite persistence; Java FE/Env/logging/Tablet code is not linked or copied. Reference: https://github.com/apache/doris/blob/96abadcc8fd3887847b45ee3858e5e8e62907af8/fe/fe-core/src/main/java/org/apache/doris/datasource/CatalogMgr.java
- Apache Avro `3a207fa6e87c535b95eafca4cf5a6ef524d77df2`: checksum-pinned source, compiled C++ runtime; LICENSE/NOTICE in `licenses/`.
- Apache Arrow/Parquet 25.0.0: checksum-pinned official PyArrow wheel used as a C++ header/shared-library distribution. No Python interpreter, PyArrow module or Python process is used by the service at runtime. Per-platform wheel URLs/checksums are in [arrow-wheels.json](arrow-wheels.json); LICENSE/NOTICE in `licenses/` include bundled dependencies.

The [dependency preparation script](../../../scripts/bootstrap_iceberg.py) owns the source revisions and download checksum checks.

The [toolchain patch](iceberg_toolchain_patch.py) includes `<stdint.h>` for
the unqualified `uint8_t` in `string_util.h`. It keeps the pinned Iceberg
views and uses the standard `std::ranges::to` when available. For C++23 builds
whose standard library lacks that facility, a [private adapter](iceberg_ranges_internal.h)
collects the vectors, strings and hash containers used by those views. Both
files participate in the input receipt and dependency package identity.

SQLite, zlib, Snappy and zstd are resolved from the target toolchain/system. Resolved versions and artifact hashes must be recorded with validation; Linux runtime and physical multi-host operation require separate verification. This build does not upgrade DuckDB or PostgreSQL.
