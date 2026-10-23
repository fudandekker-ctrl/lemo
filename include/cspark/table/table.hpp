#pragma once
#include "cspark/plan/logical.hpp"

namespace cspark {
class DuckDBExecutor;
// Reads one file footer via the executor's configured FileIO/HTTPFS. No row scan.
TableStatistics parquet_statistics(DuckDBExecutor &, const std::string &location);
// Footer-only ordered row-group metadata. Rejects a row total different from
// the already fixed source metadata; does not run a data scan.
std::vector<ParquetRowGroup> parquet_row_groups(DuckDBExecutor &, const std::string &location, uint64_t expected_rows);
std::vector<ParquetRowGroup> parquet_row_groups(const std::filesystem::path &file, uint64_t expected_rows);
void add_statistics(TableStatistics &total, const TableStatistics &file);

// Reads each local Parquet file's schema, rejects unsupported/mixed structures.
// Ordinal field IDs are query-local until a persistent catalog owns their identity.
TableDefinition discover_parquet_table(const std::vector<std::filesystem::path> &files);
} // namespace cspark
