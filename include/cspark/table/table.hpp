#pragma once
#include "cspark/plan/logical.hpp"

namespace cspark {
class DuckDBExecutor;
// Reads one file footer via the executor's configured FileIO/HTTPFS. No row scan.
TableStatistics parquet_statistics(DuckDBExecutor &, const std::string &location);
void add_statistics(TableStatistics &total, const TableStatistics &file);

// Reads each local Parquet file's schema, rejects unsupported/mixed structures.
// Ordinal field IDs are query-local until a persistent catalog owns their identity.
TableDefinition discover_parquet_table(const std::vector<std::filesystem::path> &files);
} // namespace cspark
