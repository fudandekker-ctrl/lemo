#pragma once
#include "cspark/plan/logical.hpp"
#include <string_view>

namespace cspark {
class DuckDBExecutor;
class FileIO;
// Reads one file footer via the executor's configured FileIO/HTTPFS. No row scan.
TableStatistics parquet_statistics(DuckDBExecutor &, const std::string &location);
// Footer-only ordered row-group metadata. Rejects a row total different from
// the already fixed source metadata; does not run a data scan. Returns no
// ranges when max_groups (at most 10000) is exceeded; zero skips collection.
std::vector<ParquetRowGroup> parquet_row_groups(DuckDBExecutor &, const std::string &location, uint64_t expected_rows, uint64_t max_groups = 10000);
std::vector<ParquetRowGroup> parquet_row_groups(const std::filesystem::path &file, uint64_t expected_rows, uint64_t max_groups = 10000);
// Local fixed-source footer collection with one shared metadata session and a
// source-wide retained-group budget. Requires file_statistics and no existing
// row-group hints; leaves the source unchanged on failure. Empty sources skip DB setup.
void collect_local_row_groups(TableDefinition &source, uint64_t max_groups = 10000);
// Optional local footer facts only; no data scan or implicit ANALYZE. Missing or
// incomplete metadata stays unknown. Existing provided values survive.
// The retained metadata-entry budget is source-wide and counts column chunks.
void collect_parquet_footer_statistics(TableDefinition &source, uint64_t max_entries = 10000,
                                      std::string_view source_name = {});
// Reads each local Parquet file's schema, rejects unsupported/mixed structures.
// Ordinal field IDs are query-local until a persistent catalog owns their identity.
TableDefinition discover_parquet_table(const std::vector<std::filesystem::path> &files, std::string_view source_name = {});
// Explicit deployment contract: identical immutable files exist at these absolute
// paths on every eligible Worker. Keep footer/range facts; bypass master downloads.
TableDefinition discover_shared_parquet_table(const std::vector<std::filesystem::path> &files, std::string_view source_name = {});
// Exact immutable object occurrences, inspected through FileIO. Read locations
// remain process-local; only canonical identities enter the returned plan.
// Collects the same optional column-footer facts as local discovery, with a
// source-wide column-chunk budget (at most 10000; zero skips column collection).
TableDefinition discover_object_parquet_table(const std::vector<std::string> &uris, const FileIO &io,
                                             uint64_t max_entries = 10000, std::string_view source_name = {});
} // namespace cspark
