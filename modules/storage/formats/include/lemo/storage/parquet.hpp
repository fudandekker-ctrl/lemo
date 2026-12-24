#pragma once
#include "lemo/storage/format_metadata.hpp"
#include <string_view>

namespace lemo {
class DuckDBExecutor;
class FileIO;
// One footer, with exact file row/byte facts; no business-data scan.
TableStatistics parquet_statistics(DuckDBExecutor &, const std::string &location, uint64_t *group_count = nullptr);
// Enrich one validated file only. The caller owns the executor and the
// remaining column-chunk budget shared by the entire fixed scan.
void collect_parquet_file_columns(DuckDBExecutor &, const std::string &location, const LogicalSchema &,
                                  TableStatistics &file, uint64_t &remaining,
                                  std::vector<ParquetRowGroup> *groups = nullptr);
// Ordered footer facts; reject fixed-row mismatches and enforce the 10000-group budget.
std::vector<ParquetRowGroup> parquet_row_groups(DuckDBExecutor &, const std::string &location,
    uint64_t expected_rows, uint64_t max_groups = 10000);
std::vector<ParquetRowGroup> parquet_row_groups(const std::filesystem::path &, uint64_t expected_rows,
    uint64_t max_groups = 10000);
// Collection preserves unknown/provided evidence and updates the original caller fields.
void collect_parquet_row_groups(ParquetMetadataView, uint64_t max_groups = 10000);
void collect_parquet_metadata_statistics(ParquetMetadataView, uint64_t max_entries = 10000,
    std::string_view source_name = {});
// Preserve file occurrence multiplicity; inspect each immutable file only once.
ParquetSourceMetadata inspect_parquet_files(const std::vector<std::filesystem::path> &,
    std::string_view source_name = {});
ParquetSourceMetadata inspect_shared_parquet_files(const std::vector<std::filesystem::path> &,
    std::string_view source_name = {});
ParquetSourceMetadata inspect_parquet_objects(const std::vector<std::string> &, const FileIO &,
    uint64_t max_entries = 10000, std::string_view source_name = {});
} // namespace lemo
