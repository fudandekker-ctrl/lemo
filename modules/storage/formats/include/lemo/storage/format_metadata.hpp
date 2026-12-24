#pragma once
#include "lemo/common/statistics.hpp"
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace lemo {
// Diagnostic facts for a complete flat integral column chunk. The enclosing
// file and row group own the identity and coverage of these counts.
struct ParquetGroupDistinct {
    uint32_t field_id;
    LogicalType type;
    uint64_t nulls, distinct;
    std::optional<int64_t> minimum = {}, maximum = {};
};
struct ParquetRowGroup {
    uint64_t row_start = 0;
    uint64_t rows = 0;
    uint64_t compressed_bytes = 0;
    std::vector<ParquetGroupDistinct> distinct = {};
};
// Owned format facts, independent of query scopes, snapshots and execution plans.
struct ParquetSourceMetadata {
    std::vector<std::filesystem::path> files;
    std::vector<std::string> object_uris;
    bool empty_source = false;
    LogicalSchema schema;
    std::optional<TableStatistics> statistics;
    std::map<std::string, TableStatistics> file_statistics;
    std::map<std::string, std::vector<ParquetRowGroup>> file_row_groups;
};
// Call-local view: collection updates the caller's original metadata in place.
// Never retained by a provider or runtime object.
struct ParquetMetadataView {
    const std::vector<std::filesystem::path> &files;
    const std::vector<std::string> &object_uris;
    bool empty_source;
    const LogicalSchema &schema;
    std::optional<TableStatistics> &statistics;
    std::map<std::string, TableStatistics> &file_statistics;
    std::map<std::string, std::vector<ParquetRowGroup>> &file_row_groups;
};
inline ParquetMetadataView parquet_metadata_view(ParquetSourceMetadata &source) {
    return {source.files, source.object_uris, source.empty_source, source.schema,
        source.statistics, source.file_statistics, source.file_row_groups};
}
} // namespace lemo
