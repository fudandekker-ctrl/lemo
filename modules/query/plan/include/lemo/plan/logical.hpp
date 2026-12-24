#pragma once
#include "lemo/common/expression.hpp"
#include "lemo/common/source_snapshot.hpp"
#include "lemo/common/statistics.hpp"
#include "lemo/common/ndv.hpp"
#include "lemo/storage/format_metadata.hpp"
#include <filesystem>
#include <functional>
#include <set>
#include <map>
#include <memory>
#include <optional>

namespace lemo {
// Request-local diagnostic input. Never serialized or promoted to column facts.
struct FileGroupObservation {
    NdvEstimate ndv;
    uint64_t rows, nulls;
    std::string hll_p10 = {};
};
struct TableDefinition {
    std::vector<std::filesystem::path> files;
    std::vector<std::string> object_uris;
    bool empty_source = false;
    StorageSchema parquet_read_schema = {}; // Empty retains strict physical matching.
    LogicalSchema schema;
    std::optional<SourceSnapshot> snapshot;
    std::optional<TableStatistics> statistics;
    // Planning estimate for this pinned Iceberg file bag, before residual filters.
    // Kept separate from analyzed table and column facts.
    std::optional<uint64_t> selected_file_rows;
    // Fixed-source adapter metadata, keyed by canonical local path/object URI.
    // Planning hints only; never substitutes for snapshot/version validation.
    std::map<std::string, TableStatistics> file_statistics;
    // Ordered footer row groups for files eligible for range planning.
    std::map<std::string, std::vector<ParquetRowGroup>> file_row_groups;
    std::map<std::string, FileGroupObservation> observed_file_groups;
    TableDefinition() = default;
    TableDefinition(std::vector<std::filesystem::path> inputs, LogicalSchema columns)
        : files(std::move(inputs)), schema(std::move(columns)) {}
};
// Identifies excluded files from retained partition values of one pinned scan.
struct PartitionFileSelector {
    using FileValues = std::map<std::string, std::optional<int64_t>>;
    uint32_t field_id;
    std::function<std::set<std::string>(const std::set<int64_t> &)> exclude;
    std::optional<SourceSnapshot> snapshot;
    std::shared_ptr<const FileValues> file_values = {};
};
using PartitionFileSelectors = std::map<std::pair<std::string,std::string>, PartitionFileSelector>;
using TableCatalog = std::map<std::string, TableDefinition>;
struct BoundRelation {
    uint32_t id;
    std::string table;
    std::string alias;
    TableDefinition definition;
};
struct BoundProjection {
    std::string name;
    Expression expression;
};
// Global fixed-source descriptors. Executable relations,
// expressions and operators live exclusively in NativeQueryBlock.
struct LogicalPlan {
    std::vector<BoundRelation> relations;
};
enum class JoinStrategy { Shuffle, BroadcastRight, Auto };
} // namespace lemo
