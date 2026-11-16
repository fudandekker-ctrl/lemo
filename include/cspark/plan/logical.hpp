#pragma once
#include "cspark/common/expression.hpp"
#include "cspark/common/source_snapshot.hpp"
#include "cspark/common/statistics.hpp"
#include <filesystem>
#include <functional>
#include <set>
#include <map>
#include <optional>

namespace cspark {
struct ParquetRowGroup {
    uint64_t row_start = 0;
    uint64_t rows = 0;
    uint64_t compressed_bytes = 0;
};
struct TableDefinition {
    std::vector<std::filesystem::path> files;
    std::vector<std::string> object_uris;
    bool empty_source = false;
    Schema parquet_read_schema = {}; // Empty retains strict physical matching.
    Schema schema;
    std::optional<SourceSnapshot> snapshot;
    std::optional<TableStatistics> statistics;
    // Fixed-source adapter metadata, keyed by canonical local path/object URI.
    // Planning hints only; never substitutes for snapshot/version validation.
    std::map<std::string, TableStatistics> file_statistics;
    // Ordered footer row groups for files eligible for range planning.
    std::map<std::string, std::vector<ParquetRowGroup>> file_row_groups;
    TableDefinition() = default;
    TableDefinition(std::vector<std::filesystem::path> inputs, Schema columns)
        : files(std::move(inputs)), schema(std::move(columns)) {}
};
// Identifies excluded files from retained partition values of one pinned scan.
struct PartitionFileSelector {
    uint32_t field_id;
    std::function<std::set<std::string>(const std::set<int64_t> &)> exclude;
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
} // namespace cspark
