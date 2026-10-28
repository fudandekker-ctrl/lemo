#pragma once
#include "cspark/common/expression.hpp"
#include "cspark/common/source_snapshot.hpp"
#include <filesystem>
#include <map>
#include <optional>

namespace cspark {
enum class StatisticsOrigin { Unknown, Provided, ParquetFooter, FullScan, Derived, TypeModel };
enum class StatisticsUnavailable { None, NotCollected, NotInMetadata, RequiresScan, UnsupportedType,
    UnsupportedSource, UnsupportedValue, IncompleteMetadata, InvalidMetadata, BudgetExceeded, NoNonNullValues, NotApplicable, MissingInput, Overflow };
struct StatisticsEvidence {
    StatisticsOrigin origin = StatisticsOrigin::Unknown;
    StatisticsUnavailable unavailable = StatisticsUnavailable::NotCollected;
};
// Whole fixed-source bag statistics. Counts exclude NULL from distinct_count;
// average_width is non-NULL VARCHAR UTF-8 / BLOB payload bytes, not file or RAM size.
struct CommonValueFrequency {
    int64_t value = 0;
    uint64_t count = 0;
};
inline bool statistics_frequency_type(DataType type) {
    return type.kind==TypeKind::TinyInt || type.kind==TypeKind::SmallInt ||
        type.kind==TypeKind::Integer || type.kind==TypeKind::BigInt;
}
constexpr size_t max_common_values = 16, max_frequency_columns = 16;
struct ColumnStatistics {
    DataType type;
    std::optional<uint64_t> distinct_count;
    std::optional<uint64_t> null_count;
    std::optional<double> average_width;
    // Non-NULL domain; DATE uses days since 1970-01-01. No floating conversion.
    std::optional<int64_t> minimum = {}, maximum = {};
    bool range_exact = true;
    StatisticsEvidence ndv_evidence = {}, null_evidence = {}, width_evidence = {}, range_evidence = {};
    // Exact counts over this fixed source bag; absent means not collected.
    std::optional<std::vector<CommonValueFrequency>> common_values = {};
    StatisticsEvidence frequency_evidence = {};
};
inline bool statistics_range_type(DataType type) {
    switch (type.kind) {
    case TypeKind::TinyInt: case TypeKind::SmallInt: case TypeKind::Integer: case TypeKind::BigInt:
    case TypeKind::UTinyInt: case TypeKind::USmallInt: case TypeKind::UInteger: case TypeKind::Date: return true;
    default: return false;
    }
}
inline bool statistics_valid_range(DataType type,int64_t low,int64_t high) {
    if(!statistics_range_type(type) || low>high)return false;
    switch(type.kind) {
    case TypeKind::TinyInt:return low>=INT8_MIN && high<=INT8_MAX;
    case TypeKind::SmallInt:return low>=INT16_MIN && high<=INT16_MAX;
    case TypeKind::Integer:return low>=INT32_MIN && high<=INT32_MAX;
    case TypeKind::Date:return low> -INT32_MAX && high<INT32_MAX;
    case TypeKind::UTinyInt:return low>=0 && high<=UINT8_MAX;
    case TypeKind::USmallInt:return low>=0 && high<=UINT16_MAX;
    case TypeKind::UInteger:return low>=0 && uint64_t(high)<=UINT32_MAX;
    default:return true;
    }
}
struct TableStatistics {
    uint64_t rows = 0;
    uint64_t data_bytes = 0; // Stored Parquet bytes, not decoded or hash-table memory.
    std::map<uint32_t, ColumnStatistics> columns = {};
    StatisticsEvidence column_evidence = {};
    bool rows_known = true, data_bytes_known = true; // Zero remains a known value unless explicitly unavailable.
};
struct ParquetRowGroup {
    uint64_t row_start = 0;
    uint64_t rows = 0;
    uint64_t compressed_bytes = 0;
};
struct TableDefinition {
    std::vector<std::filesystem::path> files;
    std::vector<std::string> object_uris;
    bool empty_source = false;
    Schema schema = raw_schema();
    std::optional<SourceSnapshot> snapshot;
    std::optional<TableStatistics> statistics;
    // Fixed-source adapter metadata, keyed by canonical local path/object URI.
    // Planning hints only; never substitutes for snapshot/version validation.
    std::map<std::string, TableStatistics> file_statistics;
    // Ordered footer row groups for files eligible for range planning.
    std::map<std::string, std::vector<ParquetRowGroup>> file_row_groups;
    TableDefinition() = default;
    TableDefinition(std::initializer_list<std::filesystem::path> inputs) : files(inputs) {}
    TableDefinition(std::vector<std::filesystem::path> inputs, Schema columns = raw_schema())
        : files(std::move(inputs)), schema(std::move(columns)) {}
};
using TableCatalog = std::map<std::string, TableDefinition>;
struct BoundRelation {
    uint32_t id;
    std::string table;
    std::string alias;
    TableDefinition definition;
};
enum class AggregateFunction { None, Sum, Count, Min, Max };
struct BoundProjection {
    std::string name;
    Expression expression; // Column argument; null only for COUNT(*).
    AggregateFunction aggregate = AggregateFunction::None;
};
// Relational SELECT scope, independent of PG AST, DuckDB SQL and task placement.
// Order: sources -> optional inner join -> filter -> aggregate/group -> projection.
struct LogicalPlan {
    std::vector<BoundRelation> relations;
    Expression join_condition;
    Expression filter;
    Expression group_key;
    std::vector<BoundProjection> projections;
    Schema output_schema;
};
void validate_logical_plan(const LogicalPlan &plan);
std::string describe_logical_plan(const LogicalPlan &plan);
enum class JoinStrategy { Shuffle, BroadcastRight, Auto };
} // namespace cspark
