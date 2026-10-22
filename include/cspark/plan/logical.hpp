#pragma once
#include "cspark/common/expression.hpp"
#include "cspark/plan/plan.hpp"
#include <filesystem>
#include <map>
#include <optional>

namespace cspark {
struct TableStatistics {
    uint64_t rows = 0;
    uint64_t data_bytes = 0; // Stored Parquet bytes, not decoded or hash-table memory.
};
struct TableDefinition {
    std::vector<std::filesystem::path> files;
    std::vector<std::string> object_uris;
    bool empty_source = false;
    Schema schema = raw_schema();
    std::optional<SourceSnapshot> snapshot;
    std::optional<TableStatistics> statistics;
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
enum class AggregateFunction { None, Sum, Count };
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
ExecutionPlan lower_logical_plan(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);
} // namespace cspark
