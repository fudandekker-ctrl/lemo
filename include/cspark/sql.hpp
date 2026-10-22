#pragma once
#include "cspark/logical.hpp"

namespace cspark {
// PostgreSQL syntax -> owned, typed relational plan. No PG pointers escape.
struct BoundInsert {
    std::string target_table;
    Schema target_schema;
    SourceSnapshot target_snapshot;
    LogicalPlan input;
    // For each target column, its ordinal in the SELECT output (positional SQL mapping).
    std::vector<size_t> input_ordinals;
};
// INSERT INTO pinned_table [(all target columns)] SELECT ... . Exact types;
// required constraints are enforced on Worker output, not inferred from filters.
BoundInsert bind_insert_sql(const std::string &sql, const TableCatalog &tables);
struct InsertPlan {
    std::string target_table;
    Schema target_schema;
    SourceSnapshot target_snapshot;
    ExecutionPlan execution;
};
InsertPlan compile_insert_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);
LogicalPlan bind_sql(const std::string &sql, const TableCatalog &tables);
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);
} // namespace cspark
