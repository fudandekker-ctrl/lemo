#pragma once
#include "cspark/logical.hpp"

namespace cspark {
// Public v1 is deliberately linear: Scan -> [Filter] -> Project or Aggregate.
// Field references are stable source IDs, never PG slots/OIDs or SQL fragments.
enum class BoundNodeKind { Scan, Filter, Project, Aggregate };
enum class BoundExprKind { Column, Integer, Null, Compare, And, Or, IsNull, IsNotNull, Date };
struct PlanExpression {
    BoundExprKind kind = BoundExprKind::Column;
    DataType type;
    uint32_t field_id = 0;
    std::string value;
    std::vector<PlanExpression> children;
};
struct PlanOutput {
    ColumnField field;
    PlanExpression expression; // Aggregate v1: exactly one SUM argument.
};
struct BoundPlanNode {
    uint32_t id = 0;
    BoundNodeKind kind = BoundNodeKind::Scan;
    uint32_t input = 0;
    std::optional<PlanExpression> predicate;
    std::vector<PlanOutput> outputs;
};
struct BoundPlan {
    uint32_t format_version = 1;
    uint32_t semantic_version = 1; // SQL 3VL; SUM -> DECIMAL(38,0), NULL if no values, overflow error.
    std::string source_name;
    std::optional<SourceSnapshot> snapshot;
    Schema source_schema;
    std::vector<BoundPlanNode> nodes;
};
void validate_bound_plan(const BoundPlan &plan);
std::string encode_bound_plan(const BoundPlan &plan);
BoundPlan decode_bound_plan(const std::string &text);
BoundPlan read_bound_plan(const std::filesystem::path &path);
// Source resolution belongs to the caller. Exact snapshot/schema checks precede lowering.
ExecutionPlan lower_bound_plan(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2);
} // namespace cspark
