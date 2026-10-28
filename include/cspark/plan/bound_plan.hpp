#pragma once
#include "cspark/plan/logical.hpp"
#include "cspark/protocol/local_plan.hpp"

namespace cspark {
// Public v1 is deliberately linear: Scan -> [Filter] -> Project or Aggregate.
// Field references are stable source IDs, never PG slots/OIDs or SQL fragments.
enum class BoundNodeKind { Scan, Filter, Project, Aggregate, AggregateSet };
enum class BoundExprKind { Column, Integer, Null, Compare, And, Or, IsNull, IsNotNull, Date, Decimal, Boolean, Text };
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
enum class BoundAggregateFunction { Sum, Count, CountStar, Min, Max };
struct PlanAggregate {
    BoundAggregateFunction function = BoundAggregateFunction::Sum;
    ColumnField field;
    std::optional<PlanExpression> argument;
};
struct BoundPlanNode {
    uint32_t id = 0;
    BoundNodeKind kind = BoundNodeKind::Scan;
    uint32_t input = 0;
    std::optional<PlanExpression> predicate;
    std::vector<PlanOutput> outputs;
    std::optional<PlanOutput> group = {};
    std::vector<PlanAggregate> aggregates = {};
    std::optional<PlanExpression> having = {};
};
// v6: compile-only scalar RHS and lexical parameter types; never a Task operator.
struct BoundScalarSubquery {
    uint32_t id = 0, root = 0;
    std::vector<DataType> parameters;
};
struct BoundOperatorGraph {
    std::vector<BoundRelation> sources;
    LocalPlan operators; // Typed operators; Input ports name fixed logical sources.
    // v5: query-local complete relation roots. Node identity is producer identity;
    // references remain ordinary Projects with independent output field IDs.
    std::vector<uint32_t> shared_roots = {};
    std::vector<BoundScalarSubquery> subqueries = {};
};
struct BoundPlan {
    uint32_t format_version = 1;
    uint32_t semantic_version = 1; // SQL 3VL; SUM -> DECIMAL(38,input scale), NULL if no values, overflow error.
    std::string source_name;
    std::optional<SourceSnapshot> snapshot;
    Schema source_schema;
    std::vector<BoundPlanNode> nodes;
    // v3 owns a relational query with source Schema/snapshot bindings only.
    // Files, object locations and statistics are resolved by master, not sent by PG.
    std::optional<LogicalPlan> relational = {};
    std::optional<BoundOperatorGraph> graph = {};
};
const std::vector<BoundRelation> *bound_relations(const BoundPlan &plan);
std::vector<BoundRelation> *bound_relations(BoundPlan &plan);
// Validate compile-only markers against their RHS scopes.
void validate_bound_subqueries(const BoundPlan &plan);
void validate_graph_bound_plan(const BoundPlan &plan);
std::string encode_graph_bound_plan(const BoundPlan &plan);
BoundPlan decode_graph_bound_plan(const std::string &wire);
BoundPlan source_binding(const std::string &name, const TableDefinition &table);
void validate_bound_plan(const BoundPlan &plan);
std::string encode_bound_plan(const BoundPlan &plan);
BoundPlan decode_bound_plan(const std::string &text);
BoundPlan read_bound_plan(const std::filesystem::path &path);
void validate_relational_bound_plan(const BoundPlan &plan);
std::string encode_relational_bound_plan(const BoundPlan &plan);
BoundPlan decode_relational_bound_plan(const std::string &text);
} // namespace cspark
