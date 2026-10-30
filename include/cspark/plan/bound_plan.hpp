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
enum class BoundSubqueryKind { Scalar, Exists, Any, All, TrueOnly };
// Compile-only RHS and lexical parameter types; never a Task operator.
struct BoundScalarSubquery {
    uint32_t id = 0, root = 0;
    std::vector<DataType> parameters;
    BoundSubqueryKind kind = BoundSubqueryKind::Scalar; // v7 permits independent producers.
};
// Compile-only Unique: keys and order address stable fields of the input
// to the owning Project. Master chooses grouping or complete-row selection.
struct BoundUniqueOrder {
    uint32_t field = 0;
    bool descending = false, nulls_first = false;
};
struct BoundUnique {
    uint32_t node = 0;
    std::vector<uint32_t> keys;
    std::vector<BoundUniqueOrder> order;
};
struct BoundSharedScope {
    uint32_t root = 0, scope = 0;
};
struct BoundSlice {
    uint32_t node = 0;
    std::optional<Expression> limit, offset;
    bool with_ties = false;
};
struct BoundBlockingDemand {
    uint32_t node=0;
    bool complete=false;
};
struct BoundAggregateDemand {
    uint32_t node = 0;
    std::vector<uint32_t> transitions;
};
struct BoundAggregatePassthrough {
    uint32_t node = 0;
    Expression expression;
    ColumnField field;
    bool global = false; // PG AGG_PLAIN; zero visible keys alone is not this proof.
};
struct BoundProjectSet {
    uint32_t node = 0;
    ColumnField output_field;
    Expression start, end, step;
};
struct BoundAggregateFilter {
    uint32_t node = 0, index = 0;
    Expression predicate;
};
struct BoundAggregateCardinality {
    uint32_t node = 0;
    ColumnField field;
};
struct BoundOperatorGraph {
    std::vector<BoundRelation> sources;
    LocalPlan operators; // Typed operators; Input ports name fixed logical sources.
    // v5: query-local complete relation roots. Node identity is producer identity;
    // references remain ordinary Projects with independent output field IDs.
    std::vector<uint32_t> shared_roots = {};
    std::vector<BoundScalarSubquery> subqueries = {};
    std::vector<BoundUnique> uniques = {}; // v7: not a Worker operation.
    std::vector<BoundSharedScope> shared_scopes = {};
    std::vector<BoundSlice> slices = {};
    std::vector<BoundAggregateDemand> aggregate_demands = {};
    std::vector<BoundBlockingDemand> blocking_demands = {};
    std::vector<BoundAggregatePassthrough> aggregate_passthroughs = {};
    std::vector<BoundProjectSet> project_sets = {};
    std::vector<BoundAggregateFilter> aggregate_filters = {};
    std::vector<BoundAggregateCardinality> empty_aggregates = {};
};
enum class NativeJoinKind { Inner, Left, Right, Full };
struct NativeJoinNode {
    uint32_t source = 0, left = 0, right = 0; // 1-based relation/node IDs; postorder tree.
    NativeJoinKind kind = NativeJoinKind::Inner;
    Expression condition;
};
struct NativeQueryOrder {
    Expression expression;
    bool descending = false, nulls_first = false;
};
enum class NativeWindowBoundary { UnboundedPreceding, Preceding, CurrentRow, Following, UnboundedFollowing };
enum class NativeWindowFrameUnit { Rows, Range, Groups };
enum class NativeWindowExclusion { NoOthers, CurrentRow, Group, Ties };
struct NativeQueryWindow {
    std::string function;
    DataType type;
    std::vector<Expression> arguments, partitions;
    std::vector<NativeQueryOrder> order;
    NativeWindowBoundary start = NativeWindowBoundary::UnboundedPreceding;
    NativeWindowBoundary end = NativeWindowBoundary::CurrentRow;
    uint64_t start_offset = 0, end_offset = 0;
    NativeWindowFrameUnit frame_unit = NativeWindowFrameUnit::Rows;
    NativeWindowExclusion exclusion = NativeWindowExclusion::NoOthers;
    Expression filter;
    Expression start_expression, end_expression;
    std::optional<LocalCalendarOffset> start_calendar, end_calendar;
};
struct NativeQueryAggregate {
    std::string function;
    DataType type;
    std::vector<Expression> arguments;
    bool distinct = false;
    Expression filter;
};
enum class NativeQueryKind { Select, UnionAll, UnionDistinct, IntersectDistinct, IntersectAll, ExceptDistinct, ExceptAll };
struct NativeQueryGenerator {
    DataType type;
    Expression start, end, step;
    bool ordinality = false;
};
enum class NativeQueryProjectSetPhase { BeforeGroup, BeforeWindow, AfterWindow, AfterOrder };
struct NativeQueryProjectSet {
    NativeQueryGenerator generator;
    NativeQueryProjectSetPhase phase = NativeQueryProjectSetPhase::AfterWindow;
};
enum class NativeQueryInputKind { Existing, Values, IntegerSeries };
struct NativeQueryInput {
    uint32_t source = 0, query = 0;
    std::string alias;
    Schema schema;
    NativeQueryInputKind kind = NativeQueryInputKind::Existing;
    std::vector<std::vector<Expression>> rows;
    std::vector<uint32_t> infer_numeric_columns;
    std::optional<NativeQueryGenerator> generator;
};
enum class NativeQuerySubqueryKind { Scalar, Exists, Any, All };
struct NativeQuerySubquery {
    NativeQuerySubqueryKind kind = NativeQuerySubqueryKind::Scalar;
    uint32_t query = 0;
    Expression test; // Original quantified row predicate, including SQL three-valued logic.
};
struct NativeQueryBlock {
    NativeQueryKind kind = NativeQueryKind::Select;
    uint32_t left = 0, right = 0;
    std::vector<NativeQueryInput> inputs;
    std::vector<NativeJoinNode> joins;
    uint32_t join_root = 0;
    std::vector<BoundProjection> projections;
    Schema output_schema;
    Expression filter, having;
    std::vector<Expression> groups;
    bool aggregation = false, distinct = false, materialized = false;
    std::vector<NativeQueryOrder> order;
    bool has_slice = false;
    std::optional<uint64_t> limit;
    uint64_t offset = 0;
    std::vector<NativeQueryWindow> windows;
    std::vector<NativeQueryAggregate> aggregates;
    std::vector<std::vector<uint32_t>> grouping_sets; // Ordered sets of zero-based group expression positions; duplicates are meaningful.
    std::vector<Expression> distinct_on; // Expression keys, never output ordinals.
    uint32_t parent = 0; // Lexical query scope, zero at the root.
    std::vector<NativeQuerySubquery> subqueries;
    std::optional<NativeQueryProjectSet> project_set;
    bool with_ties = false; // Query23: FETCH boundary peers after complete ORDER domain.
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
    // Transitional Query-value carrier: master binds DuckDB QueryNode, never old LP lowering.
    bool native_analysis_only = false; // Metadata templates never enter executable readers or submission.
    bool native_query = false;
    uint32_t native_query_version = 1;
    NativeJoinKind native_join_kind = NativeJoinKind::Inner;
    std::vector<NativeJoinNode> native_joins;
    uint32_t native_join_root = 0;
    std::vector<NativeQueryBlock> native_blocks;
    uint32_t native_root = 0;
    bool native_aggregation = false;
    std::vector<Expression> native_groups;
    Expression native_having;
    std::vector<NativeQueryOrder> native_order;
    bool native_has_slice = false;
    std::optional<uint64_t> native_limit;
    uint64_t native_offset = 0;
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
void validate_native_composition(const BoundPlan &plan);
std::string encode_native_composition(const BoundPlan &plan);
BoundPlan decode_native_composition(const std::string &wire, bool analysis_only = false);
void validate_relational_bound_plan(const BoundPlan &plan);
std::string encode_relational_bound_plan(const BoundPlan &plan);
BoundPlan decode_relational_bound_plan(const std::string &text);
} // namespace cspark
