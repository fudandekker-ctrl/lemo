#pragma once
#include "cspark/plan/logical.hpp"
#include "cspark/protocol/local_plan.hpp"
namespace cspark {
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
// Owned query semantics handed to the fixed Binder; no legacy graph or source binding.
struct NativeQuery {
    uint32_t format_version = 3;
    uint32_t semantic_version = 1;
    std::optional<LogicalPlan> relational;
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
void validate_native_query(const NativeQuery &);
std::string encode_native_query(const NativeQuery &);
NativeQuery decode_native_query(const std::string &);
NativeQuery read_native_query(const std::filesystem::path &);
void validate_native_composition(const NativeQuery &);
std::string encode_native_composition(const NativeQuery &);
NativeQuery decode_native_composition(const std::string &, bool analysis_only = false);
void validate_native_values(const NativeQuery &);
std::string encode_native_values(const NativeQuery &);
NativeQuery decode_native_values(const std::string &);
inline const std::vector<BoundRelation> *bound_relations(const NativeQuery &query) {
    return query.relational ? &query.relational->relations : nullptr;
}
inline std::vector<BoundRelation> *bound_relations(NativeQuery &query) {
    return query.relational ? &query.relational->relations : nullptr;
}
} // namespace cspark
