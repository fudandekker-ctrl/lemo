#pragma once

#include "cspark/common/expression.hpp"
#include <optional>
#include <utility>

namespace cspark {
// A fragment is independent of files, Attempts and placement. Column references
// use the child ordinal as relation_id and the child's stable field ID.
enum class LocalNodeKind { Input, Filter, Project, Aggregate, InnerJoin, UnionAll, Sort, Limit, NestedLoopJoin, LeftJoin, RightJoin, FullJoin, LeftAntiJoin, RightAntiJoin, Intersect, IntersectAll, Except, ExceptAll, WindowAggregate, WindowRank, WindowRows, WindowRange, WindowDenseRank, WindowRowNumber, GroupingSets, ScalarSubquery, LeftSemiJoin, LeftMarkJoin, LocalTopK, Empty, PartitionSort, WindowPercentRank, WindowCumeDist, Values, IntegerSeries };
inline bool is_ranking_node(LocalNodeKind kind) {
    return kind==LocalNodeKind::WindowRank || kind==LocalNodeKind::WindowDenseRank || kind==LocalNodeKind::WindowRowNumber ||
        kind==LocalNodeKind::WindowPercentRank || kind==LocalNodeKind::WindowCumeDist;
}
inline bool is_window_node(LocalNodeKind kind) {
    return kind==LocalNodeKind::WindowAggregate || is_ranking_node(kind) ||
        kind==LocalNodeKind::WindowRows || kind==LocalNodeKind::WindowRange;
}
inline DataType ranking_type(LocalNodeKind kind) {
    return {kind==LocalNodeKind::WindowPercentRank || kind==LocalNodeKind::WindowCumeDist?TypeKind::Double:TypeKind::BigInt};
}
enum class OperatorScope { Source, Partition, Keyed, Global };
struct OperatorContract {
    const char *name;
    uint32_t min_children, max_children;
    OperatorScope scope;
};
OperatorContract operator_contract(LocalNodeKind kind);
std::optional<std::pair<Expression,Expression>> equi_join_keys(const Expression &predicate);
struct LocalSortKey {
    Expression expression;
    bool descending = false, nulls_first = false;
};
enum class LocalAggregateKind { Sum, Count, CountStar, Min, Max, StddevSamp, Average, VarianceSamp, VariancePop, StddevPop, CovarianceSamp, CovariancePop, Correlation, RegressionAvgX, RegressionAvgY };
struct LocalInputPort {
    uint32_t id = 0;
    Schema schema;
};
struct LocalAggregate {
    LocalAggregateKind kind = LocalAggregateKind::Sum;
    std::optional<Expression> argument;
    bool distinct = false; // v3 COUNT(expression); v17 extends to other argument aggregates.
    std::vector<Expression> arguments = {}; // v31 Count, v33 covariance, v34 correlation pairs; exclusive with argument.
};
bool supports_partial_merge(const LocalAggregate &aggregate);
enum class LocalWindowExclusion { NoOthers, CurrentRow, Group, Ties };
enum class LocalWindowBoundary { UnboundedPreceding, Preceding, CurrentRow, Following, UnboundedFollowing };
struct LocalRowsFrame {
    LocalWindowBoundary start=LocalWindowBoundary::UnboundedPreceding, end=LocalWindowBoundary::CurrentRow;
    uint64_t start_offset=0, end_offset=0;
    bool groups=false; // v48: offsets count peer groups instead of rows.
    std::optional<Expression> start_expression={},end_expression={}; // v65: initialization-time integer offsets.
};
struct LocalCalendarOffset {
    int32_t months=0,days=0;
    int64_t micros=0;
    int32_t infinity=0; // -1, 0, +1; finite components are zero for infinities.
    // v64: 0 literal, 1 NULL, 2 add, 3 subtract, 4 negate, 5 scale, 6 divide.
    uint32_t operation=0;
    std::vector<LocalCalendarOffset> arguments={};
    std::optional<Expression> factor={};
};
struct LocalRangeFrame {
    LocalWindowBoundary start=LocalWindowBoundary::UnboundedPreceding,end=LocalWindowBoundary::CurrentRow;
    std::optional<Expression> start_offset,end_offset; // constant typed numeric values.
    std::optional<LocalCalendarOffset> start_calendar={},end_calendar={}; // v59, exclusive with numeric offsets.
};
struct LocalOffsetWindow {
    bool lead = false;
    Expression value, offset, default_value; // canonical value, INTEGER offset, same-type default
};
enum class LocalValueWindowKind { First, Last, Nth, Ntile };
struct LocalValueWindow {
    LocalValueWindowKind kind=LocalValueWindowKind::First;
    Expression value; // selected value, or INTEGER bucket argument for Ntile.
    std::optional<Expression> index; // Nth only, current-row INTEGER.
};
struct LocalPlanNode {
    uint32_t id = 0;
    LocalNodeKind kind = LocalNodeKind::Input;
    std::vector<uint32_t> children;
    uint32_t input_port = 0; // Input only.
    Schema schema;
    std::optional<Expression> predicate;
    // Project/Join: output expressions; Aggregate: grouping expressions followed
    // by aggregates, in schema order. WindowAggregate: expressions are partition
    // keys, and aggregates append to the complete child Schema (whole frame).
    // WindowRank: expressions partition, sort_keys order; append one BIGINT rank.
    // v10 WindowRows/WindowRange aggregate from UNBOUNDED PRECEDING to CURRENT
    // ROW (row position / complete peer group); later versions add explicit frames.
    // Filter/UnionAll preserve the input schema.
    std::vector<Expression> expressions;
    std::vector<LocalAggregate> aggregates;
    // v12: explicit grouping-key indices; repeated sets retain bag multiplicity.
    std::vector<std::vector<uint32_t>> grouping_sets, grouping_functions;
    std::vector<LocalSortKey> sort_keys;
    std::optional<uint64_t> limit;
    uint64_t offset = 0;
    // v18: ranking outputs follow aggregate outputs in one native window.
    std::vector<LocalNodeKind> window_rankings;
    std::optional<LocalRowsFrame> rows_frame; // v19 ROWS; v48 GROUPS.
    std::optional<LocalRangeFrame> range_frame; // v55 exact numeric RANGE boundaries.
    bool mark_true_only=false; // v66: conjunctive/multi-column Mark reports only TRUE matches.
    bool frame_initialization_only=false; // v65: LAG/LEAD/NTILE ignore frames after offset initialization.
    LocalWindowExclusion window_exclusion=LocalWindowExclusion::NoOthers; // v48
    // v45: outputs follow aggregate and ranking outputs in the same native window.
    std::vector<LocalOffsetWindow> window_offsets;
    std::vector<LocalValueWindow> window_values; // v49, outputs follow offset windows.
};
// An existing key whose equality is necessary for matching rows to meet.
// Empty means complete-input semantics (including null-aware Mark joins).
std::vector<Expression> matching_partition_keys(const LocalPlanNode &node,
    const std::vector<const Schema *> &inputs);
struct LocalOutputPort {
    uint32_t id = 0;
    uint32_t node = 0;
    bool required = true;
};
// Nullopt denotes the demanded zero-step error; NULL arguments produce zero rows.
std::optional<uint64_t> integer_series_cardinality(const LocalPlanNode &node);
struct LocalPlan {
    // v63 adds a zero-input, typed integer generate_series relation.
    // v62 admits TIMESTAMPTZ RANGE with time-only offsets in the v59 layout.
    // v61 admits the eager PG REGR_COUNT argument-pair guard.
    // v60 admits TIME RANGE with the v59 calendar-offset layout.
    // v59 adds calendar INTERVAL offsets for DATE/TIMESTAMP RANGE frames.
    // v58 adds demand-evaluated scalar subquery cardinality checks.
    // v57 permits one complete input for VALUES row expressions.
    // v56 adds FLOAT/DOUBLE RANGE offsets with the v55 layout.
    // v55 adds typed exact numeric RANGE frame boundaries.
    // v54 adds partition-initialized, demand-evaluated NTILE in window_values.
    // v53 admits timezone-free DATE/TIMESTAMP casts with the v49 byte layout.
    // v52 adds zero-input Values: row-major expressions, width = schema size.
    // v51 admits lazy frame value/index arguments with the v49 byte layout.
    // v50 admits lazy LAG/LEAD parameters, retaining the v49 byte layout.
    // v49 adds FIRST_VALUE/LAST_VALUE/NTH_VALUE descriptors.
    // v48 adds GROUPS frame units and EXCLUDE, preserving v1-v47 layouts.
    // v47 admits ordered/unequal single-comparison Mark joins.
    // v46 adds PERCENT_RANK/CUME_DIST ranking kinds; byte layout remains v45.
    // v45 adds LAG/LEAD window_offsets; v1-v44 retain their original byte layouts.
    // v44 adds TINYINT/unsigned integers, checked text CASTs and exact widening.
    // v43 adds microsecond TIME/TIMESTAMPTZ schemas, expressions and checked text CASTs.
    // v42 adds microsecond TIMESTAMP schemas/expressions and checked text-to-TIMESTAMP CAST.
    // v41 adds BLOB schemas/expressions and checked text-to-BLOB CAST.
    // v40 adds UUID schemas/expressions and checked text-to-UUID CAST.
    uint32_t version = 1;
    std::vector<LocalInputPort> inputs;
    std::vector<LocalPlanNode> nodes;
    std::vector<LocalOutputPort> outputs;
};
bool is_statistical_aggregate(LocalAggregateKind kind);
bool is_pair_statistical_aggregate(LocalAggregateKind kind);
// All nodes and input ports must contribute to a declared output. Validation
// returns topological node IDs and rejects malformed graphs before dispatch.
std::vector<uint32_t> validate_local_plan(const LocalPlan &plan);
// Validate one expression against child Schema ordinals, also used before
// lowering public relational bindings to local operators.
void validate_local_expression(const Expression &expression, const std::vector<const Schema *> &inputs);
std::vector<uint32_t> local_input_ports(const LocalPlan &plan, uint32_t node);
// Compile-only transport: callers must validate the owning bound graph before
// use. These retain wire budgets but do not admit raw graphs as Task plans.
std::string encode_compile_local_plan(const LocalPlan &plan);
LocalPlan decode_compile_local_plan(const std::string &text);
// Expression transport; input field and lexical scope validation belongs to the caller.
std::string encode_plan_expression(const Expression &expression);
Expression decode_plan_expression(const std::string &text);
std::string encode_local_plan(const LocalPlan &plan);
LocalPlan decode_local_plan(const std::string &text);
} // namespace cspark
