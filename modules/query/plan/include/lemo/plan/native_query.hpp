#pragma once
#include <stdexcept>
#include "lemo/common/sql_dialect.hpp"
#include "lemo/plan/logical.hpp"
#include "lemo/common/calendar_offset.hpp"
namespace lemo {
// PG computation results may carry the NUMERIC family until native binding.
// This is never a valid source, CAST target, published or storage type.
inline constexpr LogicalType pg_numeric_family{LogicalTypeId::Decimal};

inline bool computation_result(ExpressionKind kind) {
    using E = ExpressionKind;
    switch (kind) {
    case E::Column: case E::Cast: case E::Integer: case E::DoubleLiteral: case E::DecimalLiteral:
    case E::TextLiteral: case E::BooleanLiteral: case E::DateLiteral: case E::Null: return false;
    default: return true;
    }
}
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
    LogicalType type;
    std::vector<Expression> arguments, partitions;
    std::vector<NativeQueryOrder> order;
    NativeWindowBoundary start = NativeWindowBoundary::UnboundedPreceding;
    NativeWindowBoundary end = NativeWindowBoundary::CurrentRow;
    uint64_t start_offset = 0, end_offset = 0;
    NativeWindowFrameUnit frame_unit = NativeWindowFrameUnit::Rows;
    NativeWindowExclusion exclusion = NativeWindowExclusion::NoOthers;
    Expression filter;
    Expression start_expression, end_expression;
    std::optional<CalendarOffset> start_calendar, end_calendar;
};
struct NativeQueryAggregate {
    std::string function;
    LogicalType type;
    std::vector<Expression> arguments;
    bool distinct = false;
    Expression filter;
};
enum class NativeQueryKind { Select, UnionAll, UnionDistinct, IntersectDistinct, IntersectAll, ExceptDistinct, ExceptAll };
struct NativeQueryGenerator {
    LogicalType type;
    Expression start, end, step;
    bool ordinality = false;
};
enum class NativeQueryProjectSetPhase { BeforeGroup, BeforeWindow, AfterWindow, AfterOrder };
struct NativeQueryProjectSet {
    NativeQueryGenerator generator;
    NativeQueryProjectSetPhase phase = NativeQueryProjectSetPhase::AfterWindow;
    std::vector<NativeQueryGenerator> additional_generators; // v30: parallel, same phase; no ordinality output.
    size_t size() const {return 1+additional_generators.size();}
    const NativeQueryGenerator &at(size_t index) const {return index?additional_generators.at(index-1):generator;}
};
struct NativeQuerySample {
    Expression percentage;
    Expression repeatable; // Absent seed is distinct from REPEATABLE(0). BERNOULLI only.
};
enum class NativeQueryInputKind { Existing, Values, IntegerSeries, RecursiveReference };
struct NativeQueryInput {
    uint32_t source = 0, query = 0;
    std::string alias;
    LogicalSchema schema;
    NativeQueryInputKind kind = NativeQueryInputKind::Existing;
    std::vector<std::vector<Expression>> rows;
    std::vector<uint32_t> infer_numeric_columns;
    std::optional<NativeQueryGenerator> generator;
    bool lateral = false; // v24 derived / v29 ordinal series: capture its legal left prefix.
    uint32_t loop = 0; // v26: symbolic recursive UNION owner, never a query edge.
    std::optional<NativeQuerySample> sample; // v27: fixed row BERNOULLI over this base occurrence.
    std::vector<NativeQueryGenerator> additional_generators; // v31: raw multi-function input with one public ordinal.
    size_t series_size() const {return generator?1+additional_generators.size():0;}
    const NativeQueryGenerator &series_at(size_t index) const {return index?additional_generators.at(index-1):generator.value();}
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
    LogicalSchema output_schema;
    Expression filter, having;
    std::vector<Expression> groups;
    bool aggregation = false, distinct = false, materialized = false;
    bool ordinary_cte = false;
    bool is_cte_definition() const { return materialized || ordinary_cte; }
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
    std::vector<NativeQueryProjectSet> additional_project_sets;
    size_t project_set_size() const {return project_set?1+additional_project_sets.size():0;}
    const NativeQueryProjectSet &project_set_at(size_t index) const {
        return index?additional_project_sets.at(index-1):project_set.value();
    }
    size_t series_size() const {
        size_t count=0;for(size_t i=0;i<project_set_size();++i)count+=project_set_at(i).size();return count;
    }
    const NativeQueryGenerator &series_at(size_t index) const {
        for(size_t i=0;i<project_set_size();++i){const auto &set=project_set_at(i);if(index<set.size())return set.at(index);index-=set.size();}
        throw std::out_of_range("native series slot");
    }
    NativeQueryProjectSetPhase series_phase(size_t index) const {
        for(size_t i=0;i<project_set_size();++i){const auto &set=project_set_at(i);if(index<set.size())return set.phase;index-=set.size();}
        throw std::out_of_range("native series slot");
    }
    bool has_project_set_phase(NativeQueryProjectSetPhase phase) const {
        for(size_t i=0;i<project_set_size();++i)if(project_set_at(i).phase==phase)return true;return false;
    }
    bool with_ties = false; // Query23: FETCH boundary peers after complete ORDER domain.
    Expression limit_expression, offset_expression; // v25: alternative to each frozen count, never a second authority.
    bool recursive = false; // v26: UNION anchor/term with one symbolic self-reference.
};
// Owned query semantics handed to the fixed Binder.
// Version the frontend's semantic request independently of the query layout.
// Unspecified preserves the original native session for unmarked queries.
enum class NativeQueryDialect : uint8_t {
    Unspecified = uint8_t(SqlDialect::Default),
    Spark401V1 = uint8_t(SqlDialect::Spark),
    Postgres174V1 = uint8_t(SqlDialect::Postgres),
    Spark401RtrimV1 = uint8_t(SqlDialect::SparkRtrim)
};
inline const DialectProfile &query_dialect_profile(NativeQueryDialect dialect) {
    return resolve_dialect_policy(static_cast<SqlDialect>(dialect)).profile;
}
struct NativeQuery {
    std::optional<LogicalPlan> relational;
    // Query blocks are the sole executable query representation.
    bool native_analysis_only = false; // Metadata templates never enter executable readers or submission.
    std::vector<NativeQueryBlock> native_blocks;
    uint32_t native_root = 0;
    NativeQueryDialect dialect = NativeQueryDialect::Unspecified;
    // An explicit Spark arithmetic request, never a general SQLConf override.
    std::optional<bool> spark_ansi;

    DialectPolicy resolve_policy() const {
        return resolve_dialect_policy(static_cast<SqlDialect>(dialect), spark_ansi);
    }
    DivisionPolicy division_policy() const { return resolve_policy().division; }
};
// Detect row-dependent controls without evaluating them.
bool native_generator_has_row_arguments(const NativeQueryGenerator &);
void validate_native_query(const NativeQuery &);
std::string encode_native_query(const NativeQuery &);
NativeQuery decode_native_query(const std::string &);
NativeQuery read_native_query(const std::filesystem::path &);
void validate_native_composition(const NativeQuery &);
std::string encode_native_composition(const NativeQuery &);
NativeQuery decode_native_composition(const std::string &, bool analysis_only = false);
inline const std::vector<BoundRelation> *bound_relations(const NativeQuery &query) {
    return query.relational ? &query.relational->relations : nullptr;
}
inline std::vector<BoundRelation> *bound_relations(NativeQuery &query) {
    return query.relational ? &query.relational->relations : nullptr;
}
} // namespace lemo
