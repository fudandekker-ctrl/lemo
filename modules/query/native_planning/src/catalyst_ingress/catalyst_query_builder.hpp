#pragma once

#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/duckdb/types.hpp"
#include "../shared/native_query_expression.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include <map>
#include <set>
#include <stdexcept>

namespace lemo { class CatalystExpressionCompiler; }
namespace lemo::binding_detail { enum class NumericOp; enum class AdaptedOp; }
namespace lemo::catalyst { enum class NativeFrameDirection; }

namespace lemo::catalyst_ingress_detail {
namespace c = catalyst;
namespace d = duckdb;

inline void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}

// Prove literals, range-safe Casts and checked integral addition/subtraction.
// This is a shape/range proof, not evaluation of arbitrary frame expressions.
inline std::optional<int64_t> frozen_integer_value(const Expression &expression) {
    if (!expression) return {};
    std::optional<int64_t> value;
    if (expression->kind==ExpressionKind::Integer && expression->children.empty()) value=expression->integer;
    else if (expression->kind==ExpressionKind::Cast && expression->children.size()==1)
        value=frozen_integer_value(expression->children[0]);
    else if (expression->kind == ExpressionKind::Subtract && expression->children.size() == 1) {
        const auto operand = frozen_integer_value(expression->children[0]);
        if (!operand || *operand == INT64_MIN) return {};
        value = -*operand;
    }
    else if ((expression->kind==ExpressionKind::Add || expression->kind==ExpressionKind::Subtract) &&
            expression->children.size()==2) {
        const auto left=frozen_integer_value(expression->children[0]);
        const auto right=frozen_integer_value(expression->children[1]);
        if (!left || !right) return {};
        int64_t result;
        if (expression->kind==ExpressionKind::Add) {
            if (__builtin_add_overflow(*left,*right,&result)) return {};
        } else if (__builtin_sub_overflow(*left,*right,&result)) return {};
        value=result;
    }
    if (!value) return {};
    switch (native_query_detail::declared_type(expression->type).id()) {
    case d::LogicalTypeId::SMALLINT: if (*value<INT16_MIN || *value>INT16_MAX) return {}; break;
    case d::LogicalTypeId::INTEGER: if (*value<INT32_MIN || *value>INT32_MAX) return {}; break;
    case d::LogicalTypeId::BIGINT: break;
    default: return {};
    }
    return value;
}

inline bool frozen_null_literal(const Expression &expression) {
    if (!expression) return false;
    if (expression->kind==ExpressionKind::Null && expression->children.empty()) return true;
    return expression->kind==ExpressionKind::Cast && expression->children.size()==1 &&
        frozen_null_literal(expression->children[0]);
}
inline bool frozen_null_count(const Expression &expression) {
    if (frozen_null_literal(expression)) return true;
    if (!expression) return false;
    if ((expression->kind == ExpressionKind::Cast || expression->kind == ExpressionKind::Subtract) &&
        expression->children.size() == 1)
        return frozen_null_count(expression->children[0]);
    if ((expression->kind!=ExpressionKind::Add && expression->kind!=ExpressionKind::Subtract) ||
        expression->children.size()!=2) return false;
    const auto &left=expression->children[0],&right=expression->children[1];
    const bool left_null=frozen_null_count(left),right_null=frozen_null_count(right);
    return (left_null && (right_null || frozen_integer_value(right))) ||
        (right_null && frozen_integer_value(left));
}

// Construction-local immutable VALUES templates. The descriptor address is
// valid only during this build; no query/cache/execution handle is retained.
using BoundValues = std::map<const NativeQueryInput *,execution::PlanningBorrow<const c::LocalRelation>>;
class Builder : private c::PredicateHelper {
public:
    Builder(d::Connection &connection, NativeQueryTable::ReadBuilder read_builder,size_t &expanded_entries,BoundValues &bound_values,
            execution::PlanningBorrow<const NativeInlineTableEvaluator> inline_values = {})
        : connection_(connection), read_builder_(std::move(read_builder)),expanded_entries_(expanded_entries),
          bound_values_(bound_values),inline_values_(inline_values) {}
    c::LogicalPlan::Ptr build(const NativeQuery &query);
private:
    void consume_entries(size_t count);
    NativeQueryDialect dialect() const {
        return query_ ? query_->dialect : NativeQueryDialect::Unspecified;
    }
    c::LogicalPlan::Ptr build_block(const NativeQuery &query,uint32_t id);
    c::LogicalPlan::Ptr materialized_input(const NativeQuery &,uint32_t);
    c::LogicalPlan::Ptr wrap_ctes(c::LogicalPlan::Ptr);
    c::AnnotatedType quantified_left_type(const c::Expression::Ptr &);
    c::Expression::Ptr quantified_extremum(const Expression &,bool,c::LogicalPlan::Ptr,
        const c::LogicalPlan::Attributes &);
    c::LogicalPlan::Ptr values(const NativeQueryInput &input);
    execution::PlanningBorrow<const c::LocalRelation> materialize_constants(
            c::LogicalPlan::Attributes output,c::ResolvedInlineTable::Rows rows);
    c::LogicalPlan::Ptr integer_series(const NativeQueryInput &input);
    c::LogicalPlan::Ptr lateral_ordinal_series(const NativeQueryInput &,const c::LogicalPlan::Attributes &,bool left_lateral_rhs);
    c::LogicalPlan::Ptr project_set(const NativeQueryProjectSet &,const c::LogicalPlan::Ptr &);
    c::LogicalPlan::Ptr expression_slice(const NativeQueryBlock &,const c::LogicalPlan::Ptr &);
    c::LogicalPlan::Ptr parallel_project_set(const NativeQueryProjectSet &,const c::LogicalPlan::Ptr &);
    c::LogicalPlan::Ptr parallel_integer_series(const NativeQueryProjectSet &,const c::LogicalPlan::Attributes &,bool,const DuckDBSchema * = nullptr);
    c::LogicalPlan::Ptr ordered_project_set(const NativeQueryBlock &,const c::LogicalPlan::Ptr &);
    c::LogicalPlan::Ptr check_block_output(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &plan) const;
    c::LogicalPlan::Ptr align_public_result(const NativeQueryBlock &block,c::LogicalPlan::Ptr plan);
    c::LogicalPlan::Ptr align_set_branch(const NativeQueryBlock &block,c::LogicalPlan::Ptr child,
            const std::vector<c::AnnotatedType> &native_targets);
    c::LogicalPlan::Ptr recursive_set(const NativeQuery &,const NativeQueryBlock &);
    c::LogicalPlan::Ptr recursive_input(const NativeQueryInput &);
    c::LogicalPlan::Ptr build_set(const NativeQuery &query,const NativeQueryBlock &block);
    c::LogicalPlan::Ptr selection_terminal(const NativeQueryBlock &,execution::PlanningBorrow<const c::Project>);
    c::LogicalPlan::Ptr terminal(const NativeQueryBlock &block,execution::PlanningBorrow<const c::Project> project);
    c::Expression::Ptr range_window_boundary(NativeWindowBoundary, const Expression &,
        const std::optional<CalendarOffset> &, c::NativeFrameDirection &);
    c::LogicalPlan::Ptr window(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child);
    c::LogicalPlan::Ptr aggregate(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child);
    void coerce_comparison_inputs(const BoundExpression &call, c::Expression::Ptr &left, c::Expression::Ptr &right,
            d::ExpressionType operation, const c::LogicalPlan::Attributes &visible);
    bool same_group_descriptor(const Expression &left,const Expression &right);
    c::Expression::Ptr series_argument(const Expression &value, const c::LogicalPlan::Attributes &visible);
    c::Expression::Ptr scalar(const Expression &value, const c::LogicalPlan::Attributes &visible,
        const d::LogicalType *cast_target = nullptr);
    c::Expression::Ptr scalar_value(const Expression &value,const c::LogicalPlan::Attributes &visible);
    c::Expression::Ptr bind_common_scalar(const Expression &value, const c::LogicalPlan::Attributes &visible);
    c::Expression::Ptr bind_adapted_scalar(binding_detail::AdaptedOp op, const Expression &value,
        const c::LogicalPlan::Attributes &visible);
    c::Expression::Ptr bind_numeric_scalar(binding_detail::NumericOp op, const Expression &value,
        const c::LogicalPlan::Attributes &visible);
    c::Expression::Ptr bind_extended_scalar(const Expression &value, const c::LogicalPlan::Attributes &visible);
    c::Expression::Children align_conditional_results(const BoundExpression &call, const c::Expression &owner,
        c::Expression::Children values, const c::LogicalPlan::Attributes &visible);
    c::Expression::Ptr align_scalar_result(c::Expression::Ptr child, const c::AnnotatedType &target,
        const CatalystExpressionCompiler &compiler);
    c::Expression::Ptr implicit_integer(c::Expression::Ptr child, const c::LogicalPlan::Attributes &visible,
        const char *message);
    c::Expression::Children align_scalar_results(c::Expression::Children children, const c::AnnotatedType &target,
        const c::LogicalPlan::Attributes &visible);
    struct OuterScope { Builder *builder; uint32_t block; c::LogicalPlan::Attributes visible; };
    // A definition belongs to this lexical scope occurrence. Repeated
    // derived/subquery occurrences must never share captured outer fields.
    std::map<uint32_t,execution::PlanningBorrow<const c::CTERelationDef>> materialized_ctes_;
    // Each expression occurrence owns one uncorrelated RHS aggregate. Its
    // scalar result readers share this definition, never another occurrence.
    c::WithCTE::Definitions quantified_ctes_;
    std::set<uint32_t> building_ctes_;
    std::vector<OuterScope> outer_;
    struct RecursiveScope {uint32_t descriptor;int64_t id;c::LogicalPlan::Attributes output;};
    std::vector<RecursiveScope> recursive_scopes_;
    std::optional<int64_t> recursive_definition_id_;
    c::LogicalPlan::Attributes quantified_output_;
    const NativeQuery *query_=nullptr;
    uint32_t block_id_=0;
    d::Connection &connection_;
    const NativeQueryTable::ReadBuilder read_builder_;
    size_t &expanded_entries_; // Stack-local translation budget; never stored in the planning graph.
    BoundValues &bound_values_; // Query-construction stack only; no materialization or output authority.
    const execution::PlanningBorrow<const NativeInlineTableEvaluator> inline_values_; // Same owner frame only.
    std::map<std::pair<uint32_t,uint32_t>,c::AttributePtr> attributes_;
    // Construction-only binding of admitted group descriptors to Aggregate
    // output identities; not a query-result cache or runtime state.
    std::vector<std::pair<Expression,c::AttributePtr>> group_outputs_;
    c::LogicalPlan::Attributes aggregate_slots_;
    std::vector<std::pair<Expression,c::LogicalPlan::Attributes>> grouping_outputs_;
    // Construction-local identities of AfterOrder keys materialized before
    // expansion. These are real Project fields, never cached values or names.
    std::vector<std::pair<Expression,c::AttributePtr>> materialized_terminal_keys_;
    c::LogicalPlan::Attributes series_slots_;
    bool binding_series_argument_ = false;
    c::LogicalPlan::Attributes window_slots_;
    std::set<size_t> aggregate_window_slots_;
};
} // namespace lemo::catalyst_ingress_detail
