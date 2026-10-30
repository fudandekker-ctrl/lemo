#pragma once
#include "cspark/plan/bound_plan.hpp"
#include <functional>

namespace cspark {
// Visit every expression slot, including initialization expressions. This is
// structural traversal only; interpretation stays with the owning layer.
inline void visit_bound_expressions(LocalPlanNode &node, const std::function<void(Expression &)> &visit) {
    if (node.predicate) visit(*node.predicate);
    for (auto &e : node.expressions) visit(e);
    for (auto &a : node.aggregates) {
        if (a.argument) visit(*a.argument);
        for (auto &e : a.arguments) visit(e);
    }
    for (auto &key : node.sort_keys) visit(key.expression);
    if (node.rows_frame) {
        if (node.rows_frame->start_expression) visit(*node.rows_frame->start_expression);
        if (node.rows_frame->end_expression) visit(*node.rows_frame->end_expression);
    }
    std::function<void(LocalCalendarOffset &)> calendar = [&](auto &offset) {
        if (offset.factor) visit(*offset.factor);
        for (auto &child : offset.arguments) calendar(child);
    };
    if (node.range_frame) {
        if (node.range_frame->start_offset) visit(*node.range_frame->start_offset);
        if (node.range_frame->end_offset) visit(*node.range_frame->end_offset);
        if (node.range_frame->start_calendar) calendar(*node.range_frame->start_calendar);
        if (node.range_frame->end_calendar) calendar(*node.range_frame->end_calendar);
    }
    for (auto &w : node.window_offsets) { visit(w.value); visit(w.offset); visit(w.default_value); }
    for (auto &w : node.window_values) { visit(w.value); if (w.index) visit(*w.index); }
}
// All semantic expression slots owned by one raw relation, including metadata
// which has no Task representation yet. This does not assign lexical scope.
inline void visit_bound_semantic_expressions(const BoundOperatorGraph &graph,const LocalPlanNode &node,
    const std::function<void(const Expression &)> &visit) {
    auto copy=node;visit_bound_expressions(copy,[&](Expression &expression){visit(expression);});
    for(const auto &slice:graph.slices)if(slice.node==node.id){if(slice.limit)visit(*slice.limit);if(slice.offset)visit(*slice.offset);}
    for(const auto &value:graph.aggregate_passthroughs)if(value.node==node.id)visit(value.expression);
    for(const auto &filter:graph.aggregate_filters)if(filter.node==node.id)visit(filter.predicate);
    for(const auto &set:graph.project_sets)if(set.node==node.id){visit(set.start);visit(set.end);visit(set.step);}
}
inline bool is_bound_marker(const Expression &e) {
    return e && e->kind == ExpressionKind::Scalar &&
        (e->name == "__cspark_bound_subquery" || e->name == "__cspark_bound_exists" || e->name == "__cspark_bound_parameter" ||
         e->name == "__cspark_bound_mark" || e->name == "__cspark_bound_mark_true" || e->name == "__cspark_bound_mark_output" || e->name == "__cspark_bound_series_value");
}
// A global, single ordinary aggregate whose empty-input value is known.
// This is semantic admission only, not a physical implementation choice.
inline bool is_bound_scalar_aggregate(const LocalPlanNode &node) {
    if(node.kind!=LocalNodeKind::Aggregate || node.children.size()!=1 || !node.expressions.empty() || node.predicate ||
        !node.grouping_sets.empty() || !node.grouping_functions.empty() || node.aggregates.size()!=1 || node.schema.size()!=1)return false;
    const auto &a=node.aggregates[0];
    if(!a.arguments.empty() || (a.distinct && a.kind!=LocalAggregateKind::Count))return false;
    if(a.kind==LocalAggregateKind::CountStar || a.kind==LocalAggregateKind::Count) {
        if(node.schema[0].type!=DataType{} || node.schema[0].nullable)return false;
        return a.kind==LocalAggregateKind::CountStar?!a.argument:
            a.argument && (*a.argument)->kind==ExpressionKind::Column && !(*a.argument)->relation_id;
    }
    if((a.kind!=LocalAggregateKind::Min && a.kind!=LocalAggregateKind::Max) || !a.argument ||
        (*a.argument)->kind!=ExpressionKind::Column || (*a.argument)->relation_id || node.schema[0].type!=(*a.argument)->type)return false;
    const auto kind=(*a.argument)->type.kind;
    return kind==TypeKind::SmallInt || kind==TypeKind::Integer || kind==TypeKind::BigInt || kind==TypeKind::Boolean || kind==TypeKind::Varchar;
}
} // namespace cspark
