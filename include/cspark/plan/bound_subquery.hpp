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
inline bool is_bound_marker(const Expression &e) {
    return e && e->kind == ExpressionKind::Scalar &&
        (e->name == "__cspark_bound_subquery" || e->name == "__cspark_bound_parameter");
}
} // namespace cspark
