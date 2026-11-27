#pragma once
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <algorithm>
#include <functional>

namespace lemo::native_read_detail {
// Construction/admission only: nested subquery plans are separate trees.
// Their external references must be retained without treating fields produced
// inside the right subtree as captures at an enclosing lateral boundary.
inline catalyst::Expression::Children lateral_captures(
        const catalyst::LogicalPlan::Ptr &plan,
        const catalyst::LogicalPlan::Attributes &eligible,
        const catalyst::LogicalPlan::Attributes &local) {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    c::Expression::Children captures;
    std::function<void(const c::LogicalPlan::Ptr &)> collect;
    collect = [&](const c::LogicalPlan::Ptr &body) {
        body->foreach([&](const c::LogicalPlan::Ptr &node) {
            for (const auto &expression : node->expressions()) expression->foreach([&](const c::Expression::Ptr &value) {
                if (const auto outer = access.cast<const c::OuterReference>(value)) {
                    if (std::any_of(eligible.begin(), eligible.end(), [&](const auto &field) { return field->expr_id() == outer->expr_id(); })) {
                        // Only this join's left fields are ordinary references.
                        // Ancestor captures remain outer expressions so an
                        // inner lateral node does not claim them as its input.
                        const bool bound_here = std::any_of(local.begin(), local.end(), [&](const auto &field) { return field->expr_id() == outer->expr_id(); });
                        c::Expression::Ptr capture = bound_here ? c::Expression::Ptr(outer->expression()) : c::Expression::Ptr(outer);
                        if (std::none_of(captures.begin(), captures.end(), [&](const auto &field) { return field->fast_equals(*capture); }))
                            captures.push_back(capture);
                    }
                } else if (const auto subquery = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(value)) {
                    collect(subquery->plan());
                }
            });
        });
    };
    collect(plan);
    return captures;
}
} // namespace lemo::native_read_detail
