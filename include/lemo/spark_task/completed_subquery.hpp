#pragma once
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/in_subquery_exec.hpp"

namespace lemo {
// SparkPlan::wait_for_subqueries owns execution/cardinality checking. Task
// compilation only consumes its completed values; it never executes a query
// or keeps a planning node in a Worker expression.
inline catalyst::Expression::Ptr completed_native_subqueries(const catalyst::Expression::Ptr &expression) {
    return expression->transform_up([](const catalyst::Expression::Ptr &node)
            -> std::optional<catalyst::Expression::Ptr> {
        auto access=catalyst::CurrentAccess::get();
        if(const auto scalar=access.cast<const execution::ScalarSubquery>(node))
            return scalar->to_literal();
        if(const auto in=access.cast<const execution::InSubqueryExec>(node))
            return in->prepared_in_set();
        return {};
    });
}
} // namespace lemo
