#include "physical_session_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include "cte_scopes.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/rank.hpp"
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>
namespace lemo {
using namespace native_physical;
using namespace native_session_detail;
d::unique_ptr<d::LogicalAggregate> NativePlanningSession::Impl::select_global_aggregate_window(const d::LogicalOperator &op) {
    if (!state_aggregates || op.type != d::LogicalOperatorType::LOGICAL_WINDOW ||
        op.children.size() != 1 || op.expressions.empty()) return {};
    for (const auto &expression : op.expressions) {
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_WINDOW) return {};
        const auto &window = expression->Cast<d::BoundWindowExpression>();
        const bool whole_end=window.WindowEnd()==d::WindowBoundary::UNBOUNDED_FOLLOWING ||
            (window.OrderBy().empty() && (window.WindowEnd()==d::WindowBoundary::CURRENT_ROW_RANGE ||
                window.WindowEnd()==d::WindowBoundary::CURRENT_ROW_GROUPS));
        if (!window.AggregateFunction() || window.WindowFunction() || !window.Partitions().empty() ||
            window.WindowStart() != d::WindowBoundary::UNBOUNDED_PRECEDING || !whole_end ||
            window.WindowExclude() != d::WindowExcludeMode::NO_OTHER || window.Distinct() ||
            !window.ArgOrders().empty() || window.IgnoreNulls() ||
            (!window.OrderBy().empty() && window.AggregateFunction()->GetOrderDependent() == d::AggregateOrderDependent::ORDER_DEPENDENT)) return {};
        for(const auto &key:window.OrderBy())
            if(key.expression->CanThrow() || key.expression->IsVolatile() || !key.expression->IsConsistent())return {};
        for (const auto &argument : window.GetChildren())
            if (argument->CanThrow() || argument->IsVolatile() || !argument->IsConsistent()) return {};
        if (window.Filter() && (window.Filter()->CanThrow() || window.Filter()->IsVolatile() ||
            !window.Filter()->IsConsistent())) return {};
    }
    d::unique_ptr<d::LogicalAggregate> aggregate;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        d::vector<d::unique_ptr<d::Expression>> calls;
        for (const auto &expression : op.expressions) {
            const auto &window = expression->Cast<d::BoundWindowExpression>();
            d::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &argument : window.GetChildren()) arguments.push_back(argument->Copy());
            calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*window.AggregateFunction(),
                std::move(arguments),window.Filter() ? window.Filter()->Copy() : nullptr,
                window.BindInfo() ? window.BindInfo()->Copy() : nullptr,d::AggregateType::NON_DISTINCT));
        }
        aggregate = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(),binder->GenerateTableIndex(),std::move(calls));
        aggregate->children.push_back(op.children[0]->Copy(*connection->context));
        aggregate->ResolveOperatorTypes();
    });
    if (!native_physical::state_aggregate_eligible(*aggregate)) return {};
    const auto width = op.children[0]->types.size();
    require(aggregate->types.size() == op.expressions.size(),"global aggregate Window result width differs");
    for (size_t i = 0; i < aggregate->types.size(); ++i)
        require(aggregate->types[i].EqualsIncludingCollation(op.types[width+i]),
            "global aggregate Window changed its native result type");
    return aggregate;
}

p::OutputRef NativePlanningSession::Impl::build_global_aggregate_window(d::LogicalOperator &op, d::LogicalAggregate &aggregate,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    auto child_path = path; child_path.push_back(0);
    const auto data = build(*op.children[0],draft,std::move(child_path));
    auto context = aggregate_build_context();
    const auto scalar = native_physical::build_aggregate_state_phases(context, aggregate, draft, path, data);
    // Both branches reference this one evaluated producer, including volatile
    // input projections. Pure proxies prevent reinterpreting it as new work.
    const auto left = range_input(0,data,draft), right = range_input(1,scalar,draft);
    auto left_query = connection->TableFunction(native_source_function(left.proxy.port))->GetQueryNode();
    auto right_query = connection->TableFunction(native_source_function(right.proxy.port))->GetQueryNode();
    d::unique_ptr<d::LogicalOperator> cross;
    d::TableIndex projection_index;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto left_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto right_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto a = left_binder->Bind(*left_query), b = right_binder->Bind(*right_query);
        cross = d::LogicalCrossProduct::Create(std::move(a.plan),std::move(b.plan));
        cross->ResolveOperatorTypes(); projection_index = binder->GenerateTableIndex();
    });
    const auto joined = extended(*cross,{data,scalar},draft,path);
    d::unique_ptr<d::LogicalOperator> projection;
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings = cross->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (size_t i = 0; i < op.types.size(); ++i)
            fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(op.types[i],bindings.at(i)));
        projection = d::make_uniq<d::LogicalProjection>(projection_index,std::move(fields));
        projection->children.push_back(cross->Copy(*connection->context)); projection->ResolveOperatorTypes();
    });
    const auto result = local(*projection,joined,draft,path);
    semantic_order[result] = {}; // Window ORDER BY does not promise result ordering.
    return result;
}

} // namespace lemo
