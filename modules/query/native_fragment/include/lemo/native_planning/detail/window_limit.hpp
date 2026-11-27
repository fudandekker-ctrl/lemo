#pragma once
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <optional>
#include <limits>
#include <algorithm>
#include <duckdb/function/window_function.hpp>

namespace lemo::native_window_limit {
namespace d = duckdb;
inline bool ranking(const d::BoundWindowExpression &window) {
    if (!window.WindowFunction() || window.AggregateFunction() || window.OrderBy().empty() ||
        window.WindowStart()!=d::WindowBoundary::UNBOUNDED_PRECEDING ||
        (window.WindowEnd()!=d::WindowBoundary::CURRENT_ROW_ROWS && window.WindowEnd()!=d::WindowBoundary::CURRENT_ROW_RANGE) ||
        window.WindowExclude()!=d::WindowExcludeMode::NO_OTHER) return false;
    if(!window.GetChildren().empty())return false;
    const auto direct=[](const d::Expression &e) {
        return e.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF && !e.Cast<d::BoundColumnRefExpression>().Depth();
    };
    for(const auto &key:window.Partitions())if(!direct(*key))return false;
    for(const auto &order:window.OrderBy())if(!direct(*order.expression))return false;
    const auto name=window.WindowFunction()->GetName().GetIdentifierName();
    return name=="rank" || name=="dense_rank" || name=="rank_dense" || name=="row_number";
}
inline bool same_keys(const d::BoundWindowExpression &a,const d::BoundWindowExpression &b) {
    if(a.Partitions().size()!=b.Partitions().size() || a.OrderBy().size()!=b.OrderBy().size())return false;
    for(size_t i=0;i<a.Partitions().size();++i)if(!a.Partitions()[i]->Equals(*b.Partitions()[i]))return false;
    for(size_t i=0;i<a.OrderBy().size();++i) {
        const auto &x=a.OrderBy()[i],&y=b.OrderBy()[i];
        if(x.type!=y.type || x.null_order!=y.null_order || !x.expression->Equals(*y.expression))return false;
    }
    return true;
}
inline bool projections(d::LogicalOperator *&node, d::vector<d::ColumnBinding> &wanted) {
    while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION && node->children.size()==1) {
        const auto bindings=node->GetColumnBindings();
        for(const auto &e:node->expressions)
            if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF || e->Cast<d::BoundColumnRefExpression>().Depth())return false;
        for(auto &binding:wanted) {
            const auto found=std::find(bindings.begin(),bindings.end(),binding);
            if(found==bindings.end())return false;
            binding=node->expressions[found-bindings.begin()]->Cast<d::BoundColumnRefExpression>().Binding();
        }
        node=node->children.front().get();
    }
    return true;
}
struct Bound { d::ColumnBinding binding; uint64_t limit; };
inline std::optional<Bound> upper_bound(const d::Expression &expression, bool general_candidate = false) {
    if(!d::BoundComparisonExpression::IsComparison(expression))return {};
    const auto &call=expression.Cast<d::BoundFunctionExpression>();
    auto *value=&d::BoundComparisonExpression::Left(call), *constant=&d::BoundComparisonExpression::Right(call);
    auto type=expression.GetExpressionType();
    if(value->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT) {
        std::swap(value,constant);
        if(type==d::ExpressionType::COMPARE_GREATERTHAN)type=d::ExpressionType::COMPARE_LESSTHAN;
        else if(type==d::ExpressionType::COMPARE_GREATERTHANOREQUALTO)type=d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if(type!=d::ExpressionType::COMPARE_EQUAL)return {};
    }
    if(value->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF || value->Cast<d::BoundColumnRefExpression>().Depth() ||
        constant->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)return {};
    const auto &v=constant->Cast<d::BoundConstantExpression>().GetValue();
    const auto id=v.type().id();
    if(v.IsNull() || (id!=d::LogicalTypeId::TINYINT && id!=d::LogicalTypeId::SMALLINT && id!=d::LogicalTypeId::INTEGER && id!=d::LogicalTypeId::BIGINT))return {};
    auto limit=v.GetValue<int64_t>();
    if(type==d::ExpressionType::COMPARE_LESSTHAN) { if(limit<=1)return {};--limit; }
    else if(type!=d::ExpressionType::COMPARE_LESSTHANOREQUALTO && type!=d::ExpressionType::COMPARE_EQUAL)return {};
    if(limit<=0 || limit>(general_candidate ? std::numeric_limits<int32_t>::max() : 1000))return {};
    return Bound{value->Cast<d::BoundColumnRefExpression>().Binding(),static_cast<uint64_t>(limit)};
}
} // namespace lemo::native_window_limit
