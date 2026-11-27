#include "lemo/native_planning/value_window.hpp"
#include <duckdb/function/window/value_functions.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <stdexcept>
#include <tuple>

namespace lemo {
namespace d = duckdb;
namespace {
auto callbacks(const d::WindowFunctionCallbacks &f){return std::tie(f.bind,f.bounds,f.sharing,f.global,f.local,f.sink,f.finalize,f.evaluate,f.can_stream,f.streaming_state,f.stream,f.serialize,f.deserialize);}
auto properties(const d::WindowFunctionProperties &p){return std::tie(p.stability,p.null_handling,p.errors,p.collation_handling,p.can_distinct,p.can_filter,p.can_order_by,p.can_exclude,p.can_ignore_nulls);}
d::WindowFunction value_builtin(d::ExpressionType kind) {
    if(kind==d::ExpressionType::WINDOW_LEAD)return d::LeadFun::GetFunction();
    if(kind==d::ExpressionType::WINDOW_LAG)return d::LagFun::GetFunction();
    if(kind==d::ExpressionType::WINDOW_LAST_VALUE)return d::LastValueFun::GetFunction();
    return d::NthValueFun::GetFunction();
}
}
void validate_native_value_window(const d::BoundWindowExpression &window,const d::LogicalType &type,bool ignore,d::ExpressionType kind){
    const auto expected=value_builtin(kind);const auto &fn=window.WindowFunction();
    if(!fn || window.AggregateFunction() || fn->window_enum!=expected.window_enum ||
        callbacks(fn->GetCallbacks())!=callbacks(expected.GetCallbacks()) || properties(fn->GetProperties())!=properties(expected.GetProperties()) ||
        !window.GetReturnType().EqualsIncludingCollation(type) || window.IgnoreNulls()!=ignore || window.GetChildren().size()!=(kind==d::ExpressionType::WINDOW_LAST_VALUE?size_t(1):kind==d::ExpressionType::WINDOW_NTH_VALUE?size_t(2):size_t(3)))
        throw std::invalid_argument("native NthValue is not the fixed builtin value-window implementation");
}

void validate_native_nth_value_window(const d::BoundWindowExpression &window) {
    validate_native_value_window(window,window.GetReturnType(),window.IgnoreNulls());
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()) ||
        window.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT)
        throw std::invalid_argument("native NthValue Window argument types differ from its fixed kernel");
}
void validate_native_last_value_window(const d::BoundWindowExpression &window) {
    validate_native_value_window(window,window.GetReturnType(),window.IgnoreNulls(),d::ExpressionType::WINDOW_LAST_VALUE);
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()))
        throw std::invalid_argument("native LastValue Window argument type changed");
}
void validate_native_lead_lag_window(const d::BoundWindowExpression &window) {
    const auto kind=window.WindowFunction() && window.WindowFunction()->window_enum==d::ExpressionType::WINDOW_LEAD?
        d::ExpressionType::WINDOW_LEAD:d::ExpressionType::WINDOW_LAG;
    validate_native_value_window(window,window.GetReturnType(),window.IgnoreNulls(),kind);
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()) ||
        window.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT ||
        !window.GetChildren()[2]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()))
        throw std::invalid_argument("native Lead/Lag kernel argument types changed");
}
} // namespace lemo
