#pragma once
#include "cspark/common/expression.hpp"
#include <cstddef>

namespace cspark {
inline bool native_contains_quantified_column(const Expression &value) {
    if(!value)return false;
    if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_subquery_column")return true;
    for(const auto &child:value->children)if(native_contains_quantified_column(child))return true;
    return false;
}
// Only this shape can bind the left operand in its original owner directly.
// Casts and Boolean trees retain their exact semantics through the wrapper.
inline Expression native_transparent_analysis_expression(Expression value) {
    while(value && value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_analysis_expression" && value->children.size()==1)
        value=value->children[0];
    return value;
}
inline Expression native_direct_quantified_predicate(Expression test,size_t rhs_width) {
    test=native_transparent_analysis_expression(test);
    if(rhs_width!=1 || !test || test->kind!=ExpressionKind::Compare || test->children.size()!=2)return {};
    const auto right=native_transparent_analysis_expression(test->children[1]);
    if(!right || right->kind!=ExpressionKind::Scalar || right->name!="__cspark_native_subquery_column" ||
        right->integer!=1 || !right->children.empty() || native_contains_quantified_column(test->children[0]))return {};
    return test;
}
inline bool native_direct_quantified_test(const Expression &test,size_t rhs_width) {
    return bool(native_direct_quantified_predicate(test,rhs_width));
}
inline bool native_owner_aggregate(const Expression &value) {
    if(!value || value->kind!=ExpressionKind::Scalar)return false;
    const auto &name=value->name;
    return name=="__cspark_native_aggregate" || name=="__cspark_native_grouping" || name=="count_star" || name=="count" || name=="sum" || name=="min" || name=="max" || name=="avg";
}
inline bool native_owner_window(const Expression &value) {
    return value && value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_window";
}
inline bool native_contains_owner_computation(const Expression &value) {
    if(!value)return false;
    if(native_owner_aggregate(value) || native_owner_window(value))return true;
    for(const auto &child:value->children)if(native_contains_owner_computation(child))return true;
    return false;
}

}
