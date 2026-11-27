#include "fragment_internal.hpp"
#include <limits>
#include <iomanip>
#include <sstream>
#include "lemo/native_planning/detail/window_limit.hpp"
#include "lemo/native_planning/distribution.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
// complete window domain. Recomputed when restoring the actual native tree.
bool window_candidate_graph(d::LogicalOperator &root, bool ordered_candidate) {
    auto *node=&root;auto wanted=root.GetColumnBindings();
    const d::LogicalOrder *output_order=nullptr;
    d::vector<d::ColumnBinding> ordered_bindings;
    if(ordered_candidate) {
        if(!hash_window_order_wrapper(root))return false;
        output_order=&root.Cast<d::LogicalOrder>();
        ordered_bindings=root.children[0]->GetColumnBindings();
        node=root.children[0].get();
    }
    if(!native_window_limit::projections(node,wanted) || node->type!=d::LogicalOperatorType::LOGICAL_FILTER ||
        node->children.size()!=1 || node->expressions.size()!=1)return false;
    const auto &predicate=*node->expressions[0];
    if(predicate.GetExpressionType()!=d::ExpressionType::COMPARE_LESSTHANOREQUALTO)return false;
    const auto bound=native_window_limit::upper_bound(predicate);if(!bound)return false;
    auto rank=bound->binding;node=node->children[0].get();
    wanted.push_back(rank);
    if(!native_window_limit::projections(node,wanted) || node->type!=d::LogicalOperatorType::LOGICAL_WINDOW ||
        node->children.size()!=1 || node->expressions.empty())return false;
    rank=wanted.back();wanted.pop_back();
    const auto inputs=node->children[0]->GetColumnBindings();
    if(wanted!=inputs)return false; // No computed output, hidden rank or lost input occurrence.
    const auto outputs=node->GetColumnBindings();
    if(std::find(outputs.begin()+inputs.size(),outputs.end(),rank)==outputs.end())return false;
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &e:node->expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return false;
        const auto &window=e->Cast<d::BoundWindowExpression>();
        if(!native_window_limit::ranking(window))return false;
        if(first) {
            if(!native_window_limit::same_keys(*first,window))return false;
        } else first=&window;
    }
    if(ordered_candidate) {
        if(!first || node->expressions.size()!=1 || first->Partitions().size()!=1 ||
            first->WindowFunction()->GetName().GetIdentifierName()!="row_number" || bound->limit==0)return false;
        const auto &orders=output_order->orders;
        if(orders.size()<first->Partitions().size()+first->OrderBy().size())return false;
        const auto matches=[&](size_t index, const d::Expression &expected) {
            const auto &key=orders[index].expression->Cast<d::BoundColumnRefExpression>();
            const auto found=std::find(ordered_bindings.begin(),ordered_bindings.end(),key.Binding());
            if(found==ordered_bindings.end())return false;
            const size_t ordinal=size_t(found-ordered_bindings.begin());
            return ordinal<inputs.size() && expected.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                expected.Cast<d::BoundColumnRefExpression>().Binding()==inputs[ordinal] &&
                expected.GetReturnType().EqualsIncludingCollation(key.GetReturnType());
        };
        if(orders[0].type!=d::OrderType::ASCENDING || orders[0].null_order!=d::OrderByNullType::NULLS_FIRST ||
            !matches(0,*first->Partitions()[0]))return false;
        for(size_t i=0;i<first->OrderBy().size();++i) {
            const auto &expected=first->OrderBy()[i];const auto &actual=orders[i+1];
            if(actual.type!=expected.type || actual.null_order!=expected.null_order || !matches(i+1,*expected.expression))return false;
        }
    }
    auto *input=node->children[0].get();auto source_slots=input->GetColumnBindings();
    if(!native_window_limit::projections(input,source_slots))return false;
    while(ordered_candidate && input->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
        if(!hash_window_order_wrapper(*input))return false;
        input=input->children[0].get();
        if(!native_window_limit::projections(input,source_slots))return false;
    }
    if(input->type!=d::LogicalOperatorType::LOGICAL_GET ||
        !input->children.empty() || !input->expressions.empty() || input->Cast<d::LogicalGet>().table_filters.HasFilters())return false;
    if(ordered_candidate && source_slots!=input->GetColumnBindings())return false;
    std::vector<uint32_t> ports;
    return row_local(*input,ports) && ports.size()==1;
}

NativePartitionContract ordered_window_candidate_contract(d::LogicalOperator &root) {
    require(window_candidate_graph(root,true),"invalid ordered window candidate graph");
    auto *node=&root;
    while(node->type!=d::LogicalOperatorType::LOGICAL_WINDOW) {
        require(node->children.size()==1,"ordered window candidate lost its single input");
        node=node->children[0].get();
    }
    const auto &window=node->expressions.front()->Cast<d::BoundWindowExpression>();
    const auto &partition=window.Partitions().front()->Cast<d::BoundColumnRefExpression>();
    require(native_join_hash_type(partition.GetReturnType(),true),
        "ordered window candidate partition type is outside the native Hash family");
    const auto key=source_key(*node->children[0],partition.Binding(),true);
    require(bool(key),"ordered window candidate lost its actual source partition key");
    return {NativePartitionScope::PartialWindow,{*key}};
}

} // namespace lemo::native_fragment_detail
