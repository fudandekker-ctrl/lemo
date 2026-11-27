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
bool window_candidate_graph(d::LogicalOperator &root, bool ordered_candidate, bool general_candidate) {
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
    const auto bound=native_window_limit::upper_bound(predicate,general_candidate);if(!bound)return false;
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
        if(!first || node->expressions.size()!=1 || bound->limit==0)return false;
        if(!general_candidate && (first->Partitions().size()!=1 ||
            first->WindowFunction()->GetName().GetIdentifierName()!="row_number"))return false;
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
        for(size_t i=0;i<first->Partitions().size();++i)
            if(orders[i].type!=d::OrderType::ASCENDING || orders[i].null_order!=d::OrderByNullType::NULLS_FIRST ||
                !matches(i,*first->Partitions()[i]))return false;
        for(size_t i=0;i<first->OrderBy().size();++i) {
            const auto &expected=first->OrderBy()[i];const auto &actual=orders[i+first->Partitions().size()];
            if(actual.type!=expected.type || actual.null_order!=expected.null_order || !matches(i+first->Partitions().size(),*expected.expression))return false;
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
    if(ordered_candidate && !general_candidate && source_slots!=input->GetColumnBindings())return false;
    std::vector<uint32_t> ports;
    return row_local(*input,ports) && ports.size()==1;
}

NativePartitionContract ordered_window_candidate_contract(d::LogicalOperator &root, bool general_candidate) {
    require(window_candidate_graph(root,true,general_candidate),"invalid ordered window candidate graph");
    auto *node=&root;
    while(node->type!=d::LogicalOperatorType::LOGICAL_WINDOW) {
        require(node->children.size()==1,"ordered window candidate lost its single input");
        node=node->children[0].get();
    }
    const auto &window=node->expressions.front()->Cast<d::BoundWindowExpression>();
    std::vector<NativeHashKey> keys;
    for(const auto &expression:window.Partitions()) {
        const auto &partition=expression->Cast<d::BoundColumnRefExpression>();
        require(general_candidate ? partition.GetReturnType().IsComplete() : native_join_hash_type(partition.GetReturnType(),true),
            "ordered window candidate partition type is outside the native Hash family");
        const auto key=source_key(*node->children[0],partition.Binding(),true);
        require(bool(key),"ordered window candidate lost its actual source partition key");
        keys.push_back(*key);
    }
    return {NativePartitionScope::PartialWindow,std::move(keys)};
}

std::vector<NativeOutputLineage> ordered_window_candidate_lineage(d::LogicalOperator &root) {
    require(window_candidate_graph(root,true,true),"invalid general candidate lineage graph");
    auto *node=&root;
    while(node->type!=d::LogicalOperatorType::LOGICAL_WINDOW)node=node->children[0].get();
    const auto bindings=node->children[0]->GetColumnBindings();
    std::vector<NativeOutputLineage> result;
    for(size_t i=0;i<bindings.size();++i) {
        const auto key=source_key(*node->children[0],bindings[i],true);
        require(bool(key),"general candidate output lost its actual input slot");
        result.push_back({static_cast<uint32_t>(i),*key});
    }
    return result;
}

} // namespace lemo::native_fragment_detail
