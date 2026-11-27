#include "fragment_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/range.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
bool range_ref(const d::Expression &expression,const d::ColumnBinding &binding,const d::LogicalType &type) {
    if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return false;
    const auto &ref=expression.Cast<d::BoundColumnRefExpression>();return !ref.Depth() && ref.Binding()==binding && ref.GetReturnType()==type;
}

bool range_wire_ref(const d::Expression &expression,const d::ColumnBinding &binding,const d::LogicalType &type) {
    return range_ref(expression,binding,type);
}

const SourceData &range_source(d::LogicalOperator &node,uint32_t port) {
    if(node.type==d::LogicalOperatorType::LOGICAL_PROJECTION && node.children.size()==1){auto &child=*node.children[0];const auto bindings=child.GetColumnBindings();require(node.expressions.size()==bindings.size(),"native range proxy projection width");for(size_t i=0;i<bindings.size();++i)require(range_wire_ref(*node.expressions[i],bindings[i],child.types[i]),"native range proxy projection order");return range_source(child,port);}
    require(node.type==d::LogicalOperatorType::LOGICAL_GET && node.children.empty(),"native range requires direct source proxy");
    const auto &get=node.Cast<d::LogicalGet>();
    require(get.function.bind==bind_source && get.bind_data && !get.dynamic_filters && get.projected_input.empty() && !get.table_filters.HasFilters(),"native range source identity/pushdown");
    const auto &data=get.bind_data->Cast<SourceData>();require(data.source.port==port && node.types.size()==data.source.types.size(),"native range source port/width");
    const auto bindings=node.GetColumnBindings();for(size_t i=0;i<bindings.size();++i){const auto key=source_key(node,bindings[i]);require(key && key->port==port && key->field==i && node.types[i]==data.source.types[i],"native range source column identity/order");}return data;
}

size_t range_functions(d::LogicalOperator &root) {
    size_t count=0;
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression){
        d::ExpressionIterator::VisitExpression<d::BoundFunctionExpression>(**expression,[&](const auto &call){
            if(call.Function().GetName().GetIdentifierName().find("__cspark_native_range_bucket_")==0){++count;}
        });
    });
    for(auto &child:root.children)count+=range_functions(*child);return count;
}

std::string range_type_identity(const d::LogicalType &type) {
    return "duckdb-v2.0.0:" + (native_value_codec_type(type)?native_value_type_identity(type):type.ToString());
}

void check_range_type(const NativeRangeContract &contract,const d::LogicalType &type) {
    // Empty is retained only for the old clean scalar format19 contract.
    require(contract.key_type_identity.empty() || contract.key_type_identity==range_type_identity(type),
        "native Range computational type identity differs");
}

NativePartitionContract range_partition(d::LogicalOperator &root,const NativeRangeContract &contract,d::LogicalOperator *canonical) {
    if(contract.sampled) {
        require(canonical && contract.buckets>1 && contract.buckets<=4096 && !contract.keys.empty(),"sampled Range canonical proof missing");
        const auto sources=native_fragment_sources(root);
        const auto source=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==contract.data_port;});
        require(source!=sources.end() && contract.keys.front().column_index<source->types.size(),"sampled Range key source");
        check_range_type(contract,source->types[contract.keys.front().column_index]);
        if(contract.role==NativeRangeRole::FinalBounds)require(!contract.bounds_port && !contract.bucket_column &&
            contract.keys==std::vector<NativeTopNKey>{{0,false,false}} && source->types==std::vector<d::LogicalType>{d::LogicalType::BLOB,d::LogicalType::DOUBLE} &&
            root.types.size()==2 && root.types[0]==native_range_bounds_type(contract.buckets),"sampled Range final schema");
        else if(contract.role==NativeRangeRole::PartialBounds)require(!contract.bounds_port && !contract.bucket_column &&
            root.types.size()==2 && root.types[0]==d::LogicalType::BLOB && root.types[1]==d::LogicalType::DOUBLE,"sampled Range summary schema");
        else {
            const auto metadata=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==contract.bounds_port;});
            require(contract.role==NativeRangeRole::Route && metadata!=sources.end() &&
                metadata->types==std::vector<d::LogicalType>{native_range_bounds_type(contract.buckets),d::LogicalType::BIGINT},"sampled Range route bounds schema");
        }
        sampled_range_same_tree(root,*canonical);
        return {contract.role==NativeRangeRole::Route?NativePartitionScope::RangeRoute:
            contract.role==NativeRangeRole::PartialBounds?NativePartitionScope::RangePartialBounds:NativePartitionScope::Single,{}};
    }
    using O=d::LogicalOperatorType;
    require(contract.buckets>1 && contract.buckets<=4096 && !contract.keys.empty(),"native range buckets/keys");
    if(contract.role==NativeRangeRole::Bounds || contract.role==NativeRangeRole::PartialBounds || contract.role==NativeRangeRole::FinalBounds){
        require(!contract.bounds_port && !contract.bucket_column && contract.keys.size()==1 && !range_functions(root),"native range bounds role/schema");
        auto *aggregate=&root;
        while(aggregate->type==O::LOGICAL_PROJECTION && aggregate->children.size()==1){const auto bindings=aggregate->children[0]->GetColumnBindings();require(aggregate->expressions.size()==2 && bindings.size()==2,"native range bounds projection width");for(size_t i=0;i<2;++i)require(range_wire_ref(*aggregate->expressions[i],bindings[i],aggregate->children[0]->types[i]),"native range bounds output order");aggregate=aggregate->children[0].get();}
        require(aggregate->type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && aggregate->children.size()==1 && aggregate->expressions.size()==2,"native range bounds actual aggregate");
        const auto &group=aggregate->Cast<d::LogicalAggregate>();require(group.groups.empty() && group.grouping_functions.empty() && group.grouping_sets.size()<=1,"native range bounds must be one global domain");for(const auto &set:group.grouping_sets)require(set.empty(),"native range bounds grouping set");
        auto &data=*aggregate->children[0];range_source(data,contract.data_port);const auto bindings=data.GetColumnBindings();const auto key=contract.keys[0].column_index;require(key<data.types.size() && native_range_type(data.types[key]),"native range bounds key position/type");
        if(contract.role==NativeRangeRole::FinalBounds)require(data.types.size()==2 && key==0 && data.types[1]==data.types[0],"native final bounds input schema");
        for(size_t i=0;i<2;++i){const auto &expression=*aggregate->expressions[i];require(expression.GetExpressionClass()==d::ExpressionClass::BOUND_AGGREGATE,"native range bounds aggregate expression");const auto &call=expression.Cast<d::BoundAggregateExpression>();require(call.Function().GetName()==d::Identifier(i?"max":"min") && !call.IsDistinct() && !call.GetFilter() && call.GetChildren().size()==1 && range_ref(*call.GetChildren()[0],bindings[contract.role==NativeRangeRole::FinalBounds?i:key],data.types[key]) && call.GetReturnType()==data.types[key],"native range bounds MIN/MAX direct shared key");}
        check_range_type(contract,data.types[key]);
        require(root.types.size()==2 && root.types[0]==data.types[key] && root.types[1]==data.types[key],"native range bounds output types");
        return contract.role==NativeRangeRole::PartialBounds?NativePartitionContract{NativePartitionScope::RangePartialBounds,{}}:NativePartitionContract{};
    }
    if(contract.role==NativeRangeRole::Route){
        require(contract.keys.size()==1 && contract.bounds_port && contract.bounds_port!=contract.data_port && root.type==O::LOGICAL_PROJECTION && root.children.size()==1,"native range route shape");
        auto &cross=*root.children[0];require(cross.type==O::LOGICAL_CROSS_PRODUCT && cross.children.size()==2,"native range route cross product");
        auto &data=*cross.children[0],&bounds=*cross.children[1];range_source(data,contract.data_port);range_source(bounds,contract.bounds_port);
        const auto data_bindings=data.GetColumnBindings(),bound_bindings=bounds.GetColumnBindings();const auto width=data.types.size();
        require(contract.bucket_column==width && root.expressions.size()==width+2 && bounds.types.size()==2,"native range route schema");
        for(size_t i=0;i<width;++i)require(range_ref(*root.expressions[i],data_bindings[i],data.types[i]),"native range route changed original data field");
        const auto &key=contract.keys[0];require(key.column_index<width && native_range_type(data.types[key.column_index]),"native range key type/position");
        const auto &type=data.types[key.column_index];check_range_type(contract,type);require(bounds.types[0]==type && bounds.types[1]==type,"native range bounds key type");
        for(size_t i=0;i<2;++i)
            require(range_ref(*root.expressions[width+i],bound_bindings[i],type),"native range direct bounds output");
        require(!range_functions(root),"native Range routing functions are forbidden");return {NativePartitionScope::RangeRoute,{}};
    }
    require(contract.role==NativeRangeRole::Sort && !contract.bounds_port && !range_functions(root),"native range sort role/function");
    auto *node=&root;
    while(node->type==O::LOGICAL_PROJECTION && node->children.size()==1){
        for(const auto &field:node->expressions){
            const d::Expression *value=field.get();
            require(value->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF && !value->Cast<d::BoundColumnRefExpression>().Depth(),"native range final projection must preserve direct fields");
        }
        node=node->children[0].get();
    }
    require(node->type==O::LOGICAL_ORDER_BY && node->children.size()==1,"native range sort actual ORDER");
    const auto &order=node->Cast<d::LogicalOrder>();auto &data=*node->children[0];range_source(data,contract.data_port);const auto bindings=data.GetColumnBindings();
    require(contract.keys.front().column_index<data.types.size(),"native Range sort prefix position");check_range_type(contract,data.types[contract.keys.front().column_index]);
    require(contract.bucket_column+1==data.types.size() && data.types.back()==d::LogicalType::BIGINT && order.orders.size()==contract.keys.size() && order.projection_map.empty(),"native range sort schema/order count");
    for(size_t i=0;i<order.orders.size();++i){const auto &actual=order.orders[i];const auto &key=contract.keys[i];require(key.column_index<contract.bucket_column && range_ref(*actual.expression,bindings[key.column_index],data.types[key.column_index]) && actual.type==(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING) && actual.null_order==(key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST),"native range actual sort key/flags");}
    for(const auto &binding:root.GetColumnBindings()){const auto output=range_output_key(root,binding);require(output && output->port==contract.data_port && output->field<contract.bucket_column,"native range bucket leaked to public output");}
    if(!contract.output_keys.empty()) {
        require(contract.output_keys.size()==contract.keys.size(),"native Range retained output key count");
        const auto outputs=root.GetColumnBindings();
        for(size_t i=0;i<contract.keys.size();++i) {
            const auto &key=contract.output_keys[i];
            require(key.column_index<outputs.size() && key.descending==contract.keys[i].descending && key.nulls_first==contract.keys[i].nulls_first,
                "native Range retained output order flags");
            const auto origin=range_output_key(root,outputs[key.column_index]);
            if(!origin || origin->port!=contract.data_port || origin->field!=contract.keys[i].column_index)
                throw std::invalid_argument("native Range retained output field identity differs: key="+std::to_string(i)+
                    " expected="+std::to_string(contract.keys[i].column_index)+" actual="+(origin?std::to_string(origin->field):"missing"));
        }
    }
    return {NativePartitionScope::RangeSort,{}};
}

void sampled_range_same_tree(d::LogicalOperator &actual,d::LogicalOperator &expected) {
    auto &a=offset_carriers(actual),&b=offset_carriers(expected);
    if(&a!=&actual || &b!=&expected){sampled_range_same_tree(a,b);return;}
    using O=d::LogicalOperatorType;
    require(actual.type==expected.type && same_types(actual.types,expected.types) &&
        actual.children.size()==expected.children.size() && actual.expressions.size()==expected.expressions.size(),
        "sampled Range canonical shape differs");
    if(actual.type==O::LOGICAL_GET) {
        const auto x=native_fragment_sources(actual),y=native_fragment_sources(expected);
        require(x.size()==1 && y.size()==1,"sampled Range foreign source");check_source(x[0],y[0]);
        range_source(actual,x[0].port);return;
    }
    require(actual.type==O::LOGICAL_PROJECTION || actual.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY ||
        actual.type==O::LOGICAL_WINDOW || actual.type==O::LOGICAL_UNNEST || actual.type==O::LOGICAL_FILTER ||
        actual.type==O::LOGICAL_CROSS_PRODUCT,"sampled Range unexpected operator");
    if(actual.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        const auto &x=actual.Cast<d::LogicalAggregate>(),&y=expected.Cast<d::LogicalAggregate>();
        require(x.groups.size()==y.groups.size() && x.grouping_sets==y.grouping_sets &&
            x.grouping_functions==y.grouping_functions,"sampled Range aggregate domain differs");
        for(size_t i=0;i<x.groups.size();++i)require(offset_same_expression(*x.groups[i],*actual.children[0],
            *y.groups[i],*expected.children[0]),"sampled Range grouping key differs");
    }
    if(actual.type==O::LOGICAL_FILTER)require(actual.Cast<d::LogicalFilter>().projection_map==
        expected.Cast<d::LogicalFilter>().projection_map,"sampled Range filter mapping differs");
    for(size_t i=0;i<actual.expressions.size();++i) {
        require(actual.children.size()==1 && offset_same_expression(*actual.expressions[i],*actual.children[0],
            *expected.expressions[i],*expected.children[0]),"sampled Range formula differs");
    }
    for(size_t i=0;i<actual.children.size();++i)sampled_range_same_tree(*actual.children[i],*expected.children[i]);
}
} // namespace lemo::native_fragment_detail
