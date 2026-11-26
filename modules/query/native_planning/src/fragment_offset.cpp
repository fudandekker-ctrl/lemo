#include "fragment_internal.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/native_planning/offset.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
size_t offset_partition_functions(d::LogicalOperator &root) {
    size_t count = 0;
    std::function<void(const d::Expression &)> visit=[&](const d::Expression &value) {
        if(value.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
            const auto &call=value.Cast<d::BoundFunctionExpression>();
            if(call.Function().GetName().GetIdentifierName()=="__cspark_task_partition_id_v1") {
                require(native_task_partition_identity(call),("Offset task identity callback differs: bind_info="+std::to_string(bool(call.BindInfo()))+
                    " children="+std::to_string(call.GetChildren().size())+" return="+call.GetReturnType().ToString()+
                    " volatile="+std::to_string(call.Function().GetStability()==d::FunctionStability::VOLATILE)+
                    " bind_callback="+std::to_string(call.Function().HasBindCallback())+
                    " bind_expression_callback="+std::to_string(call.Function().HasBindExpressionCallback())).c_str());++count;
            }
        }
        d::ExpressionIterator::EnumerateChildren(value,visit);
    };
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression){visit(**expression);});
    for (auto &child : root.children) count += offset_partition_functions(*child);
    return count;
}
d::unique_ptr<d::Expression> offset_normalized(const d::Expression &expression, d::LogicalOperator &input) {
    auto copy = expression.Copy(); const auto bindings = input.GetColumnBindings();
    std::function<void(d::Expression &)> normalize = [&](d::Expression &value) {
        if (value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) {
            auto &ref=value.Cast<d::BoundColumnRefExpression>();
            const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
            require(!ref.Depth() && found!=bindings.end(),"Offset expression references an outside input");
            ref.BindingMutable()=d::ColumnBinding(d::TableIndex(0),d::ProjectionIndex(found-bindings.begin()));
        }
        d::ExpressionIterator::EnumerateChildren(value,normalize);
    };
    normalize(*copy); return copy;
}
bool offset_same_expression(const d::Expression &a,d::LogicalOperator &a_input,
        const d::Expression &b,d::LogicalOperator &b_input) {
    return offset_normalized(a,a_input)->Equals(*offset_normalized(b,b_input));
}
d::LogicalOperator &offset_carriers(d::LogicalOperator &root) {
    auto *node=&root;
    while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION && node->children.size()==1) {
        const auto bindings=node->children[0]->GetColumnBindings();
        bool carrier=node->expressions.size()==bindings.size();
        for(size_t i=0;carrier && i<bindings.size();++i)
            carrier=range_wire_ref(*node->expressions[i],bindings[i],node->children[0]->types[i]);
        if(!carrier)break;
        node=node->children[0].get();
    }
    return *node;
}
const d::BoundColumnRefExpression &offset_output_field(const d::Expression &expression) {
    const d::Expression *value=&expression;
    if(value->GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
        const auto &call=value->Cast<d::BoundFunctionExpression>();
        require(call.GetChildren().size()==1 && call.GetChildren()[0]->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
            "Offset output must retain an original field");
        const auto &ref=call.GetChildren()[0]->Cast<d::BoundColumnRefExpression>();
        require(range_wire_ref(call,ref.Binding(),ref.GetReturnType()),"Offset output codec proof");
        value=call.GetChildren()[0].get();
    }
    require(value->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,"Offset output expression is not a retained field");
    const auto &ref=value->Cast<d::BoundColumnRefExpression>();require(!ref.Depth(),"Offset correlated output");return ref;
}
NativePartitionContract offset_partition(d::LogicalOperator &root,const NativeOffsetContract &contract,
        d::LogicalOperator *canonical) {
    using O=d::LogicalOperatorType;
    const bool apply=contract.role==NativeOffsetRole::Apply, prefix=contract.role==NativeOffsetRole::Prefix;
    require(offset_partition_functions(root)==(prefix?0u:1u),"Offset task identity function count");
    auto &node=offset_carriers(root);
    if(!apply) {
        require(canonical,"Offset metadata canonical proof missing");
        auto &expected=offset_carriers(*canonical);
        require(node.type==O::LOGICAL_PROJECTION && node.children.size()==1 && node.expressions.size()==2 &&
            expected.type==O::LOGICAL_PROJECTION && expected.children.size()==1 && expected.expressions.size()==2,
            "Offset metadata projection shape");
        auto &child=offset_carriers(*node.children[0]);auto &expected_child=offset_carriers(*expected.children[0]);
        if(child.type!=expected_child.type || child.children.size()!=1 || expected_child.children.size()!=1)
            throw std::invalid_argument("Offset metadata computation shape: actual="+child.GetName()+" expected="+expected_child.GetName());
        range_source(*child.children[0],contract.data_port);
        require(!prefix || child.children[0]->types==expected_child.children[0]->types,"Offset metadata computation types");
        for(size_t i=0;i<2;++i) require(offset_same_expression(*node.expressions[i],*node.children[0],*expected.expressions[i],*expected.children[0]),
            "Offset metadata output expression differs from its fixed formula");
        require(child.expressions.size()==1 && expected_child.expressions.size()==1 &&
            offset_same_expression(*child.expressions[0],*child.children[0],*expected_child.expressions[0],*expected_child.children[0]),
            "Offset COUNT/SUM function or frame differs");
        if(prefix) {
            require(child.type==O::LOGICAL_WINDOW,
                "Offset prefix requires complete count input");
        } else {
            const auto &aggregate=child.Cast<d::LogicalAggregate>();
            require(child.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && aggregate.groups.empty() &&
                aggregate.grouping_functions.empty() && aggregate.grouping_sets.size()<=1,"Offset count must be one global group");
            for(const auto &set:aggregate.grouping_sets)require(set.empty(),"Offset count grouping set");
        }
        require(root.types==d::vector<d::LogicalType>{d::LogicalType::BIGINT,d::LogicalType::BIGINT},"Offset metadata output types");
        return {prefix?NativePartitionScope::Single:NativePartitionScope::RowLocal,{}};
    }
    // Track every public output through projections, including transport codecs.
    auto bindings=root.GetColumnBindings(); std::vector<d::ColumnBinding> retained(bindings.begin(),bindings.end());
    auto *limit=&root;
    while(limit->type==O::LOGICAL_PROJECTION && limit->children.size()==1) {
        const auto output=limit->GetColumnBindings();
        for(const auto &expression:limit->expressions)(void)offset_output_field(*expression);
        for(auto &binding:retained) {
            const auto found=std::find(output.begin(),output.end(),binding);
            require(found!=output.end(),"Offset output binding missing");
            binding=offset_output_field(*limit->expressions[found-output.begin()]).Binding();
        }
        limit=limit->children[0].get();
    }
    require(limit->type==O::LOGICAL_LIMIT && limit->children.size()==1,"Offset Apply actual Limit missing");
    const auto &slice=limit->Cast<d::LogicalLimit>();
    require(slice.limit_val.Type()==d::LimitNodeType::UNSET && slice.offset_val.Type()==d::LimitNodeType::EXPRESSION_VALUE &&
        !slice.unpruned_offset.IsValid(),"Offset Apply requires an unpruned unbounded slice");
    auto &cross=*limit->children[0];
    require(cross.type==O::LOGICAL_CROSS_PRODUCT && cross.children.size()==2,"Offset data/metadata cross product shape");
    auto &data=*cross.children[0], &metadata_output=*cross.children[1];
    auto &metadata=offset_carriers(metadata_output);
    require(metadata.type==O::LOGICAL_FILTER && metadata.children.size()==1 && metadata.expressions.size()==1 &&
        metadata.Cast<d::LogicalFilter>().projection_map.empty(),"Offset metadata selector shape");
    range_source(*metadata.children[0],contract.metadata_port);
    const auto meta_bindings=metadata.GetColumnBindings();
    require(metadata.types==d::vector<d::LogicalType>{d::LogicalType::BIGINT,d::LogicalType::BIGINT} &&
        range_ref(slice.offset_val.GetValueExpression(),metadata_output.GetColumnBindings()[1],d::LogicalType::BIGINT),"Offset skip is not its selected metadata field");
    const auto &predicate=*metadata.expressions[0];
    require(d::BoundComparisonExpression::IsComparison(predicate) &&
        predicate.GetExpressionType()==d::ExpressionType::COMPARE_EQUAL,"Offset metadata selector requires equality");
    const auto &comparison=predicate.Cast<d::BoundFunctionExpression>();
    require(range_ref(d::BoundComparisonExpression::Left(comparison),meta_bindings[0],d::LogicalType::BIGINT) &&
        d::BoundComparisonExpression::Right(comparison).GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION &&
        native_task_partition_identity(d::BoundComparisonExpression::Right(comparison).Cast<d::BoundFunctionExpression>()),"Offset metadata selector task identity");
    require(canonical && canonical->children.size()==1 && canonical->children[0]->children.size()==1,
        "Offset Apply canonical metadata proof missing");
    auto &expected_cross=*canonical->children[0]->children[0];
    require(expected_cross.children.size()==2,"Offset Apply canonical source roles");
    auto &expected_metadata=offset_carriers(*expected_cross.children[1]);
    require(expected_metadata.type==O::LOGICAL_FILTER && expected_metadata.children.size()==1 && expected_metadata.expressions.size()==1 &&
        offset_same_expression(predicate,*metadata.children[0],*expected_metadata.expressions[0],*expected_metadata.children[0]),
        "Offset metadata equality implementation differs");
    auto *source=&data;
    if(!contract.keys.empty()) {
        source=&offset_carriers(data);
        require(source->type==O::LOGICAL_ORDER_BY && source->children.size()==1,"Offset ordered slice lacks explicit local sort");
        const auto &order=source->Cast<d::LogicalOrder>();auto &input=*source->children[0];
        range_source(input,contract.data_port);const auto input_bindings=input.GetColumnBindings();
        require(order.orders.size()==contract.keys.size() && order.projection_map.empty() && contract.key_types.size()==contract.keys.size(),"Offset sort key count");
        for(size_t i=0;i<contract.keys.size();++i) {
            const auto &key=contract.keys[i];const auto &actual=order.orders[i];
            require(key.column_index<input.types.size() && contract.key_types[i]==range_type_identity(input.types[key.column_index]) &&
                range_ref(*actual.expression,input_bindings[key.column_index],input.types[key.column_index]) &&
                actual.type==(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING) &&
                actual.null_order==(key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST),"Offset actual computational sort differs");
        }
        source=source->children[0].get();
    } else range_source(data,contract.data_port);
    for(const auto &binding:retained) {
        const auto key=range_output_key(data,binding);
        require(key && key->port==contract.data_port,"Offset metadata leaked into result");
    }
    NativePartitionContract partition{NativePartitionScope::MapPipeline,{}};
    partition.probe_port=contract.data_port;partition.build_ports={contract.metadata_port};return partition;
}

} // namespace lemo::native_fragment_detail
