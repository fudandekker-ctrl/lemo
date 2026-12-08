#include "fragment_internal.hpp"
#include <limits>
#include <iomanip>
#include <sstream>
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
bool row_local(d::LogicalOperator &op, std::vector<uint32_t> &ports, bool ordered_source) {
    if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        if (!get.bind_data || get.function.bind != bind_source) return false;
        ports.push_back(get.bind_data->Cast<SourceData>().source.port);
        return true;
    }
    if ((op.type != d::LogicalOperatorType::LOGICAL_PROJECTION && op.type != d::LogicalOperatorType::LOGICAL_FILTER &&
        !(ordered_source && op.type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) ||
        op.children.size() != 1) return false;
    return row_local(*op.children[0], ports,ordered_source);
}

std::optional<NativeHashKey> source_key(d::LogicalOperator &op, d::ColumnBinding binding,bool ordered_source) {
    const auto bindings = op.GetColumnBindings();
    const auto found = std::find(bindings.begin(), bindings.end(), binding);
    if (found == bindings.end()) return {};
    const auto index = static_cast<size_t>(found - bindings.begin());
    if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        if(get.function.bind!=bind_source || !get.bind_data)return {};
        auto scan = get.projection_ids.empty() ? index : get.projection_ids.at(index).GetIndex();
        const auto &column = get.GetColumnIds().at(scan);
        if (!column.HasPrimaryIndex() || column.IsVirtualColumn()) return {};
        return NativeHashKey{get.bind_data->Cast<SourceData>().source.port,
            static_cast<uint32_t>(column.GetPrimaryIndex())};
    }
    if (op.type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const d::Expression *expr = op.expressions.at(index).get();
        if (expr->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return {};
        const auto &ref = expr->Cast<d::BoundColumnRefExpression>();
        if (ref.Depth()) return {};
        binding = ref.Binding();
    } else if (op.type != d::LogicalOperatorType::LOGICAL_FILTER &&
        !(ordered_source && op.type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) return {};
    return source_key(*op.children.at(0), binding,ordered_source);
}

std::optional<NativeHashKey> local_sort_source_key(d::LogicalOperator &node, d::ColumnBinding binding) {
    const auto bindings = node.GetColumnBindings();
    const auto found = std::find(bindings.begin(), bindings.end(), binding);
    if (found == bindings.end()) return {};
    const auto position = static_cast<size_t>(found - bindings.begin());
    if (node.type == d::LogicalOperatorType::LOGICAL_GET) return source_key(node, binding);
    if (node.type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const auto &expression = *node.expressions.at(position);
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return {};
        const auto &reference = expression.Cast<d::BoundColumnRefExpression>();
        if (reference.Depth()) return {};
        require(reference.GetReturnType().EqualsIncludingCollation(node.types.at(position)),
            "local Sort lineage projection changed its declared slot type");
        binding = reference.Binding();
    } else require(node.type == d::LogicalOperatorType::LOGICAL_FILTER ||
        node.type == d::LogicalOperatorType::LOGICAL_ORDER_BY,
        "local Sort lineage crossed an unsupported operator");
    auto &child = *node.children.at(0);
    const auto child_bindings = child.GetColumnBindings();
    const auto input = std::find(child_bindings.begin(), child_bindings.end(), binding);
    require(input != child_bindings.end() &&
        node.types.at(position).EqualsIncludingCollation(child.types.at(input - child_bindings.begin())),
        "local Sort lineage slot changed its actual child binding or type");
    return local_sort_source_key(child, binding);
}

std::vector<NativeOutputLineage> local_sort_lineage(d::LogicalOperator &root) {
    auto *node = &root;
    size_t orders = 0, depth = 0;
    while (node->type != d::LogicalOperatorType::LOGICAL_GET) {
        require(++depth <= 256 && node->children.size() == 1 &&
            !node->HasSideEffects() && !node->HasVolatileExpressions(),
            "local Sort lineage requires a pure unary graph");
        if (node->type == d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            ++orders;
            const auto &sort = node->Cast<d::LogicalOrder>();
            auto &child = *node->children.front();
            const auto bindings = child.GetColumnBindings();
            require(!sort.orders.empty(), "local Sort lineage requires actual ordering keys");
            for (const auto &order : sort.orders) {
                require(order.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                    "local Sort lineage ordering key is not a bound input slot");
                const auto &reference = order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found = std::find(bindings.begin(), bindings.end(), reference.Binding());
                require(!reference.Depth() && found != bindings.end() &&
                    reference.GetReturnType().EqualsIncludingCollation(child.types.at(found - bindings.begin())) &&
                    !reference.GetReturnType().IsAggregateState(),
                    "local Sort lineage ordering key changed its native input identity");
            }
        } else require(node->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
            node->type == d::LogicalOperatorType::LOGICAL_FILTER,
            "local Sort lineage contains an unsupported operator");
        node = node->children.front().get();
    }
    const auto &get = node->Cast<d::LogicalGet>();
    require(orders && node->children.empty() && get.function.bind == bind_source && get.bind_data,
        "local Sort lineage requires actual Sort and one native input source");
    const auto &source = get.bind_data->Cast<SourceData>().source;
    const auto bindings = root.GetColumnBindings();
    require(bindings.size() == root.types.size(), "local Sort lineage output binding width differs");
    std::vector<NativeOutputLineage> result;
    for (size_t i = 0; i < bindings.size(); ++i) {
        const auto key = local_sort_source_key(root, bindings[i]);
        if (!key) {
            require(!root.types[i].IsAggregateState(), "local Sort lineage cannot compute an aggregate state payload");
            continue;
        }
        require(key->port == source.port && key->field < source.types.size() &&
            root.types[i].EqualsIncludingCollation(source.types[key->field]),
            "local Sort lineage direct slot changed its source type or port");
        // State is carried at its exact native type but is never evidence for
        // a hash/order key, even if its storage carrier is an ordinary BLOB.
        if (!root.types[i].IsAggregateState()) result.push_back({static_cast<uint32_t>(i), *key});
    }
    require(!result.empty(), "local Sort lineage has no direct visible source slot");
    return result;
}

std::optional<NativeHashKey> ordered_join_source_key(d::LogicalOperator &op,d::ColumnBinding binding) {
    if(op.type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        std::optional<NativeHashKey> result;
        for(auto &child:op.children) {
            const auto bindings=child->GetColumnBindings();
            if(std::find(bindings.begin(),bindings.end(),binding)==bindings.end())continue;
            require(!result,"ordered Join output binding is ambiguous");
            result=source_key(*child,binding,true);
        }
        return result;
    }
    if(op.type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const auto bindings=op.GetColumnBindings();
        const auto found=std::find(bindings.begin(),bindings.end(),binding);
        if(found==bindings.end())return {};
        const auto &expression=*op.expressions.at(found-bindings.begin());
        if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};
        const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
        if(ref.Depth())return {};
        binding=ref.Binding();
    } else if(op.type!=d::LogicalOperatorType::LOGICAL_ORDER_BY && op.type!=d::LogicalOperatorType::LOGICAL_FILTER)
        return {};
    if(op.children.size()!=1)return {};
    return ordered_join_source_key(*op.children[0],binding);
}

std::vector<NativeOutputLineage> ordered_join_lineage(d::LogicalOperator &root,
        const NativePartitionContract &contract, bool left_outer, bool right_outer) {
    std::vector<NativeOutputLineage> result;
    const auto middle = contract.keys.begin() + contract.keys.size() / 2;
    const auto first = right_outer ? middle : contract.keys.begin();
    const auto last = left_outer ? middle : contract.keys.end();
    const auto bindings = root.GetColumnBindings();
    for (size_t ordinal = 0; ordinal < bindings.size(); ++ordinal) {
        const auto source = ordered_join_source_key(root, bindings[ordinal]);
        if (source && std::find(first, last, *source) != last)
            result.push_back({static_cast<uint32_t>(ordinal), *source});
    }
    require(!result.empty(), "ordered Join has no visible preserved routing key");
    return result;
}

std::optional<NativeHashKey> retained_source_key(d::LogicalOperator &node, d::ColumnBinding binding, bool preserved_join, bool aggregate_lineage, bool window_lineage, bool composite_aggregate, bool dedup_lineage) {
    using O=d::LogicalOperatorType;
    if(node.type==O::LOGICAL_COMPARISON_JOIN) {
        const auto type=node.Cast<d::LogicalComparisonJoin>().join_type;
        using J=d::JoinType;
        for(size_t side=0;side<node.children.size();++side) {
            const bool retained=type==J::INNER || (preserved_join &&
                (side==0 ? (type==J::LEFT || type==J::SEMI || type==J::ANTI) :
                    (type==J::RIGHT || type==J::RIGHT_SEMI || type==J::RIGHT_ANTI)));
            if(!retained) continue;
            auto &child=node.children[side];
            const auto bindings=child->GetColumnBindings();
            if(std::find(bindings.begin(),bindings.end(),binding)!=bindings.end())
                return retained_source_key(*child,binding,preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage);
        }
        return {};
    }
    if(node.type==O::LOGICAL_PROJECTION) {
        const auto bindings=node.GetColumnBindings();const auto found=std::find(bindings.begin(),bindings.end(),binding);
        if(found==bindings.end())return {};
        const auto &expression=*node.expressions.at(found-bindings.begin());
        if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};
        const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
        if(ref.Depth())return {};
        return retained_source_key(*node.children.at(0),ref.Binding(),preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage);
    }
    if(node.type==O::LOGICAL_FILTER && node.children.size()==1)
        return retained_source_key(*node.children[0],binding,preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage);
    if(window_lineage && node.type==O::LOGICAL_ORDER_BY && hash_window_order_wrapper(node))
        return retained_source_key(*node.children.front(),binding,false,false,true);
    if(dedup_lineage && node.type==O::LOGICAL_DISTINCT && node.children.size()==1) {
        if(node.Cast<d::LogicalDistinct>().distinct_type==d::DistinctType::DISTINCT_ON)return {};
        return retained_source_key(*node.children.front(),binding,false,false,false,false,true);
    }
    if(dedup_lineage && (node.type==O::LOGICAL_INTERSECT || node.type==O::LOGICAL_EXCEPT) && node.children.size()==2) {
        const auto &set=node.Cast<d::LogicalSetOperation>();
        if(binding.table_index!=set.table_index || binding.column_index.GetIndexUnsafe()>=set.column_count)return {};
        const auto left=node.children.front()->GetColumnBindings();
        return retained_source_key(*node.children.front(),left.at(binding.column_index.GetIndexUnsafe()),false,false,false,false,true);
    }
    if(window_lineage && node.type==O::LOGICAL_WINDOW && node.children.size()==1) {
        const auto bindings=node.children.front()->GetColumnBindings();
        if(std::find(bindings.begin(),bindings.end(),binding)==bindings.end())return {};
        return retained_source_key(*node.children.front(),binding,false,false,true);
    }
    if(aggregate_lineage && node.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && node.children.size()==1) {
        const auto &aggregate=node.Cast<d::LogicalAggregate>();
        if(aggregate.groups.empty() || (!composite_aggregate && aggregate.groups.size()!=1) ||
            !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)return {};
        if(!aggregate.grouping_sets.empty()) {
            const auto &set=aggregate.grouping_sets.front();if(set.size()!=aggregate.groups.size())return {};
            for(size_t i=0;i<aggregate.groups.size();++i)if(!set.count(d::ProjectionIndex(i)))return {};
        }
        if(binding.table_index!=aggregate.group_index || binding.column_index.GetIndexUnsafe()>=aggregate.groups.size())return {};
        const auto &group=*aggregate.groups[binding.column_index.GetIndexUnsafe()];
        if(group.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF) return {};
        const auto &ref=group.Cast<d::BoundColumnRefExpression>();
        if(ref.Depth() || (!native_join_hash_type(ref.GetReturnType(),true) &&
            !(composite_aggregate && native_routing_value_type(ref.GetReturnType()) && !ref.GetReturnType().IsAggregateState()))) return {};
        return retained_source_key(*node.children.front(),ref.Binding(),false,true,false,composite_aggregate);
    }
    return source_key(node,binding);
}

std::vector<NativeOutputLineage> retained_lineage(d::LogicalOperator &root, std::optional<uint32_t> source_port, bool preserved_join, bool aggregate_lineage, bool window_lineage, bool composite_aggregate, bool dedup_lineage) {
    std::vector<NativeOutputLineage> result;
    const auto bindings=root.GetColumnBindings();
    for(size_t i=0;i<bindings.size();++i)
        if(const auto key=retained_source_key(root,bindings[i],preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage))
            if (!source_port || key->port == *source_port) result.push_back({static_cast<uint32_t>(i),*key});
    return result;
}

std::optional<NativeHashKey> range_output_key(d::LogicalOperator &node,d::ColumnBinding binding) {
    if(node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY && node.children.size()==1)return range_output_key(*node.children[0],binding);
    if(node.type==d::LogicalOperatorType::LOGICAL_PROJECTION && node.children.size()==1){const auto bindings=node.GetColumnBindings();const auto found=std::find(bindings.begin(),bindings.end(),binding);if(found==bindings.end())return {};const auto *expression=node.expressions[found-bindings.begin()].get();if(expression->GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION){const auto &call=expression->Cast<d::BoundFunctionExpression>();const auto &args=call.GetChildren();if(args.empty() || args[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};const auto &ref=args[0]->Cast<d::BoundColumnRefExpression>();if(!range_wire_ref(call,ref.Binding(),ref.GetReturnType()))return {};expression=args[0].get();}if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};return range_output_key(*node.children[0],expression->Cast<d::BoundColumnRefExpression>().Binding());}
    return source_key(node,binding);
}
} // namespace lemo::native_fragment_detail
