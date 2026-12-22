#include "fragment_internal.hpp"
#include "lemo/native_planning/metrics.hpp"
#include <algorithm>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
NativePartitionContract ordinary_aggregate_partition(d::LogicalOperator &root) {
    auto *op=&root;
    while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children.front().get();
    if(op->type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || op->children.size()!=1)return {};
    std::vector<uint32_t> ports;
    if(!row_local(*op->children[0],ports) || ports.size()!=1)return {};
    const auto &aggregate = op->Cast<d::LogicalAggregate>();
    if (aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1) return {};
    if (!aggregate.grouping_sets.empty()) {
        const auto &set = aggregate.grouping_sets.front();
        if (set.size() != aggregate.groups.size()) return {};
        for (size_t i = 0; i < aggregate.groups.size(); ++i) if (!set.count(d::ProjectionIndex(i))) return {};
    }
    NativePartitionContract contract{NativePartitionScope::HashAggregate, {}};
    for (const auto &group : aggregate.groups) {
        if (group->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
            group->Cast<d::BoundColumnRefExpression>().Depth()) return {};
        const auto &type = group->GetReturnType();
        if (!native_join_hash_type(type, true) && !(native_routing_value_type(type) && !type.IsAggregateState())) return {};
        const auto key = source_key(*op->children[0], group->Cast<d::BoundColumnRefExpression>().Binding());
        if (!key) return {};
        contract.keys.push_back(*key);
    }
    return contract;

}

bool hash_window_order_wrapper(d::LogicalOperator &op) {
    if(op.type!=d::LogicalOperatorType::LOGICAL_ORDER_BY || op.children.size()!=1)return false;
    auto &child=*op.children[0];const auto bindings=child.GetColumnBindings();
    if(op.GetColumnBindings()!=bindings || op.types.size()!=child.types.size())return false;
    for(size_t i=0;i<op.types.size();++i)
        if(!op.types[i].EqualsIncludingCollation(child.types[i]))return false;
    const auto &orders=op.Cast<d::LogicalOrder>().orders;
    if(orders.empty())return false;
    for(const auto &order:orders) {
        if(!order.expression || order.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return false;
        const auto &key=order.expression->Cast<d::BoundColumnRefExpression>();
        const auto found=std::find(bindings.begin(),bindings.end(),key.Binding());
        if(key.Depth() || found==bindings.end())return false;
        const auto ordinal=size_t(found-bindings.begin());
        if(ordinal>=child.types.size() || !key.GetReturnType().EqualsIncludingCollation(child.types[ordinal]))return false;
    }
    return true;
}

NativePartitionContract hash_window_partition(d::LogicalOperator &root,bool composite_window_keys) {
    const auto unwrap=[](d::LogicalOperator &root)->d::LogicalOperator * {
        auto *node=&root;
        while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION ||
                node->type==d::LogicalOperatorType::LOGICAL_FILTER ||
                node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            if(node->children.size()!=1 || (node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY &&
                    !hash_window_order_wrapper(*node)))return nullptr;
            node=node->children[0].get();
        }
        return node;
    };
    auto *window=unwrap(root);
    if(!window || window->type!=d::LogicalOperatorType::LOGICAL_WINDOW || window->children.size()!=1)return {};
    auto *source=unwrap(*window->children[0]);
    if(!source || source->type!=d::LogicalOperatorType::LOGICAL_GET || !source->children.empty())return {};
    std::vector<uint32_t> ports;
    // This one Window computation owns its actual input Sort as well as its
    // output-order restoration. Only here may the proven source path include
    // unary Order/P/F; default row-local qualification stays unchanged.
    if(!row_local(*window->children[0],ports,true) || ports.size()!=1)return {};
    // The existing native owner proves compatible complete Window partitions,
    // legal key types and real immediate-child ordinals. Do not infer from sort
    // keys, final projected columns, or a previously declared wire contract.
    const auto demand=native_distribution_requirements(*window,1,false,false,composite_window_keys).front().children[0];
    if(demand.kind!=NativeDistributionKind::Hash || !demand.key_field)return {};
    const auto fields=composite_window_keys?demand.key_fields:std::vector<uint32_t>{*demand.key_field};
    if(fields.empty())return {};
    const auto bindings=window->children[0]->GetColumnBindings();
    NativePartitionContract result{NativePartitionScope::HashWindow,{}};
    for(auto field:fields) {
        if(field>=bindings.size())return {};
        const auto key=source_key(*window->children[0],bindings[field],true);
        if(!key || key->port!=ports.front())return {};
        result.keys.push_back(*key);
    }
    return result;
}

NativePartitionContract partition_contract(d::LogicalOperator &root,bool broad_join_keys,bool ordered_distinct,bool composite_join_keys,bool composite_window_keys,bool composite_distinct_keys,bool composite_set_keys,bool composite_aggregate,bool ordered_join,bool ordered_mark) {
    std::vector<uint32_t> ports;
    if (row_local(root, ports) && ports.size() == 1) return {NativePartitionScope::RowLocal, {}};
    std::set<uint32_t> union_ports; bool has_union = false;
    if (union_local(root, union_ports, has_union) && has_union && union_ports.size() >= 2)
        return {NativePartitionScope::UnionLocal, {}};
    if (composition_graph(root) && native_grouped_union_graph(root))
        return {NativePartitionScope::GroupedUnionLocal, {}};
    const auto window=hash_window_partition(root,composite_window_keys);
    if(window.scope==NativePartitionScope::HashWindow)return window;
    auto *op = &root;bool filtered=false;
    while ((op->type == d::LogicalOperatorType::LOGICAL_PROJECTION || op->type == d::LogicalOperatorType::LOGICAL_FILTER || (ordered_join && op->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) &&
        op->children.size() == 1) {filtered=filtered || op->type==d::LogicalOperatorType::LOGICAL_FILTER;op = op->children[0].get();}
    // An actual EmptyResult produces no rows independently in any partition.
    // Do not apply this to DummyScan or aggregates over an empty child.
    if (op->type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT && op->children.empty())
        return {NativePartitionScope::RowLocal, {}};
    if ((op->type==d::LogicalOperatorType::LOGICAL_INTERSECT || op->type==d::LogicalOperatorType::LOGICAL_EXCEPT) && op->children.size()==2) {
        const auto requirements=native_distribution_requirements(*op,1,false,false,false,false,composite_set_keys).front().children;
        std::vector<NativeHashKey> keys;
        for(size_t side=0;side<2;++side) {
            ports.clear();
            if(requirements[side].kind!=NativeDistributionKind::Hash || !requirements[side].key_field ||
                !row_local(*op->children[side],ports) || ports.size()!=1)return {};
            const auto fields=composite_set_keys?requirements[side].key_fields:std::vector<uint32_t>{*requirements[side].key_field};
            if(fields.empty())return {};
            for(auto field:fields) {
                const auto key=source_key(*op->children[side],op->children[side]->GetColumnBindings().at(field));
                if(!key)return {};keys.push_back(*key);
            }
        }
        if(keys.front().port==keys[keys.size()/2].port)return {};
        return {NativePartitionScope::HashSet,std::move(keys)};
    }
    const bool partial=native_partial_aggregate(*op) && !filtered;
    if(partial && composite_aggregate) {
        auto result=ordinary_aggregate_partition(*op);
        if(result.scope!=NativePartitionScope::HashAggregate || result.keys.size()<2)return {};
        result.scope=NativePartitionScope::PartialAggregate;return result;
    }
    if(partial) {
        op=op->children[0].get();ports.clear();
        if(row_local(*op,ports) && ports.size()==1)return {NativePartitionScope::PartialAggregate,{}};
        while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children[0].get();
    }
    if(!partial && op->type==d::LogicalOperatorType::LOGICAL_DISTINCT && op->children.size()==1) {
        if((op->Cast<d::LogicalDistinct>().distinct_type==d::DistinctType::DISTINCT_ON)!=ordered_distinct)return {};
        ports.clear();
        if(!row_local(*op->children[0],ports,ordered_distinct) || ports.size()!=1)return {};
        const auto demand=native_distribution_requirements(*op,1,false,false,false,composite_distinct_keys).front().children[0];
        if(demand.kind!=NativeDistributionKind::Hash || !demand.key_field)return {};
        NativePartitionContract result{NativePartitionScope::HashDistinct,{}};
        const auto fields=composite_distinct_keys?demand.key_fields:std::vector<uint32_t>{*demand.key_field};
        for(auto field:fields) {
            const auto key=source_key(*op->children[0],op->children[0]->GetColumnBindings().at(field),ordered_distinct);
            if(!key)return {};result.keys.push_back(*key);
        }
        return result;
    }
    bool join_aggregate=false;
    if(op->type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && op->children.size()==1 &&
        native_partitioned_group_key(*op,1)) {
        join_aggregate=true;
        op=op->children[0].get();
        while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children[0].get();
    }
    if(op->type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && op->children.size()==1)
        return ordinary_aggregate_partition(*op);
    if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op->children.size() != 2) return {};
    ports.clear();
    if (!row_local(*op->children[0], ports,ordered_join) || !row_local(*op->children[1], ports,ordered_join) || ports.size() != 2 || ports[0] == ports[1]) return {};
    const auto requirements = native_distribution_requirements(*op, 1,broad_join_keys,composite_join_keys,false,false,false,ordered_mark).front();
    NativePartitionContract result{partial?NativePartitionScope::PartialAggregate:join_aggregate?NativePartitionScope::HashJoinAggregate:NativePartitionScope::HashJoin, {}};
    for (size_t side = 0; side < 2; ++side) {
        const auto &requirement = requirements.children.at(side);
        if (requirement.kind != NativeDistributionKind::Hash || !requirement.key_field) return {};
        auto &child = *op->children[side];
        const auto fields=composite_join_keys?requirement.key_fields:std::vector<uint32_t>{*requirement.key_field};
        if(fields.empty()) return {};
        for(auto field:fields) {
            auto key=source_key(child,child.GetColumnBindings().at(field),ordered_join);
            if(!key) return {};
            result.keys.push_back(*key);
        }
    }
    return result;
}

NativePartitionContract ordered_join_contract(d::LogicalOperator &root,bool left_outer,uint32_t existence,uint32_t outer) {
    require(existence<=3 && outer<=2 && unsigned(left_outer)+unsigned(existence!=0)+unsigned(outer!=0)<=1,
        "ordered Join mixed type qualification");
    auto contract=partition_contract(root,true,false,true,false,false,false,false,true,existence==3);
    require(contract.scope==NativePartitionScope::HashJoin && contract.keys.size()>=2 && contract.keys.size()%2==0,
        "ordered Join requires complete paired Hash keys");
    auto *join=&root;
    d::LogicalOperator *parent = nullptr;
    while((join->type==d::LogicalOperatorType::LOGICAL_PROJECTION || join->type==d::LogicalOperatorType::LOGICAL_FILTER ||
        join->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) && join->children.size()==1) {
        parent = join;
        join = join->children[0].get();
    }
    require(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
        join->Cast<d::LogicalComparisonJoin>().join_type==(outer==2?d::JoinType::OUTER:outer==1?d::JoinType::RIGHT:existence==1?d::JoinType::SEMI:existence==2?d::JoinType::ANTI:existence==3?d::JoinType::MARK:left_outer?d::JoinType::LEFT:d::JoinType::INNER),"ordered Join type differs from its explicit Join qualification");
    if (existence == 3) {
        const auto left = join->children[0]->GetColumnBindings();
        const auto bindings = join->GetColumnBindings();
        require(bindings.size() == left.size() + 1 &&
            std::equal(left.begin(), left.end(), bindings.begin()) &&
            parent && parent->type == d::LogicalOperatorType::LOGICAL_PROJECTION &&
            parent->expressions.size() == bindings.size(),
            "ordered MARK requires left output and an explicit Boolean projection");
        for (size_t i = 0; i < left.size(); ++i) {
            const auto &value = *parent->expressions[i];
            require(value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                value.Cast<d::BoundColumnRefExpression>().Binding() == left[i],
                "ordered MARK must retain the actual left output");
        }
        const auto &value = *parent->expressions.back();
        require(value.GetExpressionType() == d::ExpressionType::OPERATOR_COALESCE &&
            value.GetReturnType() == d::LogicalType::BOOLEAN,
            "ordered MARK requires a two-valued EXISTS result");
        const auto &children = value.Cast<d::BoundOperatorExpression>().GetChildren();
        require(children.size() == 2 && children[0]->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            children[0]->Cast<d::BoundColumnRefExpression>().Binding() == bindings.back() &&
            children[1]->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT &&
            children[1]->Cast<d::BoundConstantExpression>().GetValue() == d::Value::BOOLEAN(false),
            "ordered MARK must turn only its unmatched Boolean into false");
    }
    for(const auto &condition:join->Cast<d::LogicalComparisonJoin>().conditions)
        require(!condition.IsComparison() || condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM,
            "ordered Join currently requires ordinary equality");
    const auto width=contract.keys.size()/2;
    const auto check_order=[&](d::LogicalOperator &op,size_t side,bool output) {
        const auto &orders=op.Cast<d::LogicalOrder>().orders;
        require(orders.size()>=width,"ordered Join sort omits Hash keys");
        for(size_t i=0;i<width;++i) {
            const auto &order=orders[i];
            require(order.type==d::OrderType::ASCENDING && order.null_order==d::OrderByNullType::NULLS_FIRST &&
                order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                "ordered Join requires ascending NULLS FIRST bound keys");
            const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
            const auto key=output?ordered_join_source_key(*op.children[0],ref.Binding()):source_key(*op.children[0],ref.Binding(),true);
            require(!ref.Depth() && key && *key==contract.keys[side*width+i],"ordered Join sort key occurrence/order differs");
        }
    };
    for(size_t side=0;side<2;++side) {
        size_t orders=0;auto *node=join->children[side].get();
        while(node->children.size()==1) {
            if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY){check_order(*node,side,false);++orders;}
            node=node->children[0].get();
        }
        require(orders,"ordered Join input has no actual local Sort");
    }
    size_t orders=0;auto *node=&root;
    while(node!=join) {
        if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY){check_order(*node,outer==1?1:0,true);++orders;}
        node=node->children.at(0).get();
    }
    if(outer==2)require(!orders,"FULL SMJ must not declare output ordering");
    else require(orders,"ordered Join output has no actual local Sort");
    return contract;
}

std::optional<NativePartitionContract> complete_export_contract(d::LogicalOperator &root) {
    auto *op=&root;
    while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) &&
        op->children.size()==1)op=op->children[0].get();
    if(!native_partial_aggregate(*op))return {};
    auto &aggregate=op->Cast<d::LogicalAggregate>();
    if(aggregate.groups.empty())return NativePartitionContract{};
    std::vector<uint32_t> ports;
    if (!row_local(*op->children[0], ports) || ports.size() != 1) return {};
    NativePartitionContract contract{NativePartitionScope::HashAggregate, {}};
    for (const auto &entry : aggregate.groups) {
        const auto &group = *entry;
        if (group.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
            group.Cast<d::BoundColumnRefExpression>().Depth()) return {};
        const auto &type = group.GetReturnType();
        if (!native_join_hash_type(type, true) && !(native_routing_value_type(type) && !type.IsAggregateState())) return {};
        const auto key = source_key(*op->children[0], group.Cast<d::BoundColumnRefExpression>().Binding());
        if (!key) return {};
        contract.keys.push_back(*key);
    }
    return contract;
}

NativePartitionContract broadcast_contract(d::LogicalOperator &root,NativeBroadcastJoin roles,bool composite_join_keys) {
    auto *op=&root;while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children[0].get();
    if (op->type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op->children.size()!=2)
        throw std::invalid_argument("native Broadcast requires ordinary equi Join; actual operator: " + op->GetName());
    auto &join=op->Cast<d::LogicalComparisonJoin>();using J=d::JoinType;
    std::vector<uint32_t> left,right;
    require(row_local(*op->children[0],left) && row_local(*op->children[1],right) && left.size()==1 && right.size()==1 && left[0]!=right[0],
        "native Broadcast requires distinct row-local inputs");
    const bool build_left=roles.build_port==left[0] && roles.probe_port==right[0];
    const bool build_right=roles.build_port==right[0] && roles.probe_port==left[0];
    require(build_left || build_right,"native Broadcast build/probe source mismatch");
    require(build_left ? (join.join_type==J::INNER || join.join_type==J::RIGHT) :
        (join.join_type==J::INNER || join.join_type==J::LEFT || join.join_type==J::SEMI || join.join_type==J::ANTI),
        "native Broadcast build side is illegal for this Join");
    auto contract=partition_contract(root,true,false,composite_join_keys);require(contract.scope==NativePartitionScope::HashJoin && (composite_join_keys?contract.keys.size()>2:contract.keys.size()==2),"native Broadcast requires proven direct equi keys");
    contract.scope=NativePartitionScope::BroadcastJoin;contract.broadcast=roles;return contract;
}

NativePartitionContract map_contract(d::LogicalOperator &root, uint32_t probe,
                                     const std::vector<uint32_t> &builds) {
    std::set<uint32_t> expected(builds.begin(), builds.end()), used;
    require(probe && !builds.empty() && expected.size() == builds.size() && !expected.count(probe),
        "Map pipeline roles are not distinct");
    auto walk = [&](const auto &self, d::LogicalOperator &node) -> bool {
        auto *op = &node;
        while ((op->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
                op->type == d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size() == 1)
            op = op->children.front().get();
        if (op->type == d::LogicalOperatorType::LOGICAL_GET) {
            std::vector<uint32_t> ports;
            return row_local(*op, ports) && ports.size() == 1 && ports.front() == probe;
        }
        require(op->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op->children.size() == 2,
            "Map pipeline contains a non-narrow operator");
        auto &join = op->Cast<d::LogicalComparisonJoin>();
        const auto left = native_fragment_sources(*op->children[0]);
        const auto right = native_fragment_sources(*op->children[1]);
        const auto contains_probe = [&](const auto &sources) {
            return std::any_of(sources.begin(), sources.end(), [&](const auto &source) { return source.port == probe; });
        };
        const bool lp = contains_probe(left), rp = contains_probe(right);
        require(lp != rp, "Map pipeline must have one probe occurrence");
        const size_t stream = lp ? 0 : 1, build = 1 - stream;
        std::vector<uint32_t> ports;
        require(row_local(*op->children[build], ports) && ports.size() == 1 &&
            expected.count(ports.front()) && used.insert(ports.front()).second,
            "Map pipeline requires distinct complete build leaves");
        using J = d::JoinType;
        require(build == 0 ? (join.join_type == J::INNER || join.join_type == J::RIGHT) :
            (join.join_type == J::INNER || join.join_type == J::LEFT || join.join_type == J::SEMI || join.join_type == J::ANTI),
            "Map pipeline Join build side is illegal");
        require(std::any_of(join.conditions.begin(), join.conditions.end(), [](const auto &condition) {
            return condition.IsComparison() && (condition.GetComparisonType() == d::ExpressionType::COMPARE_EQUAL ||
                condition.GetComparisonType() == d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) &&
                condition.GetLHS().GetReturnType() == condition.GetRHS().GetReturnType() &&
                native_join_hash_type(condition.GetLHS().GetReturnType(), true);
        }), "Map pipeline lacks an eligible equi key");
        return self(self, *op->children[stream]);
    };
    auto *stream = &root;
    // A map-side partial aggregate is a local sink, not a distribution boundary.
    // Complete/global aggregates still require their existing grouping proof.
    while (stream->type == d::LogicalOperatorType::LOGICAL_PROJECTION && stream->children.size() == 1)
        stream = stream->children.front().get();
    if (native_partial_aggregate(*stream)) stream = stream->children.front().get();
    require(walk(walk, *stream) && used == expected, "Map pipeline input domain mismatch");
    NativePartitionContract result;
    result.scope = NativePartitionScope::MapPipeline; result.probe_port = probe;
    result.build_ports.assign(expected.begin(), expected.end());
    return result;
}

NativePartitionContract partitioned_subquery_contract(d::ClientContext &context, d::LogicalOperator &root,uint32_t probe,const std::vector<uint32_t> &builds) {
    const auto path=subquery_probe_path(context, root);require(bool(path),"closed subquery has no partition-preserved outer domain");
    auto *outer=&root;for(auto side:*path)outer=outer->children.at(side).get();
    std::vector<uint32_t> ports;
    require(row_local(*outer,ports) && ports==std::vector<uint32_t>{probe},"closed subquery probe is not one isolated row-local source");
    const auto sources=native_fragment_sources(root);
    std::set<uint32_t> expected;
    for(const auto &source:sources)if(source.port!=probe)expected.insert(source.port);
    require(probe && !expected.empty() && expected.size()==builds.size() && expected==std::set<uint32_t>(builds.begin(),builds.end()) &&
        !expected.count(probe),"closed subquery complete-build roles differ from actual sources");
    size_t occurrences=0;
    const auto inspect=[&](const auto &self,d::LogicalOperator &op)->void {
        if(op.type==d::LogicalOperatorType::LOGICAL_GET) {
            auto &get=op.Cast<d::LogicalGet>();
            if(get.function.bind==bind_source && get.bind_data && get.bind_data->Cast<SourceData>().source.port==probe)++occurrences;
        }
        for(auto &child:op.children)self(self,*child);
    };
    inspect(inspect,root);require(occurrences==1,"closed subquery reuses the partitioned source outside its outer domain");
    NativePartitionContract result{NativePartitionScope::MapPipeline,{}};result.probe_port=probe;result.build_ports=builds;return result;
}

NativePartitionContract nested_loop_contract(d::LogicalOperator &root, NativeBroadcastJoin roles, bool extended,
                                            bool left_build) {
    auto *op=&root;
    while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children[0].get();
    require(op->children.size()==2 && !op->HasSideEffects() && !op->HasVolatileExpressions(),"nested-loop Join requires pure binary graph");
    const bool comparison=op->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
    const bool any=op->type==d::LogicalOperatorType::LOGICAL_ANY_JOIN;
    const bool cross=op->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
    require(comparison || (extended && (any || cross)),"non-equi Join requires pure ordinary Inner graph");
    const auto type=comparison?op->Cast<d::LogicalComparisonJoin>().join_type:
        any?op->Cast<d::LogicalAnyJoin>().join_type:d::JoinType::INNER;
    require(type==d::JoinType::INNER || (extended && (type==d::JoinType::LEFT || type==d::JoinType::RIGHT ||
        type==d::JoinType::SEMI || type==d::JoinType::ANTI)),"nested-loop Join cannot independently preserve the build side");
    if(comparison){
        const auto &join=op->Cast<d::LogicalComparisonJoin>();require(!join.conditions.empty(),"non-equi Join predicate is empty");
        // DuckDB keeps a residual ON expression alongside the equality keys.
        // It must stay in the candidate-pair domain, including on restore.
        bool equality = false, residual = false;
        for (const auto &condition : join.conditions) {
            if (condition.IsComparison()) {
                const auto comparison_type = condition.GetComparisonType();
                equality |= comparison_type == d::ExpressionType::COMPARE_EQUAL ||
                    comparison_type == d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
            } else {
                require(condition.JoinExpressionReference() &&
                        condition.GetJoinExpression().GetReturnType() == d::LogicalType::BOOLEAN,
                    "nested-loop Join residual must be boolean");
                residual = true;
            }
        }
        require(extended || (!equality && !residual), "non-equi Join has equality or arbitrary condition");
        // A correlated NOT IN is lowered to a left Anti Join with its
        // NULL-aware match expression in the ON condition. The complete
        // right build is retained, so the residual must remain on the pair.
        require(!residual || (equality && (type == d::JoinType::INNER || type == d::JoinType::ANTI)),
            "nested-loop Join residual requires an Inner or Anti equality key");
    }
    require(!left_build || type==d::JoinType::INNER,"left-build nested-loop requires Inner/Cross");
    const bool right=type==d::JoinType::RIGHT || left_build;
    std::vector<uint32_t> stream,replica;
    require(row_local(*op->children[right?1:0],stream) && row_local(*op->children[right?0:1],replica) &&
        stream.size()==1 && replica.size()==1 && stream[0]!=replica[0] && roles.probe_port==stream[0] &&
        roles.build_port==replica[0],"nested-loop Join source/preserved-side roles mismatch");
    return {NativePartitionScope::PartitionedNestedLoopJoin,{},roles};
}

NativePartitionContract seeded_generator_contract(d::LogicalOperator &root, const std::vector<NativeMetricsMarker> &metrics) {
    validate_native_metrics_markers(root, metrics);
    auto *op=&root;
    std::vector<uint32_t> path;
    while (op->children.size()==1) {
        const bool marked = op->type==d::LogicalOperatorType::LOGICAL_FILTER &&
            std::any_of(metrics.begin(),metrics.end(),[&](const auto &marker) { return marker.path==path; });
        if (op->type!=d::LogicalOperatorType::LOGICAL_PROJECTION && !marked) break;
        // Only the exact TRUE filter already certified by binding/path is
        // transparent. An arbitrary user Filter is still not a Generator root.
        op=op->children.front().get();path.push_back(0);
    }
    require(op->type==d::LogicalOperatorType::LOGICAL_GET,"partitioned Generator root");
    const auto &get = op->Cast<d::LogicalGet>();
    require(validate_if_integer_series(get), "native generator requires fixed builtin integer generate_series");
    require(!get.ordinality_idx.IsValid() || !get.projected_input.empty(), "partitioned Generator cannot reset global ordinality");
    std::vector<uint32_t> ports;
    require(row_local(*get.children.front(),ports) && ports.size()==1,
        "partitioned Generator requires one materialized seed input");
    return {NativePartitionScope::RowLocal,{}};
}

bool local_pipeline_zero_limit(d::LogicalOperator &root) {
    auto *node = &root;
    for (;;) {
        if (node->type == d::LogicalOperatorType::LOGICAL_LIMIT) {
            const auto &limit = node->Cast<d::LogicalLimit>();
            return limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
                limit.limit_val.GetConstantValue() == 0;
        }
        if (node->children.size() != 1) return false;
        node = node->children.front().get();
    }
}

NativePartitionContract local_pipeline_contract(d::LogicalOperator &root, bool zero_limit) {
    auto *node = &root;
    size_t limits = 0, orders = 0;
    while (node->type != d::LogicalOperatorType::LOGICAL_GET) {
        require(node->children.size() == 1, "local pipeline requires one input");
        switch (node->type) {
        case d::LogicalOperatorType::LOGICAL_PROJECTION:
        case d::LogicalOperatorType::LOGICAL_FILTER: break;
        case d::LogicalOperatorType::LOGICAL_ORDER_BY: ++orders; break;
        case d::LogicalOperatorType::LOGICAL_LIMIT: {
            const auto &limit = node->Cast<d::LogicalLimit>();
            require(++limits == 1 && !limit.unpruned_offset.IsValid() &&
                limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
                (zero_limit || limit.limit_val.GetConstantValue() > 0) &&
                limit.limit_val.GetConstantValue() <= uint64_t(INT64_MAX) &&
                (limit.offset_val.Type() == d::LimitNodeType::UNSET ||
                 (limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE && limit.offset_val.GetConstantValue() == 0)),
                "local pipeline Limit bounds/role");
            break;
        }
        default: require(false, "local pipeline contains a global operator");
        }
        node = node->children.front().get();
    }
    std::vector<uint32_t> ports;
    require((limits || orders) && row_local(*node,ports) && ports.size() == 1,
        "local pipeline has no selected local operation or unique source");
    require(local_pipeline_zero_limit(root) == zero_limit, "local pipeline zero-bound capability mismatch");
    return {NativePartitionScope::RowLocal,{}};
}

NativeTopNContract topn_contract(d::LogicalOperator &root,NativeTopNRole role,bool codec_candidate) {
    require(role==NativeTopNRole::Local || role==NativeTopNRole::Global,"unknown native Top-N graph role");
    auto *op=&root;
    if(codec_candidate) {
        require(role==NativeTopNRole::Local && native_state_fragment(root),"codec TopN requires local typed values");
        while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1) {
            const auto bindings=op->children.front()->GetColumnBindings();
            require(op->expressions.size()==bindings.size(),"codec TopN changed payload width");
            for(size_t i=0;i<bindings.size();++i) {
                auto *value=op->expressions[i].get();
                require(value->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                    !value->Cast<d::BoundColumnRefExpression>().Depth() && value->Cast<d::BoundColumnRefExpression>().Binding()==bindings[i],
                    "codec TopN changed payload identity");
            }
            op=op->children.front().get();
        }
    }
    if(role==NativeTopNRole::Global)while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children[0].get();
    require(op->type==d::LogicalOperatorType::LOGICAL_TOP_N && op->children.size()==1,"native Top-N graph shape");
    const auto &top=op->Cast<d::LogicalTopN>();auto &child=*op->children[0];
    require(!top.unpruned_offset.IsValid() && top.limit>0 && top.limit<=uint64_t(INT64_MAX) && top.offset<=uint64_t(INT64_MAX)-top.limit &&
        (role!=NativeTopNRole::Local || top.offset==0),"native Top-N graph bounds");
    NativeTopNContract result{role,top.limit,top.offset,{}};
    std::vector<uint32_t> ports;
    if(role==NativeTopNRole::Global)require(row_local(child,ports) && ports.size()==1,"global Top-N input proxy");
    const auto bindings=child.GetColumnBindings();
    for(const auto &order:top.orders) {
        require(order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,"native Top-N direct ordering key");
        const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
        require(ref.Depth()==0 && (order.type==d::OrderType::ASCENDING || order.type==d::OrderType::DESCENDING) &&
            (order.null_order==d::OrderByNullType::NULLS_FIRST || order.null_order==d::OrderByNullType::NULLS_LAST),"native Top-N ordering direction");
        const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
        require(found!=bindings.end(),"native Top-N ordering binding");
        const auto index=static_cast<uint32_t>(found-bindings.begin());
        require(index<child.types.size() && child.types[index]==ref.GetReturnType(),"native Top-N ordering type");
        uint32_t column=index;
        if(role==NativeTopNRole::Global) {
            const auto key=source_key(child,ref.Binding());require(key && key->port==ports[0],"global Top-N source ordering key");column=key->field;
        }
        result.keys.push_back({column,order.type==d::OrderType::DESCENDING,order.null_order==d::OrderByNullType::NULLS_FIRST});
    }
    require(!result.keys.empty(),"native Top-N requires ordering keys");return result;
}

NativePartitionContract topn_partition(d::LogicalOperator &root,NativeTopNRole role,bool codec_candidate) {
    if(role==NativeTopNRole::Global)return partition_contract(root);
    auto *node=&root;
    if(codec_candidate)while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION && node->children.size()==1)node=node->children.front().get();
    require(node->type==d::LogicalOperatorType::LOGICAL_TOP_N && node->children.size()==1,"local Top-N root");
    auto result=partition_contract(*node->children[0]);
    if(codec_candidate)require(result.scope==NativePartitionScope::RowLocal,"codec TopN requires one local input");
    require(result.scope==NativePartitionScope::RowLocal || result.scope==NativePartitionScope::HashJoin ||
        result.scope==NativePartitionScope::HashAggregate || result.scope==NativePartitionScope::HashJoinAggregate,"local Top-N base partition scope");
    return result;
}
} // namespace lemo::native_fragment_detail
