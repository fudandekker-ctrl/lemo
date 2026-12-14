#include "lemo/native_planning/metrics.hpp"
#include "lemo/common/startup_trace.hpp"
#include "fragment_internal.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include "lemo/native_planning/detail/window_limit.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/range.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo {
namespace d = duckdb;
using namespace native_fragment_detail;
namespace native_fragment_detail {
NativeFragment serialize_fragment(d::Connection &connection, NativeLogicalPlan &plan,const std::optional<NativeRangeContract> &range,bool extended_nested_loop,
        const d::LogicalOperator *collection_input, bool expand, bool merge_rows, bool merge_target_id) {
    StartupTrace timing("master", "native_fragment.serialize_total");
    check_version(); require(bool(plan.root), "missing native logical plan");
    const auto environment=capture_native_binding_environment(connection);
    if(!plan.binding_environment.empty())validate_native_binding_environment(connection,plan.binding_environment);
    NativeLogicalPlan sampled_canonical;
    if(range && range->sampled)sampled_canonical=native_sampled_range_plan(connection,*range,native_fragment_sources(*plan.root));
    const auto merge_guard = merge_rows && window_graph(*plan.root)
        ? std::optional<MergeGuardBindings>{bind_merge_guard(connection)} : std::nullopt;
    const auto merge_id_proof = merge_target_id ? std::optional<MergeTargetIdBindings>{bind_merge_target_id_proof(connection)}
        : std::nullopt;
    NativeFragment result;
    result.metrics = native_metrics_markers(*plan.root);
    result.engine_version = d::DuckDB::LibraryVersion();
    for (const auto &name : plan.names) result.names.push_back(name.GetIdentifierName());
    result.types.assign(plan.types.begin(), plan.types.end());
    connection.context->RunFunctionInTransaction([&] {
        {
        StartupTrace timing("master", "native_fragment.analyze_validate");
        result.state_window=state_window_graph(*plan.root);
        if (expand) (void)expand_contract(*connection.context, *plan.root);
        validate_fragment(*plan.root,0,{},extended_nested_loop,result.state_window,range && range->sampled,expand || merge_rows);
        if(result.state_window)prove_state_windows(*connection.context,*plan.root);
        result.partitioning = partition_contract(*plan.root,true);
        result.state_codec = native_state_fragment(*plan.root);
        result.composition = composition_graph(*plan.root);
        result.window = window_graph(*plan.root);
        result.window_frames = window_frames_graph(*plan.root);
        result.window_values = window_values_graph(*plan.root);
        result.window_ranges = window_ranges_graph(*plan.root);
        result.values = values_graph(*plan.root,collection_input);
        result.subqueries = subqueries_graph(*plan.root);
        result.generators = generators_graph(*plan.root);
        result.any_join = any_join_graph(*plan.root);
        result.set_operations = set_operations_graph(*plan.root);
        if(result.generators || result.values || result.subqueries || result.any_join || (result.set_operations && result.partitioning->scope!=NativePartitionScope::HashSet))result.partitioning=NativePartitionContract{};
        if(result.composition && result.partitioning->scope!=NativePartitionScope::HashDistinct && result.partitioning->scope!=NativePartitionScope::HashSet && result.partitioning->scope!=NativePartitionScope::UnionLocal && result.partitioning->scope!=NativePartitionScope::GroupedUnionLocal)result.partitioning=NativePartitionContract{};
        const auto old_contract=partition_contract(*plan.root);
        if(result.partitioning->scope!=NativePartitionScope::HashJoin && !(old_contract==*result.partitioning))result.partitioning=old_contract;
        result.join_keys=result.partitioning->scope==NativePartitionScope::HashJoin && !(old_contract==*result.partitioning);
        if (merge_rows) {
            require(!result.state_codec && !result.state_window && !result.composition && !result.values &&
                !result.generators && !result.subqueries && !result.any_join && !result.set_operations &&
                !result.join_keys && !result.window_ranges && result.metrics.empty(), "MERGE mixed capabilities");
            result.partitioning = merge_actions_contract(*connection.context, *plan.root, merge_guard ? &*merge_guard : nullptr);
            result.merge_rows = true;
        }
        if (merge_id_proof) {
            require(result.window && !result.state_codec && !result.state_window && !result.composition &&
                !result.values && !result.generators && !result.subqueries && !result.any_join &&
                !result.set_operations && !result.join_keys && !result.window_values && !result.window_ranges &&
                result.metrics.empty(), "MERGE target ID mixed capabilities");
            result.partitioning = merge_target_id_contract(*plan.root, *merge_id_proof);
            result.merge_target_id = true;
        }
        require(bool(range) || !range_functions(*plan.root),"native range factory requires explicit range capability");
        if(range && range->sampled) {
            result.composition=false;result.window=false;result.window_frames=false;result.window_values=false;
            result.window_ranges=false;result.values=false;result.subqueries=false;result.generators=false;
            result.any_join=false;result.set_operations=false;
        }
        if(range){require(!result.composition && !result.window && !result.any_join && !result.set_operations && !result.values && !result.subqueries && !result.generators,"native range requires clean graph");result.range=range;result.partitioning=range_partition(*plan.root,*range,sampled_canonical.root.get());result.join_keys=false;}

        }
        StartupTrace timing("master", "native_fragment.encode");
        d::MemoryStream stream;
        d::BinarySerializer::Serialize(*plan.root, stream);
        if (stream.GetPosition() > max_payload)
            throw std::invalid_argument("native fragment payload limit (plan bytes " +
                std::to_string(stream.GetPosition()) + ", limit " + std::to_string(max_payload) + ")");
        Payload payload;
        payload.environment=environment;
        for(auto &source:native_fragment_sources(*plan.root))payload.sources.push_back({std::move(source)});
        payload.outputs.assign(plan.root->types.begin(),plan.root->types.end());
        payload.plan.assign(reinterpret_cast<const char *>(stream.GetData()),stream.GetPosition());
        d::MemoryStream envelope;d::BinarySerializer::Serialize(payload,envelope);
        require(envelope.GetPosition()<=max_payload,"native I/O payload limit");
        result.payload.assign(reinterpret_cast<const char *>(envelope.GetData()),envelope.GetPosition());
    });
    return result;
}
}

NativeFragment serialize_native_rank_fragment(d::Connection &connection,NativeLogicalPlan &plan,const NativeRankContract &rank) {
    auto canonical=native_rank_plan(connection,rank,native_fragment_sources(*plan.root));
    auto result=serialize_fragment(connection,plan,{});result.rank=rank;
    connection.context->RunFunctionInTransaction([&]{result.partitioning=rank_partition(*plan.root,rank,*canonical.root);});
    result.join_keys=false;
    return result;
}

NativeFragment serialize_native_offset_fragment(d::Connection &connection,NativeLogicalPlan &plan,const NativeOffsetContract &offset) {
    auto sources=native_fragment_sources(*plan.root);
    auto canonical=native_offset_plan(connection,offset,sources);
    auto result=serialize_fragment(connection,plan,{});
    result.offset=offset;
    connection.context->RunFunctionInTransaction([&] { result.partitioning=offset_partition(*plan.root,offset,canonical.root.get()); });
    result.join_keys=false;return result;
}

NativeFragment serialize_native_fragment(d::Connection &connection,NativeLogicalPlan &plan) {return serialize_fragment(connection,plan,{});}

std::array<int64_t, 3> native_range_input_bounds(const NativeRangeInputContract &range, uint32_t partition) {
    require(range.partitions>0 && range.partitions<=10000 && partition<range.partitions && range.step!=0 &&
        range.start!=range.end && ((range.start<range.end)==(range.step>0)), "invalid Range input partition domain");
    const __int128 difference=__int128(range.end)-range.start, step=range.step;
    const __int128 rows=difference/step+(difference%step!=0);
    const auto margin=[](__int128 value) {
        return value>INT64_MAX?int64_t(INT64_MAX):value<INT64_MIN?int64_t(INT64_MIN):int64_t(value);
    };
    const auto begin=margin((__int128(partition)*rows/range.partitions)*step+range.start);
    const auto end=margin(((__int128(partition)+1)*rows/range.partitions)*step+range.start);
    const __int128 distance=__int128(end)-begin;
    require(distance/step+(distance%step!=0)<=INT64_MAX,
        "Native Range partition exceeds DuckDB signed ordinal capacity");
    return {begin,end,range.step};
}

namespace native_fragment_detail {
d::LogicalGet &range_input_scan(d::LogicalOperator &root, const NativeRangeInputContract &range, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    if(input_pipeline || input_limits || input_topk || input_sort) {
        auto *node=&root;
        if(input_topk) {
            require(node->type==d::LogicalOperatorType::LOGICAL_TOP_N && node->children.size()==1,
                "partition TopK requires its actual root TopN");
            const auto &top=node->Cast<d::LogicalTopN>();auto &child=*node->children[0];
            require(top.limit>0 && top.limit<=uint64_t(INT64_MAX) && top.offset==0 &&
                !top.unpruned_offset.IsValid() && !top.dynamic_filter && !top.orders.empty(),
                "partition TopK requires a positive local bound without offset");
            const auto bindings=child.GetColumnBindings();
            for(const auto &order:top.orders) {
                require(order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                    "partition TopK requires a direct input ordering slot");
                const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                require(!ref.Depth() && found!=bindings.end() &&
                    ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                    (order.type==d::OrderType::ASCENDING || order.type==d::OrderType::DESCENDING) &&
                    (order.null_order==d::OrderByNullType::NULLS_FIRST || order.null_order==d::OrderByNullType::NULLS_LAST),
                    "partition TopK ordering differs from its actual input");
            }
            node=node->children[0].get();
        }
        size_t local_orders=0;
        while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION || node->type==d::LogicalOperatorType::LOGICAL_FILTER ||
                ((input_limits || input_topk || input_sort) && node->type==d::LogicalOperatorType::LOGICAL_LIMIT) ||
                (input_sort && node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) {
            require(node->children.size()==1,"input evaluator requires a unary operator");
            if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
                if(node->children[0]->type==d::LogicalOperatorType::LOGICAL_GET)break;
                const auto &order=node->Cast<d::LogicalOrder>();auto &child=*node->children[0];
                require(!order.orders.empty() && !order.HasProjectionMap(),"partition Sort requires its complete actual output");
                const auto bindings=child.GetColumnBindings();
                for(const auto &key:order.orders) {
                    require(key.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                        "partition Sort requires a direct input ordering slot");
                    const auto &ref=key.expression->Cast<d::BoundColumnRefExpression>();
                    const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                    require(!ref.Depth() && found!=bindings.end() &&
                        ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                        (key.type==d::OrderType::ASCENDING || key.type==d::OrderType::DESCENDING) &&
                        (key.null_order==d::OrderByNullType::NULLS_FIRST || key.null_order==d::OrderByNullType::NULLS_LAST),
                        "partition Sort ordering differs from its actual input");
                }
                ++local_orders;
            }
            if(node->type==d::LogicalOperatorType::LOGICAL_LIMIT) {
                const auto &limit=node->Cast<d::LogicalLimit>();
                require(limit.limit_val.Type()==d::LimitNodeType::CONSTANT_VALUE &&
                    limit.limit_val.GetConstantValue()<=uint64_t(INT64_MAX) &&
                    (limit.offset_val.Type()==d::LimitNodeType::UNSET ||
                     (limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE && limit.offset_val.GetConstantValue()==0)),
                    "partition input Limit requires a constant bound without offset");
            }
            node=node->children[0].get();
        }
        require(!input_sort || local_orders>0,"partition Sort is missing its explicit local Order");
        return range_input_scan(*node,range,false);
    }
    auto *node=&root;
    if(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        require(node->children.size()==1 && node->expressions.size()==1 &&
            node->expressions[0]->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
            "Range input requires its ordinal output projection");
        const auto &column=node->expressions[0]->Cast<d::BoundColumnRefExpression>();
        const auto bindings=node->children[0]->GetColumnBindings();
        require(bindings.size()==1 && !column.Depth() && column.Binding()==bindings[0] &&
            column.GetReturnType()==d::LogicalType::BIGINT,"Range input output projection differs");
        node=node->children[0].get();
    }
    require(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY && node->children.size()==1,
        "Range input requires its actual native ordering");
    const auto &order=node->Cast<d::LogicalOrder>();
    require(order.orders.size()==1 && order.orders[0].type==(range.step>0?d::OrderType::ASCENDING:d::OrderType::DESCENDING) &&
        order.orders[0].null_order==(range.step>0?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST) &&
        order.orders[0].expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
        "Range input ordering differs from its step");
    node=node->children[0].get();
    require(node->type==d::LogicalOperatorType::LOGICAL_GET,"Range input requires its actual generator");
    auto &get=node->Cast<d::LogicalGet>();
    require(validate_if_integer_series(get) && get.function.GetName()=="range" && !get.bind_data &&
        get.children.size()==1 && get.returned_types==d::vector<d::LogicalType>{d::LogicalType::BIGINT} &&
        get.GetColumnIds().size()==1 && get.projected_input.empty() && !get.table_filters.HasFilters(),
        "Range input requires the fixed exclusive BIGINT generator");
    const auto bindings=get.GetColumnBindings();
    const auto &key=order.orders[0].expression->Cast<d::BoundColumnRefExpression>();
    require(bindings.size()==1 && !key.Depth() && key.Binding()==bindings[0] && key.GetReturnType()==d::LogicalType::BIGINT,
        "Range input ordering has a foreign column");
    auto &seed=*get.children[0];
    require(seed.type==d::LogicalOperatorType::LOGICAL_PROJECTION && seed.children.size()==1 &&
        seed.children[0]->type==d::LogicalOperatorType::LOGICAL_DUMMY_SCAN && seed.children[0]->children.empty() &&
        seed.expressions.size()==3 && get.input_table_types==d::vector<d::LogicalType>(3,d::LogicalType::BIGINT),
        "Range input requires its actual constant parameter tuple");
    const auto bounds=native_range_input_bounds(range,0);
    for(size_t i=0;i<3;++i) {
        const auto &expression=*seed.expressions[i];
        require(expression.GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT && expression.GetReturnType()==d::LogicalType::BIGINT,
            "Range input parameter is not its actual BIGINT constant");
        const auto &value=expression.Cast<d::BoundConstantExpression>().GetValue();
        require(!value.IsNull() && d::BigIntValue::Get(value)==bounds[i],"Range input shared definition differs from native parameters");
    }
    // Admission covers every real partition, even when partition zero is empty.
    for(uint32_t i=0;i<range.partitions;++i)(void)native_range_input_bounds(range,i);
    return get;
}
}

NativeFragment serialize_native_range_input_fragment(d::Connection &connection, NativeLogicalPlan &plan,
        const NativeRangeInputContract &range, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    require(plan.root && range.partitions>1,"partitioned Range requires its actual native plan");
    (void)range_input_scan(*plan.root,range,input_pipeline,input_limits,input_topk,input_sort);
    // Expressions and their native roles are checked by the common serializer.
    auto result=serialize_fragment(connection,plan,{});
    result.range_input=range;result.input_pipeline=input_pipeline;result.input_limits=input_limits;result.input_topk=input_topk;result.input_sort=input_sort;
    result.partitioning=NativePartitionContract{NativePartitionScope::RowLocal,{}};
    return result;
}

void bind_native_range_partition(d::LogicalOperator &root, const NativeRangeInputContract &range, uint32_t partition, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    auto &get=range_input_scan(root,range,input_pipeline,input_limits,input_topk,input_sort);
    const auto bounds=native_range_input_bounds(range,partition);
    for(size_t i=0;i<3;++i)
        get.children[0]->expressions[i]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(bounds[i]));
    const __int128 distance=__int128(bounds[1])-bounds[0];
    const auto rows=distance/bounds[2]+(distance%bounds[2]!=0);
    get.estimated_cardinality=d::idx_t(rows);get.has_estimated_cardinality=true;
    root.estimated_cardinality=d::idx_t(rows);root.has_estimated_cardinality=true;
}

d::LogicalOperator &native_collection_partition_scan(d::LogicalOperator &root, uint32_t partitions, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    if(input_pipeline || input_limits || input_topk || input_sort) {
        auto *node=&root;
        if(input_topk) {
            require(node->type==d::LogicalOperatorType::LOGICAL_TOP_N && node->children.size()==1,
                "partition TopK requires its actual root TopN");
            const auto &top=node->Cast<d::LogicalTopN>();auto &child=*node->children[0];
            require(top.limit>0 && top.limit<=uint64_t(INT64_MAX) && top.offset==0 &&
                !top.unpruned_offset.IsValid() && !top.dynamic_filter && !top.orders.empty(),
                "partition TopK requires a positive local bound without offset");
            const auto bindings=child.GetColumnBindings();
            for(const auto &order:top.orders) {
                require(order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                    "partition TopK requires a direct input ordering slot");
                const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                require(!ref.Depth() && found!=bindings.end() &&
                    ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                    (order.type==d::OrderType::ASCENDING || order.type==d::OrderType::DESCENDING) &&
                    (order.null_order==d::OrderByNullType::NULLS_FIRST || order.null_order==d::OrderByNullType::NULLS_LAST),
                    "partition TopK ordering differs from its actual input");
            }
            node=node->children[0].get();
        }
        size_t local_orders=0;
        while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION || node->type==d::LogicalOperatorType::LOGICAL_FILTER ||
                ((input_limits || input_topk || input_sort) && node->type==d::LogicalOperatorType::LOGICAL_LIMIT) ||
                (input_sort && node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) {
            require(node->children.size()==1,"input evaluator requires a unary operator");
            if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
                const auto &order=node->Cast<d::LogicalOrder>();auto &child=*node->children[0];
                require(!order.orders.empty() && !order.HasProjectionMap(),"partition Sort requires its complete actual output");
                const auto bindings=child.GetColumnBindings();
                for(const auto &key:order.orders) {
                    require(key.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                        "partition Sort requires a direct input ordering slot");
                    const auto &ref=key.expression->Cast<d::BoundColumnRefExpression>();
                    const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                    require(!ref.Depth() && found!=bindings.end() &&
                        ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                        (key.type==d::OrderType::ASCENDING || key.type==d::OrderType::DESCENDING) &&
                        (key.null_order==d::OrderByNullType::NULLS_FIRST || key.null_order==d::OrderByNullType::NULLS_LAST),
                        "partition Sort ordering differs from its actual input");
                }
                ++local_orders;
            }
            if(node->type==d::LogicalOperatorType::LOGICAL_LIMIT) {
                const auto &limit=node->Cast<d::LogicalLimit>();
                require(limit.limit_val.Type()==d::LimitNodeType::CONSTANT_VALUE &&
                    limit.limit_val.GetConstantValue()<=uint64_t(INT64_MAX) &&
                    (limit.offset_val.Type()==d::LimitNodeType::UNSET ||
                     (limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE && limit.offset_val.GetConstantValue()==0)),
                    "partition input Limit requires a constant bound without offset");
            }
            node=node->children[0].get();
        }
        require(!input_sort || local_orders>0,"partition Sort is missing its explicit local Order");
        return native_collection_partition_scan(*node,partitions,false);
    }
    require(partitions > 1 && partitions <= 10000, "parallel collection has an invalid partition domain");
    auto *node = &root;
    if (node->type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        require(node->children.size() == 1, "parallel collection output projection shape");
        const auto bindings = node->children.front()->GetColumnBindings();
        require(node->expressions.size() == bindings.size(), "parallel collection output projection width");
        for (size_t i = 0; i < bindings.size(); ++i) {
            const auto &expression = *node->expressions[i];
            require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                "parallel collection output projection must retain actual columns");
            const auto &column = expression.Cast<d::BoundColumnRefExpression>();
            require(!column.Depth() && column.Binding() == bindings[i], "parallel collection output projection changes column order");
        }
        node = node->children.front().get();
    }
    require(node->type == d::LogicalOperatorType::LOGICAL_CHUNK_GET && node->children.empty(),
        "parallel collection requires its actual standalone native scan");
    const auto &scan = node->Cast<d::LogicalColumnDataGet>();
    require(scan.collection && !scan.chunk_types.empty() && scan.chunk_types.size() <= 10000 &&
        scan.collection->Types() == scan.chunk_types && scan.collection->Count() <= 10000 / scan.chunk_types.size() &&
        scan.collection->Count() >= partitions, "parallel collection has an invalid partition domain");
    const auto &columns = scan.GetColumnIds();
    require(columns.size() == scan.chunk_types.size(), "parallel collection must scan every input column");
    for (size_t i = 0; i < columns.size(); ++i)
        require(columns[i] == i, "parallel collection input column order differs");
    if (&root != node) for (size_t i = 0; i < scan.chunk_types.size(); ++i)
        require(root.expressions[i]->GetReturnType().EqualsIncludingCollation(scan.chunk_types[i]),
            "parallel collection output projection changes column type");
    return *node;
}

NativeFragment serialize_native_collection_fragment(d::Connection &connection, NativeLogicalPlan &plan, uint32_t partitions, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    require(bool(plan.root), "parallel collection requires its actual native root");
    const auto &input = native_collection_partition_scan(*plan.root, partitions,input_pipeline,input_limits,input_topk,input_sort);
    auto result = serialize_fragment(connection, plan, {}, false, &input);
    require(!result.state_codec, "parallel collection requires direct native storage");
    result.collection_partitions = partitions;result.input_pipeline=input_pipeline;result.input_limits=input_limits;result.input_topk=input_topk;result.input_sort=input_sort;
    result.partitioning = NativePartitionContract{NativePartitionScope::RowLocal, {}};
    return result;
}

namespace native_fragment_detail {
bool partial_groups_graph(d::LogicalOperator &root) {
    auto *node=&root;
    while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION && node->children.size()==1) {
        const auto bindings=node->children.front()->GetColumnBindings();
        if(node->expressions.size()!=bindings.size())return false;
        for(size_t i=0;i<bindings.size();++i) {
            const auto &expression=*node->expressions[i];
            if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return false;
            const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
            if(ref.Depth() || ref.Binding()!=bindings[i])return false;
        }
        node=node->children.front().get();
    }
    if(node->type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || node->children.size()!=1 ||
        !node->expressions.empty())return false;
    const auto &aggregate=node->Cast<d::LogicalAggregate>();
    if(aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)return false;
    if(!aggregate.grouping_sets.empty()) {
        const auto &set=aggregate.grouping_sets.front();
        if(set.size()!=aggregate.groups.size())return false;
        for(size_t i=0;i<aggregate.groups.size();++i)if(!set.count(d::ProjectionIndex(i)))return false;
    }
    std::vector<uint32_t> ports;
    return row_local(*node->children.front(),ports) && ports.size()==1 &&
        !native_state_fragment(root) && !composition_graph(root) && !window_graph(root);
}
}

NativeFragment serialize_native_partial_groups_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    // Normalize equivalent duplicate grouping slots to the original group
    // order so the payload still satisfies the original Worker proof.
    auto *groups = plan.root.get();
    auto projected = groups->GetColumnBindings();
    if (native_window_limit::projections(groups, projected) && groups != plan.root.get() &&
            groups->type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
            partial_groups_graph(*groups)) {
        const auto slots = groups->GetColumnBindings();
        const auto &expressions = groups->Cast<d::LogicalAggregate>().groups;
        bool equivalent = projected.size() == slots.size() && slots.size() == expressions.size();
        for (size_t i = 0; equivalent && i < slots.size(); ++i) {
            const auto actual = std::find(slots.begin(), slots.end(), projected[i]);
            equivalent = actual != slots.end() && expressions[i]->Equals(*expressions[actual - slots.begin()]) &&
                plan.root->types.at(i).EqualsIncludingCollation(groups->types.at(i));
        }
        if (equivalent) {
            while (plan.root.get() != groups) {
                auto child = std::move(plan.root->children.front());
                plan.root = std::move(child);
            }
        }
    }
    require(partial_groups_graph(*plan.root),"invalid local grouping graph");
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=NativePartitionContract{NativePartitionScope::PartialGroups,{}};
    return result;
}

NativeFragment serialize_native_window_group_limit_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    require(window_candidate_graph(*plan.root),"invalid local window candidate graph");
    auto result=serialize_native_fragment(connection,plan);
    require(result.window && !result.state_codec && !result.composition && !result.topn && !result.range &&
        !result.values && !result.subqueries && !result.generators && !result.window_values && !result.window_ranges,
        "local window candidate mixed capability");
    result.partitioning=NativePartitionContract{NativePartitionScope::PartialWindow,{}};
    return result;
}

NativeFragment serialize_native_ordered_window_group_limit_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    require(window_candidate_graph(*plan.root,true),"invalid ordered window candidate graph");
    auto result=serialize_native_fragment(connection,plan);
    require(result.window && !result.state_codec && !result.composition && !result.topn && !result.range &&
        !result.values && !result.subqueries && !result.generators && !result.window_values && !result.window_ranges &&
        !result.any_join && !result.set_operations && result.output_lineage.empty(),
        "ordered window candidate mixed capability");
    result.partitioning=ordered_window_candidate_contract(*plan.root);
    result.ordered_window_candidates=true;
    return result;
}

NativeFragment serialize_native_general_window_group_limit_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto *ordered = plan.root.get();
    auto projected = ordered->GetColumnBindings();
    if (native_window_limit::projections(ordered, projected) && ordered != plan.root.get() &&
            projected == ordered->GetColumnBindings() && window_candidate_graph(*ordered, true, true)) {
        while (plan.root.get() != ordered) {
            auto child = std::move(plan.root->children.front());
            plan.root = std::move(child);
        }
    }
    require(window_candidate_graph(*plan.root,true,true),"invalid general ordered window candidate graph");
    auto result=serialize_native_fragment(connection,plan);
    require(result.window && !result.state_codec && !result.composition && !result.topn && !result.range &&
        !result.values && !result.subqueries && !result.generators && !result.window_values && !result.window_ranges &&
        !result.any_join && !result.set_operations && result.output_lineage.empty(),
        "general ordered window candidate mixed capability");
    result.partitioning=ordered_window_candidate_contract(*plan.root,true);
    result.ordered_window_candidates=true;
    result.general_window_candidates=true;
    result.output_lineage=ordered_window_candidate_lineage(*plan.root);
    return result;
}

NativeFragment serialize_native_complete_aggregate_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    if(result.partitioning && result.partitioning->scope==NativePartitionScope::PartialAggregate) {
        const auto complete=complete_export_contract(*plan.root);
        require(bool(complete),"complete state export has no proven grouping domain");
        result.partitioning=*complete;
    }
    return result;
}

bool native_fragment_detail::ordered_join_wide_payload_graph(d::LogicalOperator &root) {
    const auto allowed = [](const auto &types) {
        return std::all_of(types.begin(), types.end(), [](const auto &type) {
            return !native_value_codec_type(type) ||
                type.EqualsIncludingCollation(d::LogicalType::HUGEINT);
        });
    };
    const auto sources = native_fragment_sources(root);
    return allowed(root.types) && std::all_of(sources.begin(), sources.end(),
        [&](const auto &source) { return allowed(source.types); });
}

NativeFragment serialize_native_ordered_join_fragment(d::Connection &connection,NativeLogicalPlan &plan,bool left_outer,uint32_t existence,uint32_t outer,bool retain_lineage) {
    auto result=serialize_native_fragment(connection,plan);
    require(!result.composition && !result.window &&
        (!result.state_codec || left_outer || (!existence && ordered_join_wide_payload_graph(*plan.root))) &&
        !result.any_join && !result.set_operations && !result.values && result.subqueries == (existence == 3) &&
        !result.generators && !result.topn && !result.range && !result.window_frames && !result.window_values &&
        !result.window_ranges, "ordered Join requires ordinary graph with qualified payload");
    result.partitioning=ordered_join_contract(*plan.root,left_outer,existence,outer);
    if (retain_lineage) {
        require(!existence && outer != 2, "ordered output lineage requires Inner, LeftOuter or RightOuter");
        result.output_lineage = ordered_join_lineage(*plan.root, *result.partitioning, left_outer, outer == 1);
    }
    result.ordered_existence_join=existence;
    result.ordered_outer_join=outer;
    result.ordered_left_join=left_outer;
    result.join_keys=true;result.ordered_join=true;
    return result;
}

NativeFragment serialize_native_composite_join_fragment(d::Connection &connection,NativeLogicalPlan &plan,
    std::optional<NativeBroadcastJoin> broadcast,bool inherited_domain) {
    auto result=serialize_native_fragment(connection,plan);
    require(!result.composition && !result.window && !result.any_join && !result.set_operations &&
        !result.values && !result.subqueries && !result.generators && !result.topn && !result.range &&
        !result.window_frames && !result.window_values && !result.window_ranges,"composite Join requires ordinary graph");
    result.partitioning=broadcast?broadcast_contract(*plan.root,*broadcast,true):partition_contract(*plan.root,true,false,true);
    require(result.partitioning->scope==(broadcast?NativePartitionScope::BroadcastJoin:NativePartitionScope::HashJoin) &&
        result.partitioning->keys.size()>2,"composite Join key tuple proof missing");
    result.composite_join_keys=true;result.join_keys=true;
    if(inherited_domain) {
        const std::optional<uint32_t> stream_port = broadcast ? std::optional<uint32_t>(broadcast->probe_port) : std::nullopt;
        result.output_lineage=retained_lineage(*plan.root,stream_port,true);
        require(!broadcast || !result.output_lineage.empty(),
            "composite Broadcast reuse requires visible stream-side lineage");
        result.preserved_join_lineage=true;result.composite_join_reuse=true;
    }
    return result;
}

NativeFragment serialize_native_composite_set_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=partition_contract(*plan.root,false,false,false,false,false,true);
    require(result.set_operations && result.composition && result.partitioning->scope==NativePartitionScope::HashSet &&
        result.partitioning->keys.size()>2 && result.partitioning->keys.size()%2==0,"composite Set requires complete corresponding tuples");
    result.composite_set_keys=true;
    return result;
}

NativeFragment serialize_native_composite_distinct_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=partition_contract(*plan.root,false,false,false,false,true);
    require(result.composition && result.partitioning->scope==NativePartitionScope::HashDistinct && result.partitioning->keys.size()>1,
        "composite Distinct requires a complete supported tuple");
    result.composite_distinct_keys=true;
    return result;
}

NativeFragment serialize_native_composite_window_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=partition_contract(*plan.root,false,false,false,true);
    require(result.window && !result.state_window && result.partitioning->scope==NativePartitionScope::HashWindow && result.partitioning->keys.size()>1,
        "composite Window requires a complete supported partition tuple");
    result.composite_window_keys=true;
    return result;
}

void attach_native_dedup_lineage(NativeFragment &fragment,NativeLogicalPlan &plan) {
    require(fragment.partitioning && fragment.composition && !fragment.ordered_distinct &&
        (fragment.partitioning->scope==NativePartitionScope::HashDistinct || fragment.partitioning->scope==NativePartitionScope::HashSet) &&
        !fragment.window && !fragment.join_keys && !fragment.any_join && !fragment.subqueries && !fragment.values && !fragment.generators &&
        !fragment.topn && !fragment.range,"dedup lineage requires ordinary DISTINCT or Set");
    fragment.output_lineage=retained_lineage(*plan.root,{},false,false,false,false,true);
    require(!fragment.output_lineage.empty(),"dedup lineage has no visible original column");fragment.dedup_lineage=true;
}

void attach_native_window_lineage(NativeFragment &fragment,NativeLogicalPlan &plan) {
    require(fragment.window && !fragment.state_window && fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashWindow &&
        !fragment.composition && !fragment.join_keys && !fragment.any_join && !fragment.set_operations &&
        !fragment.subqueries && !fragment.values && !fragment.generators && !fragment.topn && !fragment.range,
        "Window lineage requires an isolated partitioned Window");
    fragment.output_lineage=retained_lineage(*plan.root,{},false,false,true);
    require(!fragment.output_lineage.empty(),"Window lineage has no retained input column");
    fragment.window_lineage=true;
}

void attach_native_aggregate_lineage(NativeFragment &fragment,NativeLogicalPlan &plan,bool composite) {
    require(fragment.partitioning && (fragment.partitioning->scope==NativePartitionScope::HashAggregate ||
        fragment.partitioning->scope==NativePartitionScope::PartialAggregate || fragment.partitioning->scope==NativePartitionScope::PartialGroups),
        "aggregate lineage requires ordinary grouped aggregate");
    if(composite) {
        const auto actual=ordinary_aggregate_partition(*plan.root);
        require(actual.scope==NativePartitionScope::HashAggregate && actual.keys.size()>1,"aggregate tuple proof missing");
        fragment.partitioning->keys=actual.keys;fragment.composite_aggregate_lineage=true;
    }
    fragment.output_lineage=retained_lineage(*plan.root,{},false,true,false,composite);
    require(!fragment.output_lineage.empty(),"aggregate lineage has no direct visible grouping key");
    fragment.aggregate_lineage=true;
}

NativeFragment serialize_native_hash_lineage_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    require(result.partitioning && (result.partitioning->scope==NativePartitionScope::RowLocal ||
        result.partitioning->scope==NativePartitionScope::HashJoin),"Hash lineage requires local or Hash Join graph");
    require(!result.composition && !result.window && !result.any_join && !result.set_operations &&
        !result.values && !result.subqueries && !result.generators && !result.topn && !result.range &&
        !result.window_frames && !result.window_values && !result.window_ranges, "Hash lineage requires an ordinary graph");
    // Codec projections may carry private payload columns. Only unchanged direct
    // columns receive lineage; pack/unpack expressions are never identity proof.
    result.output_lineage=retained_lineage(*plan.root,{},true);
    result.preserved_join_lineage=result.output_lineage!=retained_lineage(*plan.root);
    require(!result.output_lineage.empty(),"Hash lineage has no direct retained output");
    return result;
}

NativeFragment serialize_native_range_fragment(d::Connection &connection,NativeLogicalPlan &plan,const NativeRangeContract &range) {return serialize_fragment(connection,plan,range);}

NativeFragment serialize_native_map_fragment(d::Connection &connection, NativeLogicalPlan &plan,
    uint32_t probe, const std::vector<uint32_t> &builds) {
    auto result = serialize_native_fragment(connection, plan);
    require(!result.generators && !result.subqueries && !result.values && !result.any_join &&
        !result.set_operations && !result.window && !result.composition,
        "Map pipeline requires a clean ordinary graph");
    result.partitioning = map_contract(*plan.root, probe, builds);
    result.join_keys = true;
    return result;
}

NativeFragment serialize_native_broadcast_fragment(d::Connection &connection,NativeLogicalPlan &plan,NativeBroadcastJoin roles, bool retain_hash_lineage) {
    auto result=serialize_native_fragment(connection,plan);
    bool hugeint_payload=false;
    if (result.state_codec && !retain_hash_lineage) {
        bool has_hugeint=false;
        const auto supported=[&](const d::LogicalType &type) {
            const bool hugeint=type.EqualsIncludingCollation(d::LogicalType::HUGEINT);
            has_hugeint|=hugeint;
            return !native_value_codec_type(type) || hugeint;
        };
        const auto sources=native_fragment_sources(*plan.root);
        const bool source_types=std::all_of(sources.begin(),sources.end(),[&](const auto &source) {
            return std::all_of(source.types.begin(),source.types.end(),supported);
        });
        hugeint_payload=source_types && std::all_of(result.types.begin(),result.types.end(),supported) && has_hugeint;
    }
    require(!result.generators && !result.subqueries && !result.values && !result.any_join && !result.set_operations &&
        !result.window && !result.composition && (!result.state_codec || retain_hash_lineage || hugeint_payload),
        "native Broadcast requires clean ordinary Join graph");
    result.partitioning=broadcast_contract(*plan.root,roles);result.join_keys=true;
    if (retain_hash_lineage || hugeint_payload) {
        result.output_lineage=retained_lineage(*plan.root,roles.probe_port,true);
        result.preserved_join_lineage=result.output_lineage!=retained_lineage(*plan.root,roles.probe_port);
        require(!result.output_lineage.empty(),"Broadcast Hash lineage requires direct preserved output");
    }
    return result;
}

NativeFragment serialize_native_partitioned_subquery_fragment(d::Connection &connection,NativeLogicalPlan &plan,uint32_t probe,const std::vector<uint32_t> &builds) {
    auto result=serialize_fragment(connection,plan,{},true);
    require(!result.topn && !result.range && !result.join_keys,"closed subquery mixed execution capabilities");
    connection.context->RunFunctionInTransaction([&] {
        result.partitioning = partitioned_subquery_contract(*connection.context, *plan.root, probe, builds);
    });
    result.partitioned_subquery=true;return result;
}

NativeFragment serialize_native_ordered_distinct_fragment(d::Connection &connection,NativeLogicalPlan &plan,bool composite_keys) {
    auto result=serialize_native_fragment(connection,plan);
    require(result.composition && !result.generators && !result.subqueries && !result.values && !result.any_join &&
        !result.set_operations && !result.window && !result.topn && !result.range && !result.join_keys,
        "DISTINCT ON requires an isolated native selection region");
    result.partitioning=partition_contract(*plan.root,false,true,false,false,composite_keys);
    require(result.partitioning->scope==NativePartitionScope::HashDistinct,"DISTINCT ON target group proof missing");
    require(!composite_keys || result.partitioning->keys.size()>1,"composite DISTINCT ON requires multiple target keys");
    result.ordered_distinct=true;result.composite_distinct_keys=composite_keys;
    return result;
}

NativeFragment serialize_native_partitioned_nested_loop_fragment(d::Connection &connection,NativeLogicalPlan &plan,NativeBroadcastJoin roles) {
    auto result = serialize_fragment(connection,plan,{},true);
    require(!result.generators && !result.subqueries && !result.values && !result.set_operations &&
        !result.window && !result.composition && !result.join_keys && !result.topn && !result.range,
        "non-equi Join requires clean graph");
    auto *join=plan.root.get();while(join->type==d::LogicalOperatorType::LOGICAL_PROJECTION && join->children.size()==1)join=join->children[0].get();
    result.extended_nested_loop=join->type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        join->Cast<d::LogicalComparisonJoin>().join_type!=d::JoinType::INNER;
    if(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
        for(const auto &condition:join->Cast<d::LogicalComparisonJoin>().conditions)
            result.extended_nested_loop=result.extended_nested_loop || !condition.IsComparison() ||
                condition.GetComparisonType()==d::ExpressionType::COMPARE_EQUAL || condition.GetComparisonType()==d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    result.extended_nested_loop=result.extended_nested_loop || result.state_codec;
    std::vector<uint32_t> left;
    require(row_local(*join->children[0],left) && left.size()==1,"nested-loop left source is not isolated");
    result.left_build_nested_loop=roles.build_port==left[0] &&
        (join->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
         join->Cast<d::LogicalJoin>().join_type==d::JoinType::INNER);
    result.partitioning = nested_loop_contract(*plan.root,roles,result.extended_nested_loop,result.left_build_nested_loop);
    return result;
}

NativeFragment serialize_native_full_outer_stage_fragment(d::Connection &connection,NativeLogicalPlan &plan,uint32_t phase) {
    auto result=serialize_fragment(connection,plan,{});
    require(!result.state_codec && !result.composition && !result.values && !result.generators && !result.subqueries &&
        !result.any_join && !result.set_operations && !result.join_keys && !result.topn && !result.range &&
        result.window==(phase==1),"Full BNLJ phase has mixed native capabilities");
    d::unique_ptr<d::BoundWindowExpression> numbering;
    if(phase==1)numbering=native_full_join_row_number(connection);
    result.partitioning=full_outer_stage_contract(*plan.root,phase,numbering.get());result.full_outer_stage=phase;return result;
}

NativeFragment serialize_native_replicate_rows_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_fragment(connection, plan, {});
    require(result.generators && !result.composition && !result.window &&
        !result.values && !result.subqueries && !result.any_join && !result.set_operations &&
        !result.join_keys && !result.range && !result.topn, "ReplicateRows mixed capabilities");
    result.partitioning = replicate_rows_contract(*plan.root, result.state_codec);
    result.replicate_rows = true;
    return result;
}

NativeFragment serialize_native_merge_target_id_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    return serialize_fragment(connection, plan, {}, false, nullptr, false, false, true);
}

NativeFragment serialize_native_merge_rows_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    return serialize_fragment(connection, plan, {}, false, nullptr, false, true);
}

NativeFragment serialize_native_expand_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_fragment(connection, plan, {}, false, nullptr, true);
    require(!result.state_codec && !result.composition && !result.window && !result.values &&
        !result.generators && !result.subqueries && !result.any_join && !result.set_operations &&
        !result.join_keys && !result.range && !result.topn, "Expand mixed capabilities");
    result.expand = true;
    result.partitioning = NativePartitionContract{NativePartitionScope::RowLocal, {}};
    return result;
}

NativeFragment serialize_native_seeded_generator_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    require(result.generators && !result.subqueries && !result.values && !result.composition && !result.window &&
        !result.any_join && !result.set_operations && !result.join_keys && !result.topn && !result.range && result.output_lineage.empty(),
        "partitioned Generator mixed capabilities");
    result.partitioning=seeded_generator_contract(*plan.root,result.metrics); result.seeded_generator=true;
    return result;
}

NativeFragment serialize_native_local_pipeline_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_native_fragment(connection,plan);
    require(!result.composition && !result.window && !result.any_join && !result.set_operations &&
        !result.subqueries && !result.generators && !result.values && !result.join_keys && !result.topn && !result.range,
        "local pipeline mixed capabilities");
    result.zero_limit = local_pipeline_zero_limit(*plan.root);
    result.partitioning = local_pipeline_contract(*plan.root, result.zero_limit);
    result.local_pipeline = true;
    return result;
}

NativeFragment serialize_native_local_sort_lineage_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_native_fragment(connection, plan);
    require(!result.composition && !result.window && !result.state_window && !result.any_join &&
        !result.set_operations && !result.subqueries && !result.generators && !result.values &&
        !result.join_keys && !result.topn && !result.range && !result.offset && !result.rank &&
        !result.aggregate_lineage && !result.window_lineage && !result.dedup_lineage &&
        !result.preserved_join_lineage && !result.partition_pairs,
        "local Sort lineage mixed capabilities");
    result.output_lineage = local_sort_lineage(*plan.root);
    result.partitioning = NativePartitionContract{NativePartitionScope::RowLocal, {}};
    result.local_pipeline = true;
    result.local_sort_lineage = true;
    return result;
}

NativeFragment serialize_native_topn_fragment(d::Connection &connection,NativeLogicalPlan &plan,NativeTopNRole role) {
    auto result=serialize_native_fragment(connection,plan);
    connection.context->RunFunctionInTransaction([&] {
        require(!result.composition && !result.window && !result.any_join && !result.set_operations,"composition, window or arbitrary Join graph cannot carry local Top-N metadata");
        const bool codec_candidate=role==NativeTopNRole::Local && result.state_codec;
        result.topn_codec_candidate=codec_candidate;
        result.topn=topn_contract(*plan.root,role,codec_candidate);result.partitioning=topn_partition(*plan.root,role,codec_candidate);
        require(role!=NativeTopNRole::Global || result.partitioning->scope==NativePartitionScope::Single,"global Top-N complete domain");
    });
    return result;
}


} // namespace lemo
