#include "lemo/spark_task/generate.hpp"
#include "lemo/spark_task/full_outer_join.hpp"
#include "lemo/spark_task/replicate_rows.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/native_scalar/native_scalar_eval_exec.hpp"
#include "lemo/spark_task/join.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/common/startup_trace.hpp"
#include <duckdb/planner/subquery/flatten_dependent_join.hpp>
#include <duckdb/main/client_config.hpp>
#include <duckdb/main/settings.hpp>
#include "lemo/spark_task/metrics.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/spark_task/expand.hpp"
#include "lemo/spark_task/merge_rows.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <unordered_map>
#include <unordered_set>
namespace lemo {
namespace {
namespace e=execution;namespace c=catalyst;namespace d=duckdb;
void require(bool condition,const char *message){if(!condition)throw std::invalid_argument(message);}
template<class Aggregate> execution::aggregate::AggregateExecRequest aggregate_request(const Aggregate &aggregate) {
    return {aggregate.required_child_distribution_expressions(),aggregate.is_streaming(),aggregate.num_shuffle_partitions(),
        aggregate.grouping_expressions(),aggregate.aggregate_expressions(),aggregate.aggregate_attributes(),aggregate.initial_input_buffer_offset(),
        aggregate.result_expressions(),aggregate.child()};
}
void validate_layout(const e::SparkPlan &node,d::LogicalOperator &native, bool types_resolved = false){
    if (!types_resolved) native.ResolveOperatorTypes();
    const auto output=node.output();
    require(native.types.size()==output.size(),"Native Task region output width differs from its physical node");
    for(size_t i=0;i<output.size();++i)require(native.types[i].EqualsIncludingCollation(output[i]->data_type()),
        "Native Task region output type differs from its physical node");
}
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_task_region(d::Connection &connection,
    const e::SparkPlan::Ptr &root,const std::vector<NativeTaskInputBinding> &inputs,NativeTaskRegionOptions options){
    StartupTrace timing("master", "native_region.build_bind");
    require(bool(root) && bool(options.allocate_index),"Native Task region requires a root and owning index allocator");
    std::unordered_map<const e::SparkPlan *,const NativeTaskInputBinding *> boundaries;
    for(const auto &input:inputs){
        require(bool(input.boundary) && bool(input.build),"Native Task input boundary and provider are required");
        require(!c::CurrentAccess::get().cast<const e::PlanLater>(input.boundary),"PlanLater is unresolved and cannot be a native Task input");
        require(boundaries.emplace((input.boundary ? &*input.boundary : nullptr),&input).second,"Duplicate physical identity in native Task input bindings");
    }
    std::unordered_set<uint64_t> indexes;
    std::unordered_set<uint64_t> *provider_reservations=nullptr;
    NativeTaskIndexAllocator allocate=[&]{
        const auto index=options.allocate_index();
        require(indexes.insert(index.index).second,"Native Task table index allocator returned a colliding index");
        if(provider_reservations)provider_reservations->insert(index.index);return index;
    };
    std::function<void(d::LogicalOperator &,const std::unordered_set<uint64_t> &)> register_input;
    std::unordered_set<uint64_t> input_indexes;
    register_input=[&](d::LogicalOperator &input,const std::unordered_set<uint64_t> &reserved){
        auto owned_indexes=input.GetTableIndex();
        // DuckDB EmptyResult retains bindings but inherits the empty default
        // GetTableIndex(). Admit external binder indexes only after checking
        // these binding identities too; multiple columns may share one index.
        if(input.type==d::LogicalOperatorType::LOGICAL_EMPTY_RESULT){
            for(const auto &binding:input.GetColumnBindings())
                if(std::find(owned_indexes.begin(),owned_indexes.end(),binding.table_index)==owned_indexes.end())
                    owned_indexes.push_back(binding.table_index);
        }
        for(const auto &index:owned_indexes){
            require(input_indexes.insert(index.index).second,"Native Task input table indexes collide across input occurrences");
            // The provider can use the shared allocator, or an existing native
            // binder's fresh indexes. Both enter this one collision registry.
            if(!reserved.count(index.index))require(indexes.insert(index.index).second,"Native Task input table index collides with the region");
        }
        for(auto &child:input.children)register_input(*child,reserved);
    };
    const auto observe = [&](const e::CollectMetricsExec &collector, d::unique_ptr<d::LogicalOperator> child) {
        auto definition = compile_metrics_aggregation(connection, collector.metric_expressions(), collector.child()->output());
        require(definition.identity == collector.accumulator()->definition_identity(),
            "metric binding environment changed before Task compilation");
        return d::make_uniq<LogicalMetricsFilter>(
            TaskMetricsBinding{collector.accumulator_id(), std::move(definition)}, std::move(child));
    };
    std::unordered_set<const e::SparkPlan *> used_inputs;
    std::function<d::unique_ptr<d::LogicalOperator>(const e::SparkPlan::Ptr &)> compile;
    compile=[&](const e::SparkPlan::Ptr &node)->d::unique_ptr<d::LogicalOperator>{
        require(!c::CurrentAccess::get().cast<const e::PlanLater>(node),"PlanLater must be resolved before native Task compilation");
        if(const auto boundary=boundaries.find((node ? &*node : nullptr));boundary!=boundaries.end()){
            std::unordered_set<uint64_t> reserved;
            provider_reservations=&reserved;
            d::unique_ptr<d::LogicalOperator> native;
            try { native=boundary->second->build(connection,allocate); }
            catch(...) { provider_reservations=nullptr;throw; }
            provider_reservations=nullptr;
            require(bool(native),"Native Task input provider returned no subtree");register_input(*native,reserved);
            used_inputs.insert((node ? &*node : nullptr));validate_layout(*node,*native);return native;
        }
        if (const auto collector = c::CurrentAccess::get().cast<const e::CollectMetricsExec>(node)) {
            auto native = observe(*collector, compile(collector->child()));
            validate_layout(*node, *native);
            return native;
        }
        if (const auto limit = c::CurrentAccess::get().cast<const e::BaseLimitExec>(node); limit && limit->limit() >= 0) {
            const auto collector = native_local_limit_metrics(*limit);
            if (collector && !boundaries.count(&*collector)) {
                require(e::exchange::ValidateRequirements::validate_node(*limit),
                    "Native LocalLimit has unmet physical requirements");
                // Observe the sliced output. The unchanged LocalLimit schema carries all metric inputs.
                auto limited = compile_native_limit(*limit, compile(collector->child()));
                auto native = observe(*collector, std::move(limited));
                validate_layout(*node, *native);
                return native;
            }
            require_native_metrics_full_input(limit->child());
        }
        if (const auto broadcast=c::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(node)) {
            require(e::exchange::ValidateRequirements::validate_node(*node),"Native broadcast hash join has unmet physical requirements");
            auto left=compile(broadcast->left());auto right=compile(broadcast->right());
            std::optional<NativeJoinIndexes> join_indexes;
            if(broadcast->is_null_aware_anti_join() || c::CurrentAccess::get().cast<const c::LeftSingle>(broadcast->join_type()) || c::CurrentAccess::get().cast<const c::ExistenceJoin>(broadcast->join_type())) {
                const auto mark=allocate();const auto projection=allocate();const auto payload=allocate();const auto row_identity=allocate();
                join_indexes=NativeJoinIndexes{mark,projection,payload,row_identity};
            }
            auto native=compile_native_broadcast_hash_join(connection,*broadcast,std::move(left),std::move(right),join_indexes);
            validate_layout(*node,*native);return native;
        }
        if (const auto broadcast=c::CurrentAccess::get().cast<const e::joins::BroadcastNestedLoopJoinExec>(node)) {
            require(e::exchange::ValidateRequirements::validate_node(*node),"Native broadcast join has unmet physical requirements");
            auto left=compile(broadcast->left());auto right=compile(broadcast->right());
            std::optional<NativeJoinIndexes> join_indexes;
            if(c::CurrentAccess::get().cast<const c::LeftSingle>(broadcast->join_type()) ||
                    c::CurrentAccess::get().cast<const c::ExistenceJoin>(broadcast->join_type()) ||
                    c::CurrentAccess::get().cast<const c::NullableMarkJoin>(broadcast->join_type())) {
                const auto mark=allocate();const auto projection=allocate();const auto payload=allocate();const auto row_identity=allocate();
                join_indexes=NativeJoinIndexes{mark,projection,payload,row_identity};
            }
            auto native=compile_native_broadcast_nested_loop_join(connection,*broadcast,std::move(left),std::move(right),join_indexes);
            validate_layout(*node,*native);return native;
        }
        if (const auto cartesian=c::CurrentAccess::get().cast<const e::joins::CartesianProductExec>(node)) {
            require(e::exchange::ValidateRequirements::validate_node(*node),"Native CartesianProduct has unmet physical requirements");
            auto left=compile(cartesian->left());auto right=compile(cartesian->right());
            auto native=compile_native_cartesian_product(connection,*cartesian,std::move(left),std::move(right));
            validate_layout(*node,*native);return native;
        }
        if (c::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(node) || c::CurrentAccess::get().cast<const e::joins::ShuffledHashJoinExec>(node)) {
            require(e::exchange::ValidateRequirements::validate_node(*node),"Native Task join has unmet physical distribution or ordering requirements");
            require(node->children().size()==2,"Native Task join requires two children");
            auto left=compile(node->children()[0]);auto right=compile(node->children()[1]);
            const auto &join=static_cast<const e::joins::ShuffledJoin &>(*node);
            std::optional<NativeJoinIndexes> join_indexes;
            if(c::CurrentAccess::get().cast<const c::LeftSingle>(join.join_type()) || c::CurrentAccess::get().cast<const c::ExistenceJoin>(join.join_type())) {
                const auto mark=allocate();const auto projection=allocate();const auto payload=allocate();const auto row_identity=allocate();
                join_indexes=NativeJoinIndexes{mark,projection,payload,row_identity};
            }
            auto native=compile_native_shuffled_join(connection,join,std::move(left),std::move(right),join_indexes);
            validate_layout(*node,*native);return native;
        }
        if(const auto candidate=c::CurrentAccess::get().cast<const e::window::WindowGroupLimitExec>(node)) {
            require(e::exchange::ValidateRequirements::validate_node(*candidate),
                "Native WindowGroupLimit has unmet distribution or ordering requirements");
            auto child=compile(candidate->child());
            const auto window_index=allocate();
            const auto projection_index=allocate();
            auto native=compile_native_window_group_limit(connection,*candidate,std::move(child),window_index,projection_index);
            validate_layout(*node,*native);return native;
        }
        if(const auto window=c::CurrentAccess::get().cast<const e::window::WindowExec>(node)) {
            require(e::exchange::ValidateRequirements::validate_node(*window),
                "Native Task Window has unmet complete-input or ordering requirements");
            auto child=compile(window->child());
            const auto window_index=allocate();
            bool private_values=false;
            for(const auto &named:window->window_expressions()) {
                const auto alias=c::CurrentAccess::get().cast<const c::Alias>(named);
                const auto expression=alias?c::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):nullptr;
                if(!expression)continue;
                const auto aggregate=c::CurrentAccess::get().cast<const c::AggregateExpression>(expression->window_function());
                private_values|=bool(c::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function())) ||
                    (aggregate && !aggregate->filter() && native_tuple_count(*aggregate->aggregate_function()));
            }
            std::optional<d::TableIndex> zero_input_projection,value_input_projection;
            if (window->child()->output().empty() || private_values) zero_input_projection=allocate();
            if(private_values)value_input_projection=allocate();
            auto native=compile_native_window(connection,*window,std::move(child),window_index,zero_input_projection,value_input_projection);
            validate_layout(*node,*native);return native;
        }
        const auto project=::lemo::native_project_view(node);
        const auto filter=c::CurrentAccess::get().cast<const e::FilterExec>(node);
        const auto sort=c::CurrentAccess::get().cast<const e::SortExec>(node);
        const auto limit=c::CurrentAccess::get().cast<const e::BaseLimitExec>(node);
        const auto aggregate=c::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(node);
        const auto expand=c::CurrentAccess::get().cast<const e::ExpandExec>(node);
        const auto merge=c::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(node);
        const auto replicate=c::CurrentAccess::get().cast<const e::ReplicateRowsExec>(node);
        const auto generate=c::CurrentAccess::get().cast<const e::GenerateExec>(node);
        const auto full=c::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(node);
        const auto hash=c::CurrentAccess::get().cast<const e::aggregate::HashAggregateExec>(node);
        if(!project && !filter && !sort && !aggregate && !hash && !expand && !merge && !replicate && !generate && !full && !limit)throw std::invalid_argument("Unsupported physical node " + node->node_name() + " in closed native Task region; explicit input binding or implementation required");
        if(!e::exchange::ValidateRequirements::validate_node(*node))throw std::invalid_argument("Native Task region has unmet physical distribution or ordering requirements at " + node->node_name());
        require(node->children().size()==1,"Native unary region node must have one child");
        auto native=compile(node->children()[0]);
        bool resolved_wrapper = false;
        if (const auto eval = c::CurrentAccess::get().cast<const e::native_scalar::NativeScalarEvalExec>(node))
            native = compile_native_scalar_eval(connection, eval, std::move(native), allocate);
        else if (project && projects_merge_target_id(*project)) {
            const auto window = allocate();
            const auto projection = allocate();
            native = compile_native_merge_target_id(connection, *project, std::move(native), window, projection);
        }
        else if(project) {
            native=compile_native_project(connection,*project,std::move(native),allocate(),true);
            resolved_wrapper = true;
        } else if(filter) {
            native=compile_native_filter(connection,*filter,std::move(native),true);
            resolved_wrapper = true;
        }
        else if(full){const auto index=allocate();const auto aggregate=allocate();native=compile_native_full_outer_stage(connection,*full,std::move(native),index,aggregate);}
        else if(generate){
            const auto capture=allocate();const auto parameters=allocate();const auto series=allocate();const auto output=allocate();
            native=compile_native_collection_generate(connection,*generate,std::move(native),capture,parameters,series,output);
            if (auto metric=generate->native_output_rows_metric())
                native=d::make_uniq<LogicalMetricsFilter>(bind_native_output_rows_metric(connection,metric),std::move(native));
        }
        else if(replicate){const auto parameters=allocate();const auto range=allocate();const auto projection=allocate();native=compile_native_replicate_rows(connection,*replicate,std::move(native),parameters,range,projection);}
        else if(expand){const auto unnest=allocate();const auto projection=allocate();native=compile_native_expand(connection,*expand,std::move(native),unnest,projection);}
        else if(merge) {
            const auto unnest = allocate();
            const auto projection = allocate();
            std::optional<d::TableIndex> cardinality;
            if (merge->check_cardinality()) cardinality = allocate();
            native = compile_native_merge_actions(connection, *merge, std::move(native), unnest, projection, cardinality);
        }
        else if(sort)native=compile_native_sort(connection,*sort,std::move(native));
        else if(limit)native=compile_native_limit(*limit,std::move(native));
        else {
            const auto request=aggregate?aggregate_request(*aggregate):aggregate_request(*hash);
            if(hash)require((options.qualify_hash_aggregate ? options.qualify_hash_aggregate(connection,*hash) :
                qualify_native_hash_aggregate(connection,request))==hash->native_support(),
                "Native hash aggregate qualification changed; replan its binding environment");
            const auto domain=options.distinct_inputs?options.distinct_inputs(*node):NativeAggregateDistinctInput::NoDistinct;
            native=compile_native_aggregate_phase(connection,request,std::move(native),{allocate(),allocate(),allocate(),allocate()},domain);
            // DuckDB owns local algorithm choice. Re-establish the source
            // SortAggregate's declared ordering if the native aggregate hashes.
            const auto ordering=aggregate?aggregate->output_ordering():c::SortOrder::Ordering{};
            if(!ordering.empty()){
                CatalystExpressionCompiler compiler(connection,c::AttributeSeq(aggregate->output()));
                const auto bindings=native->GetColumnBindings();d::vector<d::BoundOrderByNode> orders;
                for(const auto &key:ordering){
                    auto bound=compiler.compile_order(*compiler.bind_order(key));
                    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(bound.expression,[&](auto &reference,auto &expression){
                        require(reference.Index()<bindings.size(),"Native aggregate output ordering slot outside its layout");
                        expression=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
                    });orders.push_back(std::move(bound));
                }
                auto ordered=d::make_uniq<d::LogicalOrder>(std::move(orders));ordered->children.push_back(std::move(native));native=std::move(ordered);
            }
        }
        validate_layout(*node,*native,resolved_wrapper);return native;
    };
    auto result=compile(root);
    const auto has_dependent=[](const auto &self,const d::LogicalOperator &node)->bool {
        if(node.type==d::LogicalOperatorType::LOGICAL_DEPENDENT_JOIN)return true;
        for(const auto &child:node.children)if(self(self,*child))return true;
        return false;
    };
    if(has_dependent(has_dependent,*result)) {
        require(options.binder,"native dependent Join requires the same Task index-owning binder");
        // Task source proofs and restore recognize the native Delim Join.
        // Keep it during Task lowering instead of rewriting it to a CTE.
        using DelimSetting = d::DelimJoinAsCteSetting;
        auto &context = *connection.context;
        auto &config = d::ClientConfig::GetConfig(context);
        const bool was_set = config.user_settings.IsSet(DelimSetting::SettingIndex);
        const bool previous = d::Settings::Get<DelimSetting>(context);
        const d::ScopedConfigSetting keep_delim(config, [](d::ClientConfig &local) {
            local.user_settings.SetUserSetting(DelimSetting::SettingIndex, d::Value::BOOLEAN(false));
        }, [was_set, previous](d::ClientConfig &local) {
            if (was_set) local.user_settings.SetUserSetting(DelimSetting::SettingIndex, d::Value::BOOLEAN(previous));
            else local.user_settings.ClearSetting(DelimSetting::SettingIndex);
        });
        result=d::FlattenDependentJoins::DecorrelateIndependent(*options.binder,std::move(result));
        require(!has_dependent(has_dependent,*result),"native dependent Join survived its mandatory lowering");
    }
    require(used_inputs.size()==boundaries.size(),"Native Task region has unused input boundary bindings");
    // Like the native binder's SELECT projection, capture the requested output
    // order before local join reordering. A raw join/filter/order root can expose
    // a different child order after optimization while result metadata retains
    // the original types. This is a native pipeline node, not materialization.
    const auto bindings=result->GetColumnBindings();const auto output=root->output();
    require(bindings.size()==output.size(),"Native Task output bindings differ from the physical schema");
    d::vector<d::unique_ptr<d::Expression>> projection;
    for(size_t i=0;i<output.size();++i){
        auto column=d::make_uniq<d::BoundColumnRefExpression>(output[i]->data_type(),bindings[i]);
        column->SetAlias(d::Identifier(output[i]->name()));projection.push_back(std::move(column));
    }
    auto sealed=d::make_uniq<d::LogicalProjection>(allocate(),std::move(projection));sealed->children.push_back(std::move(result));
    validate_layout(*root,*sealed);return sealed;
}
} // namespace lemo
