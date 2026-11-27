#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "native_rdd_execution_internal.hpp"
#include "native_rdd_graph_compiler.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
#include <functional>
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/compilation/execution_regions.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/rdd/dependency.hpp"
#include <algorithm>
#include <set>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>
namespace lemo {
namespace p = physical;
namespace pc = p::compilation;
namespace e = execution;
namespace c = catalyst;
using namespace native_rdd_execution_detail;
NativeRDDExecution NativeRDDGraphCompiler::lower(e::PlanningRDD::Ptr wrapped,
        p::PlanIdentity identity, p::SessionId session, const std::optional<Schema> &storage_output_schema,
        execution::PlanningDispatcher planning_owner, NativeJobCaptures *action_captures,
        const std::vector<NativeRDDPath> &source_read_paths, ObserverBuilder &build_observer) {
    auto access = e::CurrentAccess::get();
    if (planning_owner) planning_owner.assert_owner_thread();
    else planning_owner = access.dispatcher();
    require(bool(identity.plan) && bool(session), "native RDD EP requires its compilation identities");
    const auto sql_view = access.cast<const e::SQLPlanningRDD>(wrapped);
    require(bool(sql_view), "native RDD EP requires the true SQLExecutionRDD wrapper");
    const auto sql = sql_view->sql_core();
    require(sql && typeid(*sql) == typeid(e::SQLExecutionRDD),
        "native RDD EP requires the true SQLExecutionRDD wrapper");
    auto captured_conf = sql->captured_execution_conf_scope();
    unmaterialized(sql);
    const auto root = access.cast<const NativeBatchPlanningRDD>(sql_view->sql_rdd());
    require(bool(root), "SQLExecutionRDD has no known native Source/Narrow/Union/Coalesce/Shuffle/Inner-LeftOuter-RightOuter-BuildLeft-FullOuter-Semi-Anti-SHJ/Sort/Partial-Final parent");
    one_to_one(sql, root->native_core());
    require(!root->region()->output().empty(), "native RDD EP does not expose a zero-column public result");
    const auto conf=::lemo::sql::internal::SQLConf::get();
    AdaptiveShuffleReadPolicy read_policy;
    read_policy.enabled=conf->adaptive_execution_enabled();
    read_policy.coalesce=conf->coalesce_shuffle_partitions_enabled();
    read_policy.parallelism_first=conf->coalesce_partitions_parallelism_first();
    read_policy.advisory_bytes=uint64_t(conf->advisory_partition_size_in_bytes());
    read_policy.minimum_bytes=uint64_t(conf->coalesce_partitions_min_partition_size());
    e::PlanningBorrow<const NativeShuffledPlanningRDD> eligible_shuffle;
    auto candidate_root=root;
    bool deterministic_prefix=true;
    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(candidate_root)) {
        if(!::lemo::is_native_projection(narrow->region()) &&
                !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region()))break;
        for(const auto &expression:narrow->region()->expressions())
            deterministic_prefix &= expression && expression->deterministic();
        candidate_root=narrow->parent();
    }
    const auto final=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(candidate_root);
    if(deterministic_prefix && final) {
        if(final->phase_binding()->phase()==c::AggregateMode::Final &&
                !final->phase_binding()->group_input_ordinals().empty()) {
            const auto shuffle=aggregate_shuffle_reader(final);
            const auto exchange=shuffle?e::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle->region()):e::PlanningBorrow<const e::exchange::ShuffleExchangeExec>{};
            // The first closed read domain has no per-Exchange advisory
            // override. Such overrides retain the original static reader.
            if(shuffle && shuffle->hash_binding() && exchange &&
                    exchange->shuffle_origin()==e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS &&
                    !exchange->advisory_partition_size() && conf->adaptive_apply_final_stage_shuffle_optimizations()) {
                validate_aggregate(final);eligible_shuffle=shuffle;
            }
        }
    }
    // Read this unqualified historical override only when the selected reader
    // actually consumes coalescing policy; unrelated source plans remain legal.
    if(eligible_shuffle && read_policy.enabled && read_policy.coalesce &&
            conf->contains("spark.sql.adaptive.coalescePartitions.minPartitionNum"))
        throw ::lemo::sql::internal::UnsupportedSQLConfPath("native AQE explicit coalesced minimum partition count is not yet qualified");
    const auto lineage = regions(root);
    std::vector<RequestedRead> requested_reads;
    require(source_read_paths.size() <= 10000,"source read occurrence capacity");
    std::set<NativeRDDPath> unique_read_paths;
    for (const auto &path : source_read_paths) {
        require(unique_read_paths.insert(path).second,"duplicate source read occurrence path");
        requested_reads.push_back(locate_read(root,lineage,path));
    }
    // Selected grouped Final and inherited Window input chains publish their
    // actual native field lineage. A Partial may retain an existing complete
    // Hash domain; an arbitrary map input still cannot acquire bucket lineage.
    std::unordered_set<const NativeBatchPlanningRDD *> keyed_sort_inputs, keyed_readers, keyed_finals, keyed_outputs;
    for(const auto &region:lineage) {
        const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary);
        if(!aggregate || aggregate->phase_binding()->phase()!=c::AggregateMode::Final ||
                aggregate->phase_binding()->group_input_ordinals().empty())continue;
        const auto shuffle=aggregate_shuffle_reader(aggregate);
        if(!shuffle || !shuffle->hash_binding() || aggregate->parent()==shuffle)continue;
        validate_aggregate(aggregate);
        auto input=aggregate->parent();
        while(input!=shuffle) {
            const auto sorted=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input);
            require(sorted && e::CurrentAccess::get().cast<const e::SortExec>(sorted->region()),
                "keyed Final input lineage requires its actual ordering-only Sort chain");
            keyed_sort_inputs.insert((input ? &*input : nullptr));input=sorted->parent();
        }
        keyed_readers.insert((shuffle ? &*shuffle : nullptr));
        // A SortAggregate may project away every visible ordering key. Its
        // merge still needs the real input bucket lineage, but the result then
        // has no ordered/Hash output tuple for a downstream consumer to inherit.
        if(!aggregate->phase_binding()->is_sort_aggregate() ||
            !aggregate->phase_binding()->output_ordering().empty())
            keyed_finals.insert((aggregate ? &*aggregate : nullptr));
    }
    // Inherited Window domains need actual native field lineage for every
    // computed producer, up to the original complete Shuffle read.
    std::unordered_set<const NativeBatchPlanningRDD *> window_inputs;
    std::function<void(e::PlanningBorrow<const NativeBatchPlanningRDD>)> retain_window_input;
    retain_window_input=[&](e::PlanningBorrow<const NativeBatchPlanningRDD> input) {
        if(!input || !window_inputs.insert(&*input).second)return;
        if(const auto reader=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(input)) {
            if(reader->hash_binding())keyed_readers.insert(&*reader);
            return;
        }
        if(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input)) {
            if(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()))keyed_sort_inputs.insert(&*narrow);
            else keyed_outputs.insert(&*narrow);
            retain_window_input(narrow->parent());return;
        }
        if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(input)) {
            const auto reader=aggregate_shuffle_reader(aggregate);
            if(aggregate->phase_binding()->phase()==c::AggregateMode::Final && reader && reader->hash_binding()) {
                keyed_finals.insert(&*aggregate);retain_window_input(aggregate->parent());
            } else if(aggregate->phase_binding()->inherits_group_hash()) {
                if(aggregate->phase_binding()->phase()==c::AggregateMode::Partial)keyed_outputs.insert(&*aggregate);
                else keyed_finals.insert(&*aggregate);
                retain_window_input(aggregate->parent());
            }
            return;
        }
        if(const auto previous=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(input)) {
            if(!previous->window_binding()->direct_hash_input())retain_window_input(previous->parent());
            return; // Its own Window lineage is authenticated by the compiler.
        }
        if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(input)) {
            keyed_outputs.insert(&*input);
            for(bool side:{false,true})if(join->computed_input(side))
                retain_window_input(side?join->right_input():join->left_input());
            return;
        }
        if(const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(input)) {
            if(!join->is_nested_loop()) {
                keyed_outputs.insert(&*input);retain_window_input(join->stream());
            }
        }
    };
    for(const auto &region:lineage)if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary))
        if(window->get_num_partitions()>1 && window->window_binding()->hash_binding() &&
                !window->window_binding()->direct_hash_input() &&
                !e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(window->parent()))
            retain_window_input(window->parent());
    // A local state Final consumes its actual Partial partitions. Seal the
    // inherited grouping fields along the prefix back to the real Hash source,
    // rather than relying only on SparkPlan partitioning metadata.
    for(const auto &region:lineage)if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
        const auto phase=aggregate->phase_binding();
        if(phase->phase()==c::AggregateMode::Final && phase->local_partial_producer() && aggregate->get_num_partitions()>1) {
            validate_aggregate(aggregate);
            retain_window_input(aggregate->parent());
        }
        if(phase->phase()==c::AggregateMode::Complete && phase->inherits_group_hash()) {
            validate_aggregate(aggregate);retain_window_input(aggregate->parent());
        }
        // A global grouping merge (with or without ordinary aggregate states)
        // can inherit the complete Hash tuple. Seal both phases and their
        // actual source when EnsureRequirements omits a redundant Shuffle.
        if(phase->phase()==c::AggregateMode::PartialMerge && phase->distinct_key_merge() && phase->inherits_group_hash()) {
            validate_aggregate(aggregate);
            retain_window_input(aggregate);
        }
    }
    for(const auto &region:lineage)if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary)) {
        join->validate_inputs();
        if(!join->single_input_domain())for(bool side:{false,true})if(join->computed_input(side))
            retain_window_input(side?join->right_input():join->left_input());
    }
    pc::PhysicalComputationPlan graph; graph.identity = identity; graph.session = session;
    graph.execution.partition_count = uint32_t(root->get_num_partitions());
    graph.execution.strategy_reason = "Spark SQLExecutionRDD native Source/Narrow/Union/Coalesce/Shuffle/Inner-LeftOuter-RightOuter-BuildLeft-FullOuter-Semi-Anti-SHJ/Sort/Window/Partial-Final DAG / selected closed Task regions";
    uint64_t next_node = 1, next_dataset = 1, next_value = 1, next_region = 1, next_source = 1;
    uint32_t next_computation = 1, next_exchange = 1;
    // Only actual qualified Hash keys acquire native comparison metadata.
    // Keeping non-key columns unchanged preserves the existing narrow/Gather
    // domain: comparison(HUGEINT) carries decoded_type, whose physical owner
    // is a private NativeValue role rather than this adapter's Business column.
    std::unordered_map<c::ExprId,p::HashContract,c::ExprIdHash> hash_columns;
    const auto record_hash_binding = [&](NativeHashShuffleBinding::Ptr certificate) {
        if (!certificate) return;
        const auto &binding = *certificate;
        const auto &ids = binding.key_expr_ids();
        const auto &contract = binding.hash().physical_contract();
        require(ids.size() == binding.input_ordinals().size() && ids.size() == contract.key_types.size() &&
            ids.size() == contract.comparisons.size(), "native Hash binding signature width differs");
        for (size_t i = 0; i < ids.size(); ++i) {
            auto fact = contract;
            fact.key_types = {contract.key_types[i]}; fact.comparisons = {contract.comparisons[i]};
            const auto found = hash_columns.emplace(ids[i],fact);
            require(found.second || p::same_hash_contract(found.first->second,fact),
                "native Hash key ExprId has conflicting native comparison facts");
        }
    };
    const auto record_hash = [&](const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle) {
        if(shuffle)record_hash_binding(shuffle->hash_binding());
    };
    for (const auto &region:lineage) {
        record_hash(e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(region.boundary));
        if(const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(region.boundary))
            record_hash(candidate->hash_reader());
        if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary))
            record_hash_binding(window->window_binding()->hash_binding());
        if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
            const auto &phase=*aggregate->phase_binding();
            const auto reader=phase.phase()==c::AggregateMode::Final?aggregate_shuffle_reader(aggregate):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
            if(reader)record_hash(reader);
            if(phase.phase()==c::AggregateMode::Complete || phase.local_partial_producer() ||
                    (reader && !reader->hash_binding())) {
                for(const auto &group:phase.request().grouping_expressions) {
                    const auto attribute=group->to_attribute();
                    const auto contract=native_physical::NativeHashContract({attribute->data_type()}).physical_contract();
                    const auto fact=hash_columns.emplace(attribute->expr_id(),contract);
                    require(fact.second || p::same_hash_contract(fact.first->second,contract),
                        "native Complete grouping has conflicting comparison facts");
                }
            }
        }
        if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary))
            if(!join->single_input_domain())for(bool side:{false,true})record_hash_binding(join->input_hash_binding(side));
        if(const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(region.boundary); join && !join->is_nested_loop()) {
            join->validate();
            for(bool build_side:{false,true}) {
                const auto input=build_side?join->build():join->stream();
                for(auto ordinal:join->key_ordinals(build_side)) {
                    const auto attribute=input->region()->output().at(ordinal);
                    const auto contract=native_physical::NativeHashContract({attribute->data_type()}).physical_contract();
                    const auto fact=hash_columns.emplace(attribute->expr_id(),contract);
                    require(fact.second || p::same_hash_contract(fact.first->second,contract),
                        "native broadcast key has conflicting comparison facts");
                }
            }
        }
    }
    struct OrderFact { duckdb::LogicalType type; p::ComparisonSemantics comparison; };
    std::unordered_map<c::ExprId,OrderFact,c::ExprIdHash> order_columns;
    const auto sort_key_ordinal=[&](const NativeSortBinding &certificate,size_t index,
            const e::SparkPlan::Attributes &input)->uint32_t {
        require(certificate.orders().size()==certificate.input_ordinals().size(),"native Sort certificate key dimensions differ");
        const auto order=certificate.orders().at(index);
        const auto ordinal=certificate.input_ordinals().at(index);
        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
        // BindReferences matches ExprId. Qualifier and a conservative reference
        // nullable do not replace the certificate's full actual-input proof.
        require(ordinal && *ordinal<input.size() && reference && reference->expr_id()==input[*ordinal]->expr_id() &&
            order->native_binding() && order->binding_matches_input(),
            "native Sort EP requires certificate-bound AttributeReference order keys");
        const auto &binding=*order->native_binding();
        require(binding.input_type.EqualsIncludingCollation(input[*ordinal]->data_type()) &&
            binding.prepared_type.EqualsIncludingCollation(binding.input_type) && !native_value_codec_type(binding.input_type),
            "native Sort key preparation/storage family is outside the qualified direct scalar domain");
        return *ordinal;
    };
    const auto record_sort=[&](const e::PlanningBorrow<const NativeNarrowPlanningRDD> &owner) {
        const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(owner->region());
        require(bool(sort),"native Sort facts require their actual owner");
        require(!sort->sort_order().empty() && sort->test_spill_frequency()<=0,"native Sort requires ordering without Spark test-spill hooks");
        const auto parent=owner->parent();const auto certificate=owner->sort_binding();
        require(bool(certificate),"native Sort requires its actual native binding certificate");
        certificate->validate(*sort,parent->region()->output(),native_rdd_task_output_schema(*parent));
        if(sort->global()) require(parent->get_num_partitions()>0 &&
            sort->child()->output_partitioning()->satisfies(*sort->required_child_distribution()[0]),
            "native global Sort requires actual prepared OrderedDistribution");
        for(size_t i=0;i<certificate->orders().size();++i) {
            const auto ordinal=sort_key_ordinal(*certificate,i,parent->region()->output());
            const auto attribute=parent->region()->output()[ordinal];
            const auto fact=order_columns.emplace(attribute->expr_id(),OrderFact{attribute->data_type(),native_physical::comparison(attribute->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(attribute->data_type()),"native Sort key ExprId has conflicting native order type");
        }
    };
    for(const auto &region:lineage) {
        if(e::CurrentAccess::get().cast<const e::SortExec>(region.boundary->region()) && region.root==region.boundary)
            record_sort(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root));
        if(find_native_partition_input(*region.root)) {
            auto current=region.root;
            while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
                if(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()))record_sort(narrow);
                current=narrow->parent();
            }
        }
        if (const auto join = e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary)) {
            for (auto input : {join->left_input(), join->right_input()}) {
                const auto sort = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input);
                if (sort && sort->sort_binding()) record_sort(sort);
            }
        }
        if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary); window_hash_reader(window))
            record_sort(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(window->parent()));
        if(const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(region.boundary))
            record_sort(e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(candidate->parent()));
    }
    // Window's local DuckDB evaluator owns its sort, including when the
    // immediate child already satisfies PP ordering without a SortExec.
    // Bind the exact native keys in its frozen certificate; do not infer an
    // order/comparison fact from a display name or a same-type column.
    for(const auto &region:lineage)if(const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary)) {
        window->validate();
        const auto &attributes=window->window_binding()->input_layout()->business_attributes();
        const c::AttributeSeq input(attributes);
        for(const auto &order:window->window_binding()->orders()) {
            const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
            const auto ordinal=key?input.index_of(key->expr_id()):-1;
            require(key && ordinal>=0 && order->native_binding() && order->binding_matches_input(),
                "native Window order has no actual sealed input binding");
            const auto &binding=*order->native_binding();
            require(binding.input_type.EqualsIncludingCollation(attributes[size_t(ordinal)]->data_type()) &&
                binding.prepared_type.EqualsIncludingCollation(binding.input_type) && !native_value_codec_type(binding.input_type),
                "native Window order is outside the direct scalar comparison domain");
            const auto fact=order_columns.emplace(key->expr_id(),OrderFact{key->data_type(),native_physical::comparison(key->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(key->data_type()),
                "native Window ordering identity has conflicting comparison facts");
        }
    }
    // TopK order facts come from its actual sealed phase, never a fake SortExec
    // or a same-name/type match. Candidate and Final bind the full child layout.
    for(const auto &region:lineage) if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.boundary)) {
        const auto &certificate=*topk->phase_binding();
        certificate.validate(*certificate.actual(),*topk->parent());
        const auto &attributes=certificate.input_layout()->business_attributes();
        require(certificate.orders().size()==certificate.input_ordinals().size(),"native TopK certificate key dimensions differ");
        for(size_t i=0;i<certificate.orders().size();++i) {
            const auto ordinal=certificate.input_ordinals().at(i);
            const auto order=certificate.orders().at(i);
            const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
            require(ordinal<attributes.size() && reference && reference->expr_id()==attributes[ordinal]->expr_id() &&
                order->native_binding() && order->binding_matches_input(),"native TopK key lacks actual input binding");
            const auto &binding=*order->native_binding();
            require(binding.input_type.EqualsIncludingCollation(attributes[ordinal]->data_type()) &&
                binding.prepared_type.EqualsIncludingCollation(binding.input_type) && !native_value_codec_type(binding.input_type),
                "native TopK key requires the qualified direct scalar order domain");
            const auto &attribute=attributes[ordinal];
            const auto fact=order_columns.emplace(attribute->expr_id(),OrderFact{attribute->data_type(),native_physical::comparison(attribute->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(attribute->data_type()),
                "native TopK ExprId has conflicting native order facts");
        }
    }
    for(const auto &region:lineage)if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
        const auto &phase=*aggregate->phase_binding();
        if(!phase.is_sort_aggregate())continue;
        for(const auto &order:phase.output_ordering()) {
            const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
            require(bool(key),"native SortAggregate output ordering has no qualified attribute occurrence");
            const auto fact=order_columns.emplace(key->expr_id(),OrderFact{key->data_type(),native_physical::comparison(key->data_type())});
            require(fact.second || fact.first->second.type.EqualsIncludingCollation(key->data_type()),
                "native SortAggregate output ordering type conflicts with its producer");
        }
    }
    std::unordered_map<c::ExprId,NativeAggregateStateBinding::Ptr,c::ExprIdHash> state_columns;
    bool has_aggregate=false;
    for(const auto &region:lineage) if(const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary)) {
        has_aggregate=true;const auto &phase=*aggregate->phase_binding();
        if(phase.phase()==c::AggregateMode::Complete)continue;
        const bool partial=phase.phase()==c::AggregateMode::Partial || phase.phase()==c::AggregateMode::PartialMerge;
        const auto attributes=partial?aggregate->region()->output():aggregate->parent()->region()->output();
        const auto &slots=partial?phase.buffer_output_ordinals():phase.buffer_input_ordinals();
        require(slots.size()==phase.states().size(),"native phase buffer/state signature width differs");
        for(size_t i=0;i<slots.size();++i) {
            const auto &attribute=attributes.at(slots[i]);
            require(attribute->data_type().EqualsIncludingCollation(phase.states()[i]->state_type()),"native phase buffer lost exact state type");
            const auto found=state_columns.emplace(attribute->expr_id(),phase.states()[i]);
            require(found.second || found.first->second->equals(*phase.states()[i]),"native state ExprId has conflicting owner identity");
        }
    }
    if(has_aggregate) for(const auto &attribute:root->region()->output()) {
        const auto type=attribute->data_type();
        require(!type.IsAggregateState() && native_boundary_storage_type(type).EqualsIncludingCollation(type),
            "native aggregate public result needs an unimplemented Result owner native-value decode");
        (void)encode_duckdb_type(type); // The result descriptor/stream is direct scalar storage.
    }
    std::unordered_map<c::ExprId,c::ExprId,c::ExprIdHash> direct_aliases;
    const auto matching_reference=[](const c::Attribute &reference,const c::Attribute &actual) {
        return (!actual.nullable() || reference.nullable()) &&
            reference.with_qualifier({})->with_nullability(actual.nullable())->fast_equals(*actual.with_qualifier({}));
    };
    for(const auto &region:lineage) {
        const auto owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
        // Window upper P/F carries ordinal expression provenance below, not
        // an ordered-local certificate or globally inferred Alias identity.
        if(!owner || native_window_input(*owner))continue;
        const auto mapping=native_ordered_local_input_mapping(*owner);
        if(!mapping)continue;
        const auto child=owner->parent()->region()->output(),output=owner->region()->output();
        for(size_t i=0;i<output.size();++i) {
            if(!mapping->at(i))continue;
            const auto &actual=child.at(*mapping->at(i));
            if(output[i]->expr_id()==actual->expr_id())continue;
            const auto inserted=direct_aliases.emplace(output[i]->expr_id(),actual->expr_id());
            require(inserted.second || inserted.first->second==actual->expr_id(),"native Project alias has conflicting actual input occurrences");
        }
    }
    for(const auto &region:lineage) if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.root)) {
        const auto &phase=*topk->phase_binding();
        if(phase.scope()!=NativeTakeOrderedScope::Final)continue;
        phase.validate(*phase.actual(),*topk->parent());
        const auto &input=phase.input_layout()->business_attributes();
        const auto output=phase.output_attributes();
        const auto &projects=phase.actual()->project_list();
        require(output.size()==projects.size(),"native TopK Final project/output width differs");
        for(size_t i=0;i<projects.size();++i) {
            c::Expression::Ptr expression=projects[i];
            while(const auto alias=e::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
            const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
            if(!reference)continue; // Computed Final expressions keep their own ValueId.
            const auto found=std::find_if(input.begin(),input.end(),[&](const auto &attribute) {
                return reference->expr_id()==attribute->expr_id();
            });
            require(found!=input.end() && matching_reference(*reference,**found),
                "native TopK Final direct projection lost its actual input occurrence");
            if(output[i]->expr_id()==(*found)->expr_id())continue;
            const auto inserted=direct_aliases.emplace(output[i]->expr_id(),(*found)->expr_id());
            require(inserted.second || inserted.first->second==(*found)->expr_id(),
                "native TopK Final alias has conflicting actual value identity");
        }
    }
    // Hash facts can originate downstream of an Alias; ordering facts normally
    // originate upstream. Propagate both directions only over proven identity.
    for(size_t pass=0;pass<=direct_aliases.size();++pass) {
        bool changed=false;
        for(const auto &alias:direct_aliases) {
            for(const auto &edge:{std::make_pair(alias.first,alias.second),std::make_pair(alias.second,alias.first)}) {
                if(const auto fact=hash_columns.find(edge.first);fact!=hash_columns.end()) {
                    const auto copy=fact->second;const auto inserted=hash_columns.emplace(edge.second,copy);
                    require(inserted.second || p::same_hash_contract(inserted.first->second,copy),"native Alias has conflicting Hash comparison facts");changed|=inserted.second;
                }
                if(const auto fact=order_columns.find(edge.first);fact!=order_columns.end()) {
                    const auto copy=fact->second;const auto inserted=order_columns.emplace(edge.second,copy);
                    require(inserted.second || inserted.first->second.type.EqualsIncludingCollation(copy.type),"native Alias has conflicting Sort comparison facts");changed|=inserted.second;
                }
            }
        }
        if(!changed)break;
    }
    using ColumnScope=std::unordered_map<c::ExprId,p::PhysicalColumn,c::ExprIdHash>;
    const auto describe_column=[&](const c::AttributePtr &attribute) {
        p::ComparisonSemantics comparison;
        if(const auto key=hash_columns.find(attribute->expr_id());key!=hash_columns.end()) {
            auto actual=key->second;actual.key_types={attribute->data_type()};
            actual.comparisons={native_physical::comparison(attribute->data_type())};
            require(p::same_hash_contract(key->second,actual),"native Hash key ExprId type/comparison differs across regions");
            comparison=key->second.comparisons.front();
        }
        if(const auto order=order_columns.find(attribute->expr_id());order!=order_columns.end()) {
            require(order->second.type.EqualsIncludingCollation(attribute->data_type()),"native Sort order type drifted across computations");
            comparison=order->second.comparison;
        }
        if(attribute->data_type().IsAggregateState()) {
            const auto state=state_columns.find(attribute->expr_id());
            require(state!=state_columns.end() && state->second->state_type().EqualsIncludingCollation(attribute->data_type()),
                "native aggregate column has no authenticated state binding");
            return p::PhysicalColumn{p::ValueId(0),attribute->name(),state->second->carrier_type(),attribute->nullable(),
                p::ValueRole::AggregateState,native_physical::comparison(attribute->data_type())};
        }
        return p::PhysicalColumn{p::ValueId(0),attribute->name(),attribute->data_type(),attribute->nullable(),
            p::ValueRole::Business,std::move(comparison)};
    };
    // Provenance is the actual already-qualified producer column, not a
    // second ExprId lookup. Ordinary inputs still enter through strict
    // ColumnScope; an authenticated Union cut can preserve every ordinal.
    using InputReferences=std::vector<std::optional<p::PhysicalColumn>>;
    const auto passthrough_references=[](const e::SparkPlan::Attributes &attributes,const ColumnScope &inputs) {
        InputReferences references;
        for(const auto &attribute:attributes) {
            require(inputs.count(attribute->expr_id()),"native pass-through field has no actual producer occurrence");
            references.emplace_back(inputs.at(attribute->expr_id()));
        }
        return references;
    };
    const auto projected_references=[&](const auto &projects,const e::SparkPlan::Attributes &input,
            const InputReferences &references) {
        require(input.size()==references.size(),"native projection input provenance width differs");
        const c::AttributeSeq attributes(input);InputReferences output;
        for(const auto &project:projects) {
            c::Expression::Ptr expression=project;
            while(const auto alias=e::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
            const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
            // A copied Alias may keep its id while replacing the child. Such
            // same-input-scope shadowing can also invalidate PP ordering/hash
            // metadata; do not certify it by the coincident output id.
            require(attributes.index_of(project->expr_id())<0 || (reference && reference->expr_id()==project->expr_id()),
                "native Project output ExprId shadows another actual input expression");
            if(!reference) { output.push_back({});continue; }
            const auto ordinal=attributes.index_of(reference->expr_id());
            require(ordinal>=0 && matching_reference(*reference->with_name(input[size_t(ordinal)]->name()),*input[size_t(ordinal)]),
                "native Project reference differs from its actual child occurrence");
            output.push_back(references[size_t(ordinal)]);
        }
        return output;
    };
    const auto columns=[&](const e::SparkPlan::Attributes &attributes,const InputReferences &references, bool preserve_group_keys = false) {
        require(attributes.size()==references.size(),"native output expression provenance width differs");
        p::Columns output;
        for(size_t i=0;i<attributes.size();++i) {
            auto column=describe_column(attributes[i]);
            const p::PhysicalColumn *inherited=references[i]?&*references[i]:nullptr;
            if(inherited && inherited->type.EqualsIncludingCollation(column.type) && inherited->nullable==column.nullable &&
                inherited->role==column.role && same_comparison(inherited->comparison,column.comparison))column=*inherited;
            else if (preserve_group_keys && inherited && !inherited->nullable && column.nullable &&
                    inherited->type.EqualsIncludingCollation(column.type) && inherited->role == column.role &&
                    same_comparison(inherited->comparison, column.comparison)) {
                // Key-only grouping retains the input value, even when its public output is nullable.
                column.value = inherited->value;
            } else column.value=p::ValueId(next_value++);
            // Computed values and Union positions remain fresh per ordinal,
            // even if an output declaration happens to repeat an ExprId.
            output.push_back(std::move(column));
        }
        return output;
    };
    // Storage slots belong to the actual RDD layout. A row-domain carrier has
    // no Catalyst attribute/ExprId: its ValueId exists only in this compilation.
    const auto layout_columns = [&](const NativeRDDOutputLayout &layout,const InputReferences &references, bool preserve_group_keys = false) {
        const auto business = columns(layout.business_attributes(),references,preserve_group_keys);
        const auto &mapping = layout.business_to_storage();
        const auto &schema = layout.storage_schema();
        require(mapping.size() == business.size(), "native output layout business mapping width differs");
        p::Columns output(schema.size());
        std::vector<bool> assigned(schema.size(), false);
        for (size_t i = 0; i < business.size(); ++i) {
            const auto slot = mapping[i];
            require(slot < output.size() && !assigned[slot], "native output layout business mapping is not injective");
            output[slot] = business[i]; assigned[slot] = true;
        }
        if (const auto carrier = layout.row_carrier_ordinal()) {
            require(business.empty() && *carrier < output.size() && !assigned[*carrier] && schema.size() == 1 &&
                schema[*carrier].type == encode_duckdb_storage_type(duckdb::LogicalType::BIGINT) && !schema[*carrier].nullable,
                "native row-domain layout is not the qualified zero-business BIGINT carrier");
            output[*carrier] = {p::ValueId(next_value++), schema[*carrier].name, duckdb::LogicalType::BIGINT,
                false, p::ValueRole::RowWitness, {}};
            assigned[*carrier] = true;
        }
        require(std::all_of(assigned.begin(), assigned.end(), [](bool value) { return value; }),
            "native output layout has an undeclared storage slot");
        return output;
    };
    struct Output { p::OutputRef ref; p::PhysicalOutput output; Schema schema; size_t computation;
        NativeRDDOutputLayout::Ptr layout; };
    std::map<p::NodeId,Encoding> encodings;
    std::vector<Output> outputs;
    std::unordered_map<const NativeShuffledPlanningRDD *,uint32_t> exchanges;
    std::vector<NativeJobShuffleCapture> job_shuffles;
    std::vector<NativeJobBroadcastCapture> job_broadcasts;
    std::map<uint32_t,e::exchange::ShuffleOrigin> shuffle_origins;
    std::set<uint32_t> coalescible_exchanges;
    std::map<uint32_t,NativeShuffleQueryStageBinding> actual_shuffle_bindings;
    struct ReadComputation { uint32_t computation, port, exchange; };
    std::map<std::pair<size_t,uint32_t>,ReadComputation> read_computations;
    uint64_t task_count=0;
    const auto attach_exchange=[&](const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle,size_t parent)->uint32_t {
        if(const auto found=exchanges.find((shuffle ? &*shuffle : nullptr));found!=exchanges.end()) return found->second;
        auto &maps=graph.computations.at(outputs.at(parent).computation);
        require(maps.exchanges.empty() && maps.request.output_schema==shuffle->input_schema() &&
            maps.partitions.size()==size_t(shuffle->parent()->get_num_partitions()),
            "native Shuffle producer has conflicting declarations or sealed domain");
        const auto &hash=shuffle->hash_binding();const auto range_binding=shuffle->range_binding();const auto buckets=uint32_t(shuffle->handle()->num_partitions());
        std::vector<uint32_t> fields;
        if(hash) {
            const auto &family=hash->hash().physical_contract();
            require(family.engine_version==duckdb::DuckDB::LibraryVersion() && family.algorithm=="duckdb_hash" &&
                family.bucket_mapping=="unsigned_hash_modulo","native Shuffle differs from actual Worker Hash family");
            for(auto ordinal:hash->input_ordinals()) fields.push_back(shuffle->input_schema().at(ordinal).id);
        }
        const auto id=next_exchange++;
        const uint32_t range_key=range_binding?shuffle->input_schema().at(range_binding->keys().front().column_index).id:0;
        job_shuffles.push_back({shuffle->typed_core(),id,bool(hash),bool(range_binding)});
        maps.exchanges.emplace_back(id,0,range_binding?ExchangeKind::Range:hash?ExchangeKind::Hash:ExchangeKind::Gather,buckets,range_key,fields);
        for(auto &part:maps.partitions) part.output_ports={{0,range_binding?OutputLayout::Range:hash?OutputLayout::Hash:OutputLayout::Single,buckets,0,range_key,fields}};
        if(range_binding) {
            NativeRangeMapSpec spec;spec.input_partitions=uint32_t(shuffle->parent()->get_num_partitions());
            spec.buckets=buckets;spec.keys=range_binding->keys();spec.bounds=range_binding->partitioner().range_bounds();
            require(!maps.range_map,"native Range producer has another completed partitioner");
            maps.range_map=std::move(spec);
        }
        if(const auto actual=e::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle->region())) {
            shuffle_origins.emplace(id,actual->shuffle_origin());
            if(shuffle==eligible_shuffle) {
                require(actual->shuffle_origin()==e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS && bool(hash),
                    "native AQE Exchange qualification changed during lowering");
                coalescible_exchanges.insert(id);
            }
            if (hash) actual_shuffle_bindings.emplace(id,NativeShuffleQueryStageBinding{
                actual,shuffle->handle()->shuffle_id(),id,0,0,buckets,shuffle});
        }
        exchanges.emplace((shuffle ? &*shuffle : nullptr),id);return id;
    };
    const auto shuffle_read=[&](size_t region,uint32_t computation,pc::ComputationPartition &task,uint32_t port,
            const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle,size_t parent,uint32_t bucket) {
        const auto exchange=attach_exchange(shuffle,parent);
        if (!bucket && !requested_reads.empty())
            require(read_computations.emplace(std::make_pair(region,port),ReadComputation{computation,port,exchange}).second,
                "source read computation repeats its physical input port");
        const auto &maps=graph.computations.at(outputs.at(parent).computation);
        PlanInput input;input.producer=ProducerPartition{maps.id,maps.partitions.empty()?0:maps.partitions.front().id,bucket,0};
        input.shuffle=SharedShuffleRead{0,uint32_t(maps.partitions.size()),bucket+1};
        const auto slot=uint32_t(task.inputs.size());task.inputs.push_back(std::move(input));
        task.input_ports.push_back({port,{slot},(shuffle->hash_binding() || shuffle->range_binding())?PartitionReadKind::Shuffle:PartitionReadKind::Gather,exchange});
    };
    for(size_t ordinal=0;ordinal<lineage.size();++ordinal) {
        const auto &region=lineage[ordinal];
        const auto source=e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(region.boundary);
        const auto &coalesced=region.coalesced;
        const auto grouped=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(region.boundary);
        const bool grouped_body=grouped && region.root==grouped;
        const auto united=e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(region.boundary);
        const bool united_body=united && region.root==united;
        const bool union_after_cutoff=united && !united_body;
        const auto one_row=e::CurrentAccess::get().cast<const NativeOneRowPlanningRDD>(region.boundary);
        const auto empty_branch=e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(region.boundary);
        const auto source_topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.root);
        const auto topk_input=source_topk?find_native_partition_input(*source_topk->parent()):NativeBatchPlanningRDD::Ptr{};
        const auto local_table=e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(topk_input?topk_input:region.boundary);
        const auto range=e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(topk_input?topk_input:region.boundary);
        const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(region.boundary);
        const auto cartesian=e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(region.boundary);
        const bool cartesian_body=cartesian && region.root==cartesian;
        const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(region.boundary);
        const bool join_body=join && region.root==join;
        const auto broadcast=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(region.boundary);
        const bool broadcast_body=broadcast && region.root==broadcast;
        const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(region.boundary->region());
        const bool sort_body=sort && region.root==region.boundary;
        const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(region.boundary);
        const bool topk_body=topk && region.root==topk;
        const bool topk_final=topk_body && topk->phase_binding()->scope()==NativeTakeOrderedScope::Final;
        const auto topk_parent_shuffle=topk_final?e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(topk->parent()):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const auto topk_shuffle=topk_parent_shuffle && topk_parent_shuffle->take_ordered_origin() &&
            topk_parent_shuffle->take_ordered_origin()->fast_equals(*topk->region())?
            topk_parent_shuffle:e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const auto tail=e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(region.boundary);
        const bool tail_body=tail && region.root==tail;
        const bool tail_final=tail_body && tail->phase_binding()->scope()==NativeCollectTailScope::Final;
        const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(region.boundary);
        const bool collect_body=collect && region.root==collect;
        const bool collect_final=collect_body && collect->phase_binding()->scope()==NativeCollectLimitScope::Final;
        const auto limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(region.boundary->region());
        const bool limit_body=limit && region.root==region.boundary;
        const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(region.boundary);
        const bool candidate_body=candidate && region.root==candidate;
        const auto candidate_reader=candidate_body?candidate->hash_reader():e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(region.boundary);
        const bool window_body=window && region.root==window;
        const auto window_reader=window_body?window_hash_reader(window):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const bool window_after_cutoff=window && !window_body;
        const auto full_boundary = native_full_outer_input(*region.root);
        const auto expand_boundary = full_boundary ? full_boundary : native_expand_input(*region.root);
        const bool expand_after_cutoff = expand_boundary && expand_boundary != region.root;
        const auto local_owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
        const auto local_mapping=local_owner && !find_native_partition_input(*region.root) && !window_after_cutoff?native_ordered_local_input_mapping(*local_owner):
            std::optional<std::vector<std::optional<uint32_t>>>{};
        const bool local_body=region.root==region.boundary && bool(local_mapping);
        const auto expand=e::CurrentAccess::get().cast<const e::ExpandExec>(region.root->region());
        const auto replicate=e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(region.root->region());
        const bool generated_body=bool(expand) || bool(replicate);
        const auto full_stage=e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(region.root->region());
        const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(region.boundary);
        const bool aggregate_body=aggregate && region.root==aggregate;
        const bool expanded_partial = aggregate_body && aggregate->phase_binding()->phase() == c::AggregateMode::Partial &&
            native_expand_in_local_lineage(*aggregate->parent());
        const bool final_aggregate=aggregate_body && aggregate->phase_binding()->phase()==c::AggregateMode::Final;
        const auto aggregate_shuffle=final_aggregate?aggregate_shuffle_reader(aggregate):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
        const bool direct_final_aggregate=final_aggregate && aggregate_shuffle && aggregate->parent()==aggregate_shuffle;
        const bool local_final_aggregate=final_aggregate && bool(aggregate->phase_binding()->local_partial_producer());
        const bool single_shuffle_final=final_aggregate && aggregate_shuffle && !aggregate_shuffle->hash_binding();
        if(single_shuffle_final)require(
            e::CurrentAccess::get().cast<const c::SinglePartition>(aggregate_shuffle->region()->output_partitioning()) &&
            e::CurrentAccess::get().cast<const c::SinglePartition>(aggregate->parent()->region()->output_partitioning()) &&
            aggregate_shuffle->get_num_partitions()==1 && aggregate->get_num_partitions()==1,
            "native Single Final lost its actual Gather domain");
        require(!final_aggregate || aggregate_shuffle || local_final_aggregate,
            "native Final lost its actual Shuffle or certified Single Partial domain");
        const bool complete_aggregate=aggregate_body && aggregate->phase_binding()->phase()==c::AggregateMode::Complete;
        const bool local_after_cutoff=(collect && !collect_body) || (tail && !tail_body) || (candidate && !candidate_body) || (grouped && !grouped_body) || (cartesian && !cartesian_body) || expand_after_cutoff || (broadcast && !broadcast_body) || union_after_cutoff || window_after_cutoff || (join && !join_body) || (sort && !sort_body) || (aggregate && !aggregate_body) || (limit && !limit_body) || (topk && !topk_body);
        const bool final=ordinal+1==lineage.size();
        const auto layout=(
            native_rdd_output_layout(region.root,final?storage_output_schema:std::optional<Schema>{}));
        layout->validate(*region.root,layout->storage_schema());
        const bool actual_phase_layout=topk_body || (shuffle && shuffle->take_ordered_origin());
        require((layout->owner() ? &*layout->owner() : nullptr)==(region.root ? &*region.root : nullptr) &&
            (actual_phase_layout || same_attributes(layout->business_attributes(),region.root->region()->output())),
            "native output layout belongs to another RDD or physical output");
        const auto output_schema=layout->storage_schema();
        ColumnScope input_columns;
        const auto inherit=[&](const c::ExprId &id,const p::PhysicalColumn &column) {
            const auto inserted=input_columns.emplace(id,column);
            require(inserted.second || same_column(inserted.first->second,column),
                "native input ExprId is ambiguous across actual producer outputs");
        };
        if(!grouped && !united_body && !union_after_cutoff && !expand_after_cutoff && !generated_body && !full_stage)for(const auto parent_index:region.parents) {
            const auto &parent=outputs.at(parent_index);const auto &attributes=parent.layout->business_attributes();
            for(size_t i=0;i<attributes.size();++i) {
                // AttributeSeq binds the first occurrence. The complete input
                // port still retains every generated ordinal and fresh ValueId.
                if (expanded_partial && input_columns.count(attributes[i]->expr_id())) continue;
                inherit(attributes[i]->expr_id(),parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            }
        }
        p::Columns source_output_columns;
        if(source) {
            source_output_columns=columns(source->region()->output(),InputReferences(source->region()->output().size()));
            for(size_t i=0;i<source->region()->output().size();++i)
                inherit(source->region()->output()[i]->expr_id(),source_output_columns[i]);
        }
        InputReferences value_references;
        if(united_body || local_table || range || empty_branch || one_row) {
            value_references.resize(layout->business_attributes().size());
        } else if(grouped_body) {
            const auto &parent=outputs.at(region.parents.at(0));
            for(size_t i=0;i<layout->business_attributes().size();++i)
                value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
        } else if(candidate_body) {
            candidate->validate();
            value_references=passthrough_references(candidate->region()->output(),input_columns);
        } else if(window_body) {
            window->validate();
            const auto &binding=*window->window_binding();
            const auto &input=binding.input_layout()->business_attributes();
            require(same_attributes(input,window->parent()->region()->output()) &&
                layout->business_attributes().size()==input.size()+binding.actual()->window_expressions().size(),
                "native Window output does not append its actual bound functions to the complete child");
            // Child positions retain their authenticated values. Window results
            // are newly evaluated values, never aliases selected by ExprId.
            value_references=passthrough_references(input,input_columns);
            value_references.resize(layout->business_attributes().size());
        } else if(aggregate_body) {
            const auto &phase=*aggregate->phase_binding();const auto &actual=phase.request();
            const auto &input=phase.input_layout()->business_attributes();
            if(phase.phase()==c::AggregateMode::Partial || phase.phase()==c::AggregateMode::PartialMerge) {
                value_references.resize(layout->business_attributes().size());
                for(size_t i=0;i<phase.group_input_ordinals().size();++i)
                    value_references[i]=input_columns.at(input.at(phase.group_input_ordinals()[i])->expr_id());
            } else {
                e::SparkPlan::Attributes evaluated;InputReferences evaluated_references;
                for(size_t i=0;i<actual.grouping_expressions.size();++i) {
                    evaluated.push_back(actual.grouping_expressions[i]->to_attribute());
                    evaluated_references.emplace_back(input_columns.at(input.at(phase.group_input_ordinals().at(i))->expr_id()));
                }
                const auto &results=actual.aggregate_attributes;evaluated.insert(evaluated.end(),results.begin(),results.end());
                evaluated_references.resize(evaluated.size());
                value_references=projected_references(actual.result_expressions,evaluated,evaluated_references);
            }
        } else if(topk_body && topk_final) {
            const auto &phase=*topk->phase_binding();const auto &input=phase.input_layout()->business_attributes();
            value_references=projected_references(phase.actual()->project_list(),input,passthrough_references(input,input_columns));
        } else if (join_body && region.parents.at(0) == region.parents.at(1)) {
            const auto &parent = outputs.at(region.parents[0]);
            for (auto input : {join->left_input(), join->right_input()}) {
                if(join->computed_input(input==join->right_input())) {
                    require(parent.layout->owner()==input && same_attributes(parent.layout->business_attributes(),input->region()->output()),
                        "shared computed Join input lost its actual producer layout");
                    continue;
                }
                std::vector<e::SparkPlan::Ptr> steps;
                for (auto leaf = input; auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(leaf);
                        leaf = narrow->parent()) steps.push_back(narrow->region());
                auto current = parent.layout->business_attributes();
                auto references = passthrough_references(current, input_columns);
                for (auto step = steps.rbegin(); step != steps.rend(); ++step) {
                    require((*step)->children().size() == 1 && same_attributes((*step)->children()[0]->output(), current),
                        "native shared Join input lost its actual child attributes");
                    if (auto project = ::lemo::native_project_view(*step))
                        references = projected_references(project->project_list(), current, references);
                    current = (*step)->output();
                }
                require(same_attributes(current, input->region()->output()) &&
                    std::all_of(references.begin(), references.end(), [](const auto &value) { return bool(value); }),
                    "native shared Join input requires direct producer columns");
            }
            // Two reads of the same dataset can contribute different rows to
            // one joined tuple. Do not inherit a single ValueId for both sides.
            value_references.resize(layout->business_attributes().size());
        } else if (full_stage) {
            if(full_stage->phase()==e::joins::FullOuterStage::NumberBuild) {
                const auto &parent=outputs.at(region.parents.at(0));
                require(parent.layout->owner()==e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root)->parent(),"Full BNLJ numbering lost its actual parent layout");
                for(auto slot:parent.layout->business_to_storage())value_references.emplace_back(parent.output.columns.at(slot));
                value_references.emplace_back();
            } else value_references.resize(layout->business_attributes().size());
        } else if (generated_body) {
            // Every generated ordinal is a new value, including equal ExprIds.
            value_references.resize(layout->business_attributes().size());
        } else if(!region.steps.empty()) {
            auto current=local_body?local_owner->parent()->region()->output():
                source?source->region()->output():region.boundary->region()->output();
            if (grouped && !grouped_body) {
                const auto &parent=outputs.at(region.parents.at(0));
                require(parent.layout->owner()==grouped && same_attributes(current,parent.layout->business_attributes()),
                    "native Coalesce consumer changed its actual common ordinal layout");
                for(size_t i=0;i<current.size();++i)
                    value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            } else if (expand_after_cutoff) {
                require(region.parents.size() == 1 && region.boundary == expand_boundary,
                    "Expand consumer lost its actual computation cutoff");
                const auto &parent = outputs.at(region.parents[0]);
                require(parent.layout->owner() == expand_boundary &&
                    same_attributes(current, parent.layout->business_attributes()) &&
                    parent.schema == native_rdd_task_output_schema(*expand_boundary),
                    "Expand consumer changed its complete generated ordinal layout");
                // Expanded ordinals can share an ExprId without sharing a
                // value. Bind through AttributeSeq's first-ordinal rule.
                for (size_t i = 0; i < current.size(); ++i)
                    value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            } else if(window_after_cutoff) {
                require(region.parents.size()==1 && native_window_input(*region.root)==window,
                    "native Window consumer lost its qualified actual cutoff");
                const auto &parent=outputs.at(region.parents.front());
                require((parent.layout->owner() ? &*parent.layout->owner() : nullptr)==(window ? &*window : nullptr) &&
                    same_attributes(current,parent.layout->business_attributes()) &&
                    parent.schema==native_rdd_task_output_schema(*window),
                    "native Window consumer changed its complete common output layout");
                value_references=passthrough_references(current,input_columns);
            } else if(union_after_cutoff) {
                require(region.parents.size()==1 && native_union_input(*region.root)==united,
                    "native Union consumer lost its qualified actual cutoff");
                const auto &parent=outputs.at(region.parents.front());
                require((parent.layout->owner() ? &*parent.layout->owner() : nullptr)==(united ? &*united : nullptr) &&
                    same_attributes(current,parent.layout->business_attributes()) &&
                    parent.schema==native_rdd_task_output_schema(*united),
                    "native Union consumer changed its complete common ordinal layout");
                // Union's common output keeps distinct ValueIds for every slot,
                // including repeated ExprIds. Project binds an AttributeReference
                // through AttributeSeq below (the same first-ordinal rule as the
                // native compiler), without globally weakening ColumnScope.
                for(size_t i=0;i<current.size();++i)
                    value_references.emplace_back(parent.output.columns.at(parent.layout->business_to_storage().at(i)));
            } else value_references=passthrough_references(current,input_columns);
            for(const auto &step:region.steps) {
                require(step->children().size()==1 && same_attributes(step->children()[0]->output(),current),
                    "native local expression provenance differs from its actual child output");
                if(const auto project=::lemo::native_project_view(step))
                    value_references=projected_references(project->project_list(),current,value_references);
                else if (e::CurrentAccess::get().cast<const e::ExpandExec>(step) || e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(step))
                    value_references.assign(step->output().size(), {}); // Every expanded value is a fresh occurrence.
                else require(bool(e::CurrentAccess::get().cast<const e::CollectMetricsExec>(step)) || bool(e::CurrentAccess::get().cast<const e::FilterExec>(step)) ||
                    bool(e::CurrentAccess::get().cast<const e::BaseLimitExec>(step)) || bool(e::CurrentAccess::get().cast<const e::SortExec>(step)) ||
                    bool(e::CurrentAccess::get().cast<const e::CollectLimitExec>(step)),
                    "native local provenance contains another operator family");
                current=step->output();
            }
            require(same_attributes(current,layout->business_attributes()),"native local expression provenance differs from actual output");
        } else {
            // Source slots and the sealed Shuffle/Sort/Limit/Collect/Candidate/
            // Join structures retain actual input provenance; columns() assigns a
            // fresh ValueId when outer null extension changes a field contract.
            value_references=passthrough_references(layout->business_attributes(),input_columns);
        }
        const p::NodeId node_id(next_node++);
        p::NodeDescription description{node_id,{},{{0,p::DatasetId(next_dataset++),
            layout_columns(*layout,value_references, aggregate_body && !complete_aggregate && !final_aggregate &&
                aggregate->phase_binding()->request().aggregate_expressions.empty())}},{},{}};
        p::FragmentRequest request;request.identity=identity;request.session=session;request.output_schema=output_schema;
        request.hash_lineage=keyed_sort_inputs.count((region.root ? &*region.root : nullptr)) ||
            keyed_readers.count((region.root ? &*region.root : nullptr)) || keyed_finals.count((region.root ? &*region.root : nullptr)) || keyed_outputs.count((region.root ? &*region.root : nullptr));
        std::map<p::OutputRef,p::PhysicalOutput> external_outputs;
        const auto add_input=[&](uint32_t port,p::OutputRef producer,const p::PhysicalOutput &external,
                const Schema &schema,p::ConsumptionDomain domain) {
            p::InputPort input;input.port=port;input.producer=producer;input.columns=external.columns;input.domain=domain;
            for(size_t i=0;i<input.columns.size();++i) input.bindings.push_back({uint32_t(i),uint32_t(i),input.columns[i].value});
            description.inputs.push_back(input);
            p::FragmentInput fragment;fragment.port=port;fragment.producer=producer;fragment.columns=external.columns;
            fragment.schema=schema;fragment.source_columns=external.columns;fragment.bindings=input.bindings;
            request.inputs.push_back(std::move(fragment));external_outputs.emplace(producer,external);
        };
        if(grouped_body) {
            grouped->validate();
            require(region.parents.size()==1 && region.steps.empty(),"native Coalesce lost actual parent computation");
            const auto &parent=outputs.at(region.parents[0]);
            const bool inputless=grouped->parent()->get_num_partitions()==0;
            if(inputless) {
                const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
                request.kind=p::PhysicalNodeKind::Values;
                request.selected_node=std::make_shared<p::ValuesNode>(description,p::ValuesSpec{expressions,p::SeedMode::Independent,0});
            } else {
                // Every original parent pipeline must execute inside its group
                // Task. A failed fusion is an error, never permission to spill
                // the narrow dependency into an intermediate materialization.
                request.require_inline_inputs=true;
                add_input(0,parent.ref,parent.output,parent.schema,p::ConsumptionDomain::PerPartition);
                const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
                p::LocalRegionSpec spec;spec.steps.push_back({p::LocalStepKind::Project,expressions});
                request.kind=p::PhysicalNodeKind::PartitionLocal;
                request.selected_node=std::make_shared<p::PartitionLocalNode>(description,std::move(spec));
            }
            request.node=description;
            p::NodeValidationContext validation;validation.session=session;
            validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
                const auto found=external_outputs.find(ref);require(found!=external_outputs.end(),"native Coalesce has undeclared producer");
                return found->second;
            };
            request.selected_node->validate(validation);
            pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
            const auto &producer=graph.computations.at(parent.computation);
            require(producer.partitions.size()==size_t(grouped->parent()->get_num_partitions()),"native Coalesce parent computation domain changed");
            for(const auto &partition:*grouped->partitions()) {
                const auto group=std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(partition);
                require(bool(group),"native Coalesce lost its group partition");
                pc::ComputationPartition part;part.id=uint32_t(group->index());part.partition_id=part.id;
                std::vector<uint32_t> slots;
                for(auto index:group->parent_indices()) {
                    require(index>=0 && size_t(index)<producer.partitions.size(),"native Coalesce parent index outside actual domain");
                    PlanInput input;input.producer=ProducerPartition{producer.id,producer.partitions[size_t(index)].id,0,0};
                    slots.push_back(uint32_t(part.inputs.size()));part.inputs.push_back(std::move(input));
                }
                if(!inputless) part.input_ports={{0,std::move(slots),PartitionReadKind::Narrow,0}};
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
            task_count+=computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native Coalesce task domain capacity");
            encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,{},layout});
            outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
            graph.execution.result_stage=computation.id;graph.execution.result_port=0;
            graph.computations.push_back(std::move(computation));continue;
        }
        if(united_body && united->parents().empty()) {
            const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
            request.kind=p::PhysicalNodeKind::Values;
            request.selected_node=std::make_shared<p::ValuesNode>(description,p::ValuesSpec{expressions,p::SeedMode::Independent,0});
            request.node=description;
            p::NodeValidationContext validation;validation.session=session;request.selected_node->validate(validation);
            pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
            encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,{},layout});
            outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
            graph.execution.result_stage=computation.id;graph.execution.result_port=0;
            graph.computations.push_back(std::move(computation));continue;
        }
        if(united_body) {
            united->validate();
            require(region.root==united && region.parents.size()==united->parents().size() && region.steps.empty(),
                "native Union lost its actual root/branch occurrences");
            const auto common_layout=(native_rdd_output_layout(united));
            common_layout->validate(*united,common_layout->storage_schema());
            require(common_layout->business_to_storage()==layout->business_to_storage(),
                "native Union common output differs from its actual business layout");
            for(size_t side=0;side<region.parents.size();++side) {
                const auto &parent=outputs.at(region.parents[side]);
                require((parent.layout->owner() ? &*parent.layout->owner() : nullptr)==(united->parents()[side] ? &*united->parents()[side] : nullptr) &&
                    parent.schema==native_rdd_task_output_schema(*united->parents()[side]),
                    "native Union branch input belongs to another actual producer");
                require(parent.output.columns.size()==description.outputs[0].columns.size(),
                    "native Union branch has an unqualified storage layout");
                add_input(uint32_t(side),parent.ref,parent.output,parent.schema,p::ConsumptionDomain::PerPartition);
            }
            request.kind=p::PhysicalNodeKind::UnionAll;
            request.selected_node=std::make_shared<p::UnionAllNode>(description,p::UnionAllSpec{});
            request.node=description;
            p::NodeValidationContext validation;validation.session=session;
            validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
                const auto found=external_outputs.find(ref);require(found!=external_outputs.end(),"native Union has an undeclared producer");
                return found->second;
            };
            request.selected_node->validate(validation);
            const auto union_inputs=request.inputs;
            // Same selected UnionAll expansion as the established stage builder:
            // normalize each occurrence, then concatenate exact parent partitions.
            std::vector<uint32_t> branch_computations;
            for(size_t side=0;side<region.parents.size();++side) {
                const auto &parent=graph.computations.at(outputs.at(region.parents[side]).computation);
                pc::PhysicalComputation branch;branch.id=next_computation++;branch.request=request;
                branch.request.inputs={request.inputs[side]};branch.request.output_schema=common_layout->storage_schema();
                branch.request.union_phase=p::UnionFragmentPhase::BranchProjection;
                require(parent.partitions.size()==size_t(united->parents()[side]->get_num_partitions()),
                    "native Union branch computation changed its actual parent domain");
                for(const auto &parent_part:parent.partitions) {
                    pc::ComputationPartition part;part.id=parent_part.id;part.partition_id=parent_part.partition_id;
                    PlanInput input;input.producer=ProducerPartition{parent.id,parent_part.id,0,0};part.inputs.push_back(std::move(input));
                    part.input_ports={{uint32_t(side),{0},PartitionReadKind::Narrow,0}};
                    part.output_ports={{0,OutputLayout::Single,1,0,0}};branch.partitions.push_back(std::move(part));
                }
                task_count+=branch.partitions.size();require(task_count<=max_rdd_partition_entries,"native Union branch task-domain capacity");
                branch_computations.push_back(branch.id);graph.computations.push_back(std::move(branch));
            }
            pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
            computation.request.inputs.resize(1);computation.request.union_phase=p::UnionFragmentPhase::Concatenate;
            auto &common=computation.request.inputs.front();common.columns=description.outputs[0].columns;
            common.source_columns=common.columns;common.schema=common_layout->storage_schema();common.bindings.clear();common.ordering.clear();
            for(size_t i=0;i<common.columns.size();++i)common.bindings.push_back({uint32_t(i),uint32_t(i),common.columns[i].value});
            const auto parts=united->partitions();
            for(size_t i=0;i<parts->size();++i) {
                const auto selected=std::dynamic_pointer_cast<const NativeUnionRDDPartition>(parts->at(i));
                require(selected && selected->index()==int32_t(i) && selected->parent_index()<united->parents().size(),
                    "native Union EP partition lost its actual branch occurrence");
                const auto side=selected->parent_index();const auto parent_parts=united->parents()[side]->partitions();
                const auto parent_index=selected->parent_partition()->index();
                require(parent_index>=0 && size_t(parent_index)<parent_parts->size() &&
                    parent_parts->at(size_t(parent_index))==selected->parent_partition(),
                    "native Union EP partition lost its actual parent partition");
                pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
                PlanInput input;input.producer=ProducerPartition{branch_computations[side],uint32_t(parent_index),0,0};
                part.inputs.push_back(std::move(input));part.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
                part.input_ports.back().read_group=uint32_t(side); // occurrence, even for repeated actual parent
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
            task_count+=computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native Union task-domain capacity");
            encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,{},layout,common_layout,union_inputs});
            outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
            graph.execution.result_stage=computation.id;graph.execution.result_port=0;
            graph.computations.push_back(std::move(computation));continue;
        }
        const bool zero_column_collection=local_table && local_table->region()->output().empty();
        if(topk_input || range || (local_table && (!region.steps.empty() || zero_column_collection))) {
            const p::RegionRef computation{session,p::RegionId(next_region++)};description.regions.push_back(computation);
            p::SingleRegionSpec spec;spec.reason=p::SingleRegionReason::SourceFree;spec.computation=computation;
            spec.closure_reason="self-contained native ordered root";spec.semantic_families={"source_free_ordered"};
            spec.source_partitions=uint32_t(region.root->get_num_partitions());
            if(!region.steps.empty() || zero_column_collection)spec.semantic_families={"source_free_input_pipeline"};
            request.kind=p::PhysicalNodeKind::SingleRegion;
            request.selected_node=std::make_shared<p::SingleRegionNode>(description,std::move(spec));
        } else if(local_table || empty_branch || one_row) {
            const p::RegionRef expression{session,p::RegionId(next_region++)};description.regions.push_back(expression);
            request.kind=p::PhysicalNodeKind::Values;
            request.selected_node=std::make_shared<p::ValuesNode>(description,
                p::ValuesSpec{expression,p::SeedMode::Independent,local_table?local_table->slice_count():one_row?1:0});
        } else if(source && region.steps.empty()) {
            request.kind=p::PhysicalNodeKind::Source;request.source=p::SourceId(next_source++);
            request.selected_node=std::make_shared<p::SourceNode>(description,p::SourceSpec{*request.source});
        } else {
            if(source) {
                const p::OutputRef ref{p::NodeId(next_node++),0};
                const p::PhysicalOutput external{0,p::DatasetId(next_dataset++),source_output_columns};
                add_input(0,ref,external,source->input()->definition().schema,p::ConsumptionDomain::PerPartition);
            } else if(cartesian_body) {
                for(size_t side=0;side<2;++side) {
                    const auto &parent=outputs.at(region.parents.at(side));
                    const auto maps=cartesian->input(side);
                    require(parent.layout->owner()==maps->parent() && parent.schema==maps->typed_core()->input_schema(),
                        "Cartesian input changed its actual complete map output layout");
                    add_input(uint32_t(side),parent.ref,parent.output,parent.schema,p::ConsumptionDomain::PerPartition);
                }
            } else if(broadcast_body) {
                broadcast->validate();
                for(size_t side=0;side<2;++side) {
                    const auto &parent=outputs.at(region.parents.at(side));
                    const auto input=broadcast->logical_input(side!=0);
                    require(parent.layout->owner()==input && parent.schema==native_rdd_task_output_schema(*input),
                        "native broadcast input lost its complete actual producer layout");
                    add_input(uint32_t(side),parent.ref,parent.output,parent.schema,
                        (side==size_t(broadcast->sides().build_index))?p::ConsumptionDomain::ReplicatedBuild:p::ConsumptionDomain::PerPartition);
                }
            } else if(join_body) {
                for(size_t side=0;side<2;++side) {
                    const auto &parent=outputs.at(region.parents.at(side));
                    if(join->computed_input(side!=0)) {
                        const auto input=side?join->right_input():join->left_input();
                        require(parent.layout->owner()==input && parent.schema==native_rdd_task_output_schema(*input),
                            "native Join computed input lost its actual producer layout");
                    } else require(parent.schema==(side?join->right():join->left())->input_schema(),
                        "native Join reader schema differs from actual map output");
                    add_input(uint32_t(side),parent.ref,parent.output,parent.schema,
                        join->single_input_domain()?p::ConsumptionDomain::Complete:p::ConsumptionDomain::CoPartitioned);
                }
            } else {
                const auto &parent=outputs.at(region.parents.at(0));
                if(shuffle) require(parent.schema==shuffle->input_schema(),"native Shuffle input schema drifted");
                const auto domain=(window_reader || (window_body && window->window_binding()->hash_binding()))?p::ConsumptionDomain::CoPartitioned:(full_stage || window_body || collect_final || tail_final || topk_final || (local_final_aggregate && aggregate->get_num_partitions()==1) || single_shuffle_final || (complete_aggregate && region.root->get_num_partitions()==1)) ? p::ConsumptionDomain::Complete : (final_aggregate || complete_aggregate) ? (aggregate->phase_binding()->group_input_ordinals().empty() ?
                    p::ConsumptionDomain::Complete:p::ConsumptionDomain::CoPartitioned):p::ConsumptionDomain::PerPartition;
                add_input(0,parent.ref,parent.output,parent.schema,domain);
            }
            if(full_stage) {
                const auto body=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                require(body && region.root==region.boundary && region.steps.empty() && region.parents.size()==1 &&
                    body->parent()==lineage.at(region.parents[0]).root && description.inputs.size()==1 &&
                    body->get_num_partitions()==1,"Full BNLJ phase lost its complete actual parent");
                const p::RegionRef expressions{session,p::RegionId(next_region++)};description.regions.push_back(expressions);
                if(full_stage->phase()==e::joins::FullOuterStage::NumberBuild) {
                    p::WindowSpec spec;spec.full_outer_numbering=true;spec.functions=expressions;spec.mode=p::WindowFrameMode::Rows;
                    spec.start.kind=p::FrameBoundary::UnboundedPreceding;spec.end.kind=p::FrameBoundary::CurrentRow;
                    request.kind=p::PhysicalNodeKind::Window;request.selected_node=std::make_shared<p::WindowNode>(description,std::move(spec));
                } else {
                    p::DistinctSpec spec;spec.full_outer_match_set=true;spec.comparison=expressions;spec.keys.push_back({description.inputs[0].producer,0,description.inputs[0].columns[0].value});
                    request.kind=p::PhysicalNodeKind::Distinct;request.selected_node=std::make_shared<p::DistinctNode>(description,std::move(spec));
                }
                request.require_inline_inputs=true;
            } else if (generated_body) {
                const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                require(body && region.root == region.boundary && region.steps.empty() && region.parents.size() == 1 &&
                    body->parent() == lineage.at(region.parents[0]).root && description.inputs.size() == 1 &&
                    outputs.at(region.parents[0]).layout->owner() == body->parent() &&
                    outputs.at(region.parents[0]).schema == native_rdd_task_output_schema(*body->parent()),
                    "Expand requires its actual complete immediate-parent partition domain");
                one_to_one(body, body->parent());
                const p::RegionRef expressions{session, p::RegionId(next_region++)};
                description.regions.push_back(expressions);
                duckdb::child_list_t<duckdb::LogicalType> fields;
                for (const auto &column : description.outputs[0].columns) fields.emplace_back(column.name, column.type);
                p::GeneratorSpec spec;
                spec.function = replicate ? "spark_replicate_rows" : "spark_expand";
                spec.parameters = expressions;
                spec.seed = p::SeedMode::PerSeedRow;
                spec.result_type = duckdb::LogicalType::STRUCT(std::move(fields));
                spec.partitioned_seed = true;
                request.require_inline_inputs = true;
                request.kind = p::PhysicalNodeKind::Generator;
                request.selected_node = std::make_shared<p::GeneratorNode>(description, std::move(spec));
            } else if(candidate_body) {
                candidate->validate();
                const auto &actual=*candidate->actual();
                const auto &input=description.inputs.front();
                const auto &parent=outputs.at(region.parents.at(0));
                require(parent.schema==native_rdd_task_output_schema(*candidate->parent()),
                    "WindowGroupLimit changed its complete actual parent storage schema");
                p::WindowGroupLimitSpec spec;
                spec.computation={session,p::RegionId(next_region++)};description.regions.push_back(spec.computation);
                spec.limit=uint64_t(actual.limit());spec.function_ordinal=0;
                const auto ranking=e::CurrentAccess::get().cast<const c::RankingWindowFunction>(actual.rank_like_function());
                require(bool(ranking),"WindowGroupLimit lost its bound ranking function");
                spec.function=ranking->kind()==c::RankingWindowKind::RowNumber ? "row_number" :
                    ranking->kind()==c::RankingWindowKind::Rank ? "rank" : "dense_rank";
                const auto attrs=candidate->parent()->region()->output();const c::AttributeSeq scope(attrs);
                const auto ref=[&](const c::Expression::Ptr &expression) {
                    const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
                    const auto ordinal=attribute?scope.index_of(attribute->expr_id()):-1;
                    require(attribute && ordinal>=0 && matching_reference(*attribute,*attrs[size_t(ordinal)]),
                        "WindowGroupLimit key escaped its actual direct input occurrence");
                    const auto slot=parent.layout->business_to_storage().at(size_t(ordinal));
                    return p::PhysicalValueRef{input.producer,slot,input.columns.at(slot).value};
                };
                for(const auto &key:actual.partition_spec())spec.partition_keys.push_back(ref(key));
                for(const auto &order:actual.order_spec()) {
                    const auto value=ref(order->child());const auto &column=input.columns.at(value.ordinal);
                    spec.order.push_back({value,!order->direction().is_ascending(),order->null_ordering().is_nulls_first(),column.comparison});
                }
                request.kind=p::PhysicalNodeKind::WindowGroupLimit;
                request.selected_node=std::make_shared<p::WindowGroupLimitNode>(description,std::move(spec));
            } else if(window_body) {
                window->validate();
                const auto &binding=*window->window_binding();
                const auto &actual=*binding.actual();
                const auto &parent=outputs.at(region.parents.at(0));
                const auto &input=description.inputs.front();
                const auto &input_layout=*binding.input_layout();
                require(region.parents.size()==1 &&
                    (parent.layout->owner() ? &*parent.layout->owner() : nullptr)==(window_reader?(window_reader->parent() ? &*window_reader->parent() : nullptr):(window->parent() ? &*window->parent() : nullptr)) &&
                    parent.schema==input_layout.storage_schema() &&
                    same_attributes(parent.layout->business_attributes(),input_layout.business_attributes()) &&
                    (binding.hash_binding() ? input.domain==p::ConsumptionDomain::CoPartitioned :
                        (input.domain==p::ConsumptionDomain::Complete && window->get_num_partitions()==1)),
                    "native Window lost its actual complete prepared input layout");
                p::WindowSpec spec;
                spec.functions={session,p::RegionId(next_region++)};description.regions.push_back(spec.functions);
                const auto alias=e::CurrentAccess::get().cast<const c::Alias>(actual.window_expressions().at(0));
                const auto expression=alias?e::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):e::PlanningBorrow<const c::WindowExpression>{};
                const auto frame=expression?e::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):e::PlanningBorrow<const c::SpecifiedWindowFrame>{};
                require(bool(frame),"native Window EP lost its actual common frame");
                spec.mode=frame->frame_type()==c::RangeFrame?p::WindowFrameMode::Range:p::WindowFrameMode::Rows;
                const auto frame_bound=[&](const c::Expression::Ptr &value,p::FrameBound &bound) {
                    auto access=e::CurrentAccess::get();
                    if(access.cast<const c::UnboundedPreceding>(value))bound.kind=p::FrameBoundary::UnboundedPreceding;
                    else if(access.cast<const c::UnboundedFollowing>(value))bound.kind=p::FrameBoundary::UnboundedFollowing;
                    else if(access.cast<const c::CurrentRow>(value))bound.kind=p::FrameBoundary::CurrentRow;
                    else {
                        const auto offset=native_row_window_offset(value);
                        const auto preceding=frame->frame_type()==c::RowFrame?
                            (offset?std::optional<bool>(*offset<0):std::nullopt):native_range_window_preceding(value);
                        require(bool(preceding),"native Window EP lost its frozen frame offset");
                        bound.kind=*preceding?p::FrameBoundary::Preceding:p::FrameBoundary::Following;
                        // As in NativePlanningSession's Window region, the
                        // frozen native body owns both functions and controls.
                        bound.offset=spec.functions;
                    }
                };
                frame_bound(frame->lower(),spec.start);frame_bound(frame->upper(),spec.end);
                const auto &attributes=input_layout.business_attributes();const c::AttributeSeq scope(attributes);
                const auto group_ref=[&](const c::Expression::Ptr &value) {
                    const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(value);
                    const auto ordinal=key?scope.index_of(key->expr_id()):-1;
                    require(key && ordinal>=0 && matching_reference(*key,*attributes.at(size_t(ordinal))),
                        "native Window logical key differs from its actual input occurrence");
                    const auto slot=input_layout.business_to_storage().at(size_t(ordinal));
                    return p::PhysicalValueRef{input.producer,slot,input.columns.at(slot).value};
                };
                for(const auto &key:actual.partition_spec()) {
                    const auto ref=group_ref(key);spec.partition_keys.push_back(ref);
                    request.partition_keys.push_back({0,ref.ordinal});
                }
                if(binding.hash_binding()) {
                    const auto &hash=*binding.hash_binding();
                    spec.hash=hash.hash().physical_contract();spec.buckets=uint32_t(window->get_num_partitions());
                    require(!window_reader || spec.buckets==uint32_t(window_reader->get_num_partitions()),
                        "native Hash Window changed its complete bucket domain");
                    spec.routing_keys=p::PhysicalKey{};
                    for(size_t i=0;i<hash.input_ordinals().size();++i) {
                        const auto ordinal=hash.input_ordinals()[i];
                        require(ordinal < attributes.size(), "native Hash Window route is outside its input");
                        const auto key = e::CurrentAccess::get().cast<const c::AttributeReference>(attributes[ordinal]);
                        require(key && hash.matches_key(i, *key),
                            "native Hash Window route differs from its original input occurrence");
                        spec.routing_keys->push_back(group_ref(attributes[ordinal]));
                    }
                }
                for(const auto &order:actual.order_spec()) {
                    const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                    require(bool(key),"native Window ordering requires its actual bound AttributeReference");
                    const auto found=scope.index_of(key->expr_id());
                    require(found>=0 && size_t(found)<attributes.size() && matching_reference(*key,*attributes[size_t(found)]),
                        "native Window ordering lost its actual child occurrence");
                    const auto ordinal=input_layout.business_to_storage().at(size_t(found));
                    const auto &column=input.columns.at(ordinal);
                    const auto fact=order_columns.find(key->expr_id());
                    require(fact!=order_columns.end() && fact->second.type.EqualsIncludingCollation(key->data_type()),
                        "native Window ordering lacks its sealed native binding facts");
                    spec.order.push_back({{input.producer,ordinal,column.value},!order->direction().is_ascending(),
                        order->null_ordering().is_nulls_first(),fact->second.comparison});
                }
                // DuckDB Window owns the local partition/order sort. The EP
                // input proves complete groups, not a second materialized order.
                // SparkPlan's required ordering is still prepared/validated.

                // WindowNode publishes conservative distribution-only
                // output properties. The actual native body restores the PP's
                // complete child ordering. Row-local consumers do not demand
                // an unproved EP ordering fact or weaken the actual PP.
                request.kind=p::PhysicalNodeKind::Window;
                request.selected_node=std::make_shared<p::WindowNode>(description,std::move(spec));
            } else if(aggregate_body) {
                const auto &phase=*aggregate->phase_binding();p::AggregateSpec spec;
                spec.computation={session,p::RegionId(next_region++)};description.regions.push_back(spec.computation);
                spec.buckets=final_aggregate && aggregate_shuffle?uint32_t(aggregate_shuffle->get_num_partitions()):
                    (complete_aggregate || local_final_aggregate)?uint32_t(aggregate->parent()->get_num_partitions()):1;
                const auto &input=description.inputs[0];
                const auto &input_layout=*outputs.at(region.parents[0]).layout;
                const auto input_slot=[&](uint32_t ordinal) { return input_layout.business_to_storage().at(ordinal); };
                for(auto ordinal:phase.group_input_ordinals()) {
                    const auto slot=input_slot(ordinal);
                    spec.groups.push_back({input.producer,slot,input.columns.at(slot).value});
                }
                if(final_aggregate && aggregate_shuffle && aggregate_shuffle->hash_binding() && !spec.groups.empty())
                    spec.hash=aggregate_shuffle->hash_binding()->hash().physical_contract();
                // Preserve the real input route. A complete Single input
                // carries no invented Hash(G), even with nonempty groups.
                if(!spec.groups.empty() && aggregate->parent()->get_num_partitions()==1)spec.hash.reset();
                const auto actual_hash=phase.group_hash_partitioning();
                if(actual_hash && (complete_aggregate || final_aggregate || phase.inherits_group_hash())) {
                    const auto attrs=input_layout.business_attributes();const c::AttributeSeq scope(attrs);
                    spec.routing_keys=p::PhysicalKey{};std::vector<duckdb::LogicalType> types;
                    for(const auto &route:actual_hash->expressions()) {
                        const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(route);
                        const auto ordinal=key?scope.index_of(key->expr_id()):-1;
                        require(key && ordinal>=0 && matching_reference(*key,*attrs.at(size_t(ordinal))),
                            "aggregate actual route differs from its frozen input occurrence");
                        const auto slot=input_slot(uint32_t(ordinal));
                        spec.routing_keys->push_back({input.producer,slot,input.columns.at(slot).value});
                        types.push_back(key->data_type());
                    }
                    spec.hash=native_physical::NativeHashContract(std::move(types)).physical_contract();
                    spec.buckets=uint32_t(aggregate->parent()->get_num_partitions());
                }
                if(local_final_aggregate && aggregate->get_num_partitions()>1)
                    require(spec.routing_keys.has_value(),"local state Final lost its authenticated inherited Hash route");
                const auto &slots=final_aggregate?phase.buffer_input_ordinals():phase.buffer_output_ordinals();
                for(size_t i=0;!complete_aggregate && i<phase.states().size();++i) {
                    const auto &state=*phase.states()[i];
                    const auto slot=final_aggregate?input_slot(slots[i]):layout->business_to_storage().at(slots[i]);
                    const auto &column=final_aggregate?input.columns.at(slot):description.outputs[0].columns.at(slot);
                    require(column.role==p::ValueRole::AggregateState && column.type.EqualsIncludingCollation(state.carrier_type()),
                        "native state signature does not match actual phase carrier slot");
                    spec.states.push_back({state.engine_version(),state.function_identity(),state.codec_identity(),state.arguments(),{column}});
                }
                request.aggregate_states=spec.states;
                if(complete_aggregate) {
                    request.kind=p::PhysicalNodeKind::CompleteAggregate;request.selected_node=std::make_shared<p::CompleteAggregateNode>(description,spec);
                } else if(final_aggregate) {
                    request.kind=p::PhysicalNodeKind::FinalAggregate;request.selected_node=std::make_shared<p::FinalAggregateNode>(description,spec);
                } else {
                    request.kind=p::PhysicalNodeKind::PartialAggregate;request.selected_node=std::make_shared<p::PartialAggregateNode>(description,spec);
                }
            } else if(topk_body) {
                const auto &certificate=*topk->phase_binding();
                certificate.validate(*certificate.actual(),*topk->parent());
                const auto &input=description.inputs[0];
                const auto &input_layout=*outputs.at(region.parents[0]).layout;
                require(same_attributes(input_layout.business_attributes(),certificate.input_layout()->business_attributes()),
                    "native TopK input differs from its actual phase layout");
                p::TopNSpec spec;
                spec.order.scope=topk_final?p::OrderScope::Global:p::OrderScope::PartitionLocal;
                spec.slice.limit=certificate.count();spec.slice.offset=certificate.skip();
                spec.slice.role=topk_final?p::SliceRole::GlobalFinal:p::SliceRole::LocalCandidate;
                for(size_t i=0;i<certificate.orders().size();++i) {
                    const auto order=certificate.orders()[i];
                    const auto ordinal=input_layout.business_to_storage().at(certificate.input_ordinals()[i]);
                    const auto &column=input.columns.at(ordinal);
                    const auto attribute=input_layout.business_attributes().at(certificate.input_ordinals()[i]);
                    const auto fact=order_columns.find(attribute->expr_id());
                    require(fact!=order_columns.end() && fact->second.type.EqualsIncludingCollation(attribute->data_type()),
                        "native TopK lost its authenticated actual key facts");
                    spec.order.keys.push_back({{input.producer,ordinal,column.value},!order->direction().is_ascending(),
                        order->null_ordering().is_nulls_first(),fact->second.comparison});
                }
                if (certificate.orders().empty()) {
                    // Empty Ordering has no key contract. Preserve the actual
                    // Candidate/Final slice; the native Final also evaluates
                    // the original projection once after selecting its rows.
                    request.kind=p::PhysicalNodeKind::Limit;
                    request.selected_node=std::make_shared<p::LimitNode>(description,spec.slice);
                } else {
                    NativeTopNContract native_topn{topk_final?NativeTopNRole::Global:NativeTopNRole::Local,
                        *spec.slice.limit,spec.slice.offset,{}};
                    for(const auto &key:spec.order.keys)native_topn.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});
                    request.topn=std::move(native_topn);
                    request.kind=p::PhysicalNodeKind::TopN;request.selected_node=std::make_shared<p::TopNNode>(description,spec);
                }
            } else if(tail_body) {
                const auto actual=e::CurrentAccess::get().cast<const e::CollectTailExec>(tail->region());
                require(bool(actual), "Tail phase lost its physical owner");
                tail->phase_binding()->validate(*actual, *tail->parent());
                p::SliceSpec spec; spec.limit=uint64_t(actual->limit()); spec.from_end=true;
                spec.role=tail_final?p::SliceRole::GlobalFinal:p::SliceRole::LocalCandidate;
                request.kind=p::PhysicalNodeKind::Limit;
                request.selected_node=std::make_shared<p::LimitNode>(description, spec);
            } else if(collect_body) {
                const auto &certificate=*collect->phase_binding();
                const auto actual=e::CurrentAccess::get().cast<const e::CollectLimitExec>(collect->region());
                require(bool(actual),"native Collect phase lost its selected physical owner");
                certificate.validate(*actual,*collect->parent());
                p::SliceSpec spec;spec.limit=certificate.count();spec.offset=certificate.skip();
                spec.role=collect_final?p::SliceRole::GlobalFinal:p::SliceRole::LocalCandidate;
                // CollectLimit's public ordering is empty. Its native slice still
                // consumes the actual computed parent, never a recompiled PP child.
                request.kind=p::PhysicalNodeKind::Limit;request.selected_node=std::make_shared<p::LimitNode>(description,spec);
            } else if(limit_body) {
                const auto owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                const auto certificate=owner->limit_binding();
                require(bool(certificate),"native Limit requires its actual bounds/input certificate");
                certificate->validate(*limit,*owner->parent());
                p::SliceSpec spec;spec.limit=certificate->count();spec.offset=certificate->skip();
                spec.role=certificate->scope()==NativeLimitScope::Local?p::SliceRole::LocalCandidate:p::SliceRole::GlobalFinal;
                const auto &input=description.inputs[0];
                const auto &input_layout=*outputs.at(region.parents[0]).layout;
                const auto &attributes=input_layout.business_attributes();
                for(const auto &order:certificate->required_input_ordering()) {
                    const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                    require(bool(key),"native Limit required ordering is outside the actual attribute domain");
                    const auto found=std::find_if(attributes.begin(),attributes.end(),[&](const auto &attribute) {
                        return attribute->expr_id()==key->expr_id();
                    });
                    require(found!=attributes.end(),"native Limit ordering has no actual input occurrence");
                    const auto fact=order_columns.find(key->expr_id());
                    require(fact!=order_columns.end() && fact->second.type.EqualsIncludingCollation((*found)->data_type()),
                        "native Limit ordering has no authenticated actual Sort fact");
                    const auto ordinal=input_layout.business_to_storage().at(size_t(found-attributes.begin()));
                    const auto &column=input.columns.at(ordinal);
                    spec.required_order.push_back({{input.producer,ordinal,column.value},
                        !order->direction().is_ascending(),order->null_ordering().is_nulls_first(),fact->second.comparison});
                }
                request.inputs[0].ordering=spec.required_order;
                request.kind=p::PhysicalNodeKind::Limit;request.selected_node=std::make_shared<p::LimitNode>(description,spec);
            } else if(sort_body) {
                // Spark SortExec.global selects OrderedDistribution; the
                // computation is always mapPartitions-local after preparation.
                p::OrderSpec spec;spec.scope=p::OrderScope::PartitionLocal;
                const auto owner=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
                const auto &certificate=*owner->sort_binding();
                certificate.validate(*sort,owner->parent()->region()->output(),outputs.at(region.parents[0]).schema);
                for(size_t i=0;i<certificate.orders().size();++i) {
                    const auto key=certificate.orders()[i];
                    const auto ordinal=sort_key_ordinal(certificate,i,sort->child()->output());
                    const auto &input=description.inputs[0];
                    spec.keys.push_back({{input.producer,ordinal,input.columns.at(ordinal).value},
                        !key->direction().is_ascending(),key->null_ordering().is_nulls_first(),input.columns.at(ordinal).comparison});
                }
                request.kind=p::PhysicalNodeKind::Sort;request.selected_node=std::make_shared<p::SortNode>(description,spec);
            } else if(cartesian_body) {
                const p::RegionRef predicate{session,p::RegionId(next_region++)};description.regions.push_back(predicate);
                request.kind=p::PhysicalNodeKind::PartitionedNestedLoopJoin;request.partition_pairs=true;
                request.broadcast=p::PhysicalBroadcastPorts{1,0};
                request.selected_node=std::make_shared<p::PartitionedNestedLoopJoinNode>(description,
                    p::PartitionedNestedLoopJoinSpec{p::JoinType::Inner,predicate,0,1,true});
            } else if(broadcast_body) {
                if(broadcast->is_nested_loop()) {
                    const p::RegionRef predicate{session,p::RegionId(next_region++)};description.regions.push_back(predicate);
                    request.kind=p::PhysicalNodeKind::PartitionedNestedLoopJoin;
                    const auto roles=broadcast->sides();
                    const uint32_t build_port=roles.build_index,probe_port=roles.stream_index;
                    request.broadcast=p::PhysicalBroadcastPorts{build_port,probe_port};
                    const auto physical=e::CurrentAccess::get().cast<const e::joins::BroadcastNestedLoopJoinExec>(broadcast->region());
                    const auto type=e::CurrentAccess::get().cast<const c::LeftSemi>(physical->join_type())?p::JoinType::LeftSemi:
                        e::CurrentAccess::get().cast<const c::LeftAnti>(physical->join_type())?p::JoinType::LeftAnti:
                        e::CurrentAccess::get().cast<const c::RightOuter>(physical->join_type())?p::JoinType::Right:
                        e::CurrentAccess::get().cast<const c::LeftOuter>(physical->join_type())?p::JoinType::Left:p::JoinType::Inner;
                    request.selected_node=std::make_shared<p::PartitionedNestedLoopJoinNode>(description,
                        p::PartitionedNestedLoopJoinSpec{type,predicate,probe_port,build_port,false});
                } else {
                    const auto physical=e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(broadcast->region());
                    p::JoinSpec spec;
                    if(e::CurrentAccess::get().cast<const c::LeftSemi>(physical->join_type()))spec.type=p::JoinType::LeftSemi;
                    else if(e::CurrentAccess::get().cast<const c::LeftAnti>(physical->join_type()))spec.type=p::JoinType::LeftAnti;
                    else if(e::CurrentAccess::get().cast<const c::RightOuter>(physical->join_type()))spec.type=p::JoinType::Right;
                    else spec.type=e::CurrentAccess::get().cast<const c::LeftOuter>(physical->join_type())?p::JoinType::Left:p::JoinType::Inner;
                    spec.buckets=uint32_t(broadcast->get_num_partitions());
                    const auto left=broadcast->key_ordinals(broadcast->build_left()),right=broadcast->key_ordinals(!broadcast->build_left());
                    std::vector<duckdb::LogicalType> types;
                    const auto left_layout=outputs.at(region.parents[0]).layout,right_layout=outputs.at(region.parents[1]).layout;
                    for(size_t i=0;i<left.size();++i) {
                        const auto l=left_layout->business_to_storage().at(left[i]),r=right_layout->business_to_storage().at(right[i]);
                        types.push_back(description.inputs[0].columns.at(l).type);
                        spec.keys.push_back({{description.inputs[0].producer,l,description.inputs[0].columns.at(l).value},
                            {description.inputs[1].producer,r,description.inputs[1].columns.at(r).value},p::EqualityMode::Ordinary});
                    }
                    spec.hash=native_physical::NativeHashContract(std::move(types)).physical_contract();
                    for(uint32_t side=0;side<2;++side)for(const auto &key:spec.keys)
                        request.partition_keys.push_back({side,side?key.right.ordinal:key.left.ordinal});
                    spec.predicate={session,p::RegionId(next_region++)};description.regions.push_back(spec.predicate);
                    const auto roles=broadcast->sides();
                    const uint32_t build_port=roles.build_index,probe_port=roles.stream_index;
                    request.kind=p::PhysicalNodeKind::BroadcastJoin;request.broadcast=p::PhysicalBroadcastPorts{build_port,probe_port};
                    request.selected_node=std::make_shared<p::BroadcastJoinNode>(description,p::BroadcastJoinSpec{std::move(spec),build_port,probe_port});
                }
            } else if(join_body) {
                const auto physical=e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(join->region());
                p::JoinSpec spec;
                if(e::CurrentAccess::get().cast<const c::LeftSemi>(physical->join_type()))spec.type=p::JoinType::LeftSemi;
                else if(e::CurrentAccess::get().cast<const c::LeftAnti>(physical->join_type()))spec.type=p::JoinType::LeftAnti;
                else if(e::CurrentAccess::get().cast<const c::RightOuter>(physical->join_type()))spec.type=p::JoinType::Right;
                else if(e::CurrentAccess::get().cast<const c::FullOuter>(physical->join_type()))spec.type=p::JoinType::Full;
                else spec.type=e::CurrentAccess::get().cast<const c::LeftOuter>(physical->join_type())?p::JoinType::Left:p::JoinType::Inner;
                spec.buckets=uint32_t(join->get_num_partitions());
                if(!join->single_input_domain())spec.hash=join->input_hash_binding(false)->hash().physical_contract();
                spec.predicate={session,p::RegionId(next_region++)};description.regions.push_back(spec.predicate);
                if(join->single_input_domain()) {
                    request.kind=p::PhysicalNodeKind::SingleJoin;
                    request.selected_node=std::make_shared<p::SingleJoinNode>(description,p::SingleJoinSpec{spec.type,spec.predicate});
                } else {
                    std::vector<uint32_t> keys[2];
                    for(size_t side=0;side<2;++side) {
                        if(join->computed_input(side!=0)) {
                            const auto &parent=outputs.at(region.parents[side]);
                            for(auto ordinal:join->input_key_ordinals(side!=0))keys[side].push_back(parent.layout->business_to_storage().at(ordinal));
                        } else keys[side]=(side?join->right():join->left())->hash_binding()->input_ordinals();
                    }
                    require(keys[0].size()==keys[1].size(),"native Join key arity differs");
                    for(size_t i=0;i<keys[0].size();++i) {
                        const auto l=keys[0][i],r=keys[1][i];
                        spec.keys.push_back({{description.inputs[0].producer,l,description.inputs[0].columns.at(l).value},
                            {description.inputs[1].producer,r,description.inputs[1].columns.at(r).value},p::EqualityMode::Ordinary});
                    }
                    for(uint32_t side=0;side<2;++side)for(const auto &key:spec.keys)
                        request.partition_keys.push_back({side,side?key.right.ordinal:key.left.ordinal});
                    request.kind=p::PhysicalNodeKind::HashPartitionedJoin;
                    request.selected_node=std::make_shared<p::HashPartitionedJoinNode>(description,spec);
                }
            } else if(region.steps.empty()) {
                require(bool(shuffle),"empty native local computation is not a real Shuffle reader");
                p::ExchangeSpec spec;spec.buckets=uint32_t(shuffle->get_num_partitions());
                if(const auto &hash=shuffle->hash_binding()) {
                    spec.mode=p::ExchangeMode::Hash;spec.hash=hash->hash().physical_contract();
                    for(auto index:hash->input_ordinals()) spec.keys.push_back({description.inputs[0].producer,index,description.inputs[0].columns.at(index).value});
                } else if(const auto binding=shuffle->range_binding()) {
                    spec.mode=p::ExchangeMode::Range;
                    spec.fixed_range_bounds=binding->partitioner().range_bounds();
                    for(const auto &key:binding->keys()) {
                        const auto &column=description.inputs[0].columns.at(key.column_index);
                        p::PhysicalValueRef ref{description.inputs[0].producer,key.column_index,column.value};
                        spec.keys.push_back(ref);
                        spec.range_order.push_back({ref,key.descending,key.nulls_first,column.comparison});
                    }
                } else spec.mode=p::ExchangeMode::Gather;
                request.kind=p::PhysicalNodeKind::Exchange;request.selected_node=std::make_shared<p::ExchangeNode>(description,spec);
            } else {
                p::LocalRegionSpec spec;
                if(local_body && !region.root->region()->output_ordering().empty()) {
                    const auto parent=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root)->parent();
                    const auto &input=description.inputs[0];
                    const auto &parent_layout=*outputs.at(region.parents[0]).layout;
                    const auto &attributes=parent_layout.business_attributes();
                    for(const auto &order:parent->region()->output_ordering()) {
                        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
                        require(bool(reference),"ordered native local input requires actual attribute keys");
                        const auto found=std::find_if(attributes.begin(),attributes.end(),[&](const auto &attribute){return attribute->expr_id()==reference->expr_id();});
                        require(found!=attributes.end() && matching_reference(*reference,**found),"ordered native local key differs from its actual parent");
                        const auto ordinal=parent_layout.business_to_storage().at(size_t(found-attributes.begin()));
                        const auto &column=input.columns.at(ordinal);
                        if(std::none_of(description.outputs[0].columns.begin(),description.outputs[0].columns.end(),[&](const auto &out){return out.value==column.value;}))break;
                        const auto fact=order_columns.find(reference->expr_id());
                        require(fact!=order_columns.end(),"ordered native local input has no actual Sort comparison fact");
                        spec.input_order.push_back({{input.producer,ordinal,column.value},!order->direction().is_ascending(),
                            order->null_ordering().is_nulls_first(),fact->second.comparison});
                    }
                    require(!spec.input_order.empty(),"ordered native local output lost its complete visible key prefix");
                    spec.partitioned_order=true;
                    request.inputs[0].ordering=spec.input_order;
                }
                for(const auto &step:region.steps) {
                    const p::RegionRef ref{session,p::RegionId(next_region++)};description.regions.push_back(ref);
                    spec.steps.push_back({::lemo::is_native_projection(step)?p::LocalStepKind::Project:p::LocalStepKind::Filter,ref});
                }
                request.kind=p::PhysicalNodeKind::PartitionLocal;request.selected_node=std::make_shared<p::PartitionLocalNode>(description,spec);
            }
        }
        request.node=description;
        p::NodeValidationContext validation;validation.session=session;
        validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
            const auto found=external_outputs.find(ref);require(found!=external_outputs.end(),"native computation references undeclared input");return found->second;
        };
        request.selected_node->validate(validation);
        pc::PhysicalComputation computation;computation.id=next_computation++;computation.request=request;
        if((local_table || range || empty_branch || one_row) && region.root->get_num_partitions()) {
            for(int32_t i=0;i<region.root->get_num_partitions();++i) {
                pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
                part.output_ports={{0,OutputLayout::Single,1,0,0}};
                computation.partitions.push_back(std::move(part));
            }
        } else if(source) {
            const auto splits=coalesced?coalesced_source_splits(*coalesced,*source):source_splits(*source);
            const p::SourcePartitionDomain domain(source->input()->ranges(),source->input()->definition().empty_source);
            if(source->input()->definition().snapshot) graph.execution.snapshots.push_back(*source->input()->definition().snapshot);
            for(size_t i=0;i<splits.size();++i) {
                pc::ComputationPartition part;part.id=uint32_t(i);part.partition_id=uint32_t(i);
                p::append_fixed_source_inputs(part.inputs,part.input_ports,domain,splits[i],source->input()->definition().parquet_read_schema,0);
                part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
            }
        } else for(uint32_t bucket=0;bucket<uint32_t(region.root->get_num_partitions());++bucket) {
            pc::ComputationPartition part;part.id=bucket;part.partition_id=bucket;
            if(cartesian_body) {
                const uint32_t right_width=uint32_t(cartesian->input(1)->get_num_partitions());
                for(uint32_t side=0;side<2;++side) {
                    const auto maps=cartesian->input(side);
                    auto &producer=graph.computations.at(outputs.at(region.parents.at(side)).computation);
                    require(producer.partitions.size()==size_t(maps->get_num_partitions()) &&
                        producer.request.output_schema==maps->typed_core()->input_schema(),
                        "Cartesian map preparation changed its original partition domain/schema");
                    uint32_t exchange;
                    if(bucket==0) {
                        require(producer.exchanges.empty(),"Cartesian map has conflicting output ownership");
                        exchange=next_exchange++;
                        producer.exchanges.emplace_back(exchange,0,ExchangeKind::Gather,1,0);
                        for(auto &map:producer.partitions)map.output_ports={{0,OutputLayout::Single,1,0,0}};
                        job_shuffles.push_back({{},exchange,false,false,maps->typed_core()});
                    } else {
                        require(producer.exchanges.size()==1 && producer.exchanges[0].kind==ExchangeKind::Gather,
                            "Cartesian map lost its bucket-zero Shuffle declaration");
                        exchange=producer.exchanges[0].id;
                    }
                    const uint32_t map=side?bucket%right_width:bucket/right_width;
                    PlanInput input;input.producer=ProducerPartition{producer.id,producer.partitions.at(map).id,0,0};
                    input.shuffle=SharedShuffleRead{map,map+1,1};part.inputs.push_back(std::move(input));
                    part.input_ports.push_back({side,{side},PartitionReadKind::PartitionPairs,exchange});
                }
            } else if(broadcast_body) {
                const auto roles=broadcast->sides();
                const uint32_t build_port=roles.build_index,probe_port=roles.stream_index;
                const auto &probe=graph.computations.at(outputs.at(region.parents[probe_port]).computation);
                auto &build=graph.computations.at(outputs.at(region.parents[build_port]).computation);
                require(probe.partitions.size()==size_t(broadcast->get_num_partitions()) && !build.partitions.empty(),
                    "native broadcast changed its actual stream/build domain");
                uint32_t exchange;
                if(bucket==0 && build.exchanges.empty()) {
                    exchange=next_exchange++;
                    build.exchanges.emplace_back(exchange,0,ExchangeKind::Broadcast,1,0);
                    for(auto &map:build.partitions)map.output_ports={{0,OutputLayout::Single,1,0,0}};
                    job_broadcasts.push_back({broadcast->declaration().parent(),exchange});
                } else {
                    if(bucket==0) {
                        const auto numbered=e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(
                            lineage.at(region.parents[build_port]).root->region());
                        require(numbered && numbered->phase()==e::joins::FullOuterStage::NumberBuild,
                            "only an actual Full BNLJ numbered producer may share a broadcast declaration");
                    }
                    require(build.exchanges.size()==1 && build.exchanges[0].kind==ExchangeKind::Broadcast,
                        "native broadcast build lost its declared Exchange");
                    exchange=build.exchanges[0].id;
                }
                PlanInput stream;stream.producer=ProducerPartition{probe.id,probe.partitions.at(bucket).id,0,0};
                part.inputs.push_back(std::move(stream));
                PlanInput complete;complete.producer=ProducerPartition{build.id,build.partitions.front().id,0,0};
                complete.shuffle=SharedShuffleRead{0,uint32_t(build.partitions.size()),1};part.inputs.push_back(std::move(complete));
                part.input_ports={{probe_port,{0},PartitionReadKind::Narrow,0},{build_port,{1},PartitionReadKind::Broadcast,exchange}};
            } else if(join_body) {
                for(uint32_t side=0;side<2;++side) {
                    if(join->computed_input(side!=0)) {
                        const auto &parent=graph.computations.at(outputs.at(region.parents[side]).computation);
                        require(parent.partitions.size()==size_t(join->get_num_partitions()),
                            "native Join computed parent changed its actual partition domain");
                        PlanInput input;input.producer=ProducerPartition{parent.id,parent.partitions.at(bucket).id,0,0};
                        const auto index=uint32_t(part.inputs.size());part.inputs.push_back(std::move(input));
                        part.input_ports.push_back({side,{index},PartitionReadKind::Narrow,0});
                    } else shuffle_read(ordinal,computation.id,part,side,side?join->right():join->left(),region.parents[side],bucket);
                }
            } else if(candidate_reader) shuffle_read(ordinal,computation.id,part,0,candidate_reader,region.parents[0],bucket);
            else if(window_reader) shuffle_read(ordinal,computation.id,part,0,window_reader,region.parents[0],bucket);
            else if(direct_final_aggregate) shuffle_read(ordinal,computation.id,part,0,aggregate_shuffle,region.parents[0],bucket);
            else if(topk_shuffle) shuffle_read(ordinal,computation.id,part,0,topk_shuffle,region.parents[0],bucket);
            else if(shuffle) shuffle_read(ordinal,computation.id,part,0,shuffle,region.parents[0],bucket);
            else {
                const auto &parent=graph.computations.at(outputs.at(region.parents[0]).computation);
                require(parent.partitions.size()==size_t(region.root->get_num_partitions()),"native local consumer changed partition domain");
                PlanInput input;input.producer=ProducerPartition{parent.id,bucket,0,0};part.inputs.push_back(std::move(input));
                part.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
            }
            part.output_ports={{0,OutputLayout::Single,1,0,0}};computation.partitions.push_back(std::move(part));
        }
        require(computation.partitions.size()==size_t(region.root->get_num_partitions()),"native computation changed its real RDD partition domain");
        task_count+=computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native RDD task-domain capacity");
        std::optional<NativeRDDRegionSelection> selection;
        if(cartesian_body) {
            selection=NativeRDDRegionSelection{region.root,{}};
            for(size_t side=0;side<2;++side)
                selection->inputs.push_back({cartesian->region()->children()[side],cartesian->input(side),
                    outputs.at(region.parents.at(side)).schema});
        } else if(broadcast_body) {
            const auto physical=broadcast->region();
            selection=NativeRDDRegionSelection{region.root,{}};
            for(size_t side=0;side<2;++side) {
                const auto input=broadcast->logical_input(side!=0);
                selection->inputs.push_back({physical->children()[side],input,outputs.at(region.parents[side]).schema,
                    e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input)?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
            }
        } else if(join_body) {
            selection=NativeRDDRegionSelection{region.root,{}};
            const auto inputs=join->task_inputs();
            require(inputs.size()==2,"native Join requires two actual Task input cutoffs");
            for(size_t side=0;side<2;++side) {
                const auto &input=inputs[side];
                selection->inputs.push_back({input.boundary,input.owner,outputs.at(region.parents[side]).schema,
                    join->computed_input(side!=0) && e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)?
                        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
            }
        } else if (generated_body || full_stage) {
            const auto body = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root);
            selection = NativeRDDRegionSelection{region.root, {{region.root->region()->children()[0], body->parent(),
                outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(body->parent()) ?
                    NativeRDDRegionInputRole::SourceComputationOutput : NativeRDDRegionInputRole::Boundary}}};
        } else if(local_after_cutoff)
            selection=NativeRDDRegionSelection{region.root,{{region.boundary_node,region.boundary,outputs.at(region.parents[0]).schema}}};
        else if(candidate_body) {
            const auto inputs=candidate->task_inputs();
            require(inputs.size()==1,"WindowGroupLimit lost its exact Task cutoff");
            selection=NativeRDDRegionSelection{region.root,{{inputs[0].boundary,inputs[0].owner,
                outputs.at(region.parents[0]).schema}}};
        } else if(window_body) {
            require(window->window_binding()->input_layout()->storage_schema()==outputs.at(region.parents[0]).schema,
                "native Window computed cutoff schema drifted from its original child");
            const auto inputs=window->task_inputs();
            require(inputs.size()==1,"native Window lost its one actual Task input");
            selection=NativeRDDRegionSelection{region.root,{{inputs[0].boundary,inputs[0].owner,
                outputs.at(region.parents[0]).schema}}};
        } else if(aggregate_body && !aggregate->phase_binding()->is_sort_aggregate()) {
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],aggregate->parent(),outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(aggregate->parent())?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(local_body) {
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],local_owner->parent(),
                outputs.at(region.parents[0]).schema,NativeRDDRegionInputRole::OrderedLocalInput}}};
        } else if(topk_body && !topk_input) {
            const auto parent=topk->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,
                outputs.at(region.parents[0]).schema,e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?
                    NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(tail_body) {
            const auto parent=tail->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,
                outputs.at(region.parents[0]).schema,e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?
                    NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(collect_body) {
            const auto parent=collect->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        } else if(sort_body || limit_body) {
            const auto parent=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(region.root)->parent();
            selection=NativeRDDRegionSelection{region.root,{{region.root->region()->children()[0],parent,outputs.at(region.parents[0]).schema,
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent)?NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary}}};
        }
        if(keyed_readers.count((region.root ? &*region.root : nullptr))) {
            require(shuffle && region.root==shuffle,"keyed reader lineage lost its actual Hash Shuffle root");
            selection=NativeRDDRegionSelection{region.root,{{region.root->region(),region.root,shuffle->input_schema()}}};
        }
        encodings.emplace(node_id,Encoding{region.root,request.kind,output_schema,request.selected_node,std::move(selection),layout,{},{}});
        encodings.at(node_id).full_outer_stage=bool(full_stage);
        if (generated_body) encodings.at(node_id).expand = expand && expand->output().empty() ? ExpandEncoding::MarkerBody : ExpandEncoding::Body;
        if(keyed_sort_inputs.count((region.root ? &*region.root : nullptr)))encodings.at(node_id).keyed=KeyedEncoding::LocalSort;
        else if(keyed_readers.count((region.root ? &*region.root : nullptr)) || keyed_finals.count((region.root ? &*region.root : nullptr)) || keyed_outputs.count((region.root ? &*region.root : nullptr)))
            encodings.at(node_id).keyed=KeyedEncoding::Chain;
        outputs.push_back({{node_id,0},description.outputs.front(),output_schema,graph.computations.size(),layout});
        graph.execution.result_stage=computation.id;graph.execution.result_port=0;
        graph.computations.push_back(std::move(computation));
        if (expand && expand->output().empty()) {
            // The strict format82 marker body is an internal computation,
            // never a business-column layout proof. A separate real zero-field
            // projection owns the final row-domain lift for this same RDD.
            const auto core = outputs.back();
            require(core.output.columns.size() == 1 && core.output.columns[0].role == p::ValueRole::RowWitness &&
                layout->business_attributes().empty() && layout->row_carrier_ordinal() == std::optional<uint32_t>(0),
                "zero-column Expand marker lost its canonical private row witness");
            const p::NodeId output_id(next_node++);
            p::NodeDescription projected{output_id, {}, {{0, p::DatasetId(next_dataset++), layout_columns(*layout, {})}}, {}, {}};
            p::InputPort input; input.port = 0; input.producer = core.ref; input.columns = core.output.columns;
            input.domain = p::ConsumptionDomain::PerPartition;
            input.bindings = {{0, 0, input.columns[0].value}};
            projected.inputs.push_back(input);
            const p::RegionRef expressions{session, p::RegionId(next_region++)};
            projected.regions.push_back(expressions);
            p::LocalRegionSpec spec; spec.steps.push_back({p::LocalStepKind::Project, expressions});
            p::FragmentRequest output_request; output_request.identity = identity; output_request.session = session;
            output_request.kind = p::PhysicalNodeKind::PartitionLocal; output_request.node = projected;
            output_request.output_schema = output_schema; output_request.require_inline_inputs = true;
            output_request.selected_node = std::make_shared<p::PartitionLocalNode>(projected, std::move(spec));
            p::FragmentInput source; source.port = 0; source.producer = core.ref; source.columns = input.columns;
            source.source_columns = input.columns; source.schema = output_schema; source.bindings = input.bindings;
            output_request.inputs.push_back(std::move(source));
            p::NodeValidationContext validation; validation.session = session;
            validation.resolve_output = [&](p::OutputRef ref) -> const p::PhysicalOutput & {
                require(ref == core.ref, "zero-column Expand output names another marker producer"); return core.output;
            };
            output_request.selected_node->validate(validation);
            pc::PhysicalComputation output; output.id = next_computation++; output.request = output_request;
            for (const auto &part : graph.computations.at(core.computation).partitions) {
                pc::ComputationPartition target; target.id = part.id; target.partition_id = part.partition_id;
                PlanInput marker; marker.producer = ProducerPartition{graph.computations.at(core.computation).id, part.id, 0, 0};
                target.inputs.push_back(std::move(marker)); target.input_ports = {{0, {0}, PartitionReadKind::Narrow, 0}};
                target.output_ports = {{0, OutputLayout::Single, 1, 0, 0}}; output.partitions.push_back(std::move(target));
            }
            task_count += output.partitions.size();
            require(task_count <= max_rdd_partition_entries, "native RDD task-domain capacity");
            encodings.emplace(output_id, Encoding{region.root, output_request.kind, output_schema,
                output_request.selected_node, {}, layout, {}, {}});
            encodings.at(output_id).expand = ExpandEncoding::ZeroOutput;
            outputs.back() = {{output_id, 0}, projected.outputs.front(), output_schema, graph.computations.size(), layout};
            graph.execution.result_stage = output.id;
            graph.computations.push_back(std::move(output));
        }
        if(aggregate_body && aggregate->phase_binding()->is_sort_aggregate()) {
            encodings.at(node_id).aggregate=AggregateEncoding::Core;
            const auto &ordering=aggregate->phase_binding()->output_ordering();
            if(!ordering.empty()) {
                // One real SortAggregate owns both computations. The core's
                // immutable layout and values cross an internal narrow edge;
                // the output Sort, not a fabricated RDD, is the public endpoint.
                const auto core=outputs.back();
                const p::NodeId sort_id(next_node++);
                p::NodeDescription sorted{sort_id,{},{{0,p::DatasetId(next_dataset++),core.output.columns}},{},{}};
                p::InputPort input;input.port=0;input.producer=core.ref;input.columns=core.output.columns;
                input.domain=p::ConsumptionDomain::PerPartition;
                for(size_t i=0;i<input.columns.size();++i)
                    input.bindings.push_back({uint32_t(i),uint32_t(i),input.columns[i].value});
                sorted.inputs.push_back(input);
                p::OrderSpec order;order.scope=p::OrderScope::PartitionLocal;
                const auto &attributes=layout->business_attributes();
                for(const auto &key:ordering) {
                    const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(key->child());
                    require(bool(attribute),"native SortAggregate ordering requires an actual output occurrence");
                    const auto found=std::find_if(attributes.begin(),attributes.end(),[&](const auto &candidate) {
                        return candidate->expr_id()==attribute->expr_id() && matching_reference(*attribute,*candidate);
                    });
                    require(found!=attributes.end(),"native SortAggregate ordering lost its actual output occurrence");
                    const auto slot=layout->business_to_storage().at(size_t(found-attributes.begin()));
                    const auto &column=input.columns.at(slot);
                    require(column.role!=p::ValueRole::AggregateState,"native aggregate state cannot be an ordering key");
                    order.keys.push_back({{core.ref,slot,column.value},!key->direction().is_ascending(),
                        key->null_ordering().is_nulls_first(),column.comparison});
                }
                p::FragmentRequest sort_request;sort_request.identity=identity;sort_request.session=session;
                sort_request.kind=p::PhysicalNodeKind::Sort;sort_request.node=sorted;
                // Match the output codec's actual Final Hash domain for every
                // tuple width, including the existing single-key path.
                sort_request.hash_lineage=request.hash_lineage || aggregate->phase_binding()->inherits_group_hash() ||
                    (final_aggregate && aggregate_shuffle && aggregate_shuffle->hash_binding());
                sort_request.synthetic_order=order;sort_request.output_schema=output_schema;
                sort_request.selected_node=std::make_shared<p::SortNode>(sorted,order);
                p::FragmentInput source;source.port=0;source.producer=core.ref;source.columns=input.columns;
                source.source_columns=input.columns;source.schema=output_schema;source.bindings=input.bindings;
                sort_request.inputs.push_back(std::move(source));
                p::NodeValidationContext sort_validation;sort_validation.session=session;
                sort_validation.resolve_output=[&](p::OutputRef ref)->const p::PhysicalOutput & {
                    require(ref==core.ref,"native SortAggregate output Sort names another producer");return core.output;
                };
                sort_request.selected_node->validate(sort_validation);
                pc::PhysicalComputation sorted_computation;sorted_computation.id=next_computation++;
                sorted_computation.request=sort_request;
                for(const auto &part:graph.computations.at(core.computation).partitions) {
                    pc::ComputationPartition target;target.id=part.id;target.partition_id=part.partition_id;
                    PlanInput source;source.producer=ProducerPartition{graph.computations.at(core.computation).id,part.id,0,0};
                    target.inputs.push_back(std::move(source));target.input_ports={{0,{0},PartitionReadKind::Narrow,0}};
                    target.output_ports={{0,OutputLayout::Single,1,0,0}};sorted_computation.partitions.push_back(std::move(target));
                }
                task_count+=sorted_computation.partitions.size();require(task_count<=max_rdd_partition_entries,"native RDD task-domain capacity");
                encodings.emplace(sort_id,Encoding{region.root,sort_request.kind,output_schema,sort_request.selected_node,{},layout,{},{},AggregateEncoding::OutputSort});
                outputs.back()={{sort_id,0},sorted.outputs.front(),output_schema,graph.computations.size(),layout};
                graph.execution.result_stage=sorted_computation.id;
                graph.computations.push_back(std::move(sorted_computation));
            }
        }
    }
    require(!outputs.empty(),"native RDD has no selected computation");
    p::ResultContract result;result.root=outputs.back().ref;
    const auto &result_layout=*outputs.back().layout;
    require(!result_layout.business_attributes().empty() && !result_layout.row_carrier_ordinal(),
        "native RDD EP does not publish a private row-domain carrier");
    for(size_t i=0;i<result_layout.business_to_storage().size();++i) {
        const auto slot=result_layout.business_to_storage()[i];
        result.columns.push_back(outputs.back().output.columns.at(slot));
        result.columns.back().name=result_layout.business_attributes().at(i)->name();
        result.bindings.push_back({slot,uint32_t(i),result.columns.back().value});
    }
    graph.result=result;
    // A zero-partition narrow chain has no execution to fuse. Keep its compiled
    // schema/cutoff facts, but only real Exchange writers and the result own
    // schedulable Stage records. Never remove a zero-map Exchange dependency.
    std::set<uint32_t> referenced_computations;
    for (const auto &consumer:graph.computations) for (const auto &part:consumer.partitions)
        for (const auto &input:part.inputs) if(input.producer) referenced_computations.insert(input.producer->stage_id);
    graph.computations.erase(std::remove_if(graph.computations.begin(),graph.computations.end(),[&](const auto &record) {
        if (!record.partitions.empty() || !record.exchanges.empty() || record.id==graph.execution.result_stage) return false;
        require(!referenced_computations.count(record.id), "a zero narrow domain cannot supply a real producer Task");
        return true;
    }),graph.computations.end());
    const auto expected_materializations=job_shuffles.size()+job_broadcasts.size()+1;
    std::map<p::NodeId,uint32_t> computation_ids;
    for (const auto &computation : graph.computations) computation_ids.emplace(computation.request.node.id,computation.id);
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> native_input_ports;
    auto lowered=pc::lower_execution_regions(std::move(graph),{identity,session,{},{}},
        [&](const p::FragmentRequest &selected) {
            const auto found=encodings.find(selected.node.id);
            require(found!=encodings.end(),"native encoder received unknown selected computation");
            auto encoded=encode_selected_region(selected,found->second,identity,session);
            if (!requested_reads.empty()) for (const auto &port : encoded.ports)
                native_input_ports.emplace(std::make_pair(computation_ids.at(selected.node.id),port.physical_port),port.native_port);
            return encoded;
        });
    require(lowered.execution.stages.size()==expected_materializations,"native DAG acquired or removed a real Shuffle boundary");
    c::PlanSchema public_schema; std::vector<c::ExprId> expr_ids;
    for (const auto &attribute : root->region()->output()) {
        public_schema.fields.push_back({attribute->name(),attribute->data_type(),attribute->nullable(),attribute->metadata(),attribute->type_annotations()});
        expr_ids.push_back(attribute->expr_id());
    }
    // Only the exact real Final/Hash reader above can declare a coalescing
    // domain. Analysis of an arbitrary source/Join/explicit repartition never
    // grants permission merely because its Task bytes look similar.
    if(read_policy.enabled && read_policy.coalesce)for(auto &stage:lowered.execution.stages) {
        const auto analysis=analyze_physical_shuffle_reads(lowered.execution,stage);
        if(analysis.groups.size()!=1)continue;
        const auto &group=analysis.groups.front();
        if(group.inputs.size()!=1 || group.tasks.size()<2)continue;
        const auto exchange=group.inputs.front().exchange;
        const auto origin=shuffle_origins.find(exchange);
        if(!coalescible_exchanges.count(exchange) || origin==shuffle_origins.end() ||
                origin->second!=e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS)continue;
        stage.shuffle_reads=analysis.groups;
        read_policy.groups.emplace(stage.id,stage.shuffle_reads);
    }
    // Resolve the producer from the final lowered EP, rather than assuming its
    // Stage id equals a pre-lowering computation id. Retain PP metadata only
    // for domains actually attached to this query's native coalescing policy.
    std::vector<NativeShuffleQueryStageBinding> observer_bindings;
    std::set<uint32_t> observed_exchanges;
    for(const auto &domain:read_policy.groups)for(const auto &group:domain.second)for(const auto &input:group.inputs) {
        if(!observed_exchanges.insert(input.exchange).second)continue;
        const auto found=actual_shuffle_bindings.find(input.exchange);
        require(found!=actual_shuffle_bindings.end(),"native AQE read domain lost its actual Exchange");
        auto binding=found->second;size_t owners=0;
        for(const auto &producer:lowered.execution.stages)for(const auto &exchange:producer.exchanges)
            if(exchange.id==input.exchange) {
                require(exchange.kind==ExchangeKind::Hash && exchange.buckets==binding.buckets,
                    "native AQE actual Exchange differs from lowered EP");
                binding.producer_stage=producer.id;binding.output_port=exchange.port;++owners;
            }
        require(owners==1,"native AQE actual Exchange has ambiguous EP ownership");
        observer_bindings.push_back(std::move(binding));
    }
    CompiledQuery query(std::move(lowered.execution));
    // Changed read-domain declarations invalidate the old stage fingerprint.
    // Reuse only matching immutable evidence; changed stages revalidate here.
    PlanValidationReuse validation_reuse;
    validate_plan_reusing(query,lowered.validation,query.validation,validation_reuse);
    read_policy.definition=query.validation;
    auto adaptive=std::make_shared<AdaptivePhysicalPlan>();
    adaptive->shuffle_read_policy=std::move(read_policy);
    std::vector<NativeResultPlanBinding::ShuffleBinding> source_bindings;
    // Source binding provenance is necessary even when optional coalescing is
    // disabled; it must not depend on the legacy decision policy's switch.
    for (const auto &entry : actual_shuffle_bindings) {
        auto b = entry.second; size_t owners = 0;
        for (const auto &producer : query.stages) for (const auto &edge : producer.exchanges)
            if (edge.id == b.exchange_id) {
                require(edge.kind == ExchangeKind::Hash && edge.buckets == b.buckets,
                    "source Hash binding differs from its actual lowered EP");
                b.producer_stage = producer.id; b.output_port = edge.port; ++owners;
            }
        require(owners == 1,"source Hash binding has ambiguous native ownership");
        source_bindings.push_back({e::CurrentAccess::get().identity_key(b.reader),e::CurrentAccess::get().identity_key(b.exchange),
            b.shuffle_id,b.exchange_id,b.producer_stage,b.output_port,b.buckets});
    }
    if(!observer_bindings.empty())adaptive->materialization_observer=
        build_observer(std::move(observer_bindings), planning_owner);
    validate_adaptive_shuffle_read_policy(query,*adaptive->shuffle_read_policy);
    query.adaptive=std::move(adaptive);
    // Preserve the existing rejection/compilation order before publishing any
    // native execution attachment; direct computation is sealed only on success.
    const auto sealed = e::export_execution_rdd(wrapped);
    require(sealed == sql, "native RDD export changed the actual SQLExecutionRDD core");
    query.native_job=capture_native_job_compilation(sql,query,job_shuffles,job_broadcasts);
    if(action_captures)*action_captures={std::move(job_shuffles),std::move(job_broadcasts)};
    auto result_binding = NativeResultPlanBinding(e::CurrentAccess::get().identity_key(wrapped->region()), query.validation);
    result_binding.shuffles_ = std::move(source_bindings);
    using ReadKey = std::pair<uint32_t,uint32_t>;
    std::map<ReadKey,std::vector<const p::PhysicalTaskInputTrace *>> input_origins;
    std::map<std::tuple<uint32_t,uint32_t,uint32_t>,const PlanInputPort *> final_ports;
    std::map<ReadKey,std::shared_ptr<const std::vector<NativeResultPlanBinding::ReadInput>>> issued_reads;
    if (!requested_reads.empty()) {
        for (const auto &trace : lowered.input_origins) input_origins[{trace.origin.computation,trace.origin.port}].push_back(&trace);
        for (const auto &stage : query.stages) for (const auto &task : stage.tasks) for (const auto &port : task.input_ports)
            final_ports.emplace(std::make_tuple(stage.id,task.id,port.port),&port);
    }
    for (const auto &requested : requested_reads) {
        const ReadComputation *selected = nullptr;
        if (requested.port) {
            const auto found = read_computations.find({requested.region,*requested.port});
            if (found != read_computations.end()) selected = &found->second;
        } else {
            auto found = read_computations.lower_bound({requested.region,0});
            if (found != read_computations.end() && found->first.first == requested.region) {
                selected = &found->second;
                ++found;
                require(found == read_computations.end() || found->first.first != requested.region,
                    "source read occurrence has ambiguous physical input roles");
            }
        }
        if (!selected) throw e::UnsupportedQueryExecutionPath("source read occurrence has no native Shuffle consumer");
        const auto native_port = native_input_ports.at({selected->computation,selected->port});
        const ReadKey key{selected->computation,native_port};
        auto issued = issued_reads.find(key);
        if (issued == issued_reads.end()) {
            std::vector<NativeResultPlanBinding::ReadInput> inputs;
            const auto origins = input_origins.find(key);
            if (origins != input_origins.end()) for (const auto *value : origins->second) {
                const auto &trace = *value;
                const auto port = final_ports.find({trace.stage,trace.task,trace.port});
                require(port != final_ports.end() && port->second->kind == PartitionReadKind::Shuffle &&
                    port->second->exchange == selected->exchange && port->second->read_group == trace.read_group,
                    "source read provenance differs from its final Task input contract");
                inputs.push_back({trace.stage,trace.task,trace.port,trace.origin.partition,port->second->exchange,port->second->read_group,
                    trace.origin.computation,trace.origin.port});
            }
            if (inputs.empty()) throw e::UnsupportedQueryExecutionPath("source read occurrence has no final native input domain");
            issued = issued_reads.emplace(key,std::make_shared<const std::vector<NativeResultPlanBinding::ReadInput>>(std::move(inputs))).first;
        }
        result_binding.reads_.push_back({requested.path,requested.occurrence,issued->second});
    }
    return {{std::move(query),std::move(result),std::move(public_schema),std::move(expr_ids)},std::move(result_binding)};
}

NativeShuffleQueryStageBinding NativeResultPlanBinding::source_shuffle(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD> reader, const CompiledQuery &query) const {
    require(reader && validation_ && query.validation == validation_ && execution_plan_matches_validation(query,validation_),
        "source Shuffle binding requires its actual validated lowering");
    auto exchange = access.cast<const execution::exchange::ShuffleExchangeLike>(reader->region());
    for (const auto &b : shuffles_) if (access.matches_identity(b.reader,reader)) {
        require(exchange && access.matches_identity(b.exchange,exchange) && reader->handle()->shuffle_id() == b.shuffle,
            "source Shuffle lineage changed after lowering");
        return {exchange,b.shuffle,b.id,b.producer,b.port,b.buckets,reader};
    }
    throw std::invalid_argument("source Shuffle reader was not issued by this lowering");
}

bool NativeResultPlanBinding::matches(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::SparkPlan> plan, const CompiledQuery &query) const {
    return validation_ && plan && query.validation == validation_ &&
        access.matches_identity(plan_, plan) && execution_plan_matches_validation(query, validation_);
}
const std::vector<NativeResultPlanBinding::ReadInput> &NativeResultPlanBinding::source_read(
        execution::PlanningOwnerAccess &access,const NativeRDDPath &path,e::PlanningRDD::Ptr occurrence,
        const CompiledQuery &query) const {
    require(occurrence && validation_ && query.validation == validation_ && execution_plan_matches_validation(query,validation_),
        "source read binding requires its actual validated lowering");
    for (const auto &binding : reads_) if (binding.path == path) {
        require(access.matches_identity(binding.occurrence,occurrence),"source read occurrence changed after lowering");
        return *binding.inputs;
    }
    throw std::invalid_argument("source read path was not issued by this lowering");
}
} // namespace lemo
