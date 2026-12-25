#include "lemo/execution/generate_exec.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/spark_task/native_rdd_compilation_reuse.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "native_rdd_compile_internal.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/spark_task/metrics.hpp"
#include "lemo/spark_task/scan.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include "lemo/spark_task/tail.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/spark_task/empty_relation.hpp"
#include "lemo/spark_task/range.hpp"
#include "lemo/spark_task/local_table_scan.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/spark_task/scan.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <unordered_set>
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <limits>
#include <numeric>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
namespace native_rdd_compile_detail {
e::PlanningBorrow<const NativeShuffledPlanningRDD> final_hash_input(const NativeAggregatePlanningRDD &aggregate) {
    const auto &phase=aggregate.phase_binding();
    if(!phase || phase->phase()!=c::AggregateMode::Final || phase->group_input_ordinals().empty())return {};
    auto parent=e::PlanningBorrow<const NativeBatchPlanningRDD>(aggregate.parent());
    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent)) {
        require(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()) &&
            same_attributes(narrow->region()->output(),narrow->parent()->region()->output()),
            "native aggregate lineage requires actual ordering-only input wrappers");
        parent=narrow->parent();
    }
    const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(parent);
    if(!shuffle || !shuffle->hash_binding())return {};
    const auto hash=e::CurrentAccess::get().cast<const c::HashPartitioning>(shuffle->routing_partitioning());
    require(bool(hash),"native Final lineage lost its actual Hash Shuffle");
    for(auto route:shuffle->hash_binding()->input_ordinals())
        require(std::find(phase->group_input_ordinals().begin(),phase->group_input_ordinals().end(),route)!=phase->group_input_ordinals().end(),
            "native Final lineage route is outside its complete grouping tuple");
    shuffle->handle()->validate(shuffle->dependency());
    shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
    return shuffle;
}
// Aggregate lineage already supports Partial state output. Admit it only
// when the actual input owns the exact ordinary Hash grouping domain; a map
// Partial over arbitrary source partitions still has no bucket lineage.
bool inherited_aggregate_hash_input(const NativeAggregatePlanningRDD &aggregate) {
    const auto phase=aggregate.phase_binding();
    return phase && phase->inherits_group_hash();
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compile_native_rdd_region_impl(const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema,NativeRegionLineage lineage, bool separate_join_sort,
        bool prepare_direct_output) {
    for (const auto &input : selection.inputs)
        if (input.prepared_layout) (void)prepare_native_rdd_input_layout(input);

    StartupTrace timing("master", "native_region.compile");
    log_planning_decision("native_region", "compile_begin", [&](LogRecord &record) {
        record.field("root_identity_hash", uint64_t(e::CurrentAccess::get().identity_hash(selection.root)))
            .field("input_count", uint64_t(selection.inputs.size()))
            .field("lineage", uint64_t(lineage));
    });
    if(lineage==NativeRegionLineage::LocalSort) {
        const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(selection.root);
        const auto sort=narrow?e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()):e::PlanningBorrow<const e::SortExec>{};
        require(narrow && sort && narrow->sort_binding() && (!sort->global() ||
            narrow->parent()->region()->output_partitioning()->satisfies(*sort->required_child_distribution()[0])),
            "local Sort lineage requires its actual partition-local Sort RDD and binding");
    } else if(lineage==NativeRegionLineage::HashShuffle) {
        const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(selection.root);
        const auto hash=shuffle?e::CurrentAccess::get().cast<const c::HashPartitioning>(shuffle->routing_partitioning()):e::PlanningBorrow<const c::HashPartitioning>{};
        require(shuffle && hash && shuffle->hash_binding(),"Hash reader lineage requires actual Hash Shuffle binding");
        shuffle->handle()->validate(shuffle->dependency());
        shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
    } else if(lineage==NativeRegionLineage::FinalAggregate) {
        const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(selection.root);
        require(aggregate && (final_hash_input(*aggregate) || inherited_aggregate_hash_input(*aggregate)),
            "aggregate lineage requires its actual complete Hash input domain");
    }

    const auto coalesced_scope=selection.root?find_native_coalesced_input(*selection.root):nullptr;
    require(!coalesced_scope || !native_coalesced_source_input(*coalesced_scope),
        "native Coalesce compilation requires its actual grouped-source scope");
    require(!e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(selection.root),
        "native Union compilation requires its actual branch or concatenation scope");
    if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(selection.root))
        return compile_take_ordered_phase(*topk,selection,storage_schema);
    if(const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(selection.root); shuffle && shuffle->take_ordered_origin())
        return compile_take_ordered_shuffle(*shuffle,selection,storage_schema);
    if (const auto tail=e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(selection.root))
        return compile_native_tail_phase(*tail, selection, storage_schema);
    if(const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(selection.root))
        return compile_collect_phase(*collect,selection,storage_schema);
    if (const auto seed=selection.root?find_native_one_row_input(*selection.root):e::PlanningBorrow<const NativeOneRowPlanningRDD>{}) {
        require(selection.inputs.empty(), "OneRowRelation cannot read external cutoffs");
        auto leaf=selection.root->region();
        while(leaf->children().size()==1) leaf=leaf->children()[0];
        require(bool(e::CurrentAccess::get().cast<const e::RDDScanExec>(leaf)) &&
            leaf->fast_equals(*seed->region()), "OneRowRelation lost its actual scan boundary");
        auto session=selection.root->planning_services()->open_compile_session();
        require(bool(session), "OneRowRelation compile session unavailable");
        auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
        NativeTaskRegionOptions options;options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
        NativeTaskInputBinding input{leaf,[](d::Connection &,const NativeTaskIndexAllocator &allocate) {
            // A zero-column projection retains the real DummyScan cardinality.
            // The existing row-domain lift supplies its private transport slot.
            auto dummy=d::make_uniq<d::LogicalDummyScan>(allocate());
            auto tuple=d::make_uniq<d::LogicalProjection>(allocate(),d::vector<d::unique_ptr<d::Expression>>{});
            tuple->children.push_back(std::move(dummy));tuple->ResolveOperatorTypes();return tuple;
        }};
        NativeLogicalPlan plan;
        plan.root=compile_native_task_region(connection,selection.root->region(),{input},options);
        auto layout=prepare_native_rdd_output_layout(selection.root,storage_schema);
        const auto proof=retain_native_row_domains(plan.root,*binder);
        layout->validate_native(*selection.root,*plan.root,proof);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
        auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{},layout->storage_schema());
        return {std::move(checked),0,{},std::move(layout)};
    }
    if (const auto empty=selection.root; empty &&
            (inputless_empty_chain(*empty) ||
             (empty->get_num_partitions()==0 && selection.inputs.empty() &&
              !e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(empty)))) {
        require(selection.inputs.empty(), "native empty branch cannot read inputs");
        auto session=empty->planning_services()->open_compile_session();
        require(bool(session), "native empty compile session unavailable");
        auto &connection=session->connection();
        auto binder=d::Binder::CreateBinder(*connection.context);
        NativeLogicalPlan plan;
        plan.root=compile_native_empty_output(empty->region()->output(),binder->GenerateTableIndex());
        auto layout=prepare_native_rdd_output_layout(empty,storage_schema);
        const auto row_domain=retain_native_row_domains(plan.root,*binder);
        layout->validate_native(*empty,*plan.root,row_domain);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
        auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{},std::move(output));
        return {std::move(checked),0,{},std::move(layout)};
    }
    const auto range_value_input = selection.root ? native_range_value_input(*selection.root) :
        e::PlanningBorrow<const NativeRangePlanningRDD>{};
    const bool range_value_boundary = range_value_input && selection.inputs.size() == 1 &&
        selection.inputs[0].owner == range_value_input && selection.inputs[0].role == NativeRDDRegionInputRole::Boundary &&
        selection.inputs[0].storage_schema && *selection.inputs[0].storage_schema == prepare_native_rdd_output_schema(*range_value_input);
    const auto partition_input = selection.root && !range_value_boundary ?
        find_native_partition_input(*selection.root) : NativeBatchPlanningRDD::Ptr{};
    const auto local=e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(partition_input);
    const auto range=e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(partition_input);
    auto leaf=selection.root->region();
    if(partition_input) {
        while(leaf->children().size()==1 && (::lemo::is_native_projection(leaf) || e::CurrentAccess::get().cast<const e::CollectMetricsExec>(leaf) || e::CurrentAccess::get().cast<const e::FilterExec>(leaf) || e::CurrentAccess::get().cast<const e::LocalLimitExec>(leaf) || e::CurrentAccess::get().cast<const e::GlobalLimitExec>(leaf) || e::CurrentAccess::get().cast<const e::SortExec>(leaf)))leaf=leaf->children()[0];
        require(leaf->fast_equals(*partition_input->region()),"partition input lost its actual physical leaf");
    }
    // A zero-field collection has an internal semantic projection over its
    // physical witness scan, even when no public P/F node precedes the leaf.
    const bool input_pipeline=partition_input && (partition_input!=selection.root ||
        (local && local->region()->output().empty()));
    require(selection.root && ((local || range) ? selection.inputs.empty() : !selection.inputs.empty()) && selection.inputs.size()<=128,
        "native region selection requires its actual root and declared cutoffs");
    const auto &rdd=*selection.root;
    const auto window=dynamic_cast<const NativeWindowPlanningRDD *>(&rdd);
    const auto candidate=dynamic_cast<const NativeWindowGroupLimitPlanningRDD *>(&rdd);
    if(candidate) {
        candidate->validate();
        const auto expected=candidate->task_inputs();
        require(expected.size()==1 && selection.inputs.size()==1 && selection.inputs[0].owner==expected[0].owner &&
            selection.inputs[0].boundary==expected[0].boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==prepare_native_rdd_output_schema(*expected[0].owner),
            "WindowGroupLimit requires its authenticated complete Task cutoff");
    }
    if(window) {
        window->validate();
        if(window->window_binding()->direct_hash_input()) {
            const auto sorted=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(window->parent());
            const auto shuffle=sorted?e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(sorted->parent()):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
            require(shuffle && selection.inputs.size()==1 && selection.inputs[0].owner==shuffle &&
                selection.inputs[0].boundary==rdd.region()->children()[0]->children()[0] &&
                selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
                *selection.inputs[0].storage_schema==shuffle->input_schema() &&
                shuffle->input_schema()==window->window_binding()->input_layout()->storage_schema(),
                "native Window requires its actual complete Hash Shuffle cutoff");
        } else require(selection.inputs.size()==1 && selection.inputs[0].owner==window->parent() &&
            selection.inputs[0].boundary==rdd.region()->children()[0] &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==window->window_binding()->input_layout()->storage_schema(),
            "native Window requires its actual complete immediate parent computed cutoff");
    }
    const auto sample_input = native_sample_input(rdd);
    const auto sample_consumer = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(rdd.self());
    const bool upper_sample = sample_input && sample_input != rdd.self();
    const bool immediate_sample_cut = upper_sample && sample_consumer && selection.inputs.size() == 1 &&
        selection.inputs[0].owner == sample_consumer->parent() &&
        selection.inputs[0].boundary == rdd.region()->children()[0] && selection.inputs[0].storage_schema &&
        *selection.inputs[0].storage_schema == prepare_native_rdd_output_schema(*sample_consumer->parent());
    const auto full_input = native_full_outer_input(rdd);
    const auto expand_input = full_input ? full_input : native_expand_input(rdd);
    const bool upper_expand = expand_input && expand_input != rdd.self();
    const auto expand_consumer = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(rdd.self());
    const bool immediate_expand_cut = expand_consumer && (has_local_expand(*expand_consumer->parent()) || native_full_outer_input(*expand_consumer->parent())) &&
        selection.inputs.size() == 1 && selection.inputs[0].owner == expand_consumer->parent() &&
        selection.inputs[0].boundary == rdd.region()->children()[0] &&
        (selection.inputs[0].role == NativeRDDRegionInputRole::Boundary ||
         selection.inputs[0].role == NativeRDDRegionInputRole::OrderedLocalInput) && selection.inputs[0].storage_schema &&
        *selection.inputs[0].storage_schema == prepare_native_rdd_output_schema(*expand_consumer->parent(), selection.inputs[0].storage_schema);
    if (upper_expand) {
        auto cutoff = rdd.region();auto current = rdd.self();
        while (current != expand_input) {
            const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current);
            require(narrow && cutoff->children().size() == 1, "Expand consumer lost its physical lineage");
            cutoff = cutoff->children()[0];current = narrow->parent();
        }
        require(immediate_expand_cut || (selection.inputs.size() == 1 && selection.inputs[0].owner == expand_input &&
            selection.inputs[0].boundary == cutoff && selection.inputs[0].role == NativeRDDRegionInputRole::Boundary &&
            selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema == prepare_native_rdd_output_schema(*expand_input)),
            "Expand consumer requires its exact complete computed cutoff");
    }
    const auto window_input=find_native_window_input(rdd);
    const bool upper_window=window_input && window_input!=&rdd;
    if(upper_window) {
        // The cut belongs to the final root clone, not the Window owner's
        // detached clone. Bind all common Window slots before upper P/F.
        auto cutoff=rdd.region();const NativeBatchPlanningRDD *current=&rdd;
        while(current!=window_input) {
            const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current);
            require(narrow && cutoff->children().size()==1,
                "native Window consumer lost its actual physical lineage");
            cutoff=cutoff->children()[0];current=(narrow->parent() ? &*narrow->parent() : nullptr);
        }
        require(selection.inputs.size()==1 && (selection.inputs[0].owner ? &*selection.inputs[0].owner : nullptr)==window_input &&
            selection.inputs[0].boundary==cutoff &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==prepare_native_rdd_output_schema(*window_input),
            "native Window consumer requires its actual complete common computed cutoff");
    }
    const auto union_rdd=find_native_union_input(rdd);
    if(union_rdd) {
        require(selection.inputs.size()==1 && (selection.inputs[0].owner ? &*selection.inputs[0].owner : nullptr)==union_rdd &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==prepare_native_rdd_output_schema(*union_rdd),
            "native Union consumer requires its actual complete common computed cutoff");
    }
    const bool ordered_local=std::any_of(selection.inputs.begin(),selection.inputs.end(),[](const auto &input) {
        return input.role==NativeRDDRegionInputRole::OrderedLocalInput;
    });
    if(ordered_local) {
        const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
        require(narrow && native_ordered_local_input_mapping(*narrow) && selection.inputs.size()==1 &&
            selection.inputs[0].owner==narrow->parent() && rdd.region()->children()[0]==selection.inputs[0].boundary,
            "ordered local selection requires its qualified actual immediate parent");
    }
    Correspondence allowed;collect_correspondence(selection.root,rdd.region(),allowed,false);
    std::unordered_set<const e::SparkPlan *> cutoffs;
    std::vector<NativeTaskSource> sources;
    std::vector<std::vector<uint32_t>> mappings;
    std::vector<NativeInputProjection> projections;
    for (size_t i=0;i<selection.inputs.size();++i) {
        const auto &input=selection.inputs[i];
        NativeRDDOutputLayout::Ptr prepared_input;
        const auto shuffled=computed_join_input_owner(allowed,input.boundary,input.owner);
        const bool computed_join_input=bool(shuffled);
        if(computed_join_input)shuffled->validate_inputs();
        require(input.owner && input.boundary && cutoffs.insert((input.boundary ? &*input.boundary : nullptr)).second,
            "native region selection requires distinct physical cutoff identities");
        const auto occurrence=std::find_if(allowed.begin(),allowed.end(),[&](const auto &candidate) {
            return candidate.owner==input.owner && candidate.boundary==input.boundary;
        });
        require(occurrence!=allowed.end(), "native region cutoff is not the actual owner/physical child occurrence");
        require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),
            "native region cutoff belongs to another query context/services");
        NativeTaskSource native;native.port=uint32_t(i+1);
        std::vector<uint32_t> mapping;
        require(input.role==NativeRDDRegionInputRole::Boundary || input.role==NativeRDDRegionInputRole::SourceComputationOutput || input.role==NativeRDDRegionInputRole::OrderedLocalInput,
            "native region input has an unknown boundary role");
        if (input.role==NativeRDDRegionInputRole::SourceComputationOutput ||
            (input.role==NativeRDDRegionInputRole::OrderedLocalInput && e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner))) {
            const auto aggregate=dynamic_cast<const NativeAggregatePlanningRDD *>(&rdd);
            const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
            const auto broadcast=dynamic_cast<const NativeBroadcastJoinPlanningRDD *>(&rdd);
            const bool broadcast_input=broadcast && ((broadcast->logical_input(false)==input.owner && rdd.region()->children()[0]==input.boundary) ||
                (broadcast->logical_input(true)==input.owner && rdd.region()->children()[1]==input.boundary));
            const bool selected_parent=computed_join_input || broadcast_input || (aggregate && aggregate->parent()==input.owner) ||
                (narrow && (e::CurrentAccess::get().cast<const e::SortExec>(rdd.region()) ||
                    e::CurrentAccess::get().cast<const e::BaseLimitExec>(rdd.region())) && narrow->parent()==input.owner) ||
                (ordered_local && input.role==NativeRDDRegionInputRole::OrderedLocalInput && narrow && narrow->parent()==input.owner);
            require(e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner) && (input.owner ? &*input.owner : nullptr)!=(selection.root ? &*selection.root : nullptr) &&
                selected_parent && (computed_join_input || broadcast_input || (rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary)),
                "native Source output requires its selected immediate Sort/Aggregate/Limit parent");
            require(input.storage_schema && *input.storage_schema==prepare_native_rdd_output_schema(*input.owner),
                "native Source output cannot replace its complete positional schema");
            native.identity="__native_rdd_source_output";native.schema=*input.storage_schema;
            // The producer has already selected its physical columns. The
            // computation edge is identity-mapped, not its file-scan mapping.
        } else if (const auto source=e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)) {
            native.identity=source->source_identity();native.schema=source->source_schema();
            mapping=source->output_to_source_column();
            require(!input.storage_schema || *input.storage_schema==native.schema,
                "native source cutoff cannot replace its fixed schema");
        } else if (const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(input.owner)) {
            shuffle->handle()->validate(shuffle->dependency());
            native.identity="__native_shuffle_input";native.schema=shuffle->input_schema();
            require(!input.storage_schema || *input.storage_schema==native.schema,
                "native Shuffle cutoff cannot replace its sealed schema");
        } else {
            require((input.owner ? &*input.owner : nullptr)!=(selection.root ? &*selection.root : nullptr), "native computed region cannot replace itself with an input proxy");
            const auto aggregate=dynamic_cast<const NativeAggregatePlanningRDD *>(&rdd);
            const bool immediate_aggregate_parent=aggregate && aggregate->parent()==input.owner &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_aggregate=false;
            if(e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(input.owner)) {
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_aggregate=local==input.boundary;
            }
            const auto root_limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(rdd.region());
            const auto limit_owner=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
            const bool immediate_limit_parent=root_limit && limit_owner && limit_owner->limit_binding() &&
                limit_owner->parent()==input.owner && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_limit=false;
            const auto cutoff_limit=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input.owner);
            if(cutoff_limit && cutoff_limit->limit_binding()) {
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_limit=local==input.boundary;
            }
            const auto root_sort=e::CurrentAccess::get().cast<const e::SortExec>(rdd.region());
            const auto root_narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
            const bool immediate_sort_parent=root_sort && root_narrow && root_narrow->parent()==input.owner &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            const bool immediate_local_parent=input.role==NativeRDDRegionInputRole::OrderedLocalInput && ordered_local && root_narrow &&
                (::lemo::is_native_projection(rdd.region()) || e::CurrentAccess::get().cast<const e::FilterExec>(rdd.region())) &&
                root_narrow->parent()==input.owner && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_sort=false;
            if (e::CurrentAccess::get().cast<const e::SortExec>(input.owner->region())) {
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_sort=local==input.boundary;
            }
            const auto broadcast=dynamic_cast<const NativeBroadcastJoinPlanningRDD *>(&rdd);
            const bool broadcast_input=broadcast && ((broadcast->logical_input(false)==input.owner && rdd.region()->children()[0]==input.boundary) ||
                (broadcast->logical_input(true)==input.owner && rdd.region()->children()[1]==input.boundary));
            bool local_above_topk=false;
            if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(input.owner)) {
                qualify_take_ordered_final_output(*topk);
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local) ||
                        e::CurrentAccess::get().cast<const e::BaseLimitExec>(local) ||
                        e::CurrentAccess::get().cast<const e::SortExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_topk=local==input.boundary;
                const bool window_above_topk = window && window->parent() == input.owner &&
                    input.owner->get_num_partitions() == 1;
                const bool aggregate_above_topk=immediate_aggregate_parent && aggregate->phase_binding() &&
                    rdd.region()->output_ordering().empty();
                require(local_above_topk || window_above_topk || broadcast_input || aggregate_above_topk,
                    "native TopK Final cutoff requires a qualified actual consumer");
                // The ordered Join encoding validates and sorts the actual
                // output separately. Its core consumes the TopK result as a bag.
                require(rdd.region()->output_ordering().empty() || ordered_local || window_above_topk ||
                    (broadcast_input && separate_join_sort) ||
                    (root_narrow && (root_narrow->limit_binding() || root_narrow->sort_binding())),
                    "native TopK consumer ordering requires its qualified immediate input");
            }
            bool local_above_collection=false;
            if(e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(input.owner) ||
                e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(input.owner)) {
                qualify_native_collection_final_output(*input.owner);
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_collection=local==input.boundary;
            }
            const auto cartesian=dynamic_cast<const NativeCartesianPlanningRDD *>(&rdd);
            const bool cartesian_input=cartesian && selection.inputs.size()==2 &&
                ((cartesian->input(0)==input.owner && rdd.region()->children()[0]==input.boundary) ||
                 (cartesian->input(1)==input.owner && rdd.region()->children()[1]==input.boundary));
            if(cartesian_input)require(input.storage_schema && *input.storage_schema==
                e::CurrentAccess::get().cast<const NativeCartesianMapPlanningRDD>(input.owner)->typed_core()->input_schema(),
                "Cartesian cutoff changed its complete map output schema");
            const bool candidate_parent=candidate && candidate->parent()==input.owner &&
                rdd.region()->children()[0]==input.boundary;
            const bool computed_coalesce_input = coalesced_scope && input.owner == coalesced_scope->self() &&
                selection.inputs.size() == 1 && input.role == NativeRDDRegionInputRole::Boundary &&
                input.storage_schema && *input.storage_schema == prepare_native_rdd_output_schema(*coalesced_scope);
            require(computed_join_input || computed_coalesce_input || range_value_boundary || candidate_parent || e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(input.owner) ||
                cartesian_input || e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(input.owner) ||
                e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(input.owner) ||
                e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(input.owner) || broadcast_input || immediate_sort_parent || local_above_sort ||
                immediate_aggregate_parent || local_above_aggregate || immediate_limit_parent || local_above_limit || immediate_local_parent || local_above_topk || local_above_collection ||
                immediate_sample_cut || (upper_sample && input.owner == sample_input) ||
                immediate_expand_cut || (upper_expand && input.owner == expand_input) ||
                (union_rdd && (input.owner ? &*input.owner : nullptr)==union_rdd) || (window && window->parent()==input.owner) ||
                (upper_window && (input.owner ? &*input.owner : nullptr)==window_input),
                "native computed cutoff is not an actual Join or selected Sort region boundary");
            native.identity="__native_rdd_region_input";
            prepared_input = prepare_native_rdd_input_layout(input);
            native.schema = prepared_input->storage_schema();
        }
        if(computed_join_input) {
            const auto layout=prepared_input;
            require(bool(layout), "native computed input lost its prepared layout");
            layout->validate(*input.owner,native.schema);
            mapping=layout->business_to_storage();
            projections.push_back(NativeInputProjection::columns(mapping));
        } else if(input.boundary->output().empty()) {
            const auto source = e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner);
            if (source && source->cache_generation() && input.role == NativeRDDRegionInputRole::Boundary) {
                projections.push_back(NativeInputProjection::columns({}));
            } else {
                const auto layout=prepared_input ? prepared_input :
                    (input.prepared_layout ? prepare_native_rdd_input_layout(input) :
                     prepare_native_rdd_output_layout(input.owner,native.schema));
                require(layout->row_carrier_ordinal() && layout->business_to_storage().empty(),
                    "zero-column input has no actual row-domain output layout");
                projections.push_back(NativeInputProjection::columns(layout->business_to_storage()));
            }
        } else projections.push_back(mapping.empty()?NativeInputProjection::identity():NativeInputProjection::columns(mapping));
        validate_storage_schema(native.schema);sources.push_back(std::move(native));mappings.push_back(std::move(mapping));
    }
    auto compilation=rdd.planning_services()->open_compile_session();
    require(bool(compilation),"native RDD compile session unavailable");
    auto &connection=compilation->connection();
    auto binder=d::Binder::CreateBinder(*connection.context);
    const auto qualify_bindings=[&](const auto &self,const e::SparkPlan::Ptr &node)->void {
        if(cutoffs.count((node ? &*node : nullptr)))return;
        if (const auto join = e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(node)) {
            // collect_correspondence checked both ordered tuples against the
            // same Hash family. Recheck the shared domain on this connection,
            // including when no new Exchange was needed. A prepared Join key
            // is BLOB. A VARCHAR here is compared again as a SQL value.
            const auto keys = join->left_keys();
            if (std::any_of(keys.begin(), keys.end(), [](const auto &key) {
                    return key->data_type().id() == d::LogicalTypeId::VARCHAR;
                })) {
                const auto actual = std::find_if(allowed.begin(), allowed.end(),
                    [&](const auto &entry) { return entry.boundary == node; });
                require(actual != allowed.end(), "native Join has no actual RDD owner");
                const auto owner = e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(actual->owner);
                require(bool(owner), "native Join lost its routing owner");
                if (!owner->single_input_domain()) {
                    const auto route = owner->input_hash_binding(false);
                    require(bool(route), "native Join lost its Hash binding");
                    route->validate_comparison_domain(connection, {});
                }
            }
        }
        if(const auto actual_window=e::CurrentAccess::get().cast<const e::window::WindowExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Window has no actual RDD owner");
            const auto owner=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(actual->owner);
            require(owner && owner->window_binding(),"native Window has no immutable typed binding");
            owner->window_binding()->validate(*actual_window,*owner->parent());
            owner->window_binding()->revalidate(connection,*actual_window);
        }
        if(const auto aggregate=e::CurrentAccess::get().cast<const e::aggregate::HashAggregateExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native aggregate has no actual RDD owner");
            const auto owner=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(actual->owner);
            require(owner && owner->phase_binding(),"native aggregate has no frozen phase binding");
            // Hash qualification is authenticated once, at native region construction.
        }
        if(const auto aggregate=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Sort aggregate has no actual RDD owner");
            const auto owner=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(actual->owner);
            require(owner && owner->phase_binding(),"native Sort aggregate has no frozen phase binding");
            owner->phase_binding()->revalidate(connection,*aggregate,owner->parent()->region()->output(),prepare_native_rdd_output_schema(*owner->parent()));
        }
        if(const auto limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Limit has no actual RDD owner");
            const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(actual->owner);
            require(narrow && narrow->limit_binding(),"native Limit has no immutable phase binding");
            narrow->limit_binding()->validate(*limit,*narrow->parent());
        }
        if(const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Sort has no actual RDD owner");
            const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(actual->owner);
            require(narrow && narrow->sort_binding(),"native Sort has no frozen ordering certificate");
            narrow->sort_binding()->validate(*sort,narrow->parent()->region()->output(),prepare_native_rdd_output_schema(*narrow->parent()));
            narrow->sort_binding()->revalidate(connection,*sort);
        }
        for(const auto &child:node->children())self(self,child);
    };
    qualify_bindings(qualify_bindings,rdd.region());
    std::vector<NativeTaskInputBinding> bindings;
    for(size_t i=0;i<selection.inputs.size();++i) {
        const auto input=selection.inputs[i];const auto source=sources[i];const auto mapping=mappings[i];const auto projection=projections[i];
        bindings.push_back({input.boundary,[&,input,source,mapping,projection](d::Connection &target,const NativeTaskIndexAllocator &) {
            if (const auto scan=e::CurrentAccess::get().cast<const e::datasources::v2::BatchScanExec>(input.boundary))
                return compile_native_scan_input(target,*scan,source,*binder,mapping);
            auto native=compile_native_boundary_input(target,input.boundary->output(),source,*binder,projection);
            const auto root_limit = e::CurrentAccess::get().cast<const e::BaseLimitExec>(rdd.region());
            const bool ordered_limit = root_limit && !root_limit->child()->output_ordering().empty() &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            size_t join_side = 0;
            const auto shuffled = computed_join_input_owner(allowed, input.boundary, input.owner, &join_side);
            const bool ordered_join=shuffled && bool(e::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(shuffled->region()));
            if(ordered_local || ordered_limit || ordered_join) {
                // Task proxies do not inherit an input stream's ordering. Like
                // the original TaskProxy OrderModifier, restore the actual
                // boundary order before evaluating its one Project/Filter.
                require(ordered_join || (rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary),
                    "ordered input must be its actual immediate child");
                const auto attributes=input.boundary->output();
                auto ordering=input.boundary->output_ordering();
                if (ordered_join) {
                    // An upstream Inner SMJ can advertise an equivalent key
                    // from either side. The isolated task binds the consuming
                    // Join's exact key occurrence at this boundary.
                    const auto required = shuffled->region()->required_child_ordering()[join_side];
                    require(c::SortOrder::ordering_satisfies(ordering,required),
                        "ordered Join computed input does not satisfy its required order");
                    ordering = required;
                }
                require(!ordering.empty(),"ordered local computation has no actual input order");
                CatalystExpressionCompiler compiler(target, c::AttributeSeq(attributes));
                native->ResolveOperatorTypes();const auto columns=native->GetColumnBindings();
                d::vector<d::BoundOrderByNode> orders;
                for(const auto &key:ordering) {
                    const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(key->child());
                    const int32_t index=reference?compiler.input_ordinal(reference->expr_id()):-1;
                    require(reference && index>=0 && size_t(index)<attributes.size() && same_key_reference(*reference,*attributes[size_t(index)]),
                        "ordered local boundary requires an unchanged actual attribute occurrence");
                    auto bound=compiler.compile_order(*compiler.bind_order(key));
                    require(bound.expression->GetExpressionClass()==d::ExpressionClass::BOUND_REF,
                        "ordered local boundary preparation rewrites its direct input slot");
                    const auto &slot=bound.expression->Cast<d::BoundReferenceExpression>();
                    require(slot.Index()==uint32_t(index) && slot.GetReturnType().EqualsIncludingCollation(attributes[size_t(index)]->data_type()) &&
                        size_t(index)<columns.size(),"ordered local boundary key/type differs from its actual input slot");
                    bound.expression=d::make_uniq<d::BoundColumnRefExpression>(slot.GetReturnType(),columns[size_t(index)]);
                    orders.push_back(std::move(bound));
                }
                auto restored=d::make_uniq<d::LogicalOrder>(std::move(orders));restored->children.push_back(std::move(native));
                restored->ResolveOperatorTypes();native=std::move(restored);
            }
            return native;
        }});
    }
    if (local) {
        const auto scan=e::CurrentAccess::get().cast<const e::LocalTableScanExec>(leaf);const auto count=local->slice_count();
        require(scan && local->region()->fast_equals(*scan) && (!scan->rows() || native_local_relation_data(*scan->rows())==local->native_data()) &&
            count==scan->row_count() &&
            (!count || (local->leaf_node_default_parallelism()>0 &&
                local->get_num_partitions()==int32_t(std::min<uint64_t>(count,uint64_t(local->leaf_node_default_parallelism()))))),
            "native LocalTableScan internal leaf facts differ from its actual owner");
        bindings.push_back({scan,[scan,count](d::Connection &target,const NativeTaskIndexAllocator &allocate) {
            const auto scan_index=allocate();
            std::optional<d::TableIndex> zero_column_projection;
            if (scan->output().empty()) zero_column_projection=allocate();
            return compile_native_local_table_scan(target,*scan,0,count,scan_index,zero_column_projection);
        }});
    }
    if (range) {
        const auto node=e::CurrentAccess::get().cast<const e::RangeExec>(leaf);const auto parts=range->partitions();
        require(node && node->fast_equals(*range->region()) && !node->is_empty_range() && node->num_slices()>0 &&
            parts->size()==size_t(node->num_slices()), "native Range internal domain differs from its actual owner");
        const NativeRangeInputContract recipe{node->start(),node->end(),node->step(),uint32_t(node->num_slices())};
        for(size_t i=0;i<parts->size();++i) {
            require(std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->at(i)) && parts->at(i)->index()==int32_t(i),
                "native Range lost its actual indexed Partition");
            const auto expected=node->partition_bounds(int32_t(i));
            const auto actual=native_range_input_bounds(recipe,uint32_t(i));
            require(actual[0]==expected.start && actual[1]==expected.end && actual[2]==expected.step,
                "native Range parameter recipe differs from Spark BigInt boundaries");
        }
        const auto slice=parts->front();
        bindings.push_back({node,[node,slice](d::Connection &target,const NativeTaskIndexAllocator &allocate) {
            const auto seed=allocate(), parameters=allocate(), output=allocate();
            return compile_native_range(target,*node,slice->index(),{seed,parameters,output});
        }});
    }
    NativeTaskRegionOptions options;options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
    options.distinct_inputs = [&](const e::SparkPlan &node) {
        const auto found = std::find_if(allowed.begin(), allowed.end(), [&](const auto &entry) {
            return entry.boundary && &*entry.boundary == &node;
        });
        if (found == allowed.end()) return NativeAggregateDistinctInput::NoDistinct;
        const auto owner = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(found->owner);
        if (!owner || !owner->phase_binding()->prepared_distinct_input()) return NativeAggregateDistinctInput::NoDistinct;
        const auto schema=prepare_native_rdd_output_schema(*owner->parent());
        if (const auto *hash = dynamic_cast<const e::aggregate::HashAggregateExec *>(&node)) {
            owner->phase_binding()->revalidate(connection, *hash, owner->parent()->region()->output(), schema);
        } else {
            const auto *sort = dynamic_cast<const e::aggregate::SortAggregateExec *>(&node);
            require(sort, "prepared DISTINCT input requires its actual aggregate");
            owner->phase_binding()->revalidate(connection, *sort, owner->parent()->region()->output(), schema);
        }
        return NativeAggregateDistinctInput::PreparedByPlanner;
    };
    options.qualify_hash_aggregate = [&](d::Connection &target, const e::aggregate::HashAggregateExec &node) {
        require(&target == &connection, "native aggregate qualification changed compile connection");
        const auto actual = std::find_if(allowed.begin(), allowed.end(), [&](const auto &entry) {
            return entry.boundary && &*entry.boundary == &node;
        });
        require(actual != allowed.end(), "native aggregate has no actual RDD owner");
        const auto owner = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(actual->owner);
        require(owner && owner->phase_binding(), "native aggregate has no frozen phase binding");
        owner->phase_binding()->revalidate(target, node, owner->parent()->region()->output(),
            prepare_native_rdd_output_schema(*owner->parent()));
        return node.native_support();
    };
    NativeLogicalPlan plan;plan.root=compile_native_task_region(connection,rdd.region(),bindings,options);
    if (separate_join_sort) {
        // Region compilation seals the output slots above the Join's local
        // Order. Its one-to-one Sort consumer will restore the same ordering.
        require(plan.root->type == d::LogicalOperatorType::LOGICAL_PROJECTION &&
            plan.root->children.size() == 1 &&
            plan.root->children.front()->type == d::LogicalOperatorType::LOGICAL_ORDER_BY &&
            plan.root->children.front()->children.size() == 1,
            "Join core lost its explicit output Order");
        auto order = std::move(plan.root->children.front());
        plan.root->children.front() = std::move(order->children.front());
        plan.root->ResolveOperatorTypes();
    }
    auto output_layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    output_layout->validate_native(rdd,*plan.root,row_domain);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=output_layout->storage_schema();
    for(const auto &field:output)plan.names.emplace_back(field.name);
    uint32_t ordered_existence_join=0, ordered_outer_join=0;
    bool ordered_left_join=false, ordered_join=false, composite_join=false, local_sort=false, global_sort=false, any_join=false;
    size_t local_limits=0,global_limits=0;
    const auto inspect=[&](const auto &self,const e::SparkPlan::Ptr &node)->void {
        if(cutoffs.count((node ? &*node : nullptr)))return;
        if(const auto join=e::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(node)) {
            ordered_outer_join=e::CurrentAccess::get().cast<const c::RightOuter>(join->join_type())?1:
                e::CurrentAccess::get().cast<const c::FullOuter>(join->join_type())?2:0;
            any_join=true;ordered_join=true;ordered_left_join=bool(e::CurrentAccess::get().cast<const c::LeftOuter>(join->join_type()));
            ordered_existence_join=e::CurrentAccess::get().cast<const c::LeftSemi>(join->join_type())?1:e::CurrentAccess::get().cast<const c::LeftAnti>(join->join_type())?2:
                e::CurrentAccess::get().cast<const c::ExistenceJoin>(join->join_type())?3:0;
        }
        if(const auto join=e::CurrentAccess::get().cast<const e::joins::ShuffledHashJoinExec>(node)) {
            any_join=true;composite_join|=join->left_keys().size()>1;
        }
        if(e::CurrentAccess::get().cast<const e::joins::BroadcastNestedLoopJoinExec>(node))any_join=true;
        if(const auto join=e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(node)) {
            any_join=true;composite_join|=join->left_keys().size()>1;
        }
        if(e::CurrentAccess::get().cast<const e::GlobalLimitExec>(node))++global_limits;
        else if(e::CurrentAccess::get().cast<const e::LocalLimitExec>(node))++local_limits;
        if(const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(node)) {
            // The global flag is a distribution requirement. Each native
            // computation still executes Order over one actual RDD partition.
            local_sort=true;global_sort|=sort->global();
        }
        for(const auto &child:node->children())self(self,child);
    };
    inspect(inspect,rdd.region());
    // A local Order has a real partition-local capability, distinct from the
    // default serializer's conservative single-domain Order classification.
    const bool root_global_limit=bool(e::CurrentAccess::get().cast<const e::GlobalLimitExec>(rdd.region()));
    const bool root_local_limit=bool(e::CurrentAccess::get().cast<const e::LocalLimitExec>(rdd.region()));
    require(!global_limits || (!root_local_limit && (!local_sort || global_sort || root_global_limit)),
        "selected local Sort/Limit requires its actual GlobalLimit computed cutoff");
    require(partition_input || global_limits || local_limits<=1,"selected local Limit requires an actual preceding Limit cutoff");
    require(!local_limits || global_limits || (!any_join && !global_sort),
        "selected local Limit requires its actual preceding computed cutoff");
    const bool local_pipeline=!window && !global_limits && !any_join && (local_sort || local_limits || ordered_local);
    const auto window_hash=window?window->window_binding()->hash_binding():NativeHashShuffleBinding::Ptr{};

    const auto broadcast=dynamic_cast<const NativeBroadcastJoinPlanningRDD *>(&rdd);
    if(broadcast)broadcast->validate();
    const auto broadcast_roles=broadcast?NativeBroadcastJoin{broadcast->sides().build_index+1,broadcast->sides().stream_index+1}:NativeBroadcastJoin{};
    const auto cartesian=dynamic_cast<const NativeCartesianPlanningRDD *>(&rdd);
    if(cartesian)require(selection.inputs.size()==2 && sources.size()==2,"Cartesian requires both authenticated map inputs");
    const auto semantic_join=e::CurrentAccess::get().cast<const e::joins::BaseJoinExec>(rdd.region());
    const bool native_subquery=broadcast && semantic_join &&
        (e::CurrentAccess::get().cast<const c::NullableMarkJoin>(semantic_join->join_type()) ||
         e::CurrentAccess::get().cast<const c::ExistenceJoin>(semantic_join->join_type()) ||
         e::CurrentAccess::get().cast<const c::LeftSingle>(semantic_join->join_type()) ||
         (e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(rdd.region()) &&
          e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(rdd.region())->is_null_aware_anti_join()));
    const auto aggregate = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(rdd.self());
    const bool partial_groups = aggregate && (aggregate->phase_binding()->phase() == c::AggregateMode::Partial ||
         aggregate->phase_binding()->phase() == c::AggregateMode::PartialMerge) &&
        aggregate->phase_binding()->request().aggregate_expressions.empty();
    auto fragment=partial_groups ? serialize_native_partial_groups_fragment(connection,plan) :
        native_subquery ? serialize_native_partitioned_subquery_fragment(connection,plan,
        broadcast_roles.probe_port,{broadcast_roles.build_port}) : candidate ? serialize_native_general_window_group_limit_fragment(connection,plan) : cartesian ? serialize_native_partitioned_nested_loop_fragment(connection,plan,NativeBroadcastJoin{2,1}) : e::CurrentAccess::get().cast<const e::GenerateExec>(rdd.region()) ? serialize_native_seeded_generator_fragment(connection,plan) : e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(rdd.region()) ? serialize_native_replicate_rows_fragment(connection,plan) : e::CurrentAccess::get().cast<const e::ExpandExec>(rdd.region()) ? serialize_native_expand_fragment(connection,plan) : ordered_join ? serialize_native_ordered_join_fragment(connection,plan,ordered_left_join,ordered_existence_join,ordered_outer_join,lineage==NativeRegionLineage::HashOutput && !ordered_existence_join && ordered_outer_join!=2) : broadcast && (broadcast->is_nested_loop() || broadcast->has_computed_keys()) ? serialize_native_partitioned_nested_loop_fragment(connection,plan,broadcast_roles) : broadcast ? (composite_join ? serialize_native_composite_join_fragment(connection,plan,broadcast_roles,lineage==NativeRegionLineage::HashOutput) :
        serialize_native_broadcast_fragment(connection,plan,broadcast_roles,lineage==NativeRegionLineage::HashOutput)) :
        lineage==NativeRegionLineage::LocalSort ? serialize_native_local_sort_lineage_fragment(connection,plan) :
        lineage==NativeRegionLineage::HashShuffle ? serialize_native_hash_lineage_fragment(connection,plan) :
        lineage==NativeRegionLineage::HashOutput && ordered_local ? serialize_native_local_sort_lineage_fragment(connection,plan) :
        lineage==NativeRegionLineage::HashOutput && !composite_join ? serialize_native_hash_lineage_fragment(connection,plan) :
        window && window->window_binding()->actual()->partition_spec().size()>1 ? serialize_native_composite_window_fragment(connection,plan) :
        local_pipeline && !partition_input ? serialize_native_local_pipeline_fragment(connection,plan) :
        composite_join ? serialize_native_composite_join_fragment(connection,plan,{},lineage==NativeRegionLineage::HashOutput) :
        range && range->get_num_partitions()>1 ? serialize_native_range_input_fragment(connection,plan,
            {range->range()->start(),range->range()->end(),range->range()->step(),uint32_t(range->get_num_partitions())},input_pipeline,local_limits>0,false,local_sort) :
        local && local->get_num_partitions()>1 ? serialize_native_collection_fragment(connection,plan,uint32_t(local->get_num_partitions()),input_pipeline,local_limits>0,false,local_sort) :
        serialize_native_fragment(connection,plan);
    if(cartesian)fragment.partition_pairs=true;
    if(lineage==NativeRegionLineage::FinalAggregate) {
        const auto aggregate = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(rdd.self());
        require(bool(aggregate), "Final lineage lost its actual aggregate owner");
        attach_native_aggregate_lineage(fragment,plan,aggregate->phase_binding()->group_input_ordinals().size() > 1);
    }
    if(window) {
        // Frame capabilities are sealed by the Window binding and by the
        // existing fragment format, including lineage for partitioned RANGE.
        require(fragment.window && !fragment.composition && fragment.partitioning,
            "native Window fragment differs from its qualified complete capability");
        const auto &binding=*window->window_binding();
        const auto groups=binding.actual()->partition_spec();
        if(!groups.empty()) {
            require(fragment.partitioning->scope==NativePartitionScope::HashWindow &&
                fragment.partitioning->keys.size()==groups.size() && sources.size()==1,
                "native Window fragment lost its complete logical partition tuple");
            const auto &layout=*binding.input_layout();
            const c::AttributeSeq scope(layout.business_attributes());
            for(size_t i=0;i<groups.size();++i) {
                const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(groups[i]);
                const auto ordinal=attribute?scope.index_of(attribute->expr_id()):-1;
                require(ordinal>=0,"native Window logical grouping key escaped its actual input");
                const auto slot=layout.business_to_storage().at(size_t(ordinal));
                const auto &key=fragment.partitioning->keys[i];
                require(key.port==sources[0].port && key.field==slot && slot<sources[0].schema.size() &&
                    decode_duckdb_type(sources[0].schema[slot].type).EqualsIncludingCollation(attribute->data_type()),
                    "native Window codec grouping key differs from its actual input occurrence");
            }
            if(window_hash) {
                const auto &contract=window_hash->hash().physical_contract();
                require(contract.key_types.size()==window_hash->input_ordinals().size(),
                    "native Window Hash family lost its actual route types");
                for(size_t i=0;i<window_hash->input_ordinals().size();++i) {
                    const auto slot=layout.business_to_storage().at(window_hash->input_ordinals()[i]);
                    require(slot<sources[0].schema.size() &&
                        decode_duckdb_type(sources[0].schema[slot].type).EqualsIncludingCollation(contract.key_types[i]) &&
                        std::any_of(fragment.partitioning->keys.begin(),fragment.partitioning->keys.end(),
                            [&](const auto &key){return key.port==sources[0].port && key.field==slot;}),
                        "native Window actual route is outside its native grouping/family");
                }
            }
            attach_native_window_lineage(fragment,plan);
        } else require(!window_hash && fragment.partitioning->scope==NativePartitionScope::Single,
            "native Window fragment differs from its qualified complete Single capability");
    }
    // Ordinary local Partial phases precede the actual Hash writer. Their
    // grouping fields do not prove an inherited bucket layout-> Keep the
    // native PartialAggregate capability without claiming retained Hash lineage.
    auto checked=finalize_native_task_fragment(fragment,sources,std::move(output));
    std::vector<NativeRDDTaskPortBinding> ports;
    for(size_t i=0;i<sources.size();++i)ports.push_back({uint32_t(i),sources[i].port});
    if (prepare_direct_output && sources.size() == 1) {
        // Output labels live outside the serialized DuckDB operator tree. Issue
        // two checked signatures from the same bound plan, keeping the public
        // result untouched and proving the direct layout against the native root.
        const auto direct = prepare_native_rdd_output_layout(rdd.self());
        const auto &schema = direct->storage_schema();
        const auto &declared = output_layout->storage_schema();
        if (schema != declared && std::equal(schema.begin(), schema.end(), declared.begin(), declared.end(),
                [](const auto &a, const auto &b) {
                    return a.id == b.id && a.type == b.type && (!a.nullable || b.nullable);
                })) {
            direct->validate_native(rdd, *plan.root, row_domain);
            for (size_t i = 0; i < schema.size(); ++i) fragment.names.at(i) = schema[i].name;
            auto computation = finalize_native_task_fragment(fragment, sources, schema);
            NativeRDDCompilationReuseScope::publish_compilation(selection, schema,
                {std::move(computation), sources.front().port, ports, direct});
        }
    }
    return {std::move(checked),sources.size()==1?sources.front().port:0,std::move(ports),std::move(output_layout)};
}
} // namespace native_rdd_compile_detail

NativeRDDCompiledRegion compile_native_rdd_region(const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema) {
    for (const auto &input : selection.inputs)
        if (input.prepared_layout) (void)prepare_native_rdd_input_layout(input);

    const auto narrow = selection.root ? e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(selection.root) :
        e::PlanningBorrow<const NativeNarrowPlanningRDD>{};
    if(narrow && e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(narrow->region()) && !selection.inputs.empty()) {
        require(selection.inputs.size()==1 && selection.inputs[0].owner==narrow->parent() &&
            selection.inputs[0].boundary==narrow->region()->children()[0] && selection.inputs[0].storage_schema &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary,"Full BNLJ phase changed its complete parent cutoff");
        return compile_native_full_outer_stage_body(*narrow,selection.inputs[0],storage_schema);
    }
    if (narrow && (e::CurrentAccess::get().cast<const e::ExpandExec>(narrow->region()) || (e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(narrow->region()) || e::CurrentAccess::get().cast<const e::GenerateExec>(narrow->region()))) && !selection.inputs.empty()) {
        require(selection.inputs.size() == 1 && selection.inputs[0].owner == narrow->parent() &&
            selection.inputs[0].boundary == narrow->region()->children()[0] && selection.inputs[0].storage_schema &&
            (selection.inputs[0].role == NativeRDDRegionInputRole::Boundary ||
             selection.inputs[0].role == NativeRDDRegionInputRole::SourceComputationOutput),
            "Expand selection requires its exact complete immediate parent cutoff");
        auto body = compile_native_expand_body(*narrow, selection.inputs[0], storage_schema);
        if (narrow->region()->output().empty())
            return compose_expand_output(std::move(body), compile_native_expand_output(*narrow, storage_schema));
        return body;
    }
    // A fixed-source read has no runtime-dependent region recipe. The exact
    // selected cutoff and effective storage layout qualify lexical reuse.
    auto source = selection.root;
    while (const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(source)) {
        if (!is_native_projection(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region())) break;
        source = narrow->parent();
    }
    const auto fixed_source = e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(source);
    if (fixed_source && has_native_fixed_binding_environment(*selection.root->planning_services())) {
        const auto schema = prepare_native_rdd_output_schema(*selection.root, storage_schema);
        NativeRDDCompiledRegion result;
        if (NativeRDDCompilationReuseScope::find_compilation(selection, schema, result)) return result;
        const bool direct = storage_schema && selection.inputs.size() == 1 &&
            selection.inputs.front().owner == source && !selection.inputs.front().storage_schema &&
            selection.inputs.front().role == NativeRDDRegionInputRole::Boundary &&
            !fixed_source->cache_generation() &&
            NativeRDDCompilationReuseScope::wants_direct_output(*selection.root);
        result = compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::None,false,direct);
        NativeRDDCompilationReuseScope::publish_compilation(selection, schema, result);
        return result;
    }
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::None);
}

NativeRDDCompiledRegion compile_native_local_sort_lineage(const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema) {
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::LocalSort);
}

namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compile_native_aggregate_core_impl(const NativeAggregatePlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema,NativeRegionLineage lineage) {
    const auto actual=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(rdd.region());
    const auto &phase=rdd.phase_binding();
    require(actual && phase && phase->is_sort_aggregate(),"native aggregate core requires actual SortAggregate phase proof");
    const auto input_schema=prepare_native_rdd_output_schema(*rdd.parent());
    phase->validate(*actual,rdd.parent()->region()->output(),input_schema);
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native aggregate core compile session unavailable");
    auto &connection=session->connection();
    phase->revalidate(connection,*actual,rdd.parent()->region()->output(),input_schema);
    auto binder=d::Binder::CreateBinder(*connection.context);
    NativeTaskSource source;source.port=1;source.identity="__native_sort_aggregate_input";source.schema=input_schema;
    auto input=compile_native_boundary_input(connection,rdd.parent()->region()->output(),source,*binder,
        NativeInputProjection::columns(phase->input_layout()->business_to_storage()));
    NativeLogicalPlan plan;
    plan.root=compile_native_aggregate_phase(connection,phase->request(),std::move(input),
        {binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex()},
        phase->prepared_distinct_input()?NativeAggregateDistinctInput::PreparedByPlanner:NativeAggregateDistinctInput::NoDistinct);
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    const bool partial_groups = (phase->phase() == c::AggregateMode::Partial ||
        phase->phase() == c::AggregateMode::PartialMerge) &&
        phase->request().aggregate_expressions.empty();
    auto fragment=partial_groups ? serialize_native_partial_groups_fragment(connection,plan) :
        serialize_native_fragment(connection,plan);
    if(lineage==NativeRegionLineage::FinalAggregate) {
        require(final_hash_input(rdd) || inherited_aggregate_hash_input(rdd),
            "native aggregate core lineage requires its actual complete Hash input");
        attach_native_aggregate_lineage(fragment,plan,phase->group_input_ordinals().size()>1);
    }
    auto checked=finalize_native_task_fragment(fragment,{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
} // namespace native_rdd_compile_detail

NativeRDDCompiledRegion compile_native_aggregate_core(const NativeAggregatePlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema) {
    return compile_native_aggregate_core_impl(rdd,storage_schema,NativeRegionLineage::None);
}

NativeRDDCompiledRegion compile_native_keyed_chain_lineage(const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema) {
    if(e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(selection.root))
        return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::HashShuffle);
    const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(selection.root);
    if(!aggregate)
        return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::HashOutput);
    require(aggregate && (final_hash_input(*aggregate) || inherited_aggregate_hash_input(*aggregate)),
        "keyed chain lineage requires an actual Hash reader or inherited aggregate domain");
    if(aggregate->phase_binding()->is_sort_aggregate()) {
        require(selection.inputs.empty(),"SortAggregate core lineage uses only its own certified parent/layout");
        return compile_native_aggregate_core_impl(*aggregate,storage_schema,NativeRegionLineage::FinalAggregate);
    }
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::FinalAggregate);
}

NativeRDDCompiledRegion compile_native_aggregate_output_sort(const NativeAggregatePlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema) {
    const auto actual=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(rdd.region());
    const auto &phase=rdd.phase_binding();
    require(actual && phase && phase->is_sort_aggregate() && !phase->output_ordering().empty(),
        "native aggregate output Sort requires its actual nonempty declared order");
    const auto input_schema=prepare_native_rdd_output_schema(*rdd.parent());
    phase->validate(*actual,rdd.parent()->region()->output(),input_schema);
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native aggregate output Sort compile session unavailable");
    auto &connection=session->connection();
    phase->revalidate(connection,*actual,rdd.parent()->region()->output(),input_schema);
    auto binder=d::Binder::CreateBinder(*connection.context);
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    NativeTaskSource source;source.port=1;source.identity="__native_sort_aggregate_core";source.schema=layout->storage_schema();
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,layout->business_attributes(),source,*binder,
        NativeInputProjection::columns(layout->business_to_storage()));
    auto access=e::CurrentAccess::get();
    const auto sort=c::NodeFactory<e::SortExec>::make(access,phase->output_ordering(),false,rdd.region());
    plan.root=compile_native_sort(connection,*sort,std::move(plan.root));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    // A Hash-backed Final already needs the local Sort lineage capability at
    // its input. Preserve the same ordering-only proof at its output so the
    // enclosing immutable region can carry a coalesced bucket set internally.
    auto fragment=!phase->group_input_ordinals().empty() && (final_hash_input(rdd) || inherited_aggregate_hash_input(rdd))?
        serialize_native_local_sort_lineage_fragment(connection,plan):serialize_native_local_pipeline_fragment(connection,plan);
    auto checked=finalize_native_task_fragment(fragment,{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}

NativeRDDCompiledRegion compile_native_ordered_join_core(const NativeRDDRegionSelection &selection, const StorageSchema &storage_schema, bool hash_lineage) {
    auto access = e::CurrentAccess::get();
    const auto broadcast = access.cast<const NativeBroadcastJoinPlanningRDD>(selection.root);
    const auto hash = access.cast<const NativeJoinPlanningRDD>(selection.root);
    require((broadcast ||
            (hash && access.cast<const e::joins::ShuffledHashJoinExec>(hash->region()))) &&
        !selection.root->region()->output_ordering().empty(),
        "ordered Join core requires its actual prepared Join and ordering");
    return compile_native_rdd_region_impl(selection, storage_schema,
        hash_lineage ? NativeRegionLineage::HashOutput : NativeRegionLineage::None, true);
}

NativeRDDCompiledRegion compile_native_join_output_sort(const NativeBatchPlanningRDD &rdd,
        const StorageSchema &storage_schema, bool hash_lineage) {
    const auto ordering = rdd.region()->output_ordering();
    require(!ordering.empty(), "output Sort requires its actual ordered Join");
    auto access = e::CurrentAccess::get();
    const auto hash = access.cast<const NativeJoinPlanningRDD>(rdd.self());
    if (hash) {
        require(bool(access.cast<const e::joins::ShuffledHashJoinExec>(hash->region())),
            "separate output Sort requires an actual SHJ");
        hash->validate_inputs();
    } else {
        const auto broadcast = access.cast<const NativeBroadcastJoinPlanningRDD>(rdd.self());
        require(bool(broadcast), "separate output Sort requires an actual Broadcast Join");
        broadcast->validate();
    }
    auto session = rdd.planning_services()->open_compile_session();
    require(bool(session), "Join output Sort compile session unavailable");
    auto &connection = session->connection();
    auto binder = d::Binder::CreateBinder(*connection.context);
    auto layout = prepare_native_rdd_output_layout(rdd.self(), storage_schema);
    NativeTaskSource source;
    source.port = 1;
    source.identity = hash ? "__native_ordered_shj_core" : "__native_broadcast_join_core";
    source.schema = layout->storage_schema();
    NativeLogicalPlan plan;
    plan.root = compile_native_boundary_input(connection, layout->business_attributes(), source, *binder,
        NativeInputProjection::columns(layout->business_to_storage()));
    const auto sort = c::NodeFactory<e::SortExec>::make(access, ordering, false, rdd.region());
    plan.root = compile_native_sort(connection, *sort, std::move(plan.root));
    const auto proof = retain_native_row_domains(plan.root, *binder);
    layout->validate_native(rdd, *plan.root, proof);
    plan.types = plan.root->types;
    for (const auto &field : layout->storage_schema()) plan.names.emplace_back(field.name);
    auto fragment = hash_lineage ? serialize_native_local_sort_lineage_fragment(connection, plan) :
        serialize_native_local_pipeline_fragment(connection, plan);
    auto checked = finalize_native_task_fragment(fragment, {source}, layout->storage_schema());
    return {std::move(checked), 1, {{0,1}}, std::move(layout)};
}

} // namespace lemo
