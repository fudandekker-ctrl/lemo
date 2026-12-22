#include "lemo/spark_task/unary.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/spark_task/generate.hpp"
#include "lemo/spark_task/full_outer_join.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "native_rdd_compile_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/spark_task/expand.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/rdd/dependency.hpp"
#include <algorithm>
#include <unordered_set>
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include <limits>
#include <numeric>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
NativeRDDCompiledRegion compile_native_full_outer_stage_body(const NativeNarrowPlanningRDD &rdd,const NativeRDDRegionInput &input,
        const std::optional<Schema> &output_storage) {
    const auto actual=e::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(rdd.region());
    require(actual && rdd.parent(),"Full BNLJ phase body lost its actual owner");
    rdd.validate();
    require(input.owner == rdd.parent() && input.boundary == rdd.region()->children()[0],
        "Full BNLJ input layout lost its actual immediate parent");
    const auto input_layout=prepare_native_rdd_input_layout(input);
    const auto &input_storage=input_layout->storage_schema();
    NativeTaskSource source{1,"__native_full_bnlj_complete_input",input_storage};
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"Full BNLJ phase compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeTaskRegionOptions options;options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
    NativeTaskInputBinding binding{actual->child(),[&](d::Connection &,const NativeTaskIndexAllocator &){
        return compile_native_boundary_input(connection,actual->child()->output(),source,*binder,
            NativeInputProjection::columns(input_layout->business_to_storage()));
    }};
    NativeLogicalPlan plan;plan.root=compile_native_task_region(connection,rdd.region(),{binding},options);
    auto layout=prepare_native_rdd_output_layout(rdd.self(),output_storage);const auto proof=retain_native_row_domains(plan.root,*binder);
    layout->validate_native(rdd,*plan.root,proof);plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_full_outer_stage_fragment(connection,plan,uint32_t(actual->phase())),{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}

NativeRDDCompiledRegion compile_native_expand_body(const NativeNarrowPlanningRDD &rdd,
        const NativeRDDRegionInput &input, const std::optional<Schema> &output_storage) {
    auto access = e::CurrentAccess::get();
    const auto actual = access.cast<const e::ExpandExec>(rdd.region());
    const bool merge_id = is_merge_target_id_project(rdd.region());
    const auto merge = access.cast<const e::datasources::v2::MergeRowsExec>(rdd.region());
    const auto replicate = access.cast<const e::ReplicateRowsExec>(rdd.region());
    const auto generate = access.cast<const e::GenerateExec>(rdd.region());
    require((actual || replicate || generate || merge || merge_id) && rdd.parent(), "Expand body requires its actual unary RDD owner");
    rdd.validate();
    require(input.owner == rdd.parent() && input.boundary == rdd.region()->children()[0],
        "Expand input layout lost its actual immediate parent");
    const auto input_layout = prepare_native_rdd_input_layout(input);
    const auto &input_storage = input_layout->storage_schema();
    NativeTaskSource source; source.port = 1; source.identity = merge_id ? "__native_merge_target_input" : merge ? "__native_merge_rows_input" : "__native_expand_seed_output";
    source.schema = input_storage;
    auto session = rdd.planning_services()->open_compile_session();
    require(bool(session), "Expand body compile session unavailable");
    auto &connection = session->connection(); auto binder = d::Binder::CreateBinder(*connection.context);
    const auto native_input = [&] {
        return compile_native_boundary_input(connection, rdd.region()->children()[0]->output(), source, *binder,
            NativeInputProjection::columns(input_layout->business_to_storage()));
    };
    NativeLogicalPlan plan; NativeRDDOutputLayout::Ptr layout; Schema output;
    if (actual && actual->output().empty()) {
        // Only the ordinary zero-business consumer may certify its public layout.
        output = prepare_native_rdd_output_schema(rdd, output_storage);
        const auto unnest = binder->GenerateTableIndex(), projection = binder->GenerateTableIndex();
        plan.root = compile_native_expand_row_witness(connection, *actual, native_input(), unnest,
            projection, binder->GenerateTableIndex());
    } else {
        NativeTaskRegionOptions options;options.binder=binder.get(); options.allocate_index = [&] { return binder->GenerateTableIndex(); };
        NativeTaskInputBinding binding{rdd.region()->children()[0], [&](d::Connection &, const NativeTaskIndexAllocator &) { return native_input(); }};
        plan.root = compile_native_task_region(connection, rdd.region(), {binding}, options);
        layout = prepare_native_rdd_output_layout(rdd.self(), output_storage);
        const auto proof = retain_native_row_domains(plan.root, *binder);
        layout->validate_native(rdd, *plan.root, proof); output = layout->storage_schema();
    }
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    for (const auto &field : output) plan.names.emplace_back(field.name);
    auto checked = finalize_native_task_fragment(merge_id ? serialize_native_merge_target_id_fragment(connection, plan) :
        merge ? serialize_native_merge_rows_fragment(connection, plan) : generate ? serialize_native_seeded_generator_fragment(connection, plan) : replicate ? serialize_native_replicate_rows_fragment(connection, plan) : serialize_native_expand_fragment(connection, plan), {source}, output);
    return {std::move(checked), 1, {{0, 1}}, std::move(layout)};
}

NativeRDDCompiledRegion compile_native_sample_body(const NativeNarrowPlanningRDD &rdd,
        const NativeRDDRegionInput &input, const std::optional<Schema> &storage_schema) {
    const auto sample = e::CurrentAccess::get().cast<const e::SampleExec>(rdd.region());
    require(sample && rdd.parent() && rdd.get_num_partitions() >= 0, "Sample body lost its actual parent");
    sample->validate_native_parameters(uint32_t(rdd.get_num_partitions()));
    auto layout = prepare_native_rdd_output_layout(rdd.self(), storage_schema);
    NativeTaskSource source; source.port = 1; source.identity = "__native_sample_parent";
    require(input.owner == rdd.parent() && input.boundary == rdd.region()->children()[0],
        "Sample input layout lost its actual immediate parent");
    const auto input_layout = prepare_native_rdd_input_layout(input);
    source.schema = input_layout->storage_schema();
    require(source.schema == prepare_native_rdd_output_schema(*rdd.parent()) && source.schema == layout->storage_schema(),
        "Sample changed the complete parent layout");
    auto session = rdd.planning_services()->open_compile_session(); require(bool(session), "Sample compile session unavailable");
    auto &connection = session->connection(); auto binder = d::Binder::CreateBinder(*connection.context);
    input_layout->validate_owner(*rdd.parent());
    NativeLogicalPlan plan;
    plan.root = compile_native_boundary_input(connection, rdd.parent()->region()->output(), source, *binder,
        NativeInputProjection::columns(input_layout->business_to_storage()));
    const auto proof = retain_native_row_domains(plan.root, *binder); layout->validate_native(rdd, *plan.root, proof);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    for (const auto &field : layout->storage_schema()) plan.names.emplace_back(field.name);
    auto body = native_task_fragment(serialize_native_fragment(connection, plan), {source}, layout->storage_schema());
    auto checked = make_task_computation_base(make_native_sample(body,
        {sample->upper_bound(), sample->seed(), uint32_t(rdd.get_num_partitions())}));
    return {std::move(checked), 1, {{0,1}}, std::move(layout)};
}

NativeRDDCompiledRegion compile_native_expand_output(const NativeNarrowPlanningRDD &rdd,
        const std::optional<Schema> &output_storage) {
    const auto actual = e::CurrentAccess::get().cast<const e::ExpandExec>(rdd.region());
    const auto generate = e::CurrentAccess::get().cast<const e::GenerateExec>(rdd.region());
    require((actual || generate) && rdd.region()->output().empty(), "Expand/Generate row-domain output requires its actual zero-business owner");
    auto layout = prepare_native_rdd_output_layout(rdd.self(), output_storage);
    NativeTaskSource source; source.port = 1; source.identity = "__native_expand_private_marker";
    source.schema = prepare_native_rdd_output_schema(rdd);
    auto session = rdd.planning_services()->open_compile_session();
    require(bool(session), "Expand row-domain compile session unavailable");
    auto &connection = session->connection(); auto binder = d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root = compile_native_boundary_input(connection, rdd.region()->output(), source, *binder, NativeInputProjection::columns({}));
    const auto proof = retain_native_row_domains(plan.root, *binder); layout->validate_native(rdd, *plan.root, proof);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    for (const auto &field : layout->storage_schema()) plan.names.emplace_back(field.name);
    auto checked = finalize_native_task_fragment(serialize_native_fragment(connection, plan), {source}, layout->storage_schema());
    return {std::move(checked), 1, {{0, 1}}, std::move(layout)};
}

namespace native_rdd_compile_detail {
bool has_local_expand(const NativeBatchPlanningRDD &root) {
    auto current = root.self();
    while (const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
        if (is_merge_target_id_project(narrow->region()) || e::CurrentAccess::get().cast<const e::ExpandExec>(narrow->region()) ||
            e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(narrow->region()) ||
            (e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(narrow->region()) || e::CurrentAccess::get().cast<const e::GenerateExec>(narrow->region()))) return true;
        if (!::lemo::is_native_projection(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::BaseLimitExec>(narrow->region())) return false;
        current = narrow->parent();
    }
    return false;
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compose_expand_output(NativeRDDCompiledRegion producer, NativeRDDCompiledRegion consumer) {
    NativeTaskRegion region; std::vector<std::shared_ptr<const TaskComputationBase>> children;
    uint32_t input_node = 1; const auto &fragment = producer.computation->fragment();
    if (const auto existing = producer.computation->region()) {
        region = *existing;
        require(region.outputs.size() == 1 && region.outputs[0].port == 0, "Expand requires one complete producer output");
        input_node = region.outputs[0].node; children = producer.computation->children();
    } else {
        NativeExecutionRegionNode node; node.identity = 1; node.fragment = fragment;
        for (const auto &source : fragment.sources) node.inputs.push_back({source.port, 0, source.port, {}});
        if (fragment.range_input || fragment.collection_partitions) {
            require(fragment.sources.empty(), "Expand source recipe cannot acquire external inputs");
            region.version = 4; node.partition_id = 0; node.computation_identity = 1;
        }
        region.nodes.push_back(std::move(node)); children.push_back(producer.computation);
    }
    const auto &output = consumer.computation->fragment();
    require(!consumer.computation->region() && output.sources.size() == 1 && output.sources[0].schema == fragment.output_schema,
        "Expand consumer must read its exact complete producer schema");
    const auto identity = uint32_t(region.nodes.size() + 1);
    region.nodes.push_back({identity, output, {{output.sources[0].port, input_node, 0, {}}}});
    if (is_native_sample(output) && decode_native_sample(output).sample.partitions) {
        region.version = 4; region.nodes.back().partition_id = 0;
        region.nodes.back().computation_identity = identity;
    }
    region.outputs = {{0, identity}}; children.push_back(consumer.computation);
    auto checked = make_native_region_base(std::move(region), fragment.sources, std::move(children));
    return {std::move(checked), producer.source_port, std::move(producer.ports), std::move(consumer.output_layout)};
}
} // namespace native_rdd_compile_detail

e::PlanningBorrow<const NativeRangePlanningRDD> native_range_value_input(const NativeBatchPlanningRDD &rdd) {
    auto access = e::CurrentAccess::get();
    const auto range = access.cast<const NativeRangePlanningRDD>(find_native_partition_input(rdd));
    if (!range || range->get_num_partitions() <= 1 || range == rdd.self()) return {};
    auto current = rdd.self();
    while (current != range) {
        const auto narrow = access.cast<const NativeNarrowPlanningRDD>(current);
        if (!narrow || (!::lemo::is_native_projection(narrow->region()) &&
                !access.cast<const e::FilterExec>(narrow->region()))) return {};
        current = narrow->parent();
    }
    for (const auto &output : rdd.region()->output()) {
        if (native_value_codec_type(output->data_type())) return range;
    }
    return {};
}

NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchPlanningRDD &rdd, const std::optional<Schema> &storage_schema) {
    const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(rdd.self());
    if (const auto range = native_range_value_input(rdd)) {
        auto cutoff = rdd.region();
        auto owner = rdd.self();
        while (owner != range) {
            cutoff = cutoff->children()[0];
            owner = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(owner)->parent();
        }
        auto producer = compile_native_rdd_region(*range);
        NativeRDDRegionSelection selection{rdd.self(), {{cutoff, range, producer.output_layout->storage_schema()}}};
        return compose_expand_output(std::move(producer), compile_native_rdd_region(selection, storage_schema));
    }
    if (const auto sampled = native_sample_input(rdd)) {
        auto producer = compile_native_rdd_region(*narrow->parent());
        if (sampled == rdd.self()) {
            // Finish reading the producer layout before transferring ownership.
            // Function arguments may construct the moved producer first.
            auto body = compile_native_sample_body(*narrow, NativeRDDRegionInput{narrow->region()->children()[0], narrow->parent(),
                producer.output_layout->storage_schema(), NativeRDDRegionInputRole::Boundary, producer.output_layout}, storage_schema);
            return compose_expand_output(std::move(producer), std::move(body));
        }
        NativeRDDRegionSelection selected{rdd.self(), {{rdd.region()->children()[0], narrow->parent(),
            producer.output_layout->storage_schema()}}};
        // Never recurse through the sampler when compiling its consumer.
        if (native_ordered_local_input_mapping(*narrow))
            selected.inputs[0].role = NativeRDDRegionInputRole::OrderedLocalInput;
        return compose_expand_output(std::move(producer), compile_native_rdd_region(selected, storage_schema));
    }
    if(const auto full=native_full_outer_input(rdd)) {
        if(full==rdd.self()) {
            auto producer=compile_native_rdd_region(*narrow->parent());
            auto body=compile_native_full_outer_stage_body(*narrow, NativeRDDRegionInput{narrow->region()->children()[0], narrow->parent(),
                producer.output_layout->storage_schema(), NativeRDDRegionInputRole::Boundary, producer.output_layout}, storage_schema);
            return compose_expand_output(std::move(producer),std::move(body));
        }
        auto producer=compile_native_rdd_region(*narrow->parent());
        NativeRDDRegionSelection selected{rdd.self(),{{rdd.region()->children()[0],narrow->parent(),producer.output_layout->storage_schema()}}};
        return compose_expand_output(std::move(producer),compile_native_rdd_region(selected,storage_schema));
    }
    if (narrow && is_merge_target_id_project(rdd.region()))
        throw std::logic_error("MERGE target ID requires partition-bound execution-region lowering");
    if (narrow && has_local_expand(rdd)) {
        if (!rdd.get_num_partitions())
            return compile_native_rdd_region(NativeRDDRegionSelection{rdd.self(), {}}, storage_schema);
        auto producer = compile_native_rdd_region(*narrow->parent());
        if (e::CurrentAccess::get().cast<const e::ExpandExec>(rdd.region()) ||
            e::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(rdd.region()) || (e::CurrentAccess::get().cast<const e::ReplicateRowsExec>(rdd.region()) || e::CurrentAccess::get().cast<const e::GenerateExec>(rdd.region()))) {
            auto body = compile_native_expand_body(*narrow, NativeRDDRegionInput{narrow->region()->children()[0], narrow->parent(),
                producer.output_layout->storage_schema(), NativeRDDRegionInputRole::Boundary, producer.output_layout}, storage_schema);
            auto result = compose_expand_output(std::move(producer), std::move(body));
            if (rdd.region()->output().empty())
                result = compose_expand_output(std::move(result), compile_native_expand_output(*narrow, storage_schema));
            return result;
        }
        NativeRDDRegionSelection selection{rdd.self(), {{rdd.region()->children()[0], narrow->parent(),
            producer.output_layout->storage_schema()}}};
        if (native_ordered_local_input_mapping(*narrow))
            selection.inputs[0].role = NativeRDDRegionInputRole::OrderedLocalInput;
        return compose_expand_output(std::move(producer), compile_native_rdd_region(selection, storage_schema));
    }
    const auto aggregate = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(rdd.self());
    bool sampled_partial = false;
    if (aggregate && aggregate->phase_binding()->phase() == c::AggregateMode::Partial && native_sample_input(*aggregate->parent())) {
        const auto request = aggregate->phase_binding()->request();
        const auto &calls = request.aggregate_expressions;
        // One DISTINCT argument needs LocalKeys(v), or LocalKeys(g,v)
        // with one business grouping key. Preserve that complete tuple; the
        // later GlobalKeys/COUNT certificates still own DISTINCT qualification.
        const bool sampled_keys = !aggregate->phase_binding()->is_sort_aggregate() && calls.empty() &&
            aggregate->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys &&
            aggregate->phase_binding()->states().empty() && !request.grouping_expressions.empty() &&
            request.grouping_expressions.size() <= 2;
        sampled_partial = sampled_keys || ((!aggregate->phase_binding()->is_sort_aggregate() || request.grouping_expressions.size() == 1) &&
            !calls.empty() && std::all_of(calls.begin(), calls.end(), [](const auto &call) {
                return call && call->mode() == c::AggregateMode::Partial && !call->is_distinct();
            }));
    }
    if (aggregate && aggregate->phase_binding()->phase() == c::AggregateMode::Partial &&
            (has_local_expand(*aggregate->parent()) || sampled_partial)) {
        auto producer = compile_native_rdd_region(*aggregate->parent());
        if (aggregate->phase_binding()->is_sort_aggregate()) {
            // Keep the existing native state core and public output order as
            // separate local fragments. Neither may recurse through the computed producer.
            auto result = compose_expand_output(std::move(producer),
                compile_native_aggregate_core(*aggregate, storage_schema));
            if (!aggregate->phase_binding()->output_ordering().empty())
                result = compose_expand_output(std::move(result),
                    compile_native_aggregate_output_sort(*aggregate, storage_schema));
            return result;
        }
        // Partial sees the complete computed output. Its compiler must never
        // recurse into or re-evaluate the producer.
        NativeRDDRegionSelection selected{rdd.self(), {{rdd.region()->children()[0], aggregate->parent(),
            producer.output_layout->storage_schema()}}};
        return compose_expand_output(std::move(producer), compile_native_rdd_region(selected, storage_schema));
    }
    if (auto compiled = try_compile_coalesced_region(rdd, storage_schema))
        return std::move(*compiled);
    if(const auto union_rdd=find_native_union_input(rdd))
        require(&rdd==union_rdd,"native Union consumer compilation requires its actual Union computed cutoff");
    if(const auto window_rdd=find_native_window_input(rdd))
        require(&rdd==window_rdd,"native Window consumer compilation requires its actual Window computed cutoff");
    NativeRDDRegionSelection selection;selection.root=local_owner(rdd);
    const auto inputs=rdd.task_inputs();
    Correspondence allowed;collect_correspondence(selection.root,rdd.region(),allowed,false);
    for(size_t i=0;i<inputs.size();++i) {
        const auto &input=inputs[i];const bool computed=bool(computed_join_input_owner(allowed,input.boundary,input.owner));
        selection.inputs.push_back({input.boundary,input.owner,
            (computed || dynamic_cast<const NativeWindowPlanningRDD *>(&rdd))?
                std::optional<Schema>(prepare_native_rdd_output_schema(*input.owner)):std::optional<Schema>{},
            (computed || dynamic_cast<const NativeCollectTailPlanningRDD *>(&rdd) || dynamic_cast<const NativeCollectLimitPlanningRDD *>(&rdd) || dynamic_cast<const NativeTakeOrderedPlanningRDD *>(&rdd)) &&
                e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)?
                NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
    }
    return compile_native_rdd_region(selection,storage_schema);
}

static std::optional<std::vector<std::optional<uint32_t>>> compute_ordered_mapping(const NativeNarrowPlanningRDD &rdd) {
    const auto project=::lemo::native_project_view(rdd.region());
    const auto filter=e::CurrentAccess::get().cast<const e::FilterExec>(rdd.region());
    if((!project && !filter) || rdd.region()->output_ordering().empty())return {};
    require(rdd.parent() && rdd.region()->children().size()==1 &&
        rdd.region()->children()[0]->fast_equals(*rdd.parent()->region()) &&
        same_attributes(rdd.region()->children()[0]->output(),rdd.parent()->region()->output()),
        "ordered local metadata has no actual immediate parent");
    const auto input=rdd.parent()->region()->output(),output=rdd.region()->output();
    const auto ordering=rdd.parent()->region()->output_ordering();
    if(ordering.empty() || output.empty())return {};
    const bool refines_filter=filter && !same_attributes(input,output);
    if (refines_filter) {
        const auto cutoff=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(rdd.parent());
        if (!cutoff || !cutoff->phase_binding() || cutoff->phase_binding()->scope()!=NativeTakeOrderedScope::Final)
            return {};
        qualify_take_ordered_final_output(*cutoff);
        qualify_native_filter_nullability(*filter,*cutoff);
    }
    const c::AttributeSeq input_index(input);
    std::vector<std::optional<uint32_t>> mapping(output.size());
    for(size_t i=0;i<output.size();++i) {
        c::Expression::Ptr expression=filter?c::Expression::Ptr(output[i]):c::Expression::Ptr(project->project_list().at(i));
        while(const auto alias=e::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
        if(!reference)continue;
        const int32_t index=input_index.index_of(reference->expr_id());
        require(index>=0 && size_t(index)<input.size(),"ordered local direct reference has no actual input occurrence");
        const auto &actual=input[size_t(index)];
        const bool tightened=refines_filter && actual->nullable() && !output[i]->nullable();
        if ((refines_filter && size_t(index)!=i) ||
            (filter && output[i]->nullable()!=actual->nullable() && !tightened)) return {};
        const c::AttributePtr bound=tightened?reference->with_nullability(true):c::AttributePtr(reference);
        require(same_key_reference(*bound,*actual),"ordered local direct reference differs from its actual input occurrence");
        const auto normalized=output[i]->with_name(actual->name())->with_expr_id(actual->expr_id())->with_qualifier(actual->qualifier());
        if (!(tightened?normalized->with_nullability(true):normalized)->fast_equals(*actual)) return {};
        mapping[i]=uint32_t(index);
    }
    for(const auto &order:ordering) {
        const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
        const int32_t index=key?input_index.index_of(key->expr_id()):-1;
        if(index<0 || !same_key_reference(*key,*input[size_t(index)]) ||
            std::none_of(mapping.begin(),mapping.end(),[&](const auto &slot){return slot && *slot==uint32_t(index);}))return {};
    }
    return mapping;
}

std::optional<std::vector<std::optional<uint32_t>>> native_ordered_local_input_mapping(const NativeNarrowPlanningRDD &rdd) {
    if (!rdd.projection_filter_input()) return {};
    auto &cached = rdd.mapping_.get<0>();
    if (!cached) cached.emplace(compute_ordered_mapping(rdd));
    return *cached;
}

e::PlanningBorrow<const NativeNarrowPlanningRDD> native_sample_input(const NativeBatchPlanningRDD &root) {
    auto access = e::CurrentAccess::get();
    auto current = root.self();
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(current)) {
        if (access.cast<const e::SampleExec>(narrow->region())) return narrow;
        const auto sort = access.cast<const e::SortExec>(narrow->region());
        if (!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region()) &&
            !(sort && narrow->sort_binding() && !sort->global() && sort->test_spill_frequency() <= 0) &&
            !(access.cast<const e::LocalLimitExec>(narrow->region()) && narrow->limit_binding())) return {};
        current = narrow->parent();
    }
    return {};
}

bool native_expand_in_local_lineage(const NativeBatchPlanningRDD &root) { return has_local_expand(root); }

e::PlanningBorrow<const NativeNarrowPlanningRDD> native_expand_input(const NativeBatchPlanningRDD &root) {
    auto access = e::CurrentAccess::get();
    auto current = root.self();
    std::vector<e::PlanningBorrow<const NativeNarrowPlanningRDD>> prefix;
    e::PlanningBorrow<const NativeNarrowPlanningRDD> expand;
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(current)) {
        if (is_merge_target_id_project(narrow->region()) || access.cast<const e::ExpandExec>(narrow->region()) ||
            access.cast<const e::datasources::v2::MergeRowsExec>(narrow->region()) || (access.cast<const e::ReplicateRowsExec>(narrow->region()) || access.cast<const e::GenerateExec>(narrow->region()))) { expand = narrow; break; }
        if (!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region())) return {};
        prefix.push_back(narrow);
        current = narrow->parent();
    }
    if (!expand) return {};
    const auto parts = expand->partitions();
    require(parts->size() == size_t(expand->get_num_partitions()), "Expand actual partition domain differs");
    for (const auto &narrow : prefix) {
        const auto node = narrow->region();
        const auto parent = narrow->parent();
        require((::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node)) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "Expand prefix requires actual Project/Filter consumers");
        for (const auto &expression : node->expressions())
            require(expression && expression->deterministic(), "Expand requires deterministic Project/Filter consumers");
        require(narrow->context() == expand->context() && narrow->services() == expand->services() &&
            parent->context() == expand->context() && parent->services() == expand->services() &&
            node->children().size() == 1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "Expand consumer lost its actual same-query physical input");
        if (const auto filter = e::CurrentAccess::get().cast<const e::FilterExec>(node))
            qualify_native_filter_nullability(*filter, *parent);
        const auto deps = narrow->dependencies();
        const auto dependency = deps->size() == 1 ?
            std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()) : nullptr;
        require(dependency && dependency->rdd() == parent->native_core() &&
            *narrow->partitions() == *parts && *parent->partitions() == *parts,
            "Expand consumer changed its actual one-to-one partition domain");
        for (size_t i = 0; i < parts->size(); ++i)
            require(dependency->get_parents(int32_t(i)) == std::vector<int32_t>{int32_t(i)},
                "Expand consumer changed its actual partition index");
    }
    return expand;
}

e::PlanningBorrow<const NativeNarrowPlanningRDD> native_full_outer_input(const NativeBatchPlanningRDD &root) {
    auto access = e::CurrentAccess::get();
    auto current = root.self();
    std::vector<e::PlanningBorrow<const NativeNarrowPlanningRDD>> prefix;
    e::PlanningBorrow<const NativeNarrowPlanningRDD> expand;
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(current)) {
        if (access.cast<const e::joins::FullOuterStageExec>(narrow->region())) { expand = narrow; break; }
        if (!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region())) return {};
        prefix.push_back(narrow);
        current = narrow->parent();
    }
    if (!expand) return {};
    const auto parts = expand->partitions();
    require(parts->size() == size_t(expand->get_num_partitions()), "Full BNLJ actual partition domain differs");
    for (const auto &narrow : prefix) {
        const auto node = narrow->region();
        const auto parent = narrow->parent();
        require((::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node)) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "Full BNLJ prefix requires actual Project/Filter consumers");
        for (const auto &expression : node->expressions())
            require(expression && expression->deterministic(), "Full BNLJ requires deterministic Project/Filter consumers");
        require(narrow->context() == expand->context() && narrow->services() == expand->services() &&
            parent->context() == expand->context() && parent->services() == expand->services() &&
            node->children().size() == 1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "Full BNLJ consumer lost its actual same-query physical input");
        if (const auto filter = e::CurrentAccess::get().cast<const e::FilterExec>(node))
            qualify_native_filter_nullability(*filter, *parent);
        const auto deps = narrow->dependencies();
        const auto dependency = deps->size() == 1 ?
            std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()) : nullptr;
        require(dependency && dependency->rdd() == parent->native_core() &&
            *narrow->partitions() == *parts && *parent->partitions() == *parts,
            "Full BNLJ consumer changed its actual one-to-one partition domain");
        for (size_t i = 0; i < parts->size(); ++i)
            require(dependency->get_parents(int32_t(i)) == std::vector<int32_t>{int32_t(i)},
                "Full BNLJ consumer changed its actual partition index");
    }
    return expand;
}

} // namespace lemo
