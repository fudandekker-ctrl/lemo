#pragma once
// The original source-free/complete-domain closure checks share one owned fixture.
void closed_evaluation_contract() {
    const p::RegionRef ref{p::SessionId(1),p::RegionId(1)};
    p::NodeDescription demand{p::NodeId(1),{},{{0,p::DatasetId(1),columns(1,true)}},{ref},{}};
    p::SingleRegionSpec spec;
    spec.reason=p::SingleRegionReason::ClosedEvaluation; spec.computation=ref;
    spec.closure_reason="finite demand owner"; spec.semantic_families={"evaluation_demand"};
    p::SingleRegionNode valid_demand(demand,spec);
    check(valid_demand.derive_output_properties({}).at(0).partitioning.kind==p::PartitioningKind::Single,
        "independent evaluation demand region is not Single");
    auto finalize = spec;
    finalize.reason = p::SingleRegionReason::ClosedNativeRegion;
    finalize.closure_reason = "native global aggregate and final projection";
    finalize.semantic_families = {"global_aggregate_finalize"};
    p::SingleRegionNode independent_finalize(demand, finalize);
    check(independent_finalize.derive_output_properties({}).at(0).partitioning.kind == p::PartitioningKind::Single,
        "source-free global aggregate finalization is not Single");
    for (const auto *family : {"grouping_sets_state", "grouping_sets_input", "compressed_aggregate"}) {
        auto unsupported = finalize; unsupported.semantic_families = {family};
        rejects([&]{ p::SingleRegionNode invalid(demand, unsupported); },
            "unproven source-free closed native family accepted");
    }
    auto ordered = spec;
    ordered.reason = p::SingleRegionReason::SourceFree;
    ordered.semantic_families = {"source_free_ordered"};
    p::SingleRegionNode independent_ordered(demand, ordered);
    check(independent_ordered.derive_output_properties({}).at(0).partitioning.kind == p::PartitioningKind::Single,
        "source-free ordered region is not Single");
    auto forged=spec; forged.semantic_families={"arbitrary_query"};
    rejects([&]{p::SingleRegionNode invalid(demand,forged);},"arbitrary closed evaluation fallback accepted");
    forged=spec; forged.closure_reason.clear();
    rejects([&]{p::SingleRegionNode invalid(demand,forged);},"demand closure lost its justification");
    p::InputPort input; input.port=0; input.producer={p::NodeId(2),0}; input.columns=columns(2,true);
    input.bindings={{0,0,input.columns[0].value}};
    demand.inputs={input};
    rejects([&]{ p::SingleRegionNode invalid(demand, ordered); },
        "source-free ordered region accepted an external input");
    rejects([&]{p::SingleRegionNode invalid(demand,spec);},"demand closure accepted a partial external domain");
    p::DraftPhysicalPlan evaluation({p::PlanId(1),0},p::SessionId(1)); source(evaluation,2,true,1);
    demand.inputs.front().domain=p::ConsumptionDomain::Complete;
    evaluation.add_node(std::make_unique<p::SingleRegionNode>(demand,spec)); result(evaluation,{p::NodeId(1),0});
    auto prepared=p::prepare_physical_plan(std::move(evaluation));
    auto partitioned=p::lower_physical_partitions(prepared,splits);
    const auto lowered=p::lower_physical_stages(prepared,partitioned,fragment);
    validate_plan(lowered.execution);
    check(partitioned.output({p::NodeId(1),0}).partitions==std::vector<uint32_t>{0} &&
        lowered.execution.stages.back().tasks.size()==1,"evaluation domain did not lower to one complete task");
}
void run_physical_contract_group(const std::string &group) {
    if (group == "core") {
        native_type_boundaries();
        source_row_group_contract();
        small_file_packing_contract();
        statistics_contract();
        closed_evaluation_contract();
        closed_seed_contract();
        public_result_contract();
    } else if (group == "layout") {
        union_contract();
        single_branch_union_contract();
        heterogeneous_union_contract();
        repeated_branch_contract();
        narrow_contract();
        rdd_partition_capacity_diagnostic();
        mapped_columns_contract();
    } else if (group == "distribution") {
        window_tuple_contract();
        set_tuple_contract();
        aggregate_retained_hash_contract();
        retained_hash_contract();
        join_retained_hash_contract();
        composite_join_properties_contract();
        hash_reuse_preparation_boundary();
        exchange_writer_contract();
        ordered_local_contract();
    } else throw std::invalid_argument("unknown physical contract group");
}
