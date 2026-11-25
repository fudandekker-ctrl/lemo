#pragma once
// Independent native planning/fragment boundary checks. Included after the fixture builders.
void verify_pipeline_boundaries(const TableCatalog &tables) {
    verify_region_node_copy();
    auto join = test::join_query_fixture(tables,"l","r");
    test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
        {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
    verify_default_execution_regions(tables);
    window_nonnull_output_contracts(tables);
    null_safe_boolean_proof_contracts(tables);
    scalar_null_skipping_proof_contracts(tables);
    closed_window_proof_contracts(tables);
    integer_series_nonnull_contracts(tables);
    bigint_add_nonnull_contracts(tables);
    empty_output_nonnull_contracts();
    union_local_contracts(tables);
    grouped_union_proof_contract(tables);
    test::verify_native_source_statistics(tables);
    test::verify_exchange_reuse_contracts(tables);
    verify_logical_physical_handoff(tables);
    verify_join_order_statistics(tables);
    verify_statistics_handoff(tables);
    verify_broadcast_selection(tables);
    verify_shared_read_identities(tables);
    test::verify_fragment_port_contracts();
    verify_fragment_local_ports(tables);
    test::verify_cte_scope_contracts();
    test::verify_evaluation_demand_contracts();
    test::verify_scalar_boundary_contracts();
    verify_native_evaluation_dependencies(tables);
    test::verify_grouping_input_contracts(tables);
    verify_nested_grouping_states(tables);
    verify_closed_input_contracts(tables);
    verify_zero_column_row_domains();
    verify_seed_contracts(tables);
    verify_expression_key_contracts(tables);
    verify_input_read_contracts(join,tables);
    verify_frozen_computation_contracts(tables);
    verify_local_computation_contracts(tables);
    verify_remaining_computation_contracts(tables);
    verify_limit_distribution_contracts(tables);
    verify_range_computation_contracts(tables);
    reject_public_result_tampering(tables);
    reject_state_codec_tampering(aggregate_query(tables.at("l"),true),tables);
    reject_grouping_sets_tampering(aggregate_query(tables.at("l"),true),tables);
    // Internal wide integers retain their native type and fixed-width carrier;
    // the query's explicit public result remains DECIMAL(38,0).
    const auto wide_query=aggregate_query(tables.at("l"),true,true);
    auto wide=build_native_physical_query(wide_query,tables);
    bool native_integer=false;
    for(const auto &entry:wide.plan.plan().nodes())for(const auto &output:entry.second->outputs())
        for(const auto &column:output.columns)if(column.comparison.decoded_type &&
                column.comparison.decoded_type->id()==duckdb::LogicalTypeId::HUGEINT) {
            check(column.role==physical::ValueRole::NativeValue &&
                column.type.id()==duckdb::LogicalTypeId::UUID,
                "SUM(BIGINT) lost its private full-width carrier");
            native_integer=true;
        }
    check(native_integer,"SUM(BIGINT) omitted its native wide intermediate");
    const auto execution=compile_native_query(wide_query,tables,3);
    verify_task_boundary_codecs(execution);
    const auto result=std::find_if(execution.stages.begin(),execution.stages.end(),[&](const auto &stage){return stage.id==execution.result_stage;});
    check(result!=execution.stages.end() && stage_output_schema(*result).back().type==DataType{TypeKind::Decimal,38,0},
        "private wide integer changed the declared public type");
}
