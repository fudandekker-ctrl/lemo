#pragma once
// Included after the native query builders; each group owns a registered two-Worker fixture.
void verify_pipeline_errors(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db,
    const std::string &left, const std::string &right) {
    // Duplicate scalar rows must fail even when their values are equal. Include
    // runtime-empty/filtered outer inputs to detect newly eager guard errors.
    for (bool enabled : {false,true}) for (bool empty_outer : {false,true}) {
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::ClosedInputPushdown] = enabled;
        auto query = scalar_boundary_query(tables,"r");
        if (empty_outer) query.native_blocks[1].filter = boolean_expression(ExpressionKind::And,{
            query.native_blocks[1].filter,
            comparison_expression("=",scalar_expression("mod",{test::query_column(query,1,"k"),integer_expression(7)}),integer_expression(6))});
        const auto expected_sql = "SELECT k,sum(v::DOUBLE) FROM " + left +
            " WHERE k=(SELECT v FROM " + right + " WHERE k=1)" +
            (empty_outer ? " AND k%7=6" : "") + " GROUP BY k";
        bool oracle_failed = false, product_failed = false;
        try { (void)rows(db,expected_sql); } catch (const std::exception &) { oracle_failed = true; }
        const auto plan = compile_native_query(query,tables,3,options);
        test::RegisteredCoordinator coordinator(root/(std::string("scalar-boundary-error-") +
            (enabled ? "on-" : "off-") + (empty_outer ? "empty" : "full")),{first.endpoint(),second.endpoint()});
        try { (void)coordinator.execute(plan); } catch (const std::exception &error) {
            product_failed = std::string(error.what()).find("More than one row returned by a subquery") != std::string::npos;
        }
        check(product_failed == oracle_failed,"scalar separation changed empty-input/error demand");
    }
    auto join = test::join_query_fixture(tables,"l","r");
    test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
        {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
    NativePlanningOptions broadcast; broadcast.join_strategy = JoinStrategy::BroadcastRight;
    auto global=global_finalize_query(tables,"l");
    auto final_cast=global; const DataType narrow{TypeKind::Decimal,1,0};
    final_cast.native_blocks[0].projections[1].expression=cast_expression(
        test::aggregate_reference({TypeKind::Decimal,38,0},2),narrow);
    final_cast.native_blocks[0].output_schema[1].type=narrow;
    auto non_equi=test::join_query_fixture(tables,"l","r");
    non_equi.native_blocks[0].joins.back().condition=comparison_expression("<>",
        test::query_column(non_equi,1,"k"),test::query_column(non_equi,2,"k"));
    test::query_outputs(non_equi,{{"k",test::query_column(non_equi,1,"k")},
        {"lv",test::query_column(non_equi,1,"v")},{"rv",test::query_column(non_equi,2,"v")}});
    auto fallible_non_equi=non_equi;
    fallible_non_equi.native_blocks[0].joins.back().condition=comparison_expression("<",
        test::query_column(fallible_non_equi,1,"k"),
        cast_expression(cast_expression(test::query_column(fallible_non_equi,2,"v"),{TypeKind::TinyInt}),{TypeKind::BigInt}));
    for (bool mixed:{false,true}) {
        auto checked_final=final_cast;
        checked_final.native_blocks.front().aggregates.back().distinct=mixed;
        bool oracle_failed=false,product_failed=false;
        try { (void)rows(db,"SELECT avg(v),sum(v)::DECIMAL(1,0),count("+std::string(mixed?"DISTINCT ":"")+"v) FROM "+left); }
        catch (const std::exception &error) {
            oracle_failed=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;
        }
        const auto plan=compile_native_query(checked_final,tables,3);
        test::RegisteredCoordinator coordinator(root/(mixed?"mixed-global-finalize-cast-error":"global-finalize-cast-error"),{first.endpoint(),second.endpoint()});
        try { (void)coordinator.execute(plan); }
        catch (const std::exception &error) {
            product_failed=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;
        }
        check(oracle_failed && product_failed,"global finalization lost its checked final CAST error");
    }
    {
        auto consumed=limited_global_finalize_query(tables,"l",100,0,1);
        bool reference_error=false,product_error=false;
        try{(void)rows(db,"SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100) a");}
        catch(const std::exception &error){reference_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
        const auto plan=compile_native_query(consumed,tables,3);
        test::RegisteredCoordinator coordinator(root/"global-limit-cast-error",{first.endpoint(),second.endpoint()});
        try{(void)coordinator.execute(plan);}catch(const std::exception &error){product_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
        check(reference_error && product_error,"positive global Limit suppressed the final cast error");
    }
    {
        auto demanded=aggregate_demand_query(tables,false,"r",1);
        bool reference_error=false,product_error=false;
        try{(void)rows(db,"SELECT a.k,a.total,b.v FROM (SELECT k,sum(v)::DECIMAL(1,0) total FROM "+left+
            " GROUP BY k) a JOIN "+right+" b ON a.k=b.k");}
        catch(const std::exception &error){reference_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
        auto plan=compile_native_query(demanded,tables,3);
        test::RegisteredCoordinator coordinator(root/"aggregate-demand-error",{first.endpoint(),second.endpoint()});
        try{(void)coordinator.execute(plan);}catch(const std::exception &error){product_error=std::string(error.what()).find("DECIMAL(1,0)")!=std::string::npos;}
        check(reference_error && product_error,"consumed aggregate cast error was suppressed");
    }
    {
        bool oracle_error=false,product_error=false;
        try{(void)rows(db,"SELECT l.k,l.v,r.v FROM "+left+" l JOIN "+right+" r ON l.k<CAST(r.v AS TINYINT)");}
        catch(const std::exception &error){oracle_error=std::string(error.what()).find("out of range")!=std::string::npos;}
        auto plan=compile_native_query(fallible_non_equi,tables,3);
        test::RegisteredCoordinator coordinator(root/"non-equi-cast-error",{first.endpoint(),second.endpoint()});
        try{(void)coordinator.execute(plan);}catch(const std::exception &error){product_error=std::string(error.what()).find("out of range")!=std::string::npos;}
        check(oracle_error && product_error,"partitioned non-equi Join lost its cast error");
    }
    {
        auto proof_options = broadcast;
        auto plan=expand_native_execution_regions_for_validation(compile_native_query(join,tables,3,proof_options));
        bool forged=false;
        for(auto &stage:plan.stages) {
            auto &fragment=*stage.native_fragment;
            if(fragment.partitioning.scope!=NativePartitionScope::BroadcastJoin)continue;
            fragment.format_version=20;fragment.join_keys=false;fragment.partitioning.keys.clear();
            fragment.partitioning.scope=NativePartitionScope::PartitionedNestedLoopJoin;forged=true;
        }
        check(forged,"worker non-equi proof fixture lost equi Join");
        validate_plan(plan); // Envelope/read proof is valid; the Worker must inspect the payload.
        bool rejected=false;
        test::RegisteredCoordinator coordinator(root/"non-equi-worker-proof",{first.endpoint(),second.endpoint()});
        try{(void)coordinator.execute(plan);}catch(const std::exception &error){
            rejected=std::string(error.what()).find("non-equi Join has equality")!=std::string::npos;
        }
        check(rejected,"Worker accepted an equi payload under non-equi roles");
    }
}
