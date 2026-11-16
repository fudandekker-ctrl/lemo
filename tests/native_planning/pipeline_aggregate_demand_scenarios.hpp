#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregate_demand_scenarios(const TableCatalog &tables, const fs::path &root, const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
    // A finite consumer may prefilter pure inputs, but must retain its fallible
    // projection in the demand domain. Exercise the conservative switch too.
    for(bool enabled:{false,true}) {
        auto finite=test::scan_query_fixture("l",tables.at("l"));
        finite.native_blocks[0].filter=comparison_expression("<",test::query_column(finite,1,"v"),integer_expression(10));
        test::query_outputs(finite,{{"narrow",cast_expression(test::query_column(finite,1,"v"),{TypeKind::Decimal,1,0})}});
        finite.native_blocks[0].materialized=true;
        NativeQueryBlock reader;reader.inputs={{0,1,"s",finite.native_blocks[0].output_schema}};
        reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};reader.join_root=1;
        reader.projections={{"narrow",bind_column(1,"s",reader.inputs[0].schema,"narrow")}};
        reader.output_schema=finite.native_blocks[0].output_schema;
        reader.has_slice=true;reader.limit=1;
        finite.native_blocks.push_back(reader);finite.native_root=2;
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::ClosedInputPushdown]=enabled;
        PhysicalBuildOptions physical_options;physical_options.optimizer=options.optimizer;
        auto build=build_native_physical_query(finite,tables,physical_options);
        bool filter=false,closed=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            if(entry.second->kind()==physical::PhysicalNodeKind::PartitionLocal) {
                const auto &node=dynamic_cast<const physical::PartitionLocalNode &>(*entry.second);
                for(const auto &step:node.parameters().steps) filter|=step.kind==physical::LocalStepKind::Filter;
            }
            if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion) closed=true;
        }
        check(closed && filter==enabled,"finite input pushdown: enabled="+std::to_string(enabled)+", filter="+std::to_string(filter)+", closed="+std::to_string(closed));
        scenarios.push_back({enabled?"finite_pure_filter_on":"finite_pure_filter_off",finite,
            "WITH s AS MATERIALIZED (SELECT v::DECIMAL(1,0) narrow FROM "+left+" WHERE v<10) SELECT narrow FROM s LIMIT 1",false,options});
        finite.native_blocks.back().limit=0;
        finite.native_blocks[0].filter=comparison_expression(">",test::query_column(finite,1,"v"),integer_expression(9));
        scenarios.push_back({enabled?"finite_zero_throw_on":"finite_zero_throw_off",finite,
            "WITH s AS MATERIALIZED (SELECT v::DECIMAL(1,0) narrow FROM "+left+" WHERE v>9) SELECT narrow FROM s LIMIT 0",false,options});
    }
    // A throwing filter must stay inside its finite CTE domain even when
    // ordinary output types are encodable.
    {
        auto guarded=test::scan_query_fixture("l",tables.at("l"));
        auto &producer=guarded.native_blocks[0];producer.materialized=true;
        const auto value=test::query_column(guarded,1,"v");
        producer.filter=comparison_expression("<",
            cast_expression(value,{TypeKind::Decimal,1,0}),integer_expression(9));
        test::query_outputs(guarded,{{"v",value}});
        NativeQueryBlock reader;reader.inputs={{0,1,"s",producer.output_schema}};
        reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};reader.join_root=1;
        reader.projections={{"v",bind_column(1,"s",producer.output_schema,"v")}};
        reader.output_schema=producer.output_schema;reader.has_slice=true;reader.limit=1;
        guarded.native_blocks.push_back(reader);guarded.native_root=2;
        auto build=build_native_physical_query(guarded,tables);bool closed=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion) closed=true;
            if(entry.second->kind()!=physical::PhysicalNodeKind::PartitionLocal) continue;
            const auto &node=dynamic_cast<const physical::PartitionLocalNode &>(*entry.second);
            for(const auto &step:node.parameters().steps)
                check(step.kind!=physical::LocalStepKind::Filter,"unsafe finite filter escaped its native guard");
        }
        check(closed,"unsafe finite filter lost its evaluation domain");
    }
    auto global=global_finalize_query(tables,"l");
    auto limited_global=limited_global_finalize_query(tables,"l");
    verify_global_aggregate_finalize(limited_global,tables,true);
    scenarios.push_back({"global_finalize_through_limit",limited_global,
        "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100) a"});
    scenarios.push_back({"global_finalize_limit_allnull",limited_global_finalize_query(tables,"allnull"),
        "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM read_parquet("+
            sql_string(allnull.string())+") LIMIT 100) a"});
    scenarios.push_back({"global_finalize_limit_empty",limited_global_finalize_query(tables,"empty"),
        "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM "+left+" WHERE false LIMIT 100) a"});
    auto skipped_finalizer=limited_global_finalize_query(tables,"l",100,1,1);
    verify_global_aggregate_finalize(skipped_finalizer,tables,true);
    scenarios.push_back({"global_finalize_offset_skips_cast",skipped_finalizer,
        "SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100 OFFSET 1) a"});
    scenarios.push_back({"global_finalize_zero_skips_cast",limited_global_finalize_query(tables,"l",0,0,1),
        "SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 0) a"});
    auto demand_join=aggregate_demand_query(tables,false);
    verify_aggregate_demand_contracts(demand_join,tables,false);
    scenarios.push_back({"aggregate_demand_join",demand_join,
        "SELECT a.k,a.total,b.v FROM (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
            " GROUP BY k) a JOIN "+right+" b ON a.k=b.k"});
    {
        auto fixed=tables;
        fixed.at("l").statistics=TableStatistics{7,0};
        fixed.at("l").statistics->data_bytes_known=false;
        const auto has_demand_region=[&](const NativeQuery &query) {
            const auto build=build_native_physical_query(query,fixed);
            return std::any_of(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
                [](const auto &entry) {
                    if(entry.second->kind()==physical::PhysicalNodeKind::ClosedSubquery)
                        return bool(dynamic_cast<const physical::ClosedSubqueryNode &>(*entry.second).parameters().stream_port);
                    if(entry.second->kind()!=physical::PhysicalNodeKind::SingleRegion) return false;
                    const auto &node=dynamic_cast<const physical::SingleRegionNode &>(*entry.second);
                    return node.parameters().semantic_families==std::vector<std::string>{"aggregate_demand"};
                });
        };
        check(!has_demand_region(demand_join),"a proved BIGINT SUM result conversion retained a closed aggregate region");
        NativePlanningOptions complete;
        complete.state_aggregates=false;
        const auto plan=compile_native_query(demand_join,fixed,3,complete);
        const auto has_partitioned_reduce=std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
            if(stage.tasks.size()!=3) return false;
            const auto partitioning=plan_native_fragment(stage,stage.tasks.front()).partitioning;
            return partitioning.scope==NativePartitionScope::HashAggregate && partitioning.keys.size()==1;
        });
        check(has_partitioned_reduce,"the proved aggregate did not produce a keyed reduce stage");
        check(has_demand_region(aggregate_demand_query(tables,false,"r",1)),
              "a narrowing Decimal cast escaped the aggregate evaluation guard");
    }
    auto demand_shared=aggregate_demand_query(tables,true,"r",38,true);
    verify_aggregate_demand_contracts(demand_shared,tables,true);
    scenarios.push_back({"aggregate_demand_shared",demand_shared,
        "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
            " GROUP BY k) SELECT a.k,a.total,b.total FROM g a JOIN g b ON a.k<b.k ORDER BY a.k,b.k LIMIT 3",true});
    auto complete_shared=aggregate_demand_query(tables,true);
    auto &complete_reader=complete_shared.native_blocks.back();
    complete_reader.inputs.resize(1);
    complete_reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};complete_reader.join_root=1;
    complete_reader.projections.resize(2);complete_reader.output_schema.resize(2);
    verify_grouped_aggregate_finalize(complete_shared,tables);
    {
        auto ordinary=build_native_physical_query(complete_shared,tables);
        size_t shared=0;
        for(const auto &entry:ordinary.plan.plan().nodes()) {
            shared+=entry.second->kind()==physical::PhysicalNodeKind::SharedBoundary;
            if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion)
                check(dynamic_cast<const physical::SingleRegionNode &>(*entry.second).parameters().semantic_families!=
                    std::vector<std::string>{"aggregate_demand"},"complete shared consumer acquired a demand closure");
        }
        check(shared==1,"complete shared producer lost its ordinary boundary");
    }
    scenarios.push_back({"aggregate_complete_shared",complete_shared,
        "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
            " GROUP BY k) SELECT k,total FROM g"});
    auto unreached_aggregate=aggregate_demand_query(tables,true,"r",1);
    unreached_aggregate.native_blocks.back().has_slice=true;
    unreached_aggregate.native_blocks.back().limit=0;
    scenarios.push_back({"aggregate_demand_unreached_cast",unreached_aggregate,
        "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(1,0) total FROM "+left+
            " GROUP BY k) SELECT a.k,a.total,b.total FROM g a JOIN g b ON a.k<b.k LIMIT 0"});
    auto final_cast=global; const DataType narrow{TypeKind::Decimal,1,0};
    final_cast.native_blocks[0].projections[1].expression=cast_expression(
        test::aggregate_reference({TypeKind::Decimal,38,0},2),narrow);
    final_cast.native_blocks[0].output_schema[1].type=narrow;
    auto undemanded_cast=final_cast; undemanded_cast.native_blocks[0].has_slice=true;
    undemanded_cast.native_blocks[0].limit=0;
    scenarios.push_back({"global_finalize_zero_demand",undemanded_cast,
        "SELECT avg(v),sum(v)::DECIMAL(1,0),count(v) FROM "+left+" LIMIT 0"});
    return scenarios;
}
