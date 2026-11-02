#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregate_demand_scenarios(const TableCatalog &tables, const fs::path &root, const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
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
