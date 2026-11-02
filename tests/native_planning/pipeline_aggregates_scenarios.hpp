#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregates_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db,
    const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
    const auto empty = tables.at("empty");
    // One finest group spans both source files. Exporting its state must
    // not emit one independently finalized row per source partition.
    auto rollup_boundary=aggregate_query(tables.at("l"),true);
    rollup_boundary.native_blocks[0].grouping_sets={{0},{},{0}};
    {
        auto built=build_native_physical_query(rollup_boundary,tables);
        bool state=false;
        for(const auto &entry:built.plan.plan().nodes()) {
            check(entry.second->kind()!=physical::PhysicalNodeKind::PartialAggregate,
                "logical GroupingSets export was mistaken for distributed Partial");
            for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
                state |= column.role==physical::ValueRole::AggregateState;
        }
        check(state,"multi-file grouping fixture did not exercise native state export");
    }
    scenarios.push_back({"state_export_complete_groups_across_files",rollup_boundary,
        "SELECT k,sum(v::DOUBLE) FROM "+left+" GROUP BY GROUPING SETS ((k),(),(k))"});
    const auto partial_fact=root/"partial fact.parquet",partial_dim=root/"partial dim.parquet";
    const auto partial_fact_b=root/"partial fact b.parquet",partial_empty=root/"partial empty.parquet";
    const std::string partial_rows="SELECT CASE WHEN i%997=0 THEN NULL ELSE (i%1000)::BIGINT END k, "
        "CASE WHEN i%13=0 THEN NULL ELSE ((i*17)%100)::DOUBLE END v FROM range(100000) t(i)";
    db.query("COPY ("+partial_rows+" WHERE i<50000) TO "+sql_string(partial_fact.string())+" (FORMAT PARQUET)");
    db.query("COPY ("+partial_rows+" WHERE i>=50000) TO "+sql_string(partial_fact_b.string())+" (FORMAT PARQUET)");
    db.query("COPY ("+partial_rows+" WHERE false) TO "+sql_string(partial_empty.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT (i%1000)::BIGINT k, ((i%1000)%7)::BIGINT a, ((i%1000)%11)::BIGINT b, ((i%1000)%13)::BIGINT c, ((i%1000)%17)::BIGINT d FROM range(2000) t(i)) TO "+
        sql_string(partial_dim.string())+" (FORMAT PARQUET)");
    Schema partial_fact_schema{{1,"k",{TypeKind::BigInt},true},{2,"v",{TypeKind::Double},true}};
    Schema partial_dim_schema{{1,"k",{TypeKind::BigInt},true},{2,"a",{TypeKind::BigInt},true},
        {3,"b",{TypeKind::BigInt},true},{4,"c",{TypeKind::BigInt},true},{5,"d",{TypeKind::BigInt},true}};
    tables.emplace("partial_fact",TableDefinition({partial_fact,partial_fact_b,partial_empty},partial_fact_schema));
    tables.emplace("partial_dim",TableDefinition({partial_dim},partial_dim_schema));
    for(const auto &entry:std::vector<std::pair<std::string,uint64_t>>{{"partial_fact",100000},{"partial_dim",2000}}) {
        auto &table=tables.at(entry.first);table.statistics=TableStatistics{};
        table.statistics->rows=entry.second;table.statistics->data_bytes_known=false;
    }
    auto partial_query=test::join_query_fixture(tables,"partial_fact","partial_dim");
    auto &partial_block=partial_query.native_blocks[0];partial_block.aggregation=true;
    std::vector<BoundProjection> partial_outputs;
    for(const auto &name:{"a","b","c","d"}) {
        const auto group=test::query_column(partial_query,2,name);
        partial_block.groups.push_back(group);partial_outputs.push_back({name,group});
    }
    partial_block.aggregates={{"sum",{TypeKind::Double},{test::query_column(partial_query,1,"v")}}};
    partial_outputs.push_back({"total",test::aggregate_reference({TypeKind::Double},1)});
    test::query_outputs(partial_query,partial_outputs);
    {
        auto build=build_native_physical_query(partial_query,tables);
        bool state=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            check(entry.second->kind()!=physical::PhysicalNodeKind::SingleRegion,
                "partial aggregate state transport forced Single");
            for(const auto &output:entry.second->description().outputs)
                for(const auto &column:output.columns)state |= column.role==physical::ValueRole::AggregateState;
        }
        check(state,"real statistics did not exercise native aggregate state transport");
    }
    scenarios.push_back({"partial_aggregate_state_duplicate_dimension",partial_query,
        "SELECT r.a,r.b,r.c,r.d,sum(l.v) FROM read_parquet(["+sql_string(partial_fact.string())+","+
        sql_string(partial_fact_b.string())+","+sql_string(partial_empty.string())+"]) l JOIN read_parquet("+sql_string(partial_dim.string())+") r ON l.k=r.k GROUP BY r.a,r.b,r.c,r.d"});

    scenarios.push_back({"grouped_aggregate", aggregate_query(tables.at("l"),true),
        "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k"});
    scenarios.push_back({"global_aggregate", aggregate_query(tables.at("l"),false),
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left});
    auto empty_aggregate = aggregate_query(empty,false);
    empty_aggregate.relational->relations[0].table = "empty";
    scenarios.push_back({"empty_global_aggregate", empty_aggregate,
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false"});
    NativePlanningOptions states; states.state_aggregates = true;
    scenarios.push_back({"state_grouped", aggregate_query(tables.at("l"),true),
        "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k", false, states});
    scenarios.push_back({"state_global", aggregate_query(tables.at("l"),false),
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left, false, states});
    scenarios.push_back({"state_empty", empty_aggregate,
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false", false, states});
    auto global=global_finalize_query(tables,"l");
    verify_global_aggregate_finalize(global,tables);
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
    auto grouped=grouped_finalize_query(tables,"l");
    verify_grouped_aggregate_finalize(grouped,tables);
    scenarios.push_back({"grouped_finalize",grouped,
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k"});
    auto composite=grouped_finalize_query(tables,"l",true);
    verify_grouped_aggregate_finalize(composite,tables);
    scenarios.push_back({"grouped_finalize_composite",composite,
        "SELECT k,v+1,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k,v+1"});
    scenarios.push_back({"grouped_finalize_allnull",grouped_finalize_query(tables,"allnull"),
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM read_parquet("+
            sql_string(allnull.string())+") GROUP BY k"});
    scenarios.push_back({"grouped_finalize_empty",grouped_finalize_query(tables,"empty"),
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" WHERE false GROUP BY k"});
    scenarios.push_back({"grouped_finalize_wide",grouped_finalize_query(tables,"wide"),
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM read_parquet(["+
            sql_string(wide_a.string())+","+sql_string(wide_b.string())+"]) GROUP BY k"});
    NativePlanningOptions typed_states; typed_states.state_aggregates = true;
    for (const auto &source : {std::string("l"), std::string("allnull"), std::string("empty"), std::string("wide")}) {
        const auto &definition = tables.at(source);
        std::string files = "[";
        for (const auto &file : definition.files) { if (files.size() > 1) files += ","; files += sql_string(file.string()); }
        files += "]";
        auto typed = aggregate_query(definition, true, true);
        typed.relational->relations.front().table = source;
        // Match the oracle's explicit cast. The nominal reference type is
        // Decimal, but DuckDB's actual SUM result is still HUGEINT.
        BoundExpression checked{ExpressionKind::Cast, {TypeKind::Decimal,38,0}, true};
        checked.children = {typed.native_blocks[0].projections.back().expression};
        typed.native_blocks[0].projections.back().expression = std::make_shared<const BoundExpression>(checked);
        scenarios.push_back({"typed_integer_phase_" + source, std::move(typed),
            "SELECT k,sum(v)::DECIMAL(38,0) FROM " +
                (definition.files.empty() ? left + " WHERE false" : "read_parquet(" + files + ")") +
                " GROUP BY k", false, typed_states});
    }
    auto grouped_zero=grouped; grouped_zero.native_blocks[0].has_slice=true; grouped_zero.native_blocks[0].limit=0;
    scenarios.push_back({"grouped_finalize_zero",grouped_zero,
        "SELECT k,avg(v),count(v),stddev_samp(v::DOUBLE),stddev_samp(v::DOUBLE)/avg(v) FROM "+left+" GROUP BY k LIMIT 0"});
    scenarios.push_back({"global_finalize",global,
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM "+left});
    scenarios.push_back({"global_finalize_allnull",global_finalize_query(tables,"allnull"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM read_parquet("+sql_string(allnull.string())+")"});
    scenarios.push_back({"global_finalize_empty",global_finalize_query(tables,"empty"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM "+left+" WHERE false"});
    scenarios.push_back({"global_finalize_wide",global_finalize_query(tables,"wide"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(v) FROM read_parquet(["+
            sql_string(wide_a.string())+","+sql_string(wide_b.string())+"])"});
    for(const auto &source:{std::string("l"),std::string("allnull"),std::string("empty")}) {
        const auto input=source=="allnull"?"read_parquet("+sql_string(allnull.string())+")":left;
        for(bool grouped:{false,true}) {
            const auto sql=std::string("SELECT ")+(grouped?"k,":"")+
                "avg(v),sum(v)::DECIMAL(38,0),count(v),count(*) FROM "+input+
                (source=="empty"?" WHERE false":"")+(grouped?" GROUP BY k":"");
            scenarios.push_back({"nonnull_count_"+source+(grouped?"_grouped":"_global"),
                nonnull_count_finalize_query(tables,source,grouped),sql});
        }
    }
    verify_global_aggregate_finalize(mixed_global_finalize_query(tables,"l"),tables);
    scenarios.push_back({"mixed_global_finalize",mixed_global_finalize_query(tables,"l"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM "+left});
    scenarios.push_back({"mixed_global_finalize_allnull",mixed_global_finalize_query(tables,"allnull"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM read_parquet("+sql_string(allnull.string())+")"});
    scenarios.push_back({"mixed_global_finalize_empty",mixed_global_finalize_query(tables,"empty"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM "+left+" WHERE false"});
    scenarios.push_back({"mixed_global_finalize_wide",mixed_global_finalize_query(tables,"wide"),
        "SELECT avg(v),sum(v)::DECIMAL(38,0),count(DISTINCT v) FROM read_parquet(["+
            sql_string(wide_a.string())+","+sql_string(wide_b.string())+"])"});
    auto final_cast=global; const DataType narrow{TypeKind::Decimal,1,0};
    final_cast.native_blocks[0].projections[1].expression=cast_expression(
        test::aggregate_reference({TypeKind::Decimal,38,0},2),narrow);
    final_cast.native_blocks[0].output_schema[1].type=narrow;
    auto undemanded_cast=final_cast; undemanded_cast.native_blocks[0].has_slice=true;
    undemanded_cast.native_blocks[0].limit=0;
    scenarios.push_back({"global_finalize_zero_demand",undemanded_cast,
        "SELECT avg(v),sum(v)::DECIMAL(1,0),count(v) FROM "+left+" LIMIT 0"});
    auto compressed=compressed_aggregate_query(tables,"l");
    verify_compressed_aggregate(compressed,tables);
    scenarios.push_back({"compressed_aggregate",compressed,"SELECT channel,sum(amount) FROM (SELECT CASE WHEN k>1 THEN 'store_chan01' ELSE NULL END channel,v::DOUBLE amount FROM "+left+
        " UNION ALL SELECT CASE WHEN k>1 THEN 'catalog_ch02' ELSE NULL END,v::DOUBLE FROM "+left+") u GROUP BY channel"});
    scenarios.push_back({"compressed_aggregate_empty",compressed_aggregate_query(tables,"empty"),
        "SELECT NULL::VARCHAR channel,NULL::DOUBLE total WHERE false"});
    return scenarios;
}
