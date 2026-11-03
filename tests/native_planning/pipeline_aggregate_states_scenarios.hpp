#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregate_states_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db, const std::string &left) {
    std::vector<Scenario> scenarios;
    const auto empty = tables.at("empty");
    auto empty_aggregate = aggregate_query(empty,false);
    empty_aggregate.relational->relations[0].table = "empty";
    // One finest group spans both source files. Exporting its state must
    // not emit one independently finalized row per source partition.
    auto rollup_boundary=aggregate_query(tables.at("l"),true);
    rollup_boundary.native_blocks[0].grouping_sets={{0},{},{0}};
    {
        PhysicalBuildOptions cascade;
        cascade.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets]=false;
        auto built=build_native_physical_query(rollup_boundary,tables,cascade);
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

    // Default selection must put the reduction before the required Exchange;
    // disabling it must retain a legal complete-aggregate plan.
    for(bool grouped:{false,true}) {
        auto query=aggregate_query(tables.at("l"),grouped);
        auto selected=build_native_physical_query(query,tables);
        bool partial=false,merge=false,final=false;
        for(const auto &entry:selected.plan.plan().nodes()) {
            partial |= entry.second->kind()==physical::PhysicalNodeKind::PartialAggregate;
            merge |= entry.second->kind()==physical::PhysicalNodeKind::MergeAggregate;
            final |= entry.second->kind()==physical::PhysicalNodeKind::FinalAggregate;
        }
        check(partial && merge && final,"default aggregation did not select its native state phases");
        auto prepared=physical::prepare_physical_plan(std::move(selected.plan));
        for(const auto &entry:prepared.plan().nodes())if(entry.second->kind()==physical::PhysicalNodeKind::Exchange) {
            const auto &exchange=dynamic_cast<const physical::ExchangeNode &>(*entry.second);
            bool state=false;for(const auto &column:exchange.inputs().front().columns)
                state |= column.role==physical::ValueRole::AggregateState;
            check(state,"automatic aggregation exchanges raw input before its map reduction");
        }
        PhysicalBuildOptions off;off.state_aggregates=false;
        auto complete=build_native_physical_query(query,tables,off);
        for(const auto &entry:complete.plan.plan().nodes())
            check(entry.second->kind()!=physical::PhysicalNodeKind::PartialAggregate,"disabled aggregation still selected a map phase");
    }
    {
        auto groups=aggregate_query(tables.at("l"),true);
        auto key=groups.native_blocks.front().groups.front();groups.native_blocks.front().aggregates.clear();
        test::query_outputs(groups,{{"k",key}});
        auto selected=build_native_physical_query(groups,tables);
        bool local=false;
        for(const auto &entry:selected.plan.plan().nodes())if(entry.second->kind()==physical::PhysicalNodeKind::PartialAggregate) {
            const auto &spec=dynamic_cast<const physical::PartialAggregateNode &>(*entry.second).parameters();
            check(spec.states.empty() && !spec.groups.empty(),"local grouping invented aggregate state");local=true;
        }
        check(local,"key-only grouping has no map deduplication");
        scenarios.push_back({"map_group_only",groups,"SELECT k FROM "+left+" GROUP BY k"});
    }
    NativePlanningOptions states; states.state_aggregates = true;
    scenarios.push_back({"state_grouped", aggregate_query(tables.at("l"),true),
        "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k", false, states});
    scenarios.push_back({"state_global", aggregate_query(tables.at("l"),false),
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left, false, states});
    scenarios.push_back({"state_empty", empty_aggregate,
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false", false, states});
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
    return scenarios;
}
