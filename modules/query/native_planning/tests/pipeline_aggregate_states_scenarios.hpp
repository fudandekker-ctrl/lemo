#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregate_states_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db, const std::string &left) {
    std::vector<Scenario> scenarios;
    check(NativePlanningOptions{}.state_aggregates && PhysicalBuildOptions{}.state_aggregates,
        "partial aggregation must be enabled by default");
    const auto phase_count = [&](const NativeQuery &query, bool enabled) {
        PhysicalBuildOptions options; options.state_aggregates=enabled;
        auto built=build_native_physical_query(query,tables,options);
        size_t count=0;
        for(const auto &entry:built.plan.plan().nodes())
            count += entry.second->kind()==physical::PhysicalNodeKind::PartialAggregate;
        return count;
    };
    const auto verify_raw_global_rejected = [&](const NativeQuery &query, const NativePlanningOptions &options) {
        bool rejected = false;
        try {
            (void)compile_native_query(query, tables, 3, options);
        } catch (const physical::PhysicalCapabilityUnavailable &error) {
            rejected = std::string(error.what()).find("complete global aggregate would gather input rows into one task")
                != std::string::npos;
        }
        check(rejected, "disabled state aggregation accepted a multi-partition raw global Gather");
    };
    auto plain=aggregate_query(tables.at("l"),true);
    check(phase_count(plain,true)>0 && phase_count(plain,false)==0,
        "partial aggregation switch did not preserve the conservative plan");
    // Ordinary aggregation has exactly two computational phases. Preparing
    // the complete Final domain introduces only one state Exchange.
    for (const bool grouped : {false,true}) {
        namespace p=physical;
        auto query=aggregate_query(tables.at("l"),grouped);
        auto built=build_native_physical_query(query,tables);
        size_t partial=0,final=0;
        for(const auto &entry:built.plan.plan().nodes()) {
            partial += entry.second->kind()==p::PhysicalNodeKind::PartialAggregate;
            final += entry.second->kind()==p::PhysicalNodeKind::FinalAggregate;
            check(entry.second->kind()!=p::PhysicalNodeKind::MergeAggregate,
                "ordinary aggregation materialized a separate Merge phase");
        }
        check(partial==1 && final==1,"ordinary aggregation lost Partial/Final phases");
        auto prepared=p::prepare_physical_plan(std::move(built.plan));
        size_t state_exchanges=0;
        for(const auto &entry:prepared.plan().nodes()) {
            if (entry.second->kind() == p::PhysicalNodeKind::FinalAggregate) {
                const auto requirements = entry.second->required_inputs();
                check(requirements.size() == 1 && requirements.front().distribution.kind ==
                    (grouped ? p::DistributionKind::Clustered : p::DistributionKind::Single),
                    "Final aggregate declared the wrong input distribution");
            }
            if(entry.second->kind()!=p::PhysicalNodeKind::Exchange) continue;
            const auto &columns=entry.second->outputs().front().columns;
            if (std::none_of(columns.begin(), columns.end(),
                [](const auto &column) { return column.role == p::ValueRole::AggregateState; })) continue;
            ++state_exchanges;
            const auto &exchange = dynamic_cast<const p::ExchangeNode &>(*entry.second).parameters();
            check(exchange.mode == (grouped ? p::ExchangeMode::Hash : p::ExchangeMode::Gather),
                "physical preparation chose the wrong aggregate state Exchange");
        }
        check(state_exchanges==1,"ordinary aggregation must have exactly one state Exchange");
    }
    for (bool with_range : {false, true}) {
        auto fixed = tables;
        fixed.at("l").statistics = TableStatistics{7, 100};
        if (with_range) {
            auto &key = fixed.at("l").statistics->columns[1];
            key.type = fixed.at("l").schema.front().type;
            key.minimum = 1;
            key.maximum = 4;
            key.range_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
        }
        auto grouped = aggregate_query(fixed.at("l"), true);
        auto build = build_native_physical_query(grouped, fixed);
        size_t finals = 0;
        for (const auto &entry : build.plan.plan().nodes()) {
            if (entry.second->kind() != physical::PhysicalNodeKind::FinalAggregate) continue;
            ++finals;
            const auto &estimates = build.plan.plan().estimates();
            const auto size = estimates.find({entry.first, 0});
            if (with_range) {
                check(size != estimates.end() && size->second.estimated_rows == 5 && size->second.bytes &&
                    !size->second.rows, "bounded grouped aggregate did not expose a planning-only size");
            } else {
                check(size == estimates.end() || !size->second.bytes, "missing group statistics supplied a size");
            }
        }
        check(finals == 1, "group-size fixture did not produce a final aggregate");
        std::cout << "PASS group-size " << (with_range ? "known range" : "unknown range") << std::endl;
    }
    // String MIN/MAX states remain native VARCHAR columns through actual
    // Partial/Shuffle/Final planning, including non-inlined string heaps.
    const auto text_a=root/"state-text-a.parquet",text_b=root/"state-text-b.parquet",text_null=root/"state-text-null.parquet";
    db.query("COPY (SELECT k::BIGINT k,v::VARCHAR v FROM (VALUES (1,repeat('z',80)),(1,repeat('a',80)),"
        "(NULL,repeat('m',80)),(2,NULL)) t(k,v)) TO "+sql_string(text_a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT k::BIGINT k,v::VARCHAR v FROM (VALUES (1,repeat('b',80)),(NULL,repeat('a',80)),"
        "(2,NULL)) t(k,v)) TO "+sql_string(text_b.string())+" (FORMAT PARQUET)");
    const auto text_source="read_parquet(["+sql_string(text_a.string())+","+sql_string(text_b.string())+"])";
    db.query("COPY (SELECT k,NULL::VARCHAR v FROM "+text_source+") TO "+sql_string(text_null.string())+" (FORMAT PARQUET)");
    const Schema text_schema{{1,"k",{},true},{2,"v",{TypeKind::Varchar},true}};
    tables.emplace("state_text",TableDefinition({text_a,text_b},text_schema));
    tables.emplace("state_text_null",TableDefinition({text_null,text_null},text_schema));
    auto empty_text=TableDefinition({},text_schema);empty_text.empty_source=true;tables.emplace("state_text_empty",empty_text);
    for(const auto &name:{std::string("state_text"),std::string("state_text_null"),std::string("state_text_empty")})for(bool grouped:{false,true}) {
        auto query=test::scan_query_fixture(name,tables.at(name));
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
        auto &block=query.native_blocks.front();block.aggregation=true;
        if(grouped)block.groups={key};
        block.aggregates={{"min",{TypeKind::Varchar},{value}},{"max",{TypeKind::Varchar},{value}},{"count_star",{}, {}}};
        std::vector<BoundProjection> outputs;
        if(grouped)outputs.push_back({"k",key});
        outputs.push_back({"lo",test::aggregate_reference({TypeKind::Varchar},1)});
        outputs.push_back({"hi",test::aggregate_reference({TypeKind::Varchar},2)});
        outputs.push_back({"n",test::aggregate_reference({},3,false)});test::query_outputs(query,outputs);
        if(name!="state_text_empty")check(phase_count(query,true)>0,"VARCHAR state silently fell back to complete aggregation");
        const auto source=name=="state_text_null"?"read_parquet(["+sql_string(text_null.string())+","+sql_string(text_null.string())+"])":text_source;
        for(bool enabled:{false,true}) {
            NativePlanningOptions options;options.state_aggregates=enabled;
            if (!enabled && !grouped && name != "state_text_empty") {
                verify_raw_global_rejected(query, options);
                continue;
            }
            scenarios.push_back({name+"-"+std::to_string(grouped)+"-"+std::to_string(enabled),query,
                "SELECT "+std::string(grouped?"k,":"")+"min(v),max(v),count(*) FROM "+source+
                    (name=="state_text_empty"?" WHERE false":"")+(grouped?" GROUP BY k":""),false,options});
        }
    }
    const auto blob_file=root/"state-binary.parquet";
    db.query("COPY (SELECT k,CAST(v AS BLOB) v FROM "+text_source+") TO "+sql_string(blob_file.string())+" (FORMAT PARQUET)");
    const Schema blob_schema{{1,"k",{},true},{2,"v",{TypeKind::Blob},true}};
    tables.emplace("state_binary",TableDefinition({blob_file,blob_file},blob_schema));
    auto empty_binary=TableDefinition({},blob_schema);empty_binary.empty_source=true;tables.emplace("state_binary_empty",empty_binary);
    for(bool empty:{false,true})for(bool grouped:{false,true}) {
        const std::string name=empty?"state_binary_empty":"state_binary";
        auto query=test::scan_query_fixture(name,tables.at(name));
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v");
        auto &block=query.native_blocks.front();block.aggregation=true;if(grouped)block.groups={key};
        block.aggregates={{"min",{TypeKind::Blob},{value}},{"max",{TypeKind::Blob},{value}},{"count_star",{}, {}}};
        std::vector<BoundProjection> outputs;if(grouped)outputs.push_back({"k",key});
        outputs.push_back({"lo",test::aggregate_reference({TypeKind::Blob},1)});
        outputs.push_back({"hi",test::aggregate_reference({TypeKind::Blob},2)});
        outputs.push_back({"n",test::aggregate_reference({},3,false)});test::query_outputs(query,outputs);
        if(!empty) {
            auto built=build_native_physical_query(query,tables);size_t binary_states=0;
            for(const auto &entry:built.plan.plan().nodes())if(entry.second->kind()==physical::PhysicalNodeKind::PartialAggregate)
                for(const auto &state:dynamic_cast<const physical::PartialAggregateNode &>(*entry.second).parameters().states)
                    for(const auto &column:state.state_columns)if(column.type==duckdb::LogicalType::BLOB) {
                        ++binary_states;check(column.nullable,"native BLOB MIN/MAX state falsely declared NOT NULL");
                    }
            check(binary_states==2,"binary MIN/MAX did not use native state phases");
        }
        const auto source="read_parquet(["+sql_string(blob_file.string())+","+sql_string(blob_file.string())+"])";
        for(bool enabled:{false,true}) {
            NativePlanningOptions options;options.state_aggregates=enabled;
            if (!enabled && !grouped && !empty) {
                verify_raw_global_rejected(query, options);
                continue;
            }
            scenarios.push_back({name+"-"+std::to_string(grouped)+"-"+std::to_string(enabled),query,
                "SELECT "+std::string(grouped?"k,":"")+"min(v),max(v),count(*) FROM "+source+
                    (empty?" WHERE false":"")+(grouped?" GROUP BY k":""),false,options});
        }
    }
    NativePlanningOptions disabled; disabled.state_aggregates=false;
    scenarios.push_back({"state_disabled_grouped",plain,
        "SELECT k,sum(v::DOUBLE) FROM "+left+" GROUP BY k",false,disabled});
    for(const auto &name:{std::string("stddev_samp"),std::string("sum")}) {
        auto unsupported=plain;
        unsupported.native_blocks[0].aggregates[0].function=name;
        unsupported.native_blocks[0].aggregates[0].distinct=name=="sum";
        (void)phase_count(unsupported,true); // DuckDB may expose supported inner aggregates.
        scenarios.push_back({"state_conservative_"+name,unsupported,
            "SELECT k,"+name+"("+(name=="sum"?"DISTINCT ":"")+"v::DOUBLE) FROM "+left+" GROUP BY k"});
    }
    auto filtered=plain;
    filtered.native_blocks[0].aggregates[0].filter=comparison_expression(
        ">",test::query_column(filtered,1,"v"),integer_expression(10));

    scenarios.push_back({"state_conservative_filter",filtered,
        "SELECT k,sum(v::DOUBLE) FILTER (WHERE v>10) FROM "+left+" GROUP BY k"});
    auto having=plain;
    having.native_blocks[0].having=comparison_expression(
        ">",test::aggregate_reference({TypeKind::Double},1),cast_expression(integer_expression(15),{TypeKind::Double}));
    scenarios.push_back({"state_having_after_merge",having,
        "SELECT k,sum(v::DOUBLE) FROM "+left+" GROUP BY k HAVING sum(v::DOUBLE)>15"});
    for(const auto &source:{std::string("l"),std::string("empty"),std::string("allnull")}) {
        auto counted=aggregate_query(tables.at(source),true);
        counted.relational->relations[0].table=source;
        auto &block=counted.native_blocks[0];
        const auto key=test::query_column(counted,1,"k"),value=test::query_column(counted,1,"v");
        block.aggregates={{"count",{TypeKind::BigInt},{value}},{"count_star",{TypeKind::BigInt},{}}};
        const auto n=test::aggregate_reference({TypeKind::BigInt},1),all=test::aggregate_reference({TypeKind::BigInt},2);
        test::query_outputs(counted,{{"k",key},{"n",n},{"all",all}});
        std::string input=left;
        if(source=="allnull")input="read_parquet("+sql_string((root/"allnull.parquet").string())+")";
        if(source=="empty")input="(SELECT * FROM "+left+" WHERE false) empty_input";
        scenarios.push_back({"state_count_"+source,counted,
            "SELECT k,count(v),count(*) FROM "+input+" GROUP BY k"});
        auto global=counted;global.native_blocks[0].groups.clear();
        test::query_outputs(global,{{"n",n},{"all",all}});
        scenarios.push_back({"state_global_count_"+source,global,
            "SELECT count(v),count(*) FROM "+input});
        if(source=="l") {
            block.having=comparison_expression(">",all,integer_expression(2));
            scenarios.push_back({"state_count_having_after_merge",counted,
                "SELECT k,count(v),count(*) FROM "+input+" GROUP BY k HAVING count(*)>2"});
        }
    }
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
        // Inspect native export without splitting the ordinary aggregates
        // produced by DuckDB's GroupingSets rewrite.
        cascade.state_aggregates = false;
        auto built=build_native_physical_query(rollup_boundary,tables,cascade);
        bool state=false;
        for(const auto &entry:built.plan.plan().nodes()) {
            check(entry.second->kind()!=physical::PhysicalNodeKind::PartialAggregate,
                "disabled state splitting still selected distributed Partial");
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

    // Default selection reduces before Exchange. Disabling state splitting
    // leaves Complete nodes for the later distribution and admission checks.
    for(bool grouped:{false,true}) {
        auto query=aggregate_query(tables.at("l"),grouped);
        auto selected=build_native_physical_query(query,tables);
        bool partial=false,merge=false,final=false;
        for(const auto &entry:selected.plan.plan().nodes()) {
            partial |= entry.second->kind()==physical::PhysicalNodeKind::PartialAggregate;
            merge |= entry.second->kind()==physical::PhysicalNodeKind::MergeAggregate;
            final |= entry.second->kind()==physical::PhysicalNodeKind::FinalAggregate;
        }
        check(partial && !merge && final,"default aggregation did not select its native state phases");
        auto prepared=physical::prepare_physical_plan(std::move(selected.plan));
        for(const auto &entry:prepared.plan().nodes())if(entry.second->kind()==physical::PhysicalNodeKind::Exchange) {
            const auto &exchange=dynamic_cast<const physical::ExchangeNode &>(*entry.second);
            bool state=false;for(const auto &column:exchange.inputs().front().columns)
                state |= column.role==physical::ValueRole::AggregateState;
            check(state,"automatic aggregation exchanges raw input before its map reduction");
        }
        PhysicalBuildOptions off;off.state_aggregates=false;
        auto complete=build_native_physical_query(query,tables,off);
        size_t complete_nodes = 0;
        for (const auto &entry : complete.plan.plan().nodes()) {
            const auto kind = entry.second->kind();
            complete_nodes += kind == physical::PhysicalNodeKind::CompleteAggregate;
            check(kind != physical::PhysicalNodeKind::PartialAggregate &&
                kind != physical::PhysicalNodeKind::FinalAggregate, "disabled aggregation selected state phases");
        }
        if (grouped) check(complete_nodes == 1, "disabled grouped aggregation lost its CompleteAggregate");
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
        PhysicalBuildOptions off;
        off.state_aggregates = false;
        const auto complete = build_native_physical_query(groups, tables, off);
        size_t complete_count = 0;
        for (const auto &entry : complete.plan.plan().nodes()) {
            const auto kind = entry.second->kind();
            check(kind != physical::PhysicalNodeKind::PartialAggregate, "disabled key-only grouping still deduplicates locally");
            complete_count += kind == physical::PhysicalNodeKind::CompleteAggregate;
        }
        check(complete_count == 1, "disabled key-only grouping lost complete deduplication");
        scenarios.push_back({"map_group_only",groups,"SELECT k FROM "+left+" GROUP BY k"});
        scenarios.push_back({"complete_group_only",groups,"SELECT k FROM "+left+" GROUP BY k",false,disabled});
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
