#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
void verify_offset_domains(const NativeQuery &query,const TableCatalog &tables) {
    namespace p = physical;
    auto built = build_native_physical_query(query, tables);
    const auto phase_input = [](const p::PhysicalPlan &plan, p::OffsetPhase role, size_t input) -> const p::PhysicalNode & {
        for (const auto &entry : plan.nodes()) {
            const auto *offset = dynamic_cast<const p::OffsetNode *>(entry.second.get());
            if (offset && offset->parameters().role == role)
                return plan.node(offset->inputs().at(input).producer.node);
        }
        throw std::runtime_error("missing Offset phase");
    };
    const auto &count = phase_input(built.plan.plan(), p::OffsetPhase::Prefix, 0);
    const auto &prefix = phase_input(built.plan.plan(), p::OffsetPhase::Apply, 1);
    check(dynamic_cast<const p::OffsetNode &>(count).parameters().role == p::OffsetPhase::Count &&
        dynamic_cast<const p::OffsetNode &>(prefix).parameters().role == p::OffsetPhase::Prefix,
        "Offset inserted metadata exchanges in Draft PP");
    const auto prepared = p::prepare_physical_plan(std::move(built.plan));
    const auto &gather = phase_input(prepared.plan(), p::OffsetPhase::Prefix, 0);
    const auto &broadcast = phase_input(prepared.plan(), p::OffsetPhase::Apply, 1);
    check(dynamic_cast<const p::ExchangeNode &>(gather).parameters().mode == p::ExchangeMode::Gather &&
        dynamic_cast<const p::ExchangeNode &>(broadcast).parameters().mode == p::ExchangeMode::Broadcast,
        "Offset preparation did not enforce the metadata read domains");
    const auto plan=compile_native_query(query,tables,3);
    check(std::count_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment && stage.native_fragment->offset;})==3,
        "OFFSET-only did not select three explicit prefix phases");
    const auto sorted=std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment &&
        stage.native_fragment->range && stage.native_fragment->range->role==NativeRangeRole::Sort;});
    check(sorted!=plan.stages.end() && sorted->native_fragment->format_version==45 && !sorted->native_fragment->range->output_keys.empty(),
        "Offset input lost its retained sorted-field proof");
    {
        auto bad=*sorted->native_fragment;
        bad.range->output_keys[0].column_index=(bad.range->output_keys[0].column_index+1)%bad.output_schema.size();
        duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);bool rejected=false;
        try{(void)restore_native_task_plan(receiver,bad);}catch(const std::exception &){rejected=true;}
        check(rejected,"Worker accepted a forged Range output field identity");
    }
    const auto reject=[&](const auto &change) {
        auto bad=plan;change(bad);bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}
        check(rejected,"Offset accepted inconsistent metadata/data/order provenance");
    };
    const auto phase=[](auto &value,NativeOffsetRole role)->auto & {
        const auto found=std::find_if(value.stages.begin(),value.stages.end(),[&](const auto &stage){return stage.native_fragment &&
            stage.native_fragment->offset && stage.native_fragment->offset->role==role;});
        check(found!=value.stages.end(),"Offset phase missing");return *found;
    };
    reject([&](auto &bad){auto &count=phase(bad,NativeOffsetRole::Count);count.tasks[0].inputs[0].producer=count.tasks[1].inputs[0].producer;});
    reject([&](auto &bad){auto &prefix=phase(bad,NativeOffsetRole::Prefix);prefix.tasks[0].input_ports[0].inputs.pop_back();});
    reject([&](auto &bad){auto &prefix=phase(bad,NativeOffsetRole::Prefix);prefix.tasks[0].input_ports[0].inputs.push_back(prefix.tasks[0].input_ports[0].inputs[0]);});
    reject([&](auto &bad){++phase(bad,NativeOffsetRole::Prefix).native_fragment->offset->offset;});
    reject([&](auto &bad){auto &apply=phase(bad,NativeOffsetRole::Apply);apply.tasks.pop_back();});
    reject([&](auto &bad){auto &apply=phase(bad,NativeOffsetRole::Apply);apply.native_fragment->offset->keys[0].descending=!apply.native_fragment->offset->keys[0].descending;});
    reject([&](auto &bad){auto &apply=phase(bad,NativeOffsetRole::Apply);apply.tasks[0].inputs[0].range=ParquetReadRange{0,1};});
}
std::vector<Scenario> make_pipeline_ordering_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db, const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    auto scan = test::scan_query_fixture("l", tables.at("l"));
    const auto empty = tables.at("empty");
    auto sort = scan;
    sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),true,true},
        {test::query_column(sort,1,"k"),false,false}};
    scenarios.push_back({"sort", sort, "SELECT * FROM " + left + " ORDER BY v DESC NULLS FIRST,k", true});
    NativePlanningOptions ranged; ranged.range_sort = true;
    auto range_query = scan;
    range_query.native_blocks[0].order = {{test::query_column(range_query,1,"v"),false,true}};
    {
        namespace p = physical;
        auto built = build_native_physical_query(range_query, tables);
        const auto route_input = [](const p::PhysicalPlan &plan) -> const p::PhysicalNode & {
            for (const auto &entry : plan.nodes())
                if (entry.second->kind() == p::PhysicalNodeKind::RangeRoute)
                    return plan.node(entry.second->inputs().at(1).producer.node);
            throw std::runtime_error("missing RangeRoute");
        };
        const auto &draft_final = dynamic_cast<const p::RangeBoundsNode &>(route_input(built.plan.plan()));
        const auto &draft_partial = dynamic_cast<const p::RangeBoundsNode &>(
            built.plan.plan().node(draft_final.inputs().front().producer.node));
        check(draft_final.parameters().phase == p::BoundsPhase::Final &&
            draft_partial.parameters().phase == p::BoundsPhase::Partial,
            "Range Draft PP did not connect its bounds phases directly");
        const auto prepared = p::prepare_physical_plan(std::move(built.plan));
        const auto &broadcast = dynamic_cast<const p::ExchangeNode &>(route_input(prepared.plan()));
        const auto &final = dynamic_cast<const p::RangeBoundsNode &>(
            prepared.plan().node(broadcast.inputs().front().producer.node));
        const auto &gather = dynamic_cast<const p::ExchangeNode &>(
            prepared.plan().node(final.inputs().front().producer.node));
        check(broadcast.parameters().mode == p::ExchangeMode::Broadcast &&
            gather.parameters().mode == p::ExchangeMode::Gather,
            "Range preparation did not enforce the bounds metadata exchanges");
    }
    scenarios.push_back({"range_sort", range_query, "SELECT * FROM " + left + " ORDER BY v NULLS FIRST", true, ranged});
    auto hidden=sort;
    test::query_outputs(hidden,{{"k",test::query_column(hidden,1,"k")}});
    scenarios.push_back({"range_hidden_multikey",hidden,"SELECT k FROM "+left+" ORDER BY v DESC NULLS FIRST,k",true});
    NativePlanningOptions conservative;conservative.range_sort=false;
    bool raw_gather_rejected = false;
    try { (void)compile_native_query(sort, tables, 3, conservative); }
    catch (const physical::PhysicalCapabilityUnavailable &error) {
        raw_gather_rejected = std::string(error.what()).find("global sort would gather input rows") != std::string::npos;
    }
    check(raw_gather_rejected, "Range disabled allowed full sorting of gathered source rows");
    auto single = test::scan_query_fixture("r", tables.at("r"));
    single.native_blocks[0].order = {{test::query_column(single, 1, "v"), true, true},
        {test::query_column(single, 1, "k"), false, false}};
    scenarios.push_back({"single_input_sort_switch_off",single,
        "SELECT * FROM "+right+" ORDER BY v DESC NULLS FIRST,k",true,conservative});
    NativePlanningOptions no_partial;no_partial.state_aggregates=false;
    scenarios.push_back({"range_without_aggregate_optimization",sort,"SELECT * FROM "+left+" ORDER BY v DESC NULLS FIRST,k",true,no_partial});
    for (const auto &field : {"v"}) {
        auto descending=scan;
        descending.native_blocks[0].order={{test::query_column(descending,1,field),true,false}};
        scenarios.push_back({std::string("range_desc_")+field,descending,
            "SELECT * FROM "+left+" ORDER BY "+field+" DESC NULLS LAST",true,ranged});
    }
    auto range_empty = test::scan_query_fixture("empty", empty);
    range_empty.native_blocks[0].order = {{test::query_column(range_empty,1,"v"),false,true}};
    scenarios.push_back({"range_empty", range_empty, "SELECT * FROM " + left + " WHERE false ORDER BY v NULLS FIRST", true, ranged});
    const std::vector<std::pair<DataType,std::string>> keys{
        {{TypeKind::Varchar},"repeat('shared-prefix-',4)||(i%101)::VARCHAR"},
        {{TypeKind::Uuid},"md5((i%101)::VARCHAR)::UUID"},
        {{TypeKind::Double},"CASE WHEN i%17=0 THEN 'NaN'::DOUBLE WHEN i%19=0 THEN 'infinity'::DOUBLE WHEN i%23=0 THEN '-infinity'::DOUBLE ELSE (i%101-50)/8.0 END"},
        {{TypeKind::Decimal,38,2},"((i%101-50)/8.0)::DECIMAL(38,2)"},
        {{TypeKind::TimestampTz},"to_timestamp((i%101-50)/8.0)"}};
    for(size_t index=0;index<keys.size();++index) {
        const auto name="range_typed_"+std::to_string(index);
        const auto file=root/(name+".parquet");
        db.query("COPY (SELECT CASE WHEN i%11=0 THEN NULL ELSE "+keys[index].second+
            " END k FROM range(6001) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        tables.emplace(name,TableDefinition({file,file},Schema{{1,"k",keys[index].first,true}}));
        for(bool descending:{false,true})for(bool nulls_first:{false,true}) {
            auto typed=test::scan_query_fixture(name,tables.at(name));
            typed.native_blocks[0].order={{test::query_column(typed,1,"k"),descending,nulls_first}};
            scenarios.push_back({name+(descending?"_desc":"_asc")+(nulls_first?"_first":"_last"),typed,
                "SELECT * FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+
                "]) ORDER BY k "+(descending?"DESC":"ASC")+(nulls_first?" NULLS FIRST":" NULLS LAST"),true,ranged});
        }
    }
    auto limit = sort;
    limit.native_blocks[0].has_slice = true;
    limit.native_blocks[0].limit = 3;
    limit.native_blocks[0].offset = 1;
    verify_distributed_topn(limit,tables);
    scenarios.push_back({"ordered_limit", limit, "SELECT * FROM " + left +
        " ORDER BY v DESC NULLS FIRST,k LIMIT 3 OFFSET 1", true});
    for(const uint64_t skip:{1u,3u,100u}) {
        auto offset_only=sort;offset_only.native_blocks[0].has_slice=true;offset_only.native_blocks[0].limit.reset();offset_only.native_blocks[0].offset=skip;
        if(skip==1)verify_offset_domains(offset_only,tables);
        scenarios.push_back({"ordered_offset_"+std::to_string(skip),offset_only,"SELECT * FROM "+left+" ORDER BY v DESC NULLS FIRST,k OFFSET "+std::to_string(skip),true});
    }
    auto alias_offset=scan;
    test::query_outputs(alias_offset,{{"a",test::query_column(alias_offset,1,"k")},
        {"b",test::query_column(alias_offset,1,"k")}});
    alias_offset.native_blocks[0].order={{test::query_column(alias_offset,1,"k"),false,false}};
    alias_offset.native_blocks[0].has_slice=true;
    alias_offset.native_blocks[0].offset=1;
    verify_offset_domains(alias_offset,tables);
    scenarios.push_back({"ordered_offset_aliases",alias_offset,
        "SELECT k AS a,k AS b FROM "+left+" ORDER BY k OFFSET 1",true});
    auto self_offset=test::join_query_fixture(tables,"l","l");
    test::query_outputs(self_offset,{{"lk",test::query_column(self_offset,1,"k")},{"rk",test::query_column(self_offset,2,"k")}});
    self_offset.native_blocks[0].order={{test::query_column(self_offset,1,"k"),true,false},{test::query_column(self_offset,2,"k"),false,false}};
    self_offset.native_blocks[0].has_slice=true;self_offset.native_blocks[0].offset=1;
    scenarios.push_back({"self_join_offset",self_offset,"SELECT a.k,b.k FROM "+left+" a JOIN "+left+" b ON a.k=b.k ORDER BY a.k DESC NULLS LAST,b.k ASC NULLS LAST OFFSET 1",true});
    auto unordered = scan;
    unordered.native_blocks[0].has_slice = true;
    unordered.native_blocks[0].limit = 2;
    unordered.native_blocks[0].offset = 1;
    scenarios.push_back({"unordered_limit", unordered, "SELECT * FROM " + left});
    auto zero = scan;
    zero.native_blocks[0].has_slice = true;
    zero.native_blocks[0].limit = 0;
    scenarios.push_back({"zero_limit", zero, "SELECT * FROM " + left + " LIMIT 0"});
    for(const auto kind:{NativeJoinKind::Left,NativeJoinKind::Inner}) {
        auto nested=nested_topn_join_query(tables,kind);
        verify_intermediate_topn(nested,tables);
        const std::string join=kind==NativeJoinKind::Left ? "LEFT JOIN" : "JOIN";
        scenarios.push_back({"nested_topn_"+join,nested,
            "SELECT a.k,b.k FROM (SELECT * FROM "+left+" ORDER BY k,v LIMIT 2) a "+join+
            " (SELECT * FROM "+right+" ORDER BY k,v LIMIT 1) b ON a.k=b.k ORDER BY a.k LIMIT 2",true});
    }
    return scenarios;
}
