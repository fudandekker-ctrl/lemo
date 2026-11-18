#pragma once
// Included by physical_pipeline_test.cpp after its reusable native fixtures.
void verify_window_group_limit(DuckDBExecutor &db,const fs::path &root,
                               WorkerServer &first,WorkerServer &second) {
    namespace p=physical;
    const Schema schema{{1,"id",{},true},{2,"g",{},true},{3,"h",{},true},{4,"v",{},true}};
    std::vector<fs::path> files;
    for(unsigned part=0;part<3;++part) {
        auto file=root/("window-limit-"+std::to_string(part)+".parquet");files.push_back(file);
        db.query("COPY (SELECT i::BIGINT id,CASE WHEN i%13=0 THEN NULL ELSE i%5 END::BIGINT g,"
            "(i%3)::BIGINT h,CASE WHEN i%19=0 THEN NULL ELSE i%17 END::BIGINT v FROM range("+
            std::to_string(part*3000)+","+std::to_string((part+1)*3000)+") t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    }
    const TableDefinition source(files,schema);TableCatalog tables{{"w",source}};
    std::string scan="read_parquet([";
    for(size_t i=0;i<files.size();++i)scan+=(i?",":"")+sql_string(files[i].string());scan+="])";
    auto make_query=[&](const std::string &function,unsigned keys,bool nulls_first,bool mixed=false) {
        auto query=test::scan_query_fixture("w",source);query.native_query_version=20;
        auto &inner=query.native_blocks.front();inner.parent=2;
        NativeQueryWindow window;window.function=function;window.type={};
        if(keys)window.partitions.push_back(test::query_column(query,1,"g"));
        if(keys==2)window.partitions.push_back(test::query_column(query,1,"h"));
        window.order={{test::query_column(query,1,"v"),true,nulls_first}};
        if(function=="row_number")window.order.push_back({test::query_column(query,1,"id"),false,false});
        inner.windows={window};
        BoundExpression ref{ExpressionKind::Scalar,{},true};ref.name="__cspark_native_window";ref.integer=1;
        inner.projections.push_back({"rk",std::make_shared<const BoundExpression>(ref)});
        inner.output_schema.push_back({5,"rk",{},true});
        if(!mixed && function=="dense_rank" && nulls_first) {
            auto other=window;other.function="rank";inner.windows.insert(inner.windows.begin(),other);
            ref.integer=2;inner.projections.back().expression=std::make_shared<const BoundExpression>(ref);
            ref.integer=1;inner.projections.push_back({"other_rank",std::make_shared<const BoundExpression>(ref)});
            inner.output_schema.push_back({6,"other_rank",{},true});
        }
        if(mixed) {
            auto size=window;size.function="percent_rank";size.type={TypeKind::Double};inner.windows.push_back(size);
            ref.type=size.type;ref.integer=2;inner.projections.push_back({"fraction",std::make_shared<const BoundExpression>(ref)});
            inner.output_schema.push_back({6,"fraction",size.type,true});
        }
        NativeQueryBlock outer;outer.inputs={{0,1,"d",inner.output_schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;outer.output_schema=inner.output_schema;
        for(const auto &f:inner.output_schema)outer.projections.push_back({f.name,bind_column(1,"d",inner.output_schema,f.name)});
        outer.filter=comparison_expression("<=",bind_column(1,"d",inner.output_schema,"rk"),integer_expression(2));
        query.native_blocks.push_back(std::move(outer));query.native_root=2;return query;
    };
    auto candidate_count=[](const ExecutionPlan &plan) {
        size_t count=0;for(const auto &stage:expand_native_execution_regions_for_validation(plan).stages)
            count+=stage.native_fragment && stage.native_fragment->partitioning.scope==NativePartitionScope::PartialWindow;
        return count;
    };
    unsigned scenario=0;
    for(const std::string function:{"rank","dense_rank","row_number"})for(bool nulls_first:{false,true}) {
        const auto keys=scenario%3;auto query=make_query(function,keys,nulls_first);
        std::string partition=keys?"PARTITION BY g"+std::string(keys==2?",h":"")+" ":"";
        const auto order="v DESC NULLS "+std::string(nulls_first?"FIRST":"LAST")+(function=="row_number"?",id ASC NULLS LAST":"");
        const auto extra=function=="dense_rank" && nulls_first ? ",rank() OVER("+partition+"ORDER BY "+order+") other_rank" : std::string{};
        auto expected=rows(db,"SELECT * FROM (SELECT *,"+function+"() OVER("+partition+"ORDER BY "+order+") rk"+extra+" FROM "+scan+") WHERE rk<=2");
        std::sort(expected.begin(),expected.end());
        for(unsigned mode=0;mode<2;++mode) {
            std::cout<<"RUN WindowGroupLimit "<<scenario<<" mode "<<mode<<std::endl;
            NativePlanningOptions options;options.optimizer.rules[NativeOptimizerRule::WindowGroupLimit]=mode!=0;const auto plan=compile_native_query(query,tables,3,options);
            check(candidate_count(plan)==(mode?1:0),"WindowGroupLimit switch/recognition changed: candidates="+std::to_string(candidate_count(plan)));
            if(mode)for(const auto &stage:expand_native_execution_regions_for_validation(plan).stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::PartialWindow) {
                check(stage.tasks.size()>=3,"local candidates collapsed the input partitions");
                TaskSpec spec;spec.identity={"window-limit-wire",1,1,0};spec.output_directory=root/"wire-only";
                spec.native_fragment=stage.native_fragment;spec.inputs={{files.front(),0}};
                spec.input_ports={{stage.native_fragment->sources.front().port,{0}}};spec.output_ports={{0,OutputLayout::Single,1,0,0}};
                check(required_task_protocol(spec)==35 && !task_protocol_compatible(spec,34),"Partial Window accepted old Worker");
                const auto wire=encode_task_spec(spec);check(encode_task_spec(decode_task_spec(wire))==wire,"Partial Window wire roundtrip");
                if(scenario==0 && mode==1) {
                    duckdb::DuckDB database(nullptr);duckdb::Connection context(database);
                    auto body=restore_native_task_plan(context,*stage.native_fragment);
                    auto *filter=body.root.get();
                    while(filter->type==duckdb::LogicalOperatorType::LOGICAL_PROJECTION)filter=filter->children[0].get();
                    check(filter->type==duckdb::LogicalOperatorType::LOGICAL_FILTER,"candidate proof fixture lost rank filter");
                    filter->expressions[0]=duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value::BOOLEAN(true));
                    auto raw=serialize_native_fragment(context,body);
                    auto forged=native_task_fragment(raw,stage.native_fragment->sources,stage.native_fragment->output_schema);
                    forged.format_version=25;forged.partitioning={NativePartitionScope::PartialWindow,{}};
                    validate_native_task_fragment(forged); // Wire tag alone is insufficient.
                    bool rejected=false;try{(void)restore_native_task_plan(context,forged);}catch(const std::exception &){rejected=true;}
                    check(rejected,"Worker trusted a candidate scope with no actual rank bound");
                }
                auto forged=*stage.native_fragment;forged.format_version=8;
                bool rejected=false;try{validate_native_task_fragment(forged);}catch(const std::exception &){rejected=true;}
                check(rejected,"Partial Window scope accepted downgraded format");
            }
            test::RegisteredCoordinator coordinator(root/("window-limit-run-"+std::to_string(scenario)+"-"+std::to_string(mode)),{first.endpoint(),second.endpoint()});
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(plan).string())+")");
            std::sort(actual.begin(),actual.end());check(actual==expected,"WindowGroupLimit changed NULL/tie/partition/rank results");
        }
        ++scenario;
    }
    // Local candidate pruning remains independent of global rank decomposition.
    {
        auto global=make_query("rank",0,false);
        NativePlanningOptions options;options.global_windows=false;
        options.optimizer.rules[NativeOptimizerRule::WindowGroupLimit]=false;
        bool rejected = false;
        try {
            (void)compile_native_query(global,tables,3,options);
        } catch (const p::PhysicalCapabilityUnavailable &error) {
            rejected = std::string(error.what()).find("complete window would gather input rows into one task") !=
                std::string::npos;
        }
        check(rejected,"Disabling both rank strategies accepted a Gather of raw partitions");
        options.optimizer.rules[NativeOptimizerRule::WindowGroupLimit]=true;
        const auto plan=compile_native_query(global,tables,3,options);
        check(candidate_count(plan)==1,"GlobalRank switch disabled independent local candidates");
        test::RegisteredCoordinator coordinator(root/"window-limit-global-off-on",{first.endpoint(),second.endpoint()});
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(plan).string())+")");
        auto expected=rows(db,"SELECT * FROM (SELECT *,rank() OVER (ORDER BY v DESC NULLS LAST) rk FROM "+scan+") WHERE rk<=2");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"GlobalRank-off candidates changed the final global ranks");
    }
    auto query=make_query("rank",1,false);
    // Native construction remains independent of the optional optimizer.
    // The entry layer supplies a selector; absence conservatively keeps full Window.
    const auto pp_candidates = [](const p::DraftPhysicalPlan &plan) {
        size_t count=0;
        for(const auto &entry:plan.plan().nodes())count+=entry.second->kind()==p::PhysicalNodeKind::WindowGroupLimit;
        return count;
    };
    PhysicalBuildOptions build_options;build_options.buckets=3;
    auto conservative=build_native_physical_query(query,tables,build_options);
    check(pp_candidates(conservative.plan)==0,"bridge applied WindowGroupLimit without a selector");
    bool called=false;
    build_options.window_group_limit_selector=[&](const auto &candidates) {
        called=true;check(!candidates.empty(),"bridge lost proven rank candidates");
        return p::select_window_group_limits(candidates);
    };
    auto chosen=build_native_physical_query(query,tables,build_options);
    check(called && pp_candidates(chosen.plan)==1,"bridge did not apply independent WindowGroupLimit choice");
    for(unsigned field=0;field<4;++field) {
        bool reached=false;
        build_options.window_group_limit_selector=[&](const auto &candidates) {
            reached=true;auto selected=p::select_window_group_limits(candidates);
            check(!selected.empty(),"forged choice fixture lost its native proof");
            if(field==0)selected.front().window+=1000;
            if(field==1)selected.front().function+=1000;
            if(field==2)++selected.front().limit;
            if(field==3)selected.push_back(selected.front());
            return selected;
        };
        bool rejected=false;
        try{(void)build_native_physical_query(query,tables,build_options);}
        catch(const p::InvalidPhysicalPlan &){rejected=true;}
        check(reached && rejected,"bridge trusted an unproven or duplicate WindowGroupLimit selection");
    }
    for(unsigned shape=0;shape<5;++shape) {
        auto bad=shape==4?make_query("rank",1,false,true):query;auto &outer=bad.native_blocks.back();
        const auto rank=bind_column(1,"d",outer.inputs[0].schema,"rk");
        if(shape==0)outer.filter=comparison_expression(">",rank,integer_expression(2));
        if(shape==1)outer.filter=comparison_expression("<=",rank,integer_expression(1001));
        if(shape==2)outer.filter=comparison_expression("<=",rank,integer_expression(0));
        if(shape==3)outer.filter=boolean_expression(ExpressionKind::Or,{outer.filter,comparison_expression("=",rank,integer_expression(7))});
        check(candidate_count(compile_native_query(bad,tables,3))==0,"unsafe/unsupported rank predicate was trimmed");
    }
    for(const std::string op:{"<","="}) {
        auto selected=query;auto &outer=selected.native_blocks.back();const auto rank=bind_column(1,"d",outer.inputs[0].schema,"rk");
        outer.filter=comparison_expression(op,rank,integer_expression(2));
        check(candidate_count(compile_native_query(selected,tables,3))==1,"rank upper-bound predicate not recognized");
    }
    // Empty input keeps a legal conservative plan in both switch states.
    TableDefinition empty({},schema);empty.empty_source=true;TableCatalog no_rows{{"w",empty}};
    for(bool enabled:{false,true}) {
        NativePlanningOptions options;options.optimizer.rules[NativeOptimizerRule::WindowGroupLimit]=enabled;
        const auto plan=compile_native_query(query,no_rows,3,options);
        test::RegisteredCoordinator coordinator(root/(enabled?"window-limit-empty-on":"window-limit-empty-off"),{first.endpoint(),second.endpoint()});
        check(rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(plan).string())+")").empty(),"rank candidates invented empty-input rows");
    }
    std::cout<<"PASS WindowGroupLimit: ranking families, ties/NULL across partitions/chunks, composite/global keys, switches and unsafe-window refusal\n";
}
