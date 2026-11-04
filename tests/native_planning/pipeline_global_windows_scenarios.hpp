#pragma once
std::vector<Scenario> make_pipeline_global_windows_scenarios(const TableCatalog &tables,const std::string &left) {
    std::vector<Scenario> scenarios;
    for(const auto &source:{std::string("l"),std::string("empty"),std::string("allnull")}) {
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        auto q=test::scan_query_fixture(source,tables.at(source));
        NativeQueryWindow count;count.function="count_star";count.type={};count.end=NativeWindowBoundary::UnboundedFollowing;
        NativeQueryWindow sum;sum.function="sum";sum.type={TypeKind::Decimal,38,0};sum.arguments={test::query_column(q,1,"v")};sum.end=NativeWindowBoundary::UnboundedFollowing;
        // Both calls use the same full frame and the same evaluated input.
        q.native_blocks[0].windows={count,sum};
        BoundExpression n{ExpressionKind::Scalar,{},true};n.name="__cspark_native_window";n.integer=1;
        auto total=n;total.integer=2;total.type={TypeKind::Decimal,38,0};
        BoundExpression total_cast{ExpressionKind::Cast,total.type,true};total_cast.children={std::make_shared<const BoundExpression>(total)};
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"n",std::make_shared<const BoundExpression>(n)},{"total",std::make_shared<const BoundExpression>(total_cast)}});
        scenarios.push_back({"global_aggregate_"+source,q,"SELECT k,count(*) OVER (),sum(v) OVER () FROM "+input+(source=="empty"?" WHERE false":"")});
    }
    for(const auto &source:{std::string("l"),std::string("empty"),std::string("allnull")})for(bool ordered:{false,true}) {
        auto q=test::scan_query_fixture(source,tables.at(source));
        std::vector<BoundProjection> outputs{{"k",test::query_column(q,1,"k")},{"v",test::query_column(q,1,"v")}};
        std::string sql="SELECT k,v";
        const std::vector<std::string> functions=ordered?std::vector<std::string>{"row_number","rank","dense_rank","percent_rank","cume_dist","ntile"}:std::vector<std::string>{"rank","dense_rank","percent_rank","cume_dist"};
        for(const auto &name:functions) {
            NativeQueryWindow w;w.function=name;w.type={(name=="percent_rank" || name=="cume_dist")?TypeKind::Double:TypeKind::BigInt};
            if(ordered)w.order={{test::query_column(q,1,"v"),true,true},{test::query_column(q,1,"k"),false,false}};
            if(name=="ntile"){w.type={TypeKind::Integer};w.arguments={integer_expression(3)};}
            q.native_blocks[0].windows.push_back(w);
            BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=q.native_blocks[0].windows.size();
            outputs.push_back({name,std::make_shared<const BoundExpression>(ref)});
            sql+=","+name+"("+(name=="ntile"?"3":"")+") OVER ("+(ordered?"ORDER BY v DESC NULLS FIRST,k ASC NULLS LAST":"")+")";
        }
        test::query_outputs(q,outputs);
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        scenarios.push_back({std::string("global_rank_")+source+(ordered?"_ordered":"_unordered"),q,sql+" FROM "+input+(source=="empty"?" WHERE false":"")});
    }
    for(const auto &source:{std::string("l"),std::string("empty"),std::string("allnull")}) {
        auto q=test::scan_query_fixture(source,tables.at(source));
        std::vector<BoundProjection> outputs{{"k",test::query_column(q,1,"k")},{"v",test::query_column(q,1,"v")}};
        std::string sql="SELECT k,v";
        for(const auto &name:{std::string("rank"),std::string("dense_rank"),std::string("percent_rank"),std::string("cume_dist")}) {
            NativeQueryWindow w;w.function=name;
            w.type={(name=="percent_rank" || name=="cume_dist")?TypeKind::Double:TypeKind::BigInt};
            // Peers, duplicates and NULLs must survive the finite-frame syntax.
            w.order={{test::query_column(q,1,"v"),false,false}};
            w.frame_unit=NativeWindowFrameUnit::Rows;
            w.start=NativeWindowBoundary::Preceding;w.start_offset=1;
            w.end=NativeWindowBoundary::Following;w.end_offset=1;
            q.native_blocks[0].windows.push_back(w);
            BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=q.native_blocks[0].windows.size();
            outputs.push_back({name,std::make_shared<const BoundExpression>(ref)});
            sql+=","+name+"() OVER (ORDER BY v ASC NULLS LAST ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
        }
        test::query_outputs(q,outputs);
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        scenarios.push_back({"global_framed_rank_"+source,q,sql+" FROM "+input+(source=="empty"?" WHERE false":"")});
    }
    for(const auto &source:{std::string("l"),std::string("empty"),std::string("allnull")}) {
        for(const auto &function:{std::string("sum"),std::string("first_value"),std::string("lag"),std::string("lead")}) {
            auto q=test::scan_query_fixture(source,tables.at(source));
            NativeQueryWindow w;w.function=function;
            w.type=function=="sum"?DataType{TypeKind::Decimal,38,0}:DataType{TypeKind::BigInt};
            w.arguments={test::query_column(q,1,"v")};
            w.order={{test::query_column(q,1,"v"),true,true},{test::query_column(q,1,"k"),false,false}};
            w.frame_unit=NativeWindowFrameUnit::Rows;
            w.start=NativeWindowBoundary::Preceding;w.start_offset=2;
            w.end=NativeWindowBoundary::Following;w.end_offset=1;
            if(function=="lag" || function=="lead")w.arguments.push_back(integer_expression(2));
            q.native_blocks[0].windows={w};
            BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
            Expression value=std::make_shared<const BoundExpression>(ref);
            if(function=="sum") {
                BoundExpression cast{ExpressionKind::Cast,w.type,true};cast.children={value};
                value=std::make_shared<const BoundExpression>(cast);
            }
            test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"v",test::query_column(q,1,"v")},{"w",value}});
            const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
            scenarios.push_back({"global_bounded_"+source+"_"+function,q,
                "SELECT k,v,"+function+"(v"+((function=="lag" || function=="lead")?",2":"")+") OVER (ORDER BY v DESC NULLS FIRST,k ASC NULLS LAST ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) FROM "+input+(source=="empty"?" WHERE false":"")});
        }
    }
    for(const auto &source:{std::string("l"),std::string("empty"),std::string("allnull")})for(bool suffix:{false,true}) {
        auto q=test::scan_query_fixture(source,tables.at(source));
        NativeQueryWindow w;w.function="sum";w.type={TypeKind::Decimal,38,0};w.arguments={test::query_column(q,1,"v")};
        w.order={{test::query_column(q,1,"k"),false,false}};
        w.start=suffix?NativeWindowBoundary::CurrentRow:NativeWindowBoundary::UnboundedPreceding;
        w.end=suffix?NativeWindowBoundary::UnboundedFollowing:NativeWindowBoundary::CurrentRow;
        q.native_blocks[0].windows={w};
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        BoundExpression cast{ExpressionKind::Cast,w.type,true};cast.children={std::make_shared<const BoundExpression>(ref)};
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"w",std::make_shared<const BoundExpression>(cast)}});
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        scenarios.push_back({"global_scan_"+source+(suffix?"_suffix":"_prefix"),q,
            "SELECT k,sum(v) OVER (ORDER BY k ROWS BETWEEN "+std::string(suffix?"CURRENT ROW AND UNBOUNDED FOLLOWING":"UNBOUNDED PRECEDING AND CURRENT ROW")+") FROM "+input+(source=="empty"?" WHERE false":"")});
    }
    return scenarios;
}
void verify_global_window_plan(const ExecutionPlan &plan,const std::string &name) {
    const bool rank=name.find("global_rank_")==0;
    const bool bounded=name.find("global_bounded_")==0;
    const bool scan=name.find("global_scan_")==0;
    size_t phases=0, partials=0, state_windows=0;
    const auto expanded=expand_native_execution_regions_for_validation(plan);
    for(const auto &stage:expanded.stages) {
        if(stage.native_fragment && stage.native_fragment->format_version==49) {
            ++state_windows;auto fragment=*stage.native_fragment;
            check(native_task_protocol(fragment)==60,"state Window capability gate");
            duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
            (void)restore_native_task_plan(receiver,fragment);
            fragment.format_version=12;
            bool rejected=false;try{(void)restore_native_task_plan(receiver,fragment);}catch(const std::exception &){rejected=true;}
            check(rejected,"state Window accepted downgraded capability");
        }
        partials+=stage.native_fragment && stage.native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate;
        if(stage.native_fragment && stage.native_fragment->rank){++phases;
            auto decoded=*stage.native_fragment;
            check(native_task_protocol(decoded)>=58,"global ranking lacks Worker capability gate");
            duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
            (void)restore_native_task_plan(receiver,decoded);
            if(decoded.rank->role==NativeRankRole::Apply) {
                decoded.rank->functions[0].kind=NativeRankKind::DenseRank;
                bool rejected=false;try{(void)restore_native_task_plan(receiver,decoded);}catch(const std::exception &){rejected=true;}
                check(rejected,"Worker accepted forged rank formula");
            }
        }
    }
    if(name.find("global_framed_rank_")==0)check(phases==0,"finite-frame ranking entered a distributed ranking rewrite");
    else if(name.find("empty")==std::string::npos)check(scan?state_windows==2:(bounded?phases>=8:(rank?phases==4:partials>0)),"global Window silently fell back to complete raw input");
    if(rank && phases==4) {
        const auto phase=[](auto &value,NativeRankRole role)->auto & {
            const auto found=std::find_if(value.stages.begin(),value.stages.end(),[&](const auto &s){return s.native_fragment && s.native_fragment->rank && s.native_fragment->rank->role==role;});
            check(found!=value.stages.end(),"GlobalRank phase missing");return *found;
        };
        const auto reject=[&](const auto &change){auto bad=plan;change(bad);bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}check(rejected,"GlobalRank accepted inconsistent phase provenance");};
        reject([&](auto &bad){auto &prefix=phase(bad,NativeRankRole::Prefix);prefix.tasks[0].input_ports[0].inputs.pop_back();});
        reject([&](auto &bad){auto &prefix=phase(bad,NativeRankRole::Prefix);++prefix.native_fragment->rank->data_columns;});
        reject([&](auto &bad){auto &apply=phase(bad,NativeRankRole::Apply);apply.tasks.pop_back();});
        if(phase(plan,NativeRankRole::Count).tasks.size()>1)reject([&](auto &bad){auto &count=phase(bad,NativeRankRole::Count);count.tasks[0].inputs[0].producer=count.tasks[1].inputs[0].producer;});
        if(!phase(plan,NativeRankRole::Local).native_fragment->rank->keys.empty())reject([&](auto &bad){auto &local=phase(bad,NativeRankRole::Local);local.native_fragment->rank->keys[0].descending=!local.native_fragment->rank->keys[0].descending;});
    }

}
