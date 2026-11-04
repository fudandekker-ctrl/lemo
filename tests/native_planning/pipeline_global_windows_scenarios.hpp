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
    return scenarios;
}
void verify_global_window_plan(const ExecutionPlan &plan,const std::string &name) {
    const bool rank=name.find("global_rank_")==0;
    size_t phases=0, partials=0;
    const auto expanded=expand_native_execution_regions_for_validation(plan);
    for(const auto &stage:expanded.stages) {
        partials+=stage.native_fragment && stage.native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate;
        if(stage.native_fragment && stage.native_fragment->rank){++phases;
            auto decoded=*stage.native_fragment;
            check(native_task_protocol(decoded)>=57,"global ranking lacks Worker capability gate");
            duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
            (void)restore_native_task_plan(receiver,decoded);
            if(decoded.rank->role==NativeRankRole::Apply) {
                decoded.rank->functions[0].kind=NativeRankKind::DenseRank;
                bool rejected=false;try{(void)restore_native_task_plan(receiver,decoded);}catch(const std::exception &){rejected=true;}
                check(rejected,"Worker accepted forged rank formula");
            }
        }
    }
    if(name.find("empty")==std::string::npos)check(rank?phases==4:partials>0,"global Window silently fell back to complete raw input");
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
