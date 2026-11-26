#pragma once
std::vector<Scenario> make_pipeline_global_windows_scenarios(const TableCatalog &tables,const std::string &left,bool positions=false) {
    std::vector<Scenario> scenarios;
    if (!positions) {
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
        if (source == "l") {
            namespace p = physical;
            const auto built = build_native_physical_query(q, tables);
            const auto &plan = built.plan.plan();
            const auto found = std::find_if(plan.nodes().begin(), plan.nodes().end(), [](const auto &entry) {
                const auto *join = dynamic_cast<const p::PartitionedNestedLoopJoinNode *>(entry.second.get());
                return join && join->parameters().type == p::JoinType::Cross;
            });
            check(found != plan.nodes().end(), "whole-frame aggregate Window lost the scalar pairing");
            const auto &join = *found->second;
            const auto &final = plan.node(join.inputs()[1].producer.node);
            check(final.kind() == p::PhysicalNodeKind::FinalAggregate, "whole-frame Window scalar lost its Final phase");
            const auto &partial = plan.node(final.inputs().front().producer.node);
            check(partial.kind() == p::PhysicalNodeKind::PartialAggregate &&
                partial.inputs().front().producer == join.inputs()[0].producer,
                "whole-frame Window phases do not share the same evaluated data input");
        }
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
        if (source == "l" && !ordered) {
            namespace p = physical;
            auto built = build_native_physical_query(q, tables);
            const auto phase_input = [](const p::PhysicalPlan &plan, p::GlobalRankPhase role, size_t input) -> const p::PhysicalNode & {
                for (const auto &entry : plan.nodes()) {
                    const auto *rank = dynamic_cast<const p::GlobalRankNode *>(entry.second.get());
                    if (rank && rank->parameters().role == role)
                        return plan.node(rank->inputs().at(input).producer.node);
                }
                throw std::runtime_error("missing GlobalRank phase");
            };
            const auto &count = phase_input(built.plan.plan(), p::GlobalRankPhase::Prefix, 0);
            const auto &prefix = phase_input(built.plan.plan(), p::GlobalRankPhase::Apply, 1);
            check(dynamic_cast<const p::GlobalRankNode &>(count).parameters().role == p::GlobalRankPhase::Count &&
                dynamic_cast<const p::GlobalRankNode &>(prefix).parameters().role == p::GlobalRankPhase::Prefix,
                "GlobalRank inserted metadata exchanges in Draft PP");
            const auto prepared = p::prepare_physical_plan(std::move(built.plan));
            const auto &gather = phase_input(prepared.plan(), p::GlobalRankPhase::Prefix, 0);
            const auto &broadcast = phase_input(prepared.plan(), p::GlobalRankPhase::Apply, 1);
            check(dynamic_cast<const p::ExchangeNode &>(gather).parameters().mode == p::ExchangeMode::Gather &&
                dynamic_cast<const p::ExchangeNode &>(broadcast).parameters().mode == p::ExchangeMode::Broadcast,
                "GlobalRank preparation did not enforce the metadata read domains");
        }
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
        // ROWS with only k leaves distinct v peers unordered. A new legal
        // Range layout may choose another peer order than the local oracle.
        // Use a complete semantic order before comparing exact row bags.
        w.order={{test::query_column(q,1,"k"),false,false},{test::query_column(q,1,"v"),false,false}};
        w.start=suffix?NativeWindowBoundary::CurrentRow:NativeWindowBoundary::UnboundedPreceding;
        w.end=suffix?NativeWindowBoundary::UnboundedFollowing:NativeWindowBoundary::CurrentRow;
        q.native_blocks[0].windows={w};
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        BoundExpression cast{ExpressionKind::Cast,w.type,true};cast.children={std::make_shared<const BoundExpression>(ref)};
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"w",std::make_shared<const BoundExpression>(cast)}});
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        scenarios.push_back({"global_scan_"+source+(suffix?"_suffix":"_prefix"),q,
            "SELECT k,sum(v) OVER (ORDER BY k,v ROWS BETWEEN "+std::string(suffix?"CURRENT ROW AND UNBOUNDED FOLLOWING":"UNBOUNDED PRECEDING AND CURRENT ROW")+") FROM "+input+(source=="empty"?" WHERE false":"")});
    }
    for (const auto &source : {std::string("l"), std::string("empty"), std::string("allnull")}) {
        for (const auto &function : {std::string("first_value"), std::string("last_value"), std::string("nth_value")}) {
            const std::vector<int64_t> positions = function == "nth_value" ? std::vector<int64_t>{INT64_MIN,-1,0,1,2,999,INT64_MAX} : std::vector<int64_t>{1};
            for (auto position : positions) {
                auto q = test::scan_query_fixture(source, tables.at(source));
                NativeQueryWindow w; w.function = function; w.type = {TypeKind::BigInt};
                w.arguments = {test::query_column(q,1,"v")};
                if (function == "nth_value") w.arguments.push_back(integer_expression(position));
                w.order = {{test::query_column(q,1,"k"),false,false},{test::query_column(q,1,"v"),false,false}};
                w.frame_unit = NativeWindowFrameUnit::Rows;
                w.start = NativeWindowBoundary::UnboundedPreceding;
                w.end = NativeWindowBoundary::UnboundedFollowing;
                q.native_blocks[0].windows = {w};
                BoundExpression ref{ExpressionKind::Scalar,w.type,true}; ref.name = "__cspark_native_window"; ref.integer = 1;
                test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"w",std::make_shared<const BoundExpression>(ref)}});
                const auto input = source == "allnull" ? "(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)" : left;
                auto built = build_native_physical_query(q,tables);
                bool lookup = false;
                for (const auto &entry : built.plan.plan().nodes()) {
                    check(entry.second->kind() != physical::PhysicalNodeKind::Window, "whole-frame value retained a complete Window");
                    lookup = lookup || entry.second->kind() == physical::PhysicalNodeKind::HashPartitionedJoin;
                }
                check(lookup,"whole-frame value did not use the distributed position lookup");
                scenarios.push_back({"global_value_" + source + "_" + function + "_" + std::to_string(position),q,
                    "SELECT k," + function + "(v" + (function == "nth_value" ? "," + std::to_string(position) : "") +
                    ") OVER (ORDER BY k,v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM " + input +
                    (source == "empty" ? " WHERE false" : "")});
                if (position == 1) {
                    NativePlanningOptions off; off.global_windows = false;
                    auto fallback = scenarios.back(); fallback.name = "global_value_off_" + source + "_" + function;
                    fallback.options = off;
                    if (source == "l")
                        fallback.window_fixture = WindowFixture::RejectThenSingleSource;
                    scenarios.push_back(std::move(fallback));
                    if (function == "nth_value") for (const auto &column : {std::string("k"), std::string("v")}) {
                        auto dynamic = q;
                        dynamic.native_blocks[0].windows[0].arguments[1] = test::query_column(dynamic,1,column);
                        scenarios.push_back({"global_value_dynamic_" + source + "_" + column,dynamic,
                            "SELECT k,nth_value(v," + column + ") OVER (ORDER BY k,v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM " +
                            input + (source == "empty" ? " WHERE false" : "")});
                    }
                }
            }
        }
    }
    }
    if (positions) {
    // Offset cumulative frames reuse the same native state scan. Position lookup
    // must retain empty COUNT=0 and NULL aggregates, in rows and peer space.
    for (unsigned variant=0;variant<8;++variant) {
        const bool groups=variant>=4,suffix=variant%2,following=variant%4>=2;
        const auto source=variant==6?std::string("empty"):variant==7?std::string("allnull"):std::string("l");
        auto q=test::scan_query_fixture(source,tables.at(source));
        NativeQueryWindow w;w.function="sum";w.type={TypeKind::Decimal,38,0};w.arguments={test::query_column(q,1,"v")};
        w.order={{test::query_column(q,1,"k"),false,false},{test::query_column(q,1,"v"),false,false}};
        w.frame_unit=groups?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
        w.start=suffix?(following?NativeWindowBoundary::Following:NativeWindowBoundary::Preceding):NativeWindowBoundary::UnboundedPreceding;
        w.end=suffix?NativeWindowBoundary::UnboundedFollowing:(following?NativeWindowBoundary::Following:NativeWindowBoundary::Preceding);
        if(suffix)w.start_offset=variant>=6?uint64_t(INT64_MAX):2;
        else w.end_offset=variant>=6?uint64_t(INT64_MAX):2;
        auto count=w;count.function="count";count.type={TypeKind::BigInt};
        q.native_blocks[0].windows={w,count};
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        BoundExpression cast{ExpressionKind::Cast,w.type,true};cast.children={std::make_shared<const BoundExpression>(ref)};
        auto n=ref;n.integer=2;n.type={TypeKind::BigInt};
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"s",std::make_shared<const BoundExpression>(cast)},{"n",std::make_shared<const BoundExpression>(n)}});
        const auto offset=std::to_string(suffix?w.start_offset:w.end_offset)+(following?" FOLLOWING":" PRECEDING");
        const auto frame=std::string(groups?"GROUPS":"ROWS")+" BETWEEN "+(suffix?offset:"UNBOUNDED PRECEDING")+" AND "+(suffix?"UNBOUNDED FOLLOWING":offset);
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        scenarios.push_back({"global_scan_offset_"+source+"_"+std::to_string(variant),q,
            "SELECT k,sum(v) OVER (ORDER BY k,v "+frame+"),count(v) OVER (ORDER BY k,v "+frame+") FROM "+input+(source=="empty"?" WHERE false":"")});
    }
    for (unsigned variant=0;variant<7;++variant) {
        const bool groups=variant==3 || variant==4;
        auto q=test::scan_query_fixture("l",tables.at("l"));
        NativeQueryWindow w;w.type={TypeKind::BigInt};w.arguments={test::query_column(q,1,"v")};
        w.order={{test::query_column(q,1,"k"),false,false},{test::query_column(q,1,"v"),false,false}};
        w.frame_unit=groups?NativeWindowFrameUnit::Groups:variant==5?NativeWindowFrameUnit::Range:NativeWindowFrameUnit::Rows;
        w.start=variant==1?NativeWindowBoundary::Preceding:variant==2 || variant==6?NativeWindowBoundary::Following:NativeWindowBoundary::UnboundedPreceding;
        w.end=variant==1?NativeWindowBoundary::UnboundedFollowing:variant==2 || variant==6?NativeWindowBoundary::Following:variant==5?NativeWindowBoundary::CurrentRow:NativeWindowBoundary::Preceding;
        if(w.start!=NativeWindowBoundary::UnboundedPreceding)w.start_offset=variant==6?uint64_t(INT64_MAX):2;
        if(w.end!=NativeWindowBoundary::UnboundedFollowing && w.end!=NativeWindowBoundary::CurrentRow)w.end_offset=variant==2?1:variant==6?uint64_t(INT64_MAX):1;
        w.exclusion=variant==1?NativeWindowExclusion::CurrentRow:variant==4?NativeWindowExclusion::Group:variant==5?NativeWindowExclusion::Ties:NativeWindowExclusion::NoOthers;
        std::string frame=std::string(groups?"GROUPS":variant==5?"RANGE":"ROWS")+" BETWEEN "+
            (w.start==NativeWindowBoundary::UnboundedPreceding?"UNBOUNDED PRECEDING":std::to_string(w.start_offset)+(w.start==NativeWindowBoundary::Preceding?" PRECEDING":" FOLLOWING"))+" AND "+
            (w.end==NativeWindowBoundary::UnboundedFollowing?"UNBOUNDED FOLLOWING":w.end==NativeWindowBoundary::CurrentRow?"CURRENT ROW":std::to_string(w.end_offset)+(w.end==NativeWindowBoundary::Preceding?" PRECEDING":" FOLLOWING"));
        if(variant==1)frame+=" EXCLUDE CURRENT ROW";if(variant==4)frame+=" EXCLUDE GROUP";if(variant==5)frame+=" EXCLUDE TIES";
        std::vector<BoundProjection> output{{"k",test::query_column(q,1,"k")}};std::string sql="SELECT k";
        for(const auto &function:{std::string("first_value"),std::string("last_value"),std::string("nth_value")}) {
            auto call=w;call.function=function;
            if(function=="nth_value")call.arguments.push_back(test::query_column(q,1,"k"));
            q.native_blocks[0].windows.push_back(call);
            BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=q.native_blocks[0].windows.size();
            output.push_back({function,std::make_shared<const BoundExpression>(ref)});
            sql+=","+function+"(v"+(function=="nth_value"?",k":"")+") OVER (ORDER BY k,v "+frame+")";
        }
        test::query_outputs(q,output);
        scenarios.push_back({"global_value_framed_"+std::to_string(variant),q,sql+" FROM "+left});
    }
    for (unsigned variant=0;variant<5;++variant) {
        auto q=test::scan_query_fixture(variant==2?"empty":"l",tables.at(variant==2?"empty":"l"));
        NativeQueryWindow w;w.function="ntile";w.type={TypeKind::Integer};w.arguments={test::query_column(q,1,"k")};
        w.order={{test::query_column(q,1,"k"),false,false},{test::query_column(q,1,"v"),false,false}};
        q.native_blocks[0].windows={w};
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"n",std::make_shared<const BoundExpression>(ref)}});
        NativePlanningOptions options;if(variant==3)options.global_windows=false;
        if(variant==1)q.native_blocks[0].windows[0].arguments[0]=test::query_column(q,1,"v");
        if(variant==4) {
            q.native_blocks[0].has_slice=true;q.native_blocks[0].limit=1;
            const auto built=build_native_physical_query(q,tables);
            for(const auto &entry:built.plan.plan().nodes())check(entry.second->kind()!=physical::PhysicalNodeKind::GlobalRank,
                "finite NTILE eagerly validated a potentially unconsumed suffix");
        }
        scenarios.push_back({std::string(variant==3 || variant==4?"global_value_off_ntile_":variant==2?"global_value_ntile_empty_":"global_value_ntile_")+std::to_string(variant),q,
            "SELECT k,ntile("+std::string(variant==1?"v":"k")+") OVER (ORDER BY k,v) FROM "+left+(variant==2?" WHERE false":variant==4?" LIMIT 1":""),false,options});
        if (variant == 3) scenarios.back().window_fixture = WindowFixture::RejectThenSingleSource;
        if (variant == 4) scenarios.back().window_fixture = WindowFixture::SingleSource;
    }
    }
    return scenarios;
}
void verify_global_window_plan(const ExecutionPlan &plan,const std::string &name) {
    const bool rank=name.find("global_rank_")==0;
    const bool bounded=name.find("global_bounded_")==0;
    const bool scan=name.find("global_scan_")==0;
    const bool value=name.find("global_value_")==0;
    const bool value_off=name.find("global_value_off_")==0;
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
                decoded.rank->functions[0].kind=decoded.rank->functions[0].kind==NativeRankKind::DenseRank?NativeRankKind::RowNumber:NativeRankKind::DenseRank;
                bool rejected=false;try{(void)restore_native_task_plan(receiver,decoded);}catch(const std::exception &){rejected=true;}
                check(rejected,"Worker accepted forged rank formula");
            }
        }
    }
    if(name.find("global_framed_rank_")==0) {
        if(name.find("empty")==std::string::npos)check(phases==4,"finite-frame ranking lost its proven GlobalRank path");
    }
    else if(!value_off && name.find("empty")==std::string::npos)check(value?phases>=4:(scan?state_windows==2:(bounded?phases>=8:(rank?phases==4:partials>0))),"global Window silently fell back to complete raw input");
    if(name.find("global_value_tail_")==0 && name.find("empty")==std::string::npos)
        check(state_windows>=2,"tail aggregate silently retained a complete raw input");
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

std::vector<Scenario> make_pipeline_global_window_halo_scenarios(const TableCatalog &tables,const std::string &left) {
    std::vector<Scenario> result;
    for(unsigned variant=0;variant<16;++variant) {
        const bool range=variant>=8,groups=!range && variant%2,off=variant==6 || variant==14;
        const bool finite=variant==7 || variant==15,empty=variant==5 || variant==13;
        auto q=test::scan_query_fixture(empty?"empty":"l",tables.at(empty?"empty":"l"));
        NativeQueryWindow w;w.function="count_star";w.type={TypeKind::BigInt};
        w.frame_unit=range?NativeWindowFrameUnit::Range:groups?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
        w.start=NativeWindowBoundary::Preceding;w.end=NativeWindowBoundary::Following;
        auto key=test::query_column(q,1,"k");
        w.order={{key,variant%4==1,variant%4>=2}};
        if(!range && !groups)w.order.push_back({test::query_column(q,1,"v"),false,false});
        const auto literal=[](int64_t n){BoundExpression e{ExpressionKind::Integer,{TypeKind::BigInt},false};e.integer=n;return std::make_shared<const BoundExpression>(e);};
        if(range) {w.start_expression=literal(variant==12?0:2);w.end_expression=literal(1);}
        else {
            BoundExpression coalesce{ExpressionKind::Coalesce,{TypeKind::BigInt},false};coalesce.children={key,literal(0)};
            w.start_expression=std::make_shared<const BoundExpression>(coalesce);
            w.end_expression=groups?key:std::make_shared<const BoundExpression>(coalesce);
        }
        if(variant==2 || variant==10)w.exclusion=NativeWindowExclusion::CurrentRow;
        if(variant==3 || variant==11)w.exclusion=NativeWindowExclusion::Ties;
        std::string ordering="k"+std::string(variant%4==1?" DESC":" ASC")+(variant%4>=2?" NULLS FIRST":" NULLS LAST")+(!range && !groups?",v":"");
        std::string frame=std::string(range?"RANGE":groups?"GROUPS":"ROWS")+" BETWEEN "+
            (range?variant==12?"0":"2":"coalesce(k,0)")+" PRECEDING AND "+(range?"1":groups?"k":"coalesce(k,0)")+" FOLLOWING"+
            (w.exclusion==NativeWindowExclusion::CurrentRow?" EXCLUDE CURRENT ROW":w.exclusion==NativeWindowExclusion::Ties?" EXCLUDE TIES":"");
        q.native_blocks[0].windows={w};
        std::vector<BoundProjection> output{{"k",key}};
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        output.push_back({"n",std::make_shared<const BoundExpression>(ref)});
        // k is constant within peers, so the oracle is deterministic even when
        // the payload contains duplicates and no secondary order is legal.
        auto value=w;value.function="nth_value";value.arguments={key,literal(2)};
        q.native_blocks[0].windows.push_back(value);ref.integer=2;output.push_back({"v",std::make_shared<const BoundExpression>(ref)});
        test::query_outputs(q,output);
        NativePlanningOptions options;if(off)options.global_windows=false;
        if(finite){q.native_blocks[0].has_slice=true;q.native_blocks[0].limit=1;}
        if(off || finite) {
            PhysicalBuildOptions physical_options;physical_options.buckets=3;physical_options.global_windows=options.global_windows;
            const auto built=build_native_physical_query(q,tables,physical_options);
            for(const auto &entry:built.plan.plan().nodes())check(entry.second->kind()!=physical::PhysicalNodeKind::GlobalRank,
                "finite/disabled halo moved frame evaluation");
        }
        result.push_back({std::string(off || finite?"global_value_off_halo_":"global_value_halo_")+std::to_string(variant),q,
            "SELECT k,count(*) OVER (ORDER BY "+ordering+" "+frame+"),nth_value(k,2) OVER (ORDER BY "+ordering+" "+frame+") FROM "+left+
            (empty?" WHERE false":"")+(finite?" LIMIT 1":""),false,options});
        if (off) result.back().window_fixture = WindowFixture::RejectThenSingleSource;
        if (finite) result.back().window_fixture = WindowFixture::SingleSource;
    }
    for(unsigned variant=0;variant<4;++variant) {
        auto failure=result[variant==2?1:variant==3?8:0];
        auto &block=failure.query.native_blocks[0];
        BoundExpression minus{ExpressionKind::Integer,{TypeKind::BigInt},false};minus.integer=-1;
        auto negative=std::make_shared<const BoundExpression>(minus);
        auto offset=test::query_column(failure.query,1,"k");
        if(variant==1 || variant==2) {
            BoundExpression coalesce{ExpressionKind::Coalesce,{TypeKind::BigInt},false};coalesce.children={offset,negative};
            offset=std::make_shared<const BoundExpression>(coalesce);
        }
        for(auto &w:block.windows)w.start_expression=variant==3?negative:offset;
        failure.name="global_value_halo_error_"+std::to_string(variant);
        failure.expected_error=variant==0?"expression cannot be NULL":variant==1?"cannot be negative":variant==2?"Invalid GROUPS":"Invalid RANGE";
        const std::string old=variant==3?"2 PRECEDING": "coalesce(k,0) PRECEDING";
        const std::string replacement=variant==3?"-1 PRECEDING":variant==0?"k PRECEDING":"coalesce(k,-1) PRECEDING";
        size_t at=0;while((at=failure.expected.find(old,at))!=std::string::npos){failure.expected.replace(at,old.size(),replacement);at+=replacement.size();}
        result.push_back(std::move(failure));
    }
    for(const auto &function:{std::string("row_number"),std::string("lag")}) {
        auto mixed=result[8];auto &call=mixed.query.native_blocks[0].windows[1];
        call.function=function;call.arguments.clear();std::string sql=function+"()";
        if(function=="lag") {
            BoundExpression four{ExpressionKind::Integer,{TypeKind::BigInt},false};four.integer=4;
            call.arguments={test::query_column(mixed.query,1,"k"),std::make_shared<const BoundExpression>(four)};
            sql="lag(k,4)";
        }
        const auto at=mixed.expected.find("nth_value(k,2)");mixed.expected.replace(at,std::string("nth_value(k,2)").size(),sql);
        mixed.name="global_value_off_halo_mixed_"+function;
        mixed.window_fixture = WindowFixture::SingleSource;
        PhysicalBuildOptions options;options.buckets=3;
        const auto built=build_native_physical_query(mixed.query,tables,options);
        for(const auto &entry:built.plan.plan().nodes())check(entry.second->kind()!=physical::PhysicalNodeKind::GlobalRank,
            "mixed RANGE group moved an unproven frame evaluation");
        result.push_back(std::move(mixed));
    }
    return result;
}

std::vector<Scenario> make_pipeline_global_window_tail_scenarios(const TableCatalog &tables,const std::string &left,bool range) {
    std::vector<Scenario> result;
    for(unsigned variant=0;variant<12;++variant) {
        const bool suffix=variant%2,groups=!range && variant%4>=2,following=variant%4>=2;
        const bool off=variant==10,finite=variant==11,empty=variant==8;
        const auto source=empty?std::string("empty"):variant==9?std::string("allnull"):std::string("l");
        auto q=test::scan_query_fixture(source,tables.at(source));
        const auto literal=[](int64_t n){BoundExpression e{ExpressionKind::Integer,{TypeKind::BigInt},false};e.integer=n;return std::make_shared<const BoundExpression>(e);};
        NativeQueryWindow w;w.function="count";w.type={TypeKind::BigInt};w.arguments={test::query_column(q,1,"v")};
        w.frame_unit=range?NativeWindowFrameUnit::Range:groups?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
        w.start=suffix?(following?NativeWindowBoundary::Following:NativeWindowBoundary::Preceding):NativeWindowBoundary::UnboundedPreceding;
        w.end=suffix?NativeWindowBoundary::UnboundedFollowing:(following?NativeWindowBoundary::Following:NativeWindowBoundary::Preceding);
        w.order={{test::query_column(q,1,"k"),variant==4 || variant==5,variant%3==0}};
        if(!range && !groups)w.order.push_back({test::query_column(q,1,"v"),false,false});
        std::string offset;
        Expression value;
        if(range){value=literal(variant==6 || variant==7?99999:2);offset=variant==6 || variant==7?"99999":"2";}
        else {
            BoundExpression coalesce{ExpressionKind::Coalesce,{TypeKind::BigInt},false};
            coalesce.children={test::query_column(q,1,"k"),literal(variant==4 || variant==5?INT64_MAX:0)};
            value=groups?test::query_column(q,1,"k"):std::make_shared<const BoundExpression>(coalesce);
            offset=groups?"k":variant==4 || variant==5?"coalesce(k,9223372036854775807)":"coalesce(k,0)";
        }
        (suffix?w.start_expression:w.end_expression)=value;
        const auto ordering="k"+std::string(variant==4 || variant==5?" DESC":" ASC")+
            (variant%3==0?" NULLS FIRST":" NULLS LAST")+(!range && !groups?",v":"");
        const auto endpoint=offset+(following?" FOLLOWING":" PRECEDING");
        const auto frame=std::string(range?"RANGE":groups?"GROUPS":"ROWS")+" BETWEEN "+
            (suffix?endpoint:"UNBOUNDED PRECEDING")+" AND "+(suffix?"UNBOUNDED FOLLOWING":endpoint);
        // Aggregate and value calls share the SQL specification but require
        // distinct distributed strategies. Their public output order must survive.
        auto nth=w;nth.function="nth_value";nth.arguments={test::query_column(q,1,"k"),literal(2)};
        q.native_blocks[0].windows={w,nth};
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        auto second=ref;second.integer=2;
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"n",std::make_shared<const BoundExpression>(ref)},
            {"v",std::make_shared<const BoundExpression>(second)}});
        NativePlanningOptions options;if(off)options.global_windows=false;
        if(finite){q.native_blocks[0].has_slice=true;q.native_blocks[0].limit=1;}
        const auto input=source=="allnull"?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        result.push_back({std::string(off || finite?"global_value_off_tail_":"global_value_tail_")+(range?"range_":"dynamic_")+std::to_string(variant)+(empty?"_empty":""),q,
            "SELECT k,count(v) OVER (ORDER BY "+ordering+" "+frame+"),nth_value(k,2) OVER (ORDER BY "+ordering+" "+frame+") FROM "+
            input+(empty?" WHERE false":"")+(finite?" LIMIT 1":""),false,options});
        if (off) result.back().window_fixture = WindowFixture::RejectThenSingleSource;
        if (finite) result.back().window_fixture = WindowFixture::SingleSource;
    }
    for(unsigned variant=0;variant<2;++variant) {
        auto failure=result[0];
        BoundExpression minus{ExpressionKind::Integer,{TypeKind::BigInt},false};minus.integer=-1;
        Expression offset=std::make_shared<const BoundExpression>(minus);
        if(!range) {
            auto key=test::query_column(failure.query,1,"k");
            if(!variant)offset=key;
            else {BoundExpression coalesce{ExpressionKind::Coalesce,{TypeKind::BigInt},false};coalesce.children={key,offset};offset=std::make_shared<const BoundExpression>(coalesce);}
        }
        for(auto &w:failure.query.native_blocks[0].windows)w.end_expression=offset;
        if(range) {
            failure.query.native_blocks[0].filter=comparison_expression("=",test::query_column(failure.query,1,"k"),integer_expression(4));
            failure.expected+=" WHERE k=4";
        } else {
            BoundExpression only_null{ExpressionKind::IsNull,{TypeKind::Boolean},false};
            only_null.children={test::query_column(failure.query,1,"k")};
            failure.query.native_blocks[0].filter=std::make_shared<const BoundExpression>(only_null);
            failure.expected+=" WHERE k IS NULL";
        }
        failure.name=std::string("global_value_tail_error_")+(range?"range_":"dynamic_")+std::to_string(variant);
        failure.expected_error=range?"Invalid RANGE":variant?"cannot be negative":"expression cannot be NULL";
        const std::string old=range?"2 PRECEDING":"coalesce(k,0) PRECEDING";
        const std::string replacement=range?"-1 PRECEDING":variant?"coalesce(k,-1) PRECEDING":"k PRECEDING";
        size_t at=0;while((at=failure.expected.find(old,at))!=std::string::npos){failure.expected.replace(at,old.size(),replacement);at+=replacement.size();}
        if(range && variant) {
            failure.query.native_blocks[0].has_slice=true;failure.query.native_blocks[0].limit=0;
            failure.expected+=" LIMIT 0";failure.expected_error.clear();failure.name="global_value_off_tail_range_zero";
        }
        result.push_back(std::move(failure));
    }
    return result;
}

// Coverage is registered for the next validation batch; implementation-only
// work may add these scenarios without executing the runner.
std::vector<Scenario> make_pipeline_global_window_state_frame_scenarios(const TableCatalog &tables,
        const std::string &left,bool ordered) {
    std::vector<Scenario> result;
    const unsigned variants=ordered?7:14;
    for(unsigned variant=0;variant<variants;++variant) {
        const bool empty=ordered?variant==2:variant==11;
        const bool allnull=ordered?variant==3:variant==10;
        const bool off=ordered?variant==4:variant==12;
        const bool finite=ordered?variant==6:variant==13;
        const auto source=empty?std::string("empty"):allnull?std::string("allnull"):std::string("l");
        auto q=test::scan_query_fixture(source,tables.at(source));
        NativeQueryWindow w;w.function="sum";
        w.type=ordered?DataType{TypeKind::Double}:DataType{TypeKind::Decimal,38,0};
        w.arguments={ordered?cast_expression(test::query_column(q,1,"v"),{TypeKind::Double}):test::query_column(q,1,"v")};
        const unsigned mode=variant/3;
        const bool suffix=!ordered && mode==1,whole=ordered || mode==2;
        w.frame_unit=!ordered && (mode==1 || mode>=3)?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
        w.order={{test::query_column(q,1,"k"),ordered && variant==1,false}};
        if(ordered || w.frame_unit==NativeWindowFrameUnit::Rows)w.order.push_back({test::query_column(q,1,"v"),false,false});
        w.start=suffix?NativeWindowBoundary::CurrentRow:NativeWindowBoundary::UnboundedPreceding;
        w.end=whole || suffix?NativeWindowBoundary::UnboundedFollowing:mode>=3?NativeWindowBoundary::Following:NativeWindowBoundary::CurrentRow;
        if(w.end==NativeWindowBoundary::Following)w.end_offset=2;
        if(!ordered)w.exclusion=variant%3==0?NativeWindowExclusion::CurrentRow:
            variant%3==1?NativeWindowExclusion::Group:NativeWindowExclusion::Ties;
        const auto order="k"+std::string(ordered && variant==1?" DESC":"")+((ordered || w.frame_unit==NativeWindowFrameUnit::Rows)?",v":"");
        const auto frame=std::string(w.frame_unit==NativeWindowFrameUnit::Groups?"GROUPS":"ROWS")+" BETWEEN "+
            (suffix?"CURRENT ROW":"UNBOUNDED PRECEDING")+" AND "+(whole || suffix?"UNBOUNDED FOLLOWING":mode>=3?"2 FOLLOWING":"CURRENT ROW")+
            (ordered?"":w.exclusion==NativeWindowExclusion::CurrentRow?" EXCLUDE CURRENT ROW":
                w.exclusion==NativeWindowExclusion::Group?" EXCLUDE GROUP":" EXCLUDE TIES");
        q.native_blocks[0].windows={w};
        auto second=w;second.function=ordered?"avg":"count";second.type=ordered?DataType{TypeKind::Double}:DataType{TypeKind::BigInt};
        q.native_blocks[0].windows.push_back(second);
        BoundExpression ref{ExpressionKind::Scalar,w.type,true};ref.name="__cspark_native_window";ref.integer=1;
        Expression value=std::make_shared<const BoundExpression>(ref);
        if(!ordered) {
            // The annotation is the public result type, not SUM(BIGINT)'s
            // inferred HUGEINT. An identity-eliding helper would lose this cast.
            BoundExpression cast{ExpressionKind::Cast,w.type,true};cast.children={value};
            value=std::make_shared<const BoundExpression>(cast);
        }
        auto other=ref;other.integer=2;other.type=second.type;other.nullable=ordered;
        test::query_outputs(q,{{"k",test::query_column(q,1,"k")},{"s",value},{"n",std::make_shared<const BoundExpression>(other)}});
        NativePlanningOptions options;if(off)options.global_windows=false;
        if(ordered && variant==5)options.state_aggregates=false;
        if(finite){q.native_blocks[0].has_slice=true;q.native_blocks[0].limit=1;}
        const auto input=allnull?"(VALUES (1::BIGINT,NULL::BIGINT),(2::BIGINT,NULL::BIGINT)) t(k,v)":left;
        result.push_back({std::string(off || finite || (ordered && variant==5)?"global_value_off_state_":"global_value_tail_state_")+
            (ordered?"ordered_":"exclude_")+std::to_string(variant)+(empty?"_empty":""),q,
            "SELECT k,"+std::string(ordered?"":"CAST(")+"sum("+std::string(ordered?"v::DOUBLE":"v")+") OVER (ORDER BY "+order+" "+frame+")"+
            (ordered?"": " AS DECIMAL(38,0))")+","+
            (ordered?"avg(v::DOUBLE)":"count(v)")+" OVER (ORDER BY "+order+" "+frame+") FROM "+input+
            (empty?" WHERE false":"")+(finite?" LIMIT 1":""),false,options});
        if (off) result.back().window_fixture = WindowFixture::RejectThenSingleSource;
        if (finite || (ordered && variant == 5)) result.back().window_fixture = WindowFixture::SingleSource;
    }
    return result;
}
