#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
// A grouped consumer can use an upstream Join's already proved bucket domain.
void verify_aggregate_consumer_hash_reuse(const TableCatalog &tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    for(bool states:{false,true})for(bool computed:{false,true}) {
        auto query=test::join_query_fixture(tables,"l","r");
        query.native_query_version=20;
        test::query_outputs(query,{{"key_alias",test::query_column(query,1,"k")}});
        query.native_blocks.front().parent=2;
        const auto inner_schema=query.native_blocks.front().output_schema;
        NativeQueryBlock outer;outer.inputs={{0,1,"j",inner_schema}};
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}}};outer.join_root=1;
        const auto key=bind_column(1,"j",inner_schema,"key_alias");
        const auto group=computed?arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)):key;
        outer.aggregation=true;outer.groups={group};outer.aggregates={{"count_star",{}, {}}};
        outer.projections={{"g",group},{"n",test::aggregate_reference({},1,false)}};
        outer.output_schema={{1,"g",{},true},{2,"n",{},false}};
        query.native_blocks.push_back(outer);query.native_root=2;
        const auto right="read_parquet("+sql_string(tables.at("r").files.front().string())+")";
        const auto sql="SELECT "+std::string(computed?"l.k+1":"l.k")+",count(*) FROM "+left+" l JOIN "+right+" r ON l.k=r.k GROUP BY 1";
        auto expected=rows(db,sql);std::sort(expected.begin(),expected.end());
        size_t baseline=0;
        for(bool enabled:{false,true}) {
            NativePlanningOptions options;options.auto_broadcast=false;options.state_aggregates=states;
            options.reuse_hash_partitioning=enabled;options.exchange_reuse=false;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t exchanges=0;for(const auto &stage:plan.stages)exchanges+=stage.exchanges.size();
            if(!enabled)baseline=exchanges;
            else if(computed)check(exchanges==baseline,"computed grouping key reused an unrelated Hash domain");
            else check(exchanges<baseline,"same-key aggregate consumer retained a redundant Exchange");
            const auto label="aggregate-consumer-"+std::to_string(states)+"-"+std::to_string(computed)+"-"+std::to_string(enabled);
            const auto persisted=decode_plan(encode_plan(plan,label),label);
            test::RegisteredCoordinator coordinator(root/label,{first.endpoint(),second.endpoint()});
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
            std::sort(actual.begin(),actual.end());check(actual==expected,"aggregate consumer reuse changed group counts");
        }
    }
}

// Ordinary one-key aggregate output can feed the same-key Hash Join directly.
void verify_aggregate_hash_reuse(const TableCatalog &tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    namespace p=physical;
    verify_aggregate_consumer_hash_reuse(tables,root,first,second,db,left);
    for(bool states:{false,true}) for(unsigned shape=0;shape<3;++shape) {
        const bool aliases=shape==1,computed=shape==2;
        auto query=test::join_query_fixture(tables,"l","r",NativeJoinKind::Inner,aliases);
        auto joined=query.native_blocks.front();
        auto aggregate=test::scan_query_fixture("l",tables.at("l")).native_blocks.front();
        const auto key=bind_column(1,aggregate.inputs.front().alias,aggregate.inputs.front().schema,"k");
        aggregate.aggregation=true;aggregate.groups={key};aggregate.aggregates={{"count_star",{}, {}}};
        const std::string name=aliases?"renamed_key":"k";
        aggregate.projections={{name,key},{"n",test::aggregate_reference({},1,false)}};
        aggregate.output_schema={{1,name,{},true},{2,"n",{},false}};
        joined.inputs.front()={0,1,"g",aggregate.output_schema};
        const auto group_key=bind_column(1,"g",aggregate.output_schema,name);
        const auto count=bind_column(1,"g",aggregate.output_schema,"n");
        const auto right_key=bind_column(2,joined.inputs[1].alias,joined.inputs[1].schema,"k");
        const auto value=bind_column(2,joined.inputs[1].alias,joined.inputs[1].schema,"v");
        const auto join_key=computed?arithmetic_expression(ExpressionKind::Add,group_key,integer_expression(1)):group_key;
        joined.joins.back().condition=test::join_key_fixture(join_key,right_key,aliases);
        joined.projections={{"k",group_key},{"n",count},{"v",value}};
        joined.output_schema={{1,"k",{},true},{2,"n",{},false},{3,"v",{},true}};
        query.native_blocks={aggregate,joined};query.native_root=2;
        const auto right="read_parquet("+sql_string(tables.at("r").files.front().string())+")";
        const auto sql="SELECT g.k,g.n,r.v FROM (SELECT k,count(*) n FROM "+left+" GROUP BY k) g JOIN "+right+
            " r ON "+std::string(computed?"g.k+1":"g.k")+(aliases?" IS NOT DISTINCT FROM ":"=")+"r.k";
        auto expected=rows(db,sql);std::sort(expected.begin(),expected.end());
        size_t previous_exchanges=0;
        for(bool enabled:{false,true}) {
            NativePlanningOptions options;options.auto_broadcast=false;options.state_aggregates=states;
            options.reuse_hash_partitioning=enabled;options.exchange_reuse=false;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            const auto proof=expand_native_execution_regions_for_validation(plan);
            size_t exchanges=0;bool lineage=false;
            for(const auto &stage:plan.stages)exchanges+=stage.exchanges.size();
            for(const auto &stage:proof.stages)lineage|=stage.native_fragment->format_version==54;
            if(!enabled)previous_exchanges=exchanges;
            else if(computed) check(exchanges==previous_exchanges && !lineage,"computed Join key incorrectly inherited aggregate Hash");
            else check(exchanges+1==previous_exchanges && lineage,"aggregate output retained a redundant Hash Exchange");
            check(enabled || !lineage,"disabled reuse emitted aggregate lineage");
            const auto label="aggregate-hash-"+std::to_string(states)+"-"+std::to_string(shape)+"-"+std::to_string(enabled);
            test::RegisteredCoordinator coordinator(root/label,{first.endpoint(),second.endpoint()});
            const auto output=coordinator.execute(plan);
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");std::sort(actual.begin(),actual.end());
            check(actual==expected,"aggregate Hash reuse changed NULL/duplicate/alias result");
            if(enabled && !computed) {
                const auto found=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==54;});
                check(found!=proof.stages.end(),"missing aggregate proof stage");
                const auto &fragment=*found->native_fragment;
                check(native_task_protocol(fragment)==65,"aggregate proof lost Task65");
                const auto wire=encode_plan(plan,"aggregate-proof");
                (void)decode_plan(wire,"aggregate-proof");
                auto reject=[&](auto mutate,const char *message) {
                    auto bad=proof;auto &stage=*std::find_if(bad.stages.begin(),bad.stages.end(),[&](const auto &stage){return stage.id==found->id;});
                    mutate(stage);bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}check(rejected,message);
                };
                reject([](auto &stage){stage.native_fragment->output_lineage.clear();},"aggregate accepted missing output proof");
                reject([](auto &stage){stage.tasks.front().partition_id=999;},"aggregate accepted foreign bucket identity");
                if(found->tasks.size()>1)reject([](auto &stage){stage.tasks.pop_back();},"aggregate accepted missing bucket owner");
            }
        }
    }
}

// Included inside the physical pipeline fixture namespace.
void verify_exchange_reuse_execution(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    tables.at("l").statistics.reset();tables.at("r").statistics.reset();
    const auto file=tables.at("r").files.front();tables.at("r").files.push_back(file);
    const auto right="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(bool broadcast:{false,true})for(bool null_safe:{false,true}) {
        auto query=test::join_query_fixture(tables,"l",broadcast?"r":"l",NativeJoinKind::Inner,null_safe);
        if(broadcast) {
            auto definition=tables.at("r");definition.files.clear();
            query.relational->relations.push_back({3,"r","t",definition});
            auto &block=query.native_blocks[0];block.inputs.push_back({3,0,"t",definition.schema});
            block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
            block.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(
                test::query_column(query,2,"k"),test::query_column(query,3,"k"),null_safe)});
            block.join_root=5;
        }
        std::vector<BoundProjection> projections;
        for(unsigned input=1;input<=(broadcast?3u:2u);++input) {
            projections.push_back({"k"+std::to_string(input),test::query_column(query,input,"k")});
            projections.push_back({"v"+std::to_string(input),test::query_column(query,input,"v")});
        }
        test::query_outputs(query,projections);
        const std::string equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
        const auto sql=broadcast ? "SELECT l.k,l.v,r.k,r.v,t.k,t.v FROM "+left+" l JOIN "+right+
            " r ON l.k"+equality+"r.k JOIN "+right+" t ON r.k"+equality+"t.k" :
            "SELECT l.k,l.v,r.k,r.v FROM "+left+" l JOIN "+left+" r ON l.k"+equality+"r.k";
        auto expected=rows(db,sql);std::sort(expected.begin(),expected.end());
        size_t baseline_stages=0,baseline_tasks=0,baseline_exchanges=0;
        for(bool enabled:{false,true})for(bool hash_reuse:{false,true}) {
            NativePlanningOptions options;options.exchange_reuse=enabled;options.reuse_hash_partitioning=hash_reuse;
            options.auto_broadcast=false;options.join_strategy=broadcast?JoinStrategy::BroadcastRight:JoinStrategy::Shuffle;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            options.optimizer.rules[NativeOptimizerRule::UnusedColumns]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t tasks=0,exchanges=0;
            for(const auto &stage:plan.stages){tasks+=stage.tasks.size();exchanges+=stage.exchanges.size();}
            if(!enabled){baseline_stages=plan.stages.size();baseline_tasks=tasks;baseline_exchanges=exchanges;}
            else {
                check(plan.stages.size()<baseline_stages && tasks<baseline_tasks && exchanges+1==baseline_exchanges,
                    "selected Exchange did not share its producer execution");
                check(plan.strategy_reason.find("exchange-reuse applied=1")!=std::string::npos,
                    "shared execution lost selected reference diagnostics");
            }
            const auto name="exchange-reuse-"+std::to_string(broadcast)+std::to_string(null_safe)+
                std::to_string(enabled)+std::to_string(hash_reuse);
            const auto persisted=decode_plan(encode_plan(plan,name),name);
            if (!null_safe && !hash_reuse) test::verify_exchange_reuse_recovery(persisted,root/(name+"-recovery"));
            test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
            const auto output=coordinator.execute(persisted);
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(actual.begin(),actual.end());
            check(actual==expected,"shared Exchange changed duplicate rows, NULL semantics or logical aliases");
        }
    }
}
void verify_composite_join_execution(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    const auto a=root/"tuple-left-a.parquet",b=root/"tuple-left-b.parquet",r=root/"tuple-right.parquet";
    const std::string l="SELECT 1::BIGINT k,('v'||(i%8)::VARCHAR)::VARCHAR v,i::BIGINT p FROM range(24) t(i) "
        "UNION ALL SELECT 1,'v1',1 UNION ALL SELECT NULL,'v0',3 UNION ALL SELECT 1,NULL,4";
    const std::string right_values="SELECT 1::BIGINT k,('v'||i::VARCHAR)::VARCHAR v,(i+12)::BIGINT p FROM range(8) t(i) "
        "UNION ALL SELECT 1,'v1',31 UNION ALL SELECT NULL,'v0',3 UNION ALL SELECT 1,NULL,9";
    for(const auto &entry:std::vector<std::pair<fs::path,std::string>>{{a,"SELECT * FROM ("+l+") q WHERE p<12"},
            {b,"SELECT * FROM ("+l+") q WHERE p>=12"},{r,right_values}})
        db.query("COPY ("+entry.second+") TO "+sql_string(entry.first.string())+" (FORMAT PARQUET)");
    TableCatalog tables{{"l",discover_parquet_table({a,b})},{"r",discover_parquet_table({r})}};
    const auto left="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
    const auto right="read_parquet("+sql_string(r.string())+")";
    for(const auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full})
        for(bool broadcast:{false,true}) for(bool reuse:{false,true}) for(bool computed:{false,true}) {
            if(broadcast && (kind==NativeJoinKind::Right || kind==NativeJoinKind::Full))continue;
            auto query=test::join_query_fixture(tables,"l","r",kind);
            auto &condition=query.native_blocks.front().joins.back().condition;
            const auto key=[&](uint32_t side,const std::string &name)->Expression {
                auto column=test::query_column(query,side,name);
                if(!computed)return column;
                if(name=="v")return scalar_expression("lower",{column});
                return std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Coalesce,column->type,false,0,0,{},{},0,{column,integer_expression(-1)}});
            };
            condition=boolean_expression(ExpressionKind::And,{
                comparison_expression("=",key(1,"k"),key(2,"k")),
                comparison_expression("=",key(1,"v"),key(2,"v")),
                comparison_expression("<=",test::query_column(query,1,"p"),test::query_column(query,2,"p"))});
            test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"v",test::query_column(query,1,"v")},
                {"lp",test::query_column(query,1,"p")},{"rp",test::query_column(query,2,"p")}});
            NativePlanningOptions options;options.auto_broadcast=false;options.exchange_reuse=false;options.reuse_hash_partitioning=reuse;
            options.join_strategy=broadcast?JoinStrategy::BroadcastRight:JoinStrategy::Shuffle;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t hashes=0,broadcasts=0;
            for(const auto &stage:plan.stages)for(const auto &exchange:stage.exchanges) {
                if(exchange.kind==ExchangeKind::Hash) {
                    ++hashes;check(exchange.hash_fields().size()==2,"composite Join did not route both keys");
                }
                broadcasts+=exchange.kind==ExchangeKind::Broadcast;
            }
            check(broadcast?(broadcasts==1 && hashes==0):(hashes==2 && broadcasts==0),
                "composite Join strategy ignored broadcast/Shuffle policy");
            if(!broadcast && !reuse && !computed && kind==NativeJoinKind::Inner) {
                auto missing=expand_native_execution_regions_for_validation(plan);bool changed=false;
                for(auto &stage:missing.stages) {
                    if(stage.exchanges.empty())continue;
                    auto &exchange=stage.exchanges.front();
                    if(exchange.kind!=ExchangeKind::Hash)continue;
                    exchange.key_fields.pop_back();
                    for(auto &task:stage.tasks)for(auto &port:task.output_ports)
                        if(port.port==exchange.port)port.key_fields=exchange.key_fields;
                    changed=true;break;
                }
                bool rejected=false;try{validate_plan(missing);}catch(const std::exception &){rejected=true;}
                check(changed && rejected,"plan accepted an incomplete composite Shuffle tuple");
            }
            const auto expanded=expand_native_execution_regions_for_validation(plan);bool checked=false;
            for(const auto &stage:expanded.stages)if(stage.native_fragment->format_version==51) {
                check(stage.native_fragment->partitioning.keys.size()==4,"composite Join wire tuple width");
                auto forged=*stage.native_fragment;const auto width=forged.partitioning.keys.size()/2;
                std::swap(forged.partitioning.keys[width],forged.partitioning.keys[width+1]);
                duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);bool rejected=false;
                try{(void)restore_native_task_plan(connection,forged);}catch(const std::exception &){rejected=true;}
                check(rejected,"Worker accepted composite tuple permutation");checked=true;
            }
            check(checked,"composite Join lost format51 proof");
            const auto name="composite-join-"+std::to_string(static_cast<int>(kind))+std::to_string(broadcast)+std::to_string(reuse)+std::to_string(computed);
            test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
            const auto output=coordinator.execute(decode_plan(encode_plan(plan,name),name));
            const std::string join=kind==NativeJoinKind::Left?"LEFT":kind==NativeJoinKind::Right?"RIGHT":kind==NativeJoinKind::Full?"FULL":"INNER";
            const std::string predicate=computed?
                "coalesce(l.k,-1)=coalesce(r.k,-1) AND lower(l.v)=lower(r.v)":"l.k=r.k AND l.v=r.v";
            auto expected=rows(db,"SELECT l.k,l.v,l.p,r.p FROM "+left+" l "+join+" JOIN "+right+
                " r ON "+predicate+" AND l.p<=r.p");
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(expected.begin(),expected.end());std::sort(actual.begin(),actual.end());
            check(actual==expected,"composite Join changed distributed residual/NULL/duplicate semantics");
        }
}

void verify_window_hash_reuse(TableCatalog tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    tables.at("r")=tables.at("l");
    tables.at("r").files.push_back(tables.at("r").files.front());
    std::string right="read_parquet([";
    for(size_t i=0;i<tables.at("r").files.size();++i)right+=(i?",":"")+sql_string(tables.at("r").files[i].string());
    right+="])";
    for(bool tuple:{false,true}) {
        unsigned positive_reuses=0;
        for(unsigned shape=0;shape<3;++shape)for(bool reverse:{false,true}) {
            if(reverse && !tuple)continue;
            auto query=test::scan_query_fixture("l",tables.at("l"));query.native_query_version=20;
            const auto k=test::query_column(query,1,"k"),v=test::query_column(query,1,"v");
            NativeQueryWindow call;call.function="count_star";call.type={};call.partitions={k};
            if(tuple)call.partitions.push_back(v);
            call.end=NativeWindowBoundary::UnboundedFollowing;
            query.native_blocks.front().windows={call};
            BoundExpression ref{ExpressionKind::Scalar,{},true};ref.name="__cspark_native_window";ref.integer=1;
            const auto n=std::make_shared<const BoundExpression>(ref);
            const auto projected=shape==1?arithmetic_expression(ExpressionKind::Add,k,integer_expression(1)):k;
            test::query_outputs(query,{{"alias_k",projected},{"v",v},{"n",n}});
            auto &inner=query.native_blocks.front();inner.parent=2;
            TableDefinition fixed({},tables.at("r").schema);fixed.snapshot=tables.at("r").snapshot;
            query.relational->relations.push_back({2,"r","r",fixed});
            NativeQueryBlock outer;outer.inputs={{0,1,"w",inner.output_schema},{2,0,"r",fixed.schema}};
            const auto wk=bind_column(1,"w",inner.output_schema,"alias_k"),wv=bind_column(1,"w",inner.output_schema,"v"),wn=bind_column(1,"w",inner.output_schema,"n");
            const auto key=shape==2?wn:wk;
            auto condition=comparison_expression("=",key,bind_column(2,"r",fixed.schema,"k"));
            if(tuple) {
                const auto other=comparison_expression("=",wv,bind_column(2,"r",fixed.schema,"v"));
                condition=boolean_expression(ExpressionKind::And,reverse?std::vector<Expression>{other,condition}:std::vector<Expression>{condition,other});
            }
            outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,condition}};
            outer.join_root=3;outer.projections={{"alias_k",wk},{"v",wv},{"n",wn}};outer.output_schema=inner.output_schema;
            query.native_blocks.push_back(outer);query.native_root=2;
            auto expected=rows(db,"SELECT w.alias_k,w.v,w.n FROM (SELECT k"+std::string(shape==1?"+1":"")+
                " alias_k,v,count(*) OVER (PARTITION BY k"+(tuple?",v":"")+
                " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) n FROM "+left+") w JOIN "+right+
                " r ON w."+(shape==2?"n":"alias_k")+"=r.k"+(tuple?" AND w.v=r.v":""));
            std::sort(expected.begin(),expected.end());size_t baseline=0;
            for(bool enabled:{false,true}) {
                NativePlanningOptions options;options.auto_broadcast=false;options.exchange_reuse=false;options.reuse_hash_partitioning=enabled;
                options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
                options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
                const auto plan=compile_native_query(query,tables,3,options);
                size_t exchanges=0;for(const auto &stage:plan.stages)exchanges+=stage.exchanges.size();
                if(!enabled)baseline=exchanges;
                else if(shape)check(exchanges==baseline,"computed/window-result key inherited input Hash");
                else {
                    check(exchanges==baseline || exchanges+1==baseline,"Window removed wrong Exchange count");
                    if(exchanges<baseline) {
                        ++positive_reuses;
                        auto proof=expand_native_execution_regions_for_validation(plan);
                        const auto window=std::find_if(proof.stages.begin(),proof.stages.end(),[](const auto &stage){return stage.native_fragment->format_version==61;});
                        check(window!=proof.stages.end() && native_task_protocol(*window->native_fragment)==72,"Window reuse lost native proof");
                        window->native_fragment->output_lineage.clear();bool rejected=false;
                        try{validate_plan(proof);}catch(const std::exception &){rejected=true;}
                        check(rejected,"Window reused an output without original-column proof");
                    }
                }
                const auto label="window-hash-"+std::to_string(tuple)+std::to_string(shape)+std::to_string(reverse)+std::to_string(enabled);
                const auto persisted=decode_plan(encode_plan(plan,label),label);
                test::RegisteredCoordinator coordinator(root/label,{first.endpoint(),second.endpoint()});
                auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
                std::sort(actual.begin(),actual.end());check(actual==expected,"Window Hash reuse changed NULL/duplicate/frame results");
            }
        }
        check(positive_reuses>0,"same-key Window retained all redundant exchanges");
    }
}

void verify_composite_aggregate_reuse(TableCatalog tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    tables.at("r")=tables.at("l");tables.at("r").files.push_back(tables.at("r").files.front());
    std::string right="read_parquet([";
    for(size_t i=0;i<tables.at("r").files.size();++i)right+=(i?",":"")+sql_string(tables.at("r").files[i].string());
    right+="])";
    for(bool states:{false,true})for(bool from_join:{false,true})for(bool null_safe:{false,true}) {
        const std::string equality=null_safe?" IS NOT DISTINCT FROM ":"=";
        size_t largest_gain=0;
        for(bool reverse_groups:{false,true})for(bool reverse_join:{false,true}) {
            auto query=from_join?test::join_query_fixture(tables,"l","r"):test::scan_query_fixture("l",tables.at("l"));
            query.native_query_version=20;
            if(from_join) {
                query.native_blocks.front().joins.back().condition=boolean_expression(ExpressionKind::And,{
                    test::join_key_fixture(test::query_column(query,1,"k"),test::query_column(query,2,"k"),null_safe),
                    test::join_key_fixture(test::query_column(query,1,"v"),test::query_column(query,2,"v"),null_safe)});
                test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"v",test::query_column(query,1,"v")}});
                query.native_blocks.front().parent=2;
            }
            NativeQueryBlock aggregate=from_join?NativeQueryBlock{}:query.native_blocks.front();
            if(from_join){aggregate.inputs={{0,1,"j",query.native_blocks.front().output_schema}};aggregate.joins={{1,0,0,NativeJoinKind::Inner,{}}};aggregate.join_root=1;}
            const auto k=bind_column(1,aggregate.inputs.front().alias,aggregate.inputs.front().schema,"k");
            const auto v=bind_column(1,aggregate.inputs.front().alias,aggregate.inputs.front().schema,"v");
            aggregate.aggregation=true;aggregate.groups=reverse_groups?std::vector<Expression>{v,k}:std::vector<Expression>{k,v};
            aggregate.aggregates={{"count_star",{}, {}}};
            aggregate.projections={{"alias_k",k},{"alias_v",v},{"n",test::aggregate_reference({},1,false)}};
            aggregate.output_schema={{1,"alias_k",{},true},{2,"alias_v",{},true},{3,"n",{},true}};
            aggregate.parent=from_join?3:2;
            if(from_join)query.native_blocks.push_back(aggregate);else query.native_blocks.front()=aggregate;
            const uint32_t source=from_join?3:2;
            TableDefinition fixed({},tables.at("r").schema);fixed.snapshot=tables.at("r").snapshot;
            query.relational->relations.push_back({source,"r","t",fixed});
            NativeQueryBlock outer;outer.inputs={{0,from_join?2u:1u,"g",aggregate.output_schema},{source,0,"t",fixed.schema}};
            const auto gk=bind_column(1,"g",aggregate.output_schema,"alias_k"),gv=bind_column(1,"g",aggregate.output_schema,"alias_v");
            const auto ck=test::join_key_fixture(gk,bind_column(2,"t",fixed.schema,"k"),null_safe);
            const auto cv=test::join_key_fixture(gv,bind_column(2,"t",fixed.schema,"v"),null_safe);
            outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,
                boolean_expression(ExpressionKind::And,reverse_join?std::vector<Expression>{cv,ck}:std::vector<Expression>{ck,cv})}};
            outer.join_root=3;outer.projections={{"alias_k",gk},{"alias_v",gv},{"n",bind_column(1,"g",aggregate.output_schema,"n")}};
            outer.output_schema=aggregate.output_schema;query.native_blocks.push_back(outer);query.native_root=from_join?3:2;
            const auto input=from_join?"(SELECT l.k,l.v FROM "+left+" l JOIN "+right+" r ON l.k"+equality+"r.k AND l.v"+equality+"r.v) j":left;
            auto expected=rows(db,"SELECT g.k,g.v,g.n FROM (SELECT k,v,count(*) n FROM "+input+" GROUP BY k,v) g JOIN "+
                right+" t ON g.k"+equality+"t.k AND g.v"+equality+"t.v");std::sort(expected.begin(),expected.end());
            size_t baseline=0;
            for(bool enabled:{false,true}) {
                NativePlanningOptions options;options.auto_broadcast=false;options.exchange_reuse=false;options.reuse_hash_partitioning=enabled;options.state_aggregates=states;
                options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
                options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
                const auto plan=compile_native_query(query,tables,3,options);
                size_t exchanges=0;for(const auto &stage:plan.stages)exchanges+=stage.exchanges.size();
                if(!enabled)baseline=exchanges;
                else {
                    check(exchanges<=baseline,"tuple aggregate reuse added exchanges");largest_gain=std::max(largest_gain,baseline-exchanges);
                    if(exchanges<baseline) {
                        auto proof=expand_native_execution_regions_for_validation(plan);bool checked=false;
                        for(auto &stage:proof.stages)if(stage.native_fragment->format_version==62) {
                            check(native_task_protocol(*stage.native_fragment)==73,"aggregate tuple proof lost capability");
                            stage.native_fragment->output_lineage.clear();checked=true;break;
                        }
                        bool rejected=false;try{validate_plan(proof);}catch(const std::exception &){rejected=true;}
                        check(checked && rejected,"tuple aggregate reused unproved group output");
                    }
                }
                const auto label="aggregate-tuple-"+std::to_string(states)+std::to_string(from_join)+std::to_string(null_safe)+std::to_string(reverse_groups)+std::to_string(reverse_join)+std::to_string(enabled);
                const auto persisted=decode_plan(encode_plan(plan,label),label);
                test::RegisteredCoordinator coordinator(root/label,{first.endpoint(),second.endpoint()});
                auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
                std::sort(actual.begin(),actual.end());check(actual==expected,"tuple aggregate reuse changed group multiplicities");
            }
        }
        check(largest_gain>=(from_join?2u:1u),"tuple aggregate consumer/output retained redundant exchanges");
    }
}

void verify_dedup_hash_reuse(TableCatalog tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    const auto file=tables.at("l").files.front();tables.at("r")=TableDefinition({file,file},tables.at("l").schema);
    const auto right="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    for(unsigned mode=0;mode<5;++mode)for(bool candidates:{false,true}) {
        size_t largest_gain=0;
        for(bool reverse:{false,true}) {
            auto query=test::scan_query_fixture("l",tables.at("l"));query.native_query_version=20;
            const std::string operation=mode==1?" INTERSECT ALL ":mode==2?" EXCEPT ALL ":mode==3?" INTERSECT ":" EXCEPT ";
            uint32_t producer=1,source=2;
            if(mode) {
                auto other=test::scan_query_fixture("r",tables.at("r"));auto relation=other.relational->relations.front();relation.id=2;
                query.relational->relations.push_back(relation);other.native_blocks.front().inputs.front().source=2;
                NativeQueryBlock set;set.kind=mode==1?NativeQueryKind::IntersectAll:mode==2?NativeQueryKind::ExceptAll:
                    mode==3?NativeQueryKind::IntersectDistinct:NativeQueryKind::ExceptDistinct;
                set.left=1;set.right=2;set.output_schema=query.native_blocks.front().output_schema;set.parent=4;
                query.native_blocks.front().parent=3;other.native_blocks.front().parent=3;
                query.native_blocks.push_back(other.native_blocks.front());query.native_blocks.push_back(set);producer=3;source=3;
            } else {query.native_blocks.front().distinct=true;query.native_blocks.front().parent=2;}
            const auto schema=query.native_blocks.at(producer-1).output_schema;
            TableDefinition fixed({},tables.at("l").schema);fixed.snapshot=tables.at("l").snapshot;
            query.relational->relations.push_back({source,"l","t",fixed});
            NativeQueryBlock outer;outer.inputs={{0,producer,"d",schema},{source,0,"t",fixed.schema}};
            const auto k=bind_column(1,"d",schema,"k"),v=bind_column(1,"d",schema,"v");
            const auto ck=test::join_key_fixture(k,bind_column(2,"t",fixed.schema,"k"),true);
            const auto cv=test::join_key_fixture(v,bind_column(2,"t",fixed.schema,"v"),true);
            outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,
                boolean_expression(ExpressionKind::And,reverse?std::vector<Expression>{cv,ck}:std::vector<Expression>{ck,cv})}};
            outer.join_root=3;outer.projections={{"k",k},{"v",v}};outer.output_schema=schema;query.native_blocks.push_back(outer);query.native_root=producer+1;
            const auto data=mode?"SELECT k,v FROM "+left+operation+"SELECT k,v FROM "+right:"SELECT DISTINCT k,v FROM "+left;
            auto expected=rows(db,"SELECT d.k,d.v FROM ("+data+") d JOIN "+left+" t ON d.k IS NOT DISTINCT FROM t.k AND d.v IS NOT DISTINCT FROM t.v");
            std::sort(expected.begin(),expected.end());size_t baseline=0;
            for(bool enabled:{false,true}) {
                NativePlanningOptions options;options.auto_broadcast=false;options.exchange_reuse=false;options.state_aggregates=candidates;options.reuse_hash_partitioning=enabled;
                options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
                const auto plan=compile_native_query(query,tables,3,options);
                size_t exchanges=0;for(const auto &stage:plan.stages)exchanges+=stage.exchanges.size();
                if(!enabled)baseline=exchanges;
                else {
                    check(exchanges<=baseline,"dedup output reuse added exchanges");largest_gain=std::max(largest_gain,baseline-exchanges);
                    if(exchanges<baseline) {
                        auto proof=expand_native_execution_regions_for_validation(plan);bool removed=false;
                        for(auto &stage:proof.stages)if(stage.native_fragment->format_version==63) {
                            auto &fragment=*stage.native_fragment;fragment.output_lineage.clear();
                            fragment.format_version=fragment.partitioning.scope==NativePartitionScope::HashSet?
                                (fragment.partitioning.keys.size()>2?59:30):(fragment.partitioning.keys.size()>1?57:7);
                            removed=true;break;
                        }
                        bool rejected=false;try{validate_plan(proof);}catch(const std::exception &){rejected=true;}
                        check(removed && rejected,"dedup inherited Hash accepted an unproved producer");
                    }
                }
                const auto label="dedup-hash-"+std::to_string(mode)+std::to_string(candidates)+std::to_string(reverse)+std::to_string(enabled);
                const auto persisted=decode_plan(encode_plan(plan,label),label);
                test::RegisteredCoordinator coordinator(root/label,{first.endpoint(),second.endpoint()});
                auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
                std::sort(actual.begin(),actual.end());check(actual==expected,"dedup Hash reuse changed NULL/ALL multiplicities");
            }
        }
        check(largest_gain>=1,"same-key dedup output retained all redundant exchanges");
    }
}

// A complete ordered tuple survives a row-local Filter/alias projection.
void verify_composite_hash_reuse(TableCatalog tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    tables.at("r")=tables.at("l");
    tables.at("r").files.push_back(tables.at("r").files.front());
    const auto &files=tables.at("r").files;
    std::string right="read_parquet([";
    for(size_t i=0;i<files.size();++i)right+=(i?",":"")+sql_string(files[i].string());
    right+="])";
    struct Scenario {NativeJoinKind kind;bool right,computed;bool permuted=false;};
    unsigned scenario_id=0;
    for(const auto scenario:std::vector<Scenario>{{NativeJoinKind::Inner,false,false},
            {NativeJoinKind::Inner,true,false},{NativeJoinKind::Left,false,false},
            {NativeJoinKind::Right,true,false},{NativeJoinKind::Full,false,false},
            {NativeJoinKind::Inner,false,true},{NativeJoinKind::Left,false,false,true}}) {
        auto query=test::join_query_fixture(tables,"l","r",scenario.kind);
        query.native_query_version=20;
        auto &inner=query.native_blocks.front();inner.parent=2;
        inner.joins.back().condition=boolean_expression(ExpressionKind::And,{
            comparison_expression("=",test::query_column(query,1,"k"),test::query_column(query,2,"k")),
            comparison_expression("=",test::query_column(query,1,"v"),test::query_column(query,2,"v"))});
        const auto side=scenario.right?2u:1u;
        auto retained=test::query_column(query,side,"k");
        if(scenario.computed)retained=arithmetic_expression(ExpressionKind::Add,retained,integer_expression(1));
        test::query_outputs(query,{{"renamed_k",retained},{"renamed_v",test::query_column(query,side,"v")}});
        if(scenario.kind!=NativeJoinKind::Full)
            inner.filter=comparison_expression(">",test::query_column(query,side,"v"),integer_expression(0));
        TableDefinition fixed({},tables.at("r").schema);fixed.snapshot=tables.at("r").snapshot;
        query.relational->relations.push_back({3,"r","t",fixed});
        NativeQueryBlock outer;outer.inputs={{0,1,"j",inner.output_schema},{3,0,"t",fixed.schema}};
        const auto k=bind_column(1,"j",inner.output_schema,"renamed_k"),v=bind_column(1,"j",inner.output_schema,"renamed_v");
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
            {0,1,2,NativeJoinKind::Inner,boolean_expression(ExpressionKind::And,{
                comparison_expression("=",k,bind_column(2,"t",fixed.schema,"k")),
                comparison_expression("=",v,bind_column(2,"t",fixed.schema,"v"))})}};
        if(scenario.permuted)outer.joins.back().condition=boolean_expression(ExpressionKind::And,{
            comparison_expression("=",v,bind_column(2,"t",fixed.schema,"v")),
            comparison_expression("=",k,bind_column(2,"t",fixed.schema,"k"))});
        outer.join_root=3;outer.projections={{"renamed_k",k},{"renamed_v",v}};outer.output_schema=inner.output_schema;
        query.native_blocks.push_back(outer);query.native_root=2;
        const std::string chosen=scenario.right?"r":"l";
        const std::string key=chosen+".k"+(scenario.computed?"+1":"");
        const std::string join=scenario.kind==NativeJoinKind::Left?" LEFT JOIN ":scenario.kind==NativeJoinKind::Right?" RIGHT JOIN ":
            scenario.kind==NativeJoinKind::Full?" FULL JOIN ":" JOIN ";
        auto expected=rows(db,"SELECT "+key+","+chosen+".v FROM "+left+" l"+join+right+
            " r ON l.k=r.k AND l.v=r.v JOIN "+right+" t ON ("+key+")=t.k AND "+chosen+".v=t.v"+
            (scenario.kind==NativeJoinKind::Full?"":" WHERE "+chosen+".v>0"));
        std::sort(expected.begin(),expected.end());
        size_t baseline=0;
        for(bool enabled:{false,true}) {
            NativePlanningOptions options;options.auto_broadcast=false;options.exchange_reuse=false;options.reuse_hash_partitioning=enabled;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t exchanges=0;for(const auto &stage:plan.stages)for(const auto &exchange:stage.exchanges)exchanges+=exchange.kind==ExchangeKind::Hash;
            const bool allowed=!scenario.computed && !scenario.permuted;
            if(!enabled)baseline=exchanges;
            // Downstream predicates may simplify an outer Join. Only the actual
            // proved preserved side can remove an Exchange, never the SQL label.
            else if(scenario.kind!=NativeJoinKind::Inner)
                check(exchanges==baseline || (allowed && exchanges+1==baseline),
                    "preserved-side tuple crossed an unproved layout");
            else check(exchanges+(allowed?1:0)==baseline,"composite inherited Hash removed wrong Exchange count: scenario="+
                std::to_string(scenario_id)+" actual="+std::to_string(exchanges)+" baseline="+std::to_string(baseline));
            const bool reuse=enabled && exchanges<baseline;
            auto expanded=expand_native_execution_regions_for_validation(plan);
            const auto proof=std::find_if(expanded.stages.begin(),expanded.stages.end(),[](const auto &stage){
                return stage.native_fragment->format_version==60 && !stage.native_fragment->output_lineage.empty();});
            if(enabled && reuse) {
                check(proof!=expanded.stages.end(),"reused tuple lost native output proof");
                auto missing=expanded;
                for(auto &stage:missing.stages)if(stage.id==proof->id)stage.native_fragment->output_lineage.clear();
                bool rejected=false;try{validate_plan(missing);}catch(const std::exception &){rejected=true;}
                check(rejected,"composite inherited read accepted missing producer proof");
                auto wrong=expanded;bool changed=false;
                for(auto &stage:wrong.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)
                    if(port.kind==PartitionReadKind::Narrow) {
                        for(auto index:port.inputs)task.inputs[index].producer->task_id=(task.inputs[index].producer->task_id+1)%3;
                        changed=true;
                    }
                rejected=false;try{validate_plan(wrong);}catch(const std::exception &){rejected=true;}
                check(changed && rejected,"composite inherited read accepted rotated bucket owners");
            }
            const auto label="tuple-reuse-"+std::to_string(scenario_id)+"-"+std::to_string(enabled);
            const auto persisted=decode_plan(encode_plan(plan,label),label);
            test::RegisteredCoordinator coordinator(root/label,{first.endpoint(),second.endpoint()});
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(persisted).string())+")");
            std::sort(actual.begin(),actual.end());check(actual==expected,"tuple reuse changed NULL/duplicate bag");
        }
        ++scenario_id;
    }
}

void verify_hash_partition_reuse(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    namespace p=physical;
    check(NativePlanningOptions{}.reuse_hash_partitioning,"Hash reuse default is disabled");
    tables.at("l").statistics.reset(); tables.at("r").statistics.reset();
    const auto file=tables.at("r").files.front();
    tables.at("r").files.push_back(file); // Bag multiplicity and repeated input occurrences.
    const auto right="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    struct ReuseCase { bool null_safe,right_key,both,computed; NativeJoinKind type=NativeJoinKind::Inner; bool retains_hash=true; };
    const std::vector<ReuseCase> cases{{false,false,false,false},{false,true,false,false},
        {true,false,false,false},{true,true,false,false},{false,true,true,false},
        {true,true,true,false},{false,false,false,true},
        {false,false,false,false,NativeJoinKind::Left},
        // This fixture spells NULL-safe equality as NOT(distinct_from).
        // The pinned optimizer leaves LEFT as AnyJoin: a negative Hash-reuse case.
        // Direct NULL-safe comparison Join is covered by fragment_codec.
        {true,false,false,false,NativeJoinKind::Left,false},
        {false,true,false,false,NativeJoinKind::Right}};
    for(const auto &scenario:cases) {
        const auto null_safe=scenario.null_safe,right_key=scenario.right_key;
        auto query=test::join_query_fixture(tables,"l","r",scenario.type,null_safe);
        auto retained_key=test::query_column(query,right_key?2:1,"k");
        if(scenario.computed)retained_key=arithmetic_expression(ExpressionKind::Add,retained_key,integer_expression(1));
        test::query_outputs(query,{{"key_alias",retained_key},
            {"v",test::query_column(query,1,"v")}});
        auto &inner=query.native_blocks[0]; inner.parent=2;
        if(scenario.type!=NativeJoinKind::Right)
            inner.filter=comparison_expression(">",test::query_column(query,1,"v"),integer_expression(0));
        TableDefinition fixed({},tables.at("r").schema);fixed.snapshot=tables.at("r").snapshot;
        query.relational->relations.push_back({3,"r","t",fixed});
        NativeQueryBlock outer;outer.inputs={{0,1,"j",inner.output_schema},{3,0,"t",fixed.schema}};
        const auto key=bind_column(1,"j",inner.output_schema,"key_alias");
        const auto value=bind_column(1,"j",inner.output_schema,"v");
        const auto third=bind_column(2,"t",fixed.schema,"k");
        outer.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
            {0,1,2,NativeJoinKind::Inner,test::join_key_fixture(key,third,null_safe)}};
        outer.join_root=3;outer.projections={{"key_alias",key},{"v",value}};outer.output_schema=inner.output_schema;
        if(scenario.both) {
            auto other=inner;other.parent=3;inner.parent=3;
            query.relational->relations.back()={3,"l","s",TableDefinition({},tables.at("l").schema)};
            query.relational->relations.push_back({4,"r","r",fixed});
            other.inputs[0].source=3;other.inputs[1].source=4;
            outer.inputs[1]={0,2,"t",other.output_schema};
            const auto other_key=bind_column(2,"t",other.output_schema,"key_alias");
            outer.joins.back().condition=test::join_key_fixture(key,other_key,null_safe);
            query.native_blocks.push_back(other);
        }
        query.native_blocks.push_back(outer);query.native_root=scenario.both?3:2;query.native_query_version=20;
        size_t baseline[2]{};
        for(bool enabled:{false,true}) for(bool auto_broadcast:{false,true}) {
            NativePlanningOptions options; options.reuse_hash_partitioning=enabled;
            options.auto_broadcast=auto_broadcast;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t exchanges=0;
            for(const auto &stage:plan.stages) for(const auto &exchange:stage.exchanges) if(exchange.kind==ExchangeKind::Hash) ++exchanges;
            if(!scenario.retains_hash) {
                const auto expanded=expand_native_execution_regions_for_validation(plan);
                check(std::any_of(expanded.stages.begin(),expanded.stages.end(),[](const auto &stage){
                    return stage.native_fragment->partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin;
                }),"NULL-safe expression fixture no longer exercises the AnyJoin boundary");
            }
            if(!enabled) baseline[auto_broadcast]=exchanges;
            else check(exchanges+(scenario.computed || !scenario.retains_hash?0:scenario.both?2:1)==baseline[auto_broadcast],
                "retained key removed the wrong number of chained Join Shuffles: type="+std::to_string(static_cast<int>(scenario.type))+
                " right="+std::to_string(right_key)+" null_safe="+std::to_string(null_safe)+" auto="+std::to_string(auto_broadcast)+
                " actual="+std::to_string(exchanges)+" baseline="+std::to_string(baseline[auto_broadcast]));
            if(enabled && scenario.retains_hash && !scenario.computed && !auto_broadcast) {
                auto missing=expand_native_execution_regions_for_validation(plan); bool removed=false;
                for(auto &stage:missing.stages) if(!stage.native_fragment->output_lineage.empty()) {
                    stage.native_fragment->output_lineage.clear();stage.native_fragment->format_version=stage.native_fragment->join_keys?17:2;
                    removed=true;break;
                }
                bool rejected=false;try{validate_plan(missing);}catch(const std::exception &){rejected=true;}
                check(removed && rejected,"Narrow Hash input accepted missing lineage");
                auto wrong_buckets=expand_native_execution_regions_for_validation(plan);bool rotated=false;
                for(auto &stage:wrong_buckets.stages) {
                    if(stage.native_fragment->partitioning.scope!=NativePartitionScope::HashJoin)continue;
                    bool narrow=false;
                    for(auto &task:stage.tasks) for(const auto &port:task.input_ports) if(port.kind==PartitionReadKind::Narrow) {
                        for(auto index:port.inputs) task.inputs[index].producer->task_id=(task.inputs[index].producer->task_id+1)%3;
                        narrow=true;
                    }
                    if(narrow){rotated=true;break;}
                }
                rejected=false;try{validate_plan(wrong_buckets);}catch(const std::exception &){rejected=true;}
                check(rotated && rejected,"permuted Narrow buckets passed Hash Join validation");
                auto forged=expand_native_execution_regions_for_validation(plan);bool changed=false;
                for(auto &stage:forged.stages) if(!stage.native_fragment->output_lineage.empty()) {
                    auto &lineage=stage.native_fragment->output_lineage.front();
                    const auto &source=stage.native_fragment->sources.front();
                    const auto alternate=std::find_if(source.schema.begin(),source.schema.end(),[&](const auto &f){
                        return f.id!=lineage.source.field && f.type==stage.native_fragment->output_schema.front().type;});
                    if(alternate==source.schema.end())continue;
                    lineage.source={source.port,alternate->id};
                    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
                    bool refused=false;try{(void)restore_native_task_plan(connection,*stage.native_fragment);}
                    catch(const std::exception &error){refused=std::string(error.what()).find("lineage")!=std::string::npos;}
                    check(refused,"native payload accepted forged direct column lineage");changed=true;break;
                }
                check(changed,"fixture did not test native lineage payload mismatch");
            }
            if(enabled && scenario.retains_hash && scenario.type!=NativeJoinKind::Inner) {
                const auto expanded=expand_native_execution_regions_for_validation(plan);
                bool checked=false;
                for(const auto &stage:expanded.stages) if(stage.native_fragment->format_version==50) {
                    const auto &fragment=*stage.native_fragment;
                    check(native_task_protocol(fragment)==61,"preserved Join proof lost Task61 gate");
                    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
                    auto downgraded=fragment; downgraded.format_version=fragment.state_codec?28:21;
                    bool rejected=false;
                    try{(void)restore_native_task_plan(connection,downgraded);}catch(const std::exception &){rejected=true;}
                    check(rejected,"old lineage format accepted preserved-side Join proof");
                    auto forged=fragment;
                    const auto original=forged.output_lineage.front().source.port;
                    const auto other=std::find_if(forged.sources.begin(),forged.sources.end(),
                        [&](const auto &source){return source.port!=original;});
                    check(other!=forged.sources.end(),"preserved Join fixture lost other side");
                    forged.output_lineage.front().source={other->port,other->schema.front().id};
                    rejected=false;
                    try{(void)restore_native_task_plan(connection,forged);}catch(const std::exception &){rejected=true;}
                    check(rejected,"preserved Join accepted lineage from NULL-extended side");
                    checked=true;
                }
                check(checked,"outer Join fixture did not exercise extended lineage format");
            }
            const auto name="hash-reuse-"+std::to_string(null_safe)+std::to_string(right_key)+
                std::to_string(enabled)+std::to_string(auto_broadcast)+std::to_string(scenario.both)+std::to_string(scenario.computed)+std::to_string(static_cast<int>(scenario.type));
            test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
            const auto persisted=decode_plan(encode_plan(plan,name),name);
            const auto output=coordinator.execute(persisted);
            const auto equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
            const std::string chosen=scenario.computed?"(l.k+1)":right_key?"r.k":"l.k";
            const auto other_sql=scenario.both?"(SELECT r.k AS k,l.v FROM "+left+" l JOIN "+right+
                " r ON l.k"+equality+"r.k WHERE l.v>0)":right;
            const std::string join_sql=scenario.type==NativeJoinKind::Left?" LEFT JOIN ":scenario.type==NativeJoinKind::Right?" RIGHT JOIN ":" JOIN ";
            auto expected=rows(db,"SELECT "+chosen+",l.v FROM "+left+" l"+join_sql+right+
                " r ON l.k"+equality+"r.k JOIN "+other_sql+" t ON "+chosen+equality+"t.k"+(scenario.type==NativeJoinKind::Right?"":" WHERE l.v>0"));
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(expected.begin(),expected.end());std::sort(actual.begin(),actual.end());
            check(actual==expected,"Hash reuse changed NULL or duplicate row semantics");
        }
    }
}
// Two distributed joins separated by a broadcast: the original probe layout
// must remain usable without relying on a build-key equivalence expansion.
void verify_broadcast_hash_retention(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    tables.at("l").statistics.reset(); tables.at("r").statistics.reset();
    tables.emplace("s",discover_parquet_table(tables.at("l").files));
    // With build-left and the same equality key DuckDB projects the build
    // key instead of the probe key for ordinary equality (not NULL-safe equality).
    // That needs the deferred equality expansion.
    struct Scenario { bool build_left, unrelated_key; bool outer=false; };
    for(bool null_safe:{false,true})for(const auto scenario:
        std::vector<Scenario>{{false,false},{true,false},{true,true},{false,false,true},{true,true,true}}) {
        const auto build_left=scenario.build_left;
        // As above, NOT(distinct_from) stays AnyJoin for an outer Join.
        const bool retains_probe_key=(!scenario.outer || !null_safe) &&
            (!build_left || scenario.unrelated_key || null_safe);
        auto query=test::join_query_fixture(tables,"l","r",NativeJoinKind::Inner,null_safe);
        for(uint32_t source:{3,4}) {
            const std::string name=source==3?"s":"r";
            TableDefinition definition({},tables.at(name).schema); definition.snapshot=tables.at(name).snapshot;
            query.relational->relations.push_back({source,name,source==3?"s":"t",definition});
            auto &block=query.native_blocks.front();
            block.inputs.push_back({source,0,source==3?"s":"t",definition.schema});
            const auto parent=block.join_root;
            block.joins.push_back({source,0,0,NativeJoinKind::Inner,{}});
            const auto leaf=static_cast<uint32_t>(block.joins.size());
            block.joins.push_back({0,source==3 && build_left?leaf:parent,source==3 && build_left?parent:leaf,
                source==3 && scenario.outer?(build_left?NativeJoinKind::Right:NativeJoinKind::Left):NativeJoinKind::Inner,test::join_key_fixture(
                test::query_column(query,1,source==3 && scenario.unrelated_key?"v":"k"),
                test::query_column(query,source,source==3 && scenario.unrelated_key?"v":"k"),null_safe)});
            block.join_root=static_cast<uint32_t>(block.joins.size());
        }
        test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
            {"v",test::query_column(query,1,"v")}});
        size_t baseline=0;
        for(bool enabled:{false,true}) {
            NativePlanningOptions options; options.reuse_hash_partitioning=enabled; options.exchange_reuse=false;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            const auto plan=compile_native_query(query,tables,3,options);
            size_t hashes=0,broadcasts=0;
            for(const auto &stage:plan.stages)for(const auto &exchange:stage.exchanges) {
                hashes+=exchange.kind==ExchangeKind::Hash;
                broadcasts+=exchange.kind==ExchangeKind::Broadcast;
            }
            check(broadcasts==1,"retention fixture did not select exactly one broadcast");
            if(scenario.outer && null_safe) {
                const auto expanded=expand_native_execution_regions_for_validation(plan);
                check(std::any_of(expanded.stages.begin(),expanded.stages.end(),[](const auto &stage){
                    return stage.native_fragment->partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin;
                }),"outer NULL-safe expression fixture lost AnyJoin boundary");
            }
            if(!enabled)baseline=hashes;
            else check(hashes+(retains_probe_key?1:0)==baseline,
                "broadcast key visibility removed the wrong number of downstream Shuffles: outer="+std::to_string(scenario.outer)+
                " null_safe="+std::to_string(null_safe)+" build_left="+std::to_string(build_left)+
                " actual="+std::to_string(hashes)+" baseline="+std::to_string(baseline));
            if(enabled && retains_probe_key) {
                auto missing=expand_native_execution_regions_for_validation(plan); bool removed=false;
                for(auto &stage:missing.stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin &&
                    !stage.native_fragment->output_lineage.empty()) {
                    stage.native_fragment->output_lineage.clear(); stage.native_fragment->format_version=17;
                    removed=true;break;
                }
                bool rejected=false;try{validate_plan(missing);}catch(const std::exception &){rejected=true;}
                check(removed && rejected,"downstream Hash accepted missing broadcast lineage");
                auto forged=expand_native_execution_regions_for_validation(plan); bool changed=false;
                for(auto &stage:forged.stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin &&
                    !stage.native_fragment->output_lineage.empty()) {
                    stage.native_fragment->output_lineage[0].source.port=
                        stage.native_fragment->partitioning.broadcast->build_port;
                    changed=true;break;
                }
                rejected=false;try{validate_plan(forged);}catch(const std::exception &){rejected=true;}
                check(changed && rejected,"broadcast lineage borrowed the replicated build layout");
            }
            const auto name=std::string("broadcast-retention-")+std::to_string(null_safe)+std::to_string(build_left)+std::to_string(scenario.unrelated_key)+std::to_string(enabled)+std::to_string(scenario.outer);
            test::RegisteredCoordinator coordinator(root/name,{first.endpoint(),second.endpoint()});
            const auto persisted=decode_plan(encode_plan(plan,name),name);
            const auto output=coordinator.execute(persisted);
            const auto right="read_parquet("+sql_string(tables.at("r").files.front().string())+")";
            const std::string equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
            auto expected=rows(db,"SELECT l.k,l.v FROM "+left+" l JOIN "+right+" r ON l.k"+equality+
                "r.k"+(scenario.outer?" LEFT JOIN ":" JOIN ")+left+" s ON "+(scenario.unrelated_key?"l.v":"l.k")+equality+
                (scenario.unrelated_key?"s.v":"s.k")+" JOIN "+right+" t ON l.k"+equality+"t.k");
            check(!expected.empty(),"broadcast retention oracle fixture produced no matching rows");
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(expected.begin(),expected.end());std::sort(actual.begin(),actual.end());
            check(actual==expected,"broadcast Hash retention changed NULL or duplicate row semantics");
        }
    }
}
void verify_narrow_map_execution(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    tables.at("l").statistics.reset(); tables.at("r").statistics = TableStatistics{4,240};
    auto query = test::join_query_fixture(tables,"l","r");
    TableDefinition definition({},tables.at("r").schema); definition.snapshot = tables.at("r").snapshot;
    query.relational->relations.push_back({3,"r","t",definition});
    auto &block = query.native_blocks.front(); block.inputs.push_back({3,0,"t",definition.schema});
    block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(
        test::query_column(query,1,"k"),test::query_column(query,3,"k"))}); block.join_root = 5;
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
        {"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")},
        {"tv",test::query_column(query,3,"v")}});
    const auto right = "read_parquet("+sql_string(tables.at("r").files.front().string())+")";
    auto expected = rows(db,"SELECT l.k,l.v,r.v,t.v FROM "+left+" l JOIN "+right+
        " r ON l.k=r.k JOIN "+right+" t ON l.k=t.k"); std::sort(expected.begin(),expected.end());
    for (bool aggregate : {false,true}) {
        if (aggregate) {
            const auto key = test::query_column(query,1,"k");
            block.aggregation = true; block.groups = {key};
            block.aggregates = {{"sum",{TypeKind::Double},{cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})}}};
            test::query_outputs(query,{{"k",key},{"total",test::aggregate_reference({TypeKind::Double},1)}});
            expected = rows(db,"SELECT l.k,sum(l.v::DOUBLE) FROM "+left+" l JOIN "+right+
                " r ON l.k=r.k JOIN "+right+" t ON l.k=t.k GROUP BY l.k");
            std::sort(expected.begin(),expected.end());
        }
        size_t unfused = 0;
        for (bool enabled : {true}) {
            NativePlanningOptions options; options.state_aggregates = aggregate;
            options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
            auto plan = compile_native_query(query,tables,3,options);
            const auto proof = expand_native_execution_regions_for_validation(plan);
            check(plan.stages.size() < proof.stages.size(), "default regions retained operator Stages");
            bool map = false, partial = false;
            for (const auto &stage : plan.stages) if (is_native_region(*stage.native_fragment)) {
                const auto region = decode_native_region(*stage.native_fragment);
                size_t builds = 0;
                for (const auto &node : region.nodes) {
                    builds += node.fragment.partitioning.scope == NativePartitionScope::BroadcastJoin;
                    partial |= node.fragment.partitioning.scope == NativePartitionScope::PartialAggregate;
                }
                if (builds == 2) {
                    map = true;
                    for (const auto &task : stage.tasks)
                        check(std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                            return port.kind == PartitionReadKind::Source;
                        }), "region probe still requires an intermediate source file");
                }
            }
            check(map, "default region did not contain the two selected broadcast Joins");
            check(!aggregate || partial, "map-side aggregate retained a separate Join output");
            verify_task_boundary_codecs(plan);
            std::string query_id = "map-contract";
            const auto wire = encode_plan(plan,query_id);
            plan = decode_plan(wire,query_id);
            test::RegisteredCoordinator coordinator(root/((enabled?"map-pipeline-on":"map-pipeline-off")+std::string(aggregate?"-aggregate":"-join")),
                {first.endpoint(),second.endpoint()});
            const auto output = coordinator.execute(plan);
            auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
            std::sort(actual.begin(),actual.end());check(actual==expected,"Map pipeline changed duplicate/NULL Join semantics");
            if (enabled) {
                auto bad = plan;
                for (auto &stage : bad.stages) if (is_native_region(*stage.native_fragment)) {
                    for (auto &task : stage.tasks) for (auto &port : task.input_ports)
                        if (port.kind == PartitionReadKind::Broadcast) { port.kind=PartitionReadKind::Narrow; break; }
                    break;
                }
                bool rejected = false;try { validate_plan(bad); } catch (const std::invalid_argument &) { rejected=true; }
                check(rejected,"Map pipeline accepted an incomplete build domain");
            }
        }
    }
    std::cout << "PASS narrow Map Join/partial aggregate execution and proof boundaries" << std::endl;
}
void verify_union_pipeline_execution(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    auto query = test::scan_query_fixture("l",tables.at("l"));
    auto a = query.native_blocks.front(), b = a;
    const auto key = test::query_column(query,1,"k");
    a.filter = comparison_expression(">",key,integer_expression(1));
    b.filter = comparison_expression("<",key,integer_expression(3));
    NativeQueryBlock combined; combined.kind = NativeQueryKind::UnionAll;
    combined.left = 1; combined.right = 2; combined.output_schema = a.output_schema;
    query.native_blocks = {a,b,combined}; query.native_root = 3;
    auto expected = rows(db,"SELECT * FROM "+left+" WHERE k>1 UNION ALL SELECT * FROM "+left+" WHERE k<3");
    std::sort(expected.begin(),expected.end());
    size_t unfused = 0;
    for (bool enabled : {true}) {
        NativePlanningOptions options; options.exchange_reuse = false;
        auto plan = compile_native_query(query,tables,3,options);
        if (!enabled) unfused = plan.stages.size();
        else {
            check(plan.stages.size() < expand_native_execution_regions_for_validation(plan).stages.size(),"Union region retained branch copy Stages");
            check(std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){
                return !stage.native_variants.empty();}),"Union lost heterogeneous branch computations");
        }
        const std::string id = "union-pipeline";
        const auto wire = encode_plan(plan,id);
        if (enabled) check(wire.rfind("CSPARK_EXECUTION_PLAN 25\n",0)==0,"Union missing versioned Task computations");
        plan = decode_plan(wire,id);
        if (enabled) {
            auto sparse = plan; sparse.stages.back().tasks.front().partition_id = UINT32_MAX;
            const auto restored = decode_plan(encode_plan(sparse,id),id);
            check(restored.stages.back().tasks.front().partition_id == UINT32_MAX,
                "Union codec truncated a sparse parent partition identity");
            auto bad = plan; bad.stages.back().tasks.front().native_variant = 129;
            bool rejected = false; try { validate_plan(bad); } catch (const std::exception &) { rejected = true; }
            check(rejected,"Union accepted an unknown Task computation");
        }
        test::RegisteredCoordinator coordinator(root/(enabled?"union-pipeline-on":"union-pipeline-off"),
            {first.endpoint(),second.endpoint()});
        const auto output = coordinator.execute(plan);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end()); check(actual==expected,"Union pipeline changed branch filters or duplicate rows");
    }
    // Grouped branches retain independent bucket domains after Union
    // concatenates their Task computations.
    auto singleton = tables;
    auto grouped = aggregate_query(singleton.at("l"),true);
    auto ga = grouped.native_blocks.front(), gb = ga;
    const auto gk = test::query_column(grouped,1,"k");
    ga.filter = comparison_expression(">",gk,integer_expression(1));
    gb.filter = comparison_expression("<",gk,integer_expression(3));
    NativeQueryBlock gu; gu.kind = NativeQueryKind::UnionAll;
    gu.left = 1; gu.right = 2; gu.output_schema = ga.output_schema;
    grouped.native_blocks = {ga,gb,gu}; grouped.native_root = 3;
    NativePlanningOptions grouped_options; grouped_options.exchange_reuse = false;
    const auto complete = compile_native_query(grouped,singleton,3,grouped_options);
    bool complete_branch = false;
    for (const auto &stage : expand_native_execution_regions_for_validation(complete).stages) if (stage.tasks.size()>1)
        for (const auto &task : stage.tasks) if (plan_native_fragment(stage,task).partitioning.scope==NativePartitionScope::HashAggregate)
            complete_branch |= std::any_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                return port.kind==PartitionReadKind::Shuffle;
            });
    check(complete_branch,"Union did not exercise grouped aggregate branch domains");
    test::RegisteredCoordinator grouped_coordinator(root/"union-complete-branches",{first.endpoint(),second.endpoint()});
    const auto output = grouped_coordinator.execute(complete);
    const auto one = left;
    auto grouped_expected = rows(db,"SELECT k,sum(v::DOUBLE) FROM "+one+" WHERE k>1 GROUP BY k UNION ALL SELECT k,sum(v::DOUBLE) FROM "+one+" WHERE k<3 GROUP BY k");
    auto grouped_actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
    std::sort(grouped_expected.begin(),grouped_expected.end()); std::sort(grouped_actual.begin(),grouped_actual.end());
    check(grouped_actual==grouped_expected,"Union lost complete-group or branch multiplicity semantics");
    auto incomplete = expand_native_execution_regions_for_validation(complete);
    bool changed = false;
    for (auto &stage : incomplete.stages) if (!changed && std::all_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task) {
        return std::all_of(task.input_ports.begin(),task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Source;});
    })) {
        auto extra = stage.tasks.front(); extra.id = 999;
        stage.tasks.push_back(std::move(extra)); changed = true;
    }
    check(changed,"complete branch fixture lost its source producer");
    bool rejected = false; try { validate_plan(incomplete); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected,"Union accepted an incomplete branch as a complete aggregate domain");
    std::cout << "PASS heterogeneous Union pipeline execution and saved Task variants" << std::endl;
}
void verify_composable_optimizations(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db,
    const std::string &left, const std::string &right) {
    // Three independently bound copies of a computation. Only the second and
    // third are build results: sharing them requires canonicalizing the Join.
    auto inner = test::join_query_fixture(tables,"l","r");
    auto query = test::join_query_fixture(tables,"l","l");
    auto outer = query.native_blocks.front();
    outer.inputs = {{0,1,"s",inner.native_blocks.front().output_schema},
        {0,2,"r",inner.native_blocks.front().output_schema}, {0,3,"t",inner.native_blocks.front().output_schema}};
    outer.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    outer.joins.push_back({0,3,4,NativeJoinKind::Inner,
        comparison_expression("=",bind_column(2,"r",outer.inputs[1].schema,"k"),bind_column(3,"t",outer.inputs[2].schema,"k"))});
    outer.join_root = 5;
    query.relational = inner.relational;
    query.native_blocks = {inner.native_blocks.front(),inner.native_blocks.front(),inner.native_blocks.front(),outer};
    query.native_root = 4;
    for (bool changed : {false,true}) {
        auto candidate = query;
        if (changed) candidate.native_blocks[1].joins.back().condition = boolean_expression(ExpressionKind::And,
            {candidate.native_blocks[1].joins.back().condition,
             comparison_expression("<",test::query_column(inner,1,"v"),test::query_column(inner,2,"v"))});
        PhysicalBuildOptions options; options.buckets = 3; options.join_strategy = JoinStrategy::BroadcastRight;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        auto build = build_native_physical_query(candidate,tables,options);
        auto prepared = physical::prepare_physical_plan(std::move(build.plan));
        const auto partitions = physical::lower_physical_partitions(prepared);
        const auto analysis = analyze_native_exchange_reuse(*build.session,prepared,partitions);
        size_t joined_builds = 0;
        for (const auto &reuse : analysis.candidates) {
            auto id = prepared.plan().node(reuse.requested.node).inputs().front().producer.node;
            while (prepared.plan().node(id).kind() == physical::PhysicalNodeKind::PartitionLocal)
                id = prepared.plan().node(id).inputs().front().producer.node;
            joined_builds += prepared.plan().node(id).kind() == physical::PhysicalNodeKind::BroadcastJoin;
        }
        check(changed ? joined_builds == 0 : joined_builds > 0,
            "canonical Join result reuse ignored repeated computation or residual predicate");
    }
    const auto joined = "(SELECT l.k,l.v FROM "+left+" l JOIN "+right+" r ON l.k=r.k)";
    auto expected = rows(db,"SELECT a.k,a.v FROM "+joined+" a JOIN "+joined+" b ON a.k=b.k JOIN "+joined+" c ON b.k=c.k");
    std::sort(expected.begin(),expected.end());
    for (bool reuse : {false,true}) {
        NativePlanningOptions options; options.exchange_reuse = reuse; options.join_strategy = JoinStrategy::BroadcastRight;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        auto plan = compile_native_query(query,tables,3,options);
        test::RegisteredCoordinator coordinator(root/(reuse?"canonical-join-on":"canonical-join-off"),{first.endpoint(),second.endpoint()});
        const auto output = coordinator.execute(plan);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end()); check(actual==expected,"canonical Join reuse changed NULL/duplicate multiplicity");
    }
    // Union's grouped branch computations are independent read groups, even
    // after their result is attached directly to a new Shuffle writer.
    auto aggregate = aggregate_query(tables.at("l"),true);
    auto a = aggregate.native_blocks.front(), b = a;
    a.filter = comparison_expression(">",test::query_column(aggregate,1,"k"),integer_expression(1));
    b.filter = comparison_expression("<",test::query_column(aggregate,1,"k"),integer_expression(3));
    NativeQueryBlock united; united.kind = NativeQueryKind::UnionAll;
    united.left = 1; united.right = 2; united.output_schema = a.output_schema;
    auto final = test::scan_query_fixture("l",TableDefinition({},a.output_schema));
    auto &finish = final.native_blocks.front(); finish.aggregation = true;
    finish.groups = {test::query_column(final,1,"k")};
    finish.aggregates = {{"sum",{TypeKind::Double},{test::query_column(final,1,"total")}}};
    test::query_outputs(final,{{"k",test::query_column(final,1,"k")},{"total",test::aggregate_reference({TypeKind::Double},1)}});
    finish.inputs.front().source = 0; finish.inputs.front().query = 3;
    aggregate.native_blocks = {a,b,united,finish}; aggregate.native_root = 4;
    NativePlanningOptions options; options.exchange_reuse = false;
    const auto plan = compile_native_query(aggregate,tables,8,options);
    const auto branch = std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage){
        return stage.shuffle_reads.size()>1 && !stage.exchanges.empty();
    });
    check(branch != plan.stages.end(),"Union fusion lost independent read groups before output Exchange");
    auto corrupt = plan;
    auto &bad = *std::find_if(corrupt.stages.begin(),corrupt.stages.end(),[&](const auto &stage){return stage.id == branch->id;});
    ++bad.tasks.front().native_variant;
    const auto different = [&](const ExecutionPlan &candidate) {
        try { return !same_adaptive_plan(plan,candidate); }
        catch (const std::exception &) { return true; }
    };
    check(different(corrupt),"adaptive snapshot ignored Task variant selection");
    if (!bad.native_variants.empty()) {
        bad = *branch; bad.native_variants.front().output_schema.front().name += "_changed";
        check(different(corrupt),"adaptive snapshot ignored variant computations");
    }
    auto answer = rows(db,"SELECT k,sum(total) FROM (SELECT k,sum(v::DOUBLE) total FROM "+left+
        " WHERE k>1 GROUP BY k UNION ALL SELECT k,sum(v::DOUBLE) total FROM "+left+" WHERE k<3 GROUP BY k) x GROUP BY k");
    std::sort(answer.begin(),answer.end());
    for (bool enabled : {false,true}) {
        NetworkOptions runtime; runtime.aqe_rules.coalesce = enabled;
        std::set<uint32_t> dispatched;
        SchedulingHooks hooks; hooks.reserve = [&](const SchedulingWorker &,const TaskIdentity &id) {
            if (id.stage_id == branch->id) dispatched.insert(id.task_id); return true;
        };
        const auto job = root/(enabled?"branch-coalesce-on":"branch-coalesce-off");
        test::RegisteredCoordinator coordinator(job,{first.endpoint(),second.endpoint()},runtime,hooks);
        const auto output = coordinator.execute(decode_plan(encode_plan(plan,"branch-read"),"branch-read"));
        check(dispatched.size() == (enabled?branch->shuffle_reads.size():branch->tasks.size()),
            "independent branch Shuffle reads did not coalesce before output Exchange");
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        std::sort(actual.begin(),actual.end()); check(actual == answer,"branch coalesce/output remapping changed results");
    }
    std::cout<<"PASS canonical Join builds and independent Union Shuffle reads with output Exchange"<<std::endl;
}
void verify_variable_size_broadcast(const fs::path &root, WorkerServer &first,
    WorkerServer &second, DuckDBExecutor &db) {
    namespace p = lemo::physical;
    const auto left = root/"size-left.parquet", right = root/"size-right.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,'one'::VARCHAR,'x'::BLOB),(1,'duplicate','y'),(2,'two','z'),(NULL,'null','n')) t(k,v,payload)) TO " + sql_string(left.string()) + " (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,'match'::VARCHAR,'p'::BLOB),(1,'again','q'),(3,'other','r')) t(k,v,payload)) TO " + sql_string(right.string()) + " (FORMAT PARQUET)");
    TableCatalog tables{{"l",discover_parquet_table({left,left})},{"r",discover_parquet_table({right})}};
    tables.at("l").statistics->data_bytes = 100000000;
    tables.at("r").statistics->data_bytes = 20000;
    ColumnStatistics text; text.type = tables.at("r").schema[1].type; text.average_width = 80;
    tables.at("r").statistics->columns[2] = text;
    auto scan = build_native_physical_query(test::scan_query_fixture("r",tables.at("r")),tables);
    const auto &scan_estimate = scan.plan.plan().estimates().at(scan.plan.plan().result().root);
    check(scan_estimate.average_widths.size() == 1 && scan_estimate.average_widths.begin()->second == 80,
        "provided source average length did not reach the physical estimate");
    for (bool enabled : {false,true}) {
        auto query = test::join_query_fixture(tables,"l","r");
        test::query_outputs(query,{{"k",test::query_column(query,1,"k")},
            {"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")}});
        NativePlanningOptions options; options.auto_broadcast = enabled;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        const auto plan = compile_native_query(query,tables,3,options);
        size_t broadcasts = 0;
        for (const auto &stage : expand_native_execution_regions_for_validation(plan).stages) if (stage.native_fragment &&
            stage.native_fragment->partitioning.scope == NativePartitionScope::BroadcastJoin) ++broadcasts;
        check(broadcasts == (enabled ? 1U : 0U),"VARCHAR/BLOB source did not respect automatic broadcast selection");
        test::RegisteredCoordinator coordinator(root/(enabled ? "variable-broadcast-on" : "variable-broadcast-off"),
            {first.endpoint(),second.endpoint()});
        const auto output = coordinator.execute(plan);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        auto expected = rows(db,"SELECT l.k,l.v,r.v FROM read_parquet(["+sql_string(left.string())+","+
            sql_string(left.string())+"]) l JOIN read_parquet("+sql_string(right.string())+") r ON l.k=r.k");
        std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end());
        check(actual == expected,"variable-size broadcast changed NULL/duplicate result bag");
    }
    // An IN subquery creates a real native Semi Join. Its result must retain a
    // usable estimate without claiming that every preserved-side row matched.
    auto query = test::join_query_fixture(tables,"l","r");
    auto owner = query.native_blocks.front();
    NativeQueryBlock inner; inner.parent = 2; inner.inputs = {owner.inputs[1]};
    inner.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; inner.join_root = 1;
    inner.projections = {{"k",bind_column(1,"r",tables.at("r").schema,"k")}};
    inner.output_schema = {{1,"k",{TypeKind::BigInt},true}};
    owner.inputs.resize(1); owner.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; owner.join_root = 1;
    BoundExpression rhs{ExpressionKind::Scalar,{TypeKind::BigInt},true};
    rhs.name = "__cspark_native_subquery_column"; rhs.integer = 1;
    owner.subqueries = {{NativeQuerySubqueryKind::Any,1,comparison_expression("=",
        test::query_column(query,1,"k"),std::make_shared<const BoundExpression>(rhs))}};
    BoundExpression reference{ExpressionKind::Scalar,{TypeKind::Boolean},true};
    reference.name = "__cspark_native_subquery"; reference.integer = 1;
    owner.filter = std::make_shared<const BoundExpression>(reference);
    query.native_blocks = {inner,owner}; query.native_root = 2; query.native_query_version = 20;
    PhysicalBuildOptions options;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
    auto build = build_native_physical_query(query,tables,options);
    bool semi = false;
    for (const auto &entry : build.plan.plan().nodes()) {
        if (entry.second->kind() != p::PhysicalNodeKind::HashPartitionedJoin) continue;
        const auto &join = dynamic_cast<const p::HashPartitionedJoinNode &>(*entry.second).parameters();
        if (join.type != p::JoinType::LeftSemi && join.type != p::JoinType::RightSemi) continue;
        const auto &estimate = build.plan.plan().estimates().at({entry.first,0});
        check(estimate.bytes && !estimate.rows && estimate.row_upper == 8,
            "Semi Join lost its size or invented an exact output count");
        semi = true;
    }
    check(semi,"IN-subquery statistics fixture did not produce a Semi Join");
}
void verify_automatic_broadcast_execution(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    // Repeated source occurrences exercise a multi-partition probe and bag multiplicity.
    const auto right_file = tables.at("r").files.front();
    tables.at("r").files.push_back(right_file);
    const auto right = "read_parquet([" + sql_string(right_file.string()) + "," + sql_string(right_file.string()) + "])";
    struct Case { NativeJoinKind kind; int build; bool enabled; JoinStrategy strategy; bool null_safe=false; bool residual=false; bool empty_build=false; };
    const std::vector<Case> cases{
        {NativeJoinKind::Inner,0,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,1,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,-1,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,0,false,JoinStrategy::Auto},
        {NativeJoinKind::Inner,0,true,JoinStrategy::Shuffle},
        {NativeJoinKind::Inner,-1,false,JoinStrategy::BroadcastRight},
        {NativeJoinKind::Left,1,true,JoinStrategy::Auto},
        {NativeJoinKind::Right,0,true,JoinStrategy::Auto},
        {NativeJoinKind::Inner,0,true,JoinStrategy::Auto,true},
        {NativeJoinKind::Inner,1,true,JoinStrategy::Auto,false,true},
        {NativeJoinKind::Inner,0,true,JoinStrategy::Auto,false,false,true},
        {NativeJoinKind::Left,1,true,JoinStrategy::Auto,false,false,true},
        {NativeJoinKind::Right,0,true,JoinStrategy::Auto,false,false,true}};
    for(size_t index=0;index<cases.size();++index) {
        const auto &scenario=cases[index];
        auto fixed=tables;
        fixed.at("l").statistics.reset(); fixed.at("r").statistics.reset();
        if(scenario.empty_build) {
            auto &source=fixed.at(scenario.build ? "r" : "l");
            source.files.clear(); source.empty_source=true;
        }
        if(scenario.build>=0) {
            auto &statistics=fixed.at(scenario.build ? "r" : "l").statistics;
            statistics=TableStatistics{0,240}; statistics->rows_known=false;
        }
        auto query=test::join_query_fixture(fixed,"l","r",scenario.kind,scenario.null_safe);
        test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},{"rv",test::query_column(query,2,"v")}});
        if(scenario.residual) query.native_blocks[0].joins.back().condition=boolean_expression(ExpressionKind::And,
            {query.native_blocks[0].joins.back().condition,comparison_expression("<",test::query_column(query,1,"v"),test::query_column(query,2,"v"))});
        NativePlanningOptions options; options.join_strategy=scenario.strategy; options.auto_broadcast=scenario.enabled;
        options.reuse_hash_partitioning=index%2==0;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        const auto plan=compile_native_query(query,fixed,3,options);
        const bool broadcast=scenario.strategy==JoinStrategy::BroadcastRight ||
            (scenario.strategy==JoinStrategy::Auto && scenario.enabled && scenario.build>=0);
        size_t consumers=0;
        for(const auto &stage:expand_native_execution_regions_for_validation(plan).stages) {
            const auto &contract=stage.native_fragment->partitioning;
            if(contract.scope!=NativePartitionScope::BroadcastJoin && contract.scope!=NativePartitionScope::HashJoin)continue;
            ++consumers;
            check((contract.scope==NativePartitionScope::BroadcastJoin)==broadcast,"automatic plan selected wrong Join implementation");
            if(broadcast) {
                const int build=scenario.strategy==JoinStrategy::BroadcastRight ? 1 : scenario.build;
                check(contract.broadcast && contract.broadcast->build_port==contract.keys[build].port,
                    "installed broadcast lost logical side identity");
                check(stage.tasks.size()==2,"broadcast did not retain probe source partitions");
                for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)
                    check(port.kind==(port.port==contract.broadcast->build_port ? PartitionReadKind::Broadcast : PartitionReadKind::Narrow),
                        "installed build/probe read kind mismatch");
            }
        }
        check(consumers==1,"automatic fixture lost Join consumer");
        auto forged=expand_native_execution_regions_for_validation(plan);
        if(broadcast) {
            for(auto &stage:forged.stages)if(stage.native_fragment->partitioning.broadcast)
                std::swap(stage.native_fragment->partitioning.broadcast->build_port,stage.native_fragment->partitioning.broadcast->probe_port);
            bool rejected=false;try{validate_plan(forged);}catch(const std::invalid_argument &){rejected=true;}
            check(rejected,"swapped broadcast roles accepted existing Task reads");
        }
        std::string join="JOIN";
        if(scenario.kind==NativeJoinKind::Left)join="LEFT JOIN";
        if(scenario.kind==NativeJoinKind::Right)join="RIGHT JOIN";
        const auto left_sql=scenario.empty_build && scenario.build==0 ? "(SELECT * FROM "+left+" WHERE false)" : left;
        const auto right_sql=scenario.empty_build && scenario.build==1 ? "(SELECT * FROM "+right+" WHERE false)" : right;
        const auto sql="SELECT l.k,l.v AS lv,r.v AS rv FROM "+left_sql+" l "+join+" "+right_sql+
            " r ON l.k "+(scenario.null_safe ? "IS NOT DISTINCT FROM" : "=")+" r.k"+(scenario.residual ? " AND l.v<r.v" : "");
        test::RegisteredCoordinator coordinator(root/("auto-broadcast-"+std::to_string(index)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(plan);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");auto expected=rows(db,sql);
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"automatic broadcast differs from oracle: "+std::to_string(index));
    }
}
// Optional diagnostic against an existing saved plan; not a latency assertion or
// query rerun. Alternate the two paths to reduce ordering/cache bias.
void benchmark_aqe_snapshot() {
    const auto path = lemo::get_environment("LEMO_AQE_SNAPSHOT_PLAN");
    if (!path) return;
    std::ifstream input(path);
    check(bool(input), "snapshot benchmark plan missing");
    const std::string text((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
    std::istringstream header(text); std::string magic, field, query; unsigned version = 0;
    header >> magic >> version >> field >> std::quoted(query);
    check(magic == "CSPARK_EXECUTION_PLAN" && field == "query", "invalid benchmark plan header");
    const auto plan = decode_plan(text, query);
    const auto seed = make_plan_snapshot(plan, query);
    check(seed->wire() == text, "snapshot export changed saved plan bytes");
    std::vector<double> object_ms, codec_ms, copy_ms, move_ms, validation_ms, expand_ms, expanded_validation_ms, reads_ms, reuse_ms;
    for (unsigned round = 0; round < 7; ++round) {
        for (unsigned step = 0; step < 2; ++step) {
            const bool object = (round + step) % 2 == 0;
            const auto begin = std::chrono::steady_clock::now();
            if (object) {
                const auto snapshot = make_plan_snapshot(plan, query);
                check(snapshot->wire_size().bytes == seed->wire_size().bytes, "benchmark size differs");
            } else {
                // Former snapshot path: same encoder traversal followed by the full decoder.
                const auto encoded = seed->wire();
                const auto decoded = decode_plan(encoded, query);
                check(decoded.stages.size() == plan.stages.size(), "benchmark graph differs");
            }
            const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count();
            (object ? object_ms : codec_ms).push_back(ms);
        }
    }
    for (unsigned round = 0; round < 7; ++round) {
        auto begin = std::chrono::steady_clock::now();
        const auto reused = make_plan_snapshot(plan,query,seed);
        reuse_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
        check(reused->validation_reuse().checked_stages == 0 && reused->validation_reuse().reused_stages > 0,
            "unchanged saved plan did not reuse validation");
        begin = std::chrono::steady_clock::now();
        auto workspace = plan;
        copy_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
        const auto stages_address = workspace.stages.data();
        begin = std::chrono::steady_clock::now();
        const auto frozen = make_plan_snapshot(std::move(workspace), query);
        move_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
        check(frozen->plan().stages.data() == stages_address, "freezing copied the completed candidate");
        begin = std::chrono::steady_clock::now();
        validate_plan(plan);
        validation_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
        begin = std::chrono::steady_clock::now();
        const auto expanded = expand_native_execution_regions_for_validation(plan);
        expand_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
        begin = std::chrono::steady_clock::now();
        validate_typed_execution_plan(expanded);
        expanded_validation_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
        begin = std::chrono::steady_clock::now();
        for (const auto &stage : plan.stages) if (!stage.shuffle_reads.empty())
            (void)analyze_physical_shuffle_reads(plan,stage);
        reads_ms.push_back(std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - begin).count());
    }
    std::sort(reuse_ms.begin(), reuse_ms.end());
    std::sort(copy_ms.begin(), copy_ms.end()); std::sort(move_ms.begin(), move_ms.end());
    std::sort(validation_ms.begin(), validation_ms.end());
    std::sort(expand_ms.begin(), expand_ms.end()); std::sort(expanded_validation_ms.begin(), expanded_validation_ms.end());
    std::sort(reads_ms.begin(), reads_ms.end());
    std::sort(object_ms.begin(), object_ms.end()); std::sort(codec_ms.begin(), codec_ms.end());
    std::cout << "AQE snapshot benchmark bytes=" << seed->wire_size().bytes << " pairs=7 object_median_ms="
        << object_ms[3] << " codec_median_ms=" << codec_ms[3] << " copy_median_ms=" << copy_ms[3]
        << " move_snapshot_median_ms=" << move_ms[3] << " validation_median_ms=" << validation_ms[3] << " region_expand_median_ms=" << expand_ms[3]
        << " reuse_snapshot_median_ms=" << reuse_ms[3] << " expanded_validation_median_ms=" << expanded_validation_ms[3] << " read_analysis_median_ms=" << reads_ms[3] << '\n';
}
void verify_physical_coalesce(const TableCatalog &tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db, const std::string &left) {
    auto query = aggregate_query(tables.at("l"), true);
    // Independent GROUPING SETS branches retain separate bucket domains.
    // Coalescing one grouped occurrence must not merge the global occurrence.
    {
        auto grouping = aggregate_query(tables.at("l"), true);
        grouping.native_blocks[0].grouping_sets = {{0}, {}, {0}};
        grouping.native_blocks[0].parent = 2;
        NativeQueryBlock outer;
        outer.inputs = {{0,1,"g",grouping.native_blocks[0].output_schema}};
        outer.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; outer.join_root = 1;
        outer.projections = {{"k",bind_column(1,"g",outer.inputs[0].schema,"k")},
            {"total",bind_column(1,"g",outer.inputs[0].schema,"total")}};
        outer.output_schema = outer.inputs[0].schema;
        outer.parent = 3;
        NativeQueryWindow rank; rank.function = "rank"; rank.type = {TypeKind::BigInt};
        rank.partitions = {outer.projections[0].expression};
        rank.order = {{outer.projections[1].expression,true,false}};
        outer.windows = {rank};
        BoundExpression reference{ExpressionKind::Scalar,rank.type,true};
        reference.name = "__cspark_native_window"; reference.integer = 1;
        outer.projections.push_back({"rk",std::make_shared<const BoundExpression>(reference)});
        outer.output_schema.push_back({3,"rk",rank.type,true});
        NativeQueryBlock filtered;
        filtered.inputs = {{0,2,"w",outer.output_schema}};
        filtered.joins = {{1,0,0,NativeJoinKind::Inner,{}}}; filtered.join_root = 1;
        filtered.output_schema = outer.output_schema;
        for (const auto &field : filtered.output_schema)
            filtered.projections.push_back({field.name,bind_column(1,"w",filtered.output_schema,field.name)});
        filtered.filter = comparison_expression("<=",filtered.projections.back().expression,integer_expression(2));
        grouping.native_blocks.push_back(outer); grouping.native_blocks.push_back(filtered);
        grouping.native_root = 3; grouping.native_query_version = 20;
        NativePlanningOptions grouping_options;
        grouping_options.optimizer.rules[NativeOptimizerRule::WindowGroupLimit] = true;
        const auto grouped_plan = compile_native_query(grouping, tables, 8, grouping_options);
        const auto branches = std::find_if(grouped_plan.stages.begin(),grouped_plan.stages.end(),
            [](const auto &stage) { return stage.tasks.size() == 17; });
        check(branches != grouped_plan.stages.end(),"grouping fixture lost its two grouped and one global domains");
        check(branches->shuffle_reads.size() == 2,
            "independent grouping branches with local ranking lost adaptive read domains");
        std::set<uint32_t> grouped_tasks;
        for (const auto &read : branches->shuffle_reads) {
            check(read.tasks.size() == 8,"grouped occurrence lost its original buckets");
            grouped_tasks.insert(read.tasks.begin(),read.tasks.end());
        }
        check(grouped_tasks.size() == 16,"grouped occurrences share an adaptive task domain");
        const auto global = std::find_if(branches->tasks.begin(),branches->tasks.end(),
            [&](const auto &task) { return !grouped_tasks.count(task.id); });
        check(global != branches->tasks.end() &&
            analyze_physical_shuffle_reads(grouped_plan,*branches).skipped.count(global->id),
            "global grouping occurrence entered a hash-bucket read group");
        auto expected = rows(db,"SELECT * FROM (SELECT k,total,rank() OVER (PARTITION BY k ORDER BY total DESC) rk "
            "FROM (SELECT k,sum(v::DOUBLE) total FROM " + left + " GROUP BY GROUPING SETS ((k),(),(k)))) WHERE rk<=2");
        std::sort(expected.begin(),expected.end());
        auto no_reads = grouping_options; no_reads.adaptive_coalesce = false;
        const auto unannotated = compile_native_query(grouping,tables,8,no_reads);
        for (unsigned mode = 0; mode < 4; ++mode) {
            const auto &execution = mode == 2 ? unannotated : grouped_plan;
            NetworkOptions runtime; runtime.aqe_enabled = mode != 0;
            runtime.aqe_rules.coalesce = mode != 3;
            runtime.aqe_rules.broadcast = false; runtime.aqe_rules.skew = false;
            std::set<uint32_t> dispatched;
            SchedulingHooks hooks;
            hooks.reserve = [&](const SchedulingWorker &,const TaskIdentity &identity) {
                if (identity.stage_id == branches->id) dispatched.insert(identity.task_id);
                return true;
            };
            test::RegisteredCoordinator coordinator(root/("grouping-rank-coalesce-"+std::to_string(mode)),
                {first.endpoint(),second.endpoint()},runtime,hooks);
            auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(coordinator.execute(execution).string())+")");
            std::sort(actual.begin(),actual.end());
            check(actual == expected,"grouping/rank coalesce changed NULL, duplicate or tie results");
            check(dispatched.size() == (mode == 1 ? 3 : 17) && dispatched.count(global->id),
                "grouping/rank coalesce failed to preserve the independent global occurrence");
        }
    }
    const auto plan = compile_native_query(query, tables, 8);
    const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(),
        [](const auto &stage) { return !stage.shuffle_reads.empty(); });
    check(sink != plan.stages.end(), "physical grouped aggregate has no adaptive read contract");
    const auto wire = encode_plan(plan, "coalesce-contract");
    check(wire.rfind("CSPARK_EXECUTION_PLAN 25\n",0) == 0, "Shuffle read requires the current plan wire version");
    check(same_adaptive_plan(plan,decode_plan(wire,"coalesce-contract")), "physical read codec round trip");
    NativePlanningOptions disabled_options; disabled_options.adaptive_coalesce = false;
    const auto disabled_plan = compile_native_query(query, tables, 8, disabled_options);
    check(std::none_of(disabled_plan.stages.begin(), disabled_plan.stages.end(),
        [](const auto &stage) { return !stage.shuffle_reads.empty(); }),
        "disabled compilation emitted AQE read contracts");
    check(encode_plan(disabled_plan,"coalesce-contract").rfind("CSPARK_EXECUTION_PLAN 25\n",0) == 0,
        "AQE-off compilation lost the mandatory shared dependency encoding");
    // Compare lowering with exactly the same selected physical graph/session.
    // Off must differ only by the absent optional AQE descriptors.
    PhysicalBuildOptions build_options; build_options.buckets = 8;
    auto build = build_native_physical_query(query,tables,build_options);
    auto prepared = physical::prepare_physical_plan(std::move(build.plan));
    const auto partitioned = physical::lower_physical_partitions(prepared);
    const auto factory = [&](const physical::FragmentRequest &request) {
        return encode_native_region(*build.session,request);
    };
    auto reference = physical::lower_physical_stages(prepared,partitioned,factory).execution;
    const auto off = physical::lower_physical_stages(prepared,partitioned,factory,
        physical::PhysicalStageLoweringOptions{false}).execution;
    for (auto &stage : reference.stages) { stage.shuffle_reads.clear(); }
    check(encode_plan(reference,"coalesce-contract") == encode_plan(off,"coalesce-contract"),
        "disabled lowering changed computation, tasks, Exchange or input/output contracts");
    auto malformed = plan;
    auto &bad = std::find_if(malformed.stages.begin(),malformed.stages.end(),[&](const auto &s){return s.id==sink->id;})->shuffle_reads.front();
    bad.boundaries[1] = 0;
    bool rejected = false;
    try { validate_plan(malformed); } catch (const std::exception &) { rejected = true; }
    check(rejected,"physical read accepted an overlapping bucket interval");
    auto changed_fragment = plan;
    changed_fragment.stages.front().native_fragment->output_schema.front().name += "_changed";
    bool different = false;
    try { different = !same_adaptive_plan(plan,changed_fragment); }
    catch (const std::exception &) { different = true; }
    check(different, "adaptive snapshot ignored a changed native fragment");
    const auto parent_id = sink->tasks.front().inputs.front().producer->stage_id;
    const auto &parent = *std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==parent_id;});
    std::vector<ResultManifest> manifests;
    for (const auto &task : parent.tasks) {
        ResultManifest manifest{{"coalesce-contract",parent_id,task.id,0},{}};
        for (const auto &port : task.output_ports)
            for (uint32_t bucket=0;bucket<port.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/coalesce-block-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,port.port});
        manifests.push_back(std::move(manifest));
    }
    OutputTracker materialization(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
    lemo::test::register_outputs(materialization,manifests);
    const auto &view = *materialization.complete(parent_id);
    auto stale = view; stale.generation = 0;
    rejected = false;
    try { (void)coalesce_shuffle_reads(plan,sink->id,stale); }
    catch (const std::exception &) { rejected = true; }
    check(rejected,"physical coalesce accepted unversioned materialization");
    auto incomplete = view;
    auto partial = std::make_shared<ResultManifest>(*incomplete.blocks.producers.back());
    partial->outputs.pop_back();
    incomplete.blocks.producers.back() = std::move(partial);
    rejected = false;
    try { (void)coalesce_shuffle_reads(plan,sink->id,incomplete); }
    catch (const std::exception &) { rejected = true; }
    check(rejected,"physical coalesce accepted incomplete selected blocks");
    const auto decision = coalesce_shuffle_reads(plan,sink->id,view);
    check(decision && decision->task_groups.size()==1,"native physical coalesce produced no reduction");
    AdaptiveDecisionDiagnostic choice;
    AdaptiveOptimizationOptions rules;
    check(select_adaptive_plan(plan,sink->id,view,nullptr,rules,&choice).has_value() &&
        choice.coalesce==AdaptiveCandidateResult::Selected,"coalesce selection diagnostic lost");
    auto large_manifests = manifests;
    for (auto &manifest : large_manifests) for (auto &output : manifest.outputs) output.bytes = 2*1024*1024;
    OutputTracker large_materialization(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
    lemo::test::register_outputs(large_materialization,large_manifests);
    const auto &large_view = *large_materialization.complete(parent_id);
    rules.coalesce_parallelism = 8;
    check(!select_adaptive_plan(plan,sink->id,large_view,nullptr,rules,&choice),
        "parallelism-first coalesce collapsed substantial partitions");
    rules.coalesce_parallelism = 1;
    check(select_adaptive_plan(plan,sink->id,large_view,nullptr,rules,&choice).has_value(),
        "single-slot coalesce failed to combine substantial partitions");
    rules.coalesce=false;
    check(!select_adaptive_plan(plan,sink->id,view,nullptr,rules,&choice) &&
        choice.coalesce==AdaptiveCandidateResult::Disabled,"disabled coalesce diagnostic lost");
    benchmark_aqe_snapshot();
    AdaptivePlanState runtime(plan,"coalesce-contract");
    const auto snapshot=make_plan_snapshot(plan,"coalesce-contract");
    check(snapshot->wire()==wire && same_adaptive_plan(snapshot->plan(),plan),
        "owned snapshot changed wire/graph contracts");
    validate_output_action(*snapshot,false);
    bool wrong_action=false;
    try { validate_output_action(*snapshot,true); } catch(const std::exception &) { wrong_action=true; }
    check(wrong_action,"validated snapshot bypassed output action checks");
    const auto reused_snapshot = make_plan_snapshot(plan,"coalesce-contract",snapshot);
    check(reused_snapshot->validation_reuse().reused_stages > 0 &&
        reused_snapshot->validation_reuse().checked_stages == 0 && reused_snapshot->wire() == wire,
        "unchanged graph did not reuse immutable validation evidence");
    auto changed_header = plan; changed_header.strategy_reason += " changed";
    check(make_plan_snapshot(changed_header,"coalesce-contract",snapshot)->validation_reuse().reused_stages == 0,
        "changed graph header reused incompatible validation evidence");
    const auto compare_validation = [&](const ExecutionPlan &candidate) {
        bool full_rejected = false, reuse_rejected = false;
        std::shared_ptr<const ExecutionPlanSnapshot> full, incremental;
        try { validate_plan(candidate); full = make_plan_snapshot(candidate,"coalesce-contract"); } catch(const std::exception &) { full_rejected = true; }
        try { incremental = make_plan_snapshot(candidate,"coalesce-contract",snapshot); } catch(const std::exception &) { reuse_rejected = true; }
        check(full_rejected == reuse_rejected,"validation reuse changed rejection behavior");
        if (full) check(full->wire() == incremental->wire(),"validation reuse changed accepted graph");
    };
    // Exercise changed producers, consumer bindings, identities and global
    // exits. Changes are discovered from values, never supplied by a rule.
    for (size_t index = 0; index < plan.stages.size(); ++index) for (unsigned fault = 0; fault < 9; ++fault) {
        auto candidate = plan; auto &part = candidate.stages[index];
        if (fault == 0) part.native_fragment->build_id += "invalid";
        if (fault == 1) part.tasks.push_back(part.tasks.front());
        if (fault == 2) part.tasks.front().output_ports.front().port += 100;
        if (fault == 3) part.tasks.front().inputs.clear();
        if (fault == 4) part.id = UINT32_MAX;
        if (fault == 5) candidate.result_port += 100;
        if (fault == 6) part.tasks.front().native_variant = 129;
        if (fault == 7) {
            for (auto &task : part.tasks) for (auto &input : task.inputs)
                if (input.producer) input.producer->stage_id = part.id;
        }
        if (fault == 8 && !part.exchanges.empty()) ++part.exchanges.front().buckets;
        compare_validation(candidate);
    }
    const auto check_wire_size = [&](const ExecutionPlan &value, const std::string &query) {
        const auto owned = make_plan_snapshot(value, query);
        const auto encoded = encode_plan(value, query);
        const auto size = owned->wire_size();
        check(size.bytes == encoded.size() &&
            size.quotes == uint64_t(std::count(encoded.begin(), encoded.end(), '"')) &&
            size.backslashes == uint64_t(std::count(encoded.begin(), encoded.end(), '\\')),
            "owned snapshot changed exact encoded/quoted capacity accounting");
        check(owned->wire() == encoded && same_adaptive_plan(decode_plan(encoded, query), owned->plan()),
            "owned snapshot differs from independent codec graph");
    };
    check_wire_size(plan, "coalesce-contract");
    auto escaped = plan;
    escaped.strategy_reason = "quotes \" and slash \\ and newline\n";
    check_wire_size(escaped, "quoted-\"query\\");
    auto at_capacity = plan;
    at_capacity.strategy_reason.assign(64 * 1024 * 1024 - wire.size() + plan.strategy_reason.size(), 'x');
    const auto full_snapshot = make_plan_snapshot(at_capacity, "coalesce-contract");
    check(full_snapshot->wire_size().bytes == 64 * 1024 * 1024 &&
        encode_plan(at_capacity, "coalesce-contract").size() == full_snapshot->wire_size().bytes,
        "owned snapshot changed inclusive byte-capacity boundary");
    for (unsigned fault = 0; fault < 6; ++fault) {
        auto invalid = plan;
        std::string query = "coalesce-contract";
        if (fault == 0) invalid.strategy_reason.assign(64 * 1024 * 1024, 'x');
        if (fault == 1) invalid.snapshots.resize(10001);
        if (fault == 2) invalid.strategy_reason = std::string("bad\0value", 9);
        if (fault == 3) query = std::string("bad\0query", 9);
        if (fault == 4) invalid.partition_count = 10001;
        if (fault == 5) { invalid = at_capacity; invalid.strategy_reason += 'x'; }
        bool owned_rejected = false, codec_rejected = false;
        try { (void)make_plan_snapshot(invalid, query); } catch (const std::exception &) { owned_rejected = true; }
        try { (void)encode_plan(invalid, query); } catch (const std::exception &) { codec_rejected = true; }
        check(owned_rejected && codec_rejected, "owned snapshot bypassed codec field/capacity rejection");
    }
    auto completed_workspace = plan;
    const auto moved_stages = completed_workspace.stages.data();
    const auto moved_tasks = completed_workspace.stages.front().tasks.data();
    const auto moved_snapshot = make_plan_snapshot(std::move(completed_workspace), "coalesce-contract");
    check(moved_snapshot->plan().stages.data() == moved_stages &&
        moved_snapshot->plan().stages.front().tasks.data() == moved_tasks,
        "completed candidate was copied instead of transferring ownership");
    auto independent=plan;const auto owned_snapshot=make_plan_snapshot(independent,"coalesce-contract");
    independent.stages.front().native_fragment->payload+=" mutated";
    independent.stages.front().native_fragment->output_schema.front().name += " changed";
    independent.stages.front().tasks.front().inputs.clear();
    check(same_adaptive_plan(owned_snapshot->plan(),plan),"snapshot retained caller-mutable values");
    for(unsigned fault=0;fault<3;++fault) {
        auto invalid=plan;
        if(fault==0)invalid.stages.front().native_fragment.reset();
        if(fault==1)invalid.partition_count=0;
        if(fault==2)invalid.stages.front().tasks.push_back(invalid.stages.front().tasks.front());
        rejected=false;
        try {(void)make_plan_snapshot(invalid,"coalesce-contract");}
        catch(const std::exception &){rejected=true;}
        check(rejected,"owned snapshot accepted malformed graph");
    }
    rules.coalesce=true;
    auto declined=runtime.prepare_revision(plan,sink->id,view,nullptr,rules,&choice,nullptr,
        [](const AdaptivePlanRevision &){return false;});
    check(!declined && runtime.validated_plan().matches(plan,"coalesce-contract"),"declined candidate advanced adaptive state");
    auto changed_source=view;
    rejected=false;
    try {(void)runtime.prepare_revision(plan,sink->id,changed_source,nullptr,rules,&choice,nullptr,
        [&](const AdaptivePlanRevision &){++changed_source.generation;return true;});}
    catch(const std::exception &){rejected=true;}
    check(rejected && runtime.validated_plan().matches(plan,"coalesce-contract"),"changed materialization advanced adaptive state");
    std::shared_ptr<const ExecutionPlanSnapshot> admitted_snapshot;
    const auto retained_initial = runtime.validated_plan();
    auto prepared_revision=runtime.prepare_revision(plan,sink->id,view,nullptr,rules,&choice,nullptr,
        [&](AdaptivePlanRevision copy){
            admitted_snapshot = copy.snapshot;
            static_assert(std::is_const_v<std::remove_reference_t<decltype(copy.plan())>>);
            copy.snapshot.reset(); copy.revised_stages.clear(); return true;
        });
    check(prepared_revision && same_adaptive_plan(prepared_revision->revision().plan(),decision->plan),"single-pass revision changed canonical candidate");
    const auto generated = &prepared_revision->revision();
    check(generated->snapshot && generated->snapshot->query()=="coalesce-contract" &&
        same_adaptive_plan(decode_plan(generated->snapshot->wire(),"coalesce-contract"),generated->plan()),
        "runtime candidate lost independently decodable admission snapshot");
    check(runtime.validated_plan().snapshot() == retained_initial.snapshot() &&
        prepared_revision->proof().snapshot() == admitted_snapshot && generated->snapshot == admitted_snapshot &&
        retained_initial.matches(plan,"coalesce-contract") && !retained_initial.matches(generated->plan(),"coalesce-contract"),
        "adaptive owner copied the graph or changed a retained old version");
    check(generated->snapshot->validation_reuse().reused_stages > 0 &&
        generated->snapshot->validation_reuse().checked_stages > 0,
        "changed runtime candidate did not validate changes and reuse upstream proofs");
    compare_validation(generated->plan());
    check(prepared_revision->proof().matches(generated->plan(),"coalesce-contract") &&
        !prepared_revision->proof().matches(generated->plan(),"another-query"),"adaptive proof lost query/plan identity");
    OutputTracker runtime_outputs(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
    auto modified=generated->plan();modified.stages.front().native_fragment->build_id+="-changed";
    const auto installed_revision = *generated;
    auto rejected_install = runtime.prepare_revision(plan,sink->id,view,nullptr,rules,&choice,nullptr,{});
    check(bool(rejected_install), "install failure fixture has no candidate");
    rejected=false;
    try {
        runtime.commit_revision(std::move(*rejected_install), [&](const auto &installation) {
            runtime_outputs.replace_unstarted_tasks(modified, installation.revision().revised_stages, &installation.proof());
        });
    }
    catch(const std::exception &){rejected=true;}
    check(rejected && runtime.validated_plan().snapshot() == retained_initial.snapshot(),
        "failed pre-installation check advanced adaptive state");
    runtime.commit_revision(std::move(*prepared_revision), [&](const auto &installation) {
        check(runtime.validated_plan().snapshot() == retained_initial.snapshot(),
            "adaptive state advanced before installation");
        check(installation.revision().snapshot == admitted_snapshot, "installation changed the admitted snapshot");
        runtime_outputs.replace_unstarted_tasks(installation.revision().plan(),
            installation.revision().revised_stages, &installation.proof());
    });
    check(runtime.validated_plan().snapshot() == admitted_snapshot, "installed snapshot differs from admitted snapshot");
    const auto &shared_stage = installed_revision.plan().stages.front();
    check(&runtime_outputs.stage_definition(shared_stage.id) == &shared_stage,
        "output owner copied the admitted immutable graph");
    rejected=false;
    try {runtime_outputs.replace_unstarted_tasks(plan,installed_revision.revised_stages,&retained_initial);}
    catch(const std::exception &){rejected=true;}
    check(rejected,"retained old proof rolled back the installed plan");
    rejected=false;
    try {(void)runtime.prepare_revision(modified,sink->id,view,nullptr,rules,&choice,nullptr,{});}
    catch(const std::exception &){rejected=true;}
    check(rejected,"single-pass revision accepted changed current state");
    const auto validated = runtime.validated_plan();
    OutputTracker installed(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
    installed.replace_unstarted_tasks(decision->plan,decision->revised_stages,&validated);
    auto forged = *decision;
    auto &changed = *std::find_if(forged.plan.stages.begin(),forged.plan.stages.end(),[&](const auto &s){return s.id==sink->id;});
    ++changed.shuffle_reads.front().id;
    rejected=false;
    try {
        OutputTracker target(plan,"coalesce-contract",fingerprint_bytes(wire).sha256);
        target.replace_unstarted_tasks(forged.plan,forged.revised_stages,&validated);
    } catch(const std::exception &) { rejected=true; }
    check(rejected,"adaptive proof accepted a different physical node");
    auto expected=rows(db,"SELECT k,sum(v::DOUBLE) FROM "+left+" GROUP BY k");
    std::sort(expected.begin(),expected.end());
    for (bool empty : {false, true}) {
        auto sources = tables;
        if (empty) sources["l"] = tables.at("empty");
        const auto enabled_execution = empty ? compile_native_query(aggregate_query(sources.at("l"),true), sources,8) : plan;
        const auto disabled_execution = empty ? compile_native_query(aggregate_query(sources.at("l"),true),sources,8,disabled_options) : disabled_plan;
        for (unsigned mode = 0; mode < 5; ++mode) {
            const auto &execution = mode >= 3 ? disabled_execution : enabled_execution;
            NetworkOptions options;
            options.aqe_enabled = mode != 0 && mode != 3;
            options.aqe_rules.coalesce = mode != 2 && mode != 4;
            const auto job = root / ("physical-coalesce-" + std::to_string(empty) + "-" + std::to_string(mode));
            const auto consumer = std::find_if(execution.stages.begin(),execution.stages.end(),
                [&](const auto &stage){return stage.id == sink->id;});
            check(empty || consumer != execution.stages.end(), "grouped coalesce lost its consumer Stage");
            std::set<uint32_t> dispatched;
            SchedulingHooks hooks;
            hooks.reserve = [&](const SchedulingWorker &, const TaskIdentity &identity) {
                if (consumer != execution.stages.end() && identity.stage_id == consumer->id) dispatched.insert(identity.task_id);
                return true;
            };
            test::RegisteredCoordinator coordinator(job, {first.endpoint(), second.endpoint()}, options, hooks);
            const auto result = coordinator.execute(execution);
            const bool coalesced = mode == 1 && consumer != execution.stages.end() && !consumer->shuffle_reads.empty();
            check(dispatched.size() == (consumer == execution.stages.end() ? 0 : (coalesced ? 1 : consumer->tasks.size())),
                "physical coalesce dispatched the wrong task domain");
            auto actual = rows(db, "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")");
            std::sort(actual.begin(), actual.end());
            check(actual == (empty ? Rows{} : expected), "physical coalesce on/off result mismatch");
        }
    }
    std::cout<<"PASS physical coalesce on/off/rule-off and proof boundaries"<<std::endl;
}

void verify_computed_join_keys(const fs::path &root, WorkerServer &first,
                                    WorkerServer &second, DuckDBExecutor &db) {
    const auto left=root/"computed-key-left.parquet",right=root/"computed-key-right.parquet";
    db.query("COPY (SELECT * FROM (VALUES ('MiXeD'::VARCHAR,1::BIGINT),('mixed',2),(NULL,3),('alone',4)) t(k,n)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES ('MIXED'::VARCHAR,1.25::DOUBLE),('mixed',2.5),(NULL,3.75),('other',5)) t(k,x)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
    const TableCatalog tables{{"l",discover_parquet_table({left,left})},{"r",discover_parquet_table({right})}};
    for(bool null_safe:{false,true})for(bool automatic:{false,true}) {
        NativePlanningOptions options;options.join_strategy=automatic?JoinStrategy::Auto:JoinStrategy::Shuffle;
        auto query=test::join_query_fixture(tables,"l","r");
        query.native_blocks.front().joins.back().condition=test::join_key_fixture(
            scalar_expression("lower",{test::query_column(query,1,"k")}),
            scalar_expression("lower",{test::query_column(query,2,"k")}),null_safe);
        test::query_outputs(query,{{"original_left",test::query_column(query,1,"k")},
            {"n",test::query_column(query,1,"n")},{"original_right",test::query_column(query,2,"k")},
            {"x",test::query_column(query,2,"x")}});
        const auto plan=compile_native_query(query,tables,3,options);
        // Safe expression keys are materialized as hidden input columns by
        // the current compiler, while public outputs keep original values.
        auto build=build_native_physical_query(query,tables);
        bool materialized_join=false;
        for(const auto &node:build.plan.plan().nodes()) {
            if(node.second->kind()!=physical::PhysicalNodeKind::HashPartitionedJoin)continue;
            const auto &join=dynamic_cast<const physical::HashPartitionedJoinNode &>(*node.second);
            check(join.parameters().keys.size()==1,"computed Join lost its equality key");
            const auto &key=join.parameters().keys.front();
            check(key.left.ordinal>=tables.at("l").schema.size() &&
                  key.right.ordinal>=tables.at("r").schema.size(),
                  "computed Join did not use hidden materialized keys");
            materialized_join=true;
        }
        check(materialized_join,"safe computed Join lost its distributed key contract");
        check(build.plan.plan().result().columns.size()==query.native_blocks.front().output_schema.size(),
              "hidden Join keys escaped public output");
        test::RegisteredCoordinator coordinator(root/("computed-key-"+std::to_string(null_safe)+"-"+std::to_string(automatic)),{first.endpoint(),second.endpoint()});
        const auto output=coordinator.execute(plan);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
        auto expected=rows(db,"SELECT l.k,l.n,r.k,r.x FROM read_parquet(["+sql_string(left.string())+","+sql_string(left.string())+"]) l JOIN read_parquet("+sql_string(right.string())+") r ON lower(l.k) "+(null_safe?"IS NOT DISTINCT FROM":"=")+" lower(r.k)");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"computed key Join changed NULL/duplicate bag or public output");
    }
}

void verify_runtime_physical_join(const TableCatalog &tables,const fs::path &root,
    WorkerServer &first,WorkerServer &second,DuckDBExecutor &db,const std::string &left) {
    NativePlanningOptions compile;compile.join_strategy=JoinStrategy::Auto;
    compile.auto_broadcast=false;
    const bool pipeline=true;
    const auto query=test::join_query_fixture(tables,"l","r");
    const auto program=compile_native_query(query,tables,8,compile);
    check(program.adaptive && !program.adaptive->regions.empty(),"runtime physical Join region was not retained");
    auto no_coalesce_options=compile;no_coalesce_options.adaptive_coalesce=false;
    const auto no_coalesce=compile_native_query(query,tables,8,no_coalesce_options);
    const auto expected_query="SELECT l.k,l.v FROM "+left+" l JOIN read_parquet("+sql_string(tables.at("r").files.front().string())+") r ON l.k=r.k";
    auto expected=rows(db,expected_query);std::sort(expected.begin(),expected.end());
    for(unsigned mode=0;mode<5;++mode) {
        NetworkOptions runtime;runtime.aqe_enabled=mode!=0;
        runtime.aqe_rules.coalesce=mode>=3;runtime.aqe_rules.skew=mode==4;runtime.aqe_rules.broadcast=mode==2 || mode==4;
        const auto job=root/("runtime-physical-broadcast-"+std::to_string(mode)+"-"+std::to_string(pipeline));
        const auto &execution=mode==2?no_coalesce:program;
        std::set<uint32_t> tasks;
        const auto stage_id=execution.adaptive->regions.begin()->first;
        SchedulingHooks hooks;hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &task){if(task.stage_id==stage_id)tasks.insert(task.task_id);return true;};
        test::RegisteredCoordinator coordinator(job,{first.endpoint(),second.endpoint()},runtime,hooks);
        const auto result=coordinator.execute(execution);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");std::sort(actual.begin(),actual.end());
        check(actual==expected,"runtime physical Broadcast changed the result bag");
        check(tasks.size()==(mode==2 || mode==4?2:mode==3?1:8),"runtime Broadcast did not change the dispatched map domain");
    }
    std::cout<<"PASS retained physical Join, runtime Broadcast, AQE/rule off"<<std::endl;
}

void verify_runtime_skew(const fs::path &root,WorkerServer &first,WorkerServer &second,DuckDBExecutor &db) {
    // Keep the same 1s lease as RegisteredWorkers, but exercise production
    // report/status delivery instead of repeated health/inventory polling.
    ClusterRegistry registry(1000,500);
    auto scheduler=std::make_shared<TaskSchedulerImpl>();
    NetworkServer master({"127.0.0.1",0},"127.0.0.1",root/"hot-membership");
    ClusterFixture membership(master,[&](const std::string &request){std::string reply;check(handle_membership_request(registry,request,reply),"unhandled hot membership request");return reply;},
        [&](const wire::TaskStatusUpdatesRequest &request){
            std::vector<TaskStatusUpdate> updates;for(const auto &value:request.updates())updates.push_back(protobuf::from_wire(value));
            validate_task_status_updates(updates);
            scheduler->status_updates(registry.task_status_sender(request.worker_id(),request.incarnation(),request.registration()),updates);return std::string("accepted");
        });
    master.start();
    WorkerRegistration registration_a(master.endpoint(),first,100),registration_b(master.endpoint(),second,100);
    const auto registration_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(registry.members().size()!=2) {
        check(std::chrono::steady_clock::now()<registration_deadline,"hot Worker registration deadline");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const Schema schema{{1,"k",{},true},{2,"v",{TypeKind::Blob},true}};
    std::vector<fs::path> files;
    for(unsigned part=0;part<4;++part) {
        const auto file=root/("hot-map-"+std::to_string(part)+".parquet");files.push_back(file);
        std::string hashes;
        for(unsigned salt=0;salt<8;++salt) {if(salt)hashes+="||";hashes+="md5((i+"+std::to_string(salt*1000000)+")::VARCHAR)";}
        db.query("COPY (SELECT CASE WHEN i%101=0 THEN NULL ELSE 1 END::BIGINT k,from_hex("+hashes+") v FROM range("+
            std::to_string(part*200000)+","+std::to_string((part+1)*200000)+") t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    }
    const auto right=root/"hot-build.parquet";
    db.query("COPY (SELECT k::BIGINT k,from_hex('01') v FROM (VALUES (1),(1),(NULL),(2)) t(k)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
    TableCatalog tables{{"l",TableDefinition(files,schema)},{"r",TableDefinition({right},schema)}};
    auto query=test::join_query_fixture(tables,"l","r");
    // The formal Join result is the materialization boundary. A Complete
    // global summary can no longer serve as a barrier: it would Gather raw
    // multi-partition Join rows and violate the ordinary admission contract.
    NativePlanningOptions compile;compile.join_strategy=JoinStrategy::Shuffle;
    const bool pipeline=true;
    const auto program=compile_native_query(query,tables,8,compile);
    check(program.adaptive && !program.adaptive->regions.empty(),"skew physical region was not retained");
    for(bool enabled:{false,true}) {
        NetworkOptions runtime;runtime.aqe_rules.coalesce=false;runtime.aqe_rules.broadcast=false;runtime.aqe_rules.skew=enabled;
        const auto job=root/((enabled?"runtime-skew-on-":"runtime-skew-off-")+std::to_string(pipeline));
        const auto stage_id=program.adaptive->regions.begin()->first;std::set<uint32_t> tasks;
        SchedulingHooks hooks;hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &task){if(task.stage_id==stage_id)tasks.insert(task.task_id);return true;};
        auto scheduling=registry.scheduling();const auto reserve=scheduling.reserve;
        scheduling.reserve=[&](const SchedulingWorker &worker,const TaskIdentity &task){return hooks.reserve(worker,task) && reserve(worker,task);};
        test::MetadataCoordinator coordinator(job,runtime,std::move(scheduling),scheduler);
        const auto result=coordinator.execute(program);
        std::string paths="[";for(size_t i=0;i<files.size();++i){if(i)paths+=",";paths+=sql_string(files[i].string());}paths+="]";
        const auto expected=rows(db,"SELECT hex(max(l.v)),count(*) FROM read_parquet("+paths+") l JOIN read_parquet("+sql_string(right.string())+") r ON l.k=r.k");
        check(rows(db,"SELECT hex(max(v)),count(*) FROM read_parquet("+sql_string(result.string())+")")==expected,
            "runtime skew changed NULL/Join result");
        // Exercise the production aggregate consumer through its legal state
        // path over the fixed Join result, with its own execution boundary.
        TableCatalog summary_tables{{"j",TableDefinition({result},schema)}};
        auto summary=test::scan_query_fixture("j",summary_tables.at("j"));
        auto &summary_block=summary.native_blocks.front();summary_block.aggregation=true;
        summary_block.aggregates={{"max",{TypeKind::Blob},{test::query_column(summary,1,"v")}},
            {"count_star",{}, {}}};
        test::query_outputs(summary,{{"mx",test::aggregate_reference({TypeKind::Blob},1)},
            {"n",test::aggregate_reference({},2,false)}});
        const auto summary_program=compile_native_query(summary,summary_tables,8);
        test::MetadataCoordinator summary_coordinator(job/"summary",runtime,registry.scheduling(),scheduler);
        const auto summary_result=summary_coordinator.execute(summary_program);
        check(rows(db,"SELECT hex(mx),n FROM read_parquet("+sql_string(summary_result.string())+")")==expected,
            "runtime skew production state summary changed NULL/Join/aggregate result");
        // Materialization events retain measured producer sizes even when a later
        // membership loss revokes an output after its consumer has fetched it.
        drain_logging();
        std::ifstream statistics(job/"materializations.log");std::string line;uint64_t largest=0;
        const std::regex stored_bytes("stored_bytes ([0-9]+)");
        while(std::getline(statistics,line)) {
            for(std::sregex_iterator match(line.begin(),line.end(),stored_bytes),end;match!=end;++match)
                largest=std::max(largest,static_cast<uint64_t>(std::stoull((*match)[1].str())));
        }
        check(largest>64ULL*1024*1024,"fixture did not materialize a real >64MiB bucket");
        check(enabled?tasks.size()>8:tasks.size()==8,"skew did not change actual dispatched tasks");
    }
    std::cout<<"PASS real >64MiB hot Shuffle, skew/rule-off, materialized Join and production BLOB state summary"<<std::endl;
}

// Two shared sources feed joins on different keys, then a third Join forces
// new Exchanges. All output ports are real, reachable compiler-owned datasets.
void verify_adaptive_output_port_domains(const TableCatalog &tables) {
    auto query=test::join_query_fixture(tables,"l","r");
    auto scan=test::scan_query_fixture("l",tables.at("l")).native_blocks.front();scan.materialized=true;
    auto other=scan;other.inputs.front().source=2;
    auto first=query.native_blocks.front();
    first.inputs[0].source=0;first.inputs[0].query=1;first.inputs[1].source=0;first.inputs[1].query=2;
    auto second=first;
    second.joins.back().condition=comparison_expression("=",bind_column(1,"s",scan.output_schema,"v"),bind_column(2,"r",scan.output_schema,"v"));
    auto final=first;final.inputs[0].query=3;final.inputs[1].query=4;
    // Materialize the computed key before the final Join. A computed Join
    // predicate can legally choose a nested-loop region; this fixture needs
    // distinct Hash Exchanges so both shared producer output ports are tested.
    const auto retain_key=[&](NativeQueryBlock &block) {
        auto value=arithmetic_expression(ExpressionKind::Add,
            bind_column(1,"s",scan.output_schema,"k"),bind_column(1,"s",scan.output_schema,"v"));
        block.projections.push_back({"join_key",value});
        block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),"join_key",value->type,value->nullable});
        block.materialized=true;
    };
    retain_key(first);retain_key(second);
    final.inputs[0].schema=first.output_schema;final.inputs[1].schema=second.output_schema;
    final.joins.back().condition=comparison_expression("=",bind_column(1,"s",first.output_schema,"join_key"),
        bind_column(2,"r",second.output_schema,"join_key"));
    query.native_blocks={scan,other,first,second,final};query.native_root=5;
    NativePlanningOptions compile;compile.auto_broadcast=false;
    compile.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
    compile.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
    const auto program=compile_native_query(query,tables,8,compile);
    check(program.adaptive && !program.adaptive->regions.empty(),"multi-output AQE fixture has no adaptive Join");
    size_t covered=0;bool nonzero=false;
    for(const auto &entry:program.adaptive->regions) {
        const auto id=entry.first;
        const auto &consumer=*std::find_if(program.stages.begin(),program.stages.end(),[&](const auto &s){return s.id==id;});
        std::vector<uint32_t> parents,ports;
        for(const auto &port:consumer.tasks.front().input_ports) {
            const auto &ref=*consumer.tasks.front().inputs.at(port.inputs.front()).producer;
            parents.push_back(ref.stage_id);ports.push_back(ref.port);
        }
        if(parents.size()!=2 || parents[0]==parents[1])continue;
        const auto source=[&](size_t side)->const PlanStage & {
            return *std::find_if(program.stages.begin(),program.stages.end(),[&](const auto &s){return s.id==parents[side];});
        };
        if(source(0).tasks.front().output_ports.size()<2 || source(1).tasks.front().output_ports.size()<2)continue;
        ++covered;nonzero|=ports[0]!=0 || ports[1]!=0;
        for(bool broadcast:{true,false})for(uint64_t unrelated_bytes:std::array<uint64_t,2>{10,512ULL*1024*1024}) {
            const std::string job="aqe-selected-output";
            const auto digest=fingerprint_bytes(encode_plan(program,job)).sha256;
            Materialization inputs[2];
            for(size_t side=0;side<2;++side) {
                const auto &producer=source(side);std::vector<ResultManifest> selected;
                for(const auto &task:producer.tasks) {
                    ResultManifest manifest{{job,producer.id,task.id,static_cast<uint32_t>(side + 1)},{}};
                    for(const auto &port:task.output_ports)for(uint32_t bucket=0;bucket<port.buckets;++bucket) {
                        const auto bytes=port.port!=ports[side]?unrelated_bytes:(!broadcast && side==0 && bucket==3?20ULL*1024*1024:10);
                        manifest.outputs.push_back({bucket,"/tmp/aqe-port-"+std::to_string(producer.id)+"-"+std::to_string(task.id)+"-"+std::to_string(port.port)+"-"+std::to_string(bucket),10,bytes,port.port});
                    }
                    inputs[side].blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));selected.push_back(std::move(manifest));
                }
                inputs[side].generation=side+1;inputs[side].statistics=summarize_stage(program,job,digest,producer.id,selected);
            }
            AdaptiveOptimizationOptions options;options.coalesce=false;options.broadcast=broadcast;options.skew=!broadcast;
            AdaptiveDecisionDiagnostic trace;
            const auto decision=replan_physical_stage(*program.adaptive,program,id,inputs[1],inputs[0],options,nullptr,&trace);
            check(decision && decision->rule==(broadcast?AdaptiveRule::Broadcast:AdaptiveRule::Skew),"unrelated output bytes changed selected Exchange adaptation");
            check(decision->producer_stage == parents[1] && decision->producer_generation == inputs[1].generation &&
                decision->selected == inputs[1].statistics.selected && decision->secondary_source &&
                decision->secondary_source->stage == parents[0] &&
                decision->secondary_source->generation == inputs[0].generation &&
                decision->secondary_source->selected == inputs[0].statistics.selected,
                "adaptive Join source evidence lost the caller's materialization order");
            check(trace.join_input_bytes && std::string(broadcast?trace.broadcast_reason:trace.skew_reason)=="candidate",
                "AQE diagnostic lost candidate outcome");
            check(trace.join_input_stages[0]!=trace.join_input_stages[1],
                "AQE diagnostic repeated a producer Stage");
            for(size_t side=0;side<2;++side) {
                const auto input=trace.join_input_stages[side]==parents[0]?0:1;
                check(trace.join_input_stages[side]==parents[input] && trace.join_output_ports[side]==ports[input],
                    "AQE diagnostic attributed bytes to the wrong Exchange output");
                uint64_t expected_bytes=0;
                for(const auto &block:inputs[input].blocks)
                    if(block.output.port==ports[input])expected_bytes+=block.output.bytes;
                check((*trace.join_input_bytes)[side]==expected_bytes,"AQE diagnostic counted unrelated Exchange output");
            }
            const auto &revised=*std::find_if(decision->plan.stages.begin(),decision->plan.stages.end(),[&](const auto &s){return s.id==id;});
            for(const auto &task:revised.tasks)for(const auto &port:task.input_ports) {
                const auto side=port.port==consumer.tasks.front().input_ports.front().port?0:1;
                for(auto index:port.inputs) {
                    const auto &producer = task.inputs[index].producer;
                    check(producer && producer->stage_id == parents[side] && producer->port == ports[side],
                        "AQE Join read an unrelated output");
                }
            }
            if (broadcast && unrelated_bytes == 10 && covered == 1) {
                AdaptivePlanState state(program, job);
                bool reached_admission = false, rejected = false;
                try {
                    (void)state.prepare_revision(program, id, inputs[1], &inputs[0], options, nullptr,
                        program.adaptive.get(), [&](const AdaptivePlanRevision &) {
                            reached_admission = true;
                            ++inputs[0].generation;
                            return true;
                        });
                } catch (const std::runtime_error &error) {
                    rejected = std::string(error.what()).find("adaptive input changed during admission") != std::string::npos;
                }
                check(reached_admission && rejected && state.validated_plan().matches(program, job),
                    "changed secondary materialization advanced adaptive Join state");
            }
        }
    }
    check(covered>=2 && nonzero,"multi-output AQE fixture did not cover both output ports");
}
void verify_non_equi_adaptive_split(TableCatalog tables, const fs::path &root,
    WorkerServer &first, WorkerServer &second, DuckDBExecutor &db) {
    auto query = test::join_query_fixture(tables, "l", "r");
    query.native_blocks[0].joins.back().condition = comparison_expression("<>",
        test::query_column(query,1,"k"), test::query_column(query,2,"k"));
    for (auto policy : {physical::JoinSelectionPolicy::Shuffle, physical::JoinSelectionPolicy::BroadcastRight}) {
        PhysicalBuildOptions build_options;
        build_options.non_equi_join_selector = [policy](const auto &node, auto type, const auto &inputs) {
            physical::PhysicalOptimizerOptions options;
            options.join_policy = policy;
            return physical::select_non_equi_join(node, type, inputs, options);
        };
        auto built = build_native_physical_query(query, tables, build_options);
        const auto &draft = built.plan.plan();
        check(draft.broadcast_candidates().size() == 1, "non-equi Join was not selected during PP construction");
        const auto id = draft.broadcast_candidates().begin()->first;
        const auto &join = dynamic_cast<const physical::PartitionedNestedLoopJoinNode &>(draft.node(id));
        const bool cartesian = policy == physical::JoinSelectionPolicy::Shuffle;
        check(join.parameters().cartesian == cartesian, "non-equi Join selected the wrong Draft PP implementation");
        const auto *frozen = &join;
        physical::log_physical_join_choices(built.plan.plan(), {});
        check(&built.plan.plan().node(id) == frozen, "diagnostics replaced an already selected non-equi Join");
    }
    NativePlanningOptions compile;
    compile.auto_broadcast = false;
    const auto program = compile_native_query(query, tables, 3, compile);
    const auto found = std::find_if(program.stages.begin(), program.stages.end(), [&](const auto &stage) {
        const auto it = program.adaptive->regions.find(stage.id);
        return it != program.adaptive->regions.end() && bool(it->second.cartesian_ports);
    });
    check(found != program.stages.end() && program.adaptive->regions.count(found->id),
        "Cartesian AQE region missing");
    // A logical parent partition can already consist of multiple selected
    // blocks. Combine the complete domains into one pair to exercise that path.
    auto plan = static_cast<const ExecutionPlan &>(program);
    auto &sink = *std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) {return s.id == found->id;});
    if (plan.result_stage != sink.id) {
        // Keep the proof focused on the two input domains and the Join output.
        plan.result_stage = sink.id;
        plan.result_port = sink.tasks.front().output_ports.front().port;
        plan.stages.erase(std::remove_if(plan.stages.begin(),plan.stages.end(),
            [&](const auto &s) {return s.id > found->id;}),plan.stages.end());
    }
    auto &join = *std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) {return s.id == found->id;});
    auto combined = join.tasks.front();
    combined.inputs.clear();
    Materialization inputs[2];
    for (size_t side = 0; side < 2; ++side) {
        auto &port = combined.input_ports.at(side);
        port.inputs.clear();
        std::map<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>,PlanInput> unique;
        for (const auto &task : join.tasks) {
            const auto &read = *std::find_if(task.input_ports.begin(),task.input_ports.end(),
                [&](const auto &p) {return p.port == port.port;});
            for (auto i : read.inputs) {
                const auto &input = task.inputs.at(i);
                check(input.producer && !input.shuffle,"expected directly named pair blocks");
                const auto &ref = *input.producer;
                unique.emplace(std::make_tuple(ref.stage_id,ref.task_id,ref.port,ref.partition),input);
            }
        }
        for (const auto &entry : unique) {
            port.inputs.push_back(combined.inputs.size());
            combined.inputs.push_back(entry.second);
        }
    }
    join.tasks = {std::move(combined)};
    join.shuffle_reads.clear();
    validate_plan(plan);
    const std::string query_id = "non-equi-adaptive";
    const auto digest = fingerprint_bytes(encode_plan(plan,query_id)).sha256;
    for (size_t side = 0; side < 2; ++side) {
        const auto parent = join.tasks.front().inputs.at(join.tasks.front().input_ports.at(side).inputs.front()).producer->stage_id;
        const auto &producer = *std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == parent;});
        std::vector<ResultManifest> selected;
        for (const auto &task : producer.tasks) {
            ResultManifest manifest{{query_id,parent,task.id,0},{}};
            for (const auto &port : task.output_ports) for (uint32_t bucket=0;bucket<port.buckets;++bucket)
                manifest.outputs.push_back({bucket, "/tmp/non-equi-adaptive-" +
                    std::to_string(parent) + "-" + std::to_string(task.id) + "-" +
                    std::to_string(port.port) + "-" + std::to_string(bucket), 10, 10, port.port});
            inputs[side].blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));
            selected.push_back(std::move(manifest));
        }
        inputs[side].generation=1;
        inputs[side].statistics=summarize_stage(plan,query_id,digest,parent,selected);
    }
    AdaptiveOptimizationOptions rules;
    rules.non_equi_target_pairs=100;
    const auto decide = [&] {return replan_physical_stage(*program.adaptive,plan,join.id,inputs[0],inputs[1],rules);};
    const auto decision = decide();
    check(decision && decision->rule == AdaptiveRule::NonEquiSplit,"hot Cartesian pair did not split");
    const auto &revised = *std::find_if(decision->plan.stages.begin(),decision->plan.stages.end(),
        [&](const auto &s){return s.id == join.id;});
    check(revised.tasks.size() == 2 && same_native_task_fragment(*revised.native_fragment,*join.native_fragment),
        "Cartesian split changed computation or pair count");
    validate_plan(decision->plan);
    set_adaptive_rule(rules,"non-equi-split",false);
    check(!decide(),"disabled Cartesian AQE selected a split");
    set_adaptive_rule(rules,"non-equi-split",true);
    rules.non_equi_target_pairs=99;
    check(!decide(),"Cartesian AQE split an indivisible block");

    CompiledQuery execution(plan);
    execution.adaptive = program.adaptive;
    decltype(rows(db, "")) expected;
    size_t original_tasks = 0;
    for (bool enabled : {false,true}) {
        NetworkOptions runtime;
        if (!enabled) set_adaptive_rule(runtime.aqe_rules,"non-equi-split",false);
        runtime.aqe_rules.non_equi_target_pairs = 16;
        std::set<uint32_t> tasks;
        SchedulingHooks hooks;
        hooks.reserve = [&](const SchedulingWorker &, const TaskIdentity &task) {
            if (task.stage_id == join.id) tasks.insert(task.task_id);
            return true;
        };
        test::RegisteredCoordinator coordinator(root / (enabled ? "non-equi-aqe-on" : "non-equi-aqe-off"),
            {first.endpoint(),second.endpoint()}, runtime, hooks);
        const auto result = coordinator.execute(execution);
        auto actual = rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
        std::sort(actual.begin(), actual.end());
        if (!enabled) {
            original_tasks = tasks.size();
            expected = std::move(actual);
        } else {
            check(actual == expected && !expected.empty(), "Cartesian AQE changed the result bag");
            check(tasks.size() > original_tasks, "Cartesian AQE did not dispatch the revised tasks");
        }
    }
}

void verify_partition_pair_proofs(TableCatalog tables) {
    tables.at("l").files=std::vector<fs::path>(4,tables.at("l").files.front());
    tables.at("r").files=std::vector<fs::path>(4,tables.at("r").files.front());
    NativePlanningOptions options;options.join_strategy=JoinStrategy::Shuffle;
    const auto program=compile_native_query(test::join_query_fixture(tables,"l","r"),tables,8,options);
    check(program.adaptive && !program.adaptive->regions.empty(),"missing partition proof region");
    verify_adaptive_output_port_domains(tables);
    const auto id=program.adaptive->regions.begin()->first;
    const auto &consumer=*std::find_if(program.stages.begin(),program.stages.end(),[&](const auto &s){return s.id==id;});
    std::vector<uint32_t> parents;
    for(const auto &port:consumer.tasks.front().input_ports)parents.push_back(consumer.tasks.front().inputs.at(port.inputs.front()).producer->stage_id);
    const auto digest=fingerprint_bytes(encode_plan(program,"partition-pair-proof")).sha256;
    for(unsigned hot_sides:{0u,1u,2u,3u}) {
        Materialization inputs[2];
        for(size_t side=0;side<2;++side) {
            const auto &producer=*std::find_if(program.stages.begin(),program.stages.end(),[&](const auto &s){return s.id==parents[side];});
            std::vector<ResultManifest> selected;
            for(const auto &task:producer.tasks) {
                ResultManifest manifest{{"partition-pair-proof",producer.id,task.id,0},{}};
                for(const auto &port:task.output_ports)for(uint32_t bucket=0;bucket<port.buckets;++bucket) {
                    const uint64_t bytes=bucket==3 && (hot_sides&(1u<<side))?20ULL*1024*1024:10;
                    manifest.outputs.push_back({bucket,"/tmp/pair-"+std::to_string(producer.id)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),10,bytes,port.port});
                }
                inputs[side].blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));
                selected.push_back(std::move(manifest));
            }
            inputs[side].generation=1;
            inputs[side].statistics=summarize_stage(program,"partition-pair-proof",digest,producer.id,selected);
        }
        AdaptiveOptimizationOptions rules;rules.broadcast=false;rules.coalesce=false;
        const auto decision=replan_physical_stage(*program.adaptive,program,id,inputs[0],inputs[1],rules);
        if(!hot_sides){check(!decision,"uniform tiny buckets selected skew");continue;}
        check(decision && decision->rule==AdaptiveRule::Skew,"single/dual sided partition split missing");
        auto budget=rules;budget.replication_bytes=0;
        AdaptiveDecisionDiagnostic budget_trace;
        check(!replan_physical_stage(*program.adaptive,program,id,inputs[0],inputs[1],budget,nullptr,&budget_trace) &&
            std::string(budget_trace.skew_reason)=="replication-budget","replication budget rejection or diagnostic missing");
        validate_plan(decision->plan);
        const auto &split=*std::find_if(decision->plan.stages.begin(),decision->plan.stages.end(),[&](const auto &s){return s.id==id;});
        check(split.tasks.size()==(hot_sides==3?11:9),"partition split pairing count changed");
        const auto spec=plan_task_spec(decision->plan,split,split.tasks.front(),{"partition-pair-proof",id,0,0},"/tmp/pair-output");
        if(is_native_region(*task_native_fragment(spec))) {
            const auto region=decode_native_region(*task_native_fragment(spec));
            const auto leaf=std::find_if(region.nodes.begin(),region.nodes.end(),
                [](const auto &node){return node.fragment.partition_pairs;});
            check(leaf!=region.nodes.end() && native_task_protocol(leaf->fragment)==37,
                "Region hid the partition-pair leaf Task37 contract");
        }
        const auto pair_protocol=required_task_protocol(spec);
        check(pair_protocol==37,"partition pairs lost their computation protocol");
        const auto wire=encode_task_spec(spec);
        check(encode_task_spec(decode_task_spec(wire))==wire,"partition pair Task codec mismatch");
        auto downgraded=wire;const auto expected_header="CSPARK_TASK "+std::to_string(pair_protocol);
        const auto header=downgraded.find(expected_header);
        check(header==0,"partition pair Task version missing");downgraded.replace(header,expected_header.size(),"CSPARK_TASK "+std::to_string(pair_protocol-1));
        bool downgrade_rejected=false;
        try {(void)decode_task_spec(downgraded);}catch(const std::exception &){downgrade_rejected=true;}
        check(downgrade_rejected,"region accepted downgraded partition pair capability");
        check(encode_plan(decode_plan(encode_plan(decision->plan,"partition-pair-proof"),"partition-pair-proof"),"partition-pair-proof")==encode_plan(decision->plan,"partition-pair-proof"),"pair plan codec mismatch");
        AdaptivePlanState runtime_state(program,"partition-pair-proof");
        auto prepared=runtime_state.prepare_revision(program,id,inputs[0],&inputs[1],rules,nullptr,
            program.adaptive.get(),[](const AdaptivePlanRevision &){return true;});
        check(prepared && same_adaptive_plan(prepared->revision().plan(),decision->plan),"runtime physical candidate differs from full proof");

        auto forged=*decision;auto &changed=*std::find_if(forged.plan.stages.begin(),forged.plan.stages.end(),[&](const auto &s){return s.id==id;});
        changed.native_fragment->payload.push_back('x');bool rejected=false;
        try {
            OutputTracker target(program,"partition-pair-proof",digest);
            target.replace_unstarted_tasks(forged.plan,forged.revised_stages,&prepared->proof());
        } catch(const std::exception &){rejected=true;}
        check(rejected,"physical proof allowed arbitrary computation changes");
        auto corrupt=decision->plan;auto &broken=*std::find_if(corrupt.stages.begin(),corrupt.stages.end(),[&](const auto &s){return s.id==id;});
        auto duplicate=broken.tasks.front();duplicate.id=1000;broken.tasks.push_back(duplicate);rejected=false;
        try {validate_plan(corrupt);}catch(const std::exception &){rejected=true;}
        check(rejected,"duplicate block pairs accepted");
        auto stale=inputs[0];stale.generation=0;rejected=false;
        try {(void)replan_physical_stage(*program.adaptive,program,id,stale,inputs[1],rules);}catch(const std::exception &){rejected=true;}
        check(rejected,"unversioned physical input accepted");
        rules.skew=false;
        check(!replan_physical_stage(*program.adaptive,program,id,inputs[0],inputs[1],rules),"skew rule off still selected");
    }
    // Shared read ranges retain one opposite domain per group: this formerly
    // expanded candidate fits without changing any field or entry capacity.
    // Real replication-policy exhaustion must still decline the optional plan.
    {
        auto many=tables;
        many.at("l").files=std::vector<fs::path>(300,tables.at("l").files.front());
        many.at("r").files=std::vector<fs::path>(300,tables.at("r").files.front());
        const auto bounded=compile_native_query(test::join_query_fixture(many,"l","r"),many,64,options);
        const auto digest=fingerprint_bytes(encode_plan(bounded,"bounded-pair")).sha256;
        check(bounded.adaptive && !bounded.adaptive->regions.empty(),"capacity fixture has no physical region");
        const auto target=bounded.adaptive->regions.begin()->first;
        const auto &sink=*std::find_if(bounded.stages.begin(),bounded.stages.end(),[&](const auto &s){return s.id==target;});
        Materialization values[2];
        for(size_t side=0;side<2;++side) {
            const auto &input=sink.tasks.front().input_ports.at(side);
            const auto parent=sink.tasks.front().inputs.at(input.inputs.front()).producer->stage_id;
            const auto &definition=*std::find_if(bounded.stages.begin(),bounded.stages.end(),[&](const auto &s){return s.id==parent;});
            std::vector<ResultManifest> selected;
            for(const auto &task:definition.tasks) {
                ResultManifest manifest{{"bounded-pair",parent,task.id,0},{}};
                for(const auto &output:task.output_ports)for(uint32_t bucket=0;bucket<output.buckets;++bucket) {
                    const uint64_t bytes=!side && bucket==3?20ULL*1024*1024:10;
                    manifest.outputs.push_back({bucket,"/tmp/bounded-pair-"+std::to_string(parent)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),10,bytes,output.port});
                }
                values[side].blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));
                selected.push_back(std::move(manifest));
            }
            values[side].generation=1;values[side].statistics=summarize_stage(bounded,"bounded-pair",digest,parent,selected);
        }
        AdaptiveOptimizationOptions rules;rules.broadcast=false;rules.coalesce=false;
        const auto compact=replan_physical_stage(*bounded.adaptive,bounded,target,values[0],values[1],rules);
        check(compact && compact->rule==AdaptiveRule::Skew,"shared skew candidate retained expanded dependency cost");
        validate_plan(compact->plan);
        const auto &revised=*std::find_if(compact->plan.stages.begin(),compact->plan.stages.end(),[&](const auto &s){return s.id==target;});
        for(const auto &task:revised.tasks) {
            check(task.inputs.size()==2,"shared skew duplicated map references");
            for(const auto &input:task.inputs)check(input.shuffle.has_value(),"shared skew dropped its read domain");
        }
        rules.replication_bytes=1;
        check(!replan_physical_stage(*bounded.adaptive,bounded,target,values[0],values[1],rules),"shared skew ignored replication budget");
        check(fingerprint_bytes(encode_plan(bounded,"bounded-pair")).sha256==digest,"candidate selection changed the admitted graph");
    }
    auto outer=test::join_query_fixture(tables,"l","r",NativeJoinKind::Left);
    const auto outer_plan=compile_native_query(outer,tables,8,options);
    unsigned checked=0;
    for(const auto &stage:outer_plan.stages)if(stage.native_fragment) {
        std::vector<NativeTaskFragment> fragments;
        if(is_native_region(*stage.native_fragment))for(const auto &node:decode_native_region(*stage.native_fragment).nodes)fragments.push_back(node.fragment);
        else fragments.push_back(*stage.native_fragment);
        for(auto forged:fragments)if(forged.partitioning.scope==NativePartitionScope::HashJoin) {
            forged.partition_pairs=true;forged.join_keys=false;forged.format_version=27;
            duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);bool rejected=false;
            try {(void)restore_native_task_plan(connection,forged);}catch(const std::exception &){rejected=true;}
            check(rejected,"Worker accepted outer Join as a partition pair computation");++checked;
        }
    }
    check(checked>0,"outer Join qualification test did not reach an actual computation");
    std::cout<<"PASS single/dual partition pairs, codec, stale/forged/duplicate rejection, Worker qualification"<<std::endl;
}
