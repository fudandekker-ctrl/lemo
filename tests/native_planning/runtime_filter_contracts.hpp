#pragma once
#include "lemo/native_planning/scan_preparation.hpp"
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/main/client_context_state.hpp>

struct ScanKeyFilterObservation : duckdb::ClientContextState {
    bool dynamic_scan=false;
};
void observe_scan_key_filters(duckdb::OptimizerExtensionInput &input,
    duckdb::unique_ptr<duckdb::LogicalOperator> &root) {
    auto state=input.context.registered_state->GetOrCreate<ScanKeyFilterObservation>("lemo_scan_key_test");
    const auto visit=[&](const auto &self,duckdb::LogicalOperator &op)->void {
        if(op.type==duckdb::LogicalOperatorType::LOGICAL_GET && op.Cast<duckdb::LogicalGet>().dynamic_filters)
            state->dynamic_scan=true;
        for(auto &child:op.children)self(self,*child);
    };
    visit(visit,*root);
}

void verify_runtime_filter(TableCatalog tables,const fs::path &root,WorkerServer &first,WorkerServer &second,
    DuckDBExecutor &db,const std::string &left,const std::string &right) {
    // First isolate the native consumer: duplicate build keys must not multiply
    // probe rows, NULL cannot match ordinary equality, and complete empty is
    // different from an unavailable optional input.
    const auto fragment=test::fixed_task_fragment(test::scan_query_fixture("l",tables.at("l")),tables);
    check(fragment.sources.size()==1,"scan key fixture requires one original source");
    const auto swapped=root/"swapped-keys.parquet", values=root/"value-keys.parquet", nulls=root/"null-keys.parquet";
    db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (100,1),(200,2)) t(k,v)) TO "+sql_string(swapped.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (10,1),(20,2)) t(k,v)) TO "+sql_string(values.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT NULL::BIGINT k,1::BIGINT v) TO "+sql_string(nulls.string())+" (FORMAT PARQUET)");
    for(unsigned mode=0;mode<5;++mode) {
        const bool empty=mode==3;
        NativeFileInput input;input.port=fragment.sources.front().port;
        for(const auto &file:tables.at("l").files)input.locations.push_back(file.string());
        NativeFileInput::KeyDomain domain;domain.target_column=0;domain.key_column=0;domain.schema=tables.at("r").schema;
        domain.empty=empty;
        if(mode==1){domain.key_column=1;domain.locations={swapped.string()};}
        else if(mode==2){domain.target_column=1;domain.locations={values.string()};}
        else if(mode==4)domain.locations={nulls.string()};
        else if(!empty)for(const auto &file:tables.at("r").files)domain.locations.push_back(file.string());
        input.key_domains.push_back(domain);
        Rows actual;
        duckdb::shared_ptr<ScanKeyFilterObservation> observation;
        db.query(DuckDBPlan{[&](duckdb::Connection &connection) {
            auto plan=restore_native_task(connection,fragment,{input});
            prepare_native_scan_filters(connection);
            auto &manager=duckdb::ExtensionCallbackManager::Get(*connection.context);
            bool registered=false;
            {
                for(const auto &extension:manager.OptimizerExtensions())
                    registered|=extension.optimize_function==observe_scan_key_filters;
            }
            if(!registered) {
                duckdb::OptimizerExtension observer;observer.optimize_function=observe_scan_key_filters;
                manager.Register(std::move(observer));
            }
            observation=connection.context->registered_state->GetOrCreate<ScanKeyFilterObservation>("lemo_scan_key_test");
            observation->dynamic_scan=false;
            return plan;
        }},[&](duckdb_data_chunk raw) {
            const auto &chunk=*reinterpret_cast<duckdb::DataChunk *>(raw);
            for(duckdb::idx_t row=0;row<chunk.size();++row) {
                std::vector<std::optional<std::string>> values;
                for(duckdb::idx_t col=0;col<chunk.ColumnCount();++col) {
                    const auto value=chunk.GetValue(col,row);values.push_back(value.IsNull()?std::nullopt:std::optional<std::string>(value.ToString()));
                }
                actual.push_back(std::move(values));
            }
            return true;
        });
        check(empty || (observation && observation->dynamic_scan),"native runtime filter was not linked to the final Scan");
        const auto build=mode==1?"read_parquet("+sql_string(swapped.string())+")":mode==2?"read_parquet("+sql_string(values.string())+")":
            mode==4?"read_parquet("+sql_string(nulls.string())+")":right;
        const auto target="l."+sql_identifier(tables.at("l").schema[domain.target_column].name);
        const auto key=sql_identifier(domain.schema[domain.key_column].name);
        auto expected=rows(db,"SELECT * FROM "+left+" l WHERE "+(empty?std::string("false"):target+" IN (SELECT "+key+" FROM "+build+")"));
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"native key restriction changed NULL/empty/duplicate semantics");
    }
    // A small dimension joins the result of a distributed fact/fact Join.
    // This shape exercises a filter crossing an actual Shuffle boundary.
    auto dimension=tables.at("r");dimension.statistics=TableStatistics{0,240};dimension.statistics->rows_known=false;
    tables.emplace("dimension",dimension);
    for(const auto &name:{"l","r"}) {
        tables.at(name).statistics=TableStatistics{0,128ULL*1024*1024};tables.at(name).statistics->rows_known=false;
    }
    // Trusted fixture ranges let the optimizer derive Join range guards.
    // Such guards must not be mistaken for a declared business predicate.
    for(const auto &name:{"l","r","dimension"}) {
        auto &table=tables.at(name);
        ColumnStatistics keys;keys.type=table.schema[0].type;
        keys.minimum=1;keys.maximum=std::string(name)=="l"?4:2;
        keys.range_evidence={StatisticsOrigin::FullScan,StatisticsUnavailable::None};
        table.statistics->columns[table.schema[0].id]=keys;
    }
    // A broadcast business Join already inside the source Task must not gain
    // an additional SEMI, even though its build is small and the key is safe.
    // The distributed fact/fact fixture below must retain its cross-Stage filter.
    {
        auto local_query=test::join_query_fixture(tables,"l","dimension");
        local_query.native_blocks.front().filter=comparison_expression("<=",test::query_column(local_query,2,"k"),integer_expression(1));
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=true;
        options.auto_broadcast_threshold_bytes=1024;
        auto local=compile_native_query(local_query,tables,3,options);
        check(!local.preparation,"local business Join received a redundant scan SEMI");
        bool broadcast=false;
        for(const auto &stage:local.stages)for(const auto &task:stage.tasks)for(const auto &input:task.input_ports)
            broadcast=broadcast || input.kind==PartitionReadKind::Broadcast;
        check(broadcast,"local Join regression did not exercise a broadcast build");
        test::RegisteredCoordinator coordinator(root/"filter-local-join",{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(local);
        auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
        auto expected_local=rows(db,"SELECT l.k,l.v FROM "+left+" l JOIN "+right+" d ON l.k=d.k WHERE d.k<=1");
        std::sort(actual.begin(),actual.end());std::sort(expected_local.begin(),expected_local.end());
        check(actual==expected_local,"skipping redundant filter changed local business Join rows");
    }
    auto query=test::join_query_fixture(tables,"l","r");
    query.relational->relations.push_back({3,"dimension","d",TableDefinition({},dimension.schema)});
    auto &block=query.native_blocks.front();block.inputs.push_back({3,0,"d",dimension.schema});
    block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(test::query_column(query,1,"k"),test::query_column(query,3,"k"))});
    block.join_root=5;
    test::query_outputs(query,{{"k",test::query_column(query,1,"k")},{"lv",test::query_column(query,1,"v")},
        {"rv",test::query_column(query,2,"v")},{"dv",test::query_column(query,3,"v")}});
    {
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=true;
        options.auto_broadcast_threshold_bytes=1024;
        auto unfiltered=compile_native_query(query,tables,3,options);
        check(!unfiltered.preparation,"small unfiltered build received a cross-Stage SEMI");
        auto probe_only=query;
        probe_only.native_blocks.front().filter=comparison_expression("<=",test::query_column(probe_only,1,"k"),integer_expression(1));
        check(!compile_native_query(probe_only,tables,3,options).preparation,
            "predicate propagated from probe was counted as build reduction");
        auto cast_filtered=query;
        BoundExpression literal;literal.kind=ExpressionKind::TextLiteral;literal.type={TypeKind::Varchar};
        literal.nullable=false;literal.name="101";
        const auto constant=cast_expression(std::make_shared<const BoundExpression>(std::move(literal)),{TypeKind::BigInt});
        cast_filtered.native_blocks.front().filter=comparison_expression("<=",test::query_column(cast_filtered,3,"v"),constant);
        check(bool(compile_native_query(cast_filtered,tables,3,options).preparation),
            "CAST of a constant literal did not prove build reduction");
        auto cast_probe_only=query;
        cast_probe_only.native_blocks.front().filter=comparison_expression("<=",test::query_column(cast_probe_only,1,"v"),constant);
        check(!compile_native_query(cast_probe_only,tables,3,options).preparation,
            "CAST constant on probe was attributed to build source");
        auto nonnull=query;
        BoundExpression guard;guard.kind=ExpressionKind::IsNotNull;guard.type={TypeKind::Boolean};guard.nullable=false;
        guard.children={test::query_column(nonnull,3,"k")};
        nonnull.native_blocks.front().filter=std::make_shared<const BoundExpression>(std::move(guard));
        check(!compile_native_query(nonnull,tables,3,options).preparation,"NULL guard counted as selective build");
    }
    block.filter=comparison_expression("<=",test::query_column(query,3,"v"),integer_expression(101));
    auto expected=rows(db,"SELECT l.k,l.v,r.v,d.v FROM "+left+" l JOIN "+right+" r ON l.k=r.k JOIN "+right+" d ON l.k=d.k WHERE d.v<=101");
    std::sort(expected.begin(),expected.end());
    const auto graph_contract=[](const ExecutionPlan &plan) {
        std::ostringstream out;
        out<<plan.partition_count<<' '<<plan.result_stage<<' '<<plan.result_port;
        for(const auto &stage:plan.stages) {
            out<<" stage "<<stage.id;
            for(const auto &exchange:stage.exchanges) {
                out<<" exchange "<<exchange.id<<' '<<exchange.port<<' '<<unsigned(exchange.kind)<<' '<<exchange.buckets;
                for(auto field:exchange.key_fields)out<<' '<<field;
            }
            for(const auto &task:stage.tasks) {
                out<<" task "<<task.id<<' '<<task.native_variant<<' '<<task.partition_id.value_or(UINT32_MAX);
                for(const auto &input:task.inputs) {
                    out<<" input "<<std::quoted(input.uri)<<' '<<input.empty;
                    if(input.producer)out<<' '<<input.producer->stage_id<<' '<<input.producer->task_id<<' '<<input.producer->port<<' '<<input.producer->partition;
                    if(input.range)out<<" range "<<input.range->begin<<' '<<input.range->end;
                }
                for(const auto &port:task.input_ports) {
                    out<<" port "<<port.port<<' '<<unsigned(port.kind)<<' '<<port.exchange;
                    for(auto index:port.inputs)out<<' '<<index;
                }
                for(const auto &output:task.output_ports) {
                    out<<" output "<<output.port<<' '<<unsigned(output.layout)<<' '<<output.buckets<<' '<<output.partition;
                    for(auto key:output.key_fields)out<<' '<<key;
                }
                const auto &fragment=plan_native_fragment(stage,task);
                out<<" scope "<<unsigned(fragment.partitioning.scope)<<' '<<describe_schema(fragment.output_schema);
                for(const auto &input:fragment.sources)out<<" schema "<<input.port<<' '<<describe_schema(input.schema);
            }
        }
        return out.str();
    };
    std::string unchanged;
    std::optional<uint32_t> source_stage;
    uint64_t unfiltered_rows=0;
    for(unsigned mode=0;mode<3;++mode) {
        const bool enabled=mode!=0, unavailable=mode==2;
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=enabled;
        options.auto_broadcast_threshold_bytes=1024;
        auto plan=compile_native_query(query,tables,3,options);
        check(bool(plan.preparation)==enabled,"runtime filter switch did not independently install the plugin");
        if(enabled && !unavailable) {
            auto defaults=options;defaults.optimizer.rules.erase(NativeOptimizerRule::RuntimeFilter);
            auto default_plan=compile_native_query(query,tables,3,defaults);
            check(bool(default_plan.preparation),"default runtime filter did not install preparation");
            check(graph_contract(default_plan)==graph_contract(plan),"default runtime filter changed the business graph");
        }
        size_t bound_domains=0;
        if(enabled) {
            class Observed final : public ExecutionPreparation {
            public:
                Observed(std::unique_ptr<ExecutionPreparation> inner,size_t &count,bool unavailable):inner_(std::move(inner)),count_(count),unavailable_(unavailable) {}
                std::optional<OptionalPreparation::Time> before_stage(uint32_t id,const SelectedDomainReader &read) override {
                    return inner_->before_stage(id,read);
                }
                std::vector<ScanKeyDomain> scan_inputs(uint32_t id,const SelectedDomainReader &read) const override {
                    auto result=inner_->scan_inputs(id,read);count_+=result.size();
                    if(unavailable_)for(auto &domain:result)for(auto &block:domain.blocks)if(!block.empty) {
                        block.file.key="optional-input-unavailable";block.file.fallback={};block.file.fallback_key.clear();
                    }
                    return result;
                }
            private:
                std::unique_ptr<ExecutionPreparation> inner_;
                size_t &count_;
                bool unavailable_;
            };
            const auto factory=plan.preparation;
            plan.preparation=[factory,&bound_domains,unavailable] {return std::make_unique<Observed>(factory(),bound_domains,unavailable);};
        }
        const auto encoded=graph_contract(plan);
        {std::ofstream evidence(root/(enabled?"filter-on-graph.txt":"filter-off-graph.txt"));evidence<<encoded;}
        if(!enabled)unchanged=encoded;
        else check(encoded==unchanged,"optional filter changed the fixed Stage/Task graph");
        if(!enabled)for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs) {
            const auto path=tables.at("l").files.front().string();
            if(input.uri==path || input.uri=="file://"+path)source_stage=stage.id;
        }
        check(source_stage.has_value(),"raw fact Scan Stage was not found");
        const auto job=root/(!enabled?"filter-off":unavailable?"filter-unavailable":"filter-on");
        NetworkOptions network;network.aqe_enabled=false;
        {
            test::RegisteredCoordinator coordinator(job,{first.endpoint(),second.endpoint()},network);
            const auto result=coordinator.execute(plan);
            check(!enabled || bound_domains>0,"complete broadcast keys never reached an original scan Stage");
            auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
            std::sort(actual.begin(),actual.end());check(actual==expected,"distributed runtime filter changed the Join row bag");
        }
        std::ifstream statistics(job/"materializations.log");std::string line;uint64_t produced=0;
        const std::regex row_pattern("rows ([0-9]+)");bool found=false;
        while(std::getline(statistics,line)) {
            if(line.find(R"("event":"materialization_ready")")==std::string::npos ||
                line.find(std::string(R"("stage_id":)")+std::to_string(*source_stage)+",")==std::string::npos)continue;
            found=true;
            for(std::sregex_iterator i(line.begin(),line.end(),row_pattern),end;i!=end;++i)produced+=std::stoull((*i)[1]);
        }
        check(found,"raw Scan output statistics missing");
        if(!enabled)unfiltered_rows=produced;
        else if(unavailable)check(produced==unfiltered_rows,"unavailable optional input changed raw Scan output");
        else check(produced<unfiltered_rows,"runtime filter did not reduce rows before the first Shuffle");
        std::cout<<"runtime_filter mode="<<mode<<" raw_scan_rows="<<produced<<" base_rows="<<unfiltered_rows<<'\n';
    }
    // A different key leaves the bridge: seed.k -> bridge.k, then bridge.v
    // -> fact.k. All names and values are unrelated to any benchmark query.
    {
        TableCatalog chain;
        const std::vector<std::pair<std::string,std::string>> data={
            {"fact_a","(10,100),(10,101),(11,102),(20,103),(30,104),(99,105),(NULL,106)"},
            {"fact_b","(10,200),(10,201),(11,202),(20,203),(30,204),(99,205),(NULL,206)"},
            {"bridge","(1,10),(1,11),(2,20),(NULL,30),(3,40)"},
            {"seed","(1,1),(1,1),(2,0),(NULL,1)"}};
        for(const auto &entry:data) {
            const auto path=root/(entry.first+"-chain.parquet");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES "+entry.second+") t(k,v)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
            auto table=tables.at("r");table.files={path};table.file_statistics.clear();table.file_row_groups.clear();
            table.statistics=TableStatistics{0,entry.first.find("fact")==0?128ULL*1024*1024:(entry.first=="bridge"?2ULL*1024*1024:240ULL)};
            table.statistics->rows_known=false;chain.emplace(entry.first,std::move(table));
        }
        auto chained=test::join_query_fixture(chain,"fact_a","fact_b");
        auto &body=chained.native_blocks.front();
        for(const auto &name:{"bridge","seed"}) {
            const uint32_t id=static_cast<uint32_t>(body.inputs.size()+1);
            const auto &table=chain.at(name);
            chained.relational->relations.push_back({id,name,name,TableDefinition({},table.schema)});
            body.inputs.push_back({id,0,name,table.schema});
            const uint32_t left=body.join_root;
            body.joins.push_back({id,0,0,NativeJoinKind::Inner,{}});
            const uint32_t right=static_cast<uint32_t>(body.joins.size());
            const auto condition=id==3?test::join_key_fixture(test::query_column(chained,1,"k"),test::query_column(chained,3,"v")):
                test::join_key_fixture(test::query_column(chained,3,"k"),test::query_column(chained,4,"k"));
            body.joins.push_back({0,left,right,NativeJoinKind::Inner,condition});body.join_root=static_cast<uint32_t>(body.joins.size());
        }
        body.filter=comparison_expression("=",test::query_column(chained,4,"v"),integer_expression(1));
        test::query_outputs(chained,{{"k",test::query_column(chained,1,"k")},{"a",test::query_column(chained,1,"v")},{"b",test::query_column(chained,2,"v")}});
        const auto scan=[&](const std::string &name){return "read_parquet("+sql_string(chain.at(name).files.front().string())+")";};
        auto expected=rows(db,"SELECT a.k,a.v,b.v FROM "+scan("fact_a")+" a JOIN "+scan("fact_b")+" b ON a.k=b.k JOIN "+scan("bridge")+" c ON a.k=c.v JOIN "+scan("seed")+" s ON c.k=s.k WHERE s.v=1");
        std::sort(expected.begin(),expected.end());
        std::vector<uint64_t> produced;
        for(bool enabled:{false,true}) {
            NativePlanningOptions options;options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
            options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
            options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=enabled;options.auto_broadcast_threshold_bytes=8*1024*1024;
            auto plan=compile_native_query(chained,chain,3,options);
            check(!enabled || bool(plan.preparation),"two-hop filter was not installed");
            std::optional<uint32_t> source_stage;
            for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &in:task.inputs)
                if(in.uri==chain.at("fact_a").files.front().string() || in.uri=="file://"+chain.at("fact_a").files.front().string())source_stage=stage.id;
            check(source_stage.has_value(),"two-hop fact source Stage missing");
            const auto job=root/(enabled?"chain-on":"chain-off");
            {NetworkOptions network;network.aqe_enabled=false;test::RegisteredCoordinator coordinator(job,{first.endpoint(),second.endpoint()},network);
                const auto path=coordinator.execute(plan);auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(path.string())+")");
                std::sort(actual.begin(),actual.end());check(actual==expected,"two-hop propagation changed duplicate/NULL semantics");}
            std::ifstream input(job/"materializations.log");std::string line;uint64_t count=0;bool found=false;
            const std::regex pattern("rows ([0-9]+)");
            while(std::getline(input,line))if(line.find(R"("event":"materialization_ready")")!=std::string::npos &&
                line.find(std::string(R"("stage_id":)")+std::to_string(*source_stage)+",")!=std::string::npos) {
                found=true;for(std::sregex_iterator it(line.begin(),line.end(),pattern),end;it!=end;++it)count+=std::stoull((*it)[1]);
            }
            check(found,"two-hop source materialization counters missing");produced.push_back(count);
        }
        check(produced[1]<produced[0],"second-hop key did not reduce fact rows before Shuffle");
        std::cout<<"runtime_filter two-hop source_rows="<<produced[0]<<" -> "<<produced[1]<<'\n';

        // A throwing residual belongs to the producer branch. Reading key
        // lineage through it must not authorize pruning that branch, but may
        // still restrict a separate peer source below a later safe Inner Join.
        auto origin_tables=chain;origin_tables.at("bridge").statistics=TableStatistics{0,240};
        origin_tables.at("bridge").statistics->rows_known=false;
        const auto origin_file=root/"origin-fact.parquet";
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (100,1),(101,1),(102,2),(103,NULL)) t(k,v)) TO "+sql_string(origin_file.string())+" (FORMAT PARQUET)");
        origin_tables.at("fact_a").files={origin_file};
        auto origin=test::join_query_fixture(origin_tables,"fact_a","bridge");
        auto &origin_body=origin.native_blocks.front();
        origin_body.joins.back().condition=boolean_expression(ExpressionKind::And,{
            test::join_key_fixture(test::query_column(origin,1,"v"),test::query_column(origin,2,"k")),
            comparison_expression(">",arithmetic_expression(ExpressionKind::Add,test::query_column(origin,1,"k"),integer_expression(1)),test::query_column(origin,2,"v"))});
        const auto &peer=origin_tables.at("fact_b");
        origin.relational->relations.push_back({3,"fact_b","peer",TableDefinition({},peer.schema)});
        origin_body.inputs.push_back({3,0,"peer",peer.schema});
        origin_body.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
        origin_body.joins.push_back({0,3,4,NativeJoinKind::Inner,test::join_key_fixture(test::query_column(origin,2,"v"),test::query_column(origin,3,"k"))});
        origin_body.join_root=5;
        origin_body.filter=comparison_expression("=",test::query_column(origin,2,"k"),integer_expression(1));
        test::query_outputs(origin,{{"k",test::query_column(origin,3,"k")},{"a",test::query_column(origin,1,"v")},{"b",test::query_column(origin,3,"v")}});
        NativePlanningOptions options;options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
        options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
        options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=true;options.auto_broadcast_threshold_bytes=1024;
        auto plan=compile_native_query(origin,origin_tables,3,options);
        check(bool(plan.preparation),"producer expression incorrectly blocked safe peer filtering");
        auto reference=rows(db,"SELECT b.k,a.v,b.v FROM read_parquet("+sql_string(origin_file.string())+") a JOIN "+scan("bridge")+" c ON a.v=c.k AND a.k+1>c.v JOIN "+scan("fact_b")+" b ON c.v=b.k WHERE c.k=1");
        std::sort(reference.begin(),reference.end());
        auto fused_options=options;fused_options.auto_broadcast_threshold_bytes=512ULL*1024*1024;
        auto fused=compile_native_query(origin,origin_tables,3,fused_options);
        check(!fused.preparation,"non-materialized throwing producer authorized peer pruning");
        {NetworkOptions network;network.aqe_enabled=false;test::RegisteredCoordinator coordinator(root/"origin-barrier",{first.endpoint(),second.endpoint()},network);
            const auto path=coordinator.execute(plan);auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(path.string())+")");
            std::sort(actual.begin(),actual.end());check(actual==reference,"read-only key lineage changed producer evaluation results");}

        // An empty restricted peer must not suppress an actual overflow in
        // the separately materialized producer. The producer-only SQL is an
        // independent expected-error witness; whole-query engine reordering
        // is deliberately not used as the exception-order oracle.
        const auto overflow_file=root/"origin-overflow.parquet",miss_file=root/"peer-miss.parquet";
        db.query("COPY (SELECT 9223372036854775807::BIGINT k,1::BIGINT v) TO "+sql_string(overflow_file.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT 99::BIGINT k,200::BIGINT v) TO "+sql_string(miss_file.string())+" (FORMAT PARQUET)");
        auto errors=origin_tables;errors.at("fact_a").files={overflow_file};errors.at("fact_b").files={miss_file};
        const auto is_overflow=[](const std::string &text){return text.find("Overflow")!=std::string::npos || text.find("overflow")!=std::string::npos;};
        bool producer_failed=false;
        try {db.query("SELECT a.k+1 FROM read_parquet("+sql_string(overflow_file.string())+") a JOIN "+scan("bridge")+" c ON a.v=c.k WHERE c.k=1");}
        catch(const std::exception &error){producer_failed=is_overflow(error.what());}
        check(producer_failed,"producer-only overflow witness did not fail");
        for(bool enabled:{false,true}) {
            auto error_options=options;error_options.optimizer.rules[NativeOptimizerRule::RuntimeFilter]=enabled;
            auto error_plan=compile_native_query(origin,errors,3,error_options);
            bool failed=false;
            {NetworkOptions network;network.aqe_enabled=false;test::RegisteredCoordinator coordinator(root/(enabled?"origin-error-on":"origin-error-off"),{first.endpoint(),second.endpoint()},network);
                try {(void)coordinator.execute(error_plan);}catch(const std::exception &error){failed=is_overflow(error.what());}}
            check(failed,"empty peer suppressed independently materialized producer overflow");
        }
    }

}
