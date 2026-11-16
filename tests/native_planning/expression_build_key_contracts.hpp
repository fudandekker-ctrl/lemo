#pragma once
// Native HashJoin builds RHS keys eagerly; an empty RHS can suppress LHS keys.
// Independent oracle disables optional rewrites to retain that native pipeline domain.
void verify_expression_build_keys(const fs::path &root, WorkerServer &first,
                                  WorkerServer &second, DuckDBExecutor &db) {
    namespace p=physical;
    const Schema schema{{1,"k",{TypeKind::Integer},true}};
    const auto left=root/"key-left.parquet",right=root/"key-right.parquet";
    const auto bad=root/"key-overflow.parquet",empty=root/"key-empty.parquet";
    const auto write=[&](const fs::path &file,const std::string &select) {
        db.query("COPY ("+select+") TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    };
    write(left,"SELECT k::INTEGER k FROM (VALUES (1),(2),(NULL),(1)) t(k)");
    write(right,"SELECT k::INTEGER k FROM (VALUES (54),(55),(NULL),(54)) t(k)");
    write(bad,"SELECT (-2147483648)::INTEGER k");
    write(empty,"SELECT 0::INTEGER k WHERE false");
    db.query("PRAGMA disable_optimizer");
    NativePlanningOptions options;options.join_strategy=JoinStrategy::Shuffle;
    options.auto_broadcast=false;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder]=false;
    options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide]=false;
    options.optimizer.rules[NativeOptimizerRule::FilterPushdown]=false;
    const auto source=[&](const fs::path &file) {return TableDefinition({file,file},schema);};
    const auto bag=[&](const fs::path &file) {
        return "read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])";
    };
    const auto query=[&](const TableCatalog &tables,bool null_safe,bool build_key) {
        auto result=test::join_query_fixture(tables,"l","r");
        auto l=test::query_column(result,1,"k"),r=test::query_column(result,2,"k");
        const auto shifted=arithmetic_expression(ExpressionKind::Subtract,build_key?r:l,
            cast_expression(integer_expression(53),{TypeKind::Integer}));
        result.native_blocks[0].joins.back().condition=test::join_key_fixture(build_key?l:shifted,build_key?shifted:r,null_safe);
        test::query_outputs(result,{{"l",l},{"r",r}});return result;
    };
    const auto has_hash=[&](const NativeQuery &q,const TableCatalog &tables,const NativePlanningOptions &opts) {
        PhysicalBuildOptions build;build.buckets=3;build.optimizer=opts.optimizer;
        const auto candidate=build_native_physical_query(q,tables,build);
        bool found=false;
        for(const auto &entry:candidate.plan.plan().nodes())if(entry.second->kind()==p::PhysicalNodeKind::HashPartitionedJoin) {
            const auto &spec=dynamic_cast<const p::HashPartitionedJoinNode &>(*entry.second).parameters();
            check(spec.keys.size()==1,"expression Join changed equality key arity");
            check(spec.keys[0].right.ordinal>=schema.size(),"build expression did not get a hidden key slot");found=true;
        }
        return found;
    };
    unsigned serial=0;
    const auto execute=[&](const NativeQuery &q,const TableCatalog &tables,const NativePlanningOptions &opts) {
        const auto plan=compile_native_query(q,tables,3,opts);
        test::RegisteredCoordinator coordinator(root/("expression-key-"+std::to_string(serial++)),{first.endpoint(),second.endpoint()});
        const auto output=coordinator.execute(plan);return rows(db,"SELECT * FROM read_parquet("+sql_string(output.string())+")");
    };
    for(bool null_safe:{false,true})for(bool filter_pushdown:{false,true}) {
        const TableCatalog tables{{"l",source(left)},{"r",source(right)}};
        const auto q=query(tables,null_safe,true);auto opts=options;
        opts.optimizer.rules[NativeOptimizerRule::FilterPushdown]=filter_pushdown;
        const bool keyed=has_hash(q,tables,opts);
        // The frontend fixture represents NULL-safe equality as NOT(DISTINCT FROM).
        // With FilterPushdown disabled DuckDB may retain that arbitrary predicate,
        // outside comparison-key materialization. Ordinary equality must be Hash
        // in both modes; NULL-safe forms still require the independent bag oracle.
        if(!null_safe)check(keyed,"eager build arithmetic lost its Hash key");
        auto actual=execute(q,tables,opts);
        auto expected=rows(db,"SELECT l.k,r.k FROM "+bag(left)+" l JOIN "+bag(right)+" r ON l.k "+
            (null_safe?"IS NOT DISTINCT FROM":"=")+" r.k-53");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        check(actual==expected,"build expression changed NULL/duplicate bag");
    }
    for(const auto &probe:{left,empty}) {
        const TableCatalog tables{{"l",source(probe)},{"r",source(bad)}};
        const auto q=query(tables,false,true);
        check(has_hash(q,tables,options),"overflowing build key was silently made non-Hash");
        bool native_failed=false,distributed_failed=false;
        try{(void)rows(db,"SELECT l.k,r.k FROM "+bag(probe)+" l JOIN "+bag(bad)+" r ON l.k=r.k-53");}
        catch(const std::exception &error){native_failed=std::string(error.what()).find("Overflow in subtraction")!=std::string::npos;}
        try{(void)execute(q,tables,options);}
        catch(const std::exception &error){distributed_failed=std::string(error.what()).find("Overflow in subtraction")!=std::string::npos;}
        check(native_failed && distributed_failed,"build overflow domain changed with empty/nonempty probe");
    }
    {
        const TableCatalog tables{{"l",source(bad)},{"r",source(empty)}};
        const auto q=query(tables,false,false);
        check(!has_hash(q,tables,options),"throwing probe key bypassed CanThrow guard");
        const auto expected=rows(db,"SELECT l.k,r.k FROM "+bag(bad)+" l JOIN "+bag(empty)+" r ON l.k-53=r.k");
        check(expected.empty() && execute(q,tables,options).empty(),"empty build evaluated a throwing probe key");
    }
    {
        const TableCatalog tables{{"l",source(left)},{"r",source(bad)}};
        auto q=query(tables,false,true);q.native_blocks[0].has_slice=true;q.native_blocks[0].limit=0;
        db.query("PRAGMA enable_optimizer");
        auto limit_options=options;limit_options.optimizer.rules[NativeOptimizerRule::FilterPushdown]=true;
        const auto expected=rows(db,"SELECT l.k,r.k FROM "+bag(left)+" l JOIN "+bag(bad)+" r ON l.k=r.k-53 LIMIT 0");
        check(expected.empty() && execute(q,tables,limit_options).empty(),"LIMIT0 advanced build-key evaluation");
    }
    {
        const TableCatalog tables{{"l",source(left)},{"r",source(right)}};
        auto q=query(tables,false,true);q.native_blocks[0].joins.back().kind=NativeJoinKind::Left;
        check(!has_hash(q,tables,options),"build-key exception scope expanded to Outer Join");

    }
    // The default optimizer may flip equal-cost native sources whose actual
    // file cardinalities are unknown. The probe cast must remain lazy.
    const auto date_file = root / "join-probe-date.parquet";
    const auto timestamp_file = root / "join-build-timestamp.parquet";
    write(date_file, "SELECT DATE '1000000-01-01' AS k");
    const Schema dates{{1,"k",{TypeKind::Date},true}};
    const Schema timestamps{{1,"k",{TypeKind::Timestamp},true}};
    for (const auto &[empty_build, filtered] : {std::pair{true, false}, std::pair{false, false}, std::pair{true, true}}) {
        const auto build_file = timestamp_file.parent_path() /
            (empty_build ? "join-build-empty.parquet" : timestamp_file.filename().string());
        write(build_file, std::string("SELECT TIMESTAMP '2024-02-29' AS k") + (empty_build ? " WHERE false" : ""));
        const TableCatalog tables{{"l", TableDefinition({date_file}, dates)},
                                  {"r", TableDefinition({build_file}, timestamps)}};
        auto q = test::scan_query_fixture("l", tables.at("l"));
        auto &block = q.native_blocks.front();
        q.relational->relations.push_back({2,"r","r",TableDefinition({},timestamps)});
        block.inputs.push_back({2,0,"r",timestamps});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        BoundExpression predicate{ExpressionKind::Compare,{TypeKind::Boolean},true};
        predicate.name = "=";
        predicate.children = {test::query_column(q,1,"k"), test::query_column(q,2,"k")};
        block.joins.push_back({0,1,2,NativeJoinKind::Inner,std::make_shared<const BoundExpression>(std::move(predicate))});
        block.join_root = 3;
        if (filtered) {
            BoundExpression nonnull{ExpressionKind::IsNotNull,{TypeKind::Boolean},false};
            nonnull.children = {test::query_column(q,1,"k")};
            block.filter = std::make_shared<const BoundExpression>(std::move(nonnull));
        }
        const auto sql = "SELECT l.k FROM read_parquet(" + sql_string(date_file.string()) +
            ") l JOIN read_parquet(" + sql_string(build_file.string()) + ") r ON l.k=r.k" + (filtered ? " WHERE l.k IS NOT NULL" : "");
        bool oracle_error = false, cspark_error = false;
        try { check(rows(db,sql).empty(),"unexpected DuckDB DATE match"); }
        catch (const std::exception &error) { oracle_error = std::string(error.what()).find("can't be cast") != std::string::npos; if (!oracle_error) throw; }
        try { check(execute(q,tables,{}).empty(),"unexpected cspark DATE match"); }
        catch (const std::exception &error) { cspark_error = std::string(error.what()).find("can't be cast") != std::string::npos; if (!cspark_error) throw; }
        check(oracle_error == !empty_build && cspark_error == oracle_error,
              "DATE probe cast changed DuckDB empty-build error behavior");
    }
    std::cout<<"PASS expression build keys, NULL/duplicates, empty-side errors, LIMIT0 and probe/Outer guards"<<std::endl;
}
