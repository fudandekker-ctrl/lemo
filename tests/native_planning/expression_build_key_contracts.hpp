#pragma once
#include "cspark/table/parquet.hpp"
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
    const auto check_full_rejected = [&](const NativeQuery &query, const TableCatalog &tables) {
        bool rejected = false;
        try { (void)compile_native_query(query, tables, 3, options); }
        catch (const p::PhysicalCapabilityUnavailable &error) {
            if (std::string(error.what()).find("FULL JOIN has no safe distributed plan") == std::string::npos) throw;
            rejected = true;
        }
        check(rejected, "unsafe FULL Join must be rejected before execution");
    };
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
    struct CastKeyCase {
        std::string name;
        DataType source_type;
        DataType key_type;
        std::string probe_sql;
        std::string build_value;
        bool implicit;
        bool overflow;
        bool prove_range = false;
    };
    const std::vector<CastKeyCase> cast_cases{
        {"bigint-double", {TypeKind::BigInt}, {TypeKind::Double},
         "SELECT k::BIGINT k FROM (VALUES (9007199254740992), (9007199254740993), (9007199254740994), (NULL)) t(k)",
         "9007199254740992", true, false},
        {"bigint-integer", {TypeKind::BigInt}, {TypeKind::Integer},
         "SELECT 2147483648::BIGINT k", "0", false, true},
        {"double-float", {TypeKind::Double}, {TypeKind::Float},
         "SELECT 1e100::DOUBLE k", "0", false, true},
        {"varchar-integer", {TypeKind::Varchar}, {TypeKind::Integer},
         "SELECT 'invalid'::VARCHAR k", "0", false, true},
        {"varchar-date", {TypeKind::Varchar}, {TypeKind::Date},
         "SELECT 'invalid'::VARCHAR k", "'2024-02-29'", false, true},
        {"decimal-safe", {TypeKind::Decimal, 38, 0}, {TypeKind::Decimal, 38, 10},
         "SELECT k::DECIMAL(38,0) k FROM (VALUES ('9999999999999999999999999999'), ('1'), (NULL)) t(k)",
         "1", true, false, true},
        {"decimal-scale", {TypeKind::Decimal, 38, 0}, {TypeKind::Decimal, 38, 10},
         "SELECT '10000000000000000000000000000'::DECIMAL(38,0) k", "0", true, true},
    };
    db.query("PRAGMA disable_optimizer");
    for (const auto &scenario : cast_cases) {
        const auto probe_file = root / (scenario.name + "-probe.parquet");
        write(probe_file, scenario.probe_sql);
        std::vector<fs::path> probe_paths{probe_file};
        if (scenario.prove_range) {
            const auto second_file = root / (scenario.name + "-probe-second.parquet");
            write(second_file, "SELECT k::DECIMAL(38,0) k FROM (VALUES ('-9999999999999999999999999999'), ('1')) t(k)");
            probe_paths.push_back(second_file);
        }
        std::string probe_scan = "read_parquet([";
        for (const auto &path : probe_paths) {
            if (probe_scan.back() != '[') probe_scan += ",";
            probe_scan += sql_string(path.string());
        }
        probe_scan += "])";
        for (bool empty_build : {false, true}) {
            const auto build_file = root / (scenario.name + (empty_build ? "-empty.parquet" : "-build.parquet"));
            const auto key_sql = type_sql(scenario.key_type);
            write(build_file, "SELECT " + scenario.build_value + "::" + key_sql +
                             " k" + (empty_build ? " WHERE false" : ""));
            TableCatalog tables{
                {"l", TableDefinition(probe_paths, {{1, "k", scenario.source_type, true}})},
                {"r", TableDefinition({build_file}, {{1, "k", scenario.key_type, true}})},
            };
            auto q = test::scan_query_fixture("l", tables.at("l"));
            auto &block = q.native_blocks.front();
            const auto &right_schema = tables.at("r").schema;
            q.relational->relations.push_back({2, "r", "r", TableDefinition({}, right_schema)});
            block.inputs.push_back({2, 0, "r", right_schema});
            block.joins.push_back({2, 0, 0, NativeJoinKind::Inner, {}});
            block.join_root = 3;
            auto lhs = test::query_column(q, 1, "k");
            auto rhs = test::query_column(q, 2, "k");
            BoundExpression predicate{ExpressionKind::Compare, {TypeKind::Boolean}, true};
            predicate.name = "=";
            predicate.children = {scenario.implicit ? lhs : cast_expression(lhs, scenario.key_type), rhs};
            block.joins.push_back({0, 1, 2, NativeJoinKind::Inner,
                                   std::make_shared<const BoundExpression>(std::move(predicate))});
            test::query_outputs(q, {{"l", lhs}, {"r", rhs}});

            PhysicalBuildOptions build;
            build.buckets = 3;
            build.optimizer = options.optimizer;
            const auto hash_eligible = [&](const NativeQuery &query) {
                const auto candidate = build_native_physical_query(query, tables, build);
                const auto &nodes = candidate.plan.plan().nodes();
                return std::any_of(nodes.begin(), nodes.end(), [](const auto &entry) {
                    return entry.second->kind() == p::PhysicalNodeKind::HashPartitionedJoin;
                });
            };
            if (scenario.prove_range) {
                check(!hash_eligible(q), scenario.name + ": missing range unexpectedly enabled Hash");
                const auto discovered = discover_parquet_table(probe_paths);
                auto &probe = tables.at("l");
                probe = discovered;
                probe.statistics->columns.clear();
                collect_parquet_footer_statistics(probe, 1);
                check(!hash_eligible(q), scenario.name + ": incomplete footer range enabled Hash");
                probe = discovered;
                check(statistics_has_exact_decimal_range(probe.statistics->columns.at(1), scenario.source_type),
                      scenario.name + ": expected an exact fixed-source Decimal range");
                check(hash_eligible(q), scenario.name + ": complete Decimal range did not enable a physical Hash Join");
                auto throwing_filter = test::scan_query_fixture("l", probe);
                const auto decimal_key = test::query_column(throwing_filter, 1, "k");
                const DataType narrow{TypeKind::Decimal, 1, 0};
                throwing_filter.native_blocks.front().filter = comparison_expression(
                    ">", cast_expression(decimal_key, narrow), cast_expression(integer_expression(0), narrow));
                auto filtered_join = q.native_blocks.front();
                filtered_join.inputs[0].source = 0;
                filtered_join.inputs[0].query = 1;
                throwing_filter.relational = q.relational;
                throwing_filter.native_blocks.push_back(std::move(filtered_join));
                throwing_filter.native_root = 2;
                check(!hash_eligible(throwing_filter), scenario.name + ": fallible filter admitted an early key route");
                const auto plan = expand_native_execution_regions_for_validation(compile_native_query(q, tables, 3, options));
                size_t join_tasks = 0;
                for (const auto &stage : plan.stages)
                    if (!stage.tasks.empty() &&
                        plan_native_fragment(stage, stage.tasks.front()).partitioning.scope == NativePartitionScope::HashJoin)
                        join_tasks += stage.tasks.size();
                check(join_tasks == 3, scenario.name + ": expected three Hash Join tasks with complete statistics");
            }
            if (scenario.name == "decimal-scale") {
                tables.at("l") = discover_parquet_table(probe_paths);
                check(statistics_has_exact_decimal_range(tables.at("l").statistics->columns.at(1), scenario.source_type),
                      scenario.name + ": overflow control lacks exact statistics");
            }
            check(hash_eligible(q) == !scenario.overflow, scenario.name + ": unexpected Hash eligibility");

            const auto probe_key = scenario.implicit ? "l.k" : "CAST(l.k AS " + key_sql + ")";
            const auto sql = "SELECT l.k,r.k FROM " + probe_scan +
                " l JOIN read_parquet(" + sql_string(build_file.string()) + ") r ON " + probe_key + "=r.k";
            using RowBag = decltype(rows(db, sql));
            const auto capture = [&](auto run) -> std::optional<RowBag> {
                try {
                    auto result = run();
                    std::sort(result.begin(), result.end());
                    return result;
                } catch (const std::exception &error) {
                    if (std::string(error.what()).find("Conversion Error") == std::string::npos) throw;
                    return std::nullopt;
                }
            };
            const auto expected = capture([&] { return rows(db, sql); });
            const auto actual = capture([&] { return execute(q, tables, options); });
            check(expected.has_value() == (empty_build || !scenario.overflow),
                  scenario.name + ": unexpected DuckDB conversion outcome");
            if (expected) {
                check(expected->size() == (empty_build ? 0 : 2),
                      scenario.name + ": unexpected DuckDB match count");
            }
            check(actual == expected, scenario.name + ": cspark and DuckDB differ on the Join result or conversion error");
        }
    }
    const auto extrema_file = root / "date-extrema.parquet";
    const auto null_dates = root / "date-extrema-all-null.parquet";
    const auto wide_dates = root / "date-extrema-out-of-range.parquet";
    const auto timestamp_keys = root / "date-extrema-timestamp-keys.parquet";
    const auto empty_keys = root / "date-extrema-empty-keys.parquet";
    write(extrema_file, "SELECT k::BIGINT k,v FROM (VALUES "
        "(1,DATE '2024-02-28'),(1,DATE '2024-02-29'),(1,NULL),(2,NULL)) t(k,v)");
    write(null_dates, "SELECT 1::BIGINT k,NULL::DATE v");
    write(wide_dates, "SELECT 1::BIGINT k,DATE '1000000-01-01' v");
    write(timestamp_keys, "SELECT 1::BIGINT k,v FROM "
        "(VALUES (TIMESTAMP '2024-02-28'),(TIMESTAMP '2024-02-29'),(NULL)) t(v)");
    write(empty_keys, "SELECT 1::BIGINT k,NULL::TIMESTAMP v WHERE false");
    struct AggregateKeyCase {
        std::string name;
        fs::path source;
        fs::path build;
        bool drop_stats, hash;
        size_t count;
        std::string error = {};
        bool drop_file_rows = false;
        fs::path second_source = {};
    };
    const std::vector<AggregateKeyCase> date_cases{
        {"safe", extrema_file, timestamp_keys, false, true, 1},
        {"safe_empty_build", extrema_file, empty_keys, false, true, 0},
        {"missing", extrema_file, timestamp_keys, true, false, 1},
        {"all_null", null_dates, timestamp_keys, false, false, 0},
        {"overflow", wide_dates, timestamp_keys, false, false, 0, "can't be cast"},
        {"overflow_empty_build", wide_dates, empty_keys, false, false, 0},
    };
    const auto safe_decimal = root / "sum-key-safe.parquet";
    const auto cast_overflow = root / "sum-key-cast-overflow.parquet";
    const auto sum_overflow = root / "sum-key-overflow.parquet";
    const auto decimal_keys = root / "sum-build-keys.parquet";
    const auto empty_decimals = root / "sum-empty-build.parquet";
    write(safe_decimal, "SELECT k::BIGINT k,v::DECIMAL(28,0) v FROM (VALUES (1,14),(1,-7),(2,NULL)) t(k,v)");
    write(cast_overflow, "SELECT 1::BIGINT k,'6000000000000000000000000000'::DECIMAL(38,0) v FROM range(2)");
    write(sum_overflow, "SELECT 1::BIGINT k,'50000000000000000000000000000000000000'::DECIMAL(38,0) v FROM range(2)");
    write(decimal_keys, "SELECT 1::BIGINT k,7::DECIMAL(38,10) v");
    write(empty_decimals, "SELECT 1::BIGINT k,NULL::DECIMAL(38,10) v WHERE false");
    const auto scaled_first = root / "sum-key-scaled-first.parquet";
    const auto scaled_second = root / "sum-key-scaled-second.parquet";
    const auto scaled_keys = root / "sum-key-scaled-build.parquet";
    db.query("SET threads=1");
    for (const auto &[path, amount] : {std::pair{scaled_first, "1.25"}, std::pair{scaled_second, "-0.50"}}) {
        db.query("COPY (SELECT CASE WHEN i=0 OR i=2048 THEN 1::BIGINT WHEN i=1 THEN 3::BIGINT ELSE 2::BIGINT END k,"
                 "CASE WHEN i=0 OR i=1 OR i=2048 THEN " + std::string(amount) + "::DECIMAL(18,2) END v "
                 "FROM range(4096) t(i)) TO " + sql_string(path.string()) +
                 " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    }
    write(scaled_keys, "SELECT 1::BIGINT k,1.50::DECIMAL(38,10) v");
    const std::vector<AggregateKeyCase> sum_cases{
        {"safe", safe_decimal, decimal_keys, false, true, 1},
        {"missing", safe_decimal, decimal_keys, true, false, 1},
        {"missing_file_rows", safe_decimal, decimal_keys, false, false, 1, {}, true},
        {"cast_overflow", cast_overflow, decimal_keys, false, false, 0, "Casting value"},
        {"cast_overflow_empty_build", cast_overflow, empty_decimals, false, false, 0},
        {"sum_overflow", sum_overflow, decimal_keys, false, false, 0, "Overflow in SUM of DECIMAL"},
        {"sum_overflow_empty_build", sum_overflow, empty_decimals, false, false, 0, "Overflow in SUM of DECIMAL"},
        {"scaled_multi_file", scaled_first, scaled_keys, false, true, 1, {}, false, scaled_second},
        {"scaled_multi_file_missing_rows", scaled_first, scaled_keys, false, false, 1, {}, true, scaled_second},
    };
    const auto full_build = root / "sum-full-build.parquet";
    const auto empty_probe = root / "sum-full-empty-probe.parquet";
    write(full_build, "SELECT 1::BIGINT k,v::DECIMAL(38,10) v FROM (VALUES (1.50),(1.50),(9.25),(NULL)) t(v)");
    write(empty_probe, "SELECT 1::BIGINT k,NULL::DECIMAL(18,2) v WHERE false");
    const std::vector<AggregateKeyCase> full_cases{
        {"safe", scaled_first, full_build, false, true, 6, {}, false, scaled_second},
        {"safe_empty_build", scaled_first, empty_decimals, false, true, 3, {}, false, scaled_second},
        {"empty_probe", empty_probe, full_build, false, false, 4},
        {"missing", scaled_first, full_build, true, false, 6, {}, false, scaled_second},
        {"missing_file_rows", scaled_first, full_build, false, false, 6, {}, true, scaled_second},
        {"cast_overflow", cast_overflow, decimal_keys, false, false, 0, "Casting value"},
        {"cast_overflow_empty_build", cast_overflow, empty_decimals, false, false, 1},
        {"sum_overflow", sum_overflow, decimal_keys, false, false, 0, "Overflow in SUM of DECIMAL"},
        {"sum_overflow_empty_build", sum_overflow, empty_decimals, false, false, 0, "Overflow in SUM of DECIMAL"},
    };
    const auto verify_aggregate_key = [&](const AggregateKeyCase &scenario, const std::string &function, bool full = false, bool companions = false) {
        const bool sum = function == "sum";
        const auto name = function + (sum ? "_decimal_key_" : "_date_key_") + (full ? "full_" : "") + (companions ? "mixed_" : "") + scenario.name;
        std::vector<fs::path> files{scenario.source};
        if (!scenario.second_source.empty()) files.push_back(scenario.second_source);
        TableCatalog tables{{"l", discover_parquet_table(files)},
                            {"r", discover_parquet_table({scenario.build})}};
        auto &left = tables.at("l");
        const auto value_type = sum ? DataType{TypeKind::Decimal, 38, left.schema.at(1).type.scale} :
            DataType{TypeKind::Date};
        const auto comparison_type = tables.at("r").schema.at(1).type;
        if (files.size() > 1) {
            check(left.file_row_groups.size() == 2 && left.statistics->rows == 8192,
                  name + ": expected two fixed files with a complete row count");
            for (const auto &file : left.file_row_groups)
                check(file.second.size() == 2, name + ": expected two row groups in each file");
        }
        const auto &bounds = left.statistics->columns.at(2);
        if (sum && scenario.source != empty_probe)
            check(statistics_has_exact_decimal_range(bounds, left.schema.at(1).type), name + ": missing Decimal range");
        else if (!sum && scenario.source != null_dates)
            check(statistics_has_exact_range(bounds, value_type), name + ": missing DATE range");
        if (scenario.drop_stats) left.statistics->columns.erase(2);
        if (scenario.drop_file_rows) left.file_statistics.at(files.back().string()).rows_known = false;

        auto q = aggregate_demand_query(tables, false);
        auto &producer = q.native_blocks.front();
        producer.aggregates = {{function, value_type, {test::query_column(q, 1, "v")}}};
        test::query_outputs(q, {{"k", test::query_column(q, 1, "k")},
                                {"value", test::aggregate_reference(value_type, 1)}});
        if (companions) {
            const auto source_type = left.schema.at(1).type;
            for (const std::string function : {"min", "max", "count"}) {
                const auto type = function == "count" ? DataType{TypeKind::BigInt} : source_type;
                producer.aggregates.push_back({function, type, {test::query_column(q, 1, "v")}});
                const auto index = static_cast<uint32_t>(producer.aggregates.size());
                producer.projections.push_back({function, test::aggregate_reference(type, index)});
                producer.output_schema.push_back({index + 1, function, type, true});
            }
        }
        auto &join = q.native_blocks.back();
        join.inputs[0].schema = producer.output_schema;
        const auto lkey = bind_column(1, "a", producer.output_schema, "value");
        const auto rkey = bind_column(2, "b", tables.at("r").schema, "v");
        BoundExpression predicate{ExpressionKind::Compare, {TypeKind::Boolean}, true};
        predicate.name = "=";
        predicate.children = {lkey, rkey};
        if (full) join.joins.back().kind = NativeJoinKind::Full;
        join.joins.back().condition = std::make_shared<const BoundExpression>(std::move(predicate));
        join.projections = {{"d", lkey}, {"ts", rkey}};
        join.output_schema = {{1, "d", value_type, true}, {2, "ts", comparison_type, true}};

        if (companions) {
            for (const std::string function : {"min", "max", "count"}) {
                const auto column = bind_column(1, "a", producer.output_schema, function);
                join.projections.push_back({function, column});
                join.output_schema.push_back({static_cast<uint32_t>(join.output_schema.size() + 1), function, column->type, true});
            }
        }
        std::string scan = "read_parquet([";
        for (const auto &file : files) {
            if (scan.back() != '[') scan += ",";
            scan += sql_string(file.string());
        }
        scan += "])";
        const auto sql = std::string("SELECT a.value AS d,b.v AS ts") + (companions ? ",a.min,a.max,a.cnt" : "") +
            " FROM (SELECT k," + function + "(v) AS value" + (companions ? ",min(v) AS min,max(v) AS max,count(v) AS cnt" : "") + " FROM " +
            scan + " GROUP BY k) a " + (full ? "FULL " : "") + "JOIN read_parquet(" +
            sql_string(scenario.build.string()) + ") b ON a.value=b.v";
        const auto expected_schema = rows(db, "DESCRIBE " + sql);
        const auto oracle_plan = rows(db, "EXPLAIN " + sql);
        check(oracle_plan.at(0).at(1).value().find("AS " + type_sql(comparison_type)) != std::string::npos,
              name + ": DuckDB comparison did not bind the expected cast");
        PhysicalBuildOptions build;
        build.buckets = 3;
        build.optimizer = options.optimizer;
        if (full && !scenario.hash) {
            check_full_rejected(q, tables);
            std::cout << name << " rejected during planning" << std::endl;
            return;
        }
        const auto built = build_native_physical_query(q, tables, build);
        const auto &columns = built.plan.plan().result().columns;
        check(columns.size() == expected_schema.size(), name + ": DuckDB result width differs");
        for (size_t i = 0; i < columns.size(); ++i)
            check(columns[i].type.ToString() == expected_schema[i][1], name + ": DuckDB result type differs");
        for (const auto &entry : built.plan.plan().nodes()) {
            if (entry.second->kind() != p::PhysicalNodeKind::HashPartitionedJoin) continue;
            const auto &contract = dynamic_cast<const p::HashPartitionedJoinNode &>(*entry.second).parameters();
            check(contract.hash.key_types == std::vector<duckdb::LogicalType>{decode_duckdb_type(comparison_type)},
                  name + ": Hash key type differs from the DuckDB comparison");
        }
        const auto plan = expand_native_execution_regions_for_validation(compile_native_query(q, tables, 3, options));
        size_t hash_tasks = 0, nested_tasks = 0, hash_exchanges = 0;
        for (const auto &stage : plan.stages) {
            for (const auto &exchange : stage.exchanges) hash_exchanges += exchange.kind == ExchangeKind::Hash;
            if (stage.tasks.empty()) continue;
            const auto scope = plan_native_fragment(stage, stage.tasks.front()).partitioning.scope;
            if (scope == NativePartitionScope::HashJoin) hash_tasks += stage.tasks.size();
            if (scope == NativePartitionScope::PartitionedNestedLoopJoin) nested_tasks += stage.tasks.size();
        }
        check(hash_tasks == (scenario.hash ? 3 : 0), name + ": unexpected Hash Join task count");
        if (full)
            check(plan.stages.back().tasks.size() == 3,
                  name + ": FULL Join did not preserve the expected task domain");
        using RowBag = decltype(rows(db, sql));
        const auto capture = [&](auto run) -> std::optional<RowBag> {
            try {
                auto result = run();
                std::sort(result.begin(), result.end());
                return result;
            } catch (const std::exception &error) {
                if (scenario.error.empty() || std::string(error.what()).find(scenario.error) == std::string::npos) throw;
                return std::nullopt;
            }
        };
        const auto expected = capture([&] { return rows(db, sql); });
        const auto actual = capture([&] { return execute(q, tables, options); });
        check(expected.has_value() == scenario.error.empty() && actual == expected,
              name + ": DuckDB result or conversion error differs");
        if (expected) check(expected->size() == scenario.count, name + ": unexpected DuckDB result count");
        std::cout << name << " hash_exchanges=" << hash_exchanges << " hash_join_tasks=" << hash_tasks
                  << " nested_join_tasks=" << nested_tasks << " final_tasks=" << plan.stages.back().tasks.size()
                  << " output="
                  << (actual ? std::to_string(actual->size()) : scenario.error) << std::endl;
    };
    for (const auto &scenario : date_cases) for (const std::string function : {"min", "max"})
        verify_aggregate_key(scenario, function);
    for (const auto &scenario : sum_cases) verify_aggregate_key(scenario, "sum");
    for (const auto &scenario : full_cases) verify_aggregate_key(scenario, "sum", true);
    for (const std::string function : {"min", "max"})
        verify_aggregate_key({"safe", extrema_file, timestamp_keys, false, true, 4}, function, true);
    verify_aggregate_key({"safe", scaled_first, full_build, false, true, 6, {}, false, scaled_second},
                         "sum", true, true);
    verify_aggregate_key({"missing", scaled_first, full_build, true, false, 6, {}, false, scaled_second},
                         "sum", true, true);
    {
        const TableCatalog tables{{"l", source(left)}, {"r", source(right)}};
        auto finite = query(tables, false, false);
        finite.native_blocks.front().has_slice = true;
        finite.native_blocks.front().limit = 1;
        bool rejected = false;
        try { (void)compile_native_query(finite, tables, 3, options); }
        catch (const p::PhysicalCapabilityUnavailable &error) {
            if (std::string(error.what()).find("finite evaluation would require a single join task") == std::string::npos)
                throw;
            rejected = true;
        }
        check(rejected, "finite demand cannot silently force a source-backed Join into one task");
    }
    {
        const auto ones = root / "finite-join-ones.parquet";
        write(ones, "SELECT 1::INTEGER k FROM range(2)");
        const TableCatalog tables{{"l", source(ones)}, {"r", source(ones)}};
        auto finite = test::join_query_fixture(tables, "l", "r");
        const auto key = test::query_column(finite, 1, "k");
        test::query_outputs(finite, {{"v", cast_expression(key, {TypeKind::Decimal, 1, 0})}});
        finite.native_blocks.front().has_slice = true;
        finite.native_blocks.front().limit = 1;
        const auto built = build_native_physical_query(finite, tables);
        const auto &nodes = built.plan.plan().nodes();
        check(std::any_of(nodes.begin(), nodes.end(), [](const auto &entry) {
            return entry.second->kind() == p::PhysicalNodeKind::HashPartitionedJoin;
        }), "a pure Join below a finite fallible projection must retain its Hash route");
        const auto scan = "read_parquet(" + sql_string(ones.string()) + ")";
        const auto sql = "SELECT l.k::DECIMAL(1,0) v FROM " + scan + " l JOIN " + scan + " r ON l.k=r.k LIMIT 1";
        const auto expected = rows(db, sql);
        check(expected.size() == 1 && execute(finite, tables, options) == expected,
              "finite projection over a partitioned Join differs from DuckDB");
    }
    {
        const TableCatalog tables{{"l", source(left)}};
        auto finite = test::scan_query_fixture("l", tables.at("l"));
        const auto key = test::query_column(finite, 1, "k");
        test::query_outputs(finite, {{"k", key}, {"v", cast_expression(key, {TypeKind::Decimal, 1, 0})}});
        auto &producer = finite.native_blocks.front();
        producer.materialized = true;
        const auto &fields = producer.output_schema;
        NativeQueryBlock consumer;
        consumer.inputs = {{0, 1, "a", fields}, {0, 1, "b", fields}};
        consumer.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}, {2, 0, 0, NativeJoinKind::Inner, {}},
            {0, 1, 2, NativeJoinKind::Inner,
             comparison_expression("=", bind_column(1, "a", fields, "k"), bind_column(2, "b", fields, "k"))}};
        consumer.join_root = 3;
        consumer.projections = {{"v", bind_column(1, "a", fields, "v")}};
        consumer.output_schema = {{1, "v", {TypeKind::Decimal, 1, 0}, true}};
        consumer.has_slice = true;
        consumer.limit = 1;
        finite.native_blocks.push_back(std::move(consumer));
        finite.native_root = 2;
        bool rejected = false;
        try { (void)compile_native_query(finite, tables, 3, options); }
        catch (const p::PhysicalCapabilityUnavailable &error) {
            if (std::string(error.what()).find("finite evaluation would require a single join task") == std::string::npos)
                throw;
            rejected = true;
        }
        check(rejected, "source-backed local CTE must not hide a single-task Join");
    }
    const auto direct_dates = root / "full-direct-date.parquet";
    const auto direct_wide_dates = root / "full-direct-date-wide.parquet";
    const auto direct_timestamps = root / "full-direct-timestamp.parquet";
    const auto direct_empty = root / "full-direct-timestamp-empty.parquet";
    write(direct_dates, "SELECT k,v,row_number() OVER () AS n FROM (VALUES "
        "(DATE '2024-02-28',DATE '2024-02-29'),(DATE '2024-02-28',DATE '2024-02-29'),(NULL,NULL)) t(k,v)");
    write(direct_wide_dates, "SELECT DATE '1000000-01-01' k, DATE '2024-02-29' v,1::BIGINT n");
    write(direct_timestamps, "SELECT k,v,row_number() OVER () AS n FROM (VALUES "
        "(TIMESTAMP '2024-02-28',TIMESTAMP '2024-02-29'),(TIMESTAMP '2024-03-01',TIMESTAMP '2024-03-02'),(NULL,NULL)) t(k,v)");
    write(direct_empty, "SELECT NULL::TIMESTAMP k,NULL::TIMESTAMP v,1::BIGINT n WHERE false");
    const auto decimal_round = root / "full-decimal-round.parquet";
    const auto decimal_round_wide = root / "full-decimal-round-wide.parquet";
    const auto decimal_round_wide_negative = root / "full-decimal-round-wide-negative.parquet";
    const auto decimal_round_build = root / "full-decimal-round-build.parquet";
    const auto decimal_round_empty = root / "full-decimal-round-empty.parquet";
    write(decimal_round, "SELECT k::DECIMAL(4,2) k,0::BIGINT v FROM (VALUES "
        "(99.94),(-99.94),(1.25),(-1.25),(1.26),(NULL)) t(k)");
    write(decimal_round_wide, "SELECT 99.95::DECIMAL(4,2) k,0::BIGINT v");
    write(decimal_round_wide_negative, "SELECT -99.95::DECIMAL(4,2) k,0::BIGINT v");
    write(decimal_round_build, "SELECT k::DECIMAL(3,1) k,0::BIGINT v FROM "
        "(VALUES (99.9),(-99.9),(1.3),(-1.3),(0),(NULL)) t(k)");
    write(decimal_round_empty, "SELECT NULL::DECIMAL(3,1) k,0::BIGINT v WHERE false");
    struct DirectFullCase {
        std::string name;
        fs::path probe, build;
        std::string extra;
        size_t hash_keys;
        bool missing = false;
        bool error = false;
        bool downscale = false;
    };
    const std::vector<DirectFullCase> direct_cases{
        {"direct", direct_dates, direct_timestamps, "", 1},
        {"composite", direct_dates, direct_timestamps, "=", 2},
        {"safe_residual", direct_dates, direct_timestamps, "safe", 1},
        {"proven_residual_cast", direct_dates, direct_timestamps, "<", 1},
        {"partial_proof", direct_dates, direct_timestamps, "=", 0, true},
        {"residual_missing_proof", direct_dates, direct_timestamps, "<", 0, true},
        {"wide", direct_wide_dates, direct_timestamps, "", 0, false, true},
        {"wide_empty", direct_wide_dates, direct_empty, "", 0},
        {"safe_empty", direct_dates, direct_empty, "", 1},
        {"round", decimal_round, decimal_round_build, "", 1, false, false, true},
        {"round_missing", decimal_round, decimal_round_build, "", 0, true, false, true},
        {"round_wide", decimal_round_wide, decimal_round_build, "", 0, false, true, true},
        {"round_wide_negative", decimal_round_wide_negative, decimal_round_build, "", 0, false, true, true},
        {"round_wide_empty", decimal_round_wide, decimal_round_empty, "", 0, false, false, true},
    };
    for (const auto &scenario : direct_cases) {
        const auto name = (scenario.downscale ? "full_decimal_" : "full_date_") + scenario.name;
        TableCatalog tables{{"l", discover_parquet_table({scenario.probe})},
                            {"r", discover_parquet_table({scenario.build})}};
        if (scenario.missing) tables.at("l").statistics->columns.erase(scenario.downscale ? 1 : 2);
        auto q = test::scan_query_fixture("l", tables.at("l"));
        auto &block = q.native_blocks.front();
        const auto &right_schema = tables.at("r").schema;
        q.relational->relations.push_back({2, "r", "r", TableDefinition({}, right_schema)});
        block.inputs.push_back({2, 0, "r", right_schema});
        block.joins.push_back({2, 0, 0, NativeJoinKind::Inner, {}});
        block.join_root = 3;
        const auto lk = test::query_column(q, 1, "k"), rk = test::query_column(q, 2, "k");
        const auto lv = test::query_column(q, 1, "v"), rv = test::query_column(q, 2, "v");
        const auto cmp = [](const std::string &op, const Expression &lhs, const Expression &rhs) {
            BoundExpression value{ExpressionKind::Compare, {TypeKind::Boolean}, true};
            value.name = op;
            value.children = {lhs, rhs};
            return std::make_shared<const BoundExpression>(std::move(value));
        };
        auto predicate = cmp("=", scenario.downscale ? cast_expression(lk, rk->type) : lk, rk);
        std::string extra;
        if (scenario.extra == "safe") {
            predicate = boolean_expression(ExpressionKind::And, {
                predicate, cmp("<", test::query_column(q, 1, "n"), test::query_column(q, 2, "n"))});
            extra = " AND l.n<r.n";
        } else if (!scenario.extra.empty()) {
            predicate = boolean_expression(ExpressionKind::And, {predicate, cmp(scenario.extra, lv, rv)});
            extra = " AND l.v" + scenario.extra + "r.v";
        }
        block.joins.push_back({0, 1, 2, NativeJoinKind::Full, predicate});
        test::query_outputs(q, {{"lk", lk}, {"lv", lv}, {"rk", rk}, {"rv", rv}});
        PhysicalBuildOptions build;
        build.buckets = 3;
        build.optimizer = options.optimizer;
        if (!scenario.hash_keys) {
            check_full_rejected(q, tables);
            if (scenario.name == "residual_missing_proof") {
                auto limited = q;
                limited.native_blocks.front().has_slice = true;
                limited.native_blocks.front().limit = 1;
                check_full_rejected(limited, tables);
            }
            std::cout << name << " rejected during planning" << std::endl;
            continue;
        }
        const auto built = build_native_physical_query(q, tables, build);
        size_t keys = 0;
        for (const auto &entry : built.plan.plan().nodes()) {
            if (entry.second->kind() == p::PhysicalNodeKind::HashPartitionedJoin)
                keys = dynamic_cast<const p::HashPartitionedJoinNode &>(*entry.second).parameters().keys.size();
        }
        check(keys == scenario.hash_keys, name + ": unexpected FULL Join plan");
        const auto plan = expand_native_execution_regions_for_validation(compile_native_query(q, tables, 3, options));
        const auto tasks = plan.stages.back().tasks.size();
        check(tasks == 3, name + ": unexpected FULL Join task count");
        const auto sql = "SELECT l.k AS lk,l.v AS lv,r.k AS rk,r.v AS rv FROM read_parquet(" +
            sql_string(scenario.probe.string()) + ") l FULL JOIN read_parquet(" +
            sql_string(scenario.build.string()) + ") r ON " + (scenario.downscale ? "CAST(l.k AS DECIMAL(3,1))" : "l.k") + "=r.k" + extra;
        const auto schema = rows(db, "DESCRIBE " + sql);
        const auto &columns = built.plan.plan().result().columns;
        check(columns.size() == schema.size(), name + ": wrong output width");
        for (size_t i = 0; i < columns.size(); ++i)
            check(columns[i].type.ToString() == schema[i][1], name + ": wrong output type");
        using RowBag = decltype(rows(db, sql));
        const auto capture = [&](auto run) -> std::optional<RowBag> {
            try {
                auto result = run();
                std::sort(result.begin(), result.end());
                return result;
            } catch (const std::exception &error) {
                if (std::string(error.what()).find(scenario.downscale ? "Casting value" : "can't be cast") == std::string::npos) throw;
                return std::nullopt;
            }
        };
        const auto expected = capture([&] { return rows(db, sql); });
        if (scenario.name == "direct") {
            const auto small = compile_native_query(q, tables, 1, options);
            check(small.stages.back().tasks.size() == 1, "valid FULL Hash plan must accept a one-bucket execution");
            test::RegisteredCoordinator coordinator(root / "full-small-bucket", {first.endpoint(), second.endpoint()});
            const auto result = coordinator.execute(small);
            auto actual = rows(db, "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")");
            std::sort(actual.begin(), actual.end());
            check(expected && actual == *expected, "one-bucket FULL Hash plan differs from DuckDB");
        }
        const auto actual = capture([&] { return execute(q, tables, options); });
        check(expected.has_value() == !scenario.error && actual == expected, name + ": DuckDB result or error differs");
        std::cout << name << " hash_keys=" << keys << " tasks=" << tasks
                  << " output=" << (actual ? std::to_string(actual->size()) : "conversion error") << std::endl;
    }
    db.query("PRAGMA enable_optimizer");
    std::cout<<"PASS expression build keys, NULL/duplicates, empty-side errors, LIMIT0 and probe/Outer guards"<<std::endl;
}
