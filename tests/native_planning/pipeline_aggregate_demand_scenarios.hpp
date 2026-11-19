#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregate_demand_scenarios(TableCatalog &tables, const fs::path &root, DuckDBExecutor &db, const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
    // A finite consumer may prefilter pure inputs, but must retain its fallible
    // projection in the demand domain. Exercise the conservative switch too.
    for(bool enabled:{false,true}) {
        auto finite=test::scan_query_fixture("l",tables.at("l"));
        finite.native_blocks[0].filter=comparison_expression("<",test::query_column(finite,1,"v"),integer_expression(10));
        test::query_outputs(finite,{{"narrow",cast_expression(test::query_column(finite,1,"v"),{TypeKind::Decimal,1,0})}});
        finite.native_blocks[0].materialized=true;
        NativeQueryBlock reader;reader.inputs={{0,1,"s",finite.native_blocks[0].output_schema}};
        reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};reader.join_root=1;
        reader.projections={{"narrow",bind_column(1,"s",reader.inputs[0].schema,"narrow")}};
        reader.output_schema=finite.native_blocks[0].output_schema;
        reader.has_slice=true;reader.limit=1;
        finite.native_blocks.push_back(reader);finite.native_root=2;
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::ClosedInputPushdown]=enabled;
        PhysicalBuildOptions physical_options;physical_options.optimizer=options.optimizer;
        auto build=build_native_physical_query(finite,tables,physical_options);
        bool filter=false,closed=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            if(entry.second->kind()==physical::PhysicalNodeKind::PartitionLocal) {
                const auto &node=dynamic_cast<const physical::PartitionLocalNode &>(*entry.second);
                for(const auto &step:node.parameters().steps) filter|=step.kind==physical::LocalStepKind::Filter;
            }
            if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion) closed=true;
        }
        check(closed && filter==enabled,"finite input pushdown: enabled="+std::to_string(enabled)+", filter="+std::to_string(filter)+", closed="+std::to_string(closed));
        scenarios.push_back({enabled?"finite_pure_filter_on":"finite_pure_filter_off",finite,
            "WITH s AS MATERIALIZED (SELECT v::DECIMAL(1,0) narrow FROM "+left+" WHERE v<10) SELECT narrow FROM s LIMIT 1",false,options});
        finite.native_blocks.back().limit=0;
        finite.native_blocks[0].filter=comparison_expression(">",test::query_column(finite,1,"v"),integer_expression(9));
        scenarios.push_back({enabled?"finite_zero_throw_on":"finite_zero_throw_off",finite,
            "WITH s AS MATERIALIZED (SELECT v::DECIMAL(1,0) narrow FROM "+left+" WHERE v>9) SELECT narrow FROM s LIMIT 0",false,options});
    }
    // A throwing filter must stay inside its finite CTE domain even when
    // ordinary output types are encodable.
    {
        auto guarded=test::scan_query_fixture("l",tables.at("l"));
        auto &producer=guarded.native_blocks[0];producer.materialized=true;
        const auto value=test::query_column(guarded,1,"v");
        producer.filter=comparison_expression("<",
            cast_expression(value,{TypeKind::Decimal,1,0}),integer_expression(9));
        test::query_outputs(guarded,{{"v",value}});
        NativeQueryBlock reader;reader.inputs={{0,1,"s",producer.output_schema}};
        reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};reader.join_root=1;
        reader.projections={{"v",bind_column(1,"s",producer.output_schema,"v")}};
        reader.output_schema=producer.output_schema;reader.has_slice=true;reader.limit=1;
        guarded.native_blocks.push_back(reader);guarded.native_root=2;
        auto build=build_native_physical_query(guarded,tables);bool closed=false;
        for(const auto &entry:build.plan.plan().nodes()) {
            if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion) closed=true;
            if(entry.second->kind()!=physical::PhysicalNodeKind::PartitionLocal) continue;
            const auto &node=dynamic_cast<const physical::PartitionLocalNode &>(*entry.second);
            for(const auto &step:node.parameters().steps)
                check(step.kind!=physical::LocalStepKind::Filter,"unsafe finite filter escaped its native guard");
        }
        check(closed,"unsafe finite filter lost its evaluation domain");
    }
    auto global=global_finalize_query(tables,"l");
    auto limited_global=limited_global_finalize_query(tables,"l");
    verify_global_aggregate_finalize(limited_global,tables,true);
    scenarios.push_back({"global_finalize_through_limit",limited_global,
        "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100) a"});
    scenarios.push_back({"global_finalize_limit_allnull",limited_global_finalize_query(tables,"allnull"),
        "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM read_parquet("+
            sql_string(allnull.string())+") LIMIT 100) a"});
    scenarios.push_back({"global_finalize_limit_empty",limited_global_finalize_query(tables,"empty"),
        "SELECT total::DECIMAL(38,0) FROM (SELECT sum(v) total FROM "+left+" WHERE false LIMIT 100) a"});
    auto skipped_finalizer=limited_global_finalize_query(tables,"l",100,1,1);
    verify_global_aggregate_finalize(skipped_finalizer,tables,true);
    scenarios.push_back({"global_finalize_offset_skips_cast",skipped_finalizer,
        "SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 100 OFFSET 1) a"});
    scenarios.push_back({"global_finalize_zero_skips_cast",limited_global_finalize_query(tables,"l",0,0,1),
        "SELECT total::DECIMAL(1,0) FROM (SELECT sum(v) total FROM "+left+" LIMIT 0) a"});
    auto demand_join=aggregate_demand_query(tables,false);
    verify_aggregate_demand_contracts(demand_join,tables,false);
    scenarios.push_back({"aggregate_demand_join",demand_join,
        "SELECT a.k,a.total,b.v FROM (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
            " GROUP BY k) a JOIN "+right+" b ON a.k=b.k"});
    {
        auto fixed=tables;
        fixed.at("l").statistics=TableStatistics{7,0};
        fixed.at("l").statistics->data_bytes_known=false;
        const auto has_demand_region=[](const NativeQuery &query, const TableCatalog &sources) {
            const auto build=build_native_physical_query(query,sources);
            return std::any_of(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
                [](const auto &entry) {
                    if(entry.second->kind()==physical::PhysicalNodeKind::ClosedSubquery)
                        return bool(dynamic_cast<const physical::ClosedSubqueryNode &>(*entry.second).parameters().stream_port);
                    if(entry.second->kind()!=physical::PhysicalNodeKind::SingleRegion) return false;
                    const auto &node=dynamic_cast<const physical::SingleRegionNode &>(*entry.second);
                    return node.parameters().semantic_families==std::vector<std::string>{"aggregate_demand"};
                });
        };
        check(!has_demand_region(demand_join, fixed),"a proved BIGINT SUM result conversion retained a closed aggregate region");
        NativePlanningOptions complete;
        complete.state_aggregates=false;
        const auto check_keyed_reduce = [&](const NativeQuery &query, const TableCatalog &sources) {
            const auto plan = compile_native_query(query, sources, 3, complete);
            const auto has_partitioned_reduce = std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
                if (stage.tasks.size() != 3) return false;
                const auto partitioning = plan_native_fragment(stage, stage.tasks.front()).partitioning;
                return partitioning.scope == NativePartitionScope::HashAggregate && partitioning.keys.size() == 1;
            });
            check(has_partitioned_reduce, "the proved aggregate did not produce a keyed reduce stage");
        };
        check_keyed_reduce(demand_join, fixed);
        auto compressed = fixed;
        auto &compressed_source = compressed.at("l");
        compressed_source = discover_parquet_table(compressed_source.files);
        collect_parquet_footer_statistics(compressed_source);
        const auto compressed_plan = build_native_physical_query(demand_join, compressed).session->copy_logical_plan();
        bool has_compression_cast = false;
        const auto inspect_compression = [&](const auto &self, duckdb::LogicalOperator &node) -> void {
            duckdb::LogicalOperatorVisitor::EnumerateExpressions(node, [&](auto *expression) {
                has_compression_cast |= (*expression)->CanThrow() &&
                    native_physical::proven_integral_compression_cast(**expression);
            });
            for (auto &child : node.children) self(self, *child);
        };
        inspect_compression(inspect_compression, *compressed_plan.root);
        check(has_compression_cast, "bounded aggregate fixture must retain a statistics-proven compression cast");
        check_keyed_reduce(demand_join, compressed);
        for (const auto kind : {TypeKind::SmallInt, TypeKind::Integer}) {
            const auto type = type_sql(DataType{kind});
            const auto path = root / ("demand-" + type + ".parquet");
            db.query("COPY (SELECT k, v::" + type + " v FROM " + left + ") TO " +
                sql_string(path.string()) + " (FORMAT PARQUET)");
            auto typed = fixed;
            auto &source = typed.at("l");
            source.schema[1].type = DataType{kind};
            source.files = {path};
            const auto query = aggregate_demand_query(typed, false);
            check_keyed_reduce(query, typed);
            if (kind == TypeKind::SmallInt) {
                source.statistics->rows = uint64_t(INT64_MAX) / (uint64_t(INT16_MAX) + 1) + 1;
                check(has_demand_region(query, typed), "SMALLINT SUM escaped its accumulator bound");
            }
        }
        check(has_demand_region(aggregate_demand_query(tables,false,"r",1), fixed),
              "a narrowing Decimal cast escaped the aggregate evaluation guard");
    }
    auto fixed_source = tables.at("l");
    fixed_source.statistics = TableStatistics{7, 0};
    fixed_source.statistics->data_bytes_known = false;
    tables.emplace("mixed_demand", std::move(fixed_source));
    const auto mixed_right_path = root / "mixed-demand-right.parquet";
    db.query("COPY (SELECT * FROM " + right + " UNION ALL SELECT 3::BIGINT,300::BIGINT) TO " +
        sql_string(mixed_right_path.string()) + " (FORMAT PARQUET)");
    tables.emplace("mixed_demand_right", TableDefinition({mixed_right_path}, tables.at("r").schema));
    const auto mixed_right = "read_parquet(" + sql_string(mixed_right_path.string()) + ")";
    for (const auto &functions : {std::vector<std::string>{"count", "count_star"}, {"avg"}, {"min", "max"}}) {
        for (const uint32_t precision : {38U, 1U}) {
            auto mixed = aggregate_demand_query(tables, false, "mixed_demand_right", precision, false, "mixed_demand");
            auto &producer = mixed.native_blocks.front();
            auto &consumer = mixed.native_blocks.back();
            const auto value = test::query_column(mixed, 1, "v");
            std::string sums, outputs;
            for (const auto &function : functions) {
                const auto type = function == "avg" ? DataType{TypeKind::Double} : DataType{TypeKind::BigInt};
                const bool star = function == "count_star";
                producer.aggregates.push_back({function, type, star ? std::vector<Expression>{} : std::vector<Expression>{value}});
                const auto ordinal = static_cast<uint32_t>(producer.aggregates.size());
                producer.projections.push_back({function, test::aggregate_reference(type, ordinal)});
                producer.output_schema.push_back({ordinal + 1, function, type, true});
                sums += "," + (star ? std::string("count(*)") : function + "(v)") + " AS " + function;
                outputs += ",a." + function;
            }
            consumer.inputs[0].schema = producer.output_schema;
            for (const auto &function : functions) {
                auto column = bind_column(1, "a", producer.output_schema, function);
                consumer.output_schema.push_back({
                    static_cast<uint32_t>(consumer.output_schema.size() + 1), function, column->type, column->nullable});
                consumer.projections.push_back({function, std::move(column)});
            }
            const std::string decimal = "DECIMAL(" + std::to_string(precision) + ",0)";
            const auto sql = "SELECT a.k,a.total,b.v" + outputs + " FROM (SELECT k,sum(v)::" + decimal +
                " total" + sums + " FROM " + left + " GROUP BY k) a JOIN " + mixed_right + " b ON a.k=b.k";
            const auto name = "mixed_demand_" + functions.front() + "_" + std::to_string(precision);
            PhysicalBuildOptions physical;
            physical.state_aggregates = false;
            const auto built = build_native_physical_query(mixed, tables, physical);
            const auto &result = built.plan.plan().result().columns;
            const auto oracle = rows(db, "DESCRIBE " + sql);
            check(result.size() == oracle.size(), "mixed aggregate result width differs from DuckDB");
            for (size_t i = 0; i < result.size(); ++i)
                check(result[i].type.ToString() == oracle[i][1], name + ": result type differs from DuckDB");
            NativePlanningOptions complete;
            complete.state_aggregates = false;
            if (precision == 1) {
                verify_aggregate_demand_contracts(mixed, tables, false);
                bool rejected = false, oracle_overflow = false;
                try {
                    (void)compile_native_query(mixed, tables, 3, complete);
                } catch (const physical::PhysicalCapabilityUnavailable &error) {
                    rejected = std::string(error.what()).find("no safe distributed plan") != std::string::npos;
                }
                try {
                    (void)rows(db, sql);
                } catch (const std::exception &error) {
                    oracle_overflow = std::string(error.what()).find(decimal) != std::string::npos;
                }
                check(rejected && oracle_overflow, name + ": unsafe closure was not rejected during planning");
                mixed.native_blocks.back().has_slice = true;
                mixed.native_blocks.back().limit = 0;
                scenarios.push_back({name + "_unconsumed", std::move(mixed), sql + " LIMIT 0", false, complete});
                continue;
            }
            const auto plan = compile_native_query(mixed, tables, 3, complete);
            size_t keyed_tasks = 0;
            for (const auto &stage : plan.stages) {
                if (stage.tasks.empty()) continue;
                if (plan_native_fragment(stage, stage.tasks.front()).partitioning.scope == NativePartitionScope::HashAggregate)
                    keyed_tasks += stage.tasks.size();
            }
            std::cout << name << " keyed aggregate tasks=" << keyed_tasks << std::endl;
            check(keyed_tasks == 3, name + ": safe mixed aggregate did not partition by key");
            const auto phased = compile_native_query(mixed, tables, 3);
            check(std::any_of(phased.stages.begin(), phased.stages.end(), [](const auto &stage) {
                if (stage.tasks.size() != 3) return false;
                const auto fragment = plan_native_fragment(stage, stage.tasks.front());
                const auto hashed = [](const auto &leaf) {
                    return leaf.partitioning.scope == NativePartitionScope::HashAggregate;
                };
                if (!is_native_region(fragment)) return hashed(fragment);
                const auto region = decode_native_region(fragment);
                return std::any_of(region.nodes.begin(), region.nodes.end(), [&](const auto &node) {
                    return hashed(node.fragment);
                });
            }), name + ": default plan lost keyed aggregation");
            scenarios.push_back({name + "_default", mixed, sql});
            scenarios.push_back({name, std::move(mixed), sql, false, complete});
        }
    }
    // Exercise real source types, rather than casting the aggregate input in
    // the plan, so the oracle and distributed Binder start from the same schema.
    for (const auto &type : {DataType{TypeKind::Float}, DataType{TypeKind::Double},
            DataType{TypeKind::Decimal, 4, 2}, DataType{TypeKind::Decimal, 9, 4},
            DataType{TypeKind::Decimal, 18, 6}, DataType{TypeKind::Decimal, 38, 14}, DataType{TypeKind::Decimal, 38, 0},
            DataType{TypeKind::Varchar}, DataType{TypeKind::Date}, DataType{TypeKind::Time},
            DataType{TypeKind::Timestamp}, DataType{TypeKind::TimestampTz}}) {
        const bool decimal = type.kind == TypeKind::Decimal;
        const bool numeric = decimal || type.kind == TypeKind::Float || type.kind == TypeKind::Double;
        const std::string name = "typed_demand_" + std::to_string(static_cast<unsigned>(type.kind)) +
            "_" + std::to_string(type.precision) + "_" + std::to_string(type.scale);
        const auto path = root / (name + ".parquet");
        std::string value;
        switch (type.kind) {
        case TypeKind::Varchar: value = "repeat(v::VARCHAR, 40)"; break;
        case TypeKind::Date: value = "DATE '2024-02-28' + v::INTEGER"; break;
        case TypeKind::Time: value = "TIME '00:00:00' + v * INTERVAL '1 microsecond'"; break;
        case TypeKind::Timestamp: value = "TIMESTAMP '2024-02-28 23:59:59.999999' + v * INTERVAL '1 microsecond'"; break;
        case TypeKind::TimestampTz: value = "TIMESTAMPTZ '2024-02-28 23:59:59.999999+08:00' + v * INTERVAL '1 microsecond'"; break;
        default: value = "v::DECIMAL(8,2) * 0.25::DECIMAL(3,2)"; break;
        }
        const bool overflow = decimal && type.precision == 38 && type.scale == 0;
        const auto input = overflow
            ? "SELECT 1::BIGINT AS k, v::DECIMAL(38,0) AS v FROM (VALUES ('99999999999999999999999999999999999999'), ('1')) t(v)"
            : "SELECT k, (" + value + ")::" + type_sql(type) + " AS v FROM " + left;
        db.query("COPY (" + input + ") TO " + sql_string(path.string()) + " (FORMAT PARQUET)");
        auto source = tables.at("mixed_demand");
        source.schema[1].type = type;
        source.files = {path};
        if (overflow) source.statistics->rows = 2;
        tables.emplace(name, std::move(source));
        const std::string scan = "read_parquet(" + sql_string(path.string()) + ")";
        const std::vector<std::vector<std::string>> calls = numeric
            ? std::vector<std::vector<std::string>>{{"sum"}, {"avg"}, {"sum", "avg"}}
            : std::vector<std::vector<std::string>>{{"min"}, {"max"}, {"min", "max"}};
        for (const auto &functions : calls) {
            auto query = aggregate_demand_query(tables, false, "mixed_demand_right", 38, false, name);
            auto &producer = query.native_blocks.front();
            auto &consumer = query.native_blocks.back();
            const auto argument = test::query_column(query, 1, "v");
            producer.aggregates.clear();
            producer.projections.resize(1);
            producer.output_schema.resize(1);
            consumer.projections.erase(consumer.projections.begin() + 1);
            consumer.output_schema.erase(consumer.output_schema.begin() + 1);
            consumer.output_schema.back().id = 2;
            std::string aggregate_sql, output_sql, suffix;
            for (const auto &function : functions) {
                DataType result = type;
                if (numeric)
                    result = decimal && function == "sum" ? DataType{TypeKind::Decimal, 38, type.scale} : DataType{TypeKind::Double};
                producer.aggregates.push_back({function, result, {argument}});
                const auto index = static_cast<uint32_t>(producer.aggregates.size());
                producer.projections.push_back({function, test::aggregate_reference(result, index)});
                producer.output_schema.push_back({index + 1, function, result, true});
                aggregate_sql += "," + function + "(v) AS " + function;
                output_sql += ",a." + function;
                suffix += "_" + function;
            }
            consumer.inputs[0].schema = producer.output_schema;
            for (const auto &function : functions) {
                auto column = bind_column(1, "a", producer.output_schema, function);
                consumer.output_schema.push_back({
                    static_cast<uint32_t>(consumer.output_schema.size() + 1), function, column->type, column->nullable});
                consumer.projections.push_back({function, std::move(column)});
            }
            if (functions.size() == 1 && !overflow &&
                ((type.kind == TypeKind::Float && functions[0] == "sum") ||
                 (type == DataType{TypeKind::Decimal, 18, 6} && functions[0] == "avg") ||
                 (type == DataType{TypeKind::Decimal, 38, 14} && functions[0] == "sum") ||
                 (type.kind == TypeKind::Date && functions[0] == "min") ||
                 (type.kind == TypeKind::Timestamp && functions[0] == "max"))) {
                const auto &function = functions.front();
                const auto result = producer.output_schema.back().type;
                const auto key_type = type.kind == TypeKind::Date ? DataType{TypeKind::Timestamp} :
                    type.kind == TypeKind::Timestamp ? DataType{TypeKind::Date} :
                    result == type ? DataType{TypeKind::Decimal, 38, 16} : type;
                const auto case_name = name + suffix + "_value_key";
                const auto keys_path = root / (case_name + ".parquet");
                const auto reference = "SELECT k" + aggregate_sql + " FROM " + scan + " GROUP BY k";
                db.query("COPY (SELECT k,CAST(" + function + " AS " + type_sql(key_type) +
                         ") AS v FROM (" + reference + ")) TO " + sql_string(keys_path.string()) + " (FORMAT PARQUET)");
                auto key_source = tables.at("mixed_demand_right");
                key_source.files = {keys_path};
                key_source.statistics.reset();
                key_source.schema[1].type = key_type;
                tables.emplace(case_name, key_source);

                auto keyed = query;
                keyed.relational->relations.back().table = case_name;
                keyed.relational->relations.back().definition = TableDefinition({}, key_source.schema);
                auto &join = keyed.native_blocks.back();
                join.inputs[1].schema = key_source.schema;
                auto left_key = bind_column(1, "a", producer.output_schema, function);
                auto right_key = bind_column(2, "b", key_source.schema, "v");
                BoundExpression equality{ExpressionKind::Compare, {TypeKind::Boolean}, true};
                equality.name = "=";
                equality.children = {left_key, right_key};
                join.joins.back().condition = std::make_shared<const BoundExpression>(std::move(equality));
                join.projections[1].expression = right_key;
                join.output_schema[1].type = key_type;
                const auto oracle_sql = "SELECT a.k,b.v,a." + function + " FROM (" + reference +
                    ") a JOIN read_parquet(" + sql_string(keys_path.string()) + ") b ON a." + function + "=b.v";
                NativePlanningOptions options;
                options.join_strategy = JoinStrategy::Shuffle;
                options.auto_broadcast = false;
                options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
                options.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
                options.optimizer.rules[NativeOptimizerRule::FilterPushdown] = false;
                const auto plan = expand_native_execution_regions_for_validation(compile_native_query(keyed, tables, 3, options));
                const auto oracle_schema = rows(db, "DESCRIBE " + oracle_sql);
                for (size_t i = 0; i < join.output_schema.size(); ++i) {
                    check(oracle_schema.at(i).at(1) == type_sql(join.output_schema[i].type),
                          case_name + ": declared result type differs from DuckDB");
                }
                size_t hash_join_tasks = 0, nested_join_tasks = 0;
                size_t hash_exchanges = 0, gather_exchanges = 0, broadcast_exchanges = 0;
                for (const auto &stage : plan.stages) {
                    for (const auto &exchange : stage.exchanges) {
                        hash_exchanges += exchange.kind == ExchangeKind::Hash;
                        gather_exchanges += exchange.kind == ExchangeKind::Gather;
                        broadcast_exchanges += exchange.kind == ExchangeKind::Broadcast;
                    }
                    if (stage.tasks.empty()) continue;
                    const auto scope = plan_native_fragment(stage, stage.tasks.front()).partitioning.scope;
                    if (scope == NativePartitionScope::HashJoin || scope == NativePartitionScope::HashJoinAggregate)
                        hash_join_tasks += stage.tasks.size();
                    if (scope == NativePartitionScope::PartitionedNestedLoopJoin)
                        nested_join_tasks += stage.tasks.size();
                }
                const bool fallible_probe = type.kind == TypeKind::Date || (result == type && type.kind == TypeKind::Decimal);
                check(hash_join_tasks == (fallible_probe ? 0 : 3), case_name + ": unexpected Hash Join task count");
                std::cout << case_name << " hash_join_tasks=" << hash_join_tasks
                          << " hash_exchanges=" << hash_exchanges << " gather_exchanges=" << gather_exchanges
                          << " broadcast_exchanges=" << broadcast_exchanges
                          << " nested_join_tasks=" << nested_join_tasks
                          << " final_tasks=" << plan.stages.back().tasks.size() << std::endl;
                scenarios.push_back({case_name, std::move(keyed), oracle_sql, false, options});
            }
            const auto sql = "SELECT a.k,b.v" + output_sql + " FROM (SELECT k" + aggregate_sql +
                " FROM " + scan + " GROUP BY k) a JOIN " + mixed_right + " b ON a.k=b.k";
            const auto oracle = rows(db, "DESCRIBE " + sql);
            for (const bool states : {false, true}) {
                const auto case_name = name + suffix + (states ? "_default" : "_complete");
                PhysicalBuildOptions physical;
                physical.state_aggregates = states;
                const auto built = build_native_physical_query(query, tables, physical);
                const auto &columns = built.plan.plan().result().columns;
                check(columns.size() == oracle.size(), case_name + ": result width differs from DuckDB");
                for (size_t i = 0; i < columns.size(); ++i)
                    check(columns[i].type.ToString() == oracle[i][1], case_name + ": result type differs from DuckDB");
                NativePlanningOptions options;
                options.state_aggregates = states;
                const auto plan = expand_native_execution_regions_for_validation(compile_native_query(query, tables, 3, options));
                size_t keyed_tasks = 0;
                for (const auto &stage : plan.stages)
                    if (!stage.tasks.empty() &&
                        plan_native_fragment(stage, stage.tasks.front()).partitioning.scope == NativePartitionScope::HashAggregate)
                        keyed_tasks += stage.tasks.size();
                std::cout << case_name << " keyed aggregate tasks=" << keyed_tasks << std::endl;
                check(keyed_tasks == 3, case_name + ": expected three keyed aggregate tasks");
                const bool expect_error = overflow && functions.front() == "sum";
                scenarios.push_back({case_name, query, sql, false, options,
                    expect_error ? "Overflow in SUM of DECIMAL" : ""});
                if (expect_error) {
                    auto unused = query;
                    unused.native_blocks.back().has_slice = true;
                    unused.native_blocks.back().limit = 0;
                    scenarios.push_back({case_name + "_unconsumed", std::move(unused), sql + " LIMIT 0", false, options});
                }
            }
        }
    }
    auto demand_shared=aggregate_demand_query(tables,true,"r",38,true);
    verify_aggregate_demand_contracts(demand_shared,tables,true);
    const auto shared_sql =
        "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(38,0) total FROM " + left +
        " GROUP BY k) SELECT a.k,a.total,b.total FROM g a JOIN g b ON a.k<b.k ORDER BY a.k,b.k LIMIT 3";
    check(!rows(db, shared_sql).empty(), "DuckDB produced no rows for the shared demand fixture");
    bool shared_rejected = false;
    try {
        (void)compile_native_query(demand_shared, tables, 3);
    } catch (const physical::PhysicalCapabilityUnavailable &error) {
        shared_rejected = std::string(error.what()).find("closed evaluation would execute GROUP BY") != std::string::npos;
    }
    check(shared_rejected, "shared demand silently executed GROUP BY in a single task");
    auto complete_shared=aggregate_demand_query(tables,true);
    auto &complete_reader=complete_shared.native_blocks.back();
    complete_reader.inputs.resize(1);
    complete_reader.joins={{1,0,0,NativeJoinKind::Inner,{}}};complete_reader.join_root=1;
    complete_reader.projections.resize(2);complete_reader.output_schema.resize(2);
    verify_grouped_aggregate_finalize(complete_shared,tables);
    {
        auto ordinary=build_native_physical_query(complete_shared,tables);
        size_t shared=0;
        for(const auto &entry:ordinary.plan.plan().nodes()) {
            shared+=entry.second->kind()==physical::PhysicalNodeKind::SharedBoundary;
            if(entry.second->kind()==physical::PhysicalNodeKind::SingleRegion)
                check(dynamic_cast<const physical::SingleRegionNode &>(*entry.second).parameters().semantic_families!=
                    std::vector<std::string>{"aggregate_demand"},"complete shared consumer acquired a demand closure");
        }
        check(shared==1,"complete shared producer lost its ordinary boundary");
    }
    scenarios.push_back({"aggregate_complete_shared",complete_shared,
        "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(38,0) total FROM "+left+
            " GROUP BY k) SELECT k,total FROM g"});
    auto unreached_aggregate=aggregate_demand_query(tables,true,"r",1);
    unreached_aggregate.native_blocks.back().has_slice=true;
    unreached_aggregate.native_blocks.back().limit=0;
    scenarios.push_back({"aggregate_demand_unreached_cast",unreached_aggregate,
        "WITH g AS MATERIALIZED (SELECT k,sum(v)::DECIMAL(1,0) total FROM "+left+
            " GROUP BY k) SELECT a.k,a.total,b.total FROM g a JOIN g b ON a.k<b.k LIMIT 0"});
    auto final_cast=global; const DataType narrow{TypeKind::Decimal,1,0};
    final_cast.native_blocks[0].projections[1].expression=cast_expression(
        test::aggregate_reference({TypeKind::Decimal,38,0},2),narrow);
    final_cast.native_blocks[0].output_schema[1].type=narrow;
    auto undemanded_cast=final_cast; undemanded_cast.native_blocks[0].has_slice=true;
    undemanded_cast.native_blocks[0].limit=0;
    scenarios.push_back({"global_finalize_zero_demand",undemanded_cast,
        "SELECT avg(v),sum(v)::DECIMAL(1,0),count(v) FROM "+left+" LIMIT 0"});
    return scenarios;
}
