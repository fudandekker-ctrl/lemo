#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_aggregates_scenarios(const TableCatalog &tables, const fs::path &root, const std::string &left) {
    std::vector<Scenario> scenarios;
    const auto allnull=root/"allnull.parquet", wide_a=root/"wide a.parquet", wide_b=root/"wide b.parquet";
    const auto empty = tables.at("empty");
    scenarios.push_back({"grouped_aggregate", aggregate_query(tables.at("l"),true),
        "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k"});
    scenarios.push_back({"global_aggregate", aggregate_query(tables.at("l"),false),
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left});
    auto empty_aggregate = aggregate_query(empty,false);
    empty_aggregate.relational->relations[0].table = "empty";
    scenarios.push_back({"empty_global_aggregate", empty_aggregate,
        "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false"});
    for(const auto &source:{std::string("l"),std::string("allnull"),std::string("empty")}) {
        const auto input=source=="allnull"?"read_parquet("+sql_string(allnull.string())+")":left;
        for(bool grouped:{false,true}) {
            const auto sql=std::string("SELECT ")+(grouped?"k,":"")+
                "avg(v),sum(v)::DECIMAL(38,0),count(v),count(*) FROM "+input+
                (source=="empty"?" WHERE false":"")+(grouped?" GROUP BY k":"");
            scenarios.push_back({"nonnull_count_"+source+(grouped?"_grouped":"_global"),
                nonnull_count_finalize_query(tables,source,grouped),sql});
        }
    }
    // Independent branches preserve duplicate set occurrences and global rows
    // on empty input; native oracle still uses its own cascade implementation.
    for (const auto &source : {std::string("l"), std::string("allnull"), std::string("empty")}) {
        for (bool independent : {false, true}) {
            auto query = aggregate_query(tables.at(source), true);
            query.relational->relations[0].table = source;
            auto &block = query.native_blocks[0];
            block.grouping_sets = {{0}, {}, {0}, {}};
            const auto key = block.groups.front();
            BoundExpression grouping{ExpressionKind::Scalar, {TypeKind::Integer}, true};
            grouping.name = "__cspark_native_grouping"; grouping.children = {key};
            test::query_outputs(query, {{"k", key}, {"total", test::aggregate_reference({TypeKind::Double}, 1)},
                {"g", std::make_shared<const BoundExpression>(grouping)}});
            NativePlanningOptions options;
            options.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets] = independent;
            if (independent) {
                for(bool partial:{false,true}) {
                    PhysicalBuildOptions build_options; build_options.optimizer = options.optimizer;
                    build_options.state_aggregates=partial;
                    const auto built = build_native_physical_query(query, tables, build_options);
                    bool map=false;
                    for (const auto &entry : built.plan.plan().nodes()) {
                        const auto kind=entry.second->kind();
                        map |= kind==physical::PhysicalNodeKind::PartialAggregate;
                        for (const auto &output : entry.second->outputs())for (const auto &column : output.columns)
                            if(column.role==physical::ValueRole::AggregateState)
                                check(partial && (kind==physical::PhysicalNodeKind::PartialAggregate ||
                                    kind==physical::PhysicalNodeKind::MergeAggregate),
                                    "independent grouping sets retained a cascade state edge");
                    }
                    if(partial && source=="l")check(map,"independent grouping branches lost their map aggregation");
                }
            }
            const auto input = source == "allnull" ? "read_parquet(" + sql_string(allnull.string()) + ")" :
                source == "empty" ? "(SELECT * FROM " + left + " WHERE false) e" : left;
            scenarios.push_back({"grouping_occurrences_" + source + (independent ? "_independent" : "_cascade"),
                query, "SELECT k,sum(v::DOUBLE),grouping(k)::INTEGER FROM " + input +
                " GROUP BY GROUPING SETS ((k),(),(k),())", false, options});
        }
    }
    for (bool independent : {false, true}) for (bool in_join : {false, true}) for (bool negate : {false, true}) {
        auto query = test::join_query_fixture(tables, "l", "r");
        const auto key = test::query_column(query, 1, "k");
        std::vector<Expression> members{key};
        for (int64_t i=1; i<=10; ++i) members.push_back(integer_expression(i*i+1));
        members.push_back(null_expression({TypeKind::BigInt}));
        auto &block = query.native_blocks[0];
        block.filter = scalar_expression(negate ? "not_in" : "in", std::move(members));
        block.aggregation = true; block.groups = {key}; block.grouping_sets = {{0}, {}};
        block.aggregates = {{"sum", {TypeKind::Double}, {cast_expression(test::query_column(query, 2, "v"), {TypeKind::Double})}}};
        test::query_outputs(query, {{"k", key}, {"total", test::aggregate_reference({TypeKind::Double}, 1)}});
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets] = independent;
        options.optimizer.rules[NativeOptimizerRule::InClause] = in_join;
        if (!in_join) {
            PhysicalBuildOptions build_options; build_options.optimizer = options.optimizer;
                // Isolate the GroupingSets rewrite proof from optional ordinary phases.
                build_options.state_aggregates=false;
            const auto built = build_native_physical_query(query, tables, build_options);
            for (const auto &entry : built.plan.plan().nodes())
                check(entry.second->kind() != physical::PhysicalNodeKind::ClosedSubquery,
                    "scalar IN unexpectedly closed the distributed Join");
        }
        const auto right = "read_parquet(" + sql_string((root/"right.parquet").string()) + ")";
        scenarios.push_back({std::string("grouping_join_in_") + (independent ? "independent_" : "cascade_") + (in_join ? "mark" : "scalar") + (negate ? "_not_in" : "_in"),
            query, "SELECT l.k,sum(r.v::DOUBLE) FROM " + left + " l JOIN " + right +
            " r ON l.k=r.k WHERE l.k " + (negate ? "NOT IN" : "IN") + " (2,5,10,17,26,37,50,65,82,101,NULL) GROUP BY GROUPING SETS ((l.k),())", false, options});
    }
    for (bool independent : {false, true}) {
        auto query = aggregate_query(tables.at("l"), true);
        auto &block = query.native_blocks[0];
        block.grouping_sets = {{0}, {}, {0}};
        block.aggregates.front().distinct = true;
        block.aggregates.front().filter = comparison_expression(">", test::query_column(query, 1, "v"), integer_expression(9));
        block.having = comparison_expression(">", test::aggregate_reference({TypeKind::Double}, 1), integer_expression(0));
        NativePlanningOptions options;
        options.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets] = independent;
        scenarios.push_back({std::string("grouping_distinct_filter_having_") + (independent ? "independent" : "kernel"), query,
            "SELECT k,sum(DISTINCT v::DOUBLE) FILTER (WHERE v>9) FROM " + left +
            " GROUP BY GROUPING SETS ((k),(),(k)) HAVING sum(DISTINCT v::DOUBLE) FILTER (WHERE v>9)>0", false, options});
    }
    auto compressed=compressed_aggregate_query(tables,"l");
    verify_compressed_aggregate(compressed,tables);
    scenarios.push_back({"compressed_aggregate",compressed,"SELECT channel,sum(amount) FROM (SELECT CASE WHEN k>1 THEN 'store_chan01' ELSE NULL END channel,v::DOUBLE amount FROM "+left+
        " UNION ALL SELECT CASE WHEN k>1 THEN 'catalog_ch02' ELSE NULL END,v::DOUBLE FROM "+left+") u GROUP BY channel"});
    scenarios.push_back({"compressed_aggregate_empty",compressed_aggregate_query(tables,"empty"),
        "SELECT NULL::VARCHAR channel,NULL::DOUBLE total WHERE false"});
    return scenarios;
}
