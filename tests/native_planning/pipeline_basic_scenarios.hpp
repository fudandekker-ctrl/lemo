#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_basic_scenarios(const TableCatalog &tables, const std::string &left) {
    std::vector<Scenario> scenarios;
    const auto empty = tables.at("empty");
    auto scan = test::scan_query_fixture("l", tables.at("l"));
    scenarios.push_back({"read", scan, "SELECT * FROM " + left});
    auto filter = scan;
    filter.native_blocks[0].filter = comparison_expression(">", test::query_column(filter,1,"v"), integer_expression(9));
    scenarios.push_back({"filter", filter, "SELECT * FROM " + left + " WHERE v>9"});
    auto project = filter;
    test::query_outputs(project, {{"value", test::query_column(project,1,"v")}});
    scenarios.push_back({"project", project, "SELECT v AS value FROM " + left + " WHERE v>9"});
    scenarios.push_back({"empty_read", test::scan_query_fixture("empty", empty),
        "SELECT * FROM " + left + " WHERE false"});
    // Map grouping must reduce bags only for duplicate-insensitive consumers.
    // Keep the final DISTINCT/set node and the independently switchable fallback.
    for (const auto &source : {std::string("l"), std::string("empty")}) {
        auto distinct = test::scan_query_fixture(source, tables.at(source));
        distinct.native_blocks[0].distinct = true;
        for (bool enabled : {false, true}) {
            PhysicalBuildOptions build_options; build_options.state_aggregates = enabled;
            auto built = build_native_physical_query(distinct, tables, build_options);
            size_t partials = 0, finals = 0;
            for (const auto &entry : built.plan.plan().nodes()) {
                partials += entry.second->kind() == physical::PhysicalNodeKind::PartialAggregate;
                finals += entry.second->kind() == physical::PhysicalNodeKind::Distinct;
            }
            check(finals == 1 && partials == (enabled ? 1U : 0U), "DISTINCT map/final phase or fallback missing");
            NativePlanningOptions options; options.state_aggregates = enabled;
            scenarios.push_back({"distinct_candidates_" + source + (enabled ? "_on" : "_off"), distinct,
                "SELECT DISTINCT * FROM " + left + (source == "empty" ? " WHERE false" : ""), false, options});
        }
    }
    for (const auto kind : {NativeQueryKind::IntersectDistinct, NativeQueryKind::ExceptDistinct,
                            NativeQueryKind::IntersectAll, NativeQueryKind::ExceptAll}) {
        const bool all = kind == NativeQueryKind::IntersectAll || kind == NativeQueryKind::ExceptAll;
        const bool intersect = kind == NativeQueryKind::IntersectAll || kind == NativeQueryKind::IntersectDistinct;
        for (const auto &rhs : {std::string("l"), std::string("empty")}) {
            auto query = scan;
            auto right_query = test::scan_query_fixture(rhs, tables.at(rhs));
            auto relation = right_query.relational->relations.front(); relation.id = 2;
            query.relational->relations.push_back(std::move(relation));
            right_query.native_blocks[0].inputs[0].source = 2;
            NativeQueryBlock operation; operation.kind = kind; operation.left = 1; operation.right = 2;
            operation.output_schema = scan.native_blocks[0].output_schema;
            query.native_blocks = {scan.native_blocks[0], right_query.native_blocks[0], operation}; query.native_root = 3;
            for (bool enabled : {false, true}) {
                PhysicalBuildOptions build_options; build_options.state_aggregates = enabled;
                auto built = build_native_physical_query(query, tables, build_options);
                size_t partials = 0;
                for (const auto &entry : built.plan.plan().nodes())
                    partials += entry.second->kind() == physical::PhysicalNodeKind::PartialAggregate;
                check(enabled && !all ? partials >= 2 : partials == 0, "set map grouping changed ALL multiplicities or ignored fallback");
                NativePlanningOptions options; options.state_aggregates = enabled;
                const auto label = std::string(intersect ? "intersect" : "except") + (all ? "_all" : "_distinct");
                scenarios.push_back({label + "_candidates_" + rhs + (enabled ? "_on" : "_off"), query,
                    "SELECT * FROM " + left + (intersect ? " INTERSECT " : " EXCEPT ") + (all ? "ALL " : "") +
                    "SELECT * FROM " + left + (rhs == "empty" ? " WHERE false" : ""), false, options});
            }
        }
    }
    auto ordered_distinct=scan;
    ordered_distinct.native_blocks[0].distinct_on={test::query_column(ordered_distinct,1,"k")};
    ordered_distinct.native_blocks[0].order={{test::query_column(ordered_distinct,1,"k"),false,false},
        {test::query_column(ordered_distinct,1,"v"),true,false}};
    auto distributed=build_native_physical_query(ordered_distinct,tables);
    namespace p = physical;
    const auto prepared = p::prepare_physical_plan(std::move(distributed.plan));
    const auto partitioned = p::lower_physical_partitions(prepared);
    bool grouped = false;
    for (const auto &item : prepared.plan().nodes()) {
        const auto *node = dynamic_cast<const p::OrderedDistinctNode *>(item.second.get());
        if (!node) continue;
        const auto &spec = node->parameters();
        const auto &input = node->inputs().front();
        const auto *exchange = dynamic_cast<const p::ExchangeNode *>(&prepared.plan().node(input.producer.node));
        check(spec.hash && spec.buckets > 1 && exchange && exchange->parameters().mode == p::ExchangeMode::Hash,
            "DISTINCT ON lacks a prepared Hash Exchange for complete groups");
        const p::OutputRef output{node->id(), node->outputs().front().port};
        check(spec.selection_order.size() == 2 && node->required_inputs().front().ordering.empty() &&
            prepared.properties().at(output).ordering.keys.empty(),
            "DISTINCT ON selection order leaked into its physical ordering contract");
        for (const auto bucket : partitioned.output(output).partitions) {
            const auto reads = partitioned.reads(output, input.port, bucket);
            check(reads.size() == 1 && reads.front().partition == bucket && !reads.front().bucket,
                "DISTINCT ON must consume the complete prepared reducer partition");
        }
        grouped = true;
    }
    check(grouped,"DISTINCT ON selection node missing");
    scenarios.push_back({"partitioned_distinct_on",ordered_distinct,
        "SELECT DISTINCT ON (k) * FROM "+left+" ORDER BY k,v DESC", true});
    return scenarios;
}
