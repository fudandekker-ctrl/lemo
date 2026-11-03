#pragma once
// Scenario construction and its coupled physical proofs share one behavior owner.
std::vector<Scenario> make_pipeline_ordering_scenarios(const TableCatalog &tables, const std::string &left, const std::string &right) {
    std::vector<Scenario> scenarios;
    auto scan = test::scan_query_fixture("l", tables.at("l"));
    const auto empty = tables.at("empty");
    auto sort = scan;
    sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),true,true},
        {test::query_column(sort,1,"k"),false,false}};
    scenarios.push_back({"sort", sort, "SELECT * FROM " + left + " ORDER BY v DESC NULLS FIRST,k", true});
    NativePlanningOptions ranged; ranged.range_sort = true;
    auto range_query = scan;
    range_query.native_blocks[0].order = {{test::query_column(range_query,1,"v"),false,true}};
    scenarios.push_back({"range_sort", range_query, "SELECT * FROM " + left + " ORDER BY v NULLS FIRST", true, ranged});
    auto hidden=sort;
    test::query_outputs(hidden,{{"k",test::query_column(hidden,1,"k")}});
    scenarios.push_back({"range_hidden_multikey",hidden,"SELECT k FROM "+left+" ORDER BY v DESC NULLS FIRST,k",true});
    NativePlanningOptions conservative;conservative.range_sort=false;
    scenarios.push_back({"complete_sort_switch_off",sort,"SELECT * FROM "+left+" ORDER BY v DESC NULLS FIRST,k",true,conservative});
    NativePlanningOptions no_partial;no_partial.state_aggregates=false;
    scenarios.push_back({"range_without_aggregate_optimization",sort,"SELECT * FROM "+left+" ORDER BY v DESC NULLS FIRST,k",true,no_partial});
    auto range_empty = test::scan_query_fixture("empty", empty);
    range_empty.native_blocks[0].order = {{test::query_column(range_empty,1,"v"),false,true}};
    scenarios.push_back({"range_empty", range_empty, "SELECT * FROM " + left + " WHERE false ORDER BY v NULLS FIRST", true, ranged});
    auto limit = sort;
    limit.native_blocks[0].has_slice = true;
    limit.native_blocks[0].limit = 3;
    limit.native_blocks[0].offset = 1;
    verify_distributed_topn(limit,tables);
    scenarios.push_back({"ordered_limit", limit, "SELECT * FROM " + left +
        " ORDER BY v DESC NULLS FIRST,k LIMIT 3 OFFSET 1", true});
    auto unordered = scan;
    unordered.native_blocks[0].has_slice = true;
    unordered.native_blocks[0].limit = 2;
    unordered.native_blocks[0].offset = 1;
    scenarios.push_back({"unordered_limit", unordered, "SELECT * FROM " + left});
    auto zero = scan;
    zero.native_blocks[0].has_slice = true;
    zero.native_blocks[0].limit = 0;
    scenarios.push_back({"zero_limit", zero, "SELECT * FROM " + left + " LIMIT 0"});
    for(const auto kind:{NativeJoinKind::Left,NativeJoinKind::Inner}) {
        auto nested=nested_topn_join_query(tables,kind);
        verify_intermediate_topn(nested,tables);
        const std::string join=kind==NativeJoinKind::Left ? "LEFT JOIN" : "JOIN";
        scenarios.push_back({"nested_topn_"+join,nested,
            "SELECT a.k,b.k FROM (SELECT * FROM "+left+" ORDER BY k,v LIMIT 2) a "+join+
            " (SELECT * FROM "+right+" ORDER BY k,v LIMIT 1) b ON a.k=b.k ORDER BY a.k LIMIT 2",true});
    }
    return scenarios;
}
