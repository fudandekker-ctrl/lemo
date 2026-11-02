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
    return scenarios;
}
