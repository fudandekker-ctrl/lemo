#include "../native_query_fixture.hpp"
#include "../registered_cluster_fixture.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/worker/server.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <optional>
#include <unistd.h>

namespace {
using namespace cspark;
namespace fs = std::filesystem;
using Rows = std::vector<std::vector<std::optional<std::string>>>;
void check(bool value, const std::string &message) {
    if (!value) throw std::runtime_error(message);
}
Rows rows(DuckDBExecutor &db, const std::string &sql) {
    Rows result;
    db.query(sql, [&](duckdb_data_chunk chunk) {
        auto &data = *reinterpret_cast<duckdb::DataChunk *>(chunk);
        for (duckdb::idx_t row = 0; row < data.size(); ++row) {
            std::vector<std::optional<std::string>> values;
            for (duckdb::idx_t col = 0; col < data.ColumnCount(); ++col) {
                const auto value = data.GetValue(col, row);
                values.push_back(value.IsNull() ? std::nullopt : std::optional<std::string>(value.ToString()));
            }
            result.push_back(std::move(values));
        }
        return true;
    });
    return result;
}
NativeQuery aggregate_query(const TableDefinition &source, bool grouped, bool integer_sum = false) {
    auto query = test::scan_query_fixture("l", source);
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    const auto k = test::query_column(query, 1, "k");
    const auto v = test::query_column(query, 1, "v");
    const DataType output = integer_sum ? DataType{TypeKind::Decimal, 38, 0} : DataType{TypeKind::Double};
    const auto argument = integer_sum ? v : cast_expression(v, {TypeKind::Double});
    block.aggregates = {{"sum", output, {argument}}};
    const auto sum = test::aggregate_reference(output, 1);
    if (grouped) {
        block.groups = {k};
        test::query_outputs(query, {{"k", k}, {"total", sum}});
    } else test::query_outputs(query, {{"total", sum}});
    return query;
}
struct Scenario {
    std::string name;
    NativeQuery query;
    std::string expected;
    bool ordered = false;
};
} // namespace
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-physical-pipeline-" + std::to_string(getpid()));
    try {
        check(fs::create_directory(root), "fixture directory already exists");
        DuckDBExecutor db((root / "oracle").string());
        Schema schema{{1, "k", {}, true}, {2, "v", {}, true}};
        const auto a = root / "left a.parquet", b = root / "left b.parquet", r = root / "right.parquet";
        const auto write = [&](const fs::path &file, const std::string &values) {
            db.query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + values +
                ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        };
        write(a, "(1,10),(2,20),(NULL,30),(1,10)");
        write(b, "(1,5),(3,NULL),(4,40)");
        write(r, "(1,100),(1,101),(2,200),(NULL,300)");
        TableCatalog tables{{"l", TableDefinition({a,b}, schema)}, {"r", TableDefinition({r}, schema)}};
        auto empty = TableDefinition({}, schema);
        empty.empty_source = true;
        tables.emplace("empty", empty);
        const auto left = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) + "])";
        const auto right = "read_parquet(" + sql_string(r.string()) + ")";
        std::vector<Scenario> scenarios;
        auto scan = test::scan_query_fixture("l", tables.at("l"));
        scenarios.push_back({"read", scan, "SELECT * FROM " + left});
        auto filter = scan;
        filter.native_blocks[0].filter = comparison_expression(">", test::query_column(filter,1,"v"), integer_expression(9));
        scenarios.push_back({"filter", filter, "SELECT * FROM " + left + " WHERE v>9"});
        auto project = filter;
        test::query_outputs(project, {{"value", test::query_column(project,1,"v")}});
        scenarios.push_back({"project", project, "SELECT v AS value FROM " + left + " WHERE v>9"});
        auto join = test::join_query_fixture(tables,"l","r");
        test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
            {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
        scenarios.push_back({"inner_join", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
            " l JOIN " + right + " r ON l.k=r.k"});
        scenarios.push_back({"grouped_aggregate", aggregate_query(tables.at("l"),true),
            "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k"});
        scenarios.push_back({"global_aggregate", aggregate_query(tables.at("l"),false),
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left});
        scenarios.push_back({"empty_read", test::scan_query_fixture("empty", empty),
            "SELECT * FROM " + left + " WHERE false"});
        auto empty_aggregate = aggregate_query(empty,false);
        empty_aggregate.relational->relations[0].table = "empty";
        scenarios.push_back({"empty_global_aggregate", empty_aggregate,
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false"});
        auto sort = scan;
        sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),true,true},
            {test::query_column(sort,1,"k"),false,false}};
        scenarios.push_back({"sort", sort, "SELECT * FROM " + left + " ORDER BY v DESC NULLS FIRST,k", true});
        auto limit = sort;
        limit.native_blocks[0].has_slice = true;
        limit.native_blocks[0].limit = 3;
        limit.native_blocks[0].offset = 1;
        scenarios.push_back({"ordered_limit", limit, "SELECT * FROM " + left +
            " ORDER BY v DESC NULLS FIRST,k LIMIT 3 OFFSET 1", true});
        auto zero = scan;
        zero.native_blocks[0].has_slice = true;
        zero.native_blocks[0].limit = 0;
        scenarios.push_back({"zero_limit", zero, "SELECT * FROM " + left + " LIMIT 0"});
        // Keep the unconnected wide-integer intermediate visible as a gap;
        // do not silently normalize it into a narrower public decimal.
        bool hugeint_rejected = false;
        try {
            compile_native_query(aggregate_query(tables.at("l"),true,true), tables, 3);
        } catch (const std::invalid_argument &error) {
            if (std::string(error.what()) != "unsupported native intermediate type: HUGEINT") throw;
            hugeint_rejected = true;
        }
        check(hugeint_rejected, "SUM(BIGINT) intermediate capability changed; review this explicit gap");
        std::cout << "GAP SUM(BIGINT): unsupported native intermediate type: HUGEINT" << std::endl;
        {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
            first.start(); second.start();
            for (const auto &scenario : scenarios) {
                std::cout << "RUN " << scenario.name << std::endl;
                const auto plan = compile_native_query(scenario.query, tables, 3);
                check(!plan.stages.empty(), scenario.name + ": no stages");
                for (const auto &stage : plan.stages)
                    check(stage.native_fragment.has_value() && !stage.local_plan,
                        scenario.name + ": computation bypassed native physical lowering");
                test::RegisteredCoordinator coordinator(root/scenario.name, {first.endpoint(),second.endpoint()});
                const auto result = coordinator.execute(plan);
                auto actual = rows(db, "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")");
                auto expected = rows(db, scenario.expected);
                if (!scenario.ordered) { std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end()); }
                check(actual == expected, scenario.name + ": result differs from DuckDB oracle");
                std::cout << "PASS " << scenario.name << std::endl;
            }
        }
        fs::remove_all(root);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nretained " << root << '\n';
        return 1;
    }
}
