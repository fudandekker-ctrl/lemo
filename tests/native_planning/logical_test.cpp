#include "cspark/native_planning/logical.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/executor/executor.hpp"
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "../../src/native_planning/query_internal.hpp"
#include <duckdb.hpp>
#include <filesystem>
#include <functional>
#include <iostream>
#include <unistd.h>

namespace {
using namespace cspark;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool ok, const std::string &message) { if (!ok) throw std::runtime_error(message); }
void rejects(const std::function<void()> &action, const std::string &text) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("missing rejection: " + text);
}
std::vector<std::string> rows(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    check(!result->HasError(), result->GetError());
    std::vector<std::string> output;
    while (auto chunk = result->Fetch()) for (d::idx_t row = 0; row < chunk->size(); ++row) {
        std::string line;
        for (d::idx_t column = 0; column < chunk->ColumnCount(); ++column) {
            if (column) line += '|';
            line += chunk->GetValue(column, row).ToString();
        }
        output.push_back(std::move(line));
    }
    std::sort(output.begin(), output.end());
    return output;
}
void run(const fs::path &root) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const Schema schema{{7, "k", {TypeKind::Integer}, true}, {31, "v", {TypeKind::BigInt}, true}};
    const auto a = root / "a.parquet", b = root / "b.parquet";
    for (const auto &file : {a, b}) {
        auto write = connection.Query("COPY (SELECT * FROM (VALUES (1::INTEGER,10::BIGINT),"
            "(2,NULL),(NULL,40),(3,30),(3,30)) t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        check(!write->HasError(), write->GetError());
    }
    TableDefinition table({a, b}, schema);
    TableCatalog tables{{"source", table}};
    auto query = test::scan_query_fixture("source", table);
    auto k = test::query_column(query, 1, "k"), v = test::query_column(query, 1, "v");
    query.native_blocks[0].filter = comparison_expression(">", k, integer_expression(1));
    test::query_outputs(query, {{"next", arithmetic_expression(ExpressionKind::Add, v, integer_expression(1))},
        {"key", k}, {"again", v}});
    auto analyzed = logical::analyze(connection, query);
    check(std::holds_alternative<logical::Project>(analyzed.root->operation) &&
        std::holds_alternative<logical::Filter>(analyzed.root->child->operation) &&
        std::holds_alternative<logical::Scan>(analyzed.root->child->child->operation), "owned LP lost operator structure");
    check(analyzed.root->child->output[0].id == analyzed.root->child->child->output[0].id,
        "Filter did not preserve child attribute identity");
    check(!(analyzed.root->output[1].id == analyzed.root->child->output[0].id),
        "Project alias reused a source identity");
    auto other = logical::analyze(connection, query);
    check(!(other.root->output[0].id == analyzed.root->output[0].id), "query scopes collided");
    analyzed.root->child->output[1].name = "display_name_is_not_binding_identity";
    native_query_detail::bind_sources(connection, query, tables);
    auto lowered = logical::lower(connection, analyzed);
    check(lowered.types.size() == 3 && lowered.types[0] == d::LogicalType::BIGINT &&
        lowered.types[1] == d::LogicalType::INTEGER, "native lowering changed output types/order");
    auto &ref = std::get<logical::Project>(analyzed.root->operation).expressions[0].inputs[1].id;
    ++ref.scope;
    rejects([&] { (void)logical::lower(connection, analyzed); }, "unavailable attribute");

    NativePlanningOptions options;
    options.owned_logical = true;
    // No runtime source packing: the two occurrences must remain two Tasks.
    options.source_small_file_packing = false;
    const auto plan = compile_native_query(query, tables, 2, options);
    check(plan.stages.size() == 1 && plan.stages[0].tasks.size() == 2 &&
        plan.stages[0].exchanges.empty(), "owned row-local LP collapsed its two source tasks");
    {
        WorkerServer first({"127.0.0.1", 0}, "127.0.0.1", root / "worker-a");
        WorkerServer second({"127.0.0.1", 0}, "127.0.0.1", root / "worker-b");
        first.start(); second.start();
        test::RegisteredCoordinator coordinator(root / "job", {first.endpoint(), second.endpoint()});
        const auto output = coordinator.execute(plan);
        const auto actual = rows(connection, "SELECT * FROM read_parquet(" + sql_string(output.string()) + ")");
        const auto expected = rows(connection, "SELECT v+1 AS next,k AS key,v AS again FROM read_parquet([" +
            sql_string(a.string()) + "," + sql_string(b.string()) + "]) WHERE k>1");
        check(actual == expected && actual.size() == 6, "owned LP changed NULL/duplicate/filter/project semantics");
        auto empty = tables;
        empty.at("source").files.clear();
        empty.at("source").empty_source = true;
        const auto empty_plan = compile_native_query(query, empty, 2, options);
        test::RegisteredCoordinator empty_coordinator(root / "empty-job", {first.endpoint(), second.endpoint()});
        const auto empty_output = empty_coordinator.execute(empty_plan);
        check(rows(connection, "SELECT * FROM read_parquet(" + sql_string(empty_output.string()) + ")").empty(),
            "owned LP empty input generated rows");

        auto overflow = query;
        test::query_outputs(overflow, {{"bad", arithmetic_expression(ExpressionKind::Add, v,
            integer_expression(INT64_MAX))}});
        const auto failed_plan = compile_native_query(overflow, tables, 2, options);
        test::RegisteredCoordinator failed_coordinator(root / "overflow-job", {first.endpoint(), second.endpoint()});
        rejects([&] { (void)failed_coordinator.execute(failed_plan); }, "Overflow");
    }
    auto unsupported = query;
    unsupported.native_blocks[0].order.push_back({k, false, false});
    rejects([&] { (void)compile_native_query(unsupported, tables, 2, options); }, "relational shape is not implemented");
    auto missing = query;
    auto invalid = std::make_shared<BoundExpression>(*k);
    invalid->column_id = 999;
    missing.native_blocks[0].projections[1].expression = invalid;
    rejects([&] { (void)compile_native_query(missing, tables, 2, options); }, "column");
}
void run_joins(const fs::path &root) {
    namespace p = physical;
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const Schema left_schema{{7, "k", {TypeKind::Integer}, true}, {31, "v", {TypeKind::BigInt}, true}};
    const Schema right_schema{{7, "k", {TypeKind::BigInt}, true}, {31, "v", {TypeKind::BigInt}, true}};
    const auto a = root / "a.parquet", b = root / "b.parquet", r = root / "r.parquet";
    for (const auto &file : {a, b}) {
        const auto result = connection.Query("COPY (SELECT * FROM (VALUES (1::INTEGER,10::BIGINT),"
            "(2,NULL),(NULL,40),(3,30),(3,30)) t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        check(!result->HasError(), result->GetError());
    }
    const auto result = connection.Query("COPY (SELECT * FROM (VALUES (1::BIGINT,100::BIGINT),"
        "(2,200),(3,300),(3,301),(NULL,900)) t(k,v)) TO " + sql_string(r.string()) + " (FORMAT PARQUET)");
    check(!result->HasError(), result->GetError());
    TableCatalog tables{{"l", TableDefinition({a, b}, left_schema)}, {"r", TableDefinition({r}, right_schema)}};
    const auto left_sql = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) + "])";
    const auto right_sql = "read_parquet(" + sql_string(r.string()) + ")";
    NativePlanningOptions options;
    options.owned_logical = true;
    options.join_strategy = JoinStrategy::Shuffle;
    options.auto_broadcast = false;
    options.adaptive_coalesce = false;
    options.source_small_file_packing = false;
    WorkerServer first({"127.0.0.1", 0}, "127.0.0.1", root / "worker-a");
    WorkerServer second({"127.0.0.1", 0}, "127.0.0.1", root / "worker-b");
    first.start(); second.start();
    unsigned sequence = 0;
    const auto verify = [&](const NativeQuery &query, const TableCatalog &fixed,
                            const NativePlanningOptions &selected, const std::string &oracle, bool guarded_probe = false) {
        PhysicalBuildOptions build_options;
        build_options.owned_logical = true;
        build_options.join_strategy = selected.join_strategy;
        const auto build = build_native_physical_query(query, fixed, build_options);
        size_t joins = 0;
        std::string kinds;
        for (const auto &entry : build.plan.plan().nodes()) {
            const auto kind = entry.second->kind();
            kinds += std::to_string(static_cast<int>(kind)) + ",";
            if (kind == p::PhysicalNodeKind::HashPartitionedJoin || kind == p::PhysicalNodeKind::BroadcastJoin ||
                kind == p::PhysicalNodeKind::PartitionedNestedLoopJoin) {
                ++joins;
                const auto expected = guarded_probe ? p::PhysicalNodeKind::PartitionedNestedLoopJoin :
                    selected.join_strategy == JoinStrategy::Shuffle ? p::PhysicalNodeKind::HashPartitionedJoin :
                    p::PhysicalNodeKind::BroadcastJoin;
                check(kind == expected, "owned LP ignored Join strategy or probe evaluation guard");
            }
        }
        check(joins == query.native_blocks[0].inputs.size() - 1, "owned LP Join tree lost operators: scenario=" +
            std::to_string(sequence) + " kinds=" + kinds);
        const auto plan = compile_native_query(query, fixed, 2, selected);
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &candidate) {
            return candidate.id == plan.result_stage;
        });
        check(stage != plan.stages.end() && stage->tasks.size() == 2, "owned equi Join collapsed to a single result task");
        test::RegisteredCoordinator coordinator(root / ("join-job-" + std::to_string(sequence++)),
            {first.endpoint(), second.endpoint()});
        const auto output = coordinator.execute(plan);
        check(rows(connection, "SELECT * FROM read_parquet(" + sql_string(output.string()) + ")") == rows(connection, oracle),
            "owned LP Join changed DuckDB bag/NULL/residual results");
    };
    auto query = test::join_query_fixture(tables, "l", "r");
    const auto lk = test::query_column(query, 1, "k"), lv = test::query_column(query, 1, "v");
    const auto rk = test::query_column(query, 2, "k"), rv = test::query_column(query, 2, "v");
    test::query_outputs(query, {{"left_key", lk}, {"left_value", lv}, {"right_value", rv}});
    const auto equality = query.native_blocks[0].joins.back().condition;
    query.native_blocks[0].joins.back().condition = boolean_expression(ExpressionKind::And,
        {equality, comparison_expression("<", lv, rv)});
    const auto select = "SELECT l.k,l.v,r.v FROM " + left_sql + " l JOIN " + right_sql + " r ON ";
    verify(query, tables, options, select + "l.k=r.k AND l.v<r.v");
    auto broadcast = options;
    broadcast.join_strategy = JoinStrategy::BroadcastRight;
    verify(query, tables, broadcast, select + "l.k=r.k AND l.v<r.v");
    query.native_blocks[0].joins.back().condition = comparison_expression("=", rk, lk);
    verify(query, tables, options, select + "r.k=l.k");
    query.native_blocks[0].joins.back().condition = test::join_key_fixture(lk, rk, true);
    verify(query, tables, options, select + "l.k IS NOT DISTINCT FROM r.k");
    query.native_blocks[0].joins.back().condition = comparison_expression("=",
        arithmetic_expression(ExpressionKind::Add, lk, integer_expression(1)), rk);
    verify(query, tables, options, select + "l.k+1=r.k", true);

    auto empty = tables;
    empty.at("r").files.clear(); empty.at("r").empty_source = true;
    verify(query, empty, options, select + "FALSE", true);

    // A potentially throwing probe key must remain inside the native Join.
    // Empty build inputs must not turn lazy probe evaluation into an overflow.
    query.native_blocks[0].joins.back().condition = comparison_expression("=",
        arithmetic_expression(ExpressionKind::Add, lv, integer_expression(INT64_MAX)), rv);
    verify(query, empty, options, select + "FALSE", true);
    const auto throwing = compile_native_query(query, tables, 2, options);
    test::RegisteredCoordinator failed(root / "join-overflow-job", {first.endpoint(), second.endpoint()});
    rejects([&] { (void)failed.execute(throwing); }, "Overflow");

    auto chained = test::join_query_fixture(tables, "l", "r");
    auto &block = chained.native_blocks[0];
    chained.relational->relations.push_back({3, "l", "third", TableDefinition({}, left_schema)});
    block.inputs.push_back({3, 0, "third", left_schema});
    block.joins.push_back({3, 0, 0, NativeJoinKind::Inner, {}});
    block.joins.push_back({0, 3, 4, NativeJoinKind::Inner, comparison_expression("=",
        test::query_column(chained, 2, "k"), test::query_column(chained, 3, "k"))});
    block.join_root = 5;
    test::query_outputs(chained, {{"a", test::query_column(chained, 1, "v")},
        {"b", test::query_column(chained, 2, "v")}, {"c", test::query_column(chained, 3, "v")}});
    verify(chained, tables, options, "SELECT l.v,r.v,t.v FROM " + left_sql + " l JOIN " + right_sql +
        " r ON l.k=r.k JOIN " + left_sql + " t ON r.k=t.k");
    query.native_blocks[0].joins.back().condition = comparison_expression("<", lk, rk);
    rejects([&] { (void)compile_native_query(query, tables, 2, options); }, "no supported equi key");
    query.native_blocks[0].joins.back().kind = NativeJoinKind::Left;
    rejects([&] { (void)compile_native_query(query, tables, 2, options); }, "Join kind is not implemented");
}
void run_aggregates(const fs::path &root) {
    namespace p = physical;
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const Schema schema{{7, "k", {TypeKind::Integer}, true}, {31, "v", {TypeKind::BigInt}, true}};
    const DataType sum_type{TypeKind::Decimal, 38, 0};
    const auto a = root / "a.parquet", b = root / "b.parquet";
    for (const auto &file : {a, b}) {
        const auto result = connection.Query("COPY (SELECT * FROM (VALUES (1::INTEGER,10::BIGINT),"
            "(2,NULL),(NULL,40),(3,30),(3,30)) t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        check(!result->HasError(), result->GetError());
    }
    TableCatalog tables{{"source", TableDefinition({a, b}, schema)}};
    const auto source_sql = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) + "])";
    NativePlanningOptions options;
    options.owned_logical = true;
    options.adaptive_coalesce = false;
    options.source_small_file_packing = false;
    WorkerServer first({"127.0.0.1", 0}, "127.0.0.1", root / "worker-a");
    WorkerServer second({"127.0.0.1", 0}, "127.0.0.1", root / "worker-b");
    first.start(); second.start();
    unsigned sequence = 0;
    const auto verify = [&](const NativeQuery &query, const TableCatalog &fixed,
                            const NativePlanningOptions &selected, const std::string &oracle) {
        PhysicalBuildOptions build_options;
        build_options.owned_logical = true;
        build_options.state_aggregates = selected.state_aggregates;
        auto built = build_native_physical_query(query, fixed, build_options);
        size_t partial = 0, final = 0, complete = 0;
        for (const auto &entry : built.plan.plan().nodes()) {
            partial += entry.second->kind() == p::PhysicalNodeKind::PartialAggregate;
            final += entry.second->kind() == p::PhysicalNodeKind::FinalAggregate;
            complete += entry.second->kind() == p::PhysicalNodeKind::CompleteAggregate;
        }
        check(selected.state_aggregates ? partial == 1 && final == 1 && complete == 0 : complete == 1 && partial == 0,
            "owned LP did not preserve selected aggregate phases");
        const auto plan = compile_native_query(query, fixed, 2, selected);
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &candidate) {
            return candidate.id == plan.result_stage;
        });
        const bool grouped = !query.native_blocks[0].groups.empty();
        check(stage != plan.stages.end() && stage->tasks.size() == (grouped ? 2U : 1U),
            "owned LP aggregate changed its group/final distribution");
        test::RegisteredCoordinator coordinator(root / ("aggregate-job-" + std::to_string(sequence++)),
            {first.endpoint(), second.endpoint()});
        const auto output = coordinator.execute(plan);
        check(rows(connection, "SELECT * FROM read_parquet(" + sql_string(output.string()) + ")") == rows(connection, oracle),
            "owned LP aggregate changed DuckDB NULL/empty/group/result semantics");
    };
    auto query = test::scan_query_fixture("source", tables.at("source"));
    auto &block = query.native_blocks[0];
    const auto k = test::query_column(query, 1, "k"), v = test::query_column(query, 1, "v");
    block.aggregation = true;
    block.groups = {k};
    block.aggregates = {{"sum", sum_type, {v}}, {"count", {TypeKind::BigInt}, {v}}, {"count_star", {TypeKind::BigInt}, {}}};
    const auto sum = test::aggregate_reference(sum_type, 1), count = test::aggregate_reference({TypeKind::BigInt}, 2, false),
        all = test::aggregate_reference({TypeKind::BigInt}, 3, false);
    test::query_outputs(query, {{"key", k}, {"total", sum}, {"n", count}, {"rows", all}});
    const auto aggregates = "CAST(sum(v) AS DECIMAL(38,0)),count(v),count(*)";
    verify(query, tables, options, "SELECT k," + std::string(aggregates) + " FROM " + source_sql + " GROUP BY k");
    auto complete = options; complete.state_aggregates = false;
    verify(query, tables, complete, "SELECT k," + std::string(aggregates) + " FROM " + source_sql + " GROUP BY k");
    block.having = comparison_expression(">", all, integer_expression(2));
    verify(query, tables, options, "SELECT k," + std::string(aggregates) + " FROM " + source_sql + " GROUP BY k HAVING count(*)>2");
    block.having.reset();
    block.aggregates[0].filter = comparison_expression(">", v, integer_expression(30));
    verify(query, tables, options, "SELECT k,CAST(sum(v) FILTER (WHERE v>30) AS DECIMAL(38,0)),count(v),count(*) FROM " +
        source_sql + " GROUP BY k");
    block.aggregates[0].filter.reset();
    const auto computed = arithmetic_expression(ExpressionKind::Add, cast_expression(k, {TypeKind::BigInt}), integer_expression(1));
    block.groups = {computed};
    test::query_outputs(query, {{"next_key", computed}, {"total", sum}, {"n", count}, {"rows", all}});
    verify(query, tables, options, "SELECT CAST(k AS BIGINT)+1," + std::string(aggregates) + " FROM " + source_sql + " GROUP BY CAST(k AS BIGINT)+1");
    block.groups = {k};
    test::query_outputs(query, {{"key", k}, {"total", sum}, {"n", count}, {"rows", all}});
    auto empty = tables;
    empty.at("source").files.clear(); empty.at("source").empty_source = true;
    verify(query, empty, options, "SELECT k," + std::string(aggregates) + " FROM " + source_sql + " WHERE FALSE GROUP BY k");
    block.groups.clear();
    test::query_outputs(query, {{"total", sum}, {"n", count}, {"rows", all}});
    verify(query, tables, options, "SELECT " + std::string(aggregates) + " FROM " + source_sql);
    verify(query, empty, options, "SELECT " + std::string(aggregates) + " FROM " + source_sql + " WHERE FALSE");
    block.having = comparison_expression(">", all, integer_expression(0));
    verify(query, empty, options, "SELECT " + std::string(aggregates) + " FROM " + source_sql + " WHERE FALSE HAVING count(*)>0");

    const auto wide_file = root / "wide.parquet";
    const auto written = connection.Query("COPY (SELECT 1::INTEGER k,9223372036854775807::BIGINT v) TO " +
        sql_string(wide_file.string()) + " (FORMAT PARQUET)");
    check(!written->HasError(), written->GetError());
    auto wide = tables;
    wide.at("source").files = {wide_file, wide_file};
    verify(query, wide, options, "SELECT " + std::string(aggregates) + " FROM read_parquet([" +
        sql_string(wide_file.string()) + "," + sql_string(wide_file.string()) + "]) HAVING count(*)>0");

    auto joined = test::join_query_fixture(tables, "source", "source");
    auto &joined_block = joined.native_blocks[0];
    const auto joined_key = test::query_column(joined, 1, "k"), joined_value = test::query_column(joined, 1, "v");
    joined_block.aggregation = true;
    joined_block.groups = {joined_key};
    joined_block.aggregates = {{"sum", sum_type, {joined_value}}, {"count", {TypeKind::BigInt}, {joined_value}},
        {"count_star", {TypeKind::BigInt}, {}}};
    test::query_outputs(joined, {{"key", joined_key}, {"total", sum}, {"n", count}, {"rows", all}});
    verify(joined, tables, options, "SELECT l.k,CAST(sum(l.v) AS DECIMAL(38,0)),count(l.v),count(*) FROM " +
        source_sql + " l JOIN " + source_sql + " r ON l.k=r.k GROUP BY l.k");
}
} // namespace
int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("cspark-owned-logical-" + std::to_string(getpid()));
    try {
        check(fs::create_directory(root), "fresh logical fixture required");
        if (argc == 2 && std::string(argv[1]) == "--joins") run_joins(root);
        else if (argc == 2 && std::string(argv[1]) == "--aggregates") run_aggregates(root);
        else { check(argc == 1, "unknown owned LP scenario"); run(root); }
        fs::remove_all(root);
        std::cout << "owned logical vertical chain passed\n";
        return 0;
    } catch (const std::exception &error) {
        fs::remove_all(root);
        std::cerr << error.what() << '\n';
        return 1;
    }
}
