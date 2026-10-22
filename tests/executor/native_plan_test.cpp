#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include "duckdb/main/relation.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_statement.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include <filesystem>
#include <future>
#include <iostream>
#include <unistd.h>

namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
cspark::DuckDBPlan scan(const std::string &path, int64_t threshold, bool aggregate = false) {
    return {[=](duckdb::Connection &connection) {
        using namespace duckdb;
        // TableFunction binds scan metadata with the connection's transaction
        // helper. Do not call it while holding another ClientContext lock.
        auto relation = path.empty() ? connection.TableFunction("range", {Value::BIGINT(1000000000000LL)}) :
            connection.TableFunction("read_parquet", {Value(path)});
        unique_ptr<LogicalOperator> root;
        connection.context->RunFunctionInTransaction([&] {
            auto binder = Binder::CreateBinder(*connection.context);
            auto node = relation->GetQueryNode();
            auto bound = binder->Bind(*node);
            root = std::move(bound.plan);
        });
        root->ResolveOperatorTypes();
        if (root->types.size() != 1 || root->types[0] != LogicalType::BIGINT)
            throw std::invalid_argument("expected BIGINT input schema");
        const auto bindings = root->GetColumnBindings();
        auto column = [&] { return make_uniq<BoundColumnRefExpression>(root->types[0], bindings[0]); };
        auto filter = make_uniq<LogicalFilter>(make_uniq<BoundComparisonExpression>(ExpressionType::COMPARE_GREATERTHAN,
            column(), make_uniq<BoundConstantExpression>(Value::BIGINT(threshold))));
        filter->children.push_back(std::move(root));
        vector<unique_ptr<Expression>> expressions;
        expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, bindings[0]));
        root = make_uniq<LogicalProjection>(100, std::move(expressions));
        root->children.push_back(std::move(filter));
        root->ResolveOperatorTypes();
        if (aggregate) {
            vector<unique_ptr<Expression>> aggregates;
            connection.context->RunFunctionInTransaction([&] {
                auto &entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(*connection.context, "system", "main", "sum");
                auto function = entry.functions.GetFunctionByArguments(*connection.context, {LogicalType::BIGINT});
                vector<unique_ptr<Expression>> args;
                args.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, ColumnBinding(100, 0)));
                aggregates.push_back(FunctionBinder(*connection.context).BindAggregateFunction(function, std::move(args)));
            });
            auto next = make_uniq<LogicalAggregate>(101, 102, std::move(aggregates));
            next->children.push_back(std::move(root)); root = std::move(next);
        }
        return root;
    }};
}
}
int main() {
    namespace fs = std::filesystem;
    const auto directory = fs::temp_directory_path() / ("cspark-native-plan-" + std::to_string(getpid()));
    try {
        fs::create_directories(directory);
        cspark::DuckDBExecutor executor((directory / "spill").string());
        const auto input = (directory / "input.parquet").string();
        // Auxiliary SQL creates input only; tested compute uses native operators.
        executor.query("COPY (SELECT CASE WHEN i % 100 = 0 THEN NULL ELSE i END::BIGINT AS k FROM range(10000) t(i)) TO " +
            cspark::sql_string(input) + " (FORMAT PARQUET)");
        int64_t sum = 0;
        auto stats = executor.query(scan(input, 10), [&](duckdb_data_chunk chunk) {
            auto values = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
            for (idx_t i = 0; i < duckdb_data_chunk_get_size(chunk); ++i) sum += values[i];
            return true;
        });
        require(stats.rows == 9890 && stats.batches > 1 && sum == 49499945, "native scan/filter/project NULL or batches");
        require(executor.query(scan(input, 10000)).rows == 0, "native empty filter");
        std::string aggregate;
        stats = executor.query(scan(input, 10, true), [&](duckdb_data_chunk chunk) {
            auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
            aggregate = native.GetValue(0, 0).ToString(); return true;
        });
        require(stats.rows == 1 && aggregate == "49499945", "native aggregate function binding");
        bool null_sum = false;
        executor.query(scan(input, 10000, true), [&](duckdb_data_chunk chunk) {
            null_sum = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).IsNull(); return true;
        });
        require(null_sum, "empty native aggregate must return NULL");
        bool cancelled = false;
        try { executor.query(scan(input, 0), [](duckdb_data_chunk) { return false; }); }
        catch (const cspark::Cancelled &) { cancelled = true; }
        require(cancelled && executor.query(scan(input, 10000)).rows == 0, "native callback cancellation cleanup");
        bool failed = false;
        try { executor.query(cspark::DuckDBPlan{[](duckdb::Connection &) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
            throw std::invalid_argument("invalid typed input");
        }}); } catch (const cspark::DuckDBQueryError &e) { failed = e.phase() == cspark::DuckDBQueryPhase::Prepare; }
        require(failed && executor.query("SELECT 42").rows == 1, "native bind failure cleanup");
        // Aggregate produces no batch before completion; this exercises compute
        // interruption on the same task connection, followed by a healthy query.
        auto running = std::async(std::launch::async, [&] {
            try { executor.query(scan("", 0, true)); return false; }
            catch (const cspark::Cancelled &) { return true; }
        });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (running.wait_for(std::chrono::milliseconds(2)) != std::future_status::ready) {
            executor.request_cancel();
            if (std::chrono::steady_clock::now() > deadline) std::_Exit(2);
        }
        require(running.get() && executor.query(scan(input, 10000)).rows == 0, "native compute cancel cleanup");
        const auto wrong = (directory / "wrong.parquet").string();
        executor.query("COPY (SELECT 'text' AS k) TO " + cspark::sql_string(wrong) + " (FORMAT PARQUET)");
        failed = false;
        try { executor.query(scan(wrong, 0)); }
        catch (const cspark::DuckDBQueryError &e) {
            failed = e.phase() == cspark::DuckDBQueryPhase::Prepare &&
                std::string(e.what()).find("expected BIGINT") != std::string::npos;
        }
        require(failed && executor.query(scan(input, 10000)).rows == 0, "native wrong input type cleanup");
        executor.request_stop(); cancelled = false;
        try { executor.query(scan(input, 0)); } catch (const cspark::Cancelled &) { cancelled = true; }
        require(cancelled, "native permanent stop");
        std::cout << "PASS native scan/filter/project/aggregate, NULL, empty, batches, cancel, cleanup\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; fs::remove_all(directory); return 1; }
    fs::remove_all(directory);
}
