#include "gtest_runner.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/bound_result_modifier.hpp>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
namespace d = duckdb;
using namespace lemo;
void check(bool v, const char *m) { if (!v) throw std::runtime_error(m); }
auto reference(const d::LogicalType &type, d::idx_t slot = 0) { return d::make_uniq<d::BoundReferenceExpression>(type, slot); }
d::unique_ptr<d::BoundAggregateExpression> bind(d::Connection &con, const std::string &name, const d::LogicalType &type, bool distinct = false) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(reference(type));
    return bind_native_aggregate(con, "main", name, std::move(arguments), nullptr, distinct);
}
auto query(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    result->Complete();
    if (result->HasError()) throw std::runtime_error(result->GetError());
    return result;
}
void facts() {
    d::DuckDB db(nullptr); d::Connection con(db);
    auto sum = bind(con, "sum", d::LogicalType::DECIMAL(12, 2));
    auto properties = native_aggregate_properties(*sum);
    check(properties.expression.type == d::LogicalType::DECIMAL(38, 2) && properties.argument_types.size() == 1 &&
        properties.argument_types[0] == sum->GetChildren()[0]->GetReturnType(), "actual bound decimal result and argument types");
    check(properties.expression.can_throw && !properties.expression.foldable && properties.has_combine &&
        !properties.distinct && !properties.has_filter && !properties.has_order_by, "aggregate facts are not a no-throw or distributed capability proof");
    auto count = bind(con, "count", d::LogicalType::INTEGER);
    check(!count->CanThrow(), "native default CanThrow inspects only aggregate children");
    check(native_expression_properties(*count).can_throw, "semantic service does not publish missing aggregate callback no-throw proof");
    count->FunctionMutable().SetFallible();
    check(!count->CanThrow() && native_aggregate_properties(*count).declared_errors == d::FunctionErrors::CAN_THROW_RUNTIME_ERROR,
        "read function error declaration even though native expression CanThrow does not inspect it");
    count->FunctionMutable().SetStability(d::FunctionStability::CONSISTENT_WITHIN_QUERY);
    check(count->IsConsistent() && !native_expression_properties(*count).consistent,
        "within-query function stability is not an environment-independent consistency fact");
    auto wrapper = bind_native_cast(con, count->Copy(), d::LogicalType::DOUBLE);
    check(!native_expression_properties(*wrapper).consistent && native_expression_properties(*wrapper).can_throw,
        "aggregate-specific facts propagate through native wrappers");
    count->FunctionMutable().SetStability(d::FunctionStability::VOLATILE);
    check(native_expression_properties(*count).volatile_expression && !native_expression_properties(*count).consistent,
        "volatile aggregate stability is preserved");
    auto first = bind(con, "first", d::LogicalType::INTEGER);
    check(native_aggregate_properties(*first).order_dependency == d::AggregateOrderDependent::ORDER_DEPENDENT,
        "order dependency is reported separately from stability");
    auto distinct = bind(con, "sum", d::LogicalType::INTEGER, true);
    check(native_aggregate_properties(*distinct).distinct, "DISTINCT fact survives direct aggregate binding");
    distinct->GetFilterMutable() = d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
    distinct->GetOrderBysMutable() = d::make_uniq<d::BoundOrderModifier>();
    distinct->GetOrderBysMutable()->orders.emplace_back(d::OrderType::ASCENDING, d::OrderByNullType::NULLS_FIRST,
        reference(distinct->GetChildren()[0]->GetReturnType()));
    check(native_aggregate_properties(*distinct).has_filter && native_aggregate_properties(*distinct).has_order_by,
        "FILTER and ORDER BY remain separate facts, not discarded by function-level inspection");
}
NativeExpressionSnapshot state_definition() {
    d::DuckDB db(nullptr); d::Connection con(db);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(reference(d::LogicalType::VARCHAR));
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("|")));
    auto string_agg = bind_native_aggregate(con, "main", "string_agg", std::move(arguments));
    auto info = native_aggregate_properties(*string_agg);
    check(info.order_dependency == d::AggregateOrderDependent::ORDER_DEPENDENT && info.expression.can_throw,
        "constant-dependent string aggregation retains order and callback safety facts");
    auto state = export_native_aggregate_state(con, std::move(string_agg));
    check(state->GetReturnType().IsAggregateState(), "state identity remains native AGGREGATE_STATE, not generic BLOB");
    return snapshot_native_expression(con, *state);
}
struct Directory {
    std::filesystem::path path;
    Directory() : path(std::filesystem::temp_directory_path() / ("lemo-aggregate-semantics-" + std::to_string(getpid()) + "-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()))) {
        if (!std::filesystem::create_directory(path)) throw std::runtime_error("temporary directory creation failed");
    }
    ~Directory() { std::error_code error; std::filesystem::remove_all(path, error); }
};
void native_state_recovery() {
    Directory directory;
    const auto file = (directory.path / "states.duckdb").string();
    {
        d::DuckDB db(file); d::Connection con(db);
        query(con, "CREATE TABLE input AS SELECT * FROM (VALUES (0, 'a', 1), (0, 'a', 2), (1, 'a', 3), (1, 'a', NULL), "
            "(0, 'b', 5), (1, 'b', 7), (0, 'n', NULL), (1, 'n', NULL)) t(part, k, v)");
        query(con, "CREATE TABLE states AS SELECT part, k, avg(v) EXPORT_STATE av, sum(v) EXPORT_STATE su, count(v) EXPORT_STATE co "
            "FROM input GROUP BY part, k");
        query(con, "CHECKPOINT");
    }
    // Producer instance and all live aggregation states have been destroyed.
    // DuckDB reads its own persisted state types/values and performs all merge
    // and finalization; lemo does not deserialize or compute aggregate state.
    {
        d::DuckDB db(file); d::Connection con(db);
        auto combined = query(con, "SELECT k, finalize(combine_aggr(av)), finalize(combine_aggr(su)), finalize(combine_aggr(co)) "
            "FROM states GROUP BY k ORDER BY k");
        auto direct = query(con, "SELECT k, avg(v), sum(v), count(v) FROM input GROUP BY k ORDER BY k");
        check(combined->RowCount() == 3 && direct->RowCount() == 3, "grouped state recovery preserves groups including all-NULL group");
        for (d::idx_t row = 0; row < direct->RowCount(); ++row) {
            for (d::idx_t col = 0; col < 4; ++col) {
                const auto actual = combined->Collection().GetValue(col, row), expected = direct->Collection().GetValue(col, row);
                check(actual.type() == expected.type() && actual.IsNull() == expected.IsNull() &&
                    (actual.IsNull() || actual == expected), "independent native instance state merge/finalize matches direct SQL");
            }
        }
        check(combined->Collection().GetValue(1, 2).IsNull() && combined->Collection().GetValue(2, 2).IsNull() && combined->Collection().GetValue(3, 2).GetValue<int64_t>() == 0,
            "all-NULL AVG/SUM/COUNT retain native defaults");
        auto empty = query(con, "SELECT finalize(combine_aggr(av)) FROM states WHERE false");
        check(empty->RowCount() == 1 && empty->Collection().GetValue(0, 0).IsNull(), "empty input state finalization uses native aggregate semantics");
        auto double_finalize = con.Query("SELECT finalize(finalize(combine_aggr(av))) FROM states");
        double_finalize->Complete();
        check(double_finalize->HasError(), "native binder rejects finalizing an ordinary value twice");
    }
}
void execution_boundaries() {
    const auto snapshot = state_definition();
    d::DuckDB db(nullptr); d::Connection con(db);
    auto restored = restore_native_expression(con, snapshot);
    check(restored->GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE, "native state definition restored in a fresh independent catalog");
    const auto &aggregate = restored->Cast<d::BoundAggregateExpression>();
    auto restored_facts = native_aggregate_properties(aggregate);
    check(restored->GetReturnType().IsAggregateState() && restored_facts.expression.can_throw && restored_facts.has_combine,
        "restored state definition retains native type and conservative callback safety");
    auto wrong_parameters = con.Query("SELECT finalize(combine((SELECT string_agg(v, '|') EXPORT_STATE FROM (VALUES ('a')) t(v)), "
        "(SELECT string_agg(v, '-') EXPORT_STATE FROM (VALUES ('b')) t(v))))");
    wrong_parameters->Complete();
    check(wrong_parameters->HasError() && wrong_parameters->GetError().find("different parameters") != std::string::npos,
        "state identity includes native bound constants and rejects mismatched separators");
    auto distinct = query(con, "WITH parts AS (SELECT part, sum(DISTINCT v) EXPORT_STATE s FROM (VALUES (0, 2), (1, 2)) t(part, v) GROUP BY part) "
        "SELECT finalize(combine_aggr(s)) FROM parts");
    auto direct_distinct = query(con, "SELECT sum(DISTINCT v) FROM (VALUES (0, 2), (1, 2)) t(part, v)");
    check(distinct->Collection().GetValue(0, 0).ToString() == "4" && direct_distinct->Collection().GetValue(0, 0).ToString() == "2",
        "counterexample: successful DISTINCT state export does not perform global cross-partition deduplication");
}
}

TEST(NativeAggregateSemantics, Facts) {
    facts();
}

TEST(NativeAggregateSemantics, NativeStateRecovery) {
    native_state_recovery();
}

TEST(NativeAggregateSemantics, ExecutionBoundaries) {
    execution_boundaries();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
