#include "cspark/duckdb/expression_definition.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace d = duckdb;
using Native = d::unique_ptr<d::Expression>;
bool equal(const d::Value &a, const d::Value &b) { return d::Value::NotDistinctFrom(a, b); }
bool equal(const std::vector<d::Value> &a, const std::vector<d::Value> &b) { if (a.size() != b.size()) return false; for (size_t i = 0; i < a.size(); ++i) if (!equal(a[i], b[i])) return false; return true; }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F function) { try { function(); } catch (const std::exception &) { return; } throw std::runtime_error("expected native lambda rejection"); }
Native ref(const d::LogicalType &type, d::idx_t index) { return d::make_uniq<d::BoundReferenceExpression>(type, index); }
Native coalesce(Native a, Native b) {
    auto expression = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, a->GetReturnType());
    expression->GetChildrenMutable().push_back(std::move(a)); expression->GetChildrenMutable().push_back(std::move(b)); return expression;
}
d::Value list(d::vector<d::Value> values) { return d::Value::LIST(d::LogicalType::INTEGER, std::move(values)); }
void setting(d::Connection &connection, const char *sql) { auto result = connection.Query(sql); check(!result->HasError(), "native fixture setting failed"); }
std::vector<d::Value> execute(d::Connection &connection, const d::Expression &expression, d::DataChunk &input) {
    d::Vector output(expression.GetReturnType());
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, expression); executor.ExecuteExpression(input, output); });
    std::vector<d::Value> result; for (d::idx_t i = 0; i < input.size(); ++i) result.push_back(output.GetValue(i)); return result;
}
void run() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    const auto type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type, d::LogicalType::INTEGER}); input.SetChildCardinality(4);
    const std::vector<d::Value> arrays{list({d::Value(1), d::Value(d::LogicalType::INTEGER), d::Value(3)}), d::Value(type), list({}), list({d::Value(d::LogicalType::INTEGER)})};
    for (size_t i = 0; i < arrays.size(); ++i) { input.data[0].SetValue(i, arrays[i]); input.data[1].SetValue(i, d::Value(int(10 * (i + 1)))); }
    auto identity = cspark::bind_native_list_transform(connection, ref(type, 0), ref(d::LogicalType::INTEGER, 0), 1);
    check(equal(execute(connection, *identity, input), arrays), "native element identity preserves values/NULL list/empty list/NULL element");
    d::vector<Native> captures; captures.push_back(ref(d::LogicalType::INTEGER, 1));
    auto captured = cspark::bind_native_list_transform(connection, ref(type, 0), coalesce(ref(d::LogicalType::INTEGER, 0), ref(d::LogicalType::INTEGER, 1)), 1, std::move(captures));
    auto result = execute(connection, *captured, input);
    check(equal(result[0], list({d::Value(1), d::Value(10), d::Value(3)})) && result[1].IsNull() && equal(result[2], list({})) && equal(result[3], list({d::Value(40)})), "native captures vary by outer row and respect NULL short circuit");
    auto index = cspark::bind_native_list_transform(connection, ref(type, 0), cspark::bind_native_zero_based_lambda_index(connection), 2);
    auto indexes = execute(connection, *index, input);
    check(equal(indexes[0], list({d::Value(0), d::Value(1), d::Value(2)})) && indexes[1].IsNull() && equal(indexes[2], list({})), "native index adaptation is INTEGER and zero based");
    auto snapshot = cspark::snapshot_native_expression(connection, *index);
    check(snapshot.version == 2, "new internal expression definition version includes environment fact");
    d::DuckDB other_database(nullptr); d::Connection other(other_database);
    auto restored = cspark::restore_native_expression(other, snapshot);
    check(equal(execute(other, *restored, input), indexes), "same-environment cross-instance native lambda restoration");
    setting(other, "SET dialect_compatibility_mode='spark'");
    auto spark_index = cspark::bind_native_list_transform(other, ref(type, 0), cspark::bind_native_zero_based_lambda_index(other), 2);
    check(equal(execute(other, *spark_index, input), indexes), "SPARK mode does not subtract twice");
    auto spark_snapshot = cspark::snapshot_native_expression(other, *spark_index);
    rejects([&] { cspark::restore_native_expression(connection, spark_snapshot); });
    rejects([&] { cspark::restore_native_expression(other, snapshot); });
    auto stale = snapshot; stale.dialect_compatibility_mode = -1;
    rejects([&] { cspark::restore_native_expression(connection, stale); });
    stale = snapshot; stale.version = 1;
    rejects([&] { cspark::restore_native_expression(connection, stale); });
    const auto nested_type = d::LogicalType::LIST(type);
    d::DataChunk nested; nested.Initialize(d::Allocator::DefaultAllocator(), {nested_type, d::LogicalType::INTEGER}); nested.SetChildCardinality(1);
    nested.data[0].SetValue(0, d::Value::LIST(type, {list({d::Value(1), d::Value(d::LogicalType::INTEGER)}), d::Value(type), list({})}));
    nested.data[1].SetValue(0, d::Value(7));
    d::vector<Native> inner_captures; inner_captures.push_back(ref(d::LogicalType::INTEGER, 1));
    auto inner = cspark::bind_native_list_transform(connection, ref(type, 0), coalesce(ref(d::LogicalType::INTEGER, 0), ref(d::LogicalType::INTEGER, 1)), 1, std::move(inner_captures));
    d::vector<Native> outer_captures; outer_captures.push_back(ref(d::LogicalType::INTEGER, 1));
    auto outer = cspark::bind_native_list_transform(connection, ref(nested_type, 0), std::move(inner), 1, std::move(outer_captures));
    auto expected = d::Value::LIST(type, {list({d::Value(1), d::Value(7)}), d::Value(type), list({})});
    check(equal(execute(connection, *outer, nested)[0], expected), "nested native scopes keep inner locals separate and carry outer captures");
    auto nested_snapshot = cspark::snapshot_native_expression(connection, *outer);
    auto recovered_nested = cspark::restore_native_expression(connection, nested_snapshot);
    check(equal(execute(connection, *recovered_nested, nested)[0], expected), "nested capture plan survives native definition restore");
    rejects([&] { cspark::bind_native_list_transform(connection, ref(type, 0), ref(d::LogicalType::INTEGER, 0), 0); });
    rejects([&] { cspark::bind_native_list_transform(connection, ref(type, 0), ref(d::LogicalType::INTEGER, 3), 1); });
    rejects([&] { cspark::bind_native_list_transform(connection, ref(type, 0), ref(d::LogicalType::BIGINT, 0), 1); });
}
}
int main() { try { run(); std::cout << "Native lambda binding and recovery contracts passed\n"; return 0; } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
