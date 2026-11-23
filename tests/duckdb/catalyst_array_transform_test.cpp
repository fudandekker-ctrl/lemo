#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/catalyst/analysis/resolve_lambda_variables.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected lambda compilation rejection"); }
auto variable(const char *name) { return std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{name}); }
auto lambda(Expression::Ptr body, const std::vector<const char *> &names) {
    LambdaFunction::Arguments args;
    for (const auto *name : names) args.push_back(variable(name));
    return std::make_shared<LambdaFunction>(std::move(body), std::move(args));
}
auto coalesce(Expression::Ptr a, Expression::Ptr b) { return std::make_shared<Coalesce>(Expression::Children{std::move(a), std::move(b)}); }
d::Value list(d::vector<d::Value> values) { return d::Value::LIST(d::LogicalType::INTEGER, std::move(values)); }
class Resolution final : public RuleExecutor<LogicalPlan> {
public:
    std::string name() const override { return "ArrayTransformNativeFixture"; }
protected:
    std::vector<Batch> batches() const override { return {{"LambdaFixture", fixed_point(10, true), {std::make_shared<ResolveLambdaVariables>()}}}; }
};
Expression::Ptr resolve(Expression::Ptr expression, const LogicalPlan::Attributes &attrs) {
    auto plan = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(expression), "out")}, std::make_shared<LocalRelation>(attrs));
    auto result = std::dynamic_pointer_cast<const Project>(Resolution().execute(plan));
    auto body = std::dynamic_pointer_cast<const Alias>(result->project_list()[0])->child();
    check(body->resolved(), "fixture must resolve through actual RuleExecutor");
    return body;
}
std::vector<d::Value> execute(d::Connection &connection, const d::Expression &expression, d::DataChunk &input) {
    d::Vector output(expression.GetReturnType());
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, expression); executor.ExecuteExpression(input, output); });
    std::vector<d::Value> values;
    for (d::idx_t i = 0; i < input.size(); ++i) values.push_back(output.GetValue(i));
    return values;
}
void equal(const d::Value &actual, const d::Value &expected, const char *message) { check(d::Value::NotDistinctFrom(actual, expected), message); }
void run() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto list_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto nested_type = d::LogicalType::LIST(list_type);
    auto values = std::make_shared<AttributeReference>("values", list_type);
    auto fallback = std::make_shared<AttributeReference>("x", d::LogicalType::INTEGER);
    auto nested = std::make_shared<AttributeReference>("nested", nested_type);
    LogicalPlan::Attributes attrs{values, fallback, nested};
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq(attrs));
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {list_type, d::LogicalType::INTEGER, nested_type}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, list({d::Value(1), d::Value(d::LogicalType::INTEGER), d::Value(3)}));
    input.data[0].SetValue(1, d::Value(list_type)); input.data[0].SetValue(2, list({}));
    for (d::idx_t i = 0; i < 3; ++i) input.data[1].SetValue(i, d::Value(int(10 + i)));
    const auto nested_input = d::Value::LIST(list_type, {list({d::Value(1), d::Value(d::LogicalType::INTEGER)}), d::Value(list_type), list({})});
    for (d::idx_t i = 0; i < 3; ++i) input.data[2].SetValue(i, nested_input);
    auto compile = [&](Expression::Ptr body) { return compiler.compile(resolve(std::move(body), attrs)); };
    auto captured = compile(std::make_shared<ArrayTransform>(values, lambda(coalesce(variable("x"), fallback), {"x"})));
    equal(execute(connection, *captured, input)[0], list({d::Value(1), d::Value(10), d::Value(3)}), "lexical x shadows same-named input but explicit input capture remains distinct");
    auto indexed = compile(std::make_shared<ArrayTransform>(values, lambda(variable("i"), {"x", "i"})));
    const auto expected_indexes = list({d::Value(0), d::Value(1), d::Value(2)});
    auto indexes = execute(connection, *indexed, input);
    equal(indexes[0], expected_indexes, "source index is zero-based INTEGER");
    check(indexes[1].IsNull(), "NULL input bypasses body"); equal(indexes[2], list({}), "empty input bypasses body");
    auto hidden = compile(std::make_shared<ArrayTransform>(values, fallback));
    equal(execute(connection, *hidden, input)[0], list({d::Value(10), d::Value(10), d::Value(10)}), "hidden lambda captures input column");
    auto inner = std::make_shared<ArrayTransform>(variable("x"), lambda(coalesce(variable("y"), fallback), {"y"}));
    auto deep = compile(std::make_shared<ArrayTransform>(nested, lambda(inner, {"x"})));
    equal(execute(connection, *deep, input)[0], d::Value::LIST(list_type, {list({d::Value(1), d::Value(10)}), d::Value(list_type), list({})}), "nested root capture chains through parent lexical frame");
    auto outer_index = std::make_shared<ArrayTransform>(values, lambda(variable("i"), {"y"}));
    auto nested_index = compile(std::make_shared<ArrayTransform>(values, lambda(outer_index, {"x", "i"})));
    equal(execute(connection, *nested_index, input)[0], d::Value::LIST(list_type, {list({d::Value(0), d::Value(0), d::Value(0)}), list({d::Value(1), d::Value(1), d::Value(1)}), list({d::Value(2), d::Value(2), d::Value(2)})}), "outer index capture keeps INTEGER zero-based representation");
    auto item = std::make_shared<GetArrayItem>(values, variable("i"), false);
    auto selected = compile(std::make_shared<ArrayTransform>(values, lambda(item, {"x", "i"})));
    equal(execute(connection, *selected, input)[0], input.data[0].GetValue(0), "array item inside lambda uses current physical capture layout");
    auto repeated = compile(std::make_shared<ArrayTransform>(values, lambda(coalesce(fallback, fallback), {"x"})));
    equal(execute(connection, *repeated, input)[0], list({d::Value(10), d::Value(10), d::Value(10)}), "repeated capture deduplicates by identity");
    auto snapshot = cspark::snapshot_native_expression(connection, *deep);
    d::DuckDB recovered_database(nullptr); d::Connection recovered(recovered_database);
    auto restored = cspark::restore_native_expression(recovered, snapshot);
    equal(execute(recovered, *restored, input)[0], execute(connection, *deep, input)[0], "compiled nested scope restores into independent engine");
    auto detached_snapshot = [&] {
        d::DuckDB producer_database(nullptr); d::Connection producer(producer_database);
        cspark::CatalystExpressionCompiler producer_compiler(producer, AttributeSeq(attrs));
        auto inner = std::make_shared<ArrayTransform>(variable("x"), lambda(coalesce(variable("y"), fallback), {"y"}));
        auto description = resolve(std::make_shared<ArrayTransform>(nested, lambda(inner, {"x"})), attrs);
        auto native = producer_compiler.compile(description);
        return cspark::snapshot_native_expression(producer, *native);
    }();
    auto detached = cspark::restore_native_expression(connection, detached_snapshot);
    equal(execute(connection, *detached, input)[0], execute(connection, *deep, input)[0], "producer engine and binding objects may be destroyed before recovery");
    auto setting = recovered.Query("SET dialect_compatibility_mode='spark'"); check(!setting->HasError(), "fixture sets consuming connection dialect");
    cspark::CatalystExpressionCompiler spark_compiler(recovered, AttributeSeq(attrs));
    auto description = resolve(std::make_shared<ArrayTransform>(values, lambda(variable("i"), {"x", "i"})), attrs);
    auto spark_index = spark_compiler.compile(description);
    equal(execute(recovered, *spark_index, input)[0], expected_indexes, "source index remains zero based under SPARK native dialect");
    rejects([&] { cspark::restore_native_expression(recovered, snapshot); });
    auto dangling = std::make_shared<NamedLambdaVariable>("dangling", d::LogicalType::INTEGER, true);
    rejects([&] { compiler.compile(dangling); });
    auto foreign_id = dangling->expr_id(); foreign_id.process_id[0] ^= 1;
    auto foreign = std::make_shared<NamedLambdaVariable>("dangling", d::LogicalType::INTEGER, true, foreign_id);
    rejects([&] { compiler.compile(std::make_shared<ArrayTransform>(values, std::make_shared<LambdaFunction>(foreign, LambdaFunction::Arguments{dangling}))); });
    auto incorrect = std::make_shared<NamedLambdaVariable>("wrong", d::LogicalType::BIGINT, true);
    rejects([&] { compiler.compile(std::make_shared<ArrayTransform>(values, std::make_shared<LambdaFunction>(incorrect, LambdaFunction::Arguments{incorrect}))); });
    auto fixed = std::make_shared<Literal>(d::Value::ARRAY(d::LogicalType::INTEGER, {d::Value(4), d::Value(d::LogicalType::INTEGER), d::Value(6)}));
    auto fixed_plan = compile(std::make_shared<ArrayTransform>(fixed, lambda(variable("x"), {"x"})));
    equal(execute(connection, *fixed_plan, input)[0], list({d::Value(4), d::Value(d::LogicalType::INTEGER), d::Value(6)}), "fixed ARRAY becomes native LIST without losing NULL elements");
    auto strings = std::make_shared<Literal>(d::Value::LIST(d::LogicalType::VARCHAR, {d::Value("你好"), d::Value(d::LogicalType::VARCHAR), d::Value("")}));
    auto string_plan = compile(std::make_shared<ArrayTransform>(strings, lambda(variable("x"), {"x"})));
    equal(execute(connection, *string_plan, input)[0], strings->value(), "native string type and NULL element survive constant-vector transform");
    d::vector<d::Value> many;
    for (int i = 0; i < 5000; ++i) many.push_back(d::Value(i));
    input.data[0].SetValue(0, list(std::move(many)));
    d::SelectionVector selection(4);
    selection.set_index(0, 2); selection.set_index(1, 0); selection.set_index(2, 0); selection.set_index(3, 1);
    for (auto &column : input.data) column.Slice(selection, 4);
    input.SetChildCardinality(4);
    auto selected_indexes = execute(connection, *indexed, input);
    equal(selected_indexes[0], list({}), "selected empty list");
    check(selected_indexes[3].IsNull(), "selected NULL list");
    const auto &children = d::ListValue::GetChildren(selected_indexes[1]);
    check(children.size() == 5000 && children.front().GetValue<int32_t>() == 0 && children.back().GetValue<int32_t>() == 4999, "index crosses engine vector batches");
    equal(selected_indexes[1], selected_indexes[2], "duplicate selection retains independent list results");
    // Scope state is per compile: rejected siblings cannot leak captures.
    equal(execute(connection, *compiler.compile(description), input)[1], selected_indexes[1], "compiler remains reusable after lexical failure");
}
}
int main() { try { run(); std::cout << "Catalyst ArrayTransform native compilation contracts passed\n"; return 0; } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
