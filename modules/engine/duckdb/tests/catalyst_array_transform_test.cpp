#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/catalyst/analysis/resolve_lambda_variables.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f,const std::string &reason) { try { f(); } catch (const std::invalid_argument &error) { if(std::string(error.what())==reason)return; throw; } throw std::runtime_error("expected lambda compilation rejection: "+reason); }
auto variable(const char *name) { return planning_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{name}); }
auto lambda(Expression::Ptr body, const std::vector<const char *> &names) {
    LambdaFunction::Arguments args;
    for (const auto *name : names) args.push_back(variable(name));
    return planning_node<LambdaFunction>(std::move(body), std::move(args));
}
auto coalesce(Expression::Ptr a, Expression::Ptr b) { return planning_node<Coalesce>(Expression::Children{std::move(a), std::move(b)}); }
d::Value list(d::vector<d::Value> values) { return d::Value::LIST(d::LogicalType::INTEGER, std::move(values)); }
class Resolution final : public RuleExecutor<LogicalPlan> {
    using Fields=PlanningFields<StoredBatches>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<Resolution>;
    static GCArgs prepare(Access &access) {
        Batch batch{"LambdaFixture",fixed_point(10,true),{planning_node<ResolveLambdaVariables>()}};
        StoredBatches batches;batches.push_back(batch.store(access));
        return {Fields(std::make_tuple(std::move(batches)))};
    }
public:
    Resolution(Access &access,GCArgs &&args) noexcept : RuleExecutor(access),fields_(std::move(args.fields)) {}
    std::string name() const override { return "ArrayTransformNativeFixture"; }
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor::Trace(visitor);fields_.Trace(visitor); }
protected:
    std::vector<Batch> batches() const override {
        auto access=lemo::execution::CurrentAccess::get();
        std::vector<Batch> result;
        for(const auto &batch:fields_.get<0>()) result.push_back(Batch::load(access,batch));
        return result;
    }
private:
    Fields fields_;
};
Expression::Ptr resolve(Expression::Ptr expression, const LogicalPlan::Attributes &attrs) {
    auto plan = planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(expression), "out")}, planning_node<LocalRelation>(attrs));
    auto result = planning_cast<const Project>(planning_node<Resolution>()->execute(plan));
    auto body = planning_cast<const Alias>(result->project_list()[0])->child();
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
    auto values = planning_node<AttributeReference>("values", list_type);
    auto fallback = planning_node<AttributeReference>("x", d::LogicalType::INTEGER);
    auto nested = planning_node<AttributeReference>("nested", nested_type);
    LogicalPlan::Attributes attrs{values, fallback, nested};
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq(attrs));
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {list_type, d::LogicalType::INTEGER, nested_type}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, list({d::Value(1), d::Value(d::LogicalType::INTEGER), d::Value(3)}));
    input.data[0].SetValue(1, d::Value(list_type)); input.data[0].SetValue(2, list({}));
    for (d::idx_t i = 0; i < 3; ++i) input.data[1].SetValue(i, d::Value(int(10 + i)));
    const auto nested_input = d::Value::LIST(list_type, {list({d::Value(1), d::Value(d::LogicalType::INTEGER)}), d::Value(list_type), list({})});
    for (d::idx_t i = 0; i < 3; ++i) input.data[2].SetValue(i, nested_input);
    auto compile = [&](Expression::Ptr body) { return compiler.compile(resolve(std::move(body), attrs)); };
    auto captured = compile(planning_node<ArrayTransform>(values, lambda(coalesce(variable("x"), fallback), {"x"})));
    equal(execute(connection, *captured, input)[0], list({d::Value(1), d::Value(10), d::Value(3)}), "lexical x shadows same-named input but explicit input capture remains distinct");
    auto indexed = compile(planning_node<ArrayTransform>(values, lambda(variable("i"), {"x", "i"})));
    const auto expected_indexes = list({d::Value(0), d::Value(1), d::Value(2)});
    auto indexes = execute(connection, *indexed, input);
    equal(indexes[0], expected_indexes, "source index is zero-based INTEGER");
    check(indexes[1].IsNull(), "NULL input bypasses body"); equal(indexes[2], list({}), "empty input bypasses body");
    auto hidden = compile(planning_node<ArrayTransform>(values, fallback));
    equal(execute(connection, *hidden, input)[0], list({d::Value(10), d::Value(10), d::Value(10)}), "hidden lambda captures input column");
    auto inner = planning_node<ArrayTransform>(variable("x"), lambda(coalesce(variable("y"), fallback), {"y"}));
    auto deep = compile(planning_node<ArrayTransform>(nested, lambda(inner, {"x"})));
    equal(execute(connection, *deep, input)[0], d::Value::LIST(list_type, {list({d::Value(1), d::Value(10)}), d::Value(list_type), list({})}), "nested root capture chains through parent lexical frame");
    auto outer_index = planning_node<ArrayTransform>(values, lambda(variable("i"), {"y"}));
    auto nested_index = compile(planning_node<ArrayTransform>(values, lambda(outer_index, {"x", "i"})));
    equal(execute(connection, *nested_index, input)[0], d::Value::LIST(list_type, {list({d::Value(0), d::Value(0), d::Value(0)}), list({d::Value(1), d::Value(1), d::Value(1)}), list({d::Value(2), d::Value(2), d::Value(2)})}), "outer index capture keeps INTEGER zero-based representation");
    auto item = planning_node<GetArrayItem>(values, variable("i"), false);
    auto selected = compile(planning_node<ArrayTransform>(values, lambda(item, {"x", "i"})));
    equal(execute(connection, *selected, input)[0], input.data[0].GetValue(0), "array item inside lambda uses current physical capture layout");
    auto repeated = compile(planning_node<ArrayTransform>(values, lambda(coalesce(fallback, fallback), {"x"})));
    equal(execute(connection, *repeated, input)[0], list({d::Value(10), d::Value(10), d::Value(10)}), "repeated capture deduplicates by identity");
    auto snapshot = lemo::snapshot_native_expression(connection, *deep);
    d::DuckDB recovered_database(nullptr); d::Connection recovered(recovered_database);
    auto restored = lemo::restore_native_expression(recovered, snapshot);
    equal(execute(recovered, *restored, input)[0], execute(connection, *deep, input)[0], "compiled nested scope restores into independent engine");
    auto detached_snapshot = [&] {
        d::DuckDB producer_database(nullptr); d::Connection producer(producer_database);
        lemo::CatalystExpressionCompiler producer_compiler(producer, AttributeSeq(attrs));
        auto inner = planning_node<ArrayTransform>(variable("x"), lambda(coalesce(variable("y"), fallback), {"y"}));
        auto description = resolve(planning_node<ArrayTransform>(nested, lambda(inner, {"x"})), attrs);
        auto native = producer_compiler.compile(description);
        return lemo::snapshot_native_expression(producer, *native);
    }();
    auto detached = lemo::restore_native_expression(connection, detached_snapshot);
    equal(execute(connection, *detached, input)[0], execute(connection, *deep, input)[0], "producer engine and binding objects may be destroyed before recovery");
    auto setting = recovered.Query("SET dialect_compatibility_mode='spark'"); check(!setting->HasError(), "fixture sets consuming connection dialect");
    lemo::CatalystExpressionCompiler spark_compiler(recovered, AttributeSeq(attrs));
    auto description = resolve(planning_node<ArrayTransform>(values, lambda(variable("i"), {"x", "i"})), attrs);
    auto spark_index = spark_compiler.compile(description);
    equal(execute(recovered, *spark_index, input)[0], expected_indexes, "source index remains zero based under SPARK native dialect");
    // Same logical index and same raw BIGINT slot, two different physical
    // adapters. Real list lambdas must still agree on zero-based positions.
    const auto predicate = planning_node<IsNotNull>(planning_node<GetArrayItem>(values, variable("i"), false));
    const auto filter = resolve(planning_node<ArrayFilter>(values, lambda(predicate, {"x", "i"})), attrs);
    const auto words = planning_node<Literal>(d::Value::LIST(d::LogicalType::VARCHAR,
        {d::Value(d::LogicalType::VARCHAR), d::Value("a"), d::Value("b")}));
    const auto join = planning_node<ArrayJoin>(words, planning_node<Literal>(d::Value("|")));
    const auto verify = [&](d::Connection &session, lemo::CatalystExpressionCompiler &local,
                            lemo::NativeScalarKernel kernel, int32_t expected) {
        auto bound = lemo::bind_native_lambda_index(session);
        check(bound.selection.logical_name == "LAMBDA_INDEX" && bound.selection.native_name == "CAST" &&
            bound.selection.kernel == kernel, "lambda recipe records the selected adapter");
        d::DataChunk raw;
        raw.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT});
        raw.SetChildCardinality(1);
        raw.data[0].SetValue(0, d::Value::BIGINT(1));
        equal(execute(session, *bound.expression, raw)[0], d::Value::INTEGER(expected), "physical index adaptation");
        auto filtered = execute(session, *local.compile(filter), input);
        equal(filtered[0], list({d::Value(1), d::Value(3)}), "indexed filter skips the middle NULL");
        check(filtered[1].IsNull(), "indexed filter preserves NULL list");
        equal(filtered[2], list({}), "indexed filter preserves empty list");
        equal(execute(session, *local.compile(join), input)[0], d::Value("a|b"), "no delimiter before first retained value");
    };
    verify(connection, compiler, lemo::NativeScalarKernel::LambdaIndexSubtractOne, 0);
    verify(recovered, spark_compiler, lemo::NativeScalarKernel::LambdaIndexDirect, 1);
    const auto spark_snapshot = lemo::snapshot_native_expression(recovered, *spark_index);
    rejects([&] { lemo::restore_native_expression(connection, spark_snapshot); }, "native semantic expression dialect mismatch");
    equal(execute(recovered, *lemo::restore_native_expression(recovered, spark_snapshot), input)[0],
        expected_indexes, "restored SPARK lambda uses the original adapter");
    rejects([&] { lemo::restore_native_expression(recovered, snapshot); },"native semantic expression dialect mismatch");
    auto dangling = planning_node<NamedLambdaVariable>("dangling", d::LogicalType::INTEGER, true);
    rejects([&] { compiler.compile(dangling); },"lambda variable outside lexical scope");
    auto foreign_id = dangling->expr_id(); foreign_id.process_id[0] ^= 1;
    auto foreign = planning_node<NamedLambdaVariable>("dangling", d::LogicalType::INTEGER, true, foreign_id);
    rejects([&] { compiler.compile(planning_node<ArrayTransform>(values, planning_node<LambdaFunction>(foreign, LambdaFunction::Arguments{dangling}))); },"lambda variable outside lexical scope");
    auto incorrect = planning_node<NamedLambdaVariable>("wrong", d::LogicalType::BIGINT, true);
    rejects([&] { compiler.compile(planning_node<ArrayTransform>(values, planning_node<LambdaFunction>(incorrect, LambdaFunction::Arguments{incorrect}))); },"lambda parameter type differs from native input layout");
    auto fixed = planning_node<Literal>(d::Value::ARRAY(d::LogicalType::INTEGER, {d::Value(4), d::Value(d::LogicalType::INTEGER), d::Value(6)}));
    auto fixed_plan = compile(planning_node<ArrayTransform>(fixed, lambda(variable("x"), {"x"})));
    equal(execute(connection, *fixed_plan, input)[0], list({d::Value(4), d::Value(d::LogicalType::INTEGER), d::Value(6)}), "fixed ARRAY becomes native LIST without losing NULL elements");
    auto strings = planning_node<Literal>(d::Value::LIST(d::LogicalType::VARCHAR, {d::Value("你好"), d::Value(d::LogicalType::VARCHAR), d::Value("")}));
    auto string_plan = compile(planning_node<ArrayTransform>(strings, lambda(variable("x"), {"x"})));
    equal(execute(connection, *string_plan, input)[0], strings->value(), "native string type and NULL element survive constant-vector transform");
    d::vector<d::Value> many;
    for (int i = 0; i < 5000; ++i) many.push_back(d::Value(i));
    input.data[0].SetValue(0, list(std::move(many)));
    d::SelectionVector selection(4);
    selection.set_index(0, 2); selection.set_index(1, 0); selection.set_index(2, 0); selection.set_index(3, 1);
    for (auto &column : input.data) column.Slice(selection, 4);
    input.SetChildCardinality(4);
    auto selected_indexes = execute(connection, *indexed, input);
    auto spark_indexes = execute(recovered, *spark_index, input);
    for (size_t i = 0; i < selected_indexes.size(); ++i)
        equal(spark_indexes[i], selected_indexes[i], "dialects agree after selection and across vector boundaries");
    equal(selected_indexes[0], list({}), "selected empty list");
    check(selected_indexes[3].IsNull(), "selected NULL list");
    const auto &children = d::ListValue::GetChildren(selected_indexes[1]);
    check(children.size() == 5000 && children.front().GetValue<int32_t>() == 0 && children.back().GetValue<int32_t>() == 4999, "index crosses engine vector batches");
    for(size_t i=0;i<children.size();++i)
        check(!children[i].IsNull() && children[i].GetValue<int32_t>()==static_cast<int32_t>(i),
              "index transform changed an interior element across vector batches");
    equal(selected_indexes[1], selected_indexes[2], "duplicate selection retains independent list results");
    // Scope state is per compile: rejected siblings cannot leak captures.
    equal(execute(connection, *compiler.compile(description), input)[1], selected_indexes[1], "compiler remains reusable after lexical failure");
}
}
int main() { try { lemo::execution::PlanningHeapHost host;host.invoke([](Access &) { run(); });host.close(); std::cout << "Catalyst ArrayTransform native compilation contracts passed\n"; return 0; } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
