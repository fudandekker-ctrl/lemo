#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <iostream>
#include <limits>
#include "../../../../tests/planning_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Expr = c::Expression::Ptr;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Children = c::Expression::Children;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("expected rejection: ") + text);
}
auto literal(d::Value value) { return planning_node<c::Literal>(std::move(value)); }
auto integer(int value) { return literal(d::Value::INTEGER(value)); }
void contracts(d::Connection &connection) {
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    auto one = integer(1), two = integer(2);
    auto raw = planning_node<c::In>(one, Children{two, one, one});
    check(raw->children().size() == 4 && raw->list().size() == 3 && raw->value() == one,
        "source value/list/children shape retains order and duplicates");
    check(raw->in_set_convertible() && !raw->resolved() && !raw->deterministic() && !raw->foldable() && raw->throwable(),
        "unbound native capability is conservative even for a literal list");
    check(raw->has_own_pattern(c::TreePattern::IN), "permanent IN pattern");
    rejects([&] { compiler.compile(raw); }, "resolved expression");
    auto bound = compiler.bind_in(raw);
    check(bound->resolved() && bound->deterministic() && bound->foldable() && !bound->nullable(), "bound native facts");
    check(!bound->null_intolerant(), "IN does not publish a generic all-inputs-null-intolerant proof");
    check(bound->clone()->fast_equals(*bound) && bound->clone()->hash_code() == bound->hash_code(), "clone retains native binding identity");
    auto reordered = compiler.bind_in(planning_node<c::In>(one, Children{one, two, one}));
    check(bound->semantic_equals(*reordered) && bound->semantic_hash() == reordered->semantic_hash(), "canonical list sorts by hash");
    check(planning_cast<const c::In>(bound->canonicalized())->list().size() == 3,
        "canonicalization does not perform OptimizeIn deduplication");
    rejects([&] { bound->with_new_children({one, two}); }, "Incorrect number of children");
    auto changed_count = planning_node<c::In>(one, Children{two}, false, bound->native_binding());
    check(!changed_count->resolved() && !changed_count->deterministic() && changed_count->throwable(), "list cardinality changes invalidate type probe facts");
    auto changed_type = bound->with_new_children({one, literal(d::Value::BIGINT(2)), one, one});
    check(!changed_type->resolved() && changed_type->check_input_data_types().message == "DATA_DIFF_TYPES", "type mismatch precedes native binding check");
    rejects([&] { compiler.bind_in(planning_cast<const c::In>(changed_type)); }, "identically typed");
    auto stale = *bound->native_binding(); stale.can_throw = !stale.can_throw;
    rejects([&] { compiler.compile(bound->with_native_binding(stale)); }, "binding changed after analysis");
    auto legacy = compiler.bind_in(planning_node<c::In>(one, Children{two, one, one}, true));
    check(!bound->fast_equals(*legacy), "captured SQL configuration participates in node identity");
    auto constant_expression = planning_node<c::Coalesce>(Children{one, two});
    check(constant_expression->foldable() && !planning_node<c::In>(one, Children{constant_expression})->in_set_convertible(),
        "inSetConvertible requires Literal, not just foldable");
    auto empty = compiler.bind_in(planning_node<c::In>(one, Children{}));
    check(empty->in_set_convertible() && empty->foldable() && !compiler.evaluate_constant(empty).GetValue<bool>(), "empty list is vacuously convertible");
    rejects([&] { planning_node<c::In>(Children{}); }, "requires a value");
    rejects([&] { planning_node<c::In>(Expr{}, Children{}); }, "null In value");
    rejects([&] { planning_node<c::In>(one, Children{Expr{}}); }, "null In list child");
    check(bound->sql() == "(1 IN (2, 1, 1))" && bound->arg_string(1).find("2 more fields") != std::string::npos,
        "SQL and truncated list diagnostics");
}
void constants(d::Connection &connection) {
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    auto null = literal(d::Value(d::LogicalType::INTEGER));
    for (bool legacy : {false, true}) {
        auto evaluate = [&](Expr value, Children list) {
            return compiler.evaluate_constant(compiler.bind_in(planning_node<c::In>(value, std::move(list), legacy)));
        };
        check(evaluate(null, {integer(1), integer(2)}).IsNull(), "NULL input with a nonempty list");
        check(evaluate(integer(1), {integer(1), null}).GetValue<bool>(), "match wins over list NULL");
        check(evaluate(integer(2), {integer(1), null}).IsNull(), "miss with list NULL");
        check(!evaluate(integer(3), {integer(1), integer(2)}).GetValue<bool>(), "nonempty list miss");
        auto empty_null = evaluate(null, {});
        check(legacy ? empty_null.IsNull() : !empty_null.GetValue<bool>(), "captured legacy empty-list NULL policy");
        check(!evaluate(integer(1), {}).GetValue<bool>(), "non-NULL empty list is false in both configurations");
    }
    auto evaluate = [&](d::Value value, std::vector<d::Value> list) {
        Children children; for (auto &item : list) children.push_back(literal(std::move(item)));
        return compiler.evaluate_constant(compiler.bind_in(planning_node<c::In>(literal(std::move(value)), std::move(children))));
    };
    check(evaluate(d::Value(), {d::Value()}).IsNull(), "native NULL type membership");
    const auto float_nan = d::Value::FLOAT(std::numeric_limits<float>::quiet_NaN());
    check(evaluate(float_nan, {float_nan}).GetValue<bool>(), "native Float NaN membership");
    check(evaluate(d::Value::FLOAT(-0.0f), {d::Value::FLOAT(0.0f)}).GetValue<bool>(), "native Float signed-zero membership");
    const auto nan = d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
    check(evaluate(nan, {nan, d::Value::DOUBLE(2)}).GetValue<bool>(), "native NaN matches NaN");
    check(evaluate(nan, {d::Value::DOUBLE(2), d::Value(d::LogicalType::DOUBLE)}).IsNull(), "native NaN miss retains SQL NULL, not source interpreted-evaluator quirk");
    check(evaluate(d::Value::DOUBLE(-0.0), {d::Value::DOUBLE(0.0)}).GetValue<bool>(), "native signed-zero membership");
    check(evaluate(d::Value::BLOB_RAW(std::string("a\0b", 3)), {d::Value::BLOB_RAW(std::string("a\0b", 3))}).GetValue<bool>(), "binary membership preserves embedded NUL");
    auto list = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)});
    check(evaluate(list, {list}).GetValue<bool>(), "nested NULL equality follows native collection comparison");
    auto structure = d::Value::STRUCT({{"i", d::Value::INTEGER(1)}, {"s", d::Value("a")}});
    check(evaluate(structure, {structure}).GetValue<bool>(), "native structure membership");
    auto type = d::LogicalType::DECIMAL(38, 0);
    auto big = d::Value("99999999999999999999999999999999999999").DefaultCastAs(type);
    check(evaluate(big, {big}).GetValue<bool>(), "wide decimal membership does not round via double");
}
void batches(d::Connection &connection) {
    const auto type = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto left = planning_node<c::AttributeReference>("same", type);
    auto right = planning_node<c::AttributeReference>("same", type);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({left, right}));
    auto in = compiler.bind_in(planning_node<c::In>(left, Children{right}));
    auto native = compiler.compile(in);
    check(native->GetExpressionType() == d::ExpressionType::COMPARE_IN, "native IN retains its original operator for DuckDB optimization");
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type, type}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value("A")); input.data[1].SetValue(0, d::Value("a"));
    input.data[0].SetValue(1, d::Value("a")); input.data[1].SetValue(1, d::Value("b"));
    input.data[0].SetValue(2, d::Value(type)); input.data[1].SetValue(2, d::Value("a"));
    d::Vector output(d::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output);
    });
    check(output.GetValue(0).GetValue<bool>() && !output.GetValue(1).GetValue<bool>() && output.GetValue(2).IsNull(),
        "native collation and ExprId-bound duplicate display names in a mixed-NULL batch");
    auto changed = in->with_new_children({left, planning_node<c::AttributeReference>("same", d::LogicalType::VARCHAR)});
    check(!changed->resolved(), "collation changes invalidate membership binding");
}
void observable_inputs(d::Connection &connection) {
    auto ddl = connection.Query("CREATE SEQUENCE fixture_in_sequence START 1"); if (ddl->HasError()) ddl->ThrowError();
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    // nextval requires a constant-sensitive native bind, which the current
    // unary callable provider does not expose. Exercise the real native IN
    // adapter with a natively bound sequence expression, not a fake evaluator.
    d::StatementProperties sequence_properties;
    auto next = [&] {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("fixture_in_sequence")));
        d::unique_ptr<d::Expression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection.context);
            d::FunctionBinder function_binder(*binder);
            result = function_binder.BindScalarFunction(d::Identifier("main"), d::Identifier("nextval"), std::move(arguments), false);
            sequence_properties = binder->GetStatementProperties();
        });
        return result;
    };
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    arguments.push_back(next());
    auto in = lemo::bind_native_in(connection, std::move(arguments));
    check(lemo::native_expression_properties(*in).volatile_expression, "native IN preserves volatile RHS");
    d::vector<d::unique_ptr<d::Expression>> empty_arguments;
    empty_arguments.push_back(next());
    auto empty = lemo::bind_native_in(connection, std::move(empty_arguments));
    check(!lemo::evaluate_native_constant(connection, *empty).GetValue<bool>(), "current empty-list lowering skips volatile value at runtime");
    auto unused = connection.Query("SELECT currval('fixture_in_sequence')");
    check(unused->HasError(), "native binding and empty-list lowering did not execute nextval");
    auto evaluate = [&](d::unique_ptr<d::Expression> compiled, bool writes_sequence = false) {
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(), {}); input.SetChildCardinality(1);
        d::Vector output(d::LogicalType::BOOLEAN);
        connection.context->RunFunctionInTransaction([&] {
            // This low-level executor fixture must apply the real Binder's
            // modification properties, as native ClientContext does before
            // query execution (client_context.cpp:413-427). It is not proof
            // that production Task statement properties have been migrated.
            if (writes_sequence) {
                check(!sequence_properties.modified_databases.empty(), "sequence binding declares native write properties");
                for (const auto &entry : sequence_properties.modified_databases) {
                    auto &database = d::Catalog::GetCatalog(*connection.context, entry.first).GetAttached();
                    d::MetaTransaction::Get(*connection.context).ModifyDatabase(database, entry.second.modifications);
                }
            }
            d::ExpressionExecutor executor(*connection.context, *compiled); executor.ExecuteExpression(input, output);
        });
        return output.GetValue(0);
    };
    check(evaluate(std::move(in), true).GetValue<bool>(), "native vector membership result");
    auto count = connection.Query("SELECT currval('fixture_in_sequence')"); count->Complete(); if (count->HasError()) count->ThrowError();
    check(count->Collection().GetValue(0, 0).GetValue<int64_t>() == 1, "DuckDB vector execution evaluates RHS even after a prior match");
    auto error_function = lemo::bind_native_callable(connection, "main", "error", c::AnnotatedType(d::LogicalType::VARCHAR));
    auto error = planning_node<c::ApplyFunctionExpression>(error_function, Children{literal(d::Value("fixture-volatile-rhs"))});
    auto error_cast = compiler.bind_cast(planning_node<c::Cast>(error, d::LogicalType::INTEGER));
    auto volatile_in = compiler.bind_in(planning_node<c::In>(integer(1), Children{integer(1), error_cast}));
    check(!volatile_in->deterministic() && !volatile_in->foldable() && volatile_in->throwable(), "real native volatile/error child remains conservative in permanent In metadata");
    const auto folding = compiler.evaluate_for_folding(volatile_in);
    check(!folding.value() && !folding.error(), "volatile membership is not evaluated for folding");
    auto sql_membership = connection.Query("SELECT 1 IN (1, CAST(error('fixture-volatile-rhs') AS INTEGER))");
    sql_membership->Complete();
    if (sql_membership->HasError()) {
        check(sql_membership->GetError().find("fixture-volatile-rhs") != std::string::npos,
            "independent native SQL failed for an unrelated reason");
        rejects([&] { evaluate(compiler.compile(volatile_in)); }, "fixture-volatile-rhs");
    } else {
        check(evaluate(compiler.compile(volatile_in)) == sql_membership->Collection().GetValue(0, 0),
            "native membership must preserve the SQL evaluation result after an earlier match");
    }
    auto bad_cast = compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("not-an-integer")), d::LogicalType::INTEGER));
    auto bad_in = compiler.bind_in(planning_node<c::In>(integer(1), Children{integer(2), bad_cast}));
    check(bad_in->throwable(), "native potentially failing RHS remains throwable");
    check(compiler.evaluate_for_folding(bad_in).error() != nullptr, "native RHS error is classified by the shared folding boundary");
    check(!compiler.evaluate_constant(compiler.bind_in(planning_node<c::In>(bad_cast, Children{}))).GetValue<bool>(), "current empty list skips throwing value");
    check(compiler.evaluate_for_folding(compiler.bind_in(planning_node<c::In>(bad_cast, Children{}, true))).error() != nullptr,
        "legacy empty list evaluates throwing value to test NULL");
}
}
int main() {
    try { lemo::execution::PlanningHeapHost host;host.invoke([](Access &) { d::DuckDB database(nullptr); d::Connection connection(database); contracts(connection); constants(connection); batches(connection); observable_inputs(connection); });host.close();
        std::cout << "In description and native binding/execution passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
