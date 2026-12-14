#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + text);
}
d::Value sql_value(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    auto rows = result->Fetch();
    check(rows && rows->size() == 1, "scalar fixture returned one row");
    return rows->GetValue(0,0);
}
void descriptor_and_binding() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto text = planning_node<c::Literal>(d::Value("bad"));
    auto raw = planning_node<c::Cast>(text,d::LogicalType::INTEGER);
    check(!raw->resolved() && raw->nullable() && raw->throwable() && !raw->foldable() && !raw->deterministic(),
        "a cast cannot invent native type/property facts before binding");
    check(raw->data_type() == d::LogicalType::INTEGER && raw->child() == text,
        "target descriptor remains available before analysis");
    auto bound = compiler.bind_cast(raw);
    check(bound->resolved() && bound->foldable() && bound->deterministic() && bound->throwable() && bound->null_intolerant(),
        "native cast probe supplies consistent type/properties without evaluating the bad constant");
    check(!bound->fast_equals(*raw), "binding progress participates in structural comparison");
    check(bound->tree_pattern_bits().contains_pattern(c::TreePattern::CAST), "cast pattern");
    check(bound->clone()->fast_equals(*bound) && bound->clone()->hash_code() == bound->hash_code(), "clone/hash retain mode and binding");
    rejects([&] { compiler.evaluate_constant(bound); }, "Could not convert");
    auto attempt = compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INTEGER,c::CastMode::Try));
    check(attempt->resolved() && !attempt->fast_equals(*bound) && compiler.evaluate_constant(attempt).IsNull(),
        "TRY mode is distinct and delegates conversion failure to native NULL");
    check(attempt->sql() == "TRY_CAST('bad' AS INTEGER)", "TRY_CAST SQL is diagnostic text");
    auto rewritten = raw->transform_up([&](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
        if (auto cast = planning_cast<const c::Cast>(node)) return compiler.bind_cast(cast);
        return {};
    });
    check(rewritten->resolved(), "generic expression rewriting does not discard same-shape native binding progress");
    auto different_type = planning_cast<const c::Cast>(bound->with_new_children({planning_node<c::Literal>(d::Value::INTEGER(42))}));
    check(different_type && !different_type->resolved() && !different_type->binding_matches_input(),
        "changed child type invalidates the previous native binding rather than reusing stale facts");
    auto rebound = compiler.bind_cast(different_type);
    check(rebound->resolved() && compiler.evaluate_constant(rebound).GetValue<int>() == 42, "identity cast rebinds through native elision");
    auto renamed = planning_node<c::AttributeReference>("a",d::LogicalType::VARCHAR);
    auto other_name = renamed->with_name("b");
    auto a = compiler.bind_cast(planning_node<c::Cast>(renamed,d::LogicalType::INTEGER));
    auto b = compiler.bind_cast(planning_node<c::Cast>(other_name,d::LogicalType::INTEGER));
    check(a->semantic_equals(*b), "cast canonicalization retains attribute identity independently of display name");
    auto unresolved = planning_node<c::Cast>(planning_node<c::UnresolvedAttribute>(std::vector<std::string>{"unknown"}),d::LogicalType::INTEGER);
    check(!unresolved->resolved(), "unresolved child remains unresolved");
    rejects([&] { compiler.bind_cast(unresolved); }, "resolved child");
    rejects([&] { compiler.compile(raw); }, "resolved expression");
    rejects([&] { compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INVALID)); }, "target is incomplete");
    rejects([&] { planning_node<c::Cast>(text,d::LogicalType::INTEGER,static_cast<c::CastMode>(37)); }, "invalid native cast mode");
    c::Origin origin;
    origin.sql_text = std::make_shared<const std::u16string>(u"cast(s as integer)");
    origin.start_index = 0; origin.stop_index = static_cast<int64_t>(origin.sql_text->size())-1;
    auto original = c::CurrentOrigin::with_origin(origin,[&] { return planning_node<c::Cast>(text,d::LogicalType::INTEGER); });
    auto analyzed = compiler.bind_cast(original);
    check(analyzed->get_context_or_null() == original->get_context_or_null() && analyzed->get_context_or_null()->fragment() == *origin.sql_text,
        "binding retains the exact query-context snapshot");
    auto try_original = c::CurrentOrigin::with_origin(origin,[&] { return planning_node<c::Cast>(text,d::LogicalType::INTEGER,c::CastMode::Try); });
    check(!try_original->get_context_or_null(), "TRY_CAST does not claim strict error context");
    // Facts are checked again at compilation. This models stale semantic facts,
    // not a complete function-catalog/environment identity implementation.
    auto stale = *bound->native_binding(); stale.can_throw = !stale.can_throw;
    rejects([&] { compiler.compile(bound->with_native_binding(stale)); }, "properties changed");
}
void native_values() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    const std::vector<std::pair<std::string,std::string>> cases{
        {"'42'", "INTEGER"}, {"'bad'", "INTEGER"}, {"'32768'", "SMALLINT"}, {"NULL::VARCHAR", "INTEGER"},
        {"'1.25'", "DECIMAL(12,2)"}, {"1.75::DOUBLE", "INTEGER"}, {"'true'", "BOOLEAN"},
        {"DATE '2026-01-02'", "VARCHAR"}, {"'2026-01-02 03:04:05'", "TIMESTAMP"},
        {"['1',NULL,'bad']", "INTEGER[]"}, {"{'n':'7','s':'x'}", "STRUCT(n INTEGER,s VARCHAR)"},
        {"MAP(['1'],['7'])", "MAP(INTEGER,INTEGER)"}, {"[1,2]::INTEGER[2]", "BIGINT[]"},
        {"[1,2]", "BIGINT[2]"}, {"[1,2,3]", "BIGINT[2]"}, {"'bad'", "DATE"},
        {"18446744073709551615::UBIGINT", "BIGINT"}, {"'NaN'::DOUBLE", "INTEGER"},
        {"1::INTEGER", "DATE"}, {"NULL::INTEGER", "DATE"}, {"NULL::INTEGER", "UNION(n INTEGER,s VARCHAR)"},
        {"[[1,2],[3,4,5]]", "INTEGER[2][2]"}
    };
    for (const auto &entry : cases) {
        auto source = sql_value(connection,"SELECT "+entry.first);
        // Parse types only in the SQL oracle. Production Cast owns native types.
        auto target_result = connection.Query("SELECT NULL::"+entry.second);
        check(!target_result->HasError(), "native target type fixture");
        auto target = target_result->Fetch()->GetValue(0,0).type();
        for (auto mode : {c::CastMode::Native,c::CastMode::Try}) {
            auto cast = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(source),target,mode));
            const auto keyword = mode == c::CastMode::Try ? "TRY_CAST" : "CAST";
            auto expected = connection.Query(std::string("SELECT ")+keyword+"("+entry.first+" AS "+entry.second+")");
            if (expected->HasError()) {
                // Exact native error classes/format are owned by the engine;
                // both paths must reject the value, not silently return NULL.
                bool failed = false;
                try { compiler.evaluate_constant(cast); }
                catch (const d::Exception &error) {
                    failed=d::ErrorData(error).Type()==expected->GetErrorType();
                }
                check(failed, "native cast failure agrees with SQL oracle");
            } else {
                auto actual = compiler.evaluate_constant(cast);
                auto rows = expected->Fetch();
                check(actual.type().EqualsIncludingCollation(rows->data[0].GetType()) && d::Value::NotDistinctFrom(actual,rows->GetValue(0,0)),
                    "native cast matches SQL type/value/NULL for scalar and nested values");
            }
        }
    }
    auto union_type = sql_value(connection,"SELECT NULL::UNION(n INTEGER,s VARCHAR)").type();
    auto union_cast = compiler.bind_cast(planning_node<c::Cast>(
        planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER)),union_type));
    check(!union_cast->null_intolerant(), "UNION target retains native special NULL handling rather than Spark blanket null-intolerance");
    // TRY_CAST catches its own conversion failure, never a failure in its child.
    auto inner = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto outer = compiler.bind_cast(planning_node<c::Cast>(inner,d::LogicalType::VARCHAR,c::CastMode::Try));
    check(outer->throwable(), "TRY_CAST retains throwing child property");
    rejects([&] { compiler.evaluate_constant(outer); }, "Could not convert");
}
void batch_short_circuit() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto enabled = planning_node<c::AttributeReference>("enabled",d::LogicalType::BOOLEAN);
    auto text = planning_node<c::AttributeReference>("s",d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({text,enabled}));
    auto cast = compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INTEGER));
    auto fallback = planning_node<c::Literal>(d::Value::INTEGER(-1));
    auto conditional = planning_node<c::If>(enabled,cast,fallback);
    auto native = compiler.compile(conditional);
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(),{text->data_type(),enabled->data_type()});
    rows.SetChildCardinality(4);
    for (d::idx_t i=0;i<4;++i) {
        rows.data[0].SetValue(i,d::Value(i%2 ? "bad" : "42"));
        rows.data[1].SetValue(i,d::Value::BOOLEAN(i%2==0));
    }
    auto execute = [&](const d::Expression &expression,const std::vector<d::Value> &expected) {
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context,expression);
            d::Vector result(expression.GetReturnType());
            executor.ExecuteExpression(rows,result);
            for (size_t i=0;i<expected.size();++i)
                check(d::Value::NotDistinctFrom(result.GetValue(i),expected[i]), "cast follows native branch selection and row order");
        });
    };
    execute(*native,{d::Value::INTEGER(42),d::Value::INTEGER(-1),d::Value::INTEGER(42),d::Value::INTEGER(-1)});
    rows.data[1].SetValue(1,d::Value::BOOLEAN(true));
    rejects([&] { execute(*native,{}); }, "Could not convert");
    auto try_cast = compiler.compile(compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INTEGER,c::CastMode::Try)));
    execute(*try_cast,{d::Value::INTEGER(42),d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(42),d::Value(d::LogicalType::INTEGER)});
    d::SelectionVector selection(3);
    selection.set_index(0,3); selection.set_index(1,0); selection.set_index(2,3);
    rows.data[0].Slice(selection,3); rows.data[1].Slice(selection,3); rows.SetChildCardinality(3);
    execute(*try_cast,{d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(42),d::Value(d::LogicalType::INTEGER)});
}
void target_schema_annotations() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    const auto target = d::LogicalType::STRUCT({{"n", d::LogicalType::BIGINT}});
    auto facts = c::TypeAnnotations::struct_type(target, {{"n", d::LogicalType::BIGINT, true, c::MetadataBuilder().put("target", true).build(), {}}});
    auto source = planning_node<c::Literal>(sql_value(connection, "SELECT {'n':7}"));
    auto cast = compiler.bind_cast(planning_node<c::Cast>(source, target, c::CastMode::Native, std::nullopt, facts));
    check(c::same_type_annotations(cast->type_annotations(), facts) && c::same_type_annotations(cast->clone()->type_annotations(), facts) && c::same_type_annotations(cast->canonicalized()->type_annotations(), facts), "declared target schema survives binding/copy/canonicalization");
    auto field = planning_node<c::GetStructField>(cast, 0);
    check(field->metadata().contains("target") && compiler.evaluate_constant(field).GetValue<int64_t>() == 7, "target field metadata and native struct conversion are separate");
    auto unknown = compiler.bind_cast(planning_node<c::Cast>(source, target));
    check(!unknown->type_annotations() && !unknown->fast_equals(*cast) && !unknown->semantic_equals(*cast), "unknown target annotations differ from explicitly declared schema");
    rejects([&] { planning_node<c::GetStructField>(unknown, 0)->metadata(); }, "unknown");
    auto known_empty = compiler.bind_cast(planning_node<c::Cast>(source, target, c::CastMode::Native, std::nullopt, c::TypeAnnotations::native_empty(target)));
    check(!known_empty->fast_equals(*cast) && planning_node<c::GetStructField>(known_empty, 0)->metadata().empty(), "known-empty target metadata remains explicit");
    auto rewritten = planning_cast<const c::Cast>(cast->with_new_children({planning_node<c::Literal>(sql_value(connection, "SELECT {'n':'8'}"))}));
    check(c::same_type_annotations(rewritten->type_annotations(), facts) && !rewritten->binding_matches_input(), "input rewrite retains destination schema while invalidating source binding");
    check(compiler.evaluate_constant(planning_node<c::GetStructField>(compiler.bind_cast(rewritten), 0)).GetValue<int64_t>() == 8, "native rebind uses declared target schema");
    rejects([&] { planning_node<c::Cast>(source, d::LogicalType::INTEGER, c::CastMode::Native, std::nullopt, facts); }, "annotations differ");
    const auto tuple_target = d::LogicalType::TUPLE(d::vector<d::LogicalType>{d::LogicalType::BIGINT});
    auto tuple_facts = c::TypeAnnotations::struct_type(tuple_target, {{"", d::LogicalType::BIGINT, true, {}, {}}});
    auto tuple_source = planning_node<c::Literal>(sql_value(connection, "SELECT row(7)"));
    auto tuple_cast = compiler.bind_cast(planning_node<c::Cast>(tuple_source, tuple_target, c::CastMode::Native, std::nullopt, tuple_facts));
    auto tuple_field = planning_node<c::GetStructField>(tuple_cast, 0);
    check(tuple_field->extract_field_name().empty() && compiler.evaluate_constant(tuple_field).GetValue<int64_t>() == 7, "native TUPLE conversion retains separately declared logical empty name");
}

}

TEST(CatalystCast, TargetSchemaAnnotations) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        target_schema_annotations();
    });
    host.close();
}

TEST(CatalystCast, DescriptorAndBinding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        descriptor_and_binding();
    });
    host.close();
}

TEST(CatalystCast, NativeValues) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        native_values();
    });
    host.close();
}

TEST(CatalystCast, BatchShortCircuit) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        batch_short_circuit();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
