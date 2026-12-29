#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <core_functions/scalar/generic_functions.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include "lemo/duckdb/expression_definition.hpp"
#include "../../../../tests/planning_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::CatalystExpressionCompiler;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
// SDK seam evidence for the pending permanent Least LP node. Bind the fixed
// builtin factory directly, without granting semantics based on catalog name.
void core_builtin_least_export() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const d::Value null_integer(d::LogicalType::INTEGER);
    for (const auto &values : std::vector<std::vector<d::Value>>{
            {d::Value::INTEGER(7), d::Value::INTEGER(3)},
            {null_integer, d::Value::INTEGER(3)},
            {null_integer, null_integer},
            {d::Value::INTEGER(7), null_integer, d::Value::INTEGER(3)}}) {
        d::unique_ptr<d::Expression> native;
        connection.context->RunFunctionInTransaction([&] {
            auto functions = d::LeastFun::GetFunctions();
            d::vector<d::LogicalType> types(values.size(), d::LogicalType::INTEGER);
            auto function = functions.GetFunctionByArguments(*connection.context, types);
            d::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &value : values)
                arguments.push_back(d::make_uniq<d::BoundConstantExpression>(value));
            d::vector<d::unique_ptr<d::Expression>> prototype_arguments;
            for (const auto &argument : arguments) prototype_arguments.push_back(argument->Copy());
            d::FunctionBinder binder(*connection.context);
            auto prototype = binder.BindScalarFunction(function, std::move(prototype_arguments));
            native = binder.BindScalarFunction(d::Identifier("main"), d::Identifier(d::LeastFun::Name), std::move(arguments));
            const auto *expected = dynamic_cast<const d::BoundFunctionExpression *>(prototype.get());
            const auto *actual = dynamic_cast<const d::BoundFunctionExpression *>(native.get());
            check(expected && actual && actual->Function().GetCallbacks() == expected->Function().GetCallbacks() &&
                actual->Function().GetProperties() == expected->Function().GetProperties(),
                "catalog Least matches independently bound fixed builtin callbacks/properties");
        });
        const bool all_null = values[0].IsNull() && values[1].IsNull();
        auto expected = all_null ? null_integer : d::Value::INTEGER(3);
        check(d::Value::NotDistinctFrom(lemo::evaluate_native_constant(connection, *native), expected),
            "fixed Least builtin executes native INTEGER/null/variadic cases");
        auto snapshot = lemo::snapshot_native_expression(connection, *native);
        native = lemo::restore_native_expression(connection, snapshot);
        check(d::Value::NotDistinctFrom(lemo::evaluate_native_constant(connection, *native), expected),
            "fixed Least builtin survives native definition restoration");
    }
}
void native_dynamic_pruning_marker() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    for (const auto &value : {d::Value::BOOLEAN(true),d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN)}) {
        auto literal = planning_node<c::Literal>(value);
        auto marker = planning_node<c::DynamicPruningExpression>(literal);
        auto native_child = compiler.compile(literal), native_marker = compiler.compile(marker);
        check(native_child->Equals(*native_marker),"DPP marker compiles to the unchanged child definition");
        check(d::Value::NotDistinctFrom(compiler.evaluate_constant(marker),value),
            "source child delegation preserves true, false and NULL in DuckDB");
    }
    auto attribute = planning_node<c::AttributeReference>("pruning",d::LogicalType::BOOLEAN);
    auto marker = planning_node<c::DynamicPruningExpression>(attribute);
    CatalystExpressionCompiler bound(connection,c::AttributeSeq({attribute}));
    check(bound.compile(marker)->Equals(*bound.compile(attribute)),"DPP child binding uses original input ordinal and compilation scope");
}
void bound_reference_type_contract() {
    d::DuckDB db(nullptr);
    d::Connection connection(db);
    const auto type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto input = planning_node<c::AttributeReference>("items", type, true);
    const auto strict = c::TypeAnnotations::collection(type, false);
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({input}));
    const auto qualified = input->with_qualifier({"consumer"});
    check(compiler.compile(qualified)->GetReturnType().EqualsIncludingCollation(type),
        "a qualifier does not change the bound slot");
    rejects([&] { compiler.compile(input->with_type_annotations(strict)); }, "type differs");
    rejects([&] { compiler.compile(planning_node<c::BoundReference>(0, type, true, strict)); }, "type differs");
    rejects([&] { compiler.compile(planning_node<c::BoundReference>(0, type, false)); }, "type differs");
    // BindReferences obtains the nullable flag from the real input slot.
    check(compiler.compile(input->with_nullability(false))->GetReturnType().EqualsIncludingCollation(type),
        "unbound references retain Spark input-slot nullability");
}
void native_compilation() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto a = planning_node<c::AttributeReference>("same", d::LogicalType::BOOLEAN);
    auto b = planning_node<c::AttributeReference>("same", d::LogicalType::VARCHAR);
    c::AttributeSeq input({a, b});
    CatalystExpressionCompiler compiler(connection, input);
    auto expression = planning_node<c::Alias>(planning_node<c::IsNotNull>(b), "output");
    auto native = compiler.compile(expression);
    check(native->GetReturnType() == d::LogicalType::BOOLEAN && native->GetAlias().GetIdentifierName() == "output", "native output type/name retained");
    check(!lemo::native_expression_properties(*native).foldable, "native input dependency retained");
    rejects([&] { compiler.evaluate_constant(expression); }, "deterministic constant");
    d::DataChunk chunk;
    chunk.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN, d::LogicalType::VARCHAR});
    chunk.SetChildCardinality(3);
    chunk.data[0].SetValue(0, d::Value::BOOLEAN(false));
    chunk.data[0].SetValue(1, d::Value(d::LogicalType::BOOLEAN));
    chunk.data[0].SetValue(2, d::Value::BOOLEAN(true));
    chunk.data[1].SetValue(0, d::Value(d::LogicalType::VARCHAR));
    chunk.data[1].SetValue(1, d::Value("present"));
    chunk.data[1].SetValue(2, d::Value(d::LogicalType::VARCHAR));
    d::Vector output(d::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native);
        executor.ExecuteExpression(chunk, output);
    });
    check(!output.GetValue(0).GetValue<bool>() && output.GetValue(1).GetValue<bool>() && !output.GetValue(2).GetValue<bool>(),
        "native vector execution uses ExprId-bound second slot, not duplicate display name");
    auto renamed = compiler.compile(planning_node<c::Alias>(planning_node<c::Alias>(b, "inner"), "outer"));
    check(renamed->GetAlias().GetIdentifierName() == "outer" && renamed->GetReturnType() == d::LogicalType::VARCHAR,
        "nested aliases retain the outer name and original input type");
    d::Vector renamed_values(d::LogicalType::VARCHAR);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *renamed);
        executor.ExecuteExpression(chunk, renamed_values);
    });
    check(renamed_values.GetValue(0).IsNull() && renamed_values.GetValue(1).GetValue<std::string>() == "present" &&
        renamed_values.GetValue(2).IsNull(), "nested aliases preserve the bound slot and NULLs");
    CatalystExpressionCompiler constants(connection, c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto null = planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER));
    check(constants.evaluate_constant(planning_node<c::IsNull>(null)).GetValue<bool>(), "native NULL check constant evaluation");
    check(!constants.evaluate_constant(planning_node<c::IsNotNull>(null)).GetValue<bool>(), "native NOT NULL check constant evaluation");
    auto literal = planning_node<c::Literal>(d::Value::INTEGER(42));
    check(constants.evaluate_constant(literal).GetValue<int>() == 42, "native constant value preserved without SQL generation");
    auto fallback = planning_node<c::Literal>(d::Value("fallback"));
    auto choose = compiler.compile(planning_node<c::Coalesce>(c::Expression::Children{b, fallback}));
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *choose);
        d::Vector selected(d::LogicalType::VARCHAR);
        executor.ExecuteExpression(chunk, selected);
        check(selected.GetValue(0).GetValue<std::string>() == "fallback" && selected.GetValue(1).GetValue<std::string>() == "present" &&
            selected.GetValue(2).GetValue<std::string>() == "fallback", "native Coalesce handles mixed NULL rows and variable-width values");
    });
    auto typed_null = planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER));
    auto coalesce = constants.compile(planning_node<c::Coalesce>(c::Expression::Children{literal, typed_null}));
    // Inject a native-only CAST fixture to probe engine short-circuit behavior;
    // formal Catalyst Cast binding is covered separately by catalyst_cast.
    auto &coalesce_children = coalesce->Cast<d::BoundOperatorExpression>().GetChildrenMutable();
    coalesce_children[1] = lemo::bind_native_cast(connection, d::make_uniq<d::BoundConstantExpression>(d::Value("bad")), d::LogicalType::INTEGER);
    check(lemo::evaluate_native_constant(connection, *coalesce).GetValue<int>() == 42, "unselected failing native branch is not evaluated");
    coalesce_children[0] = d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::INTEGER));
    rejects([&] { lemo::evaluate_native_constant(connection, *coalesce); }, "Could not convert");
    auto integer_input = planning_node<c::AttributeReference>("i", d::LogicalType::INTEGER);
    auto text_input = planning_node<c::AttributeReference>("s", d::LogicalType::VARCHAR);
    CatalystExpressionCompiler row_compiler(connection, c::AttributeSeq({integer_input, text_input}));
    auto row_choose = row_compiler.compile(planning_node<c::Coalesce>(c::Expression::Children{integer_input, typed_null}));
    row_choose->Cast<d::BoundOperatorExpression>().GetChildrenMutable()[1] =
        lemo::bind_native_cast(connection, row_compiler.compile(text_input), d::LogicalType::INTEGER);
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER, d::LogicalType::VARCHAR});
    rows.SetChildCardinality(4);
    rows.data[0].SetValue(0, d::Value::INTEGER(42));
    rows.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER));
    rows.data[0].SetValue(2, d::Value::INTEGER(7));
    rows.data[0].SetValue(3, d::Value(d::LogicalType::INTEGER));
    rows.data[1].SetValue(0, d::Value("bad"));
    rows.data[1].SetValue(1, d::Value("9"));
    rows.data[1].SetValue(2, d::Value("bad"));
    rows.data[1].SetValue(3, d::Value("11"));
    auto execute_rows = [&] {
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *row_choose);
            d::Vector selected(d::LogicalType::INTEGER);
            executor.ExecuteExpression(rows, selected);
            check(selected.GetValue(0).GetValue<int>() == 42 && selected.GetValue(1).GetValue<int>() == 9 &&
                selected.GetValue(2).GetValue<int>() == 7 && selected.GetValue(3).GetValue<int>() == 11,
                "native branch selection skips invalid casts per row and restores original row order");
        });
    };
    execute_rows();
    rows.data[0].SetValue(2, d::Value(d::LogicalType::INTEGER));
    rejects(execute_rows, "Could not convert");
    rejects([&] { constants.compile(a); }, "Couldn't find");
    rejects([&] { compiler.compile(planning_node<c::BoundReference>(2, d::LogicalType::BOOLEAN, true)); }, "outside input layout");
    rejects([&] { compiler.compile(planning_node<c::BoundReference>(-1, d::LogicalType::BOOLEAN, true)); }, "outside input layout");
    rejects([&] { compiler.compile(planning_node<c::BoundReference>(0, d::LogicalType::INTEGER, true)); }, "type differs");
    rejects([&] { compiler.compile(planning_node<c::OuterReference>(a)); }, "Unsupported Catalyst expression");
    rejects([&] { compiler.compile(planning_node<c::UnresolvedAlias>(literal)); }, "resolved expression");
    rejects([&] { compiler.compile(planning_node<c::MultiAlias>(literal, std::vector<std::string>{"x"})); }, "resolved expression");
}
void native_conditionals() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    CatalystExpressionCompiler constants(connection, c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto values = connection.Query("SELECT true, 7::SMALLINT, 42::INTEGER, 99::BIGINT, 1.5::DOUBLE, 1.25::DECIMAL(12,2), 'text', DATE '2026-01-02', TIMESTAMP '2026-01-02 03:04:05', [1,NULL,3]::INTEGER[], {'a': 1, 'b': NULL::VARCHAR}, MAP([1], ['x'])");
    check(!values->HasError(), "native typed-value fixture");
    auto batch = values->Fetch();
    check(batch && batch->size() == 1, "native typed-value batch");
    const std::vector<c::Expression::Ptr> conditions{c::Literal::true_literal(), c::Literal::false_literal(),
        planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN))};
    for (d::idx_t column = 0; column < batch->ColumnCount(); ++column) {
        auto value = batch->GetValue(column, 0);
        auto literal = planning_node<c::Literal>(value);
        auto null = planning_node<c::Literal>(d::Value(value.type()));
        for (size_t i = 0; i < conditions.size(); ++i) {
            auto expected = i == 0 ? value : d::Value(value.type());
            auto actual = constants.evaluate_constant(planning_node<c::If>(conditions[i], literal, null));
            check(actual.type().EqualsIncludingCollation(expected.type()) && d::Value::NotDistinctFrom(actual, expected), "If native scalar/nested result type and NULL condition");
            actual = constants.evaluate_constant(planning_node<c::CaseWhen>(c::CaseWhen::Branches{{conditions[i], literal}}));
            check(actual.type().EqualsIncludingCollation(expected.type()) && d::Value::NotDistinctFrom(actual, expected), "CaseWhen implicit ELSE native typed NULL");
        }
    }
    auto first = planning_node<c::AttributeReference>("c1", d::LogicalType::BOOLEAN);
    auto second = planning_node<c::AttributeReference>("c2", d::LogicalType::BOOLEAN);
    auto text = planning_node<c::AttributeReference>("s", d::LogicalType::VARCHAR);
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({first, second, text}));
    auto one = planning_node<c::Literal>(d::Value::INTEGER(1));
    auto two = planning_node<c::Literal>(d::Value::INTEGER(2));
    auto zero = planning_node<c::Literal>(d::Value::INTEGER(0));
    auto tree = planning_node<c::CaseWhen>(c::CaseWhen::Branches{{first, one}, {second, two}}, zero);
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN, d::LogicalType::BOOLEAN, d::LogicalType::VARCHAR});
    rows.SetChildCardinality(6);
    const std::vector<d::Value> left{d::Value::BOOLEAN(true), d::Value::BOOLEAN(true), d::Value::BOOLEAN(false),
        d::Value::BOOLEAN(false), d::Value(d::LogicalType::BOOLEAN), d::Value(d::LogicalType::BOOLEAN)};
    const std::vector<d::Value> right{d::Value::BOOLEAN(true), d::Value::BOOLEAN(false), d::Value::BOOLEAN(true),
        d::Value(d::LogicalType::BOOLEAN), d::Value::BOOLEAN(true), d::Value(d::LogicalType::BOOLEAN)};
    const std::vector<std::string> strings{"bad", "bad", "9", "bad", "11", "bad"};
    for (size_t i = 0; i < left.size(); ++i) {
        rows.data[0].SetValue(i, left[i]); rows.data[1].SetValue(i, right[i]); rows.data[2].SetValue(i, d::Value(strings[i]));
    }
    auto execute = [&](const d::Expression &expression, const std::vector<d::Value> &expected) {
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, expression);
            d::Vector output(expression.GetReturnType());
            executor.ExecuteExpression(rows, output);
            for (size_t i = 0; i < expected.size(); ++i) check(d::Value::NotDistinctFrom(output.GetValue(i), expected[i]), "native conditional batch preserves first match and row order");
        });
    };
    auto native = compiler.compile(tree);
    execute(*native, {d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value::INTEGER(2), d::Value::INTEGER(0), d::Value::INTEGER(2), d::Value::INTEGER(0)});
    auto no_else = compiler.compile(planning_node<c::CaseWhen>(tree->branches()));
    execute(*no_else, {d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value::INTEGER(2), d::Value(d::LogicalType::INTEGER), d::Value::INTEGER(2), d::Value(d::LogicalType::INTEGER)});
    auto if_native = compiler.compile(planning_node<c::If>(first, two, one));
    execute(*if_native, {d::Value::INTEGER(2), d::Value::INTEGER(2), d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value::INTEGER(1)});
    auto null_result = compiler.compile(planning_node<c::CaseWhen>(c::CaseWhen::Branches{
        {first, planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER))}, {second, two}}, zero));
    execute(*null_result, {d::Value(d::LogicalType::INTEGER), d::Value(d::LogicalType::INTEGER), d::Value::INTEGER(2), d::Value::INTEGER(0), d::Value::INTEGER(2), d::Value::INTEGER(0)});
    // Native-only CAST probes; formal Cast has its dedicated binding/execution suite.
    native->Cast<d::BoundCaseExpression>().CaseChecksMutable()[1].then_expr = lemo::bind_native_cast(connection, compiler.compile(text), d::LogicalType::INTEGER);
    const std::vector<d::Value> cast_expected{d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value::INTEGER(9), d::Value::INTEGER(0), d::Value::INTEGER(11), d::Value::INTEGER(0)};
    execute(*native, cast_expected);
    rows.data[2].SetValue(2, d::Value("bad"));
    rejects([&] { execute(*native, cast_expected); }, "Could not convert");
    auto conditions_native = compiler.compile(tree);
    conditions_native->Cast<d::BoundCaseExpression>().CaseChecksMutable()[1].when_expr = lemo::bind_native_cast(connection, compiler.compile(text), d::LogicalType::BOOLEAN);
    for (size_t i = 2; i < 6; ++i) rows.data[2].SetValue(i, d::Value(i == 2 || i == 4 ? "true" : "false"));
    execute(*conditions_native, {d::Value::INTEGER(1), d::Value::INTEGER(1), d::Value::INTEGER(2), d::Value::INTEGER(0), d::Value::INTEGER(2), d::Value::INTEGER(0)});
    rows.data[0].SetValue(0, d::Value::BOOLEAN(false));
    rejects([&] { execute(*conditions_native, cast_expected); }, "Could not convert");
    rejects([&] { constants.compile(planning_node<c::If>(one, two, zero)); }, "resolved expression");
    rejects([&] { constants.compile(planning_node<c::CaseWhen>(c::CaseWhen::Branches{{conditions[0], one}}, conditions[1])); }, "resolved expression");
}

void native_struct_fields() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto values = connection.Query("SELECT s, struct_extract_at(s,1), struct_extract_at(s,2), struct_extract_at(s,3) FROM (VALUES "
        "({'n':1,'s':'one','nested':{'a':7}}), "
        "(NULL::STRUCT(n INTEGER,s VARCHAR,nested STRUCT(a INTEGER))), "
        "({'n':NULL::INTEGER,'s':'two','nested':NULL::STRUCT(a INTEGER)}), "
        "({'n':3,'s':NULL::VARCHAR,'nested':{'a':NULL::INTEGER}})) t(s)");
    check(!values->HasError(), "native structured-value fixture");
    auto batch = values->Fetch();
    check(batch && batch->size() == 4, "native struct fixture rows");
    auto input = planning_node<c::AttributeReference>("s", batch->data[0].GetType());
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({input}));
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(), {input->data_type()});
    rows.SetChildCardinality(batch->size());
    for (d::idx_t i = 0; i < batch->size(); ++i) rows.data[0].SetValue(i, batch->GetValue(0, i));
    for (int32_t ordinal = 0; ordinal < 3; ++ordinal) {
        auto field = planning_node<c::GetStructField>(input, ordinal, "not_the_actual_field_name");
        auto native = compiler.compile(field);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            d::Vector output(native->GetReturnType());
            executor.ExecuteExpression(rows, output);
            for (d::idx_t i = 0; i < batch->size(); ++i)
                check(d::Value::NotDistinctFrom(output.GetValue(i), batch->GetValue(ordinal + 1, i)), "positional field extraction preserves mixed NULL parent/field and native nested/variable-width values");
        });
    }
    auto nested = planning_node<c::GetStructField>(planning_node<c::GetStructField>(input, 2), 0);
    auto native = compiler.compile(nested);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native);
        d::Vector output(native->GetReturnType());
        executor.ExecuteExpression(rows, output);
        check(output.GetValue(0).GetValue<int>() == 7 && output.GetValue(1).IsNull() && output.GetValue(2).IsNull() && output.GetValue(3).IsNull(), "nested extraction propagates NULL at either level");
    });
    CatalystExpressionCompiler constants(connection, c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto literal = planning_node<c::Literal>(batch->GetValue(0, 0));
    check(constants.evaluate_constant(planning_node<c::GetStructField>(literal, 0)).GetValue<int>() == 1, "field constants evaluated by native engine");
    auto tuple_result = connection.Query("SELECT row(4, 'tuple')");
    check(!tuple_result->HasError(), "native unnamed tuple fixture");
    auto tuple_batch = tuple_result->Fetch();
    auto tuple = planning_node<c::Literal>(tuple_batch->GetValue(0, 0));
    auto tuple_field = planning_node<c::GetStructField>(tuple, 1);
    check(tuple_field->extract_field_name() == "element2" && constants.evaluate_constant(tuple_field).GetValue<std::string>() == "tuple", "native TUPLE positional extraction and synthesized diagnostic name");
    rejects([&] { compiler.compile(planning_node<c::GetStructField>(input, -1)); }, "ordinal outside");
    rejects([&] { compiler.compile(planning_node<c::GetStructField>(input, 3)); }, "ordinal outside");
}

void native_array_struct_fields() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto values = connection.Query("WITH v(l) AS (VALUES "
        "([{'n':1,'s':'one','nested':{'a':7}}, NULL::STRUCT(n INTEGER,s VARCHAR,nested STRUCT(a INTEGER)), {'n':NULL::INTEGER,'s':'two','nested':NULL::STRUCT(a INTEGER)}]), "
        "([]::STRUCT(n INTEGER,s VARCHAR,nested STRUCT(a INTEGER))[]), "
        "(NULL::STRUCT(n INTEGER,s VARCHAR,nested STRUCT(a INTEGER))[]), "
        "([{'n':3,'s':NULL::VARCHAR,'nested':{'a':NULL::INTEGER}}]), "
        "(list_transform(range(5000), lambda x: {'n':x::INTEGER,'s':'large','nested':{'a':x::INTEGER}}))) "
        "SELECT l, list_transform(l, lambda x:x.n), list_transform(l, lambda x:x.s), list_transform(l, lambda x:x.nested), list_transform(l, lambda x:x.nested.a) FROM v");
    check(!values->HasError(), "native array-of-struct fixture");
    auto batch = values->Fetch();
    check(batch && batch->size() == 5, "mixed array rows including more than one native element batch");
    auto type = batch->data[0].GetType();
    auto element_type = d::ListType::GetChildType(type);
    auto input = planning_node<c::AttributeReference>("items", type);
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({input}));
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(), {type});
    rows.SetChildCardinality(batch->size());
    for (d::idx_t i = 0; i < batch->size(); ++i) rows.data[0].SetValue(i, batch->GetValue(0, i));
    std::vector<c::Expression::Ptr> extracts;
    for (int32_t ordinal = 0; ordinal < 3; ++ordinal) {
        c::StructField field{"display_name", d::StructType::GetChildType(element_type, ordinal), true, {}};
        extracts.push_back(planning_node<c::GetArrayStructFields>(input, field, ordinal, 3, true));
    }
    auto resolved_nested = c::AttributeSeq({input}).resolve({"items", "nested", "a"},
        [](const std::string &left, const std::string &right) { return d::Identifier(left) == d::Identifier(right); });
    check(bool(planning_cast<const c::Alias>(resolved_nested)), "final nested name resolution produces permanent Alias/extraction tree");
    extracts.push_back(resolved_nested);
    auto execute = [&](const std::vector<d::idx_t> &order) {
        for (size_t column = 0; column < extracts.size(); ++column) {
            auto native = compiler.compile(extracts[column]);
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*connection.context, *native);
                d::Vector output(native->GetReturnType());
                executor.ExecuteExpression(rows, output);
                for (size_t i = 0; i < order.size(); ++i)
                    check(d::Value::NotDistinctFrom(output.GetValue(i), batch->GetValue(column + 1, order[i])), "native list_transform extracts fields with empty/NULL lists, NULL elements/fields, nested and long results");
            });
        }
    };
    execute({0,1,2,3,4});
    d::SelectionVector selection(4);
    selection.set_index(0, 4); selection.set_index(1, 2); selection.set_index(2, 0); selection.set_index(3, 4);
    rows.data[0].Slice(selection, 4);
    rows.SetChildCardinality(4);
    execute({4,2,0,4});
    CatalystExpressionCompiler constants(connection, c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto literal = planning_node<c::Literal>(batch->GetValue(0, 0));
    auto field = c::StructField{"not_a_lookup_key", d::LogicalType::INTEGER, true, {}};
    auto constant = planning_node<c::GetArrayStructFields>(literal, field, 0, 3, true);
    check(d::Value::NotDistinctFrom(constants.evaluate_constant(constant), batch->GetValue(1, 0)), "native lambda constant foldability and execution");
    auto fixed_result = connection.Query("SELECT [{'n':4},{'n':5}]::STRUCT(n INTEGER)[2]");
    check(!fixed_result->HasError(), "fixed-size native array fixture");
    auto fixed_batch = fixed_result->Fetch();
    auto fixed = planning_node<c::Literal>(fixed_batch->GetValue(0, 0));
    auto fixed_extract = planning_node<c::GetArrayStructFields>(fixed, field, 0, 1, true);
    auto expected_fixed = d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(4),d::Value::INTEGER(5)});
    check(d::Value::NotDistinctFrom(constants.evaluate_constant(fixed_extract), expected_fixed), "native fixed ARRAY to LIST adaptation belongs to DuckDB binding");
    rejects([&] { compiler.compile(planning_node<c::GetArrayStructFields>(input, field, 0, 2, true)); }, "numFields differs");
    rejects([&] { compiler.compile(planning_node<c::GetArrayStructFields>(input, field, -1, 3, true)); }, "ordinal outside");
    rejects([&] { compiler.compile(planning_node<c::GetArrayStructFields>(input, field, 3, 3, true)); }, "ordinal outside");
    rejects([&] { compiler.compile(planning_node<c::GetArrayStructFields>(input, field, 1, 3, true)); }, "field type differs");
    auto integer = planning_node<c::Literal>(d::Value::INTEGER(1));
    rejects([&] { constants.compile(planning_node<c::GetArrayStructFields>(integer, field, 0, 1, true)); }, "LIST/ARRAY child");
    auto list_integer = planning_node<c::Literal>(expected_fixed);
    rejects([&] { constants.compile(planning_node<c::GetArrayStructFields>(list_integer, field, 0, 1, true)); }, "STRUCT/TUPLE elements");
}

void native_map_values() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto values = connection.Query("WITH v(m,k) AS (VALUES "
        "(MAP(['A','a'], [{'n':1,'s':'upper'},{'n':2,'s':'lower'}]), 'a'), "
        "(MAP([],[])::MAP(VARCHAR,STRUCT(n INTEGER,s VARCHAR)), 'a'), "
        "(NULL::MAP(VARCHAR,STRUCT(n INTEGER,s VARCHAR)), 'a'), "
        "(MAP(['a'], [NULL::STRUCT(n INTEGER,s VARCHAR)]), 'a'), "
        "(MAP(['a'], [{'n':NULL::INTEGER,'s':'null key'}]), NULL::VARCHAR), "
        "(MAP(['a'], [{'n':3,'s':'missing'}]), 'absent')) "
        "SELECT m,k,map_extract_value(m,k),map_extract_value(m,'a').n,map_extract_value(m,'A').n FROM v");
    check(!values->HasError(), "native map lookup fixture");
    auto batch = values->Fetch();
    check(batch && batch->size() == 6, "native map fixture rows");
    auto map = planning_node<c::AttributeReference>("m", batch->data[0].GetType());
    auto key = planning_node<c::AttributeReference>("k", batch->data[1].GetType());
    c::AttributeSeq input({map, key});
    CatalystExpressionCompiler compiler(connection, input);
    auto native = compiler.compile(planning_node<c::GetMapValue>(map, key));
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(), {map->data_type(), key->data_type()});
    rows.SetChildCardinality(batch->size());
    for (d::idx_t i = 0; i < batch->size(); ++i) {
        rows.data[0].SetValue(i, batch->GetValue(0, i)); rows.data[1].SetValue(i, batch->GetValue(1, i));
    }
    auto execute = [&](const d::Expression &expression, size_t expected_column, const std::vector<d::idx_t> &order) {
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, expression);
            d::Vector output(expression.GetReturnType());
            executor.ExecuteExpression(rows, output);
            for (size_t i = 0; i < order.size(); ++i)
                check(d::Value::NotDistinctFrom(output.GetValue(i), batch->GetValue(expected_column, order[i])), "native map lookup preserves NULL map/key/value, missing keys and nested values");
        });
    };
    const auto resolver = [](const std::string &left, const std::string &right) { return d::Identifier(left) == d::Identifier(right); };
    auto lower = compiler.compile(input.resolve({"M", "a", "n"}, resolver));
    auto upper = compiler.compile(input.resolve({"m", "A", "n"}, resolver));
    execute(*native, 2, {0,1,2,3,4,5}); execute(*lower, 3, {0,1,2,3,4,5}); execute(*upper, 4, {0,1,2,3,4,5});
    check(batch->GetValue(3,0).GetValue<int>() == 2 && batch->GetValue(4,0).GetValue<int>() == 1, "name resolver case policy does not fold map key values");
    d::SelectionVector selection(4);
    selection.set_index(0,5); selection.set_index(1,0); selection.set_index(2,2); selection.set_index(3,0);
    rows.data[0].Slice(selection,4); rows.data[1].Slice(selection,4); rows.SetChildCardinality(4);
    execute(*native, 2, {5,0,2,0}); execute(*lower, 3, {5,0,2,0});
    CatalystExpressionCompiler constants(connection, c::AttributeSeq(std::vector<c::AttributePtr>{}));
    for (const auto &query : std::vector<std::string>{
        "SELECT MAP([1,2],['one','two']), 2, 'two'",
        "SELECT MAP([[1,2],[3]],['list-key','other']), [1,2], 'list-key'",
        "SELECT MAP([row(1,'a')],['struct-key']), row(1,'a'), 'struct-key'",
        "SELECT MAP(['a'],[MAP(['b'],['nested'])]), 'a', MAP(['b'],['nested'])",
        "SELECT MAP(['NaN'::DOUBLE],['nan-key']), 'NaN'::DOUBLE, 'nan-key'"}) {
        auto result = connection.Query(query);
        check(!result->HasError(), "native map key/value fixture");
        auto fixture = result->Fetch();
        auto map_literal = planning_node<c::Literal>(fixture->GetValue(0,0));
        auto key_literal = planning_node<c::Literal>(fixture->GetValue(1,0));
        auto actual = constants.evaluate_constant(planning_node<c::GetMapValue>(map_literal,key_literal));
        check(d::Value::NotDistinctFrom(actual,fixture->GetValue(2,0)), "native key equality and lookup for integral/list/tuple/NaN keys and nested map values");
    }
    rejects([&] { compiler.compile(planning_node<c::GetMapValue>(map,c::Literal::true_literal())); }, "resolved expression");
}

void native_order_descriptions() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto setting = connection.Query("SET default_null_order='NULLS_LAST'");
    check(!setting->HasError(), "native session NULL policy fixture");
    auto type = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto key = planning_node<c::AttributeReference>("key", type);
    auto equivalent = planning_node<c::AttributeReference>("proof_only", type);
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({key}));
    d::DataChunk rows;
    rows.Initialize(d::Allocator::DefaultAllocator(),{type}); rows.SetChildCardinality(4);
    rows.data[0].SetValue(0,d::Value("B")); rows.data[0].SetValue(1,d::Value("a"));
    rows.data[0].SetValue(2,d::Value(d::LogicalType::VARCHAR)); rows.data[0].SetValue(3,d::Value("A"));
    for (auto direction : {c::SortDirection::ascending(),c::SortDirection::descending()}) {
        for (auto null_order : {c::NullOrdering::nulls_first(),c::NullOrdering::nulls_last()}) {
            auto description=planning_node<c::SortOrder>(key,direction,null_order,c::Expression::Children{equivalent});
            auto bound = compiler.compile_order(*compiler.bind_order(planning_node<c::SortOrder>(key,direction,null_order,c::Expression::Children{equivalent})));
            check(bound.type == (direction.is_ascending()?d::OrderType::ASCENDING:d::OrderType::DESCENDING) &&
                bound.null_order == (null_order.is_nulls_first()?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST), "bound order always carries explicit source modifiers");
            // The native sort-key primitive tests key preparation, not a migrated Sort operator.
            const auto modifier = direction.sql()+" "+null_order.sql();
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(bound.expression->Copy());
            arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(modifier)));
            auto native_key = lemo::bind_native_scalar(connection,"main","create_sort_key",std::move(arguments));
            auto fixture = connection.Query("SELECT create_sort_key(lower(s), '"+modifier+"') FROM (VALUES ('B'),('a'),(NULL::VARCHAR),('A')) t(s)");
            check(!fixture->HasError(), "native ordered-key fixture");
            auto expected = fixture->Fetch();
            d::vector<d::Value> encoded;
            connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*connection.context,*native_key);
                d::Vector output(native_key->GetReturnType()); executor.ExecuteExpression(rows,output);
                for (d::idx_t i=0;i<4;++i) {
                    encoded.push_back(output.GetValue(i));
                    if (!d::Value::NotDistinctFrom(output.GetValue(i),expected->GetValue(0,i)))
                        throw std::runtime_error("native ordered key mismatch "+modifier+" row="+std::to_string(i)+" expression="+bound.expression->ToString()+
                            " actual="+output.GetValue(i).ToSQLString()+" expected="+expected->GetValue(0,i).ToSQLString());
                }
            });
            d::vector<d::unique_ptr<d::Expression>> sort_arguments;
            sort_arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::LIST(native_key->GetReturnType(),std::move(encoded))));
            sort_arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("ASC")));
            sort_arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("NULLS FIRST")));
            auto sort_encoded = lemo::bind_native_scalar(connection,"main","list_sort",std::move(sort_arguments));
            auto sorted_keys = lemo::evaluate_native_constant(connection,*sort_encoded);
            auto sorted_fixture = connection.Query("SELECT list(create_sort_key(lower(s), '"+modifier+"') ORDER BY s COLLATE nocase "+modifier+") FROM (VALUES ('B'),('a'),(NULL::VARCHAR),('A')) t(s)");
            check(!sorted_fixture->HasError(), "native ORDER BY collation fixture");
            auto ordered_expected = sorted_fixture->Fetch();
            check(d::Value::NotDistinctFrom(sorted_keys,ordered_expected->GetValue(0,0)), "engine-sorted prepared keys agree with SQL ORDER BY under all explicit modifiers");
        }
    }
    auto default_order=planning_node<c::SortOrder>(key,c::SortDirection::ascending());
    check(compiler.compile_order(*compiler.bind_order(planning_node<c::SortOrder>(key,default_order->direction()))).null_order == d::OrderByNullType::NULLS_FIRST, "session NULLS LAST does not replace explicit Spark default");
    auto missing_primary=planning_node<c::SortOrder>(equivalent,c::SortDirection::ascending(),c::Expression::Children{key});
    rejects([&] { compiler.compile_order(*compiler.bind_order(planning_node<c::SortOrder>(missing_primary->child(),missing_primary->direction(),missing_primary->null_ordering(),missing_primary->same_order_expressions()))); }, "Couldn't find");
    auto unresolved = planning_node<c::UnresolvedAlias>(key);
    auto unresolved_order=planning_node<c::SortOrder>(unresolved,c::SortDirection::ascending());
    rejects([&] { compiler.compile_order(*unresolved_order); }, "resolved key descriptions");
    rejects([&] { compiler.compile(planning_node<c::SortOrder>(key,c::SortDirection::ascending())); }, "resolved expression");
}

void native_collection_boundary(lemo::execution::PlanningHeapHost &host) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::execution::PlanningRoot<const c::SortOrder> order_root;
    lemo::execution::PlanningRoot<const c::Coalesce> constant_root;
    host.invoke([&](Access &access) {
        auto input=planning_node<c::AttributeReference>("retained",d::LogicalType::VARCHAR_COLLATION("nocase"));
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq({input}));
        auto order=compiler.bind_order(planning_node<c::SortOrder>(input,c::SortDirection::descending(),c::NullOrdering::nulls_first()));
        order_root=access.export_root(order);
        auto constant=planning_node<c::Coalesce>(c::Expression::Children{
            planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER)),
            planning_node<c::Literal>(d::Value::INTEGER(17))});
        constant_root=access.export_root(constant);
    });
    host.collect();
    host.invoke([&](Access &access) {
        auto order=access.borrow(order_root);
        auto input=planning_cast<const c::AttributeReference>(order->child());
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq({input}));
        check(order->native_binding() && order->binding_matches_input(),"bound order graph and exact native type facts survive atomic collection");
        auto compiled=compiler.compile_order(*order);
        check(compiled.type==d::OrderType::DESCENDING && compiled.null_order==d::OrderByNullType::NULLS_FIRST,
              "native compilation after collection preserves explicit ordering modifiers");
        CatalystExpressionCompiler constants(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
        check(constants.evaluate_constant(access.borrow(constant_root)).GetValue<int32_t>()==17,
              "retained collection graph compiles and executes its native null/value semantics in a later frame");
    });
    order_root.reset();constant_root.reset();host.collect();
}

}
int main() {
    try { lemo::execution::PlanningHeapHost host; host.invoke([](Access &) { core_builtin_least_export(); bound_reference_type_contract(); native_compilation(); native_dynamic_pruning_marker(); native_conditionals(); native_struct_fields(); native_array_struct_fields(); native_map_values(); native_order_descriptions(); }); native_collection_boundary(host); host.close(); std::cout << "Catalyst/native expression adapter passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
