#include "gtest_runner.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace d = duckdb;
using lemo::test::planning_node; using lemo::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
using Expr = c::Expression::Ptr;
auto project(Expr expression, c::LogicalPlan::Ptr input) {
    // JSON pruning qualifies native schemas without field annotations. The
    // public projection owns its declared metadata independently of them.
    const auto metadata = c::MetadataBuilder().put("source", std::string("fixture")).build();
    auto alias = planning_node<c::Alias>(expression, "result", c::ExprId::new_expr_id(),
        std::vector<std::string>{}, std::optional<c::Metadata>(metadata));
    return planning_node<c::Project>(c::Project::ProjectList{alias}, input);
}
Expr output(const c::LogicalPlan::Ptr &plan) {
    return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
}
auto execute(d::Connection &connection, Expr expression, const c::LogicalPlan::Attributes &attributes,
        const std::string &input_sql) {
    auto statements = connection.ExtractStatements(input_sql);
    d::unique_ptr<d::LogicalOperator> input;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context); planner.CreatePlan(std::move(statements[0])); input = std::move(planner.plan);
    });
    const auto bindings = input->GetColumnBindings();
    auto native = lemo::CatalystExpressionCompiler(connection, c::AttributeSeq(attributes)).compile(expression);
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native, [&](auto &ref, auto &node) {
        node = d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(), bindings.at(ref.Index()));
    });
    d::vector<d::unique_ptr<d::Expression>> expressions; expressions.push_back(std::move(native));
    auto root = d::make_uniq<d::LogicalProjection>(d::TableIndex(301), std::move(expressions));
    root->children.push_back(std::move(input)); root->ResolveOperatorTypes();
    auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete(); return result;
}
void same_rows(d::QueryResult &left, d::QueryResult &right) {
    left.ThrowIfError(); right.ThrowIfError();
    check(left.GetTypes() == right.GetTypes() && left.RowCount() == right.RowCount(), "JSON rewrite changed type/cardinality");
    std::vector<bool> used(right.RowCount());
    for (d::idx_t i = 0; i < left.RowCount(); ++i) {
        bool found = false;
        for (d::idx_t j = 0; j < right.RowCount() && !found; ++j) {
            if (!used[j] && d::Value::NotDistinctFrom(left.Collection().GetValue(0, i), right.Collection().GetValue(0, j))) {
                used[j] = true; found = true;
            }
        }
        check(found, "JSON rewrite changed complete native row values");
    }
}
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection = *owner.get();
    c::PlanningBorrow<const lemo::NativeFormatOptimizerBackend> backend = planning_node<lemo::NativeFormatOptimizerBackend>(owner);
    c::PlanningBorrow<const c::OptimizeCsvJsonExprs> rule = planning_node<c::OptimizeCsvJsonExprs>(backend);
    c::PlanningBorrow<const c::AttributeReference> text = planning_node<c::AttributeReference>("v", d::LogicalType::VARCHAR, true);
    c::PlanningBorrow<const c::LocalRelation> input = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{text});
    auto parser(const d::LogicalType &type) {
        return planning_cast<const c::JsonToStructs>(lemo::bind_native_format_expression(connection,
            planning_node<c::JsonToStructs>(c::AnnotatedType(type), c::FormatOptions{}, text)));
    }
    void compare(Expr expression, const std::vector<std::string> &documents, const std::string &oracle_expression) {
        const auto before = project(expression, input);
        const auto after = rule->apply(before);
        check(!after->fast_equals(*before) && after->same_output(*before) &&
            after->output()[0]->metadata() == before->output()[0]->metadata(),
            "qualified JSON schema must rewrite without changing output");
        check(planning_node<c::OptimizeCsvJsonExprs>()->apply(before)->fast_equals(*before), "missing format backend must preserve the original plan");
        std::string sql = "SELECT v FROM (VALUES (NULL::VARCHAR)";
        for (const auto &document : documents) sql += ",(" + d::Value(document).ToSQLString() + ")";
        sql += ") t(v)";
        auto original = execute(connection, output(before), input->output(), sql);
        auto optimized = execute(connection, output(after), input->output(), sql);
        auto oracle = connection.Query("SELECT " + oracle_expression + " FROM (" + sql + ") t"); oracle->Complete();
        same_rows(*original, *oracle); same_rows(*optimized, *oracle);
        const auto conf = lemo::sql::internal::SQLConf::get();
        conf->set_conf_string("spark.sql.optimizer.enableJsonExpressionOptimization", "false");
        check(rule->apply(before)->fast_equals(*before), "JSON expression optimization switch must preserve the original parser");
        conf->set_conf_string("spark.sql.optimizer.enableJsonExpressionOptimization", "true");
    }
};
void scalar_and_struct(Fixture &f) {
    const auto type = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}, {"b", d::LogicalType::VARCHAR},
        {"nested", d::LogicalType::STRUCT({{"x", d::LogicalType::BIGINT}, {"y", d::LogicalType::BOOLEAN}})}});
    const auto parser = f.parser(type);
    check(parser->function()->can_prune_schema(), "pinned non-strict numeric/string JSON schema must qualify");
    check(!parser->function()->can_eliminate_round_trip(*parser->function()), "schema qualification must not issue a round-trip proof");
    const auto a = planning_node<c::GetStructField>(parser, 0, "a");
    const auto b = planning_node<c::GetStructField>(parser, 1, "b");
    const auto descriptor = d::Value(c::AnyTreeNode::quote_json(type.ToString())).ToSQLString();
    const auto full = "json_transform(v," + descriptor + ")";
    const std::vector<std::string> documents{"null", "{}", "7", "[]", "{\"a\":4,\"b\":\"ok\"}",
        "{\"a\":1,\"a\":2,\"b\":false}", "{\"A\":9,\"unknown\":1}",
        "{\"a\":9999999999999999999999999999999999999999999,\"nested\":\"bad\"}",
        "{\"a\":\"bad\",\"b\":1e2,\"nested\":{\"x\":\"bad\",\"y\":{}}}"};
    f.compare(a, documents, "(" + full + ").a");
    const auto nested = planning_node<c::GetStructField>(parser, 2, "nested");
    f.compare(nested, documents, "(" + full + ").nested");
    c::Expression::Children fields{planning_node<c::Literal>(d::Value("b")), b, planning_node<c::Literal>(d::Value("a")), a};
    auto named = lemo::CatalystExpressionCompiler(f.connection, c::AttributeSeq(f.input->output())).bind_named_struct(
        planning_node<c::CreateNamedStruct>(std::move(fields)));
    f.compare(named, documents, "struct_pack(b := (" + full + ").b, a := (" + full + ").a)");
    // Malformed documents still fail in the full native reader, including errors
    // in a removed field. No schema-specific permissive wrapper is installed.
    const auto before = project(a, f.input);
    const auto after = f.rule->apply(before);
    const auto malformed = "SELECT " + d::Value("{\"a\":1,\"nested\":[}").ToSQLString() + " AS v";
    for (const auto &plan : {c::LogicalPlan::Ptr(before), after}) {
        bool rejected = false;
        try {
            auto result = execute(f.connection, output(plan), f.input->output(), malformed);
            rejected = result->HasError() && result->GetErrorType() == d::ExceptionType::INVALID_INPUT;
        } catch (const std::exception &error) { rejected = d::ErrorData(error).Type() == d::ExceptionType::INVALID_INPUT; }
        check(rejected, "pruned JSON must retain malformed-input failure");
    }
}
void arrays_and_refusals(Fixture &f) {
    const auto element = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}, {"b", d::LogicalType::VARCHAR}});
    const auto type = d::LogicalType::LIST(element); const auto parser = f.parser(type);
    const auto field = planning_node<c::GetArrayStructFields>(parser, c::StructField{"a", d::LogicalType::INTEGER, true}, 0, 2, true);
    const auto descriptor = d::Value(c::AnyTreeNode::quote_json(type.ToString())).ToSQLString();
    f.compare(field, {"null", "[]", "{}", "[null,{},1,{\"a\":2},{\"a\":\"bad\",\"b\":{}}]"},
        "list_transform(json_transform(v," + descriptor + "), lambda x: x.a)");
    for (const auto &unsafe : std::initializer_list<d::LogicalType>{d::LogicalType::DECIMAL(8, 2), d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER),
            d::LogicalType::LIST(d::LogicalType::DECIMAL(8, 2)), d::LogicalType::DATE}) {
        const auto original = f.parser(d::LogicalType::STRUCT({{"a", d::LogicalType::VARCHAR}, {"discarded", unsafe}}));
        check(!original->function()->can_prune_schema(), "removed unsafe schema member must prevent pruning");
        const auto plan = project(planning_node<c::GetStructField>(original, 0, "a"), f.input);
        check(f.rule->apply(plan)->fast_equals(*plan), "unqualified JSON must retain its complete schema");
    }
    // Fixed DuckDB TransformFunctionInternal selects READ_NUMBER_AS_RAW for
    // every field when any original member is DECIMAL, even a discarded one.
    const auto numeric_schema = d::LogicalType::STRUCT({{"a", d::LogicalType::VARCHAR},
        {"discarded", d::LogicalType::DECIMAL(8, 2)}});
    const auto numeric_parser = f.parser(numeric_schema);
    const auto numeric_plan = project(planning_node<c::GetStructField>(numeric_parser, 0, "a"), f.input);
    const auto kept = f.rule->apply(numeric_plan);
    const auto numeric_sql = "SELECT " + d::Value(R"({"a":1e2,"discarded":0})").ToSQLString() + " AS v";
    auto raw_number = execute(f.connection, output(kept), f.input->output(), numeric_sql);
    raw_number->ThrowIfError();
    check(raw_number->Collection().GetValue(0, 0).GetValue<std::string>() == "1e2",
        "a discarded DECIMAL must retain the full document's raw numeric spelling");
    // TransformObjectToMap sets an invalid-key MAP to NULL in non-strict
    // mode. This unqualified family retains the complete original parser.
    const auto map_parser = f.parser(d::LogicalType::STRUCT({{"a", d::LogicalType::VARCHAR},
        {"discarded", d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER)}}));
    const auto map_plan = project(planning_node<c::GetStructField>(map_parser, 0, "a"), f.input);
    const auto map_sql = "SELECT " + d::Value(R"({"a":"ok","discarded":{"bad":1}})").ToSQLString() + " AS v";
    const auto map_kept = f.rule->apply(map_plan);
    check(map_kept->fast_equals(*map_plan), "MAP schemas remain outside the pruning qualification");
    auto complete_map = execute(f.connection, map_parser, f.input->output(), map_sql);
    complete_map->ThrowIfError();
    const auto parsed_map = complete_map->Collection().GetValue(0, 0);
    const auto &map_fields = d::StructValue::GetChildren(parsed_map);
    check(map_fields[0].GetValue<std::string>() == "ok" && map_fields[1].IsNull(),
        "non-strict invalid MAP keys must NULL the MAP and retain other fields");
    auto retained_field = execute(f.connection, output(map_kept), f.input->output(), map_sql);
    retained_field->ThrowIfError();
    check(retained_field->Collection().GetValue(0, 0).GetValue<std::string>() == "ok",
        "unqualified MAP schema must retain its original field result");
    const auto random = planning_node<c::ApplyFunctionExpression>(
        lemo::bind_native_scalar_function(f.connection, "main", "random", {}), c::Expression::Children{});
    const auto volatile_text = lemo::CatalystExpressionCompiler(f.connection, c::AttributeSeq({})).bind_cast(
        planning_node<c::Cast>(random, d::LogicalType::VARCHAR));
    const auto volatile_parser = planning_cast<const c::JsonToStructs>(lemo::bind_native_format_expression(f.connection,
        planning_node<c::JsonToStructs>(c::AnnotatedType(element), c::FormatOptions{}, volatile_text)));
    check(!volatile_parser->deterministic(), "shared-parser test requires real native volatility");
    c::Expression::Children repeated{planning_node<c::Literal>(d::Value("a")),
        planning_node<c::GetStructField>(volatile_parser, 0, "a"), planning_node<c::Literal>(d::Value("b")),
        planning_node<c::GetStructField>(volatile_parser, 1, "b")};
    const auto construction = lemo::CatalystExpressionCompiler(f.connection, c::AttributeSeq({})).bind_named_struct(
        planning_node<c::CreateNamedStruct>(std::move(repeated)));
    check(bool(planning_cast<const c::CreateNamedStruct>(output(f.rule->apply(project(construction, f.input))))),
        "schema pruning must not merge separate evaluations of a volatile JSON input");
    bool forged = false;
    try { (void)lemo::restore_native_format_expression(f.connection,
        *planning_node<c::JsonToStructs>(c::AnnotatedType(element), c::FormatOptions{}, f.text)); }
    catch (const std::invalid_argument &) { forged = true; }
    check(forged, "an unbound JSON node cannot borrow a private native qualification");
}
auto round_trip(Fixture &f, Expr child, const d::LogicalType &schema) {
    const auto writer = lemo::bind_native_format_expression(f.connection,
        planning_node<c::StructsToJson>(c::FormatOptions{}, child));
    return planning_cast<const c::JsonToStructs>(lemo::bind_native_format_expression(f.connection,
        planning_node<c::JsonToStructs>(c::AnnotatedType(schema), c::FormatOptions{}, writer)));
}
auto unannotated_attribute(const std::string &name, const d::LogicalType &type, bool nullable = true,
        c::Metadata metadata = {}) {
    return planning_node<c::AttributeReference>(name, type, nullable, std::move(metadata), c::ExprId::new_expr_id(),
        std::vector<std::string>{}, std::optional<c::TypeAnnotationsPtr>{c::TypeAnnotationsPtr{}});
}
void compare_round_trip(Fixture &f, const d::LogicalType &type, const std::string &sql) {
    const auto value = unannotated_attribute("v", type);
    const auto input = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{value});
    const auto parser = round_trip(f, value, type);
    const auto writer = planning_cast<const c::StructsToJson>(parser->child());
    if (!parser->function()->can_eliminate_round_trip(*writer->function()))
        throw std::runtime_error("exact native JSON inverse pair must qualify: " + type.ToString());
    check(!writer->function()->can_eliminate_round_trip(*parser->function()), "JSON inverse proof must remain directional");
    const auto before = project(parser, input);
    const auto after = f.rule->apply(before);
    check(output(after) == value && after->same_output(*before), "JSON round-trip elimination must retain value and output identity");
    auto original = execute(f.connection, output(before), input->output(), sql);
    auto optimized = execute(f.connection, output(after), input->output(), sql);
    auto oracle = f.connection.Query(sql); oracle->Complete();
    same_rows(*original, *oracle); same_rows(*optimized, *oracle);
    check(planning_node<c::OptimizeCsvJsonExprs>()->apply(before)->fast_equals(*before), "round trip without a backend must stay intact");
    const auto conf = lemo::sql::internal::SQLConf::get();
    conf->set_conf_string("spark.sql.optimizer.enableJsonExpressionOptimization", "false");
    check(f.rule->apply(before)->fast_equals(*before), "disabling JSON optimization must retain the native round trip");
    conf->set_conf_string("spark.sql.optimizer.enableJsonExpressionOptimization", "true");
}
void round_trips(Fixture &f) {
    // Fixed writer CreateJSONValue/STRUCT/LIST and reader TransformNumerical/
    // TransformObject/TransformArrayToList preserve these exact native values.
    for (const auto &scalar : std::initializer_list<d::LogicalType>{d::LogicalType::BOOLEAN, d::LogicalType::TINYINT, d::LogicalType::SMALLINT,
            d::LogicalType::INTEGER, d::LogicalType::BIGINT, d::LogicalType::UTINYINT, d::LogicalType::USMALLINT,
            d::LogicalType::UINTEGER, d::LogicalType::UBIGINT, d::LogicalType::HUGEINT, d::LogicalType::UHUGEINT}) {
        const auto type = d::LogicalType::STRUCT({{"n", scalar}});
        const auto low = scalar == d::LogicalType::BOOLEAN ? d::Value::BOOLEAN(false) : d::Value::MinimumValue(scalar);
        const auto high = scalar == d::LogicalType::BOOLEAN ? d::Value::BOOLEAN(true) : d::Value::MaximumValue(scalar);
        const auto exact = [&](const d::Value &value) {
            return d::Value(value.ToString()).ToSQLString() + "::" + scalar.ToString();
        };
        const auto sql = "SELECT CAST(v AS " + type.ToString() + ") AS v FROM (VALUES (NULL::" + type.ToString() +
            "),(struct_pack(n := " + exact(low) + ")),(struct_pack(n := " + exact(high) +
            ")),(struct_pack(n := NULL::" + scalar.ToString() + "))) t(v)";
        compare_round_trip(f, type, sql);
    }
    const auto strings = d::LogicalType::LIST(d::LogicalType::VARCHAR);
    compare_round_trip(f, strings, "SELECT v FROM (VALUES (NULL::VARCHAR[]),([]::VARCHAR[]),(['', NULL, '中文', " +
        d::Value("quote\" slash\\ newline\n").ToSQLString() + ", 'a' || chr(0) || 'b'])) t(v)");
    const auto element = d::LogicalType::STRUCT({{"n", d::LogicalType::BIGINT}, {"s", d::LogicalType::VARCHAR}});
    const auto list = d::LogicalType::LIST(element);
    compare_round_trip(f, list, "SELECT CAST(v AS " + list.ToString() + ") AS v FROM (VALUES (NULL::" + list.ToString() +
        "),([]::" + list.ToString() + "),([struct_pack(n := -1::BIGINT, s := 'x'), NULL, struct_pack(n := NULL::BIGINT, s := NULL::VARCHAR)])) t(v)");
    const auto nested = d::LogicalType::STRUCT({{"child", element}, {"items", strings}});
    compare_round_trip(f, nested, "SELECT CAST(v AS " + nested.ToString() + ") AS v FROM (VALUES (NULL::" + nested.ToString() +
        "),(struct_pack(child := NULL::" + element.ToString() + ", items := ['x', NULL])),"
        "(struct_pack(child := struct_pack(n := 9::BIGINT, s := '雪'), items := []::VARCHAR[]))) t(v)");
    for (const auto &scalar : std::initializer_list<d::LogicalType>{d::LogicalType::DOUBLE, d::LogicalType::FLOAT, d::LogicalType::DECIMAL(8, 2),
            d::LogicalType::DATE, d::LogicalType::MAP(d::LogicalType::VARCHAR, d::LogicalType::INTEGER)}) {
        const auto type = d::LogicalType::STRUCT({{"n", scalar}});
        const auto value = unannotated_attribute("v", type);
        const auto plan = project(round_trip(f, value, type), planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{value}));
        check(f.rule->apply(plan)->fast_equals(*plan), "unqualified JSON round-trip type must retain both native calls");
    }
    const auto type = d::LogicalType::STRUCT({{"n", d::LogicalType::INTEGER}});
    const auto value = unannotated_attribute("v", type);
    const auto input = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{value});
    const auto other_case = d::LogicalType::STRUCT({{"N", d::LogicalType::INTEGER}});
    const auto case_plan = project(round_trip(f, value, other_case), input);
    check(f.rule->apply(case_plan)->fast_equals(*case_plan), "native case-insensitive STRUCT equality cannot prove JSON key identity");
    const auto required = unannotated_attribute("v", type, false);
    const auto required_plan = project(round_trip(f, required, type), planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{required}));
    check(f.rule->apply(required_plan)->fast_equals(*required_plan), "round-trip elimination must retain declared output nullability");
    const auto metadata = c::MetadataBuilder().put("origin", std::string("input")).build();
    const auto described = unannotated_attribute("v", type, true, metadata);
    const auto metadata_plan = project(round_trip(f, described, type), planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{described}));
    check(f.rule->apply(metadata_plan)->fast_equals(*metadata_plan), "elimination must not introduce inherited Alias metadata");
    // Field metadata can be unknown even for a fully bound native STRUCT.
    // A metadata probe must not throw while considering this valid plan.
    const auto outer_type = d::LogicalType::STRUCT({{"inner", type}});
    const auto outer = unannotated_attribute("outer", outer_type);
    const auto inner = planning_node<c::GetStructField>(outer, 0, "inner");
    const auto field_plan = project(round_trip(f, inner, type),
        planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{outer}));
    check(f.rule->apply(field_plan)->fast_equals(*field_plan),
        "unknown field metadata must conservatively retain a valid native round trip");
    const auto aliased_inner = planning_node<c::Alias>(inner, "inner_alias");
    const auto aliased_field_plan = project(round_trip(f, aliased_inner, type),
        planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{outer}));
    check(f.rule->apply(aliased_field_plan)->fast_equals(*aliased_field_plan),
        "unknown inherited metadata must remain safe through an Alias chain");
    const auto reverse = lemo::bind_native_format_expression(f.connection, planning_node<c::StructsToJson>(c::FormatOptions{},
        f.parser(type)));
    const auto reverse_plan = project(reverse, f.input);
    check(f.rule->apply(reverse_plan)->fast_equals(*reverse_plan), "to_json(from_json(text)) must retain parsing and serialization");
}
} // namespace

TEST(CatalystJsonSchemaPruning, ScalarAndStruct) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        scalar_and_struct(f);
    });
}

TEST(CatalystJsonSchemaPruning, ArraysAndRefusals) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        arrays_and_refusals(f);
    });
}

TEST(CatalystJsonSchemaPruning, RoundTrips) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        round_trips(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
