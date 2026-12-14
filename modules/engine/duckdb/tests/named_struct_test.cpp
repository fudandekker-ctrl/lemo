#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using E = c::Expression::Ptr;
E lit(const char *s) { return planning_node<c::Literal>(d::Value(s)); }
E number(int n) { return planning_node<c::Literal>(d::Value::INTEGER(n)); }
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected refusal"); }
void run() {
    auto access=lemo::execution::CurrentAccess::get();
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler constants(connection, c::AttributeSeq({}));
    auto value = planning_node<c::AttributeReference>("input", d::LogicalType::INTEGER, true,
        c::MetadataBuilder().put("keep", true).build());
    auto raw = planning_node<c::CreateNamedStruct>(c::Expression::Children{lit("A"), value, lit("b"), lit("text")});
    check(!raw->nullable() && !raw->foldable() && !raw->resolved() && dynamic_cast<const c::NoThrow *>(raw.operator->()), "constructor contracts and unbound native names");
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({value}));
    auto bound = compiler.bind_named_struct(raw);
    check(bound->resolved() && bound->check_input_data_types().is_success(), "native name/type binding");
    check(bound->names()[0] == "A" && bound->type_annotations()->fields()[0].metadata.contains("keep"), "name spelling and field metadata preserved");
    check(bound->tree_pattern_bits().contains_pattern(c::TreePattern::CREATE_NAMED_STRUCT), "named struct tree pattern");
    auto flattened = bound->flatten(); auto flattened_again = bound->flatten();
    check(flattened[0]->name() == "A" && flattened[0]->expr_id() != flattened_again[0]->expr_id(), "flatten creates fresh aliases");
    auto native = compiler.compile(bound);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(11)); input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER)); input.data[0].SetValue(2, d::Value::INTEGER(33));
    d::Vector output(bound->data_type());
    const std::vector<d::Value> expected_rows{
        d::Value::STRUCT({{"A", d::Value::INTEGER(11)}, {"b", d::Value("text")}}),
        d::Value::STRUCT({{"A", d::Value(d::LogicalType::INTEGER)}, {"b", d::Value("text")}}),
        d::Value::STRUCT({{"A", d::Value::INTEGER(33)}, {"b", d::Value("text")}})};
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output);
        for(size_t i=0;i<expected_rows.size();++i)
            check(output.GetValue(i).type().EqualsIncludingCollation(expected_rows[i].type()) &&
                d::Value::NotDistinctFrom(output.GetValue(i), expected_rows[i]),
                "native struct preserves every row/field, NULL field and constant text");
    });
    auto constant = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{lit("x"), number(4)}));
    check(constant->foldable() && d::StructValue::GetChildren(constants.evaluate_constant(constant))[0].GetValue<int>() == 4, "native constant struct evaluation");
    auto empty = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{}));
    check(empty->resolved() && !constants.evaluate_constant(empty).IsNull() && d::StructValue::GetChildren(constants.evaluate_constant(empty)).empty(), "empty native struct source branch");
    auto computed_name = planning_node<c::Coalesce>(c::Expression::Children{planning_node<c::Literal>(d::Value(d::LogicalType::VARCHAR)), lit("computed")});
    auto computed = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{computed_name, number(5)}));
    check(computed->names()[0] == "computed", "field name is evaluated by DuckDB rather than limited to literals");
    auto bad_names = planning_node<c::CreateNamedStruct>(c::Expression::Children{lit("a"), number(1), lit("A"), number(2)});
    auto duplicated = constants.bind_named_struct(bad_names);
    check(duplicated->names()[0] == "a" && duplicated->names()[1] == "A", "positional names retain case-sensitive duplicate spelling");
    check(d::StructType::IsUnnamed(duplicated->data_type()) && duplicated->type_annotations()->fields()[0].name == "a" && duplicated->type_annotations()->fields()[1].name == "A", "native tuple keeps valid physical type while annotations preserve logical duplicate names");
    check(constants.evaluate_constant(planning_node<c::GetStructField>(duplicated, 0)).GetValue<int>() == 1 &&
          constants.evaluate_constant(planning_node<c::GetStructField>(duplicated, 1)).GetValue<int>() == 2, "native ordinal extraction distinguishes duplicate names");
    c::Expression::Children special_children;
    const std::vector<std::string> special_names{"same", "same", "SAME", "中文", "a.b", "a`b", "", std::string("x\0y", 3)};
    for (size_t i = 0; i < special_names.size(); ++i) {
        special_children.push_back(planning_node<c::Literal>(d::Value(special_names[i])));
        special_children.push_back(number(static_cast<int>(i)));
    }
    auto special = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(special_children));
    for (size_t i = 0; i < special_names.size(); ++i) {
        check(special->type_annotations()->fields()[i].name == special_names[i], "logical field names preserve bytes/order while engine type stays unnamed");
        check(constants.evaluate_constant(planning_node<c::GetStructField>(special, static_cast<int32_t>(i))).GetValue<int>() == static_cast<int>(i), "native ordinal extraction with special field names");
    }
    check(d::StructType::IsUnnamed(special->data_type()), "duplicate/mixed-empty schema uses engine TUPLE");
    for (const auto &field : d::StructType::GetChildTypes(special->data_type())) check(field.first.empty(), "native TUPLE field names satisfy engine Verify invariant");
    auto special_value = constants.evaluate_constant(special);
    check(d::StructValue::GetChildren(special_value).size() == special_names.size(), "duplicate names do not merge native struct fields");
    auto copied_native = constants.compile(special)->Copy();
    check(d::StructValue::GetChildren(lemo::evaluate_native_constant(connection, *copied_native)).size() == special_names.size(), "native copy retains bind data and duplicate fields");
    d::DuckDB other_database(nullptr); d::Connection other_connection(other_database);
    lemo::CatalystExpressionCompiler other_compiler(other_connection, c::AttributeSeq({}));
    auto rebound_special = other_compiler.bind_named_struct(planning_node<c::CreateNamedStruct>(special_children));
    check(d::Value::NotDistinctFrom(other_compiler.evaluate_constant(rebound_special), special_value), "fresh engine instance recreates native binding from immutable expression description");
    auto blank = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{lit(""), number(1)}));
    check(d::StructType::IsUnnamed(blank->data_type()) && blank->type_annotations()->fields()[0].name.empty(), "all-empty names retain logical spelling with native TUPLE type");
    auto blank_field = planning_node<c::GetStructField>(blank, 0);
    check(blank_field->extract_field_name().empty() && constants.evaluate_constant(blank_field).GetValue<int>() == 1, "empty logical field name is not replaced by native tuple display name");
    const c::ExtractValue::Resolver exact = [](const std::string &a, const std::string &b) { return a == b; };
    auto blank_resolved = c::ExtractValue::apply(blank, lit(""), exact);
    check(constants.evaluate_constant(blank_resolved).GetValue<int>() == 1, "logical empty field resolves through annotations");
    rejects([&] { c::ExtractValue::apply(blank, lit("element1"), exact); });
    auto repeated_blank = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{lit(""), number(1), lit(""), number(2)}));
    rejects([&] { c::ExtractValue::apply(repeated_blank, lit(""), exact); });
    check(constants.evaluate_constant(planning_node<c::GetStructField>(repeated_blank, 1)).GetValue<int>() == 2, "duplicate empty names remain distinct by ordinal");
    auto logical_blank = planning_node<c::Alias>(blank, "s")->to_attribute();
    auto logical_relation = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{logical_blank});
    auto raw_tuple = planning_node<c::AttributeReference>("s", blank->data_type(), false, c::Metadata{}, logical_blank->expr_id());
    auto raw_relation = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{raw_tuple});
    check(c::LogicalPlanIntegrity::validate_schema_output(*logical_relation, *raw_relation).has_value(), "schema guard detects lost logical tuple names");
    check(!c::LogicalPlanIntegrity::validate_schema_output(*logical_relation, *c::LocalRelation::from_schema(access,logical_relation->schema())), "schema roundtrip preserves logical empty names");
    auto inherited_metadata = planning_node<c::Alias>(planning_node<c::GetStructField>(bound, 0), "v");
    check(inherited_metadata->metadata().contains("keep"), "constructed field metadata survives extraction and Alias");
    check(!bound->fast_equals(*raw) && bound->clone()->fast_equals(*bound), "binding evidence participates in structural identity and copy");
    auto rebound = planning_cast<const c::CreateNamedStruct>(raw->transform_up([&](const E &e) -> E {
        if (e == raw) return bound; return e;
    }));
    check(rebound->resolved(), "tree rewrite retains newly attached native binding");
    auto null_name = planning_node<c::Literal>(d::Value(d::LogicalType::VARCHAR));
    auto null_struct = constants.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{null_name, number(2)}));
    check(null_struct->check_input_data_types().message == "UNEXPECTED_NULL", "NULL name after foldable-string check");
    auto invalid_name = planning_node<c::CreateNamedStruct>(c::Expression::Children{number(1), number(2)});
    check(invalid_name->check_input_data_types().message == "CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING", "invalid type failure");
    auto name_column = planning_node<c::AttributeReference>("n", d::LogicalType::VARCHAR);
    check(planning_node<c::CreateNamedStruct>(c::Expression::Children{name_column, number(1)})->foldable(), "foldable depends only on values as source");
    try { planning_node<c::CreateNamedStruct>(c::Expression::Children{number(1)})->check_input_data_types(); throw std::runtime_error("missing argument-count failure"); }
    catch (const c::AnalysisException &e) { check(e.condition == "WRONG_NUM_ARGS.WITHOUT_SUGGESTION" && e.parameters.at("expectedNum") == "2n (n > 0)", "odd argument error contract"); }
    auto renamed = planning_cast<const c::CreateNamedStruct>(constant->with_new_children({lit("y"), number(4)}));
    check(!renamed->binding_matches_input() && !renamed->resolved(), "name rewrite invalidates native binding");
    auto retyped = planning_cast<const c::CreateNamedStruct>(constant->with_new_children({lit("x"), lit("changed")}));
    check(!retyped->binding_matches_input(), "value type rewrite invalidates native binding");
    rejects([&] { renamed->data_type(); });
    constant->set_tag_value(c::CreateNamedStruct::FUNC_ALIAS, std::string("struct"));
    check(constant->sql() == "struct(4)", "function alias prints only values");
    check(constant->clone()->get_tag_value(c::CreateNamedStruct::FUNC_ALIAS) == "struct", "copy retains function tag");
}
}
int main() { try { lemo::test::initialize_planner_conf(); lemo::execution::PlanningHeapHost host;host.invoke([](Access &) { run(); });host.close(); std::cout << "Native named struct contracts passed\n"; return 0; } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
