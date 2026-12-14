#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/analysis/unresolved_extract_value.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr = c::Expression::Ptr;
using Ops = c::UpdateFields::Operations;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) {
        if (std::string(e.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected refusal: " + text);
}
Expr number(int n) { return planning_node<c::Literal>(d::Value::INTEGER(n)); }
auto with(const std::string &name, Expr value, bool sensitive = false) { return planning_node<c::WithField>(name, value, sensitive); }
auto drop(const std::string &name, bool sensitive = false) { return planning_node<c::DropField>(name, sensitive); }
void run() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const auto type = d::LogicalType::STRUCT({{"a", d::LogicalType::INTEGER}, {"b", d::LogicalType::INTEGER}});
    const auto annotations = c::TypeAnnotations::struct_type(type, {
        {"a", d::LogicalType::INTEGER, false, c::MetadataBuilder().put("keep", true).build(), {}},
        {"b", d::LogicalType::INTEGER, true, {}, {}}});
    auto s = planning_node<c::AttributeReference>("s", type, true, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
    auto value = planning_node<c::AttributeReference>("v", d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({s, value}));
    auto raw = planning_node<c::UpdateFields>(s, Ops{with("c", value)});
    check(!raw->resolved() && !raw->foldable() && raw->nullable() && raw->children().size() == 2 &&
        raw->children()[1] == raw->field_ops()[0], "source update children include first-class unevaluable operations");
    check(raw->new_exprs().size() == 3 && planning_cast<const c::GetStructField>(raw->new_exprs()[0]) &&
        raw->new_exprs()[2] == value, "source lazy newExprs uses original ordinal fields and appended value");
    check(raw->new_fields()[0].metadata.contains("keep") && raw->new_fields()[0].nullable == false,
        "untouched fields retain metadata and NULL proof");
    rejects([&] { raw->data_type(); }, "NATIVE_UPDATE_FIELDS_NOT_BOUND");
    auto bound = compiler.bind_update_fields(raw);
    check(bound->resolved() && !bound->foldable() && bound->binding_matches_input() &&
        bound->tree_pattern_bits().contains_pattern(c::TreePattern::UPDATE_FIELDS), "bound permanent update exposes source shape/pattern");
    check(bound->eval_expr() == bound->eval_expr() && planning_cast<const c::If>(bound->eval_expr()),
        "nullable base generates cached source If(IsNull(base), typed NULL, named struct)");
    auto nonnull = planning_cast<const c::AttributeReference>(s->with_nullability(false));
    auto nonnull_update = compiler.bind_update_fields(planning_node<c::UpdateFields>(nonnull, Ops{with("c", number(3))}));
    check(!nonnull_update->nullable() && planning_cast<const c::CreateNamedStruct>(nonnull_update->eval_expr()),
        "nonnull base uses constructor without NULL guard");
    auto replacement = compiler.bind_update_fields(planning_node<c::UpdateFields>(s, Ops{with("A", number(4)), with("c", number(5)), with("a", number(6))}));
    const auto replaced_fields = replacement->new_fields();
    check(replaced_fields.size() == 3 && replaced_fields[0].name == "a" && replaced_fields[0].metadata.empty() &&
        replacement->new_exprs()[0]->semantic_equals(*number(6)) && replaced_fields[2].name == "c",
        "ordered case-insensitive operations replace in place, preserve append order, and reset replaced metadata");
    auto sensitive = compiler.bind_update_fields(planning_node<c::UpdateFields>(s, Ops{with("A", number(3), true)}));
    check(sensitive->new_fields().size() == 3 && sensitive->new_fields()[2].name == "A", "case-sensitive operation appends distinct field");
    auto reordered = compiler.bind_update_fields(planning_node<c::UpdateFields>(s, Ops{drop("a"), with("a", number(3))}));
    check(reordered->new_fields()[0].name == "b" && reordered->new_fields()[1].name == "a", "drop then add moves field to tail");
    check(planning_node<c::UpdateFields>(s, Ops{drop("missing")})->new_fields().size() == 2, "dropping absent name preserves source schema");
    auto all_dropped = planning_node<c::UpdateFields>(s, Ops{drop("a"), drop("b")});
    check(all_dropped->check_input_data_types().message == "CANNOT_DROP_ALL_FIELDS", "cannot drop every field");
    rejects([&] { compiler.bind_update_fields(all_dropped); }, "CANNOT_DROP_ALL_FIELDS");
    auto scalar = planning_node<c::UpdateFields>(number(1), Ops{with("a", number(2))});
    check(scalar->check_input_data_types().message == "UNEXPECTED_INPUT_TYPE", "non-struct input rejects before field computation");
    rejects([&] { with("a", number(1))->data_type(); }, "should not be called");
    rejects([&] { drop("a")->nullable(); }, "should not be called");
    check(!with("a", number(1))->foldable() && !drop("a")->foldable(), "operation nodes remain unevaluable/nonfoldable");
    auto changed = planning_cast<const c::UpdateFields>(bound->with_new_children({s, with("d", value)}));
    check(!changed->binding_matches_input() && !changed->resolved(), "changed output schema invalidates old native proof");
    auto rebound = compiler.bind_update_fields(changed);
    check(rebound->resolved() && rebound->new_fields().back().name == "d", "explicit rebind repairs changed output schema proof");
    rejects([&] { bound->with_new_children({s, number(1)}); }, "StructFieldsOperation");
    auto clone = planning_cast<const c::UpdateFields>(bound->clone());
    check(clone != bound && clone->fast_equals(*bound) && clone->data_type() == bound->data_type(), "clone preserves native type proof and field operations");

    // The same schema can require TUPLE for duplicate or empty logical names.
    auto named = compiler.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{
        planning_node<c::Literal>(d::Value("x")), number(1), planning_node<c::Literal>(d::Value("X")), number(2)}));
    auto duplicate_update = compiler.bind_update_fields(planning_node<c::UpdateFields>(named, Ops{with("x", number(9))}));
    check(d::StructType::IsUnnamed(duplicate_update->data_type()) && duplicate_update->new_fields().size() == 2 &&
        duplicate_update->new_exprs()[0]->semantic_equals(*number(9)) && duplicate_update->new_exprs()[1]->semantic_equals(*number(9)),
        "WithField replaces every matching duplicate field, keeping positions via native TUPLE");
    auto named_update = compiler.bind_update_fields(planning_node<c::UpdateFields>(named, Ops{with("z", number(3))}));
    check(named_update->new_exprs()[0] == named->val_exprs()[0], "CreateNamedStruct base uses direct value expressions");
    auto named_three = compiler.bind_named_struct(planning_node<c::CreateNamedStruct>(c::Expression::Children{
        planning_node<c::Literal>(d::Value("x")), number(1), planning_node<c::Literal>(d::Value("X")), number(2),
        planning_node<c::Literal>(d::Value("z")), number(3)}));
    auto drop_duplicates = compiler.bind_update_fields(planning_node<c::UpdateFields>(named_three, Ops{drop("x")}));
    check(drop_duplicates->new_fields().size() == 1 && drop_duplicates->new_fields()[0].name == "z",
        "DropField removes every matching duplicate and preserves unmatched order");
    auto tuple_native = compiler.compile(duplicate_update);
    d::Value tuple_value;
    connection.context->RunFunctionInTransaction([&] { tuple_value = d::ExpressionExecutor::EvaluateScalar(*connection.context, *tuple_native); });
    check(d::StructValue::GetChildren(tuple_value).size() == 2 && d::StructValue::GetChildren(tuple_value)[0] == d::Value::INTEGER(9) &&
        d::StructValue::GetChildren(tuple_value)[1] == d::Value::INTEGER(9),
        "native repeated logical fields keep actual values by ordinal");
    auto empty_name = compiler.bind_update_fields(planning_node<c::UpdateFields>(s, Ops{with("", number(3))}));
    check(d::StructType::IsUnnamed(empty_name->data_type()) && empty_name->type_annotations()->fields()[2].name.empty(), "empty logical name uses native TUPLE with positional annotations");

    auto nested_type = d::LogicalType::STRUCT({{"outer", type}, {"z", d::LogicalType::INTEGER}});
    Expr nested = planning_node<c::AttributeReference>("nested", nested_type, true, c::Metadata{},
        c::ExprId::new_expr_id(), std::vector<std::string>{}, c::TypeAnnotationsPtr{});
    auto nested_raw = c::UpdateFields::with_field(nested, {"outer", "c"}, number(7));
    auto nested_bound = nested_raw->transform_up([&](const Expr &node) -> std::optional<Expr> {
        if (auto update = planning_cast<const c::UpdateFields>(node)) return compiler.bind_update_fields(update);
        return {};
    });
    check(!nested_bound->type_annotations(), "unknown source annotations do not turn into known-empty logical metadata");
    check(nested_bound->resolved() && d::StructType::GetChildCount(d::StructType::GetChildType(nested_bound->data_type(), 0)) == 3,
        "decoded multipart path constructs nested updates and binds from the bottom up");
    auto unresolved = c::UnresolvedAttribute::quoted("pending");
    auto unresolved_path = c::UpdateFields::drop_field(unresolved, {"outer", "a"});
    auto nested_operation = planning_cast<const c::WithField>(unresolved_path->field_ops()[0]);
    auto nested_unresolved = planning_cast<const c::UpdateFields>(nested_operation->val_expr());
    auto extraction = planning_cast<const c::UnresolvedExtractValue>(nested_unresolved->struct_expr());
    check(!unresolved_path->resolved() && extraction && !extraction->resolved() && !extraction->foldable(),
        "unresolved path retains unresolved field extraction for later Analyzer resolution");
    rejects([&] { extraction->data_type(); }, "unresolved extract value");
    rejects([&] { extraction->nullable(); }, "unresolved extract value");
    rejects([&] { c::UpdateFields::with_field(s, {}, number(1)); }, "nonempty decoded field path");

    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {type, d::LogicalType::INTEGER}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::STRUCT(type, {d::Value::INTEGER(10), d::Value::INTEGER(20)}));
    input.data[0].SetValue(1, d::Value(type));
    input.data[0].SetValue(2, d::Value::STRUCT(type, {d::Value::INTEGER(30), d::Value(d::LogicalType::INTEGER)}));
    input.data[1].SetValue(0, d::Value::INTEGER(3)); input.data[1].SetValue(1, d::Value::INTEGER(4)); input.data[1].SetValue(2, d::Value(d::LogicalType::INTEGER));
    auto execute = [&](const Expr &expression, d::Connection &context) {
        lemo::CatalystExpressionCompiler local(context, c::AttributeSeq({s, value}));
        auto native = local.compile(expression); d::Vector output(expression->data_type());
        context.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*context.context, *native); executor.ExecuteExpression(input, output); });
        std::vector<d::Value> values; for (d::idx_t i = 0; i < input.size(); ++i) values.push_back(output.GetValue(i)); return values;
    };
    auto observed = execute(bound, connection);
    check(observed[1].IsNull() && !observed[0].IsNull() && !observed[2].IsNull(), "nullable source struct stays NULL while NULL field does not nullify container");
    const auto &row0 = d::StructValue::GetChildren(observed[0]), &row2 = d::StructValue::GetChildren(observed[2]);
    check(row0[0] == d::Value::INTEGER(10) && row0[1] == d::Value::INTEGER(20) && row0[2] == d::Value::INTEGER(3) &&
        row2[0] == d::Value::INTEGER(30) && row2[1].IsNull() && row2[2].IsNull(), "native field values/order/NULL are preserved across full batch");
    auto extracted = execute(planning_node<c::GetStructField>(bound, 2), connection);
    check(extracted[0] == d::Value::INTEGER(3) && extracted[1].IsNull() && extracted[2].IsNull(), "updated struct extraction observes guarded NULL semantics");
    auto bad = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")), d::LogicalType::INTEGER));
    auto error_update = compiler.bind_update_fields(planning_node<c::UpdateFields>(s, Ops{with("c", bad)}));
    input.SetChildCardinality(1); input.data[0].SetValue(0, d::Value(type));
    check(execute(error_update, connection)[0].IsNull(), "NULL base skips failing added value through native CASE");
    input.data[0].SetValue(0, d::Value::STRUCT(type, {d::Value::INTEGER(1), d::Value::INTEGER(2)}));
    rejects([&] { execute(error_update, connection); }, "Could not convert");
    d::DuckDB other_database(nullptr); d::Connection other_connection(other_database);
    auto other_values = execute(bound, other_connection);
    const auto expected_other = d::Value::STRUCT(bound->data_type(),
        {d::Value::INTEGER(1), d::Value::INTEGER(2), d::Value::INTEGER(3)});
    check(other_values.size() == 1 && other_values[0] == expected_other,
        "owned schema binding lowers complete independent expected values into a fresh native instance");
}
}
int main() {
    try {
        lemo::execution::PlanningHeapHost host;
        host.invoke([](lemo::execution::PlanningOwnerAccess &) { run(); });
        host.close();
        std::cout << "UpdateFields source field operations and native struct execution passed\n"; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
