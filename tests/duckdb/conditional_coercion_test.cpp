#include "cspark/catalyst/analysis/conditional_type_coercion.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
E lit(d::Value v) { return std::make_shared<Literal>(std::move(v)); }
E integer(int value) { return lit(d::Value::INTEGER(value)); }
E boolean(bool value) { return lit(d::Value::BOOLEAN(value)); }
E real(double value) { return lit(d::Value::DOUBLE(value)); }
E null() { return lit(d::Value(d::LogicalType::SQLNULL)); }
P project(E e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "v")}, std::make_shared<OneRowRelation>()); }
E value(const P &p) { return std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(p)->project_list()[0])->child(); }
d::Value oracle(d::Connection &c, const std::string &sql) {
    auto r = c.Query(sql); check(!r->HasError(), "independent SQL oracle failed"); auto chunk = r->Fetch(); check(chunk && chunk->size() == 1, "oracle cardinality"); return chunk->GetValue(0, 0);
}
bool same(const d::Value &a, const d::Value &b) { return a.type() == b.type() && a.IsNull() == b.IsNull() && (a.IsNull() || a == b); }
class Batch final : public RuleExecutor<LogicalPlan> {
public:
    explicit Batch(CombinedTypeCoercionRule::Rules rules) : rules_(rules.begin(), rules.end()) {}
protected:
    std::string name() const override { return "ConditionalCoercionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Resolution", fixed_point(10, true, "conditionalCoercionTestMaxIterations"), rules_}};
    }
private:
    std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules_;
};
void source_sequence_and_native_results() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(connection);
    auto if_helper = std::make_shared<IfTypeCoercion>(bindings);
    auto case_helper = std::make_shared<CaseWhenTypeCoercion>(bindings);
    auto if_rule = std::make_shared<IfCoercion>(if_helper, true);
    auto case_rule = std::make_shared<CaseWhenCoercion>(case_helper, true);
    Batch batch({case_rule, if_rule});
    auto original = std::make_shared<If>(null(), integer(1), real(2.5));
    auto first = std::dynamic_pointer_cast<const If>(if_helper->apply(original));
    check(first->predicate() == original->predicate() && first->true_value()->data_type() == d::LogicalType::DOUBLE && !first->resolved(), "source first matching case only converts values");
    auto second = std::dynamic_pointer_cast<const If>(if_helper->apply(first));
    check(second->resolved() && second->predicate()->data_type() == d::LogicalType::BOOLEAN && dynamic_cast<const Literal *>(second->predicate().get()), "subsequent source match types literal NULL predicate");
    auto original_plan = project(original);
    auto alias = std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(original_plan)->project_list()[0]);
    const TreeNodeTag<int> tag{"conditional_coercion"}; original_plan->set_tag_value(tag, 9);
    auto result = batch.execute(original_plan);
    check(result->output()[0]->expr_id() == alias->expr_id() && result->get_tag_value(tag) == 9 && value(original_plan) == original, "fresh tree, stable output identity and tags");
    check(same(compiler.evaluate_constant(value(result)), oracle(connection, "SELECT CASE WHEN NULL THEN 1 ELSE 2.5::DOUBLE END")), "multiple source passes reach native CASE");
    check(batch.execute(result)->fast_equals(*result), "conditional coercion fixed point");
    auto predicate = std::make_shared<AttributeReference>("p", d::LogicalType::SQLNULL);
    auto nonliteral = std::dynamic_pointer_cast<const If>(if_helper->apply(std::make_shared<If>(predicate, integer(1), integer(2))));
    auto cast = std::dynamic_pointer_cast<const Cast>(nonliteral->predicate());
    check(cast && cast->child() == predicate && cast->resolved() && cast->data_type() == d::LogicalType::BOOLEAN, "nonliteral NULL predicate keeps its child under native Cast");
    auto numeric_predicate = std::make_shared<If>(integer(1), integer(2), integer(3));
    check(if_helper->apply(numeric_predicate) == numeric_predicate && !numeric_predicate->resolved(), "helper does not invent boolean conversion for nonNULL predicate");
    auto when = std::make_shared<CaseWhen>(CaseWhen::Branches{{boolean(false), integer(1)}, {boolean(true), real(2.5)}});
    auto converted = std::dynamic_pointer_cast<const CaseWhen>(value(case_rule->apply(project(when))));
    check(converted->resolved() && !converted->else_value() && converted->branches()[0].first == when->branches()[0].first && converted->branches()[1].first == when->branches()[1].first, "CASE preserves conditions, order and absent ELSE");
    check(same(compiler.evaluate_constant(converted), oracle(connection, "SELECT CASE WHEN FALSE THEN 1 WHEN TRUE THEN 2.5::DOUBLE END")), "native CASE without ELSE");
    auto no_match = std::make_shared<CaseWhen>(CaseWhen::Branches{{boolean(false), integer(1)}, {boolean(false), real(2.5)}});
    check(compiler.evaluate_constant(value(case_rule->apply(project(no_match)))).IsNull(), "absent ELSE returns typed NULL only at execution");
    auto small = std::make_shared<AttributeReference>("small", d::LogicalType::SMALLINT);
    cspark::CatalystExpressionCompiler column_compiler(connection, AttributeSeq({small}));
    for (int n : {1, 100000}) {
        auto inferred = if_helper->apply(std::make_shared<If>(boolean(true), integer(n), small));
        auto expected = oracle(connection, "SELECT CASE WHEN TRUE THEN " + std::to_string(n) + " ELSE s END FROM (VALUES (2::SMALLINT)) t(s)");
        check(inferred->data_type() == expected.type(), "native integer literal binding determines width");
        auto native = column_compiler.compile(inferred);
        d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::SMALLINT}); input.SetChildCardinality(1); input.data[0].SetValue(0, d::Value::SMALLINT(2));
        d::Vector output(inferred->data_type());
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
        check(same(output.GetValue(0), expected), "literal-aware width cast executes inside native CASE");
    }
    auto decimal = lit(d::Value::DECIMAL(123, 7, 2));
    auto decimal_case = std::make_shared<CaseWhen>(CaseWhen::Branches{{boolean(false), integer(100)}}, decimal);
    auto decimal_result = value(case_rule->apply(project(decimal_case)));
    check(same(compiler.evaluate_constant(decimal_result), oracle(connection, "SELECT CASE WHEN FALSE THEN 100 ELSE 1.23::DECIMAL(7,2) END")), "native decimal CASE type and value, no Spark precision formula");
    auto combination = std::make_shared<If>(boolean(true), boolean(true), integer(3));
    check(same(compiler.evaluate_constant(value(if_rule->apply(project(combination)))), oracle(connection, "SELECT CASE WHEN TRUE THEN TRUE ELSE 3 END")), "DuckDB combination cast differs from function implicit-cast costs");
    auto nested = std::make_shared<If>(boolean(true), when, lit(d::Value::BIGINT(8)));
    CombinedTypeCoercionRule combined({std::make_shared<CaseWhenCoercion>(case_helper), std::make_shared<IfCoercion>(if_helper)});
    check(same(compiler.evaluate_constant(value(combined.apply(project(nested)))), oracle(connection, "SELECT CASE WHEN TRUE THEN CASE WHEN FALSE THEN 1 WHEN TRUE THEN 2.5::DOUBLE END ELSE 8::BIGINT END")), "real Combined consumes child CASE before outer If");
    auto unresolved = project(std::make_shared<If>(boolean(true), std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"}), real(2)));
    check(if_rule->apply(unresolved)->fast_equals(*unresolved), "If children wait before type reads");
    auto pending_case = project(std::make_shared<CaseWhen>(CaseWhen::Branches{{boolean(true), std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"})}}, real(2)));
    check(case_rule->apply(pending_case)->fast_equals(*pending_case), "CaseWhen children wait");
    auto analyzed = project(original); analyzed->set_analyzed(); check(if_rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
}
void branch_errors_and_batches() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto p = std::make_shared<AttributeReference>("p", d::LogicalType::BOOLEAN);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({p}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(connection);
    auto if_helper = std::make_shared<IfTypeCoercion>(bindings);
    auto case_helper = std::make_shared<CaseWhenTypeCoercion>(bindings);
    auto bad = compiler.bind_cast(std::make_shared<Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto unused = value(IfCoercion(if_helper, true).apply(project(std::make_shared<If>(boolean(false), bad, real(2.5)))));
    check(same(compiler.evaluate_constant(unused), oracle(connection, "SELECT CASE WHEN FALSE THEN CAST('bad' AS INTEGER) ELSE 2.5::DOUBLE END")), "unused fallible branch stays lazy");
    auto selected = value(IfCoercion(if_helper, true).apply(project(std::make_shared<If>(boolean(true), bad, real(2.5)))));
    rejects([&] { compiler.evaluate_constant(selected); }, "bad");
    auto branches = std::make_shared<CaseWhen>(CaseWhen::Branches{{p, integer(1)}, {boolean(true), real(2.5)}}, real(8.5));
    auto expression = value(CaseWhenCoercion(case_helper, true).apply(project(branches)));
    auto native = compiler.compile(expression);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN}); input.SetChildCardinality(4);
    input.data[0].SetValue(0, d::Value::BOOLEAN(true)); input.data[0].SetValue(1, d::Value::BOOLEAN(false)); input.data[0].SetValue(2, d::Value(d::LogicalType::BOOLEAN)); input.data[0].SetValue(3, d::Value::BOOLEAN(true));
    d::Vector output(d::LogicalType::DOUBLE);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    check(output.GetValue(0) == d::Value::DOUBLE(1) && output.GetValue(1) == d::Value::DOUBLE(2.5) && output.GetValue(2) == d::Value::DOUBLE(2.5) && output.GetValue(3) == d::Value::DOUBLE(1), "native selection, overlapping conditions, NULL predicate and duplicates");
    E description;
    { d::DuckDB old(nullptr); d::Connection c(old); auto b = cspark::native_conditional_type_coercion_bindings(c); description = value(IfCoercion(std::make_shared<IfTypeCoercion>(b), true).apply(project(std::make_shared<If>(boolean(true), integer(1), real(2))))); }
    check(same(compiler.evaluate_constant(description), oracle(connection, "SELECT 1::DOUBLE")), "only the native descriptor crosses producer lifetime");
}
// Metadata only: no C++ evaluator. This node has no qualified native probe.
class UnknownIntegralBinding final : public LeafExpression {
public:
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "UnknownIntegralBindingFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<UnknownIntegralBinding>(); }
};
void literal_probe_boundaries() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto small = std::make_shared<AttributeReference>("s", d::LogicalType::SMALLINT);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({small}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(connection);
    IfTypeCoercion helper(bindings);
    auto identity_cast = compiler.bind_cast(std::make_shared<Cast>(integer(1), d::LogicalType::INTEGER));
    check(identity_cast->native_binding()->identity, "fixture has type-only cast identity");
    auto cast_result = helper.apply(std::make_shared<If>(boolean(true), identity_cast, small));
    check(cast_result->data_type() == oracle(connection, "SELECT CASE WHEN TRUE THEN CAST(1 AS INTEGER) ELSE s END FROM (VALUES (2::SMALLINT)) t(s)").type(), "identity Cast keeps its native nonliteral binding class");
    auto positive = std::make_shared<UnaryPositive>(integer(1));
    auto positive_result = helper.apply(std::make_shared<If>(boolean(true), positive, small));
    check(positive_result->data_type() == d::LogicalType::SMALLINT, "UnaryPositive delegates literal binding to its replacement");
    auto function = cspark::bind_native_scalar_function(connection, "main", "cast_to_type", {AnnotatedType(d::LogicalType::INTEGER), AnnotatedType(d::LogicalType::INTEGER)});
    auto definition = cspark::restore_native_scalar_function(connection, *function);
    check(dynamic_cast<const d::BoundReferenceExpression *>(definition.get()) && dynamic_cast<const d::BoundReferenceExpression *>(definition.get())->Index() == 0, "native fixture returns root argument slot");
    auto call = std::make_shared<ApplyFunctionExpression>(function, Expression::Children{integer(1), integer(0)});
    auto actual_operand = compiler.compile(call);
    // Independent probe oracle: inspect what the actual compiler produced,
    // rather than the planning provider's inferred root/slot classification.
    d::LogicalType expected;
    connection.context->RunFunctionInTransaction([&] {
        check(d::LogicalType::TryGetMaxLogicalType(*connection.context, d::LogicalType::SMALLINT,
              d::ExpressionBinder::GetExpressionReturnType(*actual_operand), expected), "actual native operand has a common type");
        expected = d::LogicalType::NormalizeType(expected);
    });
    auto slot_result = helper.apply(std::make_shared<If>(boolean(true), call, small));
    check(slot_result->data_type() == expected && expected == d::LogicalType::SMALLINT, "Apply root slot preserves actual argument literal binding");
    rejects([&] { helper.apply(std::make_shared<If>(boolean(true), std::make_shared<UnknownIntegralBinding>(), small)); }, "literal-sensitive binding probe");
}
void qualification_and_service_contracts() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(connection);
    auto if_helper = std::make_shared<IfTypeCoercion>(bindings);
    auto case_helper = std::make_shared<CaseWhenTypeCoercion>(bindings);
    auto incompatible = std::make_shared<If>(boolean(true), lit(oracle(connection, "SELECT DATE '2021-01-01'")), integer(1));
    check(if_helper->apply(incompatible) == incompatible, "native no-common-type remains unchanged");
    auto mixed_string = std::make_shared<If>(boolean(true), lit(d::Value("1")), real(2));
    check(same(compiler.evaluate_constant(if_helper->apply(mixed_string)), oracle(connection, "SELECT CASE WHEN TRUE THEN '1' ELSE 2::DOUBLE END")), "native string-literal binding context");
    auto node = std::make_shared<If>(null(), integer(1), real(2));
    rejects([&] { IfTypeCoercion().apply(node); }, "service unavailable");
    auto none = bindings;
    none.wider_two = [](const E &, const E &) -> std::optional<AnnotatedType> { return {}; };
    check(IfTypeCoercion(none).apply(node) == node, "source None does not fall through to NULL predicate rewrite");
    auto invalid = bindings;
    invalid.wider_two = [](const E &, const E &) -> std::optional<AnnotatedType> { return AnnotatedType(d::LogicalType()); };
    rejects([&] { IfTypeCoercion(invalid).apply(node); }, "incomplete");
    auto failed = bindings;
    failed.wider_common = [](const Expression::Children &, bool) -> std::optional<AnnotatedType> { throw std::runtime_error("conditional native failure"); };
    rejects([&] { CaseWhenTypeCoercion(failed).apply(std::make_shared<CaseWhen>(CaseWhen::Branches{{boolean(true), integer(1)}}, real(2))); }, "conditional native failure");
    auto wrong = bindings;
    wrong.cast = [&compiler](E e, d::LogicalType t) { return compiler.bind_cast(std::make_shared<Cast>(std::move(e), std::move(t), CastMode::Try)); };
    rejects([&] { IfTypeCoercion(wrong).apply(node); }, "incompatible");
    auto transform = IfCoercion(if_helper).transform(); check((*transform(node))->children()[0] == node->predicate(), "captured helper outlives temporary rule");
    rejects([&] { (void)RuleIdCollection().get_rule_id(IfCoercion(if_helper).rule_name()); }, "not registered");
    rejects([&] { (void)RuleIdCollection().get_rule_id(CaseWhenCoercion(case_helper).rule_name()); }, "not registered");
    auto schema = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    auto a = TypeAnnotations::struct_type(schema, {{"x", d::LogicalType::INTEGER, true, MetadataBuilder().put("m", int64_t(1)).build(), {}}});
    auto b = TypeAnnotations::struct_type(schema, {{"x", d::LogicalType::INTEGER, false, MetadataBuilder().put("m", int64_t(2)).build(), {}}});
    auto left = std::make_shared<AttributeReference>("a", schema, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, a);
    auto right = std::make_shared<AttributeReference>("b", schema, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, b);
    auto same_shape = std::make_shared<If>(boolean(true), left, right);
    check(IfTypeCoercion().apply(same_shape) == same_shape, "sameType ignores nullability and metadata without querying a common type");
}
}
int main() {
    try { source_sequence_and_native_results(); branch_errors_and_batches(); literal_probe_boundaries(); qualification_and_service_contracts(); std::cout << "conditional coercion source contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
