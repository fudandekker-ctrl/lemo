#include "cspark/catalyst/analysis/resolve_lambda_variables.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> AnalysisException failure(Function function, const std::string &condition) {
    try { function(); } catch (const AnalysisException &error) { check(error.condition == condition, "unexpected analysis condition"); return error; }
    throw std::runtime_error("expected lambda analysis error");
}
auto variable(std::string name) { return std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{std::move(name)}); }
auto lambda(std::string name) { auto arg = variable(std::move(name)); return std::make_shared<LambdaFunction>(arg, LambdaFunction::Arguments{arg}); }
class Resolution final : public RuleExecutor<LogicalPlan> {
public:
    explicit Resolution(std::shared_ptr<const ResolveLambdaVariables> rule) : rule_(std::move(rule)) {}
    std::string name() const override { return "LambdaResolutionFixture"; }
protected:
    std::vector<Batch> batches() const override { return {{"ResolutionFixture", fixed_point(10, true), {rule_}}}; }
private:
    const std::shared_ptr<const ResolveLambdaVariables> rule_;
};
void run() {
    auto values = std::make_shared<AttributeReference>("values", d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto key = std::make_shared<AttributeReference>("key", d::LogicalType::INTEGER);
    auto nested_values = std::make_shared<AttributeReference>("nested", d::LogicalType::LIST(d::LogicalType::LIST(d::LogicalType::INTEGER)));
    auto struct_type = d::LogicalType::STRUCT({{"value", d::LogicalType::INTEGER}});
    auto struct_values = std::make_shared<AttributeReference>("structs", d::LogicalType::LIST(struct_type));
    auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{values, key, nested_values, struct_values});
    const auto plan = [&](Expression::Ptr expression) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(expression), "result")}, data); };
    const auto expression = [](LogicalPlan::Ptr p) { return std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(p)->project_list()[0])->child(); };
    auto rule = std::make_shared<ResolveLambdaVariables>();
    Resolution executor(rule);
    auto simple = std::make_shared<ArrayTransform>(values, lambda("x"));
    auto bound = std::dynamic_pointer_cast<const ArrayTransform>(expression(executor.execute(plan(simple))));
    check(bound->resolved() && bound->element_variable()->data_type() == d::LogicalType::INTEGER &&
        std::dynamic_pointer_cast<const LambdaFunction>(bound->function())->function() == bound->element_variable(), "source simple case binds actual typed parameter and body identity");
    auto simple_plan = plan(bound); check(rule->apply(simple_plan) == simple_plan, "already resolved expression returns identity");
    auto inner = std::make_shared<ArrayTransform>(variable("x"), lambda("x"));
    auto outer_arg = variable("x");
    auto outer = std::make_shared<ArrayTransform>(nested_values, std::make_shared<LambdaFunction>(inner, LambdaFunction::Arguments{outer_arg}));
    auto first = std::dynamic_pointer_cast<const ArrayTransform>(expression(rule->apply(plan(outer))));
    auto first_inner = std::dynamic_pointer_cast<const ArrayTransform>(std::dynamic_pointer_cast<const LambdaFunction>(first->function())->function());
    check(first_inner->arguments_resolved() && !first_inner->resolved(), "source guard is not re-run immediately after resolving nested argument");
    auto resolved_outer = std::dynamic_pointer_cast<const ArrayTransform>(expression(executor.execute(plan(outer))));
    auto resolved_inner = std::dynamic_pointer_cast<const ArrayTransform>(std::dynamic_pointer_cast<const LambdaFunction>(resolved_outer->function())->function());
    check(resolved_outer->resolved() && resolved_inner->element_variable()->expr_id() != resolved_outer->element_variable()->expr_id() &&
        resolved_inner->argument() == resolved_outer->element_variable() &&
        std::dynamic_pointer_cast<const LambdaFunction>(resolved_inner->function())->function() == resolved_inner->element_variable(), "nested shadowing with distinct expression identities converges through RuleExecutor");
    auto capture = std::make_shared<ArrayTransform>(values, key);
    auto captured = std::dynamic_pointer_cast<const ArrayTransform>(expression(executor.execute(plan(capture))));
    auto hidden = std::dynamic_pointer_cast<const LambdaFunction>(captured->function());
    check(hidden->hidden() && hidden->arguments()[0]->name() == "col0" && hidden->function() == key, "source independent body receives hidden parameters");
    auto col0 = variable("col0");
    auto hidden_inner = std::make_shared<ArrayTransform>(variable("col0"), variable("col0"));
    auto hidden_outer = std::make_shared<ArrayTransform>(nested_values, std::make_shared<LambdaFunction>(hidden_inner, LambdaFunction::Arguments{col0}));
    auto bound_hidden_outer = std::dynamic_pointer_cast<const ArrayTransform>(expression(executor.execute(plan(hidden_outer))));
    auto bound_hidden_inner = std::dynamic_pointer_cast<const ArrayTransform>(std::dynamic_pointer_cast<const LambdaFunction>(bound_hidden_outer->function())->function());
    check(std::dynamic_pointer_cast<const LambdaFunction>(bound_hidden_inner->function())->function() == bound_hidden_outer->element_variable(), "hidden col0 does not hide a same-named outer lexical binding");
    auto missing_lambda = std::make_shared<LambdaFunction>(variable("outside"), LambdaFunction::Arguments{variable("x")});
    auto missing = std::dynamic_pointer_cast<const ArrayTransform>(expression(rule->apply(plan(std::make_shared<ArrayTransform>(values, missing_lambda)))));
    check(std::dynamic_pointer_cast<const UnresolvedAttribute>(std::dynamic_pointer_cast<const LambdaFunction>(missing->function())->function())->name_parts() == std::vector<std::string>{"outside"}, "unmatched variable returns to ordinary attribute resolution");
    auto dangling = lambda("dangling"); auto dangling_plan = plan(dangling);
    check(rule->apply(dangling_plan) == dangling_plan, "unbound dangling lambda is not resolved or renamed");
    Origin origin; origin.line = 17;
    auto too_many = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<LambdaFunction>(variable("x"), LambdaFunction::Arguments{variable("x"), variable("y"), variable("z")}); });
    auto mismatch = failure([&] { rule->apply(plan(std::make_shared<ArrayTransform>(values, too_many))); }, "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH");
    check(mismatch.sql_state == "42K0D" && mismatch.parameters.at("expectedNumArgs") == "3" && mismatch.parameters.at("actualNumArgs") == "1" && mismatch.origin.line == 17, "source arity parameters and Origin");
    auto duplicate = std::make_shared<LambdaFunction>(variable("x"), LambdaFunction::Arguments{variable("x"), variable("X")});
    auto duplicate_plan = plan(std::make_shared<ArrayTransform>(values, duplicate));
    auto error = failure([&] { rule->apply(duplicate_plan); }, "INVALID_LAMBDA_FUNCTION_CALL.DUPLICATE_ARG_NAMES");
    check(error.parameters.at("args") == "`x`, `x`" && error.parameters.at("caseSensitiveConfig") == "\"spark.sql.caseSensitive\"", "source duplicate-name diagnostics");
    ResolveLambdaVariables sensitive({true, false});
    check(sensitive.apply(duplicate_plan)->resolved(), "case-sensitive configuration distinguishes x from X");
    auto field = std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"X", "VALUE"});
    auto struct_lambda = std::make_shared<LambdaFunction>(field, LambdaFunction::Arguments{variable("x")});
    auto struct_result = std::dynamic_pointer_cast<const ArrayTransform>(expression(executor.execute(plan(std::make_shared<ArrayTransform>(struct_values, struct_lambda)))));
    auto extracted = std::dynamic_pointer_cast<const GetStructField>(std::dynamic_pointer_cast<const LambdaFunction>(struct_result->function())->function());
    check(extracted && extracted->ordinal() == 0 && extracted->child() == struct_result->element_variable(), "nested fields use actual ExtractValue with configured resolver");
    auto case_body = std::make_shared<LambdaFunction>(variable("X"), LambdaFunction::Arguments{variable("x")});
    auto case_result = std::dynamic_pointer_cast<const ArrayTransform>(expression(sensitive.apply(plan(std::make_shared<ArrayTransform>(values, case_body)))));
    check(std::dynamic_pointer_cast<const UnresolvedAttribute>(std::dynamic_pointer_cast<const LambdaFunction>(case_result->function())->function()) != nullptr, "case-sensitive miss becomes ordinary attribute");
    auto hidden_unbound = std::make_shared<LambdaFunction>(variable("x"), LambdaFunction::Arguments{variable("x")}, true);
    auto hidden_rebound = std::dynamic_pointer_cast<const ArrayTransform>(expression(rule->apply(plan(std::make_shared<ArrayTransform>(values, hidden_unbound)))));
    check(!std::dynamic_pointer_cast<const LambdaFunction>(hidden_rebound->function())->hidden(), "source reconstruction of an unbound named lambda uses default hidden=false");
    auto typed_first = std::make_shared<NamedLambdaVariable>("same", d::LogicalType::INTEGER, true);
    auto typed_last = std::make_shared<NamedLambdaVariable>("same", d::LogicalType::INTEGER, true);
    auto typed_lambda = std::make_shared<LambdaFunction>(variable("same"), LambdaFunction::Arguments{typed_first, typed_last});
    auto typed_result = std::dynamic_pointer_cast<const ArrayTransform>(expression(rule->apply(plan(std::make_shared<ArrayTransform>(values, typed_lambda)))));
    auto typed_function = std::dynamic_pointer_cast<const LambdaFunction>(typed_result->function());
    check(typed_function->arguments()[0] == typed_first && typed_function->arguments()[1] == typed_last && typed_function->function() == typed_last,
        "already-bound parameters are trusted; no duplicate revalidation or new identities");
    auto unicode_lambda = std::make_shared<LambdaFunction>(variable("Ä"), LambdaFunction::Arguments{variable("Ä"), variable("ä")});
    check(rule->apply(plan(std::make_shared<ArrayTransform>(values, unicode_lambda)))->resolved(), "native identifier case policy does not apply JVM locale folding to UTF-8 bytes");
    auto wrong_type = std::make_shared<ArrayTransform>(key, lambda("x")); auto wrong_plan = plan(wrong_type);
    check(rule->apply(wrong_plan) == wrong_plan, "argument type failure defers binding without reading lambda variable types");
    auto subquery_plan = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::make_shared<Literal>(d::Value(1)), "one")}, std::make_shared<OneRowRelation>());
    auto subquery = std::make_shared<ScalarSubquery>(subquery_plan);
    auto subquery_expression = std::make_shared<ArrayTransform>(values, subquery);
    auto subquery_error = failure([&] { rule->apply(plan(subquery_expression)); }, "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION");
    check(subquery_error.sql_state == "0A000", "source default subquery gate and SQLSTATE");
    ResolveLambdaVariables allow({false, true});
    check(allow.apply(plan(subquery_expression))->resolved(), "explicit legacy subquery option bypasses gate without executing query");
    auto dangling_subquery = std::make_shared<LambdaFunction>(subquery, LambdaFunction::Arguments{variable("x")});
    failure([&] { rule->apply(plan(dangling_subquery)); }, "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION");
    auto already_bound = std::make_shared<ArrayTransform>(values, std::make_shared<LambdaFunction>(subquery, LambdaFunction::Arguments{std::make_shared<NamedLambdaVariable>("x", d::LogicalType::INTEGER, true)}));
    auto already_plan = plan(already_bound);
    check(rule->apply(already_plan) == already_plan, "source resolved-expression branch precedes subquery check");
    auto analyzed = plan(simple); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
}
}
int main() {
    try { run(); std::cout << "Lambda variable resolution contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
