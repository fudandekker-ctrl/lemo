#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/resolve_lambda_variables.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>
#include <utility>

namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> AnalysisException failure(Function function, const std::string &condition) {
    try { function(); } catch (const AnalysisException &error) { check(error.condition == condition, "unexpected analysis condition"); return error; }
    throw std::runtime_error("expected lambda analysis error");
}
auto variable(std::string name) { return make_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{std::move(name)}); }
auto lambda(std::string name) { auto arg = variable(std::move(name)); return make_node<LambdaFunction>(arg, LambdaFunction::Arguments{arg}); }
class Resolution final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const ResolveLambdaVariables>> fields;};friend struct lemo::catalyst::NodeFactory<Resolution>;static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const ResolveLambdaVariables> rule){return {{access.member(rule)}};}
public:
    Resolution(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
    std::string name()const override{return "LambdaResolutionFixture";}
protected:std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"ResolutionFixture",fixed_point(10,true),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const ResolveLambdaVariables>> fields_;
};
void run() {
    auto values = make_node<AttributeReference>("values", d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto key = make_node<AttributeReference>("key", d::LogicalType::INTEGER);
    auto nested_values = make_node<AttributeReference>("nested", d::LogicalType::LIST(d::LogicalType::LIST(d::LogicalType::INTEGER)));
    auto struct_type = d::LogicalType::STRUCT({{"value", d::LogicalType::INTEGER}});
    auto struct_values = make_node<AttributeReference>("structs", d::LogicalType::LIST(struct_type));
    auto data = make_node<LocalRelation>(LogicalPlan::Attributes{values, key, nested_values, struct_values});
    const auto plan = [&](Expression::Ptr expression) { return make_node<Project>(Project::ProjectList{make_node<Alias>(std::move(expression), "result")}, data); };
    const auto expression = [](LogicalPlan::Ptr p) { return CurrentAccess::get().cast<const Alias>(CurrentAccess::get().cast<const Project>(p)->project_list()[0])->child(); };
    auto rule = make_node<ResolveLambdaVariables>();
    auto executor=make_node<Resolution>(rule);
    auto simple = make_node<ArrayTransform>(values, lambda("x"));
    auto bound = CurrentAccess::get().cast<const ArrayTransform>(expression(executor->execute(plan(simple))));
    check(bound->resolved() && bound->element_variable()->data_type() == d::LogicalType::INTEGER &&
        CurrentAccess::get().cast<const LambdaFunction>(bound->function())->function() == bound->element_variable(), "source simple case binds actual typed parameter and body identity");
    auto simple_plan = plan(bound); check(rule->apply(simple_plan) == simple_plan, "already resolved expression returns identity");
    auto inner = make_node<ArrayTransform>(variable("x"), lambda("x"));
    auto outer_arg = variable("x");
    auto outer = make_node<ArrayTransform>(nested_values, make_node<LambdaFunction>(inner, LambdaFunction::Arguments{outer_arg}));
    auto first = CurrentAccess::get().cast<const ArrayTransform>(expression(rule->apply(plan(outer))));
    auto first_inner = CurrentAccess::get().cast<const ArrayTransform>(CurrentAccess::get().cast<const LambdaFunction>(first->function())->function());
    check(first_inner->arguments_resolved() && !first_inner->resolved(), "source guard is not re-run immediately after resolving nested argument");
    auto resolved_outer = CurrentAccess::get().cast<const ArrayTransform>(expression(executor->execute(plan(outer))));
    auto resolved_inner = CurrentAccess::get().cast<const ArrayTransform>(CurrentAccess::get().cast<const LambdaFunction>(resolved_outer->function())->function());
    check(resolved_outer->resolved() && resolved_inner->element_variable()->expr_id() != resolved_outer->element_variable()->expr_id() &&
        resolved_inner->argument() == resolved_outer->element_variable() &&
        CurrentAccess::get().cast<const LambdaFunction>(resolved_inner->function())->function() == resolved_inner->element_variable(), "nested shadowing with distinct expression identities converges through RuleExecutor");
    auto capture = make_node<ArrayTransform>(values, key);
    auto captured = CurrentAccess::get().cast<const ArrayTransform>(expression(executor->execute(plan(capture))));
    auto hidden = CurrentAccess::get().cast<const LambdaFunction>(captured->function());
    check(hidden->hidden() && hidden->arguments()[0]->name() == "col0" && hidden->function() == key, "source independent body receives hidden parameters");
    auto col0 = variable("col0");
    auto hidden_inner = make_node<ArrayTransform>(variable("col0"), variable("col0"));
    auto hidden_outer = make_node<ArrayTransform>(nested_values, make_node<LambdaFunction>(hidden_inner, LambdaFunction::Arguments{col0}));
    auto bound_hidden_outer = CurrentAccess::get().cast<const ArrayTransform>(expression(executor->execute(plan(hidden_outer))));
    auto bound_hidden_inner = CurrentAccess::get().cast<const ArrayTransform>(CurrentAccess::get().cast<const LambdaFunction>(bound_hidden_outer->function())->function());
    check(CurrentAccess::get().cast<const LambdaFunction>(bound_hidden_inner->function())->function() == bound_hidden_outer->element_variable(), "hidden col0 does not hide a same-named outer lexical binding");
    auto missing_lambda = make_node<LambdaFunction>(variable("outside"), LambdaFunction::Arguments{variable("x")});
    auto missing = CurrentAccess::get().cast<const ArrayTransform>(expression(rule->apply(plan(make_node<ArrayTransform>(values, missing_lambda)))));
    check(CurrentAccess::get().cast<const UnresolvedAttribute>(CurrentAccess::get().cast<const LambdaFunction>(missing->function())->function())->name_parts() == std::vector<std::string>{"outside"}, "unmatched variable returns to ordinary attribute resolution");
    auto dangling = lambda("dangling"); auto dangling_plan = plan(dangling);
    check(rule->apply(dangling_plan) == dangling_plan, "unbound dangling lambda is not resolved or renamed");
    Origin origin; origin.line = 17;
    auto too_many = CurrentOrigin::with_origin(origin, [&] { return make_node<LambdaFunction>(variable("x"), LambdaFunction::Arguments{variable("x"), variable("y"), variable("z")}); });
    auto mismatch = failure([&] { rule->apply(plan(make_node<ArrayTransform>(values, too_many))); }, "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH");
    check(mismatch.sql_state == "42K0D" && mismatch.parameters.at("expectedNumArgs") == "3" && mismatch.parameters.at("actualNumArgs") == "1" && mismatch.origin.line == 17, "source arity parameters and Origin");
    auto duplicate = make_node<LambdaFunction>(variable("x"), LambdaFunction::Arguments{variable("x"), variable("X")});
    auto duplicate_plan = plan(make_node<ArrayTransform>(values, duplicate));
    auto error = failure([&] { rule->apply(duplicate_plan); }, "INVALID_LAMBDA_FUNCTION_CALL.DUPLICATE_ARG_NAMES");
    check(error.parameters.at("args") == "`x`, `x`" && error.parameters.at("caseSensitiveConfig") == "\"spark.sql.caseSensitive\"", "source duplicate-name diagnostics");
    auto sensitive=make_node<ResolveLambdaVariables>(ResolveLambdaVariables::Options{true,false});
    check(sensitive->apply(duplicate_plan)->resolved(), "case-sensitive configuration distinguishes x from X");
    auto field = make_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"X", "VALUE"});
    auto struct_lambda = make_node<LambdaFunction>(field, LambdaFunction::Arguments{variable("x")});
    auto struct_result = CurrentAccess::get().cast<const ArrayTransform>(expression(executor->execute(plan(make_node<ArrayTransform>(struct_values, struct_lambda)))));
    auto extracted = CurrentAccess::get().cast<const GetStructField>(CurrentAccess::get().cast<const LambdaFunction>(struct_result->function())->function());
    check(extracted && extracted->ordinal() == 0 && extracted->child() == struct_result->element_variable(), "nested fields use actual ExtractValue with configured resolver");
    auto case_body = make_node<LambdaFunction>(variable("X"), LambdaFunction::Arguments{variable("x")});
    auto case_result = CurrentAccess::get().cast<const ArrayTransform>(expression(sensitive->apply(plan(make_node<ArrayTransform>(values, case_body)))));
    check(CurrentAccess::get().cast<const UnresolvedAttribute>(CurrentAccess::get().cast<const LambdaFunction>(case_result->function())->function()) != nullptr, "case-sensitive miss becomes ordinary attribute");
    auto hidden_unbound = make_node<LambdaFunction>(variable("x"), LambdaFunction::Arguments{variable("x")}, true);
    auto hidden_rebound = CurrentAccess::get().cast<const ArrayTransform>(expression(rule->apply(plan(make_node<ArrayTransform>(values, hidden_unbound)))));
    check(!CurrentAccess::get().cast<const LambdaFunction>(hidden_rebound->function())->hidden(), "source reconstruction of an unbound named lambda uses default hidden=false");
    auto typed_first = make_node<NamedLambdaVariable>("same", d::LogicalType::INTEGER, true);
    auto typed_last = make_node<NamedLambdaVariable>("same", d::LogicalType::INTEGER, true);
    auto typed_lambda = make_node<LambdaFunction>(variable("same"), LambdaFunction::Arguments{typed_first, typed_last});
    auto typed_result = CurrentAccess::get().cast<const ArrayTransform>(expression(rule->apply(plan(make_node<ArrayTransform>(values, typed_lambda)))));
    auto typed_function = CurrentAccess::get().cast<const LambdaFunction>(typed_result->function());
    check(typed_function->arguments()[0] == typed_first && typed_function->arguments()[1] == typed_last && typed_function->function() == typed_last,
        "already-bound parameters are trusted; no duplicate revalidation or new identities");
    auto unicode_lambda = make_node<LambdaFunction>(variable("Ä"), LambdaFunction::Arguments{variable("Ä"), variable("ä")});
    check(rule->apply(plan(make_node<ArrayTransform>(values, unicode_lambda)))->resolved(), "native identifier case policy does not apply JVM locale folding to UTF-8 bytes");
    auto wrong_type = make_node<ArrayTransform>(key, lambda("x")); auto wrong_plan = plan(wrong_type);
    check(rule->apply(wrong_plan) == wrong_plan, "argument type failure defers binding without reading lambda variable types");
    auto subquery_plan = make_node<Project>(Project::ProjectList{make_node<Alias>(make_node<Literal>(d::Value(1)), "one")}, make_node<OneRowRelation>());
    auto subquery = make_node<ScalarSubquery>(subquery_plan);
    auto subquery_expression = make_node<ArrayTransform>(values, subquery);
    auto subquery_error = failure([&] { rule->apply(plan(subquery_expression)); }, "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION");
    check(subquery_error.sql_state == "0A000", "source default subquery gate and SQLSTATE");
    auto allow=make_node<ResolveLambdaVariables>(ResolveLambdaVariables::Options{false,true});
    check(allow->apply(plan(subquery_expression))->resolved(), "explicit legacy subquery option bypasses gate without executing query");
    auto dangling_subquery = make_node<LambdaFunction>(subquery, LambdaFunction::Arguments{variable("x")});
    failure([&] { rule->apply(plan(dangling_subquery)); }, "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION");
    auto already_bound = make_node<ArrayTransform>(values, make_node<LambdaFunction>(subquery, LambdaFunction::Arguments{make_node<NamedLambdaVariable>("x", d::LogicalType::INTEGER, true)}));
    auto already_plan = plan(already_bound);
    check(rule->apply(already_plan) == already_plan, "source resolved-expression branch precedes subquery check");
    auto analyzed = plan(simple); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
}
}

static int run_contract() {
    try {lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){run();}); std::cout << "Lambda variable resolution contracts passed\n"; return 0; }
    catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveLambdaVariables, LambdaVariablesAndLexicalBinding) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
