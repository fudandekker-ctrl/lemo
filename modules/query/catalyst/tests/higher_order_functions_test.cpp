#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Access = lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected higher-order contract rejection");
}
// Structural binder fixture, not ResolveLambdaVariables or a value evaluator.
lemo::execution::PlanningBorrow<const LambdaFunction> bind_fixture(const Expression::Ptr &expression, const HigherOrderFunction::ArgumentTypes &types) {
    auto lambda = planning_cast<const LambdaFunction>(expression);
    if (lambda && lambda->arguments().size() != types.size()) throw std::invalid_argument("fixture argument count mismatch");
    LambdaFunction::Arguments arguments;
    for (size_t i = 0; i < types.size(); ++i)
        arguments.push_back(planning_node<NamedLambdaVariable>(lambda ? lambda->arguments()[i]->name() : "hidden",
            types[i].first.native_type, types[i].second, ExprId::new_expr_id(), planning_node<LambdaVariableIdentity>(), types[i].first.annotations));
    auto body = lambda ? lambda->function() : expression;
    body = body->transform_up([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (auto variable = planning_cast<const UnresolvedNamedLambdaVariable>(e))
            for (const auto &argument : arguments) if (variable->name() == argument->name()) return argument;
        return {};
    });
    return planning_node<LambdaFunction>(std::move(body), std::move(arguments), lambda ? lambda->hidden() : true);
}
void run() {
    const auto list = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto facts = TypeAnnotations::collection(list, false, {});
    auto array = planning_node<AttributeReference>("a", list, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    auto variable = planning_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"x"});
    auto pending_lambda = planning_node<LambdaFunction>(variable, LambdaFunction::Arguments{variable});
    Origin origin; origin.line = 7;
    auto pending = CurrentOrigin::with_origin(origin, [&] { return planning_node<ArrayTransform>(array, pending_lambda); });
    const TreeNodeTag<std::string> tag{"higher-order-test"}; pending->set_tag_value(tag, std::string("preserve"));
    check(pending->arguments_resolved() && !pending->resolved() && !pending->nullable(), "argument readiness and outer nullability are independent of unresolved lambda");
    check(pending->check_argument_data_types().is_success() && pending->input_types().size() == 2 && pending->tree_pattern_bits().contains_pattern(TreePattern::HIGH_ORDER_FUNCTION), "source type/pattern descriptions");
    bool called = false;
    auto bound = planning_cast<const ArrayTransform>(pending->bind([&](const Expression::Ptr &function, const HigherOrderFunction::ArgumentTypes &types) {
        called = true;
        check(types.size() == 1 && types[0].first.native_type == d::LogicalType::INTEGER && !types[0].second && CurrentOrigin::get().line == 7, "native element facts and origin passed to binder");
        return bind_fixture(function, types);
    }));
    check(called && bound->resolved() && bound->origin().line == 7 && bound->get_tag_value(tag) == "preserve", "binding preserves origin/tags and produces actual ArrayTransform");
    check(bound->data_type() == list && !*bound->type_annotations()->contains_null() && !bound->index_variable() && bound->element_variable()->nullable() == false, "single-parameter result schema and source variable getters");
    check(bound->references().size() == 1 && bound->references().contains(*array), "local lambda variable does not escape as plan input");
    auto unknown_array = planning_node<AttributeReference>("unknown", list, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotationsPtr{});
    auto unknown_transform = planning_node<ArrayTransform>(unknown_array, pending_lambda);
    auto unknown_bound = planning_cast<const ArrayTransform>(unknown_transform->bind(bind_fixture));
    check(unknown_bound->nullable() && unknown_bound->element_variable()->nullable() && *unknown_bound->type_annotations()->contains_null(), "unknown element NULL fact stays conservative");
    auto index = planning_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"i"});
    auto indexed_lambda = planning_node<LambdaFunction>(index, LambdaFunction::Arguments{variable, index});
    auto indexed = planning_cast<const ArrayTransform>(planning_node<ArrayTransform>(array, indexed_lambda)->bind(bind_fixture));
    check(indexed->index_variable() && indexed->index_variable()->data_type() == d::LogicalType::INTEGER && !indexed->index_variable()->nullable(), "second source parameter is nonnullable native INTEGER");
    auto literal = planning_node<Literal>(d::Value(1));
    auto hidden = planning_cast<const ArrayTransform>(planning_node<ArrayTransform>(array, literal)->bind(bind_fixture));
    check(planning_cast<const LambdaFunction>(hidden->function())->hidden() && hidden->function_for_eval() == literal, "independent expression may be wrapped in hidden lambda by binder");
    auto invalid = planning_node<ArrayTransform>(literal, planning_node<LambdaFunction>(literal, LambdaFunction::Arguments{}));
    check(invalid->resolved() && invalid->check_argument_data_types().is_failure(), "source resolved predicate does not replace argument type checking");
    rejects([&] { invalid->bind(bind_fixture); });
    rejects([&] { pending->bind({}); });
    rejects([&] { pending->bind([](const Expression::Ptr &, const HigherOrderFunction::ArgumentTypes &) -> lemo::execution::PlanningBorrow<const LambdaFunction> { return {}; }); });
    auto too_many = planning_node<LambdaFunction>(variable, LambdaFunction::Arguments{variable, index, variable});
    bool one_parameter = false;
    rejects([&] { planning_node<ArrayTransform>(array, too_many)->bind([&](const Expression::Ptr &e, const HigherOrderFunction::ArgumentTypes &types) {
        one_parameter = types.size() == 1; return bind_fixture(e, types);
    }); });
    check(one_parameter, "only two-argument lambda selects index binding; other arities delegated to binder validation");
    auto fixed = planning_node<AttributeReference>("fixed", d::LogicalType::ARRAY(d::LogicalType::INTEGER, 3));
    auto fixed_bound = planning_node<ArrayTransform>(fixed, pending_lambda)->bind(bind_fixture);
    check(fixed_bound->resolved() && fixed_bound->data_type() == list, "native fixed ARRAY is accepted; source transform result is variable-length LIST");
    check(NativeInputType::map().accepts_type(d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER)) && !NativeInputType::array().accepts_type(d::LogicalType::VARCHAR), "native input families are distinct");
    auto local = planning_node<NamedLambdaVariable>("local", d::LogicalType::INTEGER, true);
    auto separate = planning_node<NamedLambdaVariable>("copy", d::LogicalType::INTEGER, true, local->expr_id());
    auto body = planning_node<Coalesce>(Expression::Children{separate, separate});
    auto evaluation_lambda = planning_node<LambdaFunction>(body, LambdaFunction::Arguments{local});
    auto evaluation = planning_node<ArrayTransform>(array, evaluation_lambda);
    const auto normalized = evaluation->function_for_eval();
    check(normalized->children()[0] == local && normalized->children()[1] == local && evaluation->function_for_eval() == normalized, "functionsForEval unifies separately instantiated locals by ExprId and caches result");
    auto canonical = evaluation->canonicalized();
    auto variables = canonical->collect<lemo::execution::PlanningBorrow<const NamedLambdaVariable>>([](const Expression::Ptr &e) -> std::optional<lemo::execution::PlanningBorrow<const NamedLambdaVariable>> {
        if (auto variable = planning_cast<const NamedLambdaVariable>(e)) return variable; return {};
    });
    check(variables.size() == 3, "canonical traversal retains all variable occurrences");
    for (const auto &v : variables) check(v->name() == "none" && v->expr_id().id == 2 && !v->value_identity(), "source duplicate occurrences overwrite canonical map using last traversal ordinal");
    auto other_local = planning_node<NamedLambdaVariable>("other", d::LogicalType::INTEGER, true);
    auto other_body = planning_node<Coalesce>(Expression::Children{other_local, other_local});
    auto other = planning_node<ArrayTransform>(array, planning_node<LambdaFunction>(other_body, LambdaFunction::Arguments{other_local}));
    check(evaluation->semantic_equals(*other), "lambda names, ids and runtime identity normalize inside higher-order function");
    auto unready = planning_node<ArrayTransform>(UnresolvedAttribute::quoted("input"), pending_lambda);
    check(!unready->arguments_resolved() && !unready->resolved(), "unresolved input blocks resolved getter without reading native type");
    auto not_lambda = planning_node<ArrayTransform>(array, literal);
    check(!not_lambda->resolved(), "resolved scalar body is not automatically a bound LambdaFunction");
    rejects([&] { not_lambda->functions_for_eval(); });
    auto no_arguments = planning_node<ArrayTransform>(array, planning_node<LambdaFunction>(literal, LambdaFunction::Arguments{}));
    rejects([&] { no_arguments->index_variable(); });
    auto bad_index = planning_node<ArrayTransform>(array, planning_node<LambdaFunction>(literal, LambdaFunction::Arguments{local, array}));
    rejects([&] { bad_index->element_variable(); });
    rejects([&] { bad_index->index_variable(); });
    check(bound->clone()->fast_equals(*bound) && bound->clone()->hash_code() == bound->hash_code(), "copy preserves higher-order fields and lambda identities");
}
}

TEST(CatalystHigherOrderFunctions, LambdaBindingAndHigherOrderPlanning) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) { run(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
