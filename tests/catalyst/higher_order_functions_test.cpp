#include "cspark/catalyst/expressions/higher_order_functions.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected higher-order contract rejection");
}
// Structural binder fixture, not ResolveLambdaVariables or a value evaluator.
std::shared_ptr<const LambdaFunction> bind_fixture(const Expression::Ptr &expression, const HigherOrderFunction::ArgumentTypes &types) {
    const auto *lambda = dynamic_cast<const LambdaFunction *>(expression.get());
    if (lambda && lambda->arguments().size() != types.size()) throw std::invalid_argument("fixture argument count mismatch");
    LambdaFunction::Arguments arguments;
    for (size_t i = 0; i < types.size(); ++i)
        arguments.push_back(std::make_shared<NamedLambdaVariable>(lambda ? lambda->arguments()[i]->name() : "hidden",
            types[i].first.native_type, types[i].second, ExprId::new_expr_id(), std::make_shared<LambdaVariableIdentity>(), types[i].first.annotations));
    auto body = lambda ? lambda->function() : expression;
    body = body->transform_up([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto *variable = dynamic_cast<const UnresolvedNamedLambdaVariable *>(e.get()))
            for (const auto &argument : arguments) if (variable->name() == argument->name()) return argument;
        return {};
    });
    return std::make_shared<LambdaFunction>(std::move(body), std::move(arguments), lambda ? lambda->hidden() : true);
}
void run() {
    const auto list = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto facts = TypeAnnotations::collection(list, false, {});
    auto array = std::make_shared<AttributeReference>("a", list, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, facts);
    auto variable = std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"x"});
    auto pending_lambda = std::make_shared<LambdaFunction>(variable, LambdaFunction::Arguments{variable});
    Origin origin; origin.line = 7;
    auto pending = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<ArrayTransform>(array, pending_lambda); });
    const TreeNodeTag<std::string> tag{"higher-order-test"}; pending->set_tag_value(tag, std::string("preserve"));
    check(pending->arguments_resolved() && !pending->resolved() && !pending->nullable(), "argument readiness and outer nullability are independent of unresolved lambda");
    check(pending->check_argument_data_types().is_success() && pending->input_types().size() == 2 && pending->tree_pattern_bits().contains_pattern(TreePattern::HIGH_ORDER_FUNCTION), "source type/pattern descriptions");
    bool called = false;
    auto bound = std::dynamic_pointer_cast<const ArrayTransform>(pending->bind([&](const Expression::Ptr &function, const HigherOrderFunction::ArgumentTypes &types) {
        called = true;
        check(types.size() == 1 && types[0].first.native_type == d::LogicalType::INTEGER && !types[0].second && CurrentOrigin::get().line == 7, "native element facts and origin passed to binder");
        return bind_fixture(function, types);
    }));
    check(called && bound->resolved() && bound->origin().line == 7 && bound->get_tag_value(tag) == "preserve", "binding preserves origin/tags and produces actual ArrayTransform");
    check(bound->data_type() == list && !*bound->type_annotations()->contains_null() && !bound->index_variable() && bound->element_variable()->nullable() == false, "single-parameter result schema and source variable getters");
    check(bound->references().size() == 1 && bound->references().contains(*array), "local lambda variable does not escape as plan input");
    auto unknown_array = std::make_shared<AttributeReference>("unknown", list, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, TypeAnnotationsPtr{});
    auto unknown_transform = std::make_shared<ArrayTransform>(unknown_array, pending_lambda);
    auto unknown_bound = std::dynamic_pointer_cast<const ArrayTransform>(unknown_transform->bind(bind_fixture));
    check(unknown_bound->nullable() && unknown_bound->element_variable()->nullable() && *unknown_bound->type_annotations()->contains_null(), "unknown element NULL fact stays conservative");
    auto index = std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"i"});
    auto indexed_lambda = std::make_shared<LambdaFunction>(index, LambdaFunction::Arguments{variable, index});
    auto indexed = std::dynamic_pointer_cast<const ArrayTransform>(std::make_shared<ArrayTransform>(array, indexed_lambda)->bind(bind_fixture));
    check(indexed->index_variable() && indexed->index_variable()->data_type() == d::LogicalType::INTEGER && !indexed->index_variable()->nullable(), "second source parameter is nonnullable native INTEGER");
    auto literal = std::make_shared<Literal>(d::Value(1));
    auto hidden = std::dynamic_pointer_cast<const ArrayTransform>(std::make_shared<ArrayTransform>(array, literal)->bind(bind_fixture));
    check(std::dynamic_pointer_cast<const LambdaFunction>(hidden->function())->hidden() && hidden->function_for_eval() == literal, "independent expression may be wrapped in hidden lambda by binder");
    auto invalid = std::make_shared<ArrayTransform>(literal, std::make_shared<LambdaFunction>(literal, LambdaFunction::Arguments{}));
    check(invalid->resolved() && invalid->check_argument_data_types().is_failure(), "source resolved predicate does not replace argument type checking");
    rejects([&] { invalid->bind(bind_fixture); });
    rejects([&] { pending->bind({}); });
    rejects([&] { pending->bind([](const Expression::Ptr &, const HigherOrderFunction::ArgumentTypes &) -> std::shared_ptr<const LambdaFunction> { return {}; }); });
    auto too_many = std::make_shared<LambdaFunction>(variable, LambdaFunction::Arguments{variable, index, variable});
    bool one_parameter = false;
    rejects([&] { std::make_shared<ArrayTransform>(array, too_many)->bind([&](const Expression::Ptr &e, const HigherOrderFunction::ArgumentTypes &types) {
        one_parameter = types.size() == 1; return bind_fixture(e, types);
    }); });
    check(one_parameter, "only two-argument lambda selects index binding; other arities delegated to binder validation");
    auto fixed = std::make_shared<AttributeReference>("fixed", d::LogicalType::ARRAY(d::LogicalType::INTEGER, 3));
    auto fixed_bound = std::make_shared<ArrayTransform>(fixed, pending_lambda)->bind(bind_fixture);
    check(fixed_bound->resolved() && fixed_bound->data_type() == list, "native fixed ARRAY is accepted; source transform result is variable-length LIST");
    check(NativeInputType::map().accepts_type(d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER)) && !NativeInputType::array().accepts_type(d::LogicalType::VARCHAR), "native input families are distinct");
    auto local = std::make_shared<NamedLambdaVariable>("local", d::LogicalType::INTEGER, true);
    auto separate = std::make_shared<NamedLambdaVariable>("copy", d::LogicalType::INTEGER, true, local->expr_id());
    auto body = std::make_shared<Coalesce>(Expression::Children{separate, separate});
    auto evaluation_lambda = std::make_shared<LambdaFunction>(body, LambdaFunction::Arguments{local});
    auto evaluation = std::make_shared<ArrayTransform>(array, evaluation_lambda);
    const auto normalized = evaluation->function_for_eval();
    check(normalized->children()[0] == local && normalized->children()[1] == local && evaluation->function_for_eval() == normalized, "functionsForEval unifies separately instantiated locals by ExprId and caches result");
    auto canonical = evaluation->canonicalized();
    auto variables = canonical->collect<std::shared_ptr<const NamedLambdaVariable>>([](const Expression::Ptr &e) -> std::optional<std::shared_ptr<const NamedLambdaVariable>> {
        if (auto variable = std::dynamic_pointer_cast<const NamedLambdaVariable>(e)) return variable; return {};
    });
    check(variables.size() == 3, "canonical traversal retains all variable occurrences");
    for (const auto &v : variables) check(v->name() == "none" && v->expr_id().id == 2 && !v->value_identity(), "source duplicate occurrences overwrite canonical map using last traversal ordinal");
    auto other_local = std::make_shared<NamedLambdaVariable>("other", d::LogicalType::INTEGER, true);
    auto other_body = std::make_shared<Coalesce>(Expression::Children{other_local, other_local});
    auto other = std::make_shared<ArrayTransform>(array, std::make_shared<LambdaFunction>(other_body, LambdaFunction::Arguments{other_local}));
    check(evaluation->semantic_equals(*other), "lambda names, ids and runtime identity normalize inside higher-order function");
    auto unready = std::make_shared<ArrayTransform>(UnresolvedAttribute::quoted("input"), pending_lambda);
    check(!unready->arguments_resolved() && !unready->resolved(), "unresolved input blocks resolved getter without reading native type");
    auto not_lambda = std::make_shared<ArrayTransform>(array, literal);
    check(!not_lambda->resolved(), "resolved scalar body is not automatically a bound LambdaFunction");
    rejects([&] { not_lambda->functions_for_eval(); });
    auto no_arguments = std::make_shared<ArrayTransform>(array, std::make_shared<LambdaFunction>(literal, LambdaFunction::Arguments{}));
    rejects([&] { no_arguments->index_variable(); });
    auto bad_index = std::make_shared<ArrayTransform>(array, std::make_shared<LambdaFunction>(literal, LambdaFunction::Arguments{local, array}));
    rejects([&] { bad_index->element_variable(); });
    rejects([&] { bad_index->index_variable(); });
    check(bound->clone()->fast_equals(*bound) && bound->clone()->hash_code() == bound->hash_code(), "copy preserves higher-order fields and lambda identities");
}
}
int main() {
    try { run(); std::cout << "Higher-order planning contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
