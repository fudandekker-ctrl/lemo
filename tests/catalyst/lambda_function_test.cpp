#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
#include <thread>
#include <set>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected lambda contract rejection");
}
void run() {
    auto unbound = std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"a.b", "c"});
    check(unbound->name() == "`a.b`.c" && unbound->sql() == "`a.b`.c" && unbound->simple_string() == "lambda '`a.b`.c", "source name parts and unresolved printing");
    check(!unbound->resolved() && !unbound->foldable() && unbound->references().empty() && unbound->tree_pattern_bits().contains_pattern(TreePattern::LAMBDA_VARIABLE), "unresolved variable state and exact pattern");
    rejects([&] { unbound->expr_id(); }); rejects([&] { unbound->data_type(); }); rejects([&] { unbound->nullable(); });
    rejects([&] { unbound->qualifier(); }); rejects([&] { unbound->to_attribute(); }); rejects([&] { unbound->new_instance(); });
    check(unbound->clone()->fast_equals(*unbound) && unbound->clone()->hash_code() == unbound->hash_code(), "unresolved variable copy");
    check(UnresolvedNamedLambdaVariable::fresh_var_name("x") == "x_0" && UnresolvedNamedLambdaVariable::fresh_var_name("x") == "x_1", "source global name counter");
    std::vector<std::string> a, b;
    auto names = [](std::vector<std::string> &target) { for (int i = 0; i < 100; ++i) target.push_back(UnresolvedNamedLambdaVariable::fresh_var_name("p")); };
    std::thread first(names, std::ref(a)), second(names, std::ref(b)); first.join(); second.join();
    std::set<std::string> unique(a.begin(), a.end()); unique.insert(b.begin(), b.end()); check(unique.size() == 200, "concurrent fresh names are distinct");
    auto local = std::make_shared<NamedLambdaVariable>("x", d::LogicalType::INTEGER, true);
    auto local_attribute = local->to_attribute();
    check(local->resolved() && !local->foldable() && local->qualifier().empty() && local_attribute->expr_id() == local->expr_id() && local_attribute->metadata().empty(), "named variable planning fields and Attribute identity");
    check(local->references().contains(*local_attribute), "unbound lexical reference remains visible");
    auto copied = std::dynamic_pointer_cast<const NamedLambdaVariable>(local->clone());
    auto fresh = std::dynamic_pointer_cast<const NamedLambdaVariable>(local->new_instance());
    check(copied->value_identity() == local->value_identity() && copied->fast_equals(*local) && copied->hash_code() == local->hash_code(), "copy preserves source value-cell identity");
    check(fresh->expr_id() != local->expr_id() && fresh->value_identity() != local->value_identity() && fresh->name() == local->name(), "newInstance resets both expression and cell identity");
    auto separate_cell = std::make_shared<NamedLambdaVariable>(local->name(), local->data_type(), local->nullable(), local->expr_id());
    check(!local->fast_equals(*separate_cell), "equal ExprId does not collapse distinct source value-cell identities");
    auto no_cell = std::make_shared<NamedLambdaVariable>("none", d::LogicalType::INTEGER, true, ExprId(0), nullptr);
    check(!no_cell->value_identity() && no_cell->clone()->fast_equals(*no_cell), "null identity used by source canonicalization is preserved");
    const auto type = d::LogicalType::STRUCT({{"field", d::LogicalType::INTEGER}});
    const auto facts = TypeAnnotations::struct_type(type, {{"field", d::LogicalType::INTEGER, false, MetadataBuilder().put("nested", true).build(), {}}});
    auto object = std::make_shared<NamedLambdaVariable>("s", type, false, ExprId::new_expr_id(), std::make_shared<LambdaVariableIdentity>(), facts);
    check(same_type_annotations(object->to_attribute()->type_annotations(), facts), "native type's nested Schema facts survive toAttribute");
    auto captured = std::make_shared<AttributeReference>("outer", d::LogicalType::INTEGER);
    auto body = std::make_shared<Coalesce>(Expression::Children{local, captured});
    auto lambda = std::make_shared<LambdaFunction>(body, LambdaFunction::Arguments{local});
    check(lambda->bound() && lambda->resolved() && lambda->children() == Expression::Children({body, local}), "function precedes named arguments in product traversal");
    check(lambda->references().size() == 1 && lambda->references().contains(*captured) && !lambda->references().contains(*local_attribute), "resolved lambda subtracts local bindings while preserving captures");
    check(lambda->data_type() == body->data_type() && lambda->nullable() == body->nullable() && lambda->tree_pattern_bits().contains_pattern(TreePattern::LAMBDA_FUNCTION), "function supplies type/nullability and exact Lambda pattern");
    auto nested = std::make_shared<LambdaFunction>(lambda, LambdaFunction::Arguments{captured});
    check(nested->references().empty(), "nested scope subtracts only its own binding");
    auto foreign_id = local->expr_id(); foreign_id.process_id[0] ^= 1;
    auto foreign = std::make_shared<NamedLambdaVariable>("foreign", d::LogicalType::INTEGER, true, foreign_id);
    auto foreign_lambda = std::make_shared<LambdaFunction>(foreign, LambdaFunction::Arguments{local});
    check(foreign_lambda->references().contains(*foreign->to_attribute()), "numeric ExprId collisions across UUIDs do not bind a foreign variable");
    auto same_id_lambda = std::make_shared<LambdaFunction>(separate_cell, LambdaFunction::Arguments{local});
    check(same_id_lambda->references().empty(), "lexical references use full ExprId, independent of evaluation-cell copy");
    auto pending = std::make_shared<LambdaFunction>(captured, LambdaFunction::Arguments{unbound}, true);
    check(!pending->bound() && !pending->resolved() && pending->references().contains(*captured), "unresolved function retains default expression references");
    auto pending_body = std::make_shared<LambdaFunction>(unbound, LambdaFunction::Arguments{local});
    check(pending_body->bound() && !pending_body->resolved(), "bound arguments do not imply resolved function body");
    auto cloned_lambda = std::dynamic_pointer_cast<const LambdaFunction>(lambda->clone());
    check(cloned_lambda->fast_equals(*lambda) && cloned_lambda->hash_code() == lambda->hash_code(), "lambda structural copy");
    rejects([&] { lambda->with_new_children({body, std::make_shared<Literal>(d::Value(1))}); });
    const auto &identity = LambdaFunction::identity();
    check(identity == LambdaFunction::identity() && !identity->hidden() && !identity->bound() && !identity->resolved() &&
        identity->function() == identity->arguments()[0] && identity->arguments()[0]->name() == "id", "identity companion is a shared unresolved lambda");
    check(!lambda->fast_equals(*std::make_shared<LambdaFunction>(body, LambdaFunction::Arguments{local}, true)), "hidden is a structural field");
    auto replaced = std::dynamic_pointer_cast<const LambdaFunction>(pending->with_new_children({body, local}));
    check(replaced->hidden() && replaced->function() == body && replaced->arguments()[0] == local, "child rewrite preserves named shape and hidden state");
}
}
int main() {
    try { run(); std::cout << "Lambda planning contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
