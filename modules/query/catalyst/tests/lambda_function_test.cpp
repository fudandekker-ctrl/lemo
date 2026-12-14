#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <future>
#include <limits>
#include <set>

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected lambda contract rejection");
}
void run() {
    auto unbound = planning_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"a.b", "c"});
    check(unbound->name() == "`a.b`.c" && unbound->sql() == "`a.b`.c" && unbound->simple_string() == "lambda '`a.b`.c", "source name parts and unresolved printing");
    check(!unbound->resolved() && !unbound->foldable() && unbound->references().empty() && unbound->tree_pattern_bits().contains_pattern(TreePattern::LAMBDA_VARIABLE), "unresolved variable state and exact pattern");
    rejects([&] { unbound->expr_id(); }); rejects([&] { unbound->data_type(); }); rejects([&] { unbound->nullable(); });
    rejects([&] { unbound->qualifier(); }); rejects([&] { unbound->to_attribute(); }); rejects([&] { unbound->new_instance(); });
    check(unbound->clone()->fast_equals(*unbound) && unbound->clone()->hash_code() == unbound->hash_code(), "unresolved variable copy");
    const auto first_name = UnresolvedNamedLambdaVariable::fresh_var_name("x");
    check(first_name.rfind("x_", 0) == 0, "fresh name preserves its prefix");
    const auto first_id = std::stoll(first_name.substr(2));
    check(first_name == "x_" + std::to_string(first_id) &&
        first_id >= std::numeric_limits<int32_t>::min() && first_id <= std::numeric_limits<int32_t>::max(),
        "fresh name counter stays in the signed Int domain");
    const auto next_id = first_id == std::numeric_limits<int32_t>::max()
        ? int64_t(std::numeric_limits<int32_t>::min()) : first_id + 1;
    check(UnresolvedNamedLambdaVariable::fresh_var_name("x") == "x_" + std::to_string(next_id),
        "source global name counter advances independently of earlier test invocations");
    std::vector<std::string> a, b;
    auto names = [](std::vector<std::string> &target) { for (int i = 0; i < 100; ++i) target.push_back(UnresolvedNamedLambdaVariable::fresh_var_name("p")); };
    auto first = std::async(std::launch::async, names, std::ref(a));
    auto second = std::async(std::launch::async, names, std::ref(b));
    first.get(); second.get();
    std::set<std::string> unique(a.begin(), a.end()); unique.insert(b.begin(), b.end()); check(unique.size() == 200, "concurrent fresh names are distinct");
    auto local = planning_node<NamedLambdaVariable>("x", d::LogicalType::INTEGER, true);
    auto local_attribute = local->to_attribute();
    check(local->resolved() && !local->foldable() && local->qualifier().empty() && local_attribute->expr_id() == local->expr_id() && local_attribute->metadata().empty(), "named variable planning fields and Attribute identity");
    check(local->references().contains(*local_attribute), "unbound lexical reference remains visible");
    auto copied = planning_cast<const NamedLambdaVariable>(local->clone());
    auto fresh = planning_cast<const NamedLambdaVariable>(local->new_instance());
    check(copied->value_identity() == local->value_identity() && copied->fast_equals(*local) && copied->hash_code() == local->hash_code(), "copy preserves source value-cell identity");
    check(fresh->expr_id() != local->expr_id() && fresh->value_identity() != local->value_identity() && fresh->name() == local->name(), "newInstance resets both expression and cell identity");
    auto separate_cell = planning_node<NamedLambdaVariable>(local->name(), local->data_type(), local->nullable(), local->expr_id());
    check(!local->fast_equals(*separate_cell), "equal ExprId does not collapse distinct source value-cell identities");
    auto no_cell = planning_node<NamedLambdaVariable>("none", d::LogicalType::INTEGER, true, ExprId(0), NamedLambdaVariable::Identity{});
    check(!no_cell->value_identity() && no_cell->clone()->fast_equals(*no_cell), "null identity used by source canonicalization is preserved");
    const auto type = d::LogicalType::STRUCT({{"field", d::LogicalType::INTEGER}});
    const auto facts = TypeAnnotations::struct_type(type, {{"field", d::LogicalType::INTEGER, false, MetadataBuilder().put("nested", true).build(), {}}});
    auto object = planning_node<NamedLambdaVariable>("s", type, false, ExprId::new_expr_id(), planning_node<LambdaVariableIdentity>(), facts);
    check(same_type_annotations(object->to_attribute()->type_annotations(), facts), "native type's nested Schema facts survive toAttribute");
    auto captured = planning_node<AttributeReference>("outer", d::LogicalType::INTEGER);
    auto body = planning_node<Coalesce>(Expression::Children{local, captured});
    auto lambda = planning_node<LambdaFunction>(body, LambdaFunction::Arguments{local});
    check(lambda->bound() && lambda->resolved() && lambda->children().to_vector() == Expression::Children({body, local}), "function precedes named arguments in product traversal");
    check(lambda->references().size() == 1 && lambda->references().contains(*captured) && !lambda->references().contains(*local_attribute), "resolved lambda subtracts local bindings while preserving captures");
    check(lambda->data_type() == body->data_type() && lambda->nullable() == body->nullable() && lambda->tree_pattern_bits().contains_pattern(TreePattern::LAMBDA_FUNCTION), "function supplies type/nullability and exact Lambda pattern");
    auto nested = planning_node<LambdaFunction>(lambda, LambdaFunction::Arguments{captured});
    check(nested->references().empty(), "nested scope subtracts only its own binding");
    auto foreign_id = local->expr_id(); foreign_id.process_id[0] ^= 1;
    auto foreign = planning_node<NamedLambdaVariable>("foreign", d::LogicalType::INTEGER, true, foreign_id);
    auto foreign_lambda = planning_node<LambdaFunction>(foreign, LambdaFunction::Arguments{local});
    check(foreign_lambda->references().contains(*foreign->to_attribute()), "numeric ExprId collisions across UUIDs do not bind a foreign variable");
    auto same_id_lambda = planning_node<LambdaFunction>(separate_cell, LambdaFunction::Arguments{local});
    check(same_id_lambda->references().empty(), "lexical references use full ExprId, independent of evaluation-cell copy");
    auto pending = planning_node<LambdaFunction>(captured, LambdaFunction::Arguments{unbound}, true);
    check(!pending->bound() && !pending->resolved() && pending->references().contains(*captured), "unresolved function retains default expression references");
    auto pending_body = planning_node<LambdaFunction>(unbound, LambdaFunction::Arguments{local});
    check(pending_body->bound() && !pending_body->resolved(), "bound arguments do not imply resolved function body");
    auto cloned_lambda = planning_cast<const LambdaFunction>(lambda->clone());
    check(cloned_lambda->fast_equals(*lambda) && cloned_lambda->hash_code() == lambda->hash_code(), "lambda structural copy");
    rejects([&] { lambda->with_new_children({body, planning_node<Literal>(d::Value(1))}); });
    const auto &identity = LambdaFunction::identity();
    check(identity == LambdaFunction::identity() && !identity->hidden() && !identity->bound() && !identity->resolved() &&
        identity->function() == identity->arguments()[0] && identity->arguments()[0]->name() == "id", "identity companion is a shared unresolved lambda");
    check(!lambda->fast_equals(*planning_node<LambdaFunction>(body, LambdaFunction::Arguments{local}, true)), "hidden is a structural field");
    auto replaced = planning_cast<const LambdaFunction>(pending->with_new_children({body, local}));
    check(replaced->hidden() && replaced->function() == body && replaced->arguments()[0] == local, "child rewrite preserves named shape and hidden state");
}
void identity_across_frames() {
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const NamedLambdaVariable> retained;
    NamedLambdaVariable::Identity expired_identity;
    size_t value_identity = 0, companion_identity = 0;
    host.invoke([&](lemo::execution::PlanningOwnerAccess &access) {
        auto variable = planning_node<NamedLambdaVariable>("retained", d::LogicalType::INTEGER, true);
        expired_identity = variable->value_identity();
        value_identity = access.identity_hash(expired_identity);
        companion_identity = access.identity_hash(LambdaFunction::identity());
        retained = access.export_root(variable);
    });
    host.collect();
    host.invoke([&](lemo::execution::PlanningOwnerAccess &access) {
        auto variable = access.borrow(retained);
        auto copied = planning_cast<const NamedLambdaVariable>(variable->clone());
        auto fresh = planning_cast<const NamedLambdaVariable>(variable->new_instance());
        check(access.identity_hash(variable->value_identity()) == value_identity &&
            copied->value_identity() == variable->value_identity() &&
            fresh->value_identity() != variable->value_identity(),
            "real traced value identity survives GC, clone reuses it and newInstance creates a distinct managed identity");
        check(access.identity_hash(LambdaFunction::identity()) == companion_identity,
            "identity companion retains the same host-owned instance across frames and GC");
        rejects([&] { (void)expired_identity.operator->(); });
    });
    retained.reset();
    host.collect();
    host.close(); // Actual teardown checks that the managed identities are released.
}

}

TEST(LambdaFunction, SourceShapeAndBinding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        run();
    });
    host.close();
}

TEST(LambdaFunction, IdentityAcrossFrames) {
    identity_across_frames();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
