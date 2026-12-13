#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/equivalent_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <iostream>
#include <atomic>
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr;
using Access = lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
// Planning-only fixture: no local evaluator. Optional transparent canonicalization
// recreates SPARK-36073; flags model source trait/pattern classification.
class Probe final : public c::UnaryExpression {
    using Fields = c::PlanningFields<bool, bool, c::TreePattern>;
    struct GCArgs { PreparedOrigin origin; c::UnaryLike<c::Expression>::PreparedChildren children; Fields fields; };
    friend struct lemo::catalyst::NodeFactory<Probe>;
    static GCArgs prepare(Access &access, Expr child, bool transparent = false, bool volatile_expr = false,
                          c::TreePattern pattern = c::TreePattern::NOT) {
        auto origin = capture_origin();
        auto children = c::UnaryLike<c::Expression>::prepare_children(access, Children{child});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(transparent, volatile_expr, pattern))};
    }
public:
    Probe(Access &access, GCArgs &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { UnaryExpression::Trace(visitor); fields_.Trace(visitor); }
    bool deterministic() const override { return !volatile_value() && child()->deterministic(); }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "CseProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &other) const override {
        const auto &p = static_cast<const Probe &>(other);
        return transparent() == p.transparent() && volatile_value() == p.volatile_value() && pattern() == p.pattern();
    }
    size_t parameter_hash() const override { return static_cast<size_t>(pattern()) + 31 * transparent() + 67 * volatile_value(); }
    Expr copy_with_children(Children children) const override {
        return planning_node<Probe>(children.at(0), transparent(), volatile_value(), pattern());
    }
    Expr compute_canonicalized() const override { return transparent() ? child()->canonicalized() : Expression::compute_canonicalized(); }
    std::vector<c::TreePattern> node_patterns() const override { return {pattern()}; }
private:
    bool transparent() const { return fields_.get<0>(); }
    bool volatile_value() const { return fields_.get<1>(); }
    c::TreePattern pattern() const { return fields_.get<2>(); }
    Fields fields_;
};
class TestSwitch final : public lemo::execution::PlanningHeapObject {
    using Fields = c::PlanningFields<bool>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<TestSwitch>;
    static GCArgs prepare(Access &, bool value) { return {Fields(std::make_tuple(value))}; }
public:
    TestSwitch(Access &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    ~TestSwitch() noexcept override { ++destroyed_; }
    static size_t destroyed() { return destroyed_.load(); }
    bool value() const { return fields_.get<0>(); }
    void set(bool value) const { fields_.get<0>() = value; }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    mutable Fields fields_;
    inline static std::atomic<size_t> destroyed_{0};
};
Expr neg(Expr expr) { return planning_node<c::Not>(expr); }
Expr both(Expr a, Expr b) { return planning_node<c::And>(a, b); }
int count(lemo::execution::PlanningBorrow<const c::EquivalentExpressions> eq, Expr e) { auto state = eq->get_expr_state(e); return state ? state->use_count() : 0; }
void run() {
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = planning_node<c::AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto x = neg(a); auto y = neg(b); auto parent = both(x, x);
    auto direct = planning_node<c::EquivalentExpressions>();
    auto lit = c::Literal::true_literal();
    check(!direct->add_expr(lit), "addExpr registers leaves");
    auto saved = direct->get_expr_state(lit);
    check(direct->add_expr(lit) && saved->use_count() == 2 && saved->expression() == lit && saved == direct->get_expr_state(lit), "stable mutable stats and first representative");
    auto trees = planning_node<c::EquivalentExpressions>(); trees->add_expr_tree(parent);
    check(count(trees, x) == 2 && count(trees, parent) == 1 && !trees->get_expr_state(a), "tree skips literal/attribute leaves, counts duplicate child");
    trees->add_expr_tree(parent);
    check(count(trees, x) == 2 && count(trees, parent) == 2, "existing parent stops child recount");
    auto states = trees->get_all_expr_states();
    check(states.size() == 2 && states.front()->expression()->height() < states.back()->expression()->height(), "children precede parents");
    check(trees->get_common_subexpressions().size() == 2 && trees->debug_string().find("useCount = 2") != std::string::npos,
        "count filters and debug view");
    auto renamed = planning_node<c::AttributeReference>("different", d::LogicalType::BOOLEAN, a->nullable(), c::Metadata{}, a->expr_id());
    check(a->semantic_equals(*renamed), "source cosmetic attribute difference is semantic equal");
    check(direct->add_expr(a) == false && direct->add_expr(renamed) && direct->get_expr_state(renamed)->expression() == a,
        "semantic key retains first representative");
    auto proxy = planning_node<Probe>(x, true);
    check(proxy->semantic_equals(*x), "transparent fixture canonicalizes to child");
    auto heights = planning_node<c::EquivalentExpressions>(); heights->add_expr_tree(proxy);
    check(count(heights, proxy) == 1 && count(heights, x) == 1 && heights->get_all_expr_states().size() == 2,
        "height separates semantically equal parent and child");
    auto nondet = planning_node<Probe>(x, false, true);
    auto volatile_eq = planning_node<c::EquivalentExpressions>();
    check(!volatile_eq->add_expr(nondet) && !volatile_eq->add_expr(nondet), "nondeterministic occurrences remain independent");
    volatile_eq->add_expr_tree(nondet); volatile_eq->add_expr_tree(nondet);
    check(!volatile_eq->get_expr_state(nondet) && count(volatile_eq, x) == 2, "nondeterministic parent does not hide deterministic descendants");
    auto leaves = planning_node<c::EquivalentExpressions>();
    leaves->add_expr_tree(a); leaves->add_expr_tree(planning_node<c::OuterReference>(a));
    leaves->add_expr_tree(planning_node<c::NamedLambdaVariable>("v", d::LogicalType::BOOLEAN, true));
    check(leaves->get_all_expr_states().empty(), "named and outer leaves retain LeafExpression identity");
    auto empty_array = planning_node<c::CreateArray>(c::Expression::Children{});
    auto drop = planning_node<c::DropField>("v");
    leaves->add_expr_tree(empty_array); leaves->add_expr_tree(drop);
    check(count(leaves, empty_array) == 1 && count(leaves, drop) == 1, "zero children does not imply LeafExpression");
    auto branch = both(x, y);
    auto conditional = planning_node<c::EquivalentExpressions>();
    conditional->add_expr_tree(planning_node<c::If>(a, branch, branch));
    check(count(conditional, branch) == 1 && count(conditional, x) == 1 && count(conditional, y) == 1,
        "highest common subtree counted once without redundant common children");
    auto predicate = planning_node<c::EquivalentExpressions>();
    predicate->add_expr_tree(planning_node<c::If>(x, x, x));
    check(count(predicate, x) == 2, "predicate plus common branch contributes two uses");
    auto exclusive = planning_node<c::EquivalentExpressions>();
    exclusive->add_expr_tree(planning_node<c::If>(a, both(x, x), b));
    check(!exclusive->get_expr_state(x), "repetition confined to one conditional branch is not globally evaluated");
    auto values = c::CaseWhen::Branches{{a, branch}, {b, branch}};
    auto no_else = planning_node<c::EquivalentExpressions>();
    auto with_else = planning_node<c::EquivalentExpressions>();
    no_else->add_expr_tree(planning_node<c::CaseWhen>(values));
    with_else->add_expr_tree(planning_node<c::CaseWhen>(values, branch));
    check(!no_else->get_expr_state(branch) && count(with_else, branch) == 1, "CASE common values require ELSE");
    auto coalesce = planning_node<c::EquivalentExpressions>();
    coalesce->add_expr_tree(planning_node<c::Coalesce>(c::Expression::Children{x, both(x, y)}));
    check(count(coalesce, x) == 2 && !coalesce->get_expr_state(y), "COALESCE first input plus intersection across alternatives");
    auto nested = planning_node<c::EquivalentExpressions>();
    auto inner = planning_node<c::If>(b, branch, branch);
    nested->add_expr_tree(planning_node<c::If>(a, inner, inner));
    check(count(nested, inner) == 1 && count(nested, branch) == 1, "nested branch-map removal balances counts");
    auto nested_common = planning_node<c::EquivalentExpressions>();
    auto conditional_inner = planning_node<c::If>(c::Literal::true_literal(), x, c::Literal::false_literal());
    nested_common->add_expr_tree(planning_node<c::If>(neg(x), both(conditional_inner, x),
        planning_node<c::Or>(conditional_inner, x)));
    check(count(nested_common, x) == 2 && count(nested_common, conditional_inner) == 1 &&
        nested_common->get_common_subexpressions().size() == 1, "SPARK-36073 nested common child retained when removing common conditional parent");
    auto access = lemo::execution::CurrentAccess::get();
    auto running = planning_node<TestSwitch>(false);
    c::EquivalentExpressionsOptions task_options;
    task_options.in_running_task = c::PlanningClosure<bool()>::make(access, std::make_tuple(running),
        [](Access &, const std::tuple<lemo::execution::PlanningBorrow<const TestSwitch>> &captures) {
            return std::get<0>(captures)->value();
        });
    auto task = planning_node<c::EquivalentExpressions>(task_options);
    auto plan = planning_node<Probe>(a, false, false, c::TreePattern::PLAN_EXPRESSION);
    check(!task->add_expr(plan) && task->get_expr_state(plan), "planning can register PlanExpression");
    running->set(true);
    check(!task->add_expr(plan) && !task->get_expr_state(plan), "Task gate dynamically applies to both add and get");
    task->add_expr_tree(neg(plan)); running->set(false);
    check(count(task, plan) == 1 && !task->get_expr_state(neg(plan)), "Task gate rejects complete wrapped tree without descent");
    auto unresolved = planning_node<c::UnresolvedNamedLambdaVariable>(std::vector<std::string>{"v"});
    check(!task->add_expr(unresolved) && !task->get_expr_state(unresolved), "LAMBDA_VARIABLE add/get gate is consistent");
    task->add_expr_tree(neg(unresolved)); check(!task->get_expr_state(neg(unresolved)), "lambda pattern excludes entire containing tree");
    c::EquivalentExpressionsOptions fallback_options;
    auto fallback = planning_node<Probe>(x);
    fallback_options.is_codegen_fallback = c::PlanningClosure<bool(const Expr &)>::make(access, std::make_tuple(Expr(fallback)),
        [](Access &owner, const std::tuple<Expr> &captures, const Expr &expression) {
            return owner.same_identity(expression, std::get<0>(captures));
        });
    auto fallback_eq = planning_node<c::EquivalentExpressions>(fallback_options); fallback_eq->add_expr_tree(fallback);
    check(count(fallback_eq, fallback) == 1 && !fallback_eq->get_expr_state(x), "fallback boundary registers itself but does not descend");
    auto shortcut_expr = planning_node<c::Or>(x, y);
    c::EquivalentExpressionsOptions shortcut_options; shortcut_options.skip_for_shortcut = true;
    auto enabled = planning_node<c::EquivalentExpressions>(shortcut_options);
    auto disabled = planning_node<c::EquivalentExpressions>();
    enabled->add_expr_tree(shortcut_expr); disabled->add_expr_tree(shortcut_expr);
    check(!enabled->get_expr_state(x) && !enabled->get_expr_state(y) && count(disabled, x) == 1 && count(disabled, y) == 1,
        "ordinary shortcut recurses left.children, not left itself");
    auto wrapped = planning_node<c::EquivalentExpressions>(shortcut_options);
    auto conditional_shortcut = planning_node<c::EquivalentExpressions>(shortcut_options);
    wrapped->add_expr_tree(neg(shortcut_expr));
    conditional_shortcut->add_expr_tree(planning_node<c::If>(shortcut_expr, a, b));
    check(count(wrapped, shortcut_expr) == 1 && !wrapped->get_expr_state(x) && count(conditional_shortcut, x) == 1 &&
        !conditional_shortcut->get_expr_state(shortcut_expr), "conditional shortcut registers left; ordinary wrapper registers OR then left children");
}
void retained_state_contract(lemo::execution::PlanningHeapHost &host) {
    host.collect();
    const auto destroyed_before = TestSwitch::destroyed();
    lemo::execution::PlanningRoot<const c::EquivalentExpressions> retained;
    lemo::execution::PlanningRoot<const c::ExpressionStats> saved;
    host.invoke([&](Access &access) {
        auto running = planning_node<TestSwitch>(false);
        auto fallback = planning_node<Probe>(planning_node<c::AttributeReference>("capture_only", d::LogicalType::BOOLEAN));
        c::EquivalentExpressionsOptions options;
        options.in_running_task = c::PlanningClosure<bool()>::make(access, std::make_tuple(running),
            [](Access &, const std::tuple<lemo::execution::PlanningBorrow<const TestSwitch>> &captures) {
                return std::get<0>(captures)->value();
            });
        options.is_codegen_fallback = c::PlanningClosure<bool(const Expr &)>::make(access, std::make_tuple(fallback),
            [](Access &owner, const std::tuple<lemo::execution::PlanningBorrow<const Probe>> &captures, const Expr &expression) {
                check(std::get<0>(captures)->child()->data_type() == d::LogicalType::BOOLEAN,
                      "closed fallback retains its otherwise unreferenced expression graph");
                return owner.same_identity(expression, std::get<0>(captures));
            });
        auto eq = planning_node<c::EquivalentExpressions>(options);
        auto expression = planning_node<Probe>(planning_node<c::AttributeReference>("retained", d::LogicalType::BOOLEAN),
                                              false, false, c::TreePattern::PLAN_EXPRESSION);
        check(!eq->add_expr(expression) && eq->add_expr(expression), "retained map registers and counts representative");
        saved = access.export_root(eq->get_expr_state(expression));
        retained = access.export_root(eq);
    });
    // No Borrow or user callback frame remains on the owner stack during collection.
    host.collect();
    check(TestSwitch::destroyed() == destroyed_before, "Eq service fields trace closed running callback capture");
    host.invoke([&](Access &access) {
        auto eq = access.borrow(retained);
        auto stats = access.borrow(saved);
        auto expression = stats->expression();
        check(stats->use_count() == 2 && eq->add_expr(expression), "map and running callback survive collection");
        check(access.same_identity(stats, eq->get_expr_state(expression)) && stats->use_count() == 3,
              "collection preserves stable mutable Stats identity");
        eq->add_expr_tree(neg(expression));
        check(stats->use_count() == 4, "retained fallback callback permits descendant counting");
    });
    saved.reset();
    host.collect();
    check(TestSwitch::destroyed() == destroyed_before, "Eq service fields trace closed running callback capture");
    host.invoke([&](Access &access) {
        auto eq = access.borrow(retained);
        bool found = false;
        for (const auto &stats : eq->get_all_expr_states()) {
            if (stats->use_count() == 4) {
                found = true;
                check(eq->get_expr_state(stats->expression())->use_count() == 4,
                      "map alone retains representative and Stats after external Stats root removal");
            }
        }
        check(found, "retained map contains original mutable Stats");
    });
    retained.reset();
    host.collect();
    check(TestSwitch::destroyed() == destroyed_before + 1, "last Eq root removal releases callback captures");
}
}

TEST(EquivalentExpressions, GroupingAndEquivalence) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        run();
    });
    host.close();
}

TEST(EquivalentExpressions, RetainedStateAcrossFrames) {
    lemo::execution::PlanningHeapHost host;
    retained_state_contract(host);
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
