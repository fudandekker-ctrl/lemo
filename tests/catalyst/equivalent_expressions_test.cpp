#include "cspark/catalyst/expressions/equivalent_expressions.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/update_fields.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
// Planning-only fixture: no local evaluator. Optional transparent canonicalization
// recreates SPARK-36073; flags model source trait/pattern classification.
class Probe final : public c::UnaryExpression {
public:
    Probe(Expr child, bool transparent = false, bool volatile_expr = false,
        c::TreePattern pattern = c::TreePattern::NOT)
        : UnaryExpression(std::move(child)), transparent_(transparent), volatile_(volatile_expr), pattern_(pattern) {}
    bool deterministic() const override { return !volatile_ && child()->deterministic(); }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "CseProbe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &other) const override {
        const auto &p = static_cast<const Probe &>(other);
        return transparent_ == p.transparent_ && volatile_ == p.volatile_ && pattern_ == p.pattern_;
    }
    size_t parameter_hash() const override { return static_cast<size_t>(pattern_) + 31 * transparent_ + 67 * volatile_; }
    Expr copy_with_children(Children children) const override {
        return std::make_shared<Probe>(children.at(0), transparent_, volatile_, pattern_);
    }
    Expr compute_canonicalized() const override { return transparent_ ? child()->canonicalized() : Expression::compute_canonicalized(); }
    std::vector<c::TreePattern> node_patterns() const override { return {pattern_}; }
private:
    bool transparent_, volatile_; c::TreePattern pattern_;
};
Expr neg(Expr expr) { return std::make_shared<c::Not>(expr); }
Expr both(Expr a, Expr b) { return std::make_shared<c::And>(a, b); }
int count(const c::EquivalentExpressions &eq, Expr e) { auto state = eq.get_expr_state(e); return state ? state->use_count : 0; }
void run() {
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = std::make_shared<c::AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto x = neg(a); auto y = neg(b); auto parent = both(x, x);
    c::EquivalentExpressions direct;
    auto lit = c::Literal::true_literal();
    check(!direct.add_expr(lit), "addExpr registers leaves");
    auto saved = direct.get_expr_state(lit);
    check(direct.add_expr(lit) && saved->use_count == 2 && saved->expr == lit, "stable mutable stats and first representative");
    c::EquivalentExpressions trees; trees.add_expr_tree(parent);
    check(count(trees, x) == 2 && count(trees, parent) == 1 && !trees.get_expr_state(a), "tree skips literal/attribute leaves, counts duplicate child");
    trees.add_expr_tree(parent);
    check(count(trees, x) == 2 && count(trees, parent) == 2, "existing parent stops child recount");
    auto states = trees.get_all_expr_states();
    check(states.size() == 2 && states.front()->expr->height() < states.back()->expr->height(), "children precede parents");
    check(trees.get_common_subexpressions().size() == 2 && trees.debug_string().find("useCount = 2") != std::string::npos,
        "count filters and debug view");
    auto renamed = std::make_shared<c::AttributeReference>("different", d::LogicalType::BOOLEAN, a->nullable(), c::Metadata{}, a->expr_id());
    check(a->semantic_equals(*renamed), "source cosmetic attribute difference is semantic equal");
    check(direct.add_expr(a) == false && direct.add_expr(renamed) && direct.get_expr_state(renamed)->expr == a,
        "semantic key retains first representative");
    auto proxy = std::make_shared<Probe>(x, true);
    check(proxy->semantic_equals(*x), "transparent fixture canonicalizes to child");
    c::EquivalentExpressions heights; heights.add_expr_tree(proxy);
    check(count(heights, proxy) == 1 && count(heights, x) == 1 && heights.get_all_expr_states().size() == 2,
        "height separates semantically equal parent and child");
    auto nondet = std::make_shared<Probe>(x, false, true);
    c::EquivalentExpressions volatile_eq;
    check(!volatile_eq.add_expr(nondet) && !volatile_eq.add_expr(nondet), "nondeterministic occurrences remain independent");
    volatile_eq.add_expr_tree(nondet); volatile_eq.add_expr_tree(nondet);
    check(!volatile_eq.get_expr_state(nondet) && count(volatile_eq, x) == 2, "nondeterministic parent does not hide deterministic descendants");
    c::EquivalentExpressions leaves;
    leaves.add_expr_tree(a); leaves.add_expr_tree(std::make_shared<c::OuterReference>(a));
    leaves.add_expr_tree(std::make_shared<c::NamedLambdaVariable>("v", d::LogicalType::BOOLEAN, true));
    check(leaves.get_all_expr_states().empty(), "named and outer leaves retain LeafExpression identity");
    auto empty_array = std::make_shared<c::CreateArray>(c::Expression::Children{});
    auto drop = std::make_shared<c::DropField>("v");
    leaves.add_expr_tree(empty_array); leaves.add_expr_tree(drop);
    check(count(leaves, empty_array) == 1 && count(leaves, drop) == 1, "zero children does not imply LeafExpression");
    auto branch = both(x, y);
    c::EquivalentExpressions conditional;
    conditional.add_expr_tree(std::make_shared<c::If>(a, branch, branch));
    check(count(conditional, branch) == 1 && count(conditional, x) == 1 && count(conditional, y) == 1,
        "highest common subtree counted once without redundant common children");
    c::EquivalentExpressions predicate;
    predicate.add_expr_tree(std::make_shared<c::If>(x, x, x));
    check(count(predicate, x) == 2, "predicate plus common branch contributes two uses");
    c::EquivalentExpressions exclusive;
    exclusive.add_expr_tree(std::make_shared<c::If>(a, both(x, x), b));
    check(!exclusive.get_expr_state(x), "repetition confined to one conditional branch is not globally evaluated");
    auto values = c::CaseWhen::Branches{{a, branch}, {b, branch}};
    c::EquivalentExpressions no_else, with_else;
    no_else.add_expr_tree(std::make_shared<c::CaseWhen>(values));
    with_else.add_expr_tree(std::make_shared<c::CaseWhen>(values, branch));
    check(!no_else.get_expr_state(branch) && count(with_else, branch) == 1, "CASE common values require ELSE");
    c::EquivalentExpressions coalesce;
    coalesce.add_expr_tree(std::make_shared<c::Coalesce>(c::Expression::Children{x, both(x, y)}));
    check(count(coalesce, x) == 2 && !coalesce.get_expr_state(y), "COALESCE first input plus intersection across alternatives");
    c::EquivalentExpressions nested;
    auto inner = std::make_shared<c::If>(b, branch, branch);
    nested.add_expr_tree(std::make_shared<c::If>(a, inner, inner));
    check(count(nested, inner) == 1 && count(nested, branch) == 1, "nested branch-map removal balances counts");
    c::EquivalentExpressions nested_common;
    auto conditional_inner = std::make_shared<c::If>(c::Literal::true_literal(), x, c::Literal::false_literal());
    nested_common.add_expr_tree(std::make_shared<c::If>(neg(x), both(conditional_inner, x),
        std::make_shared<c::Or>(conditional_inner, x)));
    check(count(nested_common, x) == 2 && count(nested_common, conditional_inner) == 1 &&
        nested_common.get_common_subexpressions().size() == 1, "SPARK-36073 nested common child retained when removing common conditional parent");
    bool running = false;
    c::EquivalentExpressionsOptions task_options; task_options.in_running_task = [&] { return running; };
    c::EquivalentExpressions task(task_options);
    auto plan = std::make_shared<Probe>(a, false, false, c::TreePattern::PLAN_EXPRESSION);
    check(!task.add_expr(plan) && task.get_expr_state(plan), "planning can register PlanExpression");
    running = true;
    check(!task.add_expr(plan) && !task.get_expr_state(plan), "Task gate dynamically applies to both add and get");
    task.add_expr_tree(neg(plan)); running = false;
    check(count(task, plan) == 1 && !task.get_expr_state(neg(plan)), "Task gate rejects complete wrapped tree without descent");
    auto unresolved = std::make_shared<c::UnresolvedNamedLambdaVariable>(std::vector<std::string>{"v"});
    check(!task.add_expr(unresolved) && !task.get_expr_state(unresolved), "LAMBDA_VARIABLE add/get gate is consistent");
    task.add_expr_tree(neg(unresolved)); check(!task.get_expr_state(neg(unresolved)), "lambda pattern excludes entire containing tree");
    c::EquivalentExpressionsOptions fallback_options;
    auto fallback = std::make_shared<Probe>(x);
    fallback_options.is_codegen_fallback = [&](const Expr &e) { return e == fallback; };
    c::EquivalentExpressions fallback_eq(fallback_options); fallback_eq.add_expr_tree(fallback);
    check(count(fallback_eq, fallback) == 1 && !fallback_eq.get_expr_state(x), "fallback boundary registers itself but does not descend");
    auto shortcut_expr = std::make_shared<c::Or>(x, y);
    c::EquivalentExpressionsOptions shortcut_options; shortcut_options.skip_for_shortcut = true;
    c::EquivalentExpressions enabled(shortcut_options), disabled;
    enabled.add_expr_tree(shortcut_expr); disabled.add_expr_tree(shortcut_expr);
    check(!enabled.get_expr_state(x) && !enabled.get_expr_state(y) && count(disabled, x) == 1 && count(disabled, y) == 1,
        "ordinary shortcut recurses left.children, not left itself");
    c::EquivalentExpressions wrapped(shortcut_options), conditional_shortcut(shortcut_options);
    wrapped.add_expr_tree(neg(shortcut_expr));
    conditional_shortcut.add_expr_tree(std::make_shared<c::If>(shortcut_expr, a, b));
    check(count(wrapped, shortcut_expr) == 1 && !wrapped.get_expr_state(x) && count(conditional_shortcut, x) == 1 &&
        !conditional_shortcut.get_expr_state(shortcut_expr), "conditional shortcut registers left; ordinary wrapper registers OR then left children");
}
}
int main() { try { run(); std::cout << "EquivalentExpressions contracts passed\n"; return 0; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
