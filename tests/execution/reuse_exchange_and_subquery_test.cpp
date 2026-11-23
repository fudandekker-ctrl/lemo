#include "cspark/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "cspark/execution/reused_subquery_exec.hpp"
#include "cspark/execution/subquery.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include <iostream>
#include <set>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// ReuseExchangeAndSubquery.scala:38-76, basicPhysicalOperators.scala:901-916,
// ReuseExchangeAndSubquerySuite SPARK-32041 and SubquerySuite whole-plan reuse.
// Fixtures implement real permanent tree roles, never a data computation backend.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace x = e::exchange;
using PP = e::SparkPlan::Ptr;
using Children = e::SparkPlan::Children;
using Expressions = e::SparkPlan::Expressions;
using Attributes = e::SparkPlan::Attributes;
using Rule = e::reuse::ReuseExchangeAndSubquery;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void fails_with(F f, const std::string &message) {
    try { f(); } catch (const std::runtime_error &error) {
        check(error.what() == message, "delegated failure must retain its message"); return;
    }
    throw std::runtime_error("expected delegated failure");
}
bool same_expressions(const Expressions &a, const Expressions &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
class Plan final : public e::SparkPlan {
public:
    Plan(std::string label, Children children = {}, Expressions expressions = {}, Attributes output = {})
        : label_(std::move(label)), children_(std::move(children)), expressions_(std::move(expressions)), output_(std::move(output)) {}
    const Children &children() const override { return children_; }
    Attributes output() const override { return output_; }
    std::string node_name() const override { return label_; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override {
        auto result = expressions_; result.insert(result.end(), output_.begin(), output_.end()); return result;
    }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Plan>(label_, children, expressions_, output_); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes output;
        for (size_t i = expressions_.size(); i < expressions.size(); ++i) {
            auto attribute = std::dynamic_pointer_cast<const c::Attribute>(expressions[i]);
            check(bool(attribute), "fixture output remains Attribute"); output.push_back(attribute);
        }
        expressions.resize(expressions_.size());
        return std::make_shared<Plan>(label_, children_, expressions, output);
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Plan &>(other);
        return label_ == p.label_ && same_expressions(expression_arguments(), p.expression_arguments());
    }
    // Deliberate collisions distinguish structural equality from hash identity.
    size_t parameter_hash() const override { return 7; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("no data backend in reuse fixture"); }
private:
    const std::string label_;
    const Children children_;
    const Expressions expressions_;
    const Attributes output_;
};
struct State { int prepares = 0, executes = 0, prepare_failures = 0; bool fail = false; };
class Subquery final : public e::BaseSubqueryExec {
public:
    explicit Subquery(Ptr child, std::shared_ptr<State> state = std::make_shared<State>())
        : children_{std::move(child)}, state_(std::move(state)) {}
    const std::string &name() const override { static const std::string name = "fixture-subquery"; return name; }
    const Ptr &child() const override { return children_[0]; }
    const Children &children() const override { return children_; }
    std::string node_name() const override { return "Subquery"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Subquery>(children.at(0), state_); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "no subquery expression fields"); return std::make_shared<Subquery>(child(), state_);
    }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 7; }
    void do_prepare() const override {
        ++state_->prepares;
        if (state_->prepare_failures > 0) {
            --state_->prepare_failures; throw std::runtime_error("subquery prepare marker");
        }
    }
    BatchRDDPtr do_execute() const override {
        ++state_->executes;
        if (state_->fail) throw std::runtime_error("subquery execute marker");
        return {}; // Lifecycle handoff only, not a row result or executeCollect.
    }
private:
    const Children children_;
    const std::shared_ptr<State> state_;
};
class SubqueryExpression final : public c::LeafLike<e::ExecSubqueryExpression> {
public:
    explicit SubqueryExpression(PlanPtr plan, c::ExprId id = c::ExprId::new_expr_id())
        : LeafLike(Children{}), plan_(std::move(plan)), id_(id) {}
    const PlanPtr &plan() const override { return plan_; }
    c::ExprId expr_id() const override { return id_; }
    std::shared_ptr<const c::PlanExpression<e::BaseSubqueryExec>> with_new_plan(PlanPtr plan) const override {
        return std::make_shared<SubqueryExpression>(std::move(plan), id_);
    }
    void update_result() const override { throw std::logic_error("native scalar result not installed"); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "SubqueryExpression"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "subquery expression is leaf"); return std::make_shared<SubqueryExpression>(plan_, id_);
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &p = static_cast<const SubqueryExpression &>(other);
        return id_ == p.id_ && plan_->fast_equals(*p.plan_);
    }
    size_t parameter_hash() const override { return 7; }
    Ptr compute_canonicalized() const override {
        return std::make_shared<SubqueryExpression>(
            std::dynamic_pointer_cast<const e::BaseSubqueryExec>(plan_->canonicalized()), c::ExprId(0));
    }
private:
    const PlanPtr plan_;
    const c::ExprId id_;
};
auto input(const std::string &label = "input") { return std::make_shared<Plan>(label); }
auto exchange(PP child) { return std::make_shared<x::ShuffleExchangeExec>(c::SinglePartition::instance(), std::move(child)); }
auto subquery(PP child) { return std::make_shared<Subquery>(std::move(child)); }
auto expression(std::shared_ptr<const e::BaseSubqueryExec> plan) { return std::make_shared<SubqueryExpression>(std::move(plan)); }
auto sub_at(PP plan, size_t index) {
    auto expression = std::dynamic_pointer_cast<const e::ExecSubqueryExpression>(plan->expressions().at(index));
    check(bool(expression), "expected physical subquery expression"); return expression->plan();
}
auto reused_exchange(PP plan) {
    auto reused = std::dynamic_pointer_cast<const x::ReusedExchangeExec>(plan);
    check(bool(reused), "expected ReusedExchangeExec"); return reused;
}
auto reused_subquery(PP plan) {
    auto reused = std::dynamic_pointer_cast<const e::ReusedSubqueryExec>(plan);
    check(bool(reused), "expected ReusedSubqueryExec"); return reused;
}
void assert_reachable_anchors(PP plan) {
    std::set<const e::SparkPlan *> exchanges, subqueries;
    std::vector<PP> exchange_anchors, subquery_anchors;
    plan->foreach_with_subqueries([&](const PP &node) {
        if (dynamic_cast<const x::Exchange *>(node.get())) exchanges.insert(node.get());
        if (dynamic_cast<const Subquery *>(node.get())) subqueries.insert(node.get());
        if (auto reused = std::dynamic_pointer_cast<const x::ReusedExchangeExec>(node)) exchange_anchors.push_back(reused->child());
        if (auto reused = std::dynamic_pointer_cast<const e::ReusedSubqueryExec>(node)) subquery_anchors.push_back(reused->child());
    });
    check(!exchange_anchors.empty(), "fixture must exercise exchange reuse");
    for (const auto &anchor : exchange_anchors) check(exchanges.count(anchor.get()) != 0, "SPARK-32041 exchange anchor remains in whole plan");
    for (const auto &anchor : subquery_anchors) check(subqueries.count(anchor.get()) != 0, "whole-plan reused subquery anchor remains reachable");
}
void switches() {
    for (bool exchange_enabled : {false, true}) for (bool subquery_enabled : {false, true}) {
        auto first_exchange = exchange(input()), second_exchange = exchange(input());
        auto first_subquery = subquery(input("scalar")), second_subquery = subquery(input("scalar"));
        auto root = std::make_shared<Plan>("root", Children{first_exchange, second_exchange},
            Expressions{expression(first_subquery), expression(second_subquery)});
        auto result = Rule(exchange_enabled, subquery_enabled).apply(root);
        check(result->children()[0] == first_exchange, "first exchange representative preserves identity");
        if (exchange_enabled) check(reused_exchange(result->children()[1])->child() == first_exchange, "exchange switch on");
        else check(result->children()[1] == second_exchange, "exchange switch off");
        check(sub_at(result, 0) == first_subquery, "first subquery representative preserves identity");
        if (subquery_enabled) check(reused_subquery(sub_at(result, 1))->child() == first_subquery, "subquery switch on");
        else check(sub_at(result, 1) == second_subquery, "subquery switch off");
        if (!exchange_enabled && !subquery_enabled) check(result == root, "both switches off return original plan");
    }
}
void whole_plan_and_nested_reuse() {
    auto first = exchange(input());
    auto scalar = subquery(exchange(input()));
    auto nested = subquery(std::make_shared<Plan>("nested", Children{}, Expressions{expression(subquery(exchange(input())))}));
    auto root = std::make_shared<Plan>("root", Children{first, exchange(input())},
        Expressions{expression(scalar), expression(nested)});
    auto result = Rule().apply(root);
    check(reused_exchange(result->children()[1])->child() == first, "main exchange first representative");
    auto direct = sub_at(result, 0);
    check(reused_exchange(direct->child())->child() == first, "exchange table shared with direct subquery");
    auto outer = sub_at(result, 1);
    auto inner = reused_subquery(sub_at(outer->child(), 0));
    check(inner->child() == direct, "subquery table shared through recursively nested expressions");
    assert_reachable_anchors(result);
    auto exchange_only = Rule(true, false).apply(root);
    auto unshared_direct = sub_at(exchange_only, 0);
    auto unshared_inner = sub_at(sub_at(exchange_only, 1)->child(), 0);
    check(!std::dynamic_pointer_cast<const e::ReusedSubqueryExec>(unshared_inner) &&
        reused_exchange(unshared_direct->child())->child() == first &&
        reused_exchange(unshared_inner->child())->child() == first,
        "disabled subquery reuse still recursively rewrites exchanges in nested subqueries");
    // Repeated nested Exchanges remove complete duplicate subtrees. Their
    // surviving reuse fields must reference representatives still in the tree.
    auto branch = [] { return exchange(std::make_shared<Plan>("branch", Children{exchange(input())})); };
    auto nested_exchanges = Rule().apply(std::make_shared<Plan>("root", Children{branch(), branch(), exchange(input())},
        Expressions{expression(subquery(branch())), expression(subquery(branch()))}));
    assert_reachable_anchors(nested_exchanges);
}
void collision_and_invocation_scope() {
    auto a = exchange(input("A")), b = exchange(input("B"));
    check(a->canonicalized()->hash_code() == b->canonicalized()->hash_code() && !a->same_result(*b), "deliberate canonical exchange hash collision");
    auto sa = subquery(input("A")), sb = subquery(input("B"));
    check(sa->canonicalized()->hash_code() == sb->canonicalized()->hash_code() && !sa->same_result(*sb), "deliberate canonical subquery hash collision");
    auto result = Rule().apply(std::make_shared<Plan>("root", Children{a, b, exchange(input("A")), exchange(input("B"))},
        Expressions{expression(sa), expression(sb), expression(subquery(input("A"))), expression(subquery(input("B")))}));
    check(result->children()[1] == b && reused_exchange(result->children()[2])->child() == a && reused_exchange(result->children()[3])->child() == b, "collision buckets compare full exchange structure");
    check(sub_at(result, 1) == sb && reused_subquery(sub_at(result, 2))->child() == sa && reused_subquery(sub_at(result, 3))->child() == sb, "collision buckets compare full subquery structure");
    Rule rule;
    rule.apply(std::make_shared<Plan>("first", Children{a}, Expressions{expression(sa)}));
    auto fresh = exchange(input("A")); auto fresh_sub = subquery(input("A"));
    auto next = rule.apply(std::make_shared<Plan>("next", Children{fresh}, Expressions{expression(fresh_sub)}));
    check(next->children()[0] == fresh && sub_at(next, 0) == fresh_sub, "each apply owns fresh tables");
    // Existing wrappers are leaves: a later pass retains the same anchor rather
    // than descending into the retained field or wrapping it a second time.
    auto again = rule.apply(result);
    check(reused_exchange(again->children()[2])->child() == a, "second pass does not stack exchange wrappers");
    check(reused_subquery(sub_at(again, 2))->child() == sa, "second pass does not stack subquery wrappers");
    assert_reachable_anchors(again);
}
void output_remapping() {
    auto a = std::make_shared<c::AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = a->new_instance()->to_attribute();
    auto make_exchange = [](c::AttributePtr attribute) {
        return std::make_shared<x::ShuffleExchangeExec>(
            std::make_shared<c::HashPartitioning>(c::Expression::Children{attribute}, 3),
            std::make_shared<Plan>("input", Children{}, Expressions{}, Attributes{attribute}));
    };
    auto first = make_exchange(a), second = make_exchange(b);
    check(a->expr_id() != b->expr_id() && first->same_result(*second), "canonical equality normalizes distinct output ExprIds");
    auto result = Rule().apply(std::make_shared<Plan>("root", Children{first, second}));
    auto reused = reused_exchange(result->children()[1]);
    check(reused->child() == first && reused->output()[0] == b, "reuse preserves consumer output identity");
    auto partitioning = std::dynamic_pointer_cast<const c::HashPartitioning>(reused->output_partitioning());
    check(partitioning && partitioning->expressions()[0] == b && partitioning->num_partitions() == 3, "reuse remaps anchor partition key to consumer identity");
}
void wrapper_lifecycle_and_leaf_boundary() {
    auto state = std::make_shared<State>();
    auto attribute = std::make_shared<c::AttributeReference>("value", duckdb::LogicalType::INTEGER);
    auto leaf = std::make_shared<Plan>("input", Children{}, Expressions{}, Attributes{attribute});
    auto source = std::make_shared<Subquery>(exchange(leaf), state);
    auto wrapper = std::make_shared<e::ReusedSubqueryExec>(source);
    check(wrapper->children().empty() && wrapper->child() == source, "subquery wrapper retains non-child field");
    check(wrapper->output().at(0) == attribute, "wrapper preserves source output identity");
    check(wrapper->name() == source->name() && wrapper->output() == source->output() &&
        wrapper->output_partitioning() == source->output_partitioning() && wrapper->output_ordering() == source->output_ordering(), "wrapper delegates source properties");
    auto clone = std::dynamic_pointer_cast<const e::ReusedSubqueryExec>(wrapper->clone());
    check(clone && clone->child() == source && clone->id() != wrapper->id(), "wrapper clone shares source with fresh lifecycle");
    int visits = 0;
    wrapper->foreach([&](const PP &) { ++visits; });
    check(visits == 1, "ordinary traversal does not visit retained subquery");
    check(Rule().apply(wrapper) == wrapper, "rule pruning does not rewrite a wrapper's retained field");
    check(wrapper->same_result(*source) && source->same_result(*wrapper), "wrapper canonical identity is underlying subquery");
    wrapper->prepare(); wrapper->prepare(); clone->prepare();
    check(state->prepares == 1, "prepare delegates once to shared source");
    check(!wrapper->execute() && !wrapper->execute() && !clone->execute() && state->executes == 1, "execute delegates once without claiming row collection");
    auto preparation = std::make_shared<State>(); preparation->prepare_failures = 1;
    auto retrying = std::make_shared<e::ReusedSubqueryExec>(std::make_shared<Subquery>(input(), preparation));
    fails_with([&] { retrying->prepare(); }, "subquery prepare marker");
    retrying->prepare(); retrying->prepare();
    check(preparation->prepares == 2, "failed prepare remains visible and successful retry prepares source once");
    auto failure = std::make_shared<State>(); failure->fail = true;
    auto failing_source = std::make_shared<Subquery>(input(), failure);
    auto failing = std::make_shared<e::ReusedSubqueryExec>(failing_source);
    auto other = std::make_shared<e::ReusedSubqueryExec>(failing_source);
    fails_with([&] { failing->execute(); }, "subquery execute marker");
    fails_with([&] { failing->execute(); }, "subquery execute marker");
    fails_with([&] { other->execute(); }, "subquery execute marker");
    check(failure->prepares == 1 && failure->executes == 1, "failure remains visible and cached across wrappers");
}
} // namespace
int main() {
    try {
        switches(); whole_plan_and_nested_reuse(); collision_and_invocation_scope();
        output_remapping(); wrapper_lifecycle_and_leaf_boundary();
        std::cout << "reuse_exchange_and_subquery_test passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
