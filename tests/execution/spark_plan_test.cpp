#include "cspark/execution/spark_plan.hpp"
#include "cspark/execution/subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <atomic>
#include <iostream>
#include <thread>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("expected physical plan failure"); }
struct State {
    std::atomic<int> prepares{0}, rows{0}, columnar{0}, broadcast{0}, cleanups{0}, updates{0};
    std::atomic<int> fail_prepare{0}, fail_update{0};
    std::atomic<bool> fail_execute{false}, fatal_once{false};
};
// Lifecycle probe only: returning an empty RDD pointer proves no data execution.
// No fake RDD implementation, row codec, or old graph lowering is used.
class Probe final : public e::SparkPlan {
public:
    Probe(std::string label, Children children = {}, Expressions expressions = {}, std::shared_ptr<State> state = std::make_shared<State>())
        : state(std::move(state)), label_(std::move(label)), children_(std::move(children)), expressions_(std::move(expressions)) {}
    const Children &children() const override { return children_; }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return label_; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void cleanup_resources() const override { ++state->cleanups; SparkPlan::cleanup_resources(); }
    const std::shared_ptr<State> state;
protected:
    Expressions expression_arguments() const override { return expressions_; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Probe>(label_, std::move(children), expressions_, state); }
    Ptr copy_with_expressions(Expressions expressions) const override { return std::make_shared<Probe>(label_, children_, std::move(expressions), state); }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Probe &>(other);
        if (label_ != p.label_ || expressions_.size() != p.expressions_.size()) return false;
        for (size_t i = 0; i < expressions_.size(); ++i) if (!expressions_[i]->fast_equals(*p.expressions_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(label_); }
    void do_prepare() const override { ++state->prepares; if (state->fail_prepare.load() > 0) { --state->fail_prepare; throw std::runtime_error("prepare fixture failure"); } }
    BatchRDDPtr do_execute() const override {
        ++state->rows;
        if (state->fatal_once.exchange(false)) throw std::bad_alloc();
        if (state->fail_execute) throw std::runtime_error("execute fixture failure");
        return {};
    }
    BatchRDDPtr do_execute_columnar() const override { ++state->columnar; return {}; }
    std::any do_execute_broadcast() const override { ++state->broadcast; return std::shared_ptr<cspark::broadcast::Broadcast<int>>{}; }
private:
    const std::string label_;
    const Children children_;
    const Expressions expressions_;
};
class SubqueryProbe final : public e::BaseSubqueryExec {
public:
    SubqueryProbe(Ptr child, std::shared_ptr<State> state) : children_{std::move(child)}, state_(std::move(state)) {}
    const std::string &name() const override { static const std::string name = "subquery"; return name; }
    const Ptr &child() const override { return children_[0]; }
    const Children &children() const override { return children_; }
    std::string node_name() const override { return "SubqueryProbe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<SubqueryProbe>(children.at(0), state_); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "subquery has no ordinary expressions"); return std::make_shared<SubqueryProbe>(child(), state_); }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    void do_prepare() const override { ++state_->prepares; }
    BatchRDDPtr do_execute() const override { ++state_->rows; return {}; }
private:
    const Children children_;
    const std::shared_ptr<State> state_;
};
class SubqueryExpression final : public c::LeafLike<e::ExecSubqueryExpression> {
public:
    SubqueryExpression(std::shared_ptr<const e::BaseSubqueryExec> plan, std::shared_ptr<State> state, c::ExprId id = c::ExprId::new_expr_id())
        : LeafLike(Children{}), plan_(std::move(plan)), state_(std::move(state)), id_(id) {}
    const PlanPtr &plan() const override { return plan_; }
    c::ExprId expr_id() const override { return id_; }
    std::shared_ptr<const c::PlanExpression<e::BaseSubqueryExec>> with_new_plan(PlanPtr plan) const override {
        return std::make_shared<SubqueryExpression>(std::move(plan), state_, id_);
    }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    void update_result() const override { ++state_->updates; if (state_->fail_update.load() > 0) { --state_->fail_update; throw std::runtime_error("subquery update fixture failure"); } }
    std::string node_name() const override { return "SubqueryExpression"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { check(children.empty(), "subquery expression leaf"); return std::make_shared<SubqueryExpression>(plan_, state_, id_); }
    bool same_parameters(const c::Expression &other) const override {
        const auto &p = static_cast<const SubqueryExpression &>(other); return id_ == p.id_ && plan_->fast_equals(*p.plan_);
    }
    size_t parameter_hash() const override { return id_.hash_code(); }
private:
    const PlanPtr plan_;
    const std::shared_ptr<State> state_;
    const c::ExprId id_;
};
class EmptyExec final : public e::LeafExecNode {
public:
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "EmptyExec"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "empty leaf"); return std::make_shared<EmptyExec>(); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "empty leaf fields"); return std::make_shared<EmptyExec>(); }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    BatchRDDPtr do_execute() const override { return {}; }
};
void run() {
    auto child = std::make_shared<Probe>("child"); auto root = std::make_shared<Probe>("root", e::SparkPlan::Children{child});
    check(root->supports_row_based() && !root->supports_columnar() && !root->vector_types(), "fixed source mode defaults");
    check(dynamic_cast<const c::UnknownPartitioning *>(root->output_partitioning().get()) && root->output_partitioning()->num_partitions() == 0, "unknown partition count stays source zero, never SinglePartition");
    check(root->required_child_distribution().size() == 1 && dynamic_cast<const c::UnspecifiedDistribution *>(root->required_child_distribution()[0].get()) && root->required_child_ordering()[0].empty(), "source per-child unspecified requirements");
    root->prepare(); root->prepare(); root->execute(); root->execute();
    check(root->state->prepares == 1 && child->state->prepares == 1 && root->state->rows == 1, "idempotent preparation and cached doExecute");
    root->execute_columnar(); root->execute_columnar(); root->execute_broadcast<int>(); root->execute_broadcast<int>();
    check(root->state->columnar == 1 && root->state->broadcast == 1, "execution modes have independent LazyTry caches");
    rejects([&] { root->execute_broadcast<double>(); });
    auto failing = std::make_shared<Probe>("failed"); failing->state->fail_execute = true;
    rejects([&] { failing->execute(); }); failing->state->fail_execute = false; rejects([&] { failing->execute(); });
    check(failing->state->rows == 1, "application execution failure is cached, not silently retried");
    auto fatal = std::make_shared<Probe>("fatal"); fatal->state->fatal_once = true;
    rejects([&] { fatal->execute(); }); fatal->execute(); check(fatal->state->rows == 2, "allocation failure remains retryable under LazyTry contract");
    auto retry = std::make_shared<Probe>("retry"); retry->state->fail_prepare = 1;
    rejects([&] { retry->execute(); }); retry->execute(); check(retry->state->prepares == 2 && retry->state->rows == 1, "prepare failure does not complete prepared state or execution cache");
    auto canonical = std::make_shared<Probe>("canonical"); auto normalized = canonical->canonicalized();
    rejects([&] { normalized->execute(); }); rejects([&] { normalized->execute_columnar(); }); rejects([&] { normalized->execute_broadcast<int>(); });
    check(canonical->state->rows == 0 && canonical->state->columnar == 0 && canonical->state->broadcast == 0, "SPARK-21619 canonicalized plans never invoke execution callbacks");
    auto copied = root->clone(); copied->execute(); check(copied->id() != root->id() && root->state->rows == 2, "copy receives a fresh id and fresh execution cache");
    auto logical_root = std::make_shared<c::OneRowRelation>(), logical_subtree = std::make_shared<c::OneRowRelation>();
    auto grandchild = std::make_shared<Probe>("grandchild"); auto boundary = std::make_shared<Probe>("boundary", e::SparkPlan::Children{grandchild});
    auto sibling = std::make_shared<Probe>("sibling"); auto ancestor = std::make_shared<Probe>("ancestor", e::SparkPlan::Children{boundary, sibling});
    boundary->set_logical_link(logical_subtree); ancestor->set_logical_link(logical_root);
    check(ancestor->logical_link() == logical_root && sibling->logical_link() == logical_root && boundary->logical_link() == logical_subtree && grandchild->logical_link() == logical_subtree, "explicit logical subtree boundary stops inherited tag propagation");
    check(ancestor->clone()->logical_link() == logical_root, "ordinary copies retain logical-link tags");
    ancestor->cleanup_resources(); check(grandchild->state->cleanups == 1 && sibling->state->cleanups == 1, "default resource cleanup traverses children");
    auto sub_state = std::make_shared<State>(); auto sub = std::make_shared<SubqueryProbe>(std::make_shared<Probe>("sub-input"), sub_state);
    auto expression = std::make_shared<SubqueryExpression>(sub, sub_state);
    auto hosting = std::make_shared<Probe>("host", e::SparkPlan::Children{}, e::SparkPlan::Expressions{expression});
    check(e::ExecSubqueryExpression::has_subquery(expression) && !e::ExecSubqueryExpression::has_subquery(c::Literal::true_literal()), "physical subquery type recognition");
    check(hosting->subqueries().size() == 1 && hosting->subqueries()[0] == sub, "QueryPlan discovers subtype PlanExpression<BaseSubqueryExec> in SparkPlan family");
    hosting->execute(); hosting->execute(); check(sub_state->prepares == 1 && sub_state->updates == 1 && hosting->state->rows == 1, "prepareSubqueries -> waitForSubqueries -> cached query; successful waits clear list");
    auto rewrite = hosting->transform_up_with_subqueries([&](const e::SparkPlan::Ptr &p) -> std::optional<e::SparkPlan::Ptr> {
        if (p->node_name() == "sub-input") return std::make_shared<Probe>("rewritten"); return {};
    });
    check(rewrite->subqueries()[0]->children()[0]->node_name() == "rewritten", "subtype plan is rewritten through common QueryPlan traversal");
    rejects([&] { expression->with_new_plan_node(std::make_shared<Probe>("wrong subtype")); });
    auto update_state = std::make_shared<State>(); update_state->fail_update = 1;
    auto update_sub = std::make_shared<SubqueryProbe>(std::make_shared<Probe>("update-input"), update_state);
    auto update = std::make_shared<Probe>("update-host", e::SparkPlan::Children{}, e::SparkPlan::Expressions{std::make_shared<SubqueryExpression>(update_sub, update_state)});
    rejects([&] { update->execute(); }); check(update->state->rows == 0, "subquery failure precedes doExecute cache");
    update->execute(); check(update_state->updates == 2 && update->state->rows == 1, "failed wait retains pending list and can retry");
    auto prep_state = std::make_shared<State>(); auto prep_sub = std::make_shared<SubqueryProbe>(std::make_shared<Probe>("prepare-input"), prep_state);
    auto prep = std::make_shared<Probe>("prepare-host", e::SparkPlan::Children{}, e::SparkPlan::Expressions{std::make_shared<SubqueryExpression>(prep_sub, prep_state)});
    prep->state->fail_prepare = 1; rejects([&] { prep->execute(); }); prep->execute();
    check(prep_state->prepares == 1 && prep_state->updates == 2, "source prepare failure retains and then appends subquery occurrences on retry");
    auto concurrent = std::make_shared<Probe>("concurrent"); std::vector<std::thread> threads;
    for (int i = 0; i < 12; ++i) threads.emplace_back([&] { concurrent->execute(); });
    for (auto &thread : threads) thread.join();
    check(concurrent->state->prepares == 1 && concurrent->state->rows == 1, "concurrent preparation and execution initialize once");
    check(e::UnaryExecNode::unapply(root).has_value() && !e::UnaryExecNode::unapply(ancestor) && !e::UnaryExecNode::unapply(logical_root), "unary extractor is structural, not restricted to UnaryExecNode inheritance");
    auto empty = std::make_shared<EmptyExec>();
    check(empty->produced_attributes().empty() && empty->required_child_distribution().empty() && empty->verbose_string_with_operator_id().find("Output: []") != std::string::npos, "leaf family source properties and formatted output");
}
}
int main() { try { run(); std::cout << "SparkPlan tree and execution lifecycle contracts passed\n"; return 0; } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
