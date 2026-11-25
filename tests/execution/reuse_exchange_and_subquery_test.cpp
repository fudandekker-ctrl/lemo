#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
#include "lemo/execution/subquery.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include <iostream>
#include <set>
#include "managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/adaptive/reuse_adaptive_subquery.hpp"

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// ReuseExchangeAndSubquery.scala:38-76, basicPhysicalOperators.scala:901-916,
// ReuseExchangeAndSubquerySuite SPARK-32041 and SubquerySuite whole-plan reuse.
// Fixtures implement real permanent tree roles, never a data computation backend.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace x = e::exchange;
using lemo::test::physical::make;
using lemo::test::physical::cast;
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
    using StoredChildren = c::FieldCodec<Children>::Stored;
    using StoredExpressions = c::FieldCodec<Expressions>::Stored;
    using StoredAttrs = c::FieldCodec<Attributes>::Stored;
    struct GCArgs { PreparedOrigin origin; std::tuple<std::string, StoredChildren, StoredExpressions, StoredAttrs> fields; };
    friend struct c::NodeFactory<Plan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, std::string label, Children children = {}, Expressions expressions = {}, Attributes output = {}) {
        return {capture_origin(), {std::move(label), c::FieldCodec<Children>::store(access, children), c::FieldCodec<Expressions>::store(access, expressions), c::FieldCodec<Attributes>::store(access, output)}};
    }
public:
    Plan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<1>()); }
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<3>()); }
    std::string node_name() const override { return fields_.get<0>(); }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlan::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto result = ordinary_expressions(); auto attrs = output(); result.insert(result.end(), attrs.begin(), attrs.end()); return result; }
    Ptr copy_with_children(Children children) const override { return make<Plan>(node_name(), children, ordinary_expressions(), output()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes attrs; const auto count = ordinary_expressions().size();
        for (size_t i = count; i < expressions.size(); ++i) { auto attribute = cast<c::Attribute>(expressions[i]); check(bool(attribute), "fixture output remains Attribute"); attrs.push_back(attribute); }
        expressions.resize(count);
        return make<Plan>(node_name(), Children(children().begin(), children().end()), expressions, attrs);
    }
    bool same_parameters(const SparkPlan &other) const override { const auto &p = static_cast<const Plan &>(other); return node_name() == p.node_name() && same_expressions(expression_arguments(), p.expression_arguments()); }
    size_t parameter_hash() const override { return 7; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("no data backend in reuse fixture"); }
private:
    Expressions ordinary_expressions() const { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredExpressions>::read(access, fields_.get<2>()); }
    c::PlanningFields<std::string, StoredChildren, StoredExpressions, StoredAttrs> fields_;
};
class State final : public e::PlanningHeapObject {
    struct GCArgs {};
    friend struct c::NodeFactory<State>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    using Ptr = e::PlanningBorrow<const State>;
    State(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access), fields_(std::make_tuple(0, 0, 0, false)) {}
    int &prepares() const { return fields_.get<0>(); }
    int &executes() const { return fields_.get<1>(); }
    int &prepare_failures() const { return fields_.get<2>(); }
    bool &fail() const { return fields_.get<3>(); }
private:
    mutable c::PlanningFields<int, int, int, bool> fields_;
};
class Subquery final : public e::BaseSubqueryExec {
    struct GCArgs { PreparedOrigin origin; std::tuple<std::vector<cppgc::Member<const e::SparkPlan>>, cppgc::Member<const State>> fields; };
    friend struct c::NodeFactory<Subquery>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr child, State::Ptr state = {}) {
        if (!state) state = make<State>();
        return {capture_origin(), {c::FieldCodec<Children>::store(access, Children{child}), access.member(state)}};
    }
public:
    Subquery(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseSubqueryExec(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { BaseSubqueryExec::Trace(visitor); fields_.Trace(visitor); }
    const std::string &name() const override { static const std::string name = "fixture-subquery"; return name; }
    Ptr child() const override { return c::CurrentAccess::get().local(fields_.get<0>().at(0)); }
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<0>()); }
    std::string node_name() const override { return "Subquery"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return make<Subquery>(children.at(0), state()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "no subquery expression fields"); return make<Subquery>(child(), state());
    }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 7; }
    void do_prepare() const override {
        ++state()->prepares();
        if (state()->prepare_failures() > 0) {
            --state()->prepare_failures(); throw std::runtime_error("subquery prepare marker");
        }
    }
    e::PlanningRDD::Ptr do_execute() const override {
        ++state()->executes();
        if (state()->fail()) throw std::runtime_error("subquery execute marker");
        return {}; // Lifecycle handoff only, not a row result or executeCollect.
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::PlanningFields<std::vector<cppgc::Member<const e::SparkPlan>>, cppgc::Member<const State>> fields_;
};
class SubqueryExpression final : public c::LeafLike<e::ExecSubqueryExpression> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const e::BaseSubqueryExec>, c::ExprId> fields; };
    friend struct c::NodeFactory<SubqueryExpression>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PlanPtr plan, c::ExprId id = c::ExprId::new_expr_id()) { return {capture_origin(), prepare_children(access, {}), {access.member(plan), id}}; }
public:
    SubqueryExpression(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    PlanPtr plan() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::ExprId expr_id() const override { return fields_.get<1>(); }
    e::PlanningBorrow<const c::PlanExpression<e::BaseSubqueryExec>> with_new_plan(PlanPtr plan) const override {
        return make<SubqueryExpression>(std::move(plan), expr_id());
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
        check(children.empty(), "subquery expression is leaf"); return make<SubqueryExpression>(plan(), expr_id());
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &p = static_cast<const SubqueryExpression &>(other);
        return expr_id() == p.expr_id() && plan()->fast_equals(*p.plan());
    }
    size_t parameter_hash() const override { return 7; }
    Ptr compute_canonicalized() const override {
        return make<SubqueryExpression>(
            cast<e::BaseSubqueryExec>(plan()->canonicalized()), c::ExprId(0));
    }
private:
    c::PlanningFields<cppgc::Member<const e::BaseSubqueryExec>, c::ExprId> fields_;
};
auto input(const std::string &label = "input") { return make<Plan>(label); }
auto exchange(PP child) { return make<x::ShuffleExchangeExec>(c::SinglePartition::instance(), std::move(child)); }
auto subquery(PP child) { return make<Subquery>(std::move(child)); }
auto expression(e::PlanningBorrow<const e::BaseSubqueryExec> plan) { return make<SubqueryExpression>(std::move(plan)); }
auto sub_at(PP plan, size_t index) {
    auto expression = cast<e::ExecSubqueryExpression>(plan->expressions()[index]);
    check(bool(expression), "expected physical subquery expression"); return expression->plan();
}
auto reused_exchange(PP plan) {
    auto reused = cast<x::ReusedExchangeExec>(plan);
    check(bool(reused), "expected ReusedExchangeExec"); return reused;
}
auto reused_subquery(PP plan) {
    auto reused = cast<e::ReusedSubqueryExec>(plan);
    check(bool(reused), "expected ReusedSubqueryExec"); return reused;
}
void assert_reachable_anchors(PP plan) {
    std::set<const e::SparkPlan *> exchanges, subqueries;
    std::vector<PP> exchange_anchors, subquery_anchors;
    plan->foreach_with_subqueries([&](const PP &node) {
        if (bool(cast<x::Exchange>(node))) exchanges.insert(&*node);
        if (bool(cast<Subquery>(node))) subqueries.insert(&*node);
        if (auto reused = cast<x::ReusedExchangeExec>(node)) exchange_anchors.push_back(reused->child());
        if (auto reused = cast<e::ReusedSubqueryExec>(node)) subquery_anchors.push_back(reused->child());
    });
    check(!exchange_anchors.empty(), "fixture must exercise exchange reuse");
    for (const auto &anchor : exchange_anchors) check(exchanges.count(&*anchor) != 0, "SPARK-32041 exchange anchor remains in whole plan");
    for (const auto &anchor : subquery_anchors) check(subqueries.count(&*anchor) != 0, "whole-plan reused subquery anchor remains reachable");
}
class AdaptiveSession final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>>;
    friend struct c::NodeFactory<AdaptiveSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {c::qualify_native(c::NativeSQLConfLease::create())}; }
public:
    AdaptiveSession(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
    auto configuration() const { return fields_.get<0>().get().get(); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return configuration(); }
    class Scope final : public ActiveScope {
        lemo::sql::internal::SQLConf::ExistingScope scope_;
    public:
        explicit Scope(lemo::sql::internal::SQLConf::Ptr conf) : scope_(std::move(conf)) {}
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(configuration()); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("unused creation fixture analyzer"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("unused creation fixture optimizer"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("unused creation fixture planner"); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr plan) const override { return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override { throw std::logic_error("unused creation fixture batch checker"); }
    void analysis_error(e::PlanningBorrow<const e::QueryExecution>, c::PlanningFailure::Ptr) const override { throw std::logic_error("unused creation fixture analysis error"); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>> fields_;
};
namespace aq = e::adaptive;
auto adaptive_context() {
    auto session = make<AdaptiveSession>();
    return make<aq::AdaptiveExecutionContext>(session,
        make<e::QueryExecution>(session, make<c::LocalRelation>(c::LogicalPlan::Attributes{})));
}
void adaptive_subquery_reuse() {
    auto conf = lemo::test::initialize_planner_conf();
    check(conf->subquery_reuse_enabled(), "source reuseSubquery default true");
    auto context = adaptive_context(); auto rule = make<aq::ReuseAdaptiveSubquery>(context);
    auto first = subquery(input("adaptive-scalar")), second = subquery(input("adaptive-scalar"));
    auto first_expr = expression(first), second_expr = expression(second);
    auto root = make<Plan>("root",Children{},Expressions{first_expr,second_expr});
    auto result = rule->apply(root);
    check(result->expressions()[0] == first_expr && sub_at(result,0) == first,
        "first representative retains both expression and actual subquery identities");
    check(reused_subquery(sub_at(result,1))->child() == first &&
        cast<e::ExecSubqueryExpression>(result->expressions()[1])->expr_id() == second_expr->expr_id(),
        "canonical duplicate wraps first representative while preserving expression ID");
    auto same = make<Plan>("root",Children{},Expressions{expression(first),expression(first)});
    check(rule->apply(same) == same,"same-object cache hits do not add wrappers");
    auto later = make<Plan>("later",Children{},Expressions{expression(subquery(input("adaptive-scalar")))});
    auto later_rule = make<aq::ReuseAdaptiveSubquery>(context);
    check(reused_subquery(sub_at(later_rule->apply(later),0))->child() == first,
        "same query Context shares cache across rule instances and apply calls");
    auto isolated = make<aq::ReuseAdaptiveSubquery>(adaptive_context());
    check(isolated->apply(later) == later,"independent Context cannot reuse a different query representative");
    auto distinct = subquery(input("different-canonical"));
    auto collision = make<Plan>("collision",Children{},Expressions{expression(distinct)});
    check(rule->apply(collision) == collision && context->find_subquery(distinct->canonicalized()) == distinct,
        "same fixture hash does not merge unequal canonical plans");
    auto disabled = subquery(input("disabled"));
    auto disabled_root = make<Plan>("disabled-root",Children{},Expressions{expression(disabled)});
    conf->set_conf_string("spark.sql.execution.reuseSubquery","false");
    check(rule->apply(disabled_root) == disabled_root && !context->find_subquery(disabled->canonicalized()),
        "disabled source flag returns without touching shared cache");
    conf->set_conf_string("spark.sql.execution.reuseSubquery","true");
    auto nested = make<Plan>("nested",Children{later});
    check(reused_subquery(sub_at(rule->apply(nested)->children()[0],0))->child() == first,
        "transformAllExpressions visits expressions on physical child nodes");
    auto inner = subquery(input("not-traversed-inner"));
    auto outer = subquery(make<Plan>("outer-body",Children{},Expressions{expression(inner)}));
    auto outer_root = make<Plan>("outer-root",Children{},Expressions{expression(outer)});
    check(rule->apply(outer_root) == outer_root && !context->find_subquery(inner->canonicalized()),
        "source does not recursively optimize expressions inside a retained subquery plan");
    auto already_reused = make<e::ReusedSubqueryExec>(first);
    auto wrapped = make<Plan>("wrapped",Children{},Expressions{expression(already_reused)});
    check(reused_subquery(sub_at(rule->apply(wrapped),0))->child() == first,
        "preexisting wrapper uses same underlying canonical key and cached representative");
}
void adaptive_reuse_across_frames() {
    lemo::test::initialize_planner_conf();
    e::PlanningHeapHost host;
    e::PlanningRoot<const aq::ReuseAdaptiveSubquery> root;
    int64_t representative_id = 0;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto context = adaptive_context(); auto rule = make<aq::ReuseAdaptiveSubquery>(context);
        auto first = subquery(input("frame-shared")); representative_id = first->id();
        auto plan = make<Plan>("first",Children{},Expressions{expression(first)});
        check(rule->apply(plan) == plan,"first frame caches actual representative");
        root = access.export_root(rule);
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto later = make<Plan>("second",Children{},Expressions{expression(subquery(input("frame-shared")))});
        check(reused_subquery(sub_at(access.borrow(root)->apply(later),0))->child()->id() == representative_id,
            "rule Member retains shared Context and original cached representative across frame and GC");
    });
    root.reset(); host.collect(); host.close();
}
// SubqueryAdaptiveBroadcastExec.scala: source is an intermediate plan, not
// a broadcast result producer. These assertions deliberately never collect rows.
void adaptive_broadcast_placeholder() {
    using DPP = e::SubqueryAdaptiveBroadcastExec;
    auto a = make<c::AttributeReference>("key",duckdb::LogicalType::INTEGER);
    auto b = a->new_instance()->to_attribute();
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto left = make<Plan>("build",Children{},Expressions{},Attributes{a});
    auto right = make<Plan>("build",Children{},Expressions{},Attributes{b});
    auto first = make<DPP>("dynamicpruning#1",std::vector<int32_t>{0},true,logical,Expressions{a},left);
    auto second = make<DPP>("dynamicpruning#2",std::vector<int32_t>{0},true,logical,Expressions{b},right);
    check(first->name() == "dynamicpruning#1" && first->indices() == std::vector<int32_t>{0} &&
        first->only_in_broadcast() && first->build_plan() == logical && first->build_keys()[0] == a &&
        first->children().size() == 1 && first->child() == left,"all original DPP placeholder fields and unary child retained");
    check(first->output()[0] == a && *first->output_partitioning() == *left->output_partitioning() &&
        first->output_ordering().size() == left->output_ordering().size(),"BaseSubqueryExec output and properties delegate to child");
    check(first->expressions().size() == 1 && first->expressions()[0] == a,
        "build keys are expressions; retained logical build plan is not an ordinary child or expression");
    auto normalized = cast<DPP>(first->canonicalized());
    check(normalized && normalized->name() == "dpp" && normalized->build_plan() == logical &&
        normalized->indices() == first->indices() && normalized->only_in_broadcast() &&
        normalized->child() == left->canonicalized(),"source canonicalization replaces only name, normalized keys and child");
    check(first->same_result(*second),"canonical key normalization uses physical child output ordinals, not original ExprIds or name");
    auto different_flag = make<DPP>("other",std::vector<int32_t>{0},false,logical,Expressions{a},left);
    auto different_indices = make<DPP>("other",std::vector<int32_t>{1},true,logical,Expressions{a},left);
    auto different_logical = make<DPP>("other",std::vector<int32_t>{0},true,
        make<c::LocalRelation>(c::LogicalPlan::Attributes{}),Expressions{a},left);
    check(!first->same_result(*different_flag) && !first->same_result(*different_indices) && !first->same_result(*different_logical),
        "canonicalization retains onlyInBroadcast, indices and original logical buildPlan equality");
    auto copied = cast<DPP>(first->with_new_children(Children{input("replacement")}));
    check(copied && copied->name() == first->name() && copied->indices() == first->indices() &&
        copied->build_plan() == logical && copied->build_keys()[0] == a && copied->only_in_broadcast(),
        "withNewChild preserves every non-child source field");
    auto changed = cast<DPP>(first->transform_expressions([&](const c::Expression::Ptr &expr) -> std::optional<c::Expression::Ptr> {
        if (expr == a) return b; return {};
    }));
    check(changed && changed->build_keys()[0] == b && changed->child() == left && changed->build_plan() == logical,
        "expression rewrite changes keys without traversing retained buildPlan");
    bool rejected = false;
    try { first->execute(); } catch (const std::logic_error &error) {
        rejected = std::string(error.what()) == "SubqueryAdaptiveBroadcastExec does not support RDD execution";
    }
    check(rejected,"source intermediate node refuses execution rather than invoking a broadcast or data backend");
    auto empty = make<DPP>("empty",std::vector<int32_t>{},false,logical,Expressions{},left);
    check(empty->build_keys().empty() && empty->indices().empty(),"node does not invent rule-level key eligibility checks");
}
void adaptive_broadcast_placeholder_lifetime() {
    using DPP = e::SubqueryAdaptiveBroadcastExec;
    e::PlanningHeapHost host;
    e::PlanningRoot<const DPP> root;
    int64_t child_id = 0;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto key = make<c::AttributeReference>("retained",duckdb::LogicalType::INTEGER);
        auto child = make<Plan>("retained-child",Children{},Expressions{},Attributes{key}); child_id = child->id();
        root = access.export_root(make<DPP>("retained",std::vector<int32_t>{0},true,
            make<c::LocalRelation>(c::LogicalPlan::Attributes{key}),Expressions{key},child));
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto node = access.borrow(root);
        check(node->child()->id() == child_id && node->build_plan()->output()[0] == node->build_keys()[0] &&
            node->output()[0] == node->build_keys()[0],"all physical, logical and expression Member edges survive frame and GC");
        check(bool(cast<DPP>(node->canonicalized())),"retained node canonicalizes after original frame ends");
    });
    root.reset(); host.collect(); host.close();
}
void switches() {
    for (bool exchange_enabled : {false, true}) for (bool subquery_enabled : {false, true}) {
        auto first_exchange = exchange(input()), second_exchange = exchange(input());
        auto first_subquery = subquery(input("scalar")), second_subquery = subquery(input("scalar"));
        auto root = make<Plan>("root", Children{first_exchange, second_exchange},
            Expressions{expression(first_subquery), expression(second_subquery)});
        auto result = make<Rule>(exchange_enabled, subquery_enabled)->apply(root);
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
    auto nested = subquery(make<Plan>("nested", Children{}, Expressions{expression(subquery(exchange(input())))}));
    auto root = make<Plan>("root", Children{first, exchange(input())},
        Expressions{expression(scalar), expression(nested)});
    auto result = make<Rule>()->apply(root);
    check(reused_exchange(result->children()[1])->child() == first, "main exchange first representative");
    auto direct = sub_at(result, 0);
    check(reused_exchange(direct->child())->child() == first, "exchange table shared with direct subquery");
    auto outer = sub_at(result, 1);
    auto inner = reused_subquery(sub_at(outer->child(), 0));
    check(inner->child() == direct, "subquery table shared through recursively nested expressions");
    assert_reachable_anchors(result);
    auto exchange_only = make<Rule>(true, false)->apply(root);
    auto unshared_direct = sub_at(exchange_only, 0);
    auto unshared_inner = sub_at(sub_at(exchange_only, 1)->child(), 0);
    check(!cast<e::ReusedSubqueryExec>(unshared_inner) &&
        reused_exchange(unshared_direct->child())->child() == first &&
        reused_exchange(unshared_inner->child())->child() == first,
        "disabled subquery reuse still recursively rewrites exchanges in nested subqueries");
    // Repeated nested Exchanges remove complete duplicate subtrees. Their
    // surviving reuse fields must reference representatives still in the tree.
    auto branch = [] { return exchange(make<Plan>("branch", Children{exchange(input())})); };
    auto nested_exchanges = make<Rule>()->apply(make<Plan>("root", Children{branch(), branch(), exchange(input())},
        Expressions{expression(subquery(branch())), expression(subquery(branch()))}));
    assert_reachable_anchors(nested_exchanges);
}
void collision_and_invocation_scope() {
    auto a = exchange(input("A")), b = exchange(input("B"));
    check(a->canonicalized()->hash_code() == b->canonicalized()->hash_code() && !a->same_result(*b), "deliberate canonical exchange hash collision");
    auto sa = subquery(input("A")), sb = subquery(input("B"));
    check(sa->canonicalized()->hash_code() == sb->canonicalized()->hash_code() && !sa->same_result(*sb), "deliberate canonical subquery hash collision");
    auto result = make<Rule>()->apply(make<Plan>("root", Children{a, b, exchange(input("A")), exchange(input("B"))},
        Expressions{expression(sa), expression(sb), expression(subquery(input("A"))), expression(subquery(input("B")))}));
    check(result->children()[1] == b && reused_exchange(result->children()[2])->child() == a && reused_exchange(result->children()[3])->child() == b, "collision buckets compare full exchange structure");
    check(sub_at(result, 1) == sb && reused_subquery(sub_at(result, 2))->child() == sa && reused_subquery(sub_at(result, 3))->child() == sb, "collision buckets compare full subquery structure");
    auto rule = make<Rule>();
    rule->apply(make<Plan>("first", Children{a}, Expressions{expression(sa)}));
    auto fresh = exchange(input("A")); auto fresh_sub = subquery(input("A"));
    auto next = rule->apply(make<Plan>("next", Children{fresh}, Expressions{expression(fresh_sub)}));
    check(next->children()[0] == fresh && sub_at(next, 0) == fresh_sub, "each apply owns fresh tables");
    // Existing wrappers are leaves: a later pass retains the same anchor rather
    // than descending into the retained field or wrapping it a second time.
    auto again = rule->apply(result);
    check(reused_exchange(again->children()[2])->child() == a, "second pass does not stack exchange wrappers");
    check(reused_subquery(sub_at(again, 2))->child() == sa, "second pass does not stack subquery wrappers");
    assert_reachable_anchors(again);
}
void output_remapping() {
    auto a = make<c::AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = a->new_instance()->to_attribute();
    auto make_exchange = [](c::AttributePtr attribute) {
        return make<x::ShuffleExchangeExec>(
            make<c::HashPartitioning>(c::Expression::Children{attribute}, 3),
            make<Plan>("input", Children{}, Expressions{}, Attributes{attribute}));
    };
    auto first = make_exchange(a), second = make_exchange(b);
    check(a->expr_id() != b->expr_id() && first->same_result(*second), "canonical equality normalizes distinct output ExprIds");
    auto result = make<Rule>()->apply(make<Plan>("root", Children{first, second}));
    auto reused = reused_exchange(result->children()[1]);
    check(reused->child() == first && reused->output()[0] == b, "reuse preserves consumer output identity");
    auto partitioning = cast<c::HashPartitioning>(reused->output_partitioning());
    check(partitioning && partitioning->expressions()[0] == b && partitioning->num_partitions() == 3, "reuse remaps anchor partition key to consumer identity");
}
void wrapper_lifecycle_and_leaf_boundary() {
    auto state = make<State>();
    auto attribute = make<c::AttributeReference>("value", duckdb::LogicalType::INTEGER);
    auto leaf = make<Plan>("input", Children{}, Expressions{}, Attributes{attribute});
    auto source = make<Subquery>(exchange(leaf), state);
    auto wrapper = make<e::ReusedSubqueryExec>(source);
    check(wrapper->children().empty() && wrapper->child() == source, "subquery wrapper retains non-child field");
    check(wrapper->output().at(0) == attribute, "wrapper preserves source output identity");
    check(wrapper->name() == source->name() && wrapper->output() == source->output() &&
        wrapper->output_partitioning() == source->output_partitioning() && wrapper->output_ordering() == source->output_ordering(), "wrapper delegates source properties");
    auto clone = cast<e::ReusedSubqueryExec>(wrapper->clone());
    check(clone && clone->child() == source && clone->id() != wrapper->id(), "wrapper clone shares source with fresh lifecycle");
    int visits = 0;
    wrapper->foreach([&](const PP &) { ++visits; });
    check(visits == 1, "ordinary traversal does not visit retained subquery");
    check(make<Rule>()->apply(wrapper) == wrapper, "rule pruning does not rewrite a wrapper's retained field");
    check(wrapper->same_result(*source) && source->same_result(*wrapper), "wrapper canonical identity is underlying subquery");
    wrapper->e::SparkPlan::prepare(); wrapper->e::SparkPlan::prepare(); clone->e::SparkPlan::prepare();
    check(state->prepares() == 1, "prepare delegates once to shared source");
    check(!wrapper->execute() && !wrapper->execute() && !clone->execute() && state->executes() == 1, "execute delegates once without claiming row collection");
    auto preparation = make<State>(); preparation->prepare_failures() = 1;
    auto retrying = make<e::ReusedSubqueryExec>(make<Subquery>(input(), preparation));
    fails_with([&] { retrying->e::SparkPlan::prepare(); }, "subquery prepare marker");
    retrying->e::SparkPlan::prepare(); retrying->e::SparkPlan::prepare();
    check(preparation->prepares() == 2, "failed prepare remains visible and successful retry prepares source once");
    auto failure = make<State>(); failure->fail() = true;
    auto failing_source = make<Subquery>(input(), failure);
    auto failing = make<e::ReusedSubqueryExec>(failing_source);
    auto other = make<e::ReusedSubqueryExec>(failing_source);
    fails_with([&] { failing->execute(); }, "subquery execute marker");
    fails_with([&] { failing->execute(); }, "subquery execute marker");
    fails_with([&] { other->execute(); }, "subquery execute marker");
    check(failure->prepares() == 1 && failure->executes() == 1, "failure remains visible and cached across wrappers");
}
} // namespace
int main() {
    try {
        lemo::test::physical::owner_run([] {
            switches(); whole_plan_and_nested_reuse(); collision_and_invocation_scope(); adaptive_subquery_reuse(); adaptive_broadcast_placeholder();
            output_remapping(); wrapper_lifecycle_and_leaf_boundary();
        });
        adaptive_reuse_across_frames();
        adaptive_broadcast_placeholder_lifetime();
        std::cout << "reuse_exchange_and_subquery_test passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
