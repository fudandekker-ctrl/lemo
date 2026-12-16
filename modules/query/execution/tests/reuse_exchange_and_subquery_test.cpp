#include "gtest_runner.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <limits>
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/cli/native_subquery_result.hpp"
#include "lemo/cli/native_in_subquery_runtime.hpp"
#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
#include "lemo/execution/subquery.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include <iostream>
#include <set>
#include "managed_physical_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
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
    std::string arg_string(int32_t) const override { return {}; }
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
    struct GCArgs { PreparedOrigin origin; std::tuple<std::vector<cppgc::Member<const e::SparkPlan>>, cppgc::Member<const State>, cppgc::Member<const e::CollectedSubqueryResult>> fields; };
    friend struct c::NodeFactory<Subquery>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr child, State::Ptr state = {}, e::CollectedSubqueryResult::Ptr result = {}) {
        if (!state) state = make<State>();
        return {capture_origin(), {c::FieldCodec<Children>::store(access, Children{child}), access.member(state), access.member(result)}};
    }
public:
    Subquery(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseSubqueryExec(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { BaseSubqueryExec::Trace(visitor); fields_.Trace(visitor); }
    e::CollectedSubqueryResult::Ptr execute_collect() const override {
        if (state()->fail()) throw std::runtime_error("subquery collect marker");
        auto result = collected();
        if (!result) throw std::logic_error("fixture subquery collection not ready");
        return result;
    }
    const std::string &name() const override { static const std::string name = "fixture-subquery"; return name; }
    Ptr child() const override { return c::CurrentAccess::get().local(fields_.get<0>().at(0)); }
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<0>()); }
    std::string node_name() const override { return "Subquery"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return make<Subquery>(children.at(0), state(), collected()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "no subquery expression fields"); return make<Subquery>(child(), state(), collected());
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
    e::CollectedSubqueryResult::Ptr collected() const { return c::CurrentAccess::get().local(fields_.get<2>()); }
    c::PlanningFields<std::vector<cppgc::Member<const e::SparkPlan>>, cppgc::Member<const State>,
        cppgc::Member<const e::CollectedSubqueryResult>> fields_;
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
    std::string arg_string(int32_t) const override { return {}; }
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
// Already-completed fixture data exercises the collection interface only;
// it neither runs an aggregate nor simulates native broadcast key extraction.
class CollectionBackend final : public e::SparkPlanRDDBackend {
    struct GCArgs { cppgc::Member<const e::CollectedSubqueryResult> result; };
    friend struct c::NodeFactory<CollectionBackend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CollectedSubqueryResult::Ptr result) { return {access.member(result)}; }
public:
    CollectionBackend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanRDDBackend(access), result_(args.result) {}
    void Trace(cppgc::Visitor *v) const override { SparkPlanRDDBackend::Trace(v); v->Trace(result_); }
    void prepare_subquery(e::PlanningBorrow<const e::CollectedSubqueryExec>) const override { ++submissions; }
    e::CollectedSubqueryResult::Ptr collect_subquery_ready(e::PlanningBorrow<const e::CollectedSubqueryExec>) const override {
        ++collections; return c::CurrentAccess::get().local(result_);
    }
    BatchRDDPtr data_source(e::PlanningBorrow<const e::datasources::v2::BatchScanExec>) const override { throw std::logic_error("unused fixture scan"); }
    BatchRDDPtr project(e::PlanningBorrow<const e::ProjectExec>, BatchRDDPtr) const override { throw std::logic_error("unused fixture project"); }
    BatchRDDPtr filter(e::PlanningBorrow<const e::FilterExec>, BatchRDDPtr) const override { throw std::logic_error("unused fixture filter"); }
    mutable int submissions = 0, collections = 0;
private:
    cppgc::Member<const e::CollectedSubqueryResult> result_;
};
void collected_subquery_results() {
    duckdb::DuckDB database(nullptr);
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto connection = lease.get();
    auto rows = connection->Query("SELECT * FROM (VALUES (1, 'x'), (NULL, 'y'), (1, 'x')) t(i,s)");
    check(!rows->HasError(),"native fixture query succeeds");
    std::vector<duckdb::unique_ptr<duckdb::DataChunk>> owned;
    std::vector<std::reference_wrapper<duckdb::DataChunk>> chunks;
    while (auto batch = rows->Fetch()) owned.push_back(std::move(batch));
    for (auto &batch : owned) chunks.emplace_back(*batch);
    auto data = std::make_shared<lemo::NativeLocalRelationData>(lease,rows->GetTypes(),chunks);
    auto result = lemo::collected_native_subquery_result(data);
    check(result->row_count() == 3 && result->types().size() == 2 &&
        lemo::native_subquery_result_data(*result)->shares_backing(*data),
        "completed result retains full native rows/types and shares exact immutable backing");
    auto typed_input = make<Plan>("collected-input",Children{},Expressions{},Attributes{
        make<c::AttributeReference>("i",duckdb::LogicalType::INTEGER),
        make<c::AttributeReference>("s",duckdb::LogicalType::VARCHAR)});
    auto backend = make<CollectionBackend>(result);
    auto concrete = make<e::SubqueryExec>("native", typed_input);
    concrete->bind_rdd_backend(backend);
    check(concrete->execute_collect() == result && concrete->execute_collect() == result &&
        backend->submissions == 1 && backend->collections == 1, "concrete subquery submits once and retains completed native result");
    auto limited = make<e::SubqueryExec>("limited", typed_input->clone(), 2);
    limited->bind_rdd_backend(backend);
    bool too_many = false; try { limited->execute_collect(); } catch (const std::logic_error &) { too_many = true; }
    check(too_many, "concrete scalar collection enforces requested maximum rows");
    const auto collected_output = typed_input->output();
    auto broadcast_keys = Expressions(collected_output.begin(), collected_output.end());
    auto broadcast_data = std::make_shared<lemo::NativeLocalRelationData>(lease,rows->GetTypes());
    auto broadcast_result = lemo::collected_native_subquery_result(broadcast_data);
    auto broadcast_backend = make<CollectionBackend>(broadcast_result);
    auto broadcast = make<e::SubqueryBroadcastExec>("keys", std::vector<int32_t>{0,1}, broadcast_keys, typed_input->clone());
    broadcast->bind_rdd_backend(broadcast_backend);
    check(broadcast->output().size() == 2 && broadcast->output()[0]->name() == "i" && broadcast->execute_collect() == broadcast_result,
        "broadcast subquery reports selected native slots and consumes completed result");
    auto mismatch = make<e::SubqueryBroadcastExec>("mismatch", std::vector<int32_t>{0}, broadcast_keys, typed_input->clone());
    mismatch->bind_rdd_backend(backend);
    bool wrong_shape = false; try { mismatch->execute_collect(); } catch (const std::logic_error &) { wrong_shape = true; }
    check(wrong_shape, "broadcast collection rejects result shape disagreement");
    check(broadcast->same_result(*make<e::SubqueryBroadcastExec>("other-name", std::vector<int32_t>{0,1}, broadcast_keys, typed_input->clone())),
        "broadcast canonicalization normalizes source diagnostic names");
    auto source = make<Subquery>(typed_input,make<State>(),result);
    auto reused = make<e::ReusedSubqueryExec>(source);
    auto clone = cast<e::ReusedSubqueryExec>(reused->make_copy({}));
    check(source->execute_collect() == result && reused->execute_collect() == result && clone->execute_collect() == result,
        "collect delegates to actual representative without a second result cache");
    auto empty_data = std::make_shared<lemo::NativeLocalRelationData>(lease,rows->GetTypes());
    auto empty = lemo::collected_native_subquery_result(empty_data);
    check(empty && empty->row_count() == 0 && empty->types().size() == 2,
        "completed typed empty result is distinct from missing result");
    bool rejected = false;
    try { make<Subquery>(input())->execute_collect(); } catch (const std::logic_error &) { rejected = true; }
    check(rejected,"not-ready collection refuses owner blocking and fake empty success");
    auto failed = make<State>(); failed->fail() = true;
    auto failure = make<e::ReusedSubqueryExec>(make<Subquery>(input(),failed,result));
    fails_with([&] { failure->execute_collect(); },"subquery collect marker");
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    auto no_provider = make<e::SubqueryAdaptiveBroadcastExec>("placeholder",std::vector<int32_t>{},false,logical,Expressions{},input());
    rejected = false;
    try { no_provider->execute_collect(); } catch (const std::logic_error &) { rejected = true; }
    check(rejected,"unimplemented source collect role refuses rather than running placeholder");
    auto unsafe = std::make_shared<lemo::NativeLocalRelationData>(connection,rows->GetTypes());
    rejected = false;
    try { lemo::collected_native_subquery_result(unsafe); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected,"native result keeps existing controlled Connection provenance gate");
}
void collected_result_lifetime() {
    duckdb::DuckDB database(nullptr);
    std::weak_ptr<duckdb::Connection> native_lifetime;
    e::PlanningHeapHost host;
    e::PlanningRoot<const e::BaseSubqueryExec> root;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        native_lifetime = lease.get();
        auto data = std::make_shared<lemo::NativeLocalRelationData>(lease,duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::INTEGER});
        auto typed_input = make<Plan>("empty-collected-input",Children{},Expressions{},Attributes{
            make<c::AttributeReference>("i",duckdb::LogicalType::INTEGER)});
        auto source = make<e::SubqueryExec>("retained-native", typed_input);
        source->bind_rdd_backend(make<CollectionBackend>(lemo::collected_native_subquery_result(data)));
        (void)source->execute_collect();
        root = access.export_root(e::PlanningBorrow<const e::BaseSubqueryExec>(make<e::ReusedSubqueryExec>(source)));
    });
    host.collect(); check(!native_lifetime.expired(),"actual collect representative retains native backing across frame and GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto result = access.borrow(root)->execute_collect();
        check(result && result->row_count() == 0 && result->types()[0] == duckdb::LogicalType::INTEGER,
            "retained completed empty native collection remains readable");
    });
    root.reset(); host.collect(); check(native_lifetime.expired(),"last result graph root releases exact controlled native Connection");
    host.close();
}
class FixtureSubqueryBroadcast final : public e::SubqueryResultBroadcast {
    struct GCArgs { std::tuple<cppgc::Member<const e::CollectedSubqueryResult>,int> fields; };
    friend struct c::NodeFactory<FixtureSubqueryBroadcast>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::CollectedSubqueryResult::Ptr result) { return {{access.member(result),0}}; }
public:
    FixtureSubqueryBroadcast(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : SubqueryResultBroadcast(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { SubqueryResultBroadcast::Trace(v);fields_.Trace(v); }
    e::CollectedSubqueryResult::Ptr value() const override { ++fields_.get<1>();return c::CurrentAccess::get().local(fields_.get<0>()); }
    int reads() const { return fields_.get<1>(); }
private:
    mutable c::PlanningFields<cppgc::Member<const e::CollectedSubqueryResult>,int> fields_;
};
class FixtureSubqueryPublisher final : public lemo::SubqueryBroadcastPublisher {
    struct GCArgs {};
    friend struct c::NodeFactory<FixtureSubqueryPublisher>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    FixtureSubqueryPublisher(e::PlanningOwnerAccess &access,GCArgs &&) noexcept : SubqueryBroadcastPublisher(access) {}
    e::SubqueryResultBroadcast::Ptr publish(e::CollectedSubqueryResult::Ptr result) const override {
        return make<FixtureSubqueryBroadcast>(result); // metadata only; no production transport proof
    }
};
void in_subquery_state() {
    duckdb::DuckDB database(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto connection=lease.get();
    auto runtime=make<lemo::NativeInSubqueryRuntime>(lease);
    auto collect=[&](const std::string &sql) {
        auto rows=connection->Query(sql);check(!rows->HasError(),"native subquery fixture query");
        std::vector<duckdb::unique_ptr<duckdb::DataChunk>> owned;
        std::vector<std::reference_wrapper<duckdb::DataChunk>> chunks;
        while(auto batch=rows->Fetch())owned.push_back(std::move(batch));
        for(auto &batch:owned)chunks.emplace_back(*batch);
        return lemo::collected_native_subquery_result(std::make_shared<lemo::NativeLocalRelationData>(lease,rows->GetTypes(),chunks));
    };
    auto one=make<c::Literal>(duckdb::Value::INTEGER(1));
    auto data=collect("SELECT * FROM (VALUES (1),(NULL),(1)) t(i)");
    auto other=collect("SELECT 9::INTEGER i");
    auto typed=make<Plan>("in-source",Children{},Expressions{},Attributes{make<c::AttributeReference>("i",duckdb::LogicalType::INTEGER)});
    auto source=make<Subquery>(typed,make<State>(),data);
    auto source9=make<Subquery>(typed,make<State>(),other);
    auto node=make<e::InSubqueryExec>(one,source,c::ExprId(71),runtime);
    check(!node->values() && !node->nullable() && !node->foldable() &&
        node->tree_pattern_bits().contains_pattern(c::TreePattern::IN_SUBQUERY_EXEC),"source initial state, nullable and expression pattern");
    bool rejected=false;
    try{node->prepared_in_set();}catch(const std::logic_error &){rejected=true;}
    check(rejected && !node->values(),"unprepared member lookup cannot fabricate empty values");
    node->update_result();
    auto inset=node->prepared_in_set();
    check(node->values()==data && inset->hset().size()==2 && inset->hset().has_null(),"source update retains local values; lazy toSet removes duplicates preserving NULL");
    lemo::CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    check(compiler.evaluate_constant(inset).GetValue<bool>(),"actual native membership evaluates matching scalar");
    auto copied=cast<e::InSubqueryExec>(node->with_new_children({make<c::Literal>(duckdb::Value::INTEGER(3))}));
    check(copied->values()==data && copied->expr_id()==node->expr_id() && compiler.evaluate_constant(copied->prepared_in_set()).IsNull(),
        "child copy retains results and recreates lazy membership with native NULL semantics");
    auto changed=cast<e::InSubqueryExec>(node->with_new_plan(source9));
    check(changed->values()==data && changed->expr_id()==node->expr_id(),"withNewPlan copies result and ExprId");
    auto old_inset=changed->prepared_in_set();changed->update_result();
    check(changed->values()==other && changed->prepared_in_set()==old_inset,"source lazy InSet is not silently refreshed by later updateResult");
    auto canonical=cast<e::InSubqueryExec>(node->canonicalized());
    rejected=false;try{canonical->prepared_in_set();}catch(const std::logic_error &){rejected=true;}
    check(canonical && canonical->expr_id()==c::ExprId(0) && !canonical->values() && rejected,"canonical copy clears results and lazy cache");
    auto non_dpp=make<e::InSubqueryExec>(one,source,c::ExprId(72),runtime,false);
    rejected=false;try{non_dpp->update_result();}catch(const std::logic_error &){rejected=true;}
    check(rejected && non_dpp->values()==data,"missing real broadcast rejects after source result assignment");
    auto publisher=make<FixtureSubqueryPublisher>();
    auto broadcast_runtime=make<lemo::NativeInSubqueryRuntime>(lease,publisher);
    auto non_dpp_ok=make<e::InSubqueryExec>(one,source,c::ExprId(73),broadcast_runtime,false);
    non_dpp_ok->update_result();check(compiler.evaluate_constant(non_dpp_ok->prepared_in_set()).GetValue<bool>(),"non-DPP branch uses explicit fixture publication capability");
    auto canonical_broadcast=cast<e::InSubqueryExec>(non_dpp_ok->canonicalized());
    rejected=false;try{canonical_broadcast->prepared_in_set();}catch(const std::logic_error &){rejected=true;}
    check(!canonical_broadcast->values() && rejected,"non-DPP canonical copy clears both published broadcast and local result");
    auto broadcast=make<FixtureSubqueryBroadcast>(data);
    auto broadcast_only=make<e::InSubqueryExec>(one,source,c::ExprId(74),runtime,false,broadcast);
    check(!broadcast_only->values(),"values() does not read broadcast implicitly");
    broadcast_only->prepared_in_set();broadcast_only->prepared_in_set();
    check(broadcast_only->values()==data && broadcast->reads()==1,"prepareResult recovers local values from broadcast exactly when missing");
    auto local_first=make<e::InSubqueryExec>(one,source,c::ExprId(75),runtime,false,broadcast,other);
    local_first->prepared_in_set();check(local_first->values()==other && broadcast->reads()==1,"existing result wins over broadcast");
    auto empty=collect("SELECT 1::INTEGER i WHERE false");
    auto empty_node=make<e::InSubqueryExec>(one,make<Subquery>(typed,make<State>(),empty),c::ExprId(76),runtime);
    empty_node->update_result();check(!compiler.evaluate_constant(empty_node->prepared_in_set()).GetValue<bool>(),"ready empty collection has native empty-IN behavior");
    auto two=collect("SELECT 1::INTEGER a, 'x'::VARCHAR b");
    auto probe=connection->Query("SELECT {'a':1::INTEGER,'b':'x'::VARCHAR}");check(!probe->HasError(),"native struct probe");
    auto probe_batch=probe->Fetch();auto row=make<c::Literal>(probe_batch->GetValue(0,0));
    auto typed_two=make<Plan>("two",Children{},Expressions{},Attributes{make<c::AttributeReference>("a",duckdb::LogicalType::INTEGER),make<c::AttributeReference>("b",duckdb::LogicalType::VARCHAR)});
    auto multi=make<e::InSubqueryExec>(row,make<Subquery>(typed_two,make<State>(),two),c::ExprId(77),runtime);
    multi->update_result();check(multi->values()==two && compiler.evaluate_constant(multi->prepared_in_set()).GetValue<bool>(),
        "multi-column source retains rows; native projection constructs row membership");
    auto column_zero=runtime->select_values(two,duckdb::LogicalType::INTEGER,false);
    check(column_zero->types().size()==1 && column_zero->row_count()==1,"single-column branch extracts native column zero");
}
void in_subquery_state_lifetime() {
    duckdb::DuckDB database(nullptr);std::weak_ptr<duckdb::Connection> native;
    e::PlanningHeapHost host;e::PlanningRoot<const e::InSubqueryExec> root;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));native=lease.get();
        auto data=lemo::collected_native_subquery_result(std::make_shared<lemo::NativeLocalRelationData>(lease,
            duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::INTEGER}));
        auto typed=make<Plan>("in-gc",Children{},Expressions{},Attributes{make<c::AttributeReference>("i",duckdb::LogicalType::INTEGER)});
        auto node=make<e::InSubqueryExec>(make<c::Literal>(duckdb::Value::INTEGER(1)),
            make<Subquery>(typed,make<State>(),data),c::ExprId(78),make<lemo::NativeInSubqueryRuntime>(lease));
        node->update_result();node->prepared_in_set();root=access.export_root(node);
    });
    host.collect();check(!native.expired(),"InSubquery result/runtime/lazy native membership retain controlled Connection across frame and GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto node=access.borrow(root);check(node->values()->row_count()==0 && node->prepared_in_set()->hset().empty(),"retained lazy membership and ready empty values survive GC");
    });
    root.reset();host.collect();check(native.expired(),"last InSubquery root releases native result and runtime backing");host.close();
}
// Spark basicPhysicalOperators.scala:872-878 is unconditional, unlike the
// zero-row backend shortcut and canonical-plan guard on SparkPlan actions.
void ordinary_subquery_rejects_bounded_actions() {
    auto backend = make<CollectionBackend>(e::CollectedSubqueryResult::Ptr{});
    auto original = make<e::SubqueryExec>("bounded-action", make<Plan>("child"));
    original->bind_rdd_backend(backend);
    auto canonical = cast<e::SubqueryExec>(original->canonicalized());
    check(canonical && canonical->is_canonicalized_plan(), "bounded action fixture has a real canonicalized source");
    for (PP plan : {PP(original), PP(canonical), original->clone()}) {
        for (int32_t count : {std::numeric_limits<int32_t>::min(), -1, 0, 1, std::numeric_limits<int32_t>::max()}) {
            for (bool tail : {false, true}) {
                bool rejected = false;
                try {
                    if (tail) plan->execute_tail(count);
                    else plan->execute_take(count);
                } catch (const c::CatalystInternalError &error) {
                    rejected = std::string(error.what()) == (tail ?
                        "SubqueryExec.executeTail should never be called" :
                        "SubqueryExec.executeTake should never be called");
                }
                check(rejected, "ordinary subquery rejects each bounded action before canonical/backend handling");
            }
        }
    }
    // Exercise the concrete public entry as well as virtual SparkPlan dispatch.
    bool direct_rejected = false;
    try { original->execute_take(0); }
    catch (const c::CatalystInternalError &error) {
        direct_rejected = std::string(error.what()) == "SubqueryExec.executeTake should never be called";
    }
    check(direct_rejected && backend->submissions == 0 && backend->collections == 0,
        "unsupported bounded actions neither prepare nor collect the child, and never cache success");
}
// Spark basicPhysicalOperators.scala:784-812 and ExplainSuite formatted
// scalar/DPP subqueries: suppress the whole subtree only for operator-ID mode.
void subquery_tree_rendering() {
    lemo::test::initialize_planner_conf();
    auto child = make<Plan>("render-child");
    auto source = make<e::SubqueryExec>("render-subquery", child);
    auto reused = make<e::ReusedSubqueryExec>(source);
    auto broadcast = make<e::SubqueryBroadcastExec>("render-broadcast", std::vector<int32_t>{}, Expressions{}, child);
    for (PP node : {PP(source), PP(reused), PP(broadcast)}) {
        check(node->tree_string(false, false, 25, true).empty() &&
              node->tree_string(true, true, -7, true).empty(),
            "operator-ID rendering excludes the entire subquery subtree in both verbosity modes");
        // Suppression must return before callbacks or branch-list access, even
        // when those arguments could not be used by the ordinary renderer.
        int calls = 0;
        node->generate_tree_string(2, {}, [&](const std::string &) { ++calls; },
            true, "discard", true, -7, true, 3);
        check(calls == 0, "suppressed subquery emits no indentation, prefix or callback fragments");
        auto last = std::make_shared<c::TreeStringLastChildren>();
        last->add(false);
        std::string actual;
        node->generate_tree_string(1, last, [&](const std::string &part) { actual += part; },
            false, "discard", true, -7, false, 1);
        std::string expected;
        auto expected_last = std::make_shared<c::TreeStringLastChildren>();
        expected_last->add(false);
        node->e::SparkPlan::generate_tree_string(1, expected_last,
            [&](const std::string &part) { expected += part; }, false, "", false, -7, false, 1);
        check(actual == expected && actual.rfind("   :- ", 0) == 0 &&
              actual.find("discard") == std::string::npos &&
              last->size() == 1 && last->get(0) == false,
            "ordinary subquery rendering retains base traversal, signed fields, depth and indentation while clearing decorations");
    }
    check(source->tree_string(false, true, 25, false) ==
          "Subquery render-subquery\n+- render-child\n",
        "ordinary explain still prints the actual subquery and child");
    auto root = make<Plan>("render-root", Children{source, child});
    auto formatted = root->tree_string(false, false, 25, true);
    check(formatted.find("render-root") != std::string::npos &&
          formatted.find("render-child") != std::string::npos &&
          formatted.find("render-subquery") == std::string::npos,
        "formatted parent traversal hides a subquery but retains its ordinary sibling");
    bool callback_failure = false;
    try {
        source->generate_tree_string(0, {}, [](const std::string &) {
            throw std::domain_error("subquery rendering failure");
        }, true, "discard", true, 25, false);
    } catch (const std::domain_error &error) {
        callback_failure = std::string(error.what()) == "subquery rendering failure";
    }
    check(callback_failure, "ordinary subquery rendering preserves callback exceptions");
    check(source->children().size() == 1 && reused->children().empty() &&
          source->to_json().find("\"class\":\"Subquery\",\"num-children\":1") != std::string::npos,
        "render suppression does not change tree arity or JSON identity");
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
struct NativeHashReuseFixture {
    c::AttributePtr left = make<c::AttributeReference>("key",duckdb::LogicalType::INTEGER);
    c::AttributePtr right = left->new_instance()->to_attribute();
    e::PlanningBorrow<const x::ShuffleExchangeExec> producer = exchange(left);
    e::PlanningBorrow<const x::ShuffleExchangeExec> occurrence = exchange(right);
    static e::PlanningBorrow<const x::ShuffleExchangeExec> exchange(c::AttributePtr attribute, int buckets=3) {
        auto input = make<Plan>("native-input",Children{},Expressions{},Attributes{attribute});
        input->set_logical_link(make<c::LocalRelation>(Attributes{attribute}));
        return make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(Expressions{attribute},buckets),input);
    }
    e::PlanningBorrow<const e::joins::ShuffledHashJoinExec> join(c::JoinType::Ptr type, bool skew=false) const {
        return make<e::joins::ShuffledHashJoinExec>(Expressions{left},Expressions{right},type,c::BuildRight,
            std::nullopt,producer,occurrence,skew);
    }
};
} // namespace

TEST(SparkReuseExchangeAndSubquery, OrdinarySubqueryRejectsBoundedActions) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        ordinary_subquery_rejects_bounded_actions();
    });
}

TEST(SparkReuseExchangeAndSubquery, SubqueryTreeRendering) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        subquery_tree_rendering();
    });
}

TEST(SparkReuseExchangeAndSubquery, Switches) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        switches();
    });
}

TEST(SparkReuseExchangeAndSubquery, WholePlanAndNestedReuse) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        whole_plan_and_nested_reuse();
    });
}

TEST(SparkReuseExchangeAndSubquery, CollisionAndInvocationScope) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        collision_and_invocation_scope();
    });
}

TEST(SparkReuseExchangeAndSubquery, AdaptiveSubqueryReuse) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        adaptive_subquery_reuse();
    });
}

TEST(SparkReuseExchangeAndSubquery, AdaptiveBroadcastPlaceholder) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        adaptive_broadcast_placeholder();
    });
}

TEST(SparkReuseExchangeAndSubquery, CollectedSubqueryResults) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        collected_subquery_results();
    });
}

TEST(SparkReuseExchangeAndSubquery, InSubqueryState) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        in_subquery_state();
    });
}

TEST(SparkReuseExchangeAndSubquery, OutputRemapping) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        output_remapping();
    });
}

TEST(SparkReuseExchangeAndSubquery, WrapperLifecycleAndLeafBoundary) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        wrapper_lifecycle_and_leaf_boundary();
    });
}

TEST(SparkReuseExchangeAndSubquery, AdaptiveReuseAcrossFrames) {
    lemo::test::initialize_planner_conf();
    adaptive_reuse_across_frames();
}

TEST(SparkReuseExchangeAndSubquery, AdaptiveBroadcastPlaceholderLifetime) {
    lemo::test::initialize_planner_conf();
    adaptive_broadcast_placeholder_lifetime();
}

TEST(SparkReuseExchangeAndSubquery, CollectedResultLifetime) {
    lemo::test::initialize_planner_conf();
    collected_result_lifetime();
}

TEST(SparkReuseExchangeAndSubquery, InSubqueryStateLifetime) {
    lemo::test::initialize_planner_conf();
    in_subquery_state_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}

TEST(SparkReuseExchangeAndSubquery, NativeHashJoinRetainsBothOccurrencesAndOneProducer) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        NativeHashReuseFixture fixture;
        auto original = fixture.join(make<c::Inner>());
        auto rule = make<Rule>(true,false,true);
        auto joined = cast<e::joins::ShuffledHashJoinExec>(rule->apply(original));
        auto view = cast<e::ProjectExec>(joined->right());
        ASSERT_TRUE(view);
        EXPECT_EQ(joined->left(),fixture.producer);
        EXPECT_EQ(view->child(),fixture.producer);
        EXPECT_TRUE(joined->output()[1]->fast_equals(*fixture.right));
        EXPECT_NE(joined->output()[0]->expr_id(),joined->output()[1]->expr_id());
        EXPECT_TRUE(joined->right_keys()[0]->fast_equals(*fixture.right));
        EXPECT_EQ(rule->apply(joined),joined);
    });
}
TEST(SparkReuseExchangeAndSubquery, NativeHashJoinKeepsDisabledSkewOuterAndDifferentLayouts) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        NativeHashReuseFixture fixture;
        auto original = fixture.join(make<c::Inner>());
        EXPECT_EQ(make<Rule>(false,false,true)->apply(original),original);
        auto rule = make<Rule>(true,false,true);
        auto skew = fixture.join(make<c::Inner>(),true);
        EXPECT_EQ(rule->apply(skew),skew);
        auto outer = fixture.join(make<c::LeftOuter>());
        EXPECT_EQ(rule->apply(outer),outer);
        fixture.occurrence = fixture.exchange(fixture.right,5);
        auto different = fixture.join(make<c::Inner>());
        EXPECT_EQ(rule->apply(different),different);
    });
}

TEST(SparkReuseExchangeAndSubquery, NativeHashJoinsShareOnlyEquivalentInputsAcrossBranches) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        NativeHashReuseFixture first, second;
        auto distinct_input=make<Plan>("other-fixed-input",Children{},Expressions{},Attributes{second.right});
        distinct_input->set_logical_link(make<c::LocalRelation>(Attributes{second.right}));
        second.occurrence=make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(Expressions{second.right},3),distinct_input);
        auto root=make<Plan>("branches",Children{first.join(make<c::Inner>()),second.join(make<c::Inner>())});
        EXPECT_EQ(make<Rule>(false,false,true)->apply(root),root);
        auto rule=make<Rule>(true,false,true);
        auto result=rule->apply(root);
        auto left=cast<e::joins::ShuffledHashJoinExec>(result->children()[0]);
        auto right=cast<e::joins::ShuffledHashJoinExec>(result->children()[1]);
        auto occurrence=cast<e::ProjectExec>(right->left());
        ASSERT_TRUE(occurrence);
        EXPECT_EQ(occurrence->child(),left->left());
        EXPECT_EQ(right->right(),second.occurrence);
        EXPECT_TRUE(occurrence->output()[0]->fast_equals(*second.left));
        EXPECT_TRUE(right->left_keys()[0]->fast_equals(*second.left));
        EXPECT_EQ(rule->apply(result),result);
    });
}

TEST(SparkReuseExchangeAndSubquery, NativeRepartitionIdentityViewSurvivesAqePreparation) {
    lemo::test::initialize_planner_conf();
    lemo::test::physical::owner_run([] {
        auto attribute=make<c::AttributeReference>("key",duckdb::LogicalType::INTEGER);
        auto logical=make<c::RepartitionByExpression>(Expressions{attribute},
            make<c::LocalRelation>(Attributes{attribute}),std::optional<int32_t>{});
        auto producer=NativeHashReuseFixture::exchange(attribute);
        auto occurrence=NativeHashReuseFixture::exchange(attribute);
        producer->set_logical_link(logical);occurrence->set_logical_link(logical);
        auto root=make<Plan>("branches",Children{producer,occurrence},Expressions{},Attributes{attribute});
        auto rule=make<Rule>(true,false,true);
        auto reused=make<e::RemoveRedundantProjects>()->apply(rule->apply(root));
        // Spark reuse retains one producer. With identical output and logical
        // source, native execution needs no attribute-remapping Project.
        EXPECT_EQ(reused->children()[0],producer);
        EXPECT_EQ(reused->children()[1],producer);
        auto outer=make<x::ShuffleExchangeExec>(make<c::HashPartitioning>(Expressions{attribute},3),reused);
        EXPECT_EQ(make<e::RemoveRedundantProjects>()->apply(outer),outer);
        EXPECT_EQ(make<Rule>(false,false,true)->apply(root),root);
        // A different logical source still owns its explicit view even
        // when the output attributes happen to compare equal.
        occurrence->set_logical_link(make<c::RepartitionByExpression>(Expressions{attribute},
            make<c::LocalRelation>(Attributes{attribute}),std::optional<int32_t>{5}));
        auto distinct=make<e::RemoveRedundantProjects>()->apply(rule->apply(root));
        auto view=cast<e::ProjectExec>(distinct->children()[1]);
        ASSERT_TRUE(view);EXPECT_EQ(view->child(),producer);
        auto renamed=attribute->new_instance()->to_attribute();
        auto remapped=NativeHashReuseFixture::exchange(renamed);remapped->set_logical_link(logical);
        auto renamed_root=make<Plan>("branches",Children{producer,remapped});
        auto renamed_result=make<e::RemoveRedundantProjects>()->apply(rule->apply(renamed_root));
        auto renamed_view=cast<e::ProjectExec>(renamed_result->children()[1]);
        ASSERT_TRUE(renamed_view);EXPECT_EQ(renamed_view->child(),producer);
        EXPECT_TRUE(renamed_view->output()[0]->fast_equals(*renamed));
    });
}
