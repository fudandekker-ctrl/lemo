#include "gtest_runner.hpp"
#include "lemo/execution/dynamicpruning/plan_dynamic_pruning_filters.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/rdd/thread_context.hpp"
#include <iostream>
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// DynamicPruning.scala and PlanDynamicPruningFilters.scala, complete nodes/rule;
// DynamicPartitionPruningSuite.scala:758-818 and 1241-1280.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using PP = e::SparkPlan::Ptr;
using LP = c::LogicalPlan::Ptr;
template<class T> using Borrow = e::PlanningBorrow<const T>;
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> Borrow<T> cast(e::PlanningBorrow<U> node) {
    auto access = e::CurrentAccess::get(); return access.cast<const T>(node);
}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("required DPP refusal was not preserved");
}
class Strategy final : public e::SparkStrategy {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<Strategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Strategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkStrategy(access) {}
    mutable int calls = 0;
    mutable bool fail = false;
    Candidates apply(const LP &plan) const override {
        ++calls;
        if (fail) throw std::runtime_error("actual DPP planning failure");
        const auto answer = cast<c::ReturnAnswer>(plan);
        const auto input = answer ? answer->child() : plan;
        // The fixture has a real empty logical relation, no data computation.
        if (cast<c::LocalRelation>(input)) return {make<e::EmptyRelationExec>(input)};
        return {};
    }
};
class Planner final : public e::SparkPlanner {
    using GCArgs = std::tuple<cppgc::Member<const Strategy>>;
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {access.member(make<Strategy>())}; }
public:
    Planner(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanner(access), rule_(std::get<0>(args)) {}
    std::vector<StrategyPtr> strategies() const override { return {e::CurrentAccess::get().local(rule_)}; }
    Borrow<Strategy> strategy() const { return e::CurrentAccess::get().local(rule_); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanner::Trace(visitor); visitor->Trace(rule_); }
private:
    cppgc::Member<const Strategy> rule_;
};
class Session final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Planner>>;
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        return {c::qualify_native(c::NativeSQLConfLease::create()), access.member(make<Planner>())};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    std::shared_ptr<lemo::sql::internal::SQLConf> configuration() const { return fields_.get<0>().get().get(); }
    Borrow<Planner> planning() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return configuration(); }
    struct Scope final : ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf) : conf_(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope conf_;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(configuration()); }
    Borrow<c::Analyzer> analyzer() const override { throw std::logic_error("DPP must not re-analyze its build plan"); }
    Borrow<c::Optimizer> optimizer() const override { throw std::logic_error("DPP must not re-optimize its build plan"); }
    Borrow<e::SparkPlanner> planner() const override { return planning(); }
    LogicalRules plan_normalization_rules() const override { throw std::logic_error("DPP does not normalize cached data"); }
    LP use_cached_data(LP) const override { throw std::logic_error("DPP does not re-enter cache analysis"); }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LP) const override { throw std::logic_error("DPP input is already optimized"); }
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override { throw std::logic_error("unexpected analysis"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Planner>> fields_;
};
struct Inputs {
    Borrow<c::AttributeReference> key = make<c::AttributeReference>("probe", duckdb::LogicalType::BIGINT);
    Borrow<c::AttributeReference> build = make<c::AttributeReference>("build", duckdb::LogicalType::BIGINT);
    LP logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{build});
    PP physical = make<e::EmptyRelationExec>(logical);
    PP probe = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{key}));
    Borrow<c::DynamicPruningSubquery> pruning(bool only = false, c::ExprId id = c::ExprId(71)) const {
        return make<c::DynamicPruningSubquery>(key, logical, c::Expression::Children{build}, std::vector<int32_t>{0}, only, id);
    }
};
void logical_contracts() {
    Inputs input;
    auto node = input.pruning();
    check(node->resolved() && !node->nullable() && node->data_type() == duckdb::LogicalType::BOOLEAN &&
        node->children().size() == 1 && node->references().contains(*input.key) &&
        !node->references().contains(*input.build), "DPP retains its separate pruning and build scopes");
    check(node->has_own_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY), "DPP source tree pattern is required");
    auto copied = cast<c::DynamicPruningSubquery>(node->clone());
    check(copied && copied->expr_id() == node->expr_id() && copied->build_plan() == node->build_plan() &&
        copied->build_keys() == node->build_keys(), "DPP clone preserves its separate build metadata and identity");
    auto outer = cast<c::DynamicPruningSubquery>(node->with_new_outer_attrs({input.key->clone()}));
    check(outer && outer->child() == node->child(), "outer attribute refresh must not replace the pruning key");
    rejects<c::CatalystInternalError>([&] { node->with_new_outer_attrs({input.build}); });
    auto bad_index = make<c::DynamicPruningSubquery>(input.key, input.logical, c::Expression::Children{input.build},
        std::vector<int32_t>{1}, false);
    auto multi_index = make<c::DynamicPruningSubquery>(input.key, input.logical, c::Expression::Children{input.build},
        std::vector<int32_t>{0, 0}, false);
    auto foreign = make<c::DynamicPruningSubquery>(input.key, input.logical, c::Expression::Children{input.key},
        std::vector<int32_t>{0}, false);
    check(!bad_index->resolved() && !multi_index->resolved() && !foreign->resolved(), "DPP checks key index, arity and build reference domain");
    auto hint = std::make_shared<c::HintInfo>(); hint->strategy = c::BROADCAST;
    auto hinted = cast<c::DynamicPruningSubquery>(node->with_new_hint(hint));
    auto replacement = make<c::LocalRelation>(c::LogicalPlan::Attributes{input.build});
    auto rebound = cast<c::DynamicPruningSubquery>(hinted->with_new_plan(replacement));
    check(rebound->build_plan() == replacement && rebound->child() == node->child() &&
        rebound->expr_id() == node->expr_id() && rebound->hint() && *rebound->hint() == *hint,
        "DPP plan/hint replacement preserves key, identity and owned hint");
    auto literal_key = make<c::Literal>(duckdb::Value::BIGINT(1));
    auto multiple_build_keys = make<c::DynamicPruningSubquery>(literal_key, input.logical,
        c::Expression::Children{make<c::Literal>(duckdb::Value::INTEGER(0)), literal_key}, std::vector<int32_t>{1}, false);
    auto wrong_type = make<c::DynamicPruningSubquery>(make<c::Literal>(duckdb::Value::BOOLEAN(true)), input.logical,
        c::Expression::Children{literal_key}, std::vector<int32_t>{0}, false);
    check(multiple_build_keys->resolved() && !wrong_type->resolved(),
        "DPP compares the selected build-key type and permits other keys in the build tuple");
    auto canonical = cast<c::DynamicPruningSubquery>(node->canonicalized());
    check(canonical && canonical->expr_id() == c::ExprId(0), "DPP canonicalization clears expression identity");
}
void planning_branches() {
    Inputs input; auto session = make<Session>();
    auto rule = make<e::dynamicpruning::PlanDynamicPruningFilters>(session);
    const auto filter = [&](bool only, PP child) { return make<e::FilterExec>(input.pruning(only), child); };
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "false");
    auto disabled = filter(false, input.probe);
    check(rule->apply(disabled) == disabled && session->planning()->strategy()->calls == 0,
        "disabled DPP must not plan the build side");
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true");
    auto only = cast<e::FilterExec>(rule->apply(filter(true, input.probe)));
    auto only_marker = cast<c::DynamicPruningExpression>(only->condition());
    auto truth = cast<c::Literal>(only_marker->child());
    check(truth && truth->value().GetValue<bool>(), "non-reusable broadcast-only DPP becomes true");
    auto fallback = cast<e::FilterExec>(rule->apply(filter(false, input.probe)));
    auto marker = cast<c::DynamicPruningExpression>(fallback->condition());
    auto in = cast<c::InSubquery>(marker->child());
    auto aggregate = in ? cast<c::Aggregate>(in->query()->plan()) : Borrow<c::Aggregate>{};
    check(aggregate && in->values().size() == 1 && in->values()[0] == input.key && in->query()->num_cols() == 1 &&
        aggregate->grouping_expressions().size() == 1 && aggregate->aggregate_expressions().size() == 1 &&
        aggregate->grouping_expressions()[0] == aggregate->aggregate_expressions()[0] && aggregate->child() == input.logical,
        "independent DPP fallback constructs the source Aggregate/Alias/ListQuery for PlanSubqueries");
    for (auto side : {c::BuildLeft, c::BuildRight}) {
        auto left = side == c::BuildLeft ? input.physical : input.probe;
        auto right = side == c::BuildRight ? input.physical : input.probe;
        auto join = make<e::joins::BroadcastHashJoinExec>(c::Expression::Children{left->output()[0]},
            c::Expression::Children{right->output()[0]}, make<c::Inner>(), side,
            std::optional<c::Expression::Ptr>{}, left, right);
        auto reused = cast<e::FilterExec>(rule->apply(filter(false, join)));
        auto predicate = cast<c::DynamicPruningExpression>(reused->condition());
        auto values = cast<e::InSubqueryExec>(predicate->child());
        auto subquery = values ? cast<e::SubqueryBroadcastExec>(values->plan()) : Borrow<e::SubqueryBroadcastExec>{};
        check(subquery && values->expr_id() == c::ExprId(71) && values->is_dynamic_pruning() &&
            subquery->indices() == std::vector<int32_t>{0} && cast<e::exchange::BroadcastExchangeExec>(subquery->child()),
            "DPP reuses either legal broadcast build side with original key indices and ExprId");
    }
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "false");
    const auto planning_calls = session->planning()->strategy()->calls;
    auto no_reuse = cast<e::FilterExec>(rule->apply(filter(true, input.probe)));
    auto no_reuse_marker = cast<c::DynamicPruningExpression>(no_reuse->condition());
    check(cast<c::Literal>(no_reuse_marker->child())->value().GetValue<bool>() &&
        session->planning()->strategy()->calls == planning_calls,
        "disabled Exchange reuse keeps the broadcast-only fallback without planning the build side");
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "true");
    session->planning()->strategy()->fail = true;
    bool failed = false;
    try { (void)rule->apply(filter(true, input.probe)); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "actual DPP planning failure"; }
    check(failed, "DPP must propagate actual build planning failures");
}
void retained_graph() {
    e::PlanningHeapHost host;
    auto root = host.export_root([](e::PlanningOwnerAccess &) {
        Inputs input; return input.pruning();
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto node = access.borrow(root);
        check(node->resolved() && node->build_keys()[0]->references().subset_of(node->build_plan()->output_set()),
            "DPP Member fields retain pruning key, build LP and build keys across collection");
    });
    root.reset(); host.collect(); host.close();
}
}

TEST(SparkPlanDynamicPruningFilters, LogicalContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        logical_contracts();
    });
}

TEST(SparkPlanDynamicPruningFilters, PlanningBranches) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        planning_branches();
    });
}

TEST(SparkPlanDynamicPruningFilters, RetainedGraph) {
    retained_graph();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
