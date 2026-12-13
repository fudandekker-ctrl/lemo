#include "gtest_runner.hpp"
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/query_execution.hpp"
#include "../src/native_rdd_plan_validation.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/lazy_expression.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/rdd/thread_context.hpp"
namespace qe_fixture {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using Access = e::PlanningOwnerAccess;
template<class T> using Borrow = e::PlanningBorrow<const T>;
using LP = c::LogicalPlan::Ptr;
using PP = e::SparkPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    bool rejected = false; try { action(); } catch (const Error &) { rejected = true; }
    check(rejected, "required exception was not preserved");
}
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> Borrow<T> cast(e::PlanningBorrow<U> value) {
    auto access = e::CurrentAccess::get(); return access.cast<const T>(value);
}
const c::TreeNodeTag<std::string> stage_tag{"phase_probe"};
class RDDContext final : public lemo::SparkContext {
public:
    int32_t next = 0;
    std::shared_ptr<LocalProperties> properties = std::make_shared<LocalProperties>();
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties; }
protected:
    lemo::util::CallSite capture_call_site() const override { return {"QE metadata fixture", "QE metadata fixture"}; }
};
class GraphParent final : public e::SQLExecutionRDD::BatchRDD {
public:
    using BatchRDD = e::SQLExecutionRDD::BatchRDD;
    explicit GraphParent(std::shared_ptr<RDDContext> context) : BatchRDD(std::move(context), {}) {}
    mutable std::string observed;
    IteratorPtr compute(const lemo::rdd::Partition &, lemo::TaskContext &) const override {
        observed = lemo::sql::internal::SQLConf::get()->get_conf_string("query.capture").value();
        throw std::runtime_error("metadata graph reached");
    }
protected:
    Partitions get_partitions() const override { return {std::make_shared<lemo::rdd::CheckpointRDDPartition>(0)}; }
};
// The factory owns both final native types with their standard deleters. This
// fixture's compute is fixed native code and never retains or reads a PP.
class NativeTestCore final {
public:
    static NativeTestCore create() { return NativeTestCore(std::make_shared<GraphParent>(std::make_shared<RDDContext>())); }
    const std::shared_ptr<GraphParent> &get() const { return value_; }
private:
    explicit NativeTestCore(std::shared_ptr<GraphParent> value) : value_(std::move(value)) {}
    std::shared_ptr<GraphParent> value_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<qe_fixture::NativeTestCore> {
    static qe_fixture::NativeTestCore prepare(qe_fixture::NativeTestCore value) { validate(value);return value; }
    static void validate(const qe_fixture::NativeTestCore &value) {
        if (!value.get()) throw std::invalid_argument("missing QE fixture core");
    }
};
}
namespace qe_fixture {
class TestPlanningRDD final : public e::PlanningRDD {
    friend struct c::NodeFactory<TestPlanningRDD>;
    using Inputs = std::vector<cppgc::Member<const e::PlanningRDD>>;
    using GCArgs = std::tuple<cppgc::Member<const e::SparkPlan>, c::QualifiedNative<NativeTestCore>, Inputs>;
    static GCArgs prepare(Access &access, PP region, NativeTestCore core) {
        return {access.member(region), c::qualify_native(std::move(core)), {}};
    }
public:
    TestPlanningRDD(Access &access, GCArgs &&args) noexcept : PlanningRDD(access), fields_(std::move(args)) {}
    PP region() const override { return e::CurrentAccess::get().local(fields_.get<0>()); }
    BatchRDDPtr core() const override { return fields_.get<1>().get().get(); }
    c::PlanningChildrenView<const e::PlanningRDD> inputs() const override { return member_view(fields_.get<2>()); }
    void Trace(cppgc::Visitor *v) const override { PlanningRDD::Trace(v); fields_.Trace(v); }
protected:
    // There is no deferred compiler in this fixed native metadata fixture.
    void seal_for_execution() const override {}
private:
    c::PlanningFields<cppgc::Member<const e::SparkPlan>, c::QualifiedNative<NativeTestCore>, Inputs> fields_;
};
class ExecutionState final : public e::PlanningHeapObject {
    friend struct c::NodeFactory<ExecutionState>;
    using Callback = c::PlanningClosure<void()>;
    using CallbackField = c::FieldCodec<std::optional<Callback>>::Stored;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(Access &) { return {}; }
public:
    ExecutionState(Access &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    mutable int calls = 0;
    void set_parent(NativeTestCore value) const { parent_ = c::qualify_native(std::move(value)); }
    void set_before_return(Callback value) const { auto access = e::CurrentAccess::get(); before_return_ = c::FieldCodec<std::optional<Callback>>::store(access, value); }
    e::PlanningRDD::Ptr run(PP region) const {
        ++calls; auto access = e::CurrentAccess::get();
        auto callback = c::FieldRead<CallbackField>::read(access, before_return_);
        if (callback) (*callback)();
        if (parent_) return make<TestPlanningRDD>(region, parent_->get());
        throw std::logic_error("phase fixture cannot compute");
    }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); c::PlanningFieldTraits<CallbackField>::trace(v, before_return_); }
private:
    mutable std::optional<c::QualifiedNative<NativeTestCore>> parent_;
    mutable CallbackField before_return_;
};
class Physical final : public e::LeafExecNode {
    friend struct c::NodeFactory<Physical>;
    using Output = c::FieldCodec<Attributes>::Stored;
    struct GCArgs { GCBase base; std::tuple<std::string, Output, cppgc::Member<const ExecutionState>> fields; };
    static GCArgs prepare(Access &access, std::string name, Attributes output = {}, Borrow<ExecutionState> state = {}) {
        return {prepare_base(access), {std::move(name), c::FieldCodec<Attributes>::store(access, output), access.member(state)}};
    }
public:
    Physical(Access &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Borrow<ExecutionState> execution_state() const { return e::CurrentAccess::get().local(fields_.get<2>()); }
    Attributes output() const override { auto access = e::CurrentAccess::get(); return c::FieldRead<Output>::read(access, fields_.get<1>()); }
    std::string node_name() const override { return fields_.get<0>(); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "fixture is leaf"); return make<Physical>(node_name(), output(), execution_state()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "fixture has no expressions"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &other) const override { return node_name() == static_cast<const Physical &>(other).node_name(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(node_name()); }
    e::PlanningRDD::Ptr do_execute() const override {
        if (auto state = execution_state()) return state->run(local_self<e::SparkPlan>());
        throw std::logic_error("phase fixture cannot compute");
    }
private:
    c::PlanningFields<std::string, Output, cppgc::Member<const ExecutionState>> fields_;
};
class Analyzer final : public c::Analyzer {
    friend struct c::NodeFactory<Analyzer>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(Access &access) { return prepare_base(access, {}, c::AnalyzerSettings{}); }
public:
    Analyzer(Access &access, GCArgs &&args) noexcept : c::Analyzer(access, std::move(args)) {}
    mutable int calls = 0;
    mutable bool fail = false;
    Ptr execute_and_check(const Ptr &plan, const c::QueryPlanningTracker &) const override {
        ++calls; if (fail) throw c::AnalysisException("PHASE_TEST", "42000", {}, {}, "analysis fixture failed");
        plan->set_analyzed(); return plan;
    }
    bool is_view(const std::vector<std::string> &) const override { return false; }
};
class Optimizer final : public c::Optimizer {
    friend struct c::NodeFactory<Optimizer>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(Access &access) { return prepare_base(access, {}, c::OptimizerSettings{}); }
public:
    Optimizer(Access &access, GCArgs &&args) noexcept : c::Optimizer(access, std::move(args)) {}
    std::vector<Batch> default_batches() const override { return {{"fixture BooleanSimplification", fixed_point(10), {make<c::BooleanSimplification>()}}}; }
};
class Strategy final : public e::SparkStrategy {
    friend struct c::NodeFactory<Strategy>;
    using GCArgs = std::tuple<cppgc::Member<const ExecutionState>>;
    static GCArgs prepare(Access &access) { return {access.member(make<ExecutionState>())}; }
public:
    Strategy(Access &access, GCArgs &&args) noexcept : SparkStrategy(access), execution_(std::get<0>(args)) {}
    Borrow<ExecutionState> execution() const { return e::CurrentAccess::get().local(execution_); }
    mutable int calls = 0;
    mutable bool fail = false;
    Candidates apply(const LP &plan) const override {
        ++calls; const auto answer = cast<c::ReturnAnswer>(plan);
        check(bool(answer), "QueryExecution must wrap ReturnAnswer before SparkPlanner");
        check(answer->child()->analyzed(), "planning clone retains analyzed marker");
        answer->child()->set_tag_value(stage_tag, std::string("planner"));
        if (fail) throw std::runtime_error("planning fixture failed");
        return {make<Physical>("first", plan->output(), execution()), make<Physical>("second", plan->output(), execution())};
    }
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v); v->Trace(execution_); }
private:
    cppgc::Member<const ExecutionState> execution_;
};
class Planner final : public e::SparkPlanner {
    friend struct c::NodeFactory<Planner>;
    using GCArgs = std::tuple<cppgc::Member<const Strategy>>;
    static GCArgs prepare(Access &access) { return {access.member(make<Strategy>())}; }
public:
    Planner(Access &access, GCArgs &&args) noexcept : SparkPlanner(access), strategy_(std::get<0>(args)) {}
    Borrow<Strategy> strategy() const { return e::CurrentAccess::get().local(strategy_); }
    std::vector<StrategyPtr> strategies() const override { return {strategy()}; }
    void Trace(cppgc::Visitor *v) const override { SparkPlanner::Trace(v); v->Trace(strategy_); }
private:
    cppgc::Member<const Strategy> strategy_;
};
class Session;
class NormalizeRule final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<NormalizeRule>;
    using GCArgs = std::tuple<std::string, cppgc::Member<const Session>>;
    static GCArgs prepare(Access &access, Borrow<Session> session);
public:
    NormalizeRule(Access &access, GCArgs &&args) noexcept : Rule(access, std::move(std::get<0>(args)), true), session_(std::get<1>(args)) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *) const override;
private:
    cppgc::Member<const Session> session_;
};
class Session final : public e::QueryExecutionSession {
    friend struct c::NodeFactory<Session>;
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Analyzer>, cppgc::Member<const Optimizer>, cppgc::Member<const Planner>>;
    static GCArgs prepare(Access &access) { return {c::qualify_native(c::NativeSQLConfLease::create()), access.member(make<Analyzer>()), access.member(make<Optimizer>()), access.member(make<Planner>())}; }
public:
    Session(Access &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    auto configuration() const { return fields_.get<0>().get().get(); }
    Borrow<Analyzer> analysis() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    Borrow<Optimizer> optimization() const { return e::CurrentAccess::get().local(fields_.get<2>()); }
    Borrow<Planner> planning() const { return e::CurrentAccess::get().local(fields_.get<3>()); }
    c::NativeSQLConfLease conf_lease() const { return fields_.get<0>().get(); }
    mutable int conf_calls = 0, active = 0, cache_calls = 0, check_calls = 0, analysis_errors = 0, normalize_calls = 0;
    mutable bool fail_normalization = false, enable_check = true;
    mutable bool enable_normalization = true, rewrite_normalized = false, empty_cache = false;
    void set_conf_failure(c::PlanningFailure::Ptr failure) const { conf_failure_ = e::CurrentAccess::get().member(failure); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override {
        ++conf_calls; auto access = e::CurrentAccess::get();
        if (conf_failure_) c::PlanningFailure::rethrow(access, access.local(conf_failure_));
        return configuration();
    }
    struct Scope final : ActiveScope {
        explicit Scope(Borrow<Session> session) : session_(session) { ++session_->active; }
        ~Scope() override { --session_->active; }
        Borrow<Session> session_;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(local_self<Session>()); }
    Borrow<c::Analyzer> analyzer() const override { check(active > 0, "analysis requires active session"); return analysis(); }
    Borrow<c::Optimizer> optimizer() const override { check(active > 0, "optimization requires active session"); return optimization(); }
    Borrow<e::SparkPlanner> planner() const override { check(active > 0, "planning requires active session"); return planning(); }
    LogicalRules plan_normalization_rules() const override {
        if (!enable_normalization) return {};
        return {make<NormalizeRule>(local_self<Session>())};
    }
    LP use_cached_data(LP plan) const override {
        check(active > 0, "cache substitution requires active session"); ++cache_calls;
        cache_input_ = e::CurrentAccess::get().member(plan); return plan;
    }
    bool unsupported_operation_check_enabled() const override { return enable_check; }
    void check_for_batch(LP) const override { ++check_calls; }
    void analysis_error(e::QueryExecution::Ptr query, c::PlanningFailure::Ptr error) const override {
        check(bool(query->logical()), "analysis error event identifies its QueryExecution");
        check(bool(error), "analysis error event retains exception"); ++analysis_errors;
    }
    void Trace(cppgc::Visitor *v) const override { QueryExecutionSession::Trace(v); fields_.Trace(v); v->Trace(cache_input_); v->Trace(conf_failure_); }
private:
    bool cache_lookup_is_noop() const override { return empty_cache; }
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Analyzer>, cppgc::Member<const Optimizer>, cppgc::Member<const Planner>> fields_;
    mutable cppgc::Member<const c::LogicalPlan> cache_input_;
    mutable cppgc::Member<const c::PlanningFailure> conf_failure_;
};
NormalizeRule::GCArgs NormalizeRule::prepare(Access &access, Borrow<Session> session) { return {"test.QueryExecutionNormalization", access.member(session)}; }
NormalizeRule::Ptr NormalizeRule::apply(const Ptr &plan) const {
    auto session = e::CurrentAccess::get().local(session_); ++session->normalize_calls;
    if (session->fail_normalization) throw std::runtime_error("normalization fixture failed");
    if (session->rewrite_normalized)
        return make<c::GlobalLimit>(make<c::Literal>(duckdb::Value::INTEGER(1)), plan);
    return plan;
}
void NormalizeRule::Trace(cppgc::Visitor *v) const { Rule::Trace(v); v->Trace(session_); }
class Events final : public c::QueryPlanningTrackerCallback {
    friend struct c::NodeFactory<Events>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(Access &) { return {}; }
public:
    Events(Access &access, GCArgs &&) noexcept : QueryPlanningTrackerCallback(access) {}
    mutable int successes = 0, failures = 0, ready = 0;
    LP last_analyzed() const { return e::CurrentAccess::get().local(last_analyzed_); }
    LP last_failed() const { return e::CurrentAccess::get().local(last_failed_); }
    void analyzed(const c::QueryPlanningTracker &tracker, LP plan) const override {
        last_analyzed_ = e::CurrentAccess::get().member(plan); ++successes;
        check(tracker.phases().count(c::QueryPlanningTracker::analysis), "analysis callback follows successful phase");
    }
    void analysis_failed(const c::QueryPlanningTracker &, LP plan) const override { last_failed_ = e::CurrentAccess::get().member(plan); ++failures; }
    void ready_for_execution(const c::QueryPlanningTracker &tracker) const override { ++ready; check(tracker.phases().size() == 3, "ordinary ready follows analysis optimization and planning"); }
    void Trace(cppgc::Visitor *v) const override { QueryPlanningTrackerCallback::Trace(v); v->Trace(last_analyzed_); v->Trace(last_failed_); }
private:
    mutable cppgc::Member<const c::LogicalPlan> last_analyzed_, last_failed_;
};
class Query;
class PrepareRule final : public c::Rule<e::SparkPlan> {
    friend struct c::NodeFactory<PrepareRule>;
    using GCArgs = std::tuple<std::string, cppgc::Member<const Query>>;
    static GCArgs prepare(Access &, Borrow<Query>);
public:
    PrepareRule(Access &access, GCArgs &&args) noexcept : Rule(access, std::move(std::get<0>(args)), true), query_(std::get<1>(args)) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *) const override;
private:
    cppgc::Member<const Query> query_;
};
class Query final : public e::QueryExecution {
    friend struct c::NodeFactory<Query>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(Access &access, e::QueryExecutionSession::Ptr session, LP logical, c::QueryPlanningTracker::Ptr tracker = {},
            e::CommandExecutionMode mode = e::CommandExecutionMode::All, e::ShuffleCleanupMode cleanup = e::ShuffleCleanupMode::DoNotCleanup,
            c::PlanningPlanChangeLogSettings logging = {}) { return prepare_base(access, session, logical, tracker, mode, cleanup, logging); }
public:
    Query(Access &access, GCArgs &&args) noexcept : QueryExecution(access, std::move(args)) {}
    mutable int prepare_calls = 0, planner_calls = 0;
    mutable bool fail_prepare = false;
protected:
    Borrow<e::SparkPlanner> planner() const override { ++planner_calls; return QueryExecution::planner(); }
    PhysicalRules preparations() const override { return {make<e::exchange::EnsureRequirements>(), make<PrepareRule>(local_self<Query>())}; }
};
PrepareRule::GCArgs PrepareRule::prepare(Access &access, Borrow<Query> query) { return {"test.QueryExecutionPreparation", access.member(query)}; }
PrepareRule::Ptr PrepareRule::apply(const Ptr &plan) const {
    auto query = e::CurrentAccess::get().local(query_); ++query->prepare_calls;
    plan->set_tag_value(stage_tag, std::string("prepared")); if (query->fail_prepare) throw std::runtime_error("preparation fixture failed");
    auto physical = cast<Physical>(plan); check(bool(physical), "preparation fixture requires its metadata physical leaf");
    return make<Physical>("prepared", plan->output(), physical->execution_state());
}
void PrepareRule::Trace(cppgc::Visitor *v) const { Rule::Trace(v); v->Trace(query_); }
class Command final : public c::LeafCommand {
    friend struct c::NodeFactory<Command>;
    using GCArgs = std::tuple<PreparedOrigin, PreparedChildren>;
    static GCArgs prepare(Access &access) { return {capture_origin(), prepare_children(access, {})}; }
public:
    Command(Access &access, GCArgs &&args) noexcept : LeafCommand(access, std::move(std::get<0>(args)), std::move(std::get<1>(args))) {}
    std::string node_name() const override { return "PhaseCommand"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "command fixture is leaf"); return make<Command>(); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "command fixture has no expressions"); return copy_with_children({}); }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
LP logical() {
    auto expression = make<c::Or>(make<c::Literal>(duckdb::Value::BOOLEAN(false)), make<c::Literal>(duckdb::Value::BOOLEAN(true)));
    return make<c::Project>(c::Project::ProjectList{make<c::Alias>(expression, "value")}, make<c::OneRowRelation>());
}
// Plain native strings are observed through a fixed test slot, not a callback
// holding an unreviewed shared control block that could hide planning roots.
std::vector<std::string> logs;

void ordinary_preparation_entry_points() {
    auto session = make<Session>();
    const auto subquery_rules = e::QueryExecution::preparations(session, {}, true);
    const std::vector<std::string> expected{
        "org.apache.spark.sql.execution.bucketing.CoalesceBucketsInJoin",
        "org.apache.spark.sql.execution.dynamicpruning.PlanDynamicPruningFilters",
        "org.apache.spark.sql.execution.PlanSubqueries",
        "org.apache.spark.sql.execution.RemoveRedundantProjects",
        "org.apache.spark.sql.execution.exchange.EnsureRequirements",
        "org.apache.spark.sql.execution.InsertSortForLimitAndOffset",
        "org.apache.spark.sql.execution.ReplaceHashWithSortAgg",
        "org.apache.spark.sql.execution.RemoveRedundantSorts",
        "org.apache.spark.sql.execution.RemoveRedundantWindowGroupLimits",
        "org.apache.spark.sql.execution.bucketing.DisableUnnecessaryBucketedScan"};
    check(subquery_rules.size() == expected.size(), "ordinary subquery preparations lost a source relation rule");
    for (size_t i = 0; i < expected.size(); ++i)
        check(subquery_rules[i]->rule_name() == expected[i], "ordinary source preparation order changed");
    const auto main_rules = e::QueryExecution::preparations(session);
    check(main_rules.size() == expected.size() + 1 && main_rules.back()->rule_name() ==
        "org.apache.spark.sql.execution.reuse.ReuseExchangeAndSubquery", "only the main query appends source reuse");
    const auto logical_plan = logical(); logical_plan->set_analyzed();
    const auto before = session->planning()->strategy()->calls;
    const auto prepared = e::QueryExecution::prepare_executed_plan(session, logical_plan);
    check(prepared && prepared->output().size() == 1 && session->planning()->strategy()->calls == before + 1 &&
        session->analysis()->calls == 0 && session->cache_calls == 0 && session->normalize_calls == 0 &&
        !logical_plan->get_tag_value(stage_tag),
        "ordinary subquery clones and plans its existing LP once without rerunning analysis/cache/normalization");
    check(e::QueryExecution::prepare_executed_plan(session, prepared) &&
        session->planning()->strategy()->calls == before + 1 && session->active == 0,
        "physical overload prepares the supplied PP without replanning or leaking Session activation");
    session->planning()->strategy()->fail = true;
    rejects<std::runtime_error>([&] { e::QueryExecution::prepare_executed_plan(session, logical_plan); });
    check(session->active == 0, "ordinary planner failure restores Session activation");
    rejects<std::invalid_argument>([&] { e::QueryExecution::prepare_executed_plan({}, logical_plan); });
    rejects<std::invalid_argument>([&] { e::QueryExecution::prepare_executed_plan(session, PP{}); });
    rejects<std::invalid_argument>([&] { e::QueryExecution::prepare_executed_plan(session, LP{}); });
}
void phases_and_clones() {
    auto session = make<Session>(); auto events = make<Events>();
    auto tracker = make<c::QueryPlanningTracker>(events);
    logs.clear(); c::PlanningPlanChangeLogSettings settings;
    auto access = e::CurrentAccess::get();
    settings.sink = c::PlanningClosure<void(c::PlanChangeLogLevel, const std::string &)>::make(access, std::tuple<>{},
        [](Access &, const std::tuple<> &, c::PlanChangeLogLevel, const std::string &text) { logs.push_back(text); });
    auto query = make<Query>(session, logical(), tracker, e::CommandExecutionMode::All, e::ShuffleCleanupMode::DoNotCleanup, settings);
    check(session->analysis()->calls == 0 && tracker->phases().empty(), "construction does not evaluate phases");
    auto analyzed = query->analyzed(); check(analyzed == query->logical(), "analysis receives original plan identity");
    check(events->last_analyzed() == analyzed && events->successes == 1 && !events->last_failed(), "tracker callback receives actual analyzed LP identity after successful phase");
    auto cached = query->with_cached_data(); auto optimized = query->optimized_plan();
    check(analyzed != cached && cached != optimized && optimized->analyzed(), "each logical stage clones and retains analysis state");
    analyzed->set_tag_value(stage_tag, std::string("analyzed"));
    check(!cached->get_tag_value(stage_tag) && !optimized->get_tag_value(stage_tag), "analysis tag does not contaminate later stages");
    cached->set_tag_value(stage_tag, std::string("cached"));
    check(*analyzed->get_tag_value(stage_tag) == "analyzed" && !optimized->get_tag_value(stage_tag), "cache tag isolation");
    const auto project = cast<c::Project>(optimized);
    const auto value = cast<c::Literal>(cast<c::Alias>(project->project_list()[0])->child());
    check(value && value->value().GetValue<bool>(), "phase composition runs actual BooleanSimplification");
    query->assert_spark_plan_prepared(); auto candidate = query->spark_plan();
    check(candidate->node_name() == "first" && !optimized->get_tag_value(stage_tag), "first physical candidate selected from cloned LP");
    check(events->ready == 0, "candidate planning alone is not ready for execution");
    auto prepared = query->executed_plan();
    check(prepared->node_name() == "prepared" && !candidate->get_tag_value(stage_tag), "preparation receives cloned physical plan");
    check(query->executed_plan() == prepared && query->spark_plan() == candidate && events->ready == 1 &&
        query->prepare_calls == 1 && query->planner_calls == 1 && session->analysis()->calls == 1 && session->planning()->strategy()->calls == 1,
        "each stage and readiness initialized only once");
    check(session->normalize_calls == 1 && session->cache_calls == 1 && session->check_calls == 1 && session->active == 0,
        "normalization cache support check and active scopes preserve lifecycle");
    check(tracker->rules().count("test.QueryExecutionNormalization") && logs.size() >= 2, "normalization metering and preparation logs");
    rejects<std::logic_error>([&] { query->to_rdd(); });
    check(session->conf_calls == 0 && session->planning()->strategy()->execution()->calls == 1, "execute failure precedes config getter");
    rejects<std::logic_error>([&] { query->to_rdd(); });
    check(session->planning()->strategy()->execution()->calls == 1, "toRdd application failure is cached");
    const auto fallback = query->without_cache_substitution();
    const auto fallback_input = fallback->with_cached_data();
    check(fallback->session() == query->session() && fallback_input->fast_equals(*query->normalized()) &&
        fallback_input != cached && session->cache_calls == 1,
        "cache decline replans the original normalized computation in the same Session without another lookup");
}
void rdd_handoff() {
    auto session = make<Session>();
    auto native = NativeTestCore::create(); auto parent = native.get();
    auto execution = session->planning()->strategy()->execution();
    execution->set_parent(native);
    session->configuration()->set_conf_string("query.capture", "before-execute");
    auto access = e::CurrentAccess::get();
    using Capture = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>>;
    auto before_return = c::PlanningClosure<void()>::make(access, Capture{c::qualify_native(session->conf_lease())},
        [](Access &, const Capture &capture) { std::get<0>(capture).get().get()->set_conf_string("query.capture", "during-execute"); });
    execution->set_before_return(before_return);
    auto query = make<Query>(session, logical());
    auto result = query->to_rdd();
    const auto plan = query->executed_plan();
    const auto plan_rdd = plan->execute();
    check(plan_rdd && plan_rdd == plan->execute() && plan_rdd->core() == parent &&
        plan_rdd->core()->get_num_partitions() == 1 && execution->calls == 1,
        "SparkPlan caches the planning attachment to its native RDD");
    auto wrapper = e::export_execution_rdd(result);
    check(wrapper && wrapper->sql_rdd == parent && wrapper->first_parent<duckdb::DataChunk>() == parent,
        "QueryExecution returns the permanent SQLExecutionRDD around its prepared plan RDD");
    check(query->to_rdd() == result && execution->calls == 1 && session->conf_calls == 1,
        "toRdd LazyTry caches graph, physical execute and config access");
    session->configuration()->set_conf_string("query.capture", "after-wrapper");
    auto context = std::make_shared<lemo::TaskContextImpl>(1, 0, 0, 0, 0, 1, nullptr,
        std::make_shared<lemo::LocalProperties>(), nullptr, nullptr, 1);
    lemo::TaskContext::set_task_context(context.get());
    auto split = wrapper->partitions()->at(0);
    rejects<std::runtime_error>([&] { wrapper->compute(*split, *context); });
    check(parent->observed == "during-execute", "source execute-before-conf order and wrapper creation-time capture");
    lemo::TaskContext::unset();
    auto failed = make<Session>();
    failed->planning()->strategy()->execution()->set_parent(native);
    auto config_error = std::make_exception_ptr(std::runtime_error("config acquisition failed"));
    failed->set_conf_failure(c::PlanningFailure::capture(access, config_error));
    auto bad = make<Query>(failed, logical());
    for (int i = 0; i < 2; ++i) {
        std::exception_ptr error; try { bad->to_rdd(); } catch (...) { error = std::current_exception(); }
        check(error == config_error, "toRdd preserves config failure identity");
    }
    check(failed->conf_calls == 1 && failed->planning()->strategy()->execution()->calls == 1,
        "toRdd config failure is cached after successful physical execute");
}
void cached_failures() {
    auto session = make<Session>(); auto events = make<Events>();
    auto tracker = make<c::QueryPlanningTracker>(events);
    session->analysis()->fail = true; auto query = make<Query>(session, logical(), tracker);
    rejects<c::AnalysisException>([&] { query->assert_analyzed(); });
    session->analysis()->fail = false;
    rejects<c::AnalysisException>([&] { query->assert_analyzed(); });
    check(session->analysis()->calls == 1 && events->failures == 1 && events->successes == 0 &&
        events->last_failed() == query->logical() && !events->last_analyzed() &&
        session->analysis_errors == 2 && tracker->phases().empty() && session->active == 0,
        "analysis failure cached, event per assert, no phase success or leaked active scope");
    auto normalize_session = make<Session>(); normalize_session->fail_normalization = true;
    auto normalization = make<Query>(normalize_session, logical());
    rejects<std::runtime_error>([&] { normalization->optimized_plan(); });
    normalize_session->fail_normalization = false;
    rejects<std::runtime_error>([&] { normalization->optimized_plan(); });
    check(normalize_session->normalize_calls == 1 && normalize_session->cache_calls == 0 &&
        !normalization->tracker()->phases().count(c::QueryPlanningTracker::optimization), "failed normalization never publishes optimization success");
    auto plan_session = make<Session>(); plan_session->planning()->strategy()->fail = true;
    auto planning = make<Query>(plan_session, logical());
    rejects<std::runtime_error>([&] { planning->spark_plan(); });
    plan_session->planning()->strategy()->fail = false;
    rejects<std::runtime_error>([&] { planning->spark_plan(); });
    check(plan_session->planning()->strategy()->calls == 1 &&
        !planning->tracker()->phases().count(c::QueryPlanningTracker::planning) && plan_session->active == 0,
        "failed candidate planning is cached without phase success");
    auto prepare_session = make<Session>(); auto prepare_events = make<Events>();
    auto preparation = make<Query>(prepare_session, logical(), make<c::QueryPlanningTracker>(prepare_events));
    preparation->fail_prepare = true;
    rejects<std::runtime_error>([&] { preparation->executed_plan(); });
    preparation->fail_prepare = false;
    rejects<std::runtime_error>([&] { preparation->executed_plan(); });
    rejects<std::runtime_error>([&] { preparation->to_rdd(); });
    check(!preparation->spark_plan()->get_tag_value(stage_tag) &&
        prepare_session->planning()->strategy()->execution()->calls == 0,
        "failed preparation does not mutate the cached candidate or start physical execution");
    check(preparation->prepare_calls == 1 && prepare_events->ready == 0 && prepare_session->active == 0,
        "failed preparation cached and never notifies ready");
    auto defaults = make<e::QueryExecution>(make<Session>(), logical());
    rejects<e::UnsupportedQueryExecutionPath>([&] { defaults->executed_plan(); });
}
void command_modes() {
    auto session = make<Session>(); auto command = make<Command>();
    auto all = make<Query>(session, command);
    rejects<e::UnsupportedQueryExecutionPath>([&] { all->command_executed(); });
    auto non_root = make<Query>(session, command, c::QueryPlanningTracker::Ptr{}, e::CommandExecutionMode::NonRoot);
    check(non_root->command_executed() == command, "NON_ROOT leaves root command for physical execution");
    auto skip = make<Query>(session, command, c::QueryPlanningTracker::Ptr{}, e::CommandExecutionMode::Skip);
    check(skip->command_executed() == command, "SKIP preserves analyzed command");
    auto nested = make<c::Project>(c::Project::ProjectList{}, command);
    auto non_root_nested = make<Query>(session, nested, c::QueryPlanningTracker::Ptr{}, e::CommandExecutionMode::NonRoot);
    rejects<e::UnsupportedQueryExecutionPath>([&] { non_root_nested->command_executed(); });
}
void normalization_and_lazy_detection() {
    auto session = make<Session>(); auto first = make<Query>(session, logical()); auto second = make<Query>(session, logical());
    check(first->id() != second->id(), "query identities unique");
    check(!first->is_lazy_analysis(), "ordinary expression is not LazyExpression");
    auto lazy = make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(make<c::LazyExpression>(make<c::Literal>(duckdb::Value::INTEGER(1))), "lazy")},
        make<c::OneRowRelation>());
    auto query = make<Query>(session, lazy); check(query->is_lazy_analysis() && session->analysis()->calls == 0, "lazy detection does not trigger analysis");
    session->enable_check = false; first->with_cached_data(); check(session->check_calls == 0, "source support check flag respected");
    rejects<std::invalid_argument>([&] { e::QueryExecution::prepare_for_execution({Borrow<c::Rule<e::SparkPlan>>{}}, make<Physical>("x")); });
}
void empty_cache_validation_boundary() {
    const auto session = make<Session>();
    session->empty_cache = true;
    session->enable_normalization = false;
    const auto unchanged = make<Query>(session, logical());
    const auto cached = unchanged->with_cached_data();
    check(cached != unchanged->analyzed() && cached->fast_equals(*unchanged->analyzed()) &&
          session->check_calls == 1 && session->cache_calls == 0,
          "empty cache skips lookup only after checking the unchanged analyzed input");

    session->enable_normalization = true;
    session->rewrite_normalized = true;
    const auto rewritten = make<Query>(session, logical());
    check(bool(cast<c::GlobalLimit>(rewritten->with_cached_data())) &&
          session->check_calls == 2 && session->cache_calls == 1,
          "rewritten normalized plans still pass through the cache admission boundary");

    session->enable_normalization = false;
    session->empty_cache = false;
    make<Query>(session, logical())->with_cached_data();
    check(session->check_calls == 3 && session->cache_calls == 2,
          "a cache with entries still runs normal cache admission");
}
// Metadata-only implementations exercise real cache object identity and traced
// edges. They never submit work or fabricate a materialization result.
namespace aq = e::adaptive;
int cached_stage_destructions = 0;
class CachedStage final : public aq::ExchangeQueryStageExec {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const aq::AdaptiveExecutionContext>> fields; };
    friend struct c::NodeFactory<CachedStage>;
    static GCArgs prepare(Access &access, int32_t id, PP plan, aq::AdaptiveExecutionContext::Ptr context) {
        auto failure = c::PlanningFailure::capture(access, std::make_exception_ptr(std::runtime_error("cache fixture closed")));
        auto outcome = aq::MaterializationOutcome::from_signal(access, aq::NativeMaterializationSignal::create(), failure);
        return {prepare_exchange(access, id, plan, plan->canonicalized(), "CacheStage", outcome), {access.member(context)}};
    }
public:
    CachedStage(Access &access, GCArgs &&args) noexcept
        : ExchangeQueryStageExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    ~CachedStage() override { ++cached_stage_destructions; }
    aq::AdaptiveExecutionContext::Ptr context() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    c::Statistics get_runtime_statistics() const override { throw std::logic_error("cache fixture has no runtime statistics"); }
    Borrow<aq::ExchangeQueryStageExec> new_reuse_instance(int32_t id, Attributes) const override {
        return make<CachedStage>(id, plan(), context());
    }
    std::string node_name() const override { return "CacheStageFixture"; }
    void Trace(cppgc::Visitor *visitor) const override { ExchangeQueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    MaterializationFuture do_materialize() const override { throw std::logic_error("cache fixture must not submit work"); }
    void do_cancel(const std::string &) const override { throw std::logic_error("cache fixture must not cancel work"); }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "cached stage is a leaf"); return make<CachedStage>(id(), plan(), context()); }
private:
    c::PlanningFields<cppgc::Member<const aq::AdaptiveExecutionContext>> fields_;
};
class CachedSubquery final : public e::BaseSubqueryExec {
    struct GCArgs { PreparedOrigin origin; std::tuple<std::string, std::vector<cppgc::Member<const e::SparkPlan>>> fields; };
    friend struct c::NodeFactory<CachedSubquery>;
    static GCArgs prepare(Access &access, std::string name, PP child) {
        return {capture_origin(), {std::move(name), {access.member(child)}}};
    }
public:
    CachedSubquery(Access &access, GCArgs &&args) noexcept : BaseSubqueryExec(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    Ptr child() const override { return e::CurrentAccess::get().local(fields_.get<1>().front()); }
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<1>()); }
    std::string node_name() const override { return "CacheSubqueryFixture"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { BaseSubqueryExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.size() == 1, "cached subquery has one child"); return make<CachedSubquery>(name(), children.front()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "cached subquery has no expression arguments"); return make<CachedSubquery>(name(), child()); }
    bool same_parameters(const e::SparkPlan &other) const override { return name() == static_cast<const CachedSubquery &>(other).name(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(name()); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("cache fixture must not execute a subquery"); }
private:
    c::PlanningFields<std::string, std::vector<cppgc::Member<const e::SparkPlan>>> fields_;
};
void deep_native_rdd_admission() {
    const auto condition = make<c::Literal>(duckdb::Value::BOOLEAN(true));
    const auto wrap = [&](PP plan) {
        for (int depth = 0; depth < 128; ++depth) plan = make<e::FilterExec>(condition, plan);
        return plan;
    };
    const auto empty = [](bool nullable) {
        const auto value = make<c::AttributeReference>("value", duckdb::LogicalType::BIGINT, nullable);
        return make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{value}));
    };
    const auto first = empty(false);
    const auto second = empty(true);
    e::detail::require_native_rdd_plan(wrap(first));
    using e::exchange::ShuffleExchangeExec;
    using e::exchange::ShuffleOrigin;
    const auto hash = make<c::HashPartitioning>(c::Expression::Children{first->output()[0]}, 1);
    e::detail::require_native_rdd_plan(make<ShuffleExchangeExec>(hash, first, ShuffleOrigin::ENSURE_REQUIREMENTS));

    const auto round_robin = make<c::RoundRobinPartitioning>(4);
    e::detail::require_native_rdd_plan(
        make<ShuffleExchangeExec>(round_robin, first, ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE));
    rejects<e::UnsupportedQueryExecutionPath>([&] {
        e::detail::require_native_rdd_plan(
            make<ShuffleExchangeExec>(round_robin, first, ShuffleOrigin::REPARTITION_BY_NUM));
    });
    e::detail::require_native_rdd_plan(make<ShuffleExchangeExec>(
        round_robin, first, ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE, std::optional<int64_t>{1024}));
    rejects<e::UnsupportedQueryExecutionPath>([&] {
        e::detail::require_native_rdd_plan(make<ShuffleExchangeExec>(
            make<c::RoundRobinPartitioning>(4097), first, ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE));
    });

    const auto union_plan = make<e::UnionExec>(e::SparkPlan::Children{first, second, first});
    e::detail::require_native_rdd_plan(wrap(union_plan));
    check(union_plan->output()[0]->expr_id() == first->output()[0]->expr_id() &&
        union_plan->output()[0]->nullable(), "Union must retain the first branch identity and combine branch nullability");
    rejects<e::UnsupportedQueryExecutionPath>([&] {
        e::detail::require_native_rdd_plan(wrap(make<Physical>("unsupported deep leaf")));
    });
}

void adaptive_context_cache_lifetime() {
    e::PlanningHeapHost host;
    auto root = host.export_root([](Access &) {
        auto thread_context = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto session = make<Session>(); auto query = make<Query>(session, logical());
        auto context = make<aq::AdaptiveExecutionContext>(session, query);
        auto plan = make<Physical>("cached"); auto key = plan->canonicalized();
        auto equivalent = make<Physical>("cached")->canonicalized();
        check(key != equivalent && key->fast_equals(*equivalent), "cache test requires distinct equivalent canonical keys");
        auto first = make<CachedStage>(1, plan, context); auto second = make<CachedStage>(2, plan, context);
        check(context->cache_stage(key, first) == first && context->cache_stage(equivalent, second) == first &&
            context->find_stage(equivalent) == first, "AQE stage cache preserves first actual stage across equivalent keys");
        auto subquery = make<CachedSubquery>("first", plan);
        check(context->cache_subquery(key, subquery) == subquery &&
            context->cache_subquery(equivalent, make<CachedSubquery>("second", plan)) == subquery &&
            context->find_subquery(equivalent) == subquery, "AQE subquery cache shares first actual subquery across equivalent keys");
        auto independent = make<aq::AdaptiveExecutionContext>(session, make<Query>(session, logical()));
        check(!independent->find_stage(key) && !independent->find_subquery(key), "different queries must not share an application-wide AQE cache");
        check(!first->is_materialized() && !first->has_failed(), "cache insertion must not publish stage completion");
        return context;
    });
    host.collect(); const auto retained = cached_stage_destructions;
    e::PlanningRoot<const CachedStage> stage_root;
    host.invoke([&](Access &access) {
        auto context = access.borrow(root); auto key = make<Physical>("cached")->canonicalized();
        auto stage = cast<CachedStage>(context->find_stage(key));
        check(stage && stage->id() == 1 && stage->context() == context && context->find_subquery(key)->name() == "first",
            "context Root traces both caches and the stage-to-context cycle across frames and collection");
        stage_root = access.export_root(stage);
    });
    root.reset(); host.collect();
    check(cached_stage_destructions == retained, "stage Root handoff must retain its actual context cache cycle");
    host.invoke([&](Access &access) {
        auto stage = access.borrow(stage_root); auto context = stage->context();
        check(context->session() && context->query_execution()->logical() &&
            context->find_stage(make<Physical>("cached")->canonicalized()) == stage,
            "root handoff must preserve actual query and cache identity");
    });
    stage_root.reset(); host.collect();
    check(cached_stage_destructions > retained, "last external root must release the context cache cycle");
    host.close();
}
void retained_phases_after_collection() {
    e::PlanningHeapHost host;
    auto query = host.export_root([](Access &) {
        auto thread_context = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto session = make<Session>();
        auto result = make<Query>(session, logical(), make<c::QueryPlanningTracker>(make<Events>()));
        (void)result->executed_plan();
        auto context = make<e::adaptive::AdaptiveExecutionContext>(session, result);
        check(context->session() == session && context->query_execution() == result, "context binds the actual query and Session identities");
        check(context->record_shuffle_id(7) && !context->record_shuffle_id(7), "AQE context records each observed Shuffle identity once");
        return context;
    });
    host.collect();
    host.invoke([&](Access &access) {
        auto thread_context = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto context = access.borrow(query);
        auto retained = cast<Query>(context->query_execution());
        check(cast<Session>(context->session()) && context->contains_shuffle_id(7) && !context->contains_shuffle_id(8),
            "AQE context retains the actual Session, QueryExecution and observed Shuffle IDs across collection");
        auto key = retained->spark_plan()->canonicalized();
        check(!context->find_stage(key) && !context->find_subquery(key), "empty AQE reuse caches must remain genuine misses");
        rejects<std::invalid_argument>([&] { context->find_stage(retained->spark_plan()); });
        rejects<std::invalid_argument>([&] { context->cache_stage(key, {}); });
        rejects<std::invalid_argument>([&] { make<e::adaptive::AdaptiveExecutionContext>(make<Session>(), retained); });
        check(retained->logical()->output().size() == 1 && retained->analyzed()->analyzed(), "query retains original and analyzed graph across frames and collection");
        check(retained->executed_plan()->node_name() == "prepared" && retained->spark_plan()->node_name() == "first", "query traces both physical stage caches");
        check(retained->prepare_calls == 1 && retained->planner_calls == 1 && retained->tracker()->phases().size() == 3,
            "collection does not recompute cached stages or lose managed tracker");
    });
    query.reset();
    host.collect();
    host.close();
}

} // namespace qe_fixture

TEST(SparkQueryExecution, DeepNativeRddAdmission) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::deep_native_rdd_admission();
    });
}

TEST(SparkQueryExecution, OrdinaryPreparationEntryPoints) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::ordinary_preparation_entry_points();
    });
}

TEST(SparkQueryExecution, PhasesAndClones) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::phases_and_clones();
    });
}

TEST(SparkQueryExecution, RddHandoff) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::rdd_handoff();
    });
}

TEST(SparkQueryExecution, CachedFailures) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::cached_failures();
    });
}

TEST(SparkQueryExecution, CommandModes) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::command_modes();
    });
}

TEST(SparkQueryExecution, NormalizationAndLazyDetection) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::normalization_and_lazy_detection();
    });
}

TEST(SparkQueryExecution, EmptyCacheValidationBoundary) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        qe_fixture::empty_cache_validation_boundary();
    });
}

TEST(SparkQueryExecution, RetainedPhasesAfterCollection) {
    qe_fixture::retained_phases_after_collection();
}

TEST(SparkQueryExecution, AdaptiveContextCacheLifetime) {
    qe_fixture::adaptive_context_cache_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
