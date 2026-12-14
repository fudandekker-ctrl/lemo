#include "gtest_runner.hpp"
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
// SQLExecutionSuite SPARK-10548 / registry / source withSQLConfPropagated.
// Lifecycle fixtures supply actual Context properties and listener bus. They
// deliberately do not claim distributed query computation or PG integration.
#include "lemo/execution/sql_execution.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/ui/sql_execution_events.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/cli/native_plan_result.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/rdd/inheritable_local_properties.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <iostream>
#include <thread>
namespace lemo::sql_execution_test {
class FaultBus final : public scheduler::LiveListenerBus {
public:
    FaultBus() : LiveListenerBus(std::make_shared<SparkConf>(false)) {}
    bool fail_end = false;
    void post(scheduler::SparkListenerEvent::Ptr event) override {
        if (fail_end && std::dynamic_pointer_cast<const execution::ui::SparkListenerSQLExecutionEnd>(event)) {
            fail_end = false;
            throw std::runtime_error("end-event-cleanup-error");
        }
        LiveListenerBus::post(std::move(event));
    }
};
class Context final : public SparkContext {
public:
    Context() : bus_(std::make_shared<FaultBus>()) {}
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return {}; }
    std::shared_ptr<LocalProperties> get_local_properties() const override {
        if (property_accesses_until_failure > 0 && --property_accesses_until_failure == 0)
            throw std::runtime_error("property-cleanup-error");
        return properties_.get();
    }
    mutable int property_accesses_until_failure = 0;
    void fail_next_end() { bus_->fail_end = true; }
    void set_local_properties(std::shared_ptr<LocalProperties> value) override { properties_.set(std::move(value)); }
    std::shared_ptr<scheduler::LiveListenerBus> listener_bus() const override { return missing_bus ? nullptr : bus_; }
    bool missing_bus = false;
protected:
    util::CallSite capture_call_site() const override { return {"SQL action", "SQL action source"}; }
private:
    mutable util::InheritableLocalProperties properties_;
    const std::shared_ptr<FaultBus> bus_;
    int32_t next_ = 0;
};
class ContextLease final {
public:
    static ContextLease create() { return ContextLease(std::make_shared<Context>()); }
    const std::shared_ptr<Context> &get() const { return value_; }
private:
    explicit ContextLease(std::shared_ptr<Context> value) : value_(std::move(value)) {}
    const std::shared_ptr<Context> value_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<sql_execution_test::ContextLease> {
    static sql_execution_test::ContextLease prepare(sql_execution_test::ContextLease value) {
        validate(value);
        return value;
    }
    static void validate(const sql_execution_test::ContextLease &value) {
        if (!value.get()) throw std::invalid_argument("missing SQLExecution fixture Context");
    }
};
}
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using LP = c::LogicalPlan::Ptr;
template<class T> using Borrow = e::PlanningBorrow<const T>;
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Analysis final : public c::Analyzer {
    friend struct c::NodeFactory<Analysis>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return prepare_base(access, {}, c::AnalyzerSettings{}); }
public:
    Analysis(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Analyzer(access, std::move(args)) {}
    Ptr execute_and_check(const Ptr &plan, const c::QueryPlanningTracker &) const override { plan->set_analyzed(); return plan; }
    bool is_view(const std::vector<std::string> &) const override { return false; }
};
class Optimization final : public c::Optimizer {
    friend struct c::NodeFactory<Optimization>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return prepare_base(access, {}, c::OptimizerSettings{}); }
public:
    Optimization(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Optimizer(access, std::move(args)) {}
    std::vector<Batch> default_batches() const override { return {}; }
};
class Strategy final : public e::SparkStrategy {
    friend struct c::NodeFactory<Strategy>;
    struct GCArgs {};
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Strategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkStrategy(access) {}
    Candidates apply(const LP &logical) const override {
        const auto answer = e::CurrentAccess::get().cast<const c::ReturnAnswer>(logical);
        const auto input = answer ? answer->child() : logical;
        if (dynamic_cast<const c::OneRowRelation *>(&*input)) return {make<e::EmptyRelationExec>(input)};
        if (answer) return {plan_later(input)};
        return {};
    }
};
class Planner final : public e::SparkPlanner {
    friend struct c::NodeFactory<Planner>;
    struct GCArgs { cppgc::Member<const Strategy> strategy; cppgc::Member<const e::BasicOperators> basic; };
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {access.member(make<Strategy>()), access.member(make<e::BasicOperators>())}; }
public:
    Planner(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanner(access), strategy_(args.strategy), basic_(args.basic) {}
    std::vector<StrategyPtr> strategies() const override { return {e::CurrentAccess::get().local(basic_), e::CurrentAccess::get().local(strategy_)}; }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanner::Trace(visitor); visitor->Trace(strategy_); visitor->Trace(basic_); }
private:
    cppgc::Member<const Strategy> strategy_;
    cppgc::Member<const e::BasicOperators> basic_;
};
class Session final : public e::QueryExecutionSession {
    friend struct c::NodeFactory<Session>;
    using Stored = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>,
        c::QualifiedNative<lemo::sql_execution_test::ContextLease>, cppgc::Member<const Analysis>,
        cppgc::Member<const Optimization>, cppgc::Member<const Planner>>;
    using GCArgs = Stored;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        return {c::qualify_native(c::NativeSQLConfLease::create()),
            c::qualify_native(lemo::sql_execution_test::ContextLease::create()),
            access.member(make<Analysis>()), access.member(make<Optimization>()), access.member(make<Planner>())};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return fields_.get<0>().get().get(); }
    std::shared_ptr<lemo::sql::internal::SQLConf> writable_conf() const { return fields_.get<0>().get().get(); }
    std::shared_ptr<lemo::SparkContext> spark_context() const override { return fields_.get<1>().get().get(); }
    struct Scope final : ActiveScope {
        explicit Scope(lemo::sql::internal::SQLConf::Ptr conf) : conf(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope conf;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(writable_conf()); }
    Borrow<c::Analyzer> analyzer() const override { return e::CurrentAccess::get().local(fields_.get<2>()); }
    Borrow<c::Optimizer> optimizer() const override { return e::CurrentAccess::get().local(fields_.get<3>()); }
    Borrow<e::SparkPlanner> planner() const override { return e::CurrentAccess::get().local(fields_.get<4>()); }
    e::QueryExecution::Ptr execute_plan(LogicalPtr, e::CommandExecutionMode) const override;
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr value) const override { return value; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override {}
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override {}
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, c::QualifiedNative<lemo::sql_execution_test::ContextLease>,
        cppgc::Member<const Analysis>, cppgc::Member<const Optimization>, cppgc::Member<const Planner>> fields_;
};
class Query final : public e::QueryExecution {
    friend struct c::NodeFactory<Query>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::QueryExecutionSession::Ptr session,
            LP logical = {}, e::CommandExecutionMode mode = e::CommandExecutionMode::Skip) {
        return prepare_base(access, session, logical ? logical : make<c::OneRowRelation>(), {}, mode);
    }
public:
    Query(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecution(access, std::move(args)) {}
    mutable bool fail_preparation = false;
protected:
    PhysicalRules preparations() const override {
        if (fail_preparation) throw std::runtime_error("original-preparation-error");
        return {};
    }
};
e::QueryExecution::Ptr Session::execute_plan(LogicalPtr logical, e::CommandExecutionMode mode) const {
    return make<Query>(local_self<Session>(), logical, mode);
}
void scopes_and_events() {
    auto session = make<Session>(); auto context = session->spark_context();
    context->set_local_property(e::SQLExecution::EXECUTION_ID_KEY, "prior");
    context->set_local_property("spark.local.option", "prior-option");
    context->set_local_property("spark.jobGroup.id", "group-7");
    session->writable_conf()->set_conf_string("spark.local.option", "query-option");
    session->writable_conf()->set_conf_string("non.spark.option", "not-a-job-property");
    auto outer = make<Query>(session); auto inner = make<Query>(session);
    int64_t outer_id = -1, inner_id = -1;
    const auto returned = e::SQLExecution::with_new_execution_id(outer, std::string("collect"), [&] {
        check(e::QueryExecutionSession::active_session() == session, "new execution installs actual Session");
        outer_id = std::stoll(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY).value());
        check(e::SQLExecution::get_query_execution(outer_id) == outer, "active execution lookup returns exact query");
        check(context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY) == std::to_string(outer_id), "root ID matches root execution");
        check(context->get_local_property("spark.local.option") == "query-option" &&
            !context->get_local_property("non.spark.option"), "only spark-prefixed SQLConf propagates");
        check(context->get_local_property("spark.job.interruptOnCancel") == "true", "source interrupt-on-cancel default installed");
        return e::SQLExecution::with_new_execution_id(inner, std::string("nested"), [&] {
            inner_id = std::stoll(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY).value());
            check(inner_id != outer_id && e::SQLExecution::get_query_execution(inner_id) == inner,
                "nested SQL execution has its own independent ID and query");
            check(context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY) == std::to_string(outer_id), "nested execution preserves root ID");
            return 41;
        });
    });
    check(returned == 41 && outer_id != inner_id, "SQL action returns actual result");
    check(!e::SQLExecution::get_query_execution(outer_id) && !e::SQLExecution::get_query_execution(inner_id), "completed query registry entries removed");
    check(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "prior" &&
        !context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY) &&
        !context->get_local_property("spark.job.interruptOnCancel") &&
        context->get_local_property("spark.local.option") == "prior-option", "outer finally restores original Context properties");
    check(!e::QueryExecutionSession::active_session(), "outer Session scope restored");
    const auto events = context->listener_bus()->queued_events().value();
    check(events.size() == 4, "two executions publish matching start/end events");
    const auto start = std::dynamic_pointer_cast<const e::ui::SparkListenerSQLExecutionStart>(events[0]);
    const auto end = std::dynamic_pointer_cast<const e::ui::SparkListenerSQLExecutionEnd>(events[3]);
    check(start && start->execution_id == outer_id && start->root_execution_id == outer_id && start->job_group_id == "group-7",
        "native event metadata preserves source ID and job group");
    check(end && end->execution_id == outer_id && end->execution_name == "collect" && end->error_message == "" && end->duration >= 0,
        "successful terminal event contains source name/duration/empty error");
    bool failed = false;
    try { e::SQLExecution::with_new_execution_id(inner, [&] { throw std::runtime_error("original-action-error"); }); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "original-action-error"; }
    check(failed && !e::QueryExecutionSession::active_session() &&
        context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "prior", "body failure keeps original error and restores scope");
    failed = false;
    try { e::SQLExecution::with_new_execution_id_on_error(inner, "failed-before-action", std::make_exception_ptr(std::runtime_error("early-error"))); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "early-error"; }
    check(failed && context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "prior", "error entry posts events and restores IDs");
    const auto after = context->listener_bus()->queued_events().value();
    const auto error_end = std::dynamic_pointer_cast<const e::ui::SparkListenerSQLExecutionEnd>(after.back());
    check(error_end && error_end->error_message == "early-error", "error event stores owned diagnostic without an exception graph");
    e::SQLExecution::with_execution_id(session, "known-123", [&] {
        check(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "known-123", "known execution ID installed");
        check(!context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY), "known execution wrapper does not invent a root");
    });
    check(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "prior", "known execution wrapper restores original ID");
    int value = 17;
    int &reference = e::SQLExecution::with_new_execution_id(inner, [&]() -> int & { return value; });
    check(&reference == &value, "synchronous execution preserves reference return semantics");
    auto failed_query = make<Query>(session);
    failed_query->fail_preparation = true;
    bool body_called = false;
    failed = false;
    try { e::SQLExecution::with_new_execution_id(failed_query, [&] { body_called = true; }); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "original-preparation-error"; }
    check(failed && !body_called && !e::QueryExecutionSession::active_session() &&
        context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "prior",
        "planning failure precedes action and restores execution registry and properties");
    auto native_context = std::static_pointer_cast<lemo::sql_execution_test::Context>(context);
    native_context->missing_bus = true;
    failed = false;
    try { e::SQLExecution::with_new_execution_id(inner, [] {}); }
    catch (const e::UnsupportedQueryExecutionPath &) { failed = true; }
    native_context->missing_bus = false;
    check(failed && context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "prior" &&
        !e::QueryExecutionSession::active_session(), "missing actual bus cannot fabricate lifecycle completion");
    e::SQLExecution::with_sql_conf_propagated(session, [&] {
        check(context->get_local_property("spark.local.option") == "query-option", "explicit conf propagation applies exact setting");
    });
    check(context->get_local_property("spark.local.option") == "prior-option", "explicit conf propagation restores setting");
}
// SQLExecution.scala:156-230: a failing inner finally replaces the body
// failure, outer finally blocks still execute, and one finally stops at its
// first failing statement. Injection belongs solely to this native test host.
void finally_failure_precedence() {
    const auto session = make<Session>();
    const auto context = std::static_pointer_cast<lemo::sql_execution_test::Context>(session->spark_context());
    const auto query = make<Query>(session);
    session->writable_conf()->set_conf_string("spark.cleanup.a", "new-a");
    session->writable_conf()->set_conf_string("spark.cleanup.b", "new-b");
    const auto reset = [&] {
        context->property_accesses_until_failure = 0;
        context->set_local_property(e::SQLExecution::EXECUTION_ID_KEY, "before");
        context->set_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY, {});
        context->set_local_property("spark.job.interruptOnCancel", {});
        context->set_local_property("spark.cleanup.a", "old-a");
        context->set_local_property("spark.cleanup.b", "old-b");
    };
    const auto no_active_scope = [&] {
        check(!e::QueryExecutionSession::active_session(), "failed finally unwinds actual Session scope");
    };
    int64_t id = -1;
    reset();
    bool replaced = false;
    try {
        e::SQLExecution::with_new_execution_id(query, [&] {
            id = std::stoll(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY).value());
            context->fail_next_end();
            throw std::runtime_error("body-error");
        });
    } catch (const std::runtime_error &error) { replaced = std::string(error.what()) == "end-event-cleanup-error"; }
    check(replaced && !e::SQLExecution::get_query_execution(id) &&
        context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "before" &&
        !context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY) &&
        context->get_local_property("spark.cleanup.a") == "old-a" &&
        context->get_local_property("spark.cleanup.b") == "old-b",
        "end-event finally replaces body failure while conf and registry finally still run");
    no_active_scope();

    reset(); replaced = false;
    try {
        e::SQLExecution::with_new_execution_id(query, [&] {
            id = std::stoll(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY).value());
            context->property_accesses_until_failure = 1;
            throw std::runtime_error("body-error");
        });
    } catch (const std::runtime_error &error) { replaced = std::string(error.what()) == "property-cleanup-error"; }
    const auto events = context->listener_bus()->queued_events().value();
    const auto end = std::dynamic_pointer_cast<const e::ui::SparkListenerSQLExecutionEnd>(events.back());
    check(replaced && end && end->execution_id == id && end->error_message == "body-error" &&
        !e::SQLExecution::get_query_execution(id) &&
        context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "before" &&
        !context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY) &&
        !context->get_local_property("spark.job.interruptOnCancel") &&
        context->get_local_property("spark.cleanup.a") == "new-a" &&
        context->get_local_property("spark.cleanup.b") == "new-b",
        "conf finally failure stops that foreach but outer registry/ID/root/interrupt finally still runs");
    no_active_scope();

    reset(); replaced = false;
    try {
        e::SQLExecution::with_new_execution_id(query, [&] {
            id = std::stoll(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY).value());
            // Two SQLConf properties restore first; the next access is outer
            // ID restoration, immediately after the registry was removed.
            context->property_accesses_until_failure = 3;
            throw std::runtime_error("body-error");
        });
    } catch (const std::runtime_error &error) { replaced = std::string(error.what()) == "property-cleanup-error"; }
    check(replaced && !e::SQLExecution::get_query_execution(id) &&
        context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == std::to_string(id) &&
        context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY) == std::to_string(id) &&
        context->get_local_property("spark.job.interruptOnCancel") == "true" &&
        context->get_local_property("spark.cleanup.a") == "old-a" &&
        context->get_local_property("spark.cleanup.b") == "old-b",
        "outer registry removal precedes ID restoration; its failure skips root and interrupt restoration");
    no_active_scope();
    reset(); replaced = false;
    try {
        e::SQLExecution::with_execution_id(session, "known", [&] {
            context->property_accesses_until_failure = 1;
            throw std::runtime_error("known-body-error");
        });
    } catch (const std::runtime_error &error) { replaced = std::string(error.what()) == "property-cleanup-error"; }
    check(replaced && context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "known" &&
        context->get_local_property("spark.cleanup.a") == "old-a" &&
        context->get_local_property("spark.cleanup.b") == "old-b",
        "known-ID finally replaces body error and outer SQLConf restoration still runs");
    no_active_scope();
    reset();
}

namespace cmd = e::command;
class State final:public e::PlanningHeapObject {
    using GCArgs=std::tuple<cppgc::Member<const e::CollectedPlanResult>,std::vector<cppgc::Member<const c::Attribute>>>;
    friend struct c::NodeFactory<State>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::CollectedPlanResult::Ptr rows) {
        std::vector<cppgc::Member<const c::Attribute>> output;
        for(size_t i=0;i<rows->types().size();++i)output.push_back(access.member(make<c::AttributeReference>("value",rows->types()[i])));
        return {access.member(rows),std::move(output)};
    }
public:
    State(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args)){}
    e::SparkPlan::Attributes output()const {auto access=e::CurrentAccess::get();return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access,fields_.get<1>());}
    e::CollectedPlanResult::Ptr run(e::QueryExecutionSession::Ptr session,e::SparkPlan::Ptr child={})const {
        ++calls;check(session->sql_conf()==lemo::sql::internal::SQLConf::get() &&
            e::QueryExecutionSession::active_session() == session,"command requires its actual query Session scope");
        if (auto id = session->spark_context()->get_local_property(e::SQLExecution::EXECUTION_ID_KEY)) {
            const auto query = e::SQLExecution::get_query_execution(std::stoll(*id));
            if (query) last_execution_id = std::stoll(*id);
        }
        if(failures>0){--failures;throw std::runtime_error("actual command run failure");}
        observed_child_=e::CurrentAccess::get().member(child);return e::CurrentAccess::get().local(fields_.get<0>());
    }
    void result(e::CollectedPlanResult::Ptr rows)const{fields_.get<0>()=e::CurrentAccess::get().member(rows);}
    e::SparkPlan::Ptr observed_child()const{return e::CurrentAccess::get().local(observed_child_);}
    mutable int calls=0,failures=0;
    mutable int64_t last_execution_id = -1;
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);v->Trace(observed_child_);}
private:
    mutable c::PlanningFields<cppgc::Member<const e::CollectedPlanResult>,std::vector<cppgc::Member<const c::Attribute>>> fields_;
    mutable cppgc::Member<const e::SparkPlan> observed_child_;
};
class Run final:public cmd::LeafRunnableCommand {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;cppgc::Member<const State> state;};
    friend struct c::NodeFactory<Run>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Borrow<State> state){return {capture_origin(),prepare_children(access,{}),access.member(state)};}
public:
    Run(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafRunnableCommand(access,std::move(args.origin),std::move(args.children)),state_(args.state){}
    Borrow<State> state()const{return e::CurrentAccess::get().local(state_);}
    Attributes output()const override{return state()->output();}
    e::CollectedPlanResult::Ptr run(e::QueryExecutionSession::Ptr session)const override{return state()->run(session);}
    std::string node_name()const override{return "FixtureCommand";}
    std::string arg_string(int32_t)const override{return "fixture-args";}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *v)const override{LeafRunnableCommand::Trace(v);v->Trace(state_);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf command arity");return make<Run>(state());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"command has no expressions");return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return state()==static_cast<const Run&>(other).state();}
    size_t parameter_hash()const override{return std::hash<const void*>{}(&*state());}
private:cppgc::Member<const State> state_;
};

// QueryExecutionSuite SPARK-35378 / SPARK-44145. Analyzer/Optimizer above
// are lifecycle fixtures; BasicOperators and command/result execution are real.
void eager_command_integration() {
    auto runtime = lemo::NativePlanningRuntime::create_native_safe();
    auto connection = lemo::NativePlanningConnection::create(
        std::make_unique<duckdb::Connection>(runtime->database()));
    auto query_result = connection.get()->Query("SELECT i::INTEGER FROM range(3) t(i)");
    check(!query_result->HasError(), "DuckDB command fixture query succeeds");
    std::vector<duckdb::unique_ptr<duckdb::DataChunk>> owned;
    std::vector<std::reference_wrapper<duckdb::DataChunk>> chunks;
    while (auto chunk = query_result->Fetch()) owned.push_back(std::move(chunk));
    for (auto &chunk : owned) chunks.emplace_back(*chunk);
    auto data = std::make_shared<lemo::NativeLocalRelationData>(connection, query_result->GetTypes(), chunks);
    const auto rows = lemo::collected_native_plan_result(data);
    auto access = e::CurrentAccess::get();
    const auto session = make<Session>();
    const auto prior = make<Session>();
    const auto context = session->spark_context();
    context->set_local_property(e::SQLExecution::EXECUTION_ID_KEY, "777");
    const auto assert_restored = [&] {
        check(e::QueryExecutionSession::active_session() == prior,
            "nested query restores the enclosing actual Session");
        check(context->get_local_property(e::SQLExecution::EXECUTION_ID_KEY) == "777" &&
            !context->get_local_property(e::SQLExecution::EXECUTION_ROOT_ID_KEY),
            "eager command releases execution/root scopes");
        for (const auto &event : context->listener_bus()->queued_events().value()) {
            const auto start = std::dynamic_pointer_cast<const e::ui::SparkListenerSQLExecutionStart>(event);
            if (start) check(!e::SQLExecution::get_query_execution(start->execution_id),
                "every completed or failed eager query leaves the source registry");
        }
    };
    check(!e::QueryExecutionSession::active_session(), "integration starts outside a Session");
    {
        auto enclosing = prior->activate_query();
        const auto state = make<State>(rows);
        const auto command = make<Run>(state);
        const auto all = session->execute_plan(command, e::CommandExecutionMode::All);
        check(all->analyzed() == command && state->calls == 0,
            "ALL analysis alone does not execute command side effects");
        const auto result = access.cast<const c::CommandResult>(all->command_executed());
        check(bool(result), "ALL publishes a CommandResult");
        check(state->calls == 1, "ALL executes the command once");
        check(state->last_execution_id >= 0, "ALL runs the command under a registered SQL execution ID");
        check(result->output() == command->output(), "ALL preserves command output identities");
        check(result->command_logical_plan() == command, "ALL preserves command logical provenance");
        check(result->rows() == rows, "ALL preserves the completed command result identity");
        const auto native_rows = lemo::native_plan_result_data(*result->rows());
        check(native_rows && native_rows->shares_backing(*data) && native_rows->equals(*data),
            "ALL publishes the command's actual DuckDB rows");
        check(bool(access.cast<const cmd::ExecutedCommandExec>(result->command_physical_plan())),
            "BasicOperators planned the actual RunnableCommand");
        check(all->command_executed() == result && state->calls == 1,
            "commandExecuted LazyTry caches completed command result");
        const auto physical = access.cast<const e::CommandResultExec>(all->executed_plan());
        check(physical && physical->command_physical_plan() == result->command_physical_plan() &&
            physical->execute_collect() == rows && physical->execute_collect() == rows && state->calls == 1,
            "subsequent actual CommandResultExec collect preserves provenance without rerunning command");
        assert_restored();

        const auto nonroot_state = make<State>(rows);
        const auto nonroot_command = make<Run>(nonroot_state);
        const auto nonroot = session->execute_plan(nonroot_command, e::CommandExecutionMode::NonRoot);
        check(nonroot->command_executed() == nonroot_command && nonroot_state->calls == 0,
            "NON_ROOT preserves a root command for physical execution");
        const auto alias = make<c::SubqueryAlias>(std::string("nested"), nonroot_command);
        const auto nested = session->execute_plan(alias, e::CommandExecutionMode::NonRoot);
        const auto transformed = nested->command_executed();
        check(transformed->children().size() == 1 &&
            bool(access.cast<const c::CommandResult>(transformed->children()[0])) && nonroot_state->calls == 1,
            "NON_ROOT eagerly replaces an actual nested command beneath its original logical parent");
        assert_restored();

        const auto skip_state = make<State>(rows);
        const auto skip_command = make<Run>(skip_state);
        const auto skip = session->execute_plan(skip_command, e::CommandExecutionMode::Skip);
        check(skip->command_executed() == skip_command && skip_state->calls == 0,
            "SKIP leaves commandExecuted side effect free");
        const auto skip_physical = skip->executed_plan();
        check(bool(access.cast<const cmd::ExecutedCommandExec>(skip_physical)) && skip_state->calls == 0,
            "SKIP prepares real BasicOperators command without executing it");
        check(skip_physical->execute_collect() == rows && skip_state->calls == 1,
            "SKIP performs side effects when its actual physical command is collected");
        assert_restored();

        const auto failed_state = make<State>(rows);
        failed_state->failures = 1;
        const auto failed = session->execute_plan(make<Run>(failed_state), e::CommandExecutionMode::All);
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool original_error = false;
            try { (void)failed->command_executed(); }
            catch (const std::runtime_error &error) {
                original_error = std::string(error.what()) == "actual command run failure";
            }
            check(original_error && failed_state->calls == 1 && failed_state->last_execution_id >= 0,
                "QueryExecution LazyTry caches original command failure without another side effect");
            assert_restored();
        }

        // A real Union requires the source distributed collect/runJob bridge.
        // Preserve its explicit missing capability rather than a fixture collect override.
        const auto union_query = session->execute_plan(make<c::Union>(
            c::LogicalPlan::Children{make<Run>(make<State>(rows)), make<Run>(make<State>(rows))}),
            e::CommandExecutionMode::All);
        bool union_rejected = false;
        try { (void)union_query->command_executed(); }
        catch (const e::UnsupportedQueryExecutionPath &) { union_rejected = true; }
        catch (const std::logic_error &) { union_rejected = true; }
        check(union_rejected, "all-command Union reports missing real distributed collection");
        assert_restored();
    }
    check(!e::QueryExecutionSession::active_session(), "default Session scope restores absence after nested command lifecycle");
}
class Executor final : public e::SQLExecutionExecutor {
public:
    void execute(std::function<void()> action) override { thread = std::thread(std::move(action)); }
    ~Executor() override { if (thread.joinable()) thread.join(); }
    std::thread thread;
};
void captured_thread_scope() {
    e::PlanningHeapHost host;
    Executor executor;
    std::optional<std::future<int>> future;
    std::shared_ptr<lemo::SparkContext> context;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root(); lemo::test::initialize_planner_conf();
        auto session = make<Session>(); context = session->spark_context();
        context->set_local_property("capture", "original");
        future.emplace(e::SQLExecution::with_thread_local_captured(session, executor, [context] {
            check(context->get_local_property("capture") == "original", "captured props isolated from later caller mutation");
            check(bool(e::QueryExecutionSession::active_session()), "captured executor installs actual Session");
            context->set_local_property("capture", "child-only");
            return 73;
        }));
        context->set_local_property("capture", "later");
    });
    check(future->get() == 73, "captured executor returns actual native value");
    executor.thread.join();
    const auto original_error = std::make_exception_ptr(std::runtime_error("captured-action-error"));
    std::optional<std::future<void>> failed;
    std::shared_ptr<lemo::LocalProperties> owner_properties;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root(); lemo::test::initialize_planner_conf();
        auto session = make<Session>(); context = session->spark_context();
        context->set_local_property("capture", "before-failure");
        owner_properties = context->get_local_properties();
        failed.emplace(e::SQLExecution::with_thread_local_captured(session, executor, [context, original_error] {
            check(bool(e::QueryExecutionSession::active_session()), "failing captured action installs Session");
            check(context->get_local_property("capture") == "before-failure", "failing action sees captured snapshot");
            context->set_local_property("capture", "failed-child-only");
            std::rethrow_exception(original_error);
        }));
        context->set_local_property("capture", "owner-after-submit");
    });
    std::exception_ptr observed;
    try { failed->get(); } catch (...) { observed = std::current_exception(); }
    executor.thread.join();
    check(observed == original_error, "captured future preserves exact action failure identity");
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root(); lemo::test::initialize_planner_conf();
        check(!e::QueryExecutionSession::active_session(), "captured Session restored after executor completion");
        check(owner_properties->get_property("capture") == "owner-after-submit" &&
            !context->get_local_property("capture"),
            "failing captured action leaves caller properties intact and does not leak into a fresh request scope");
    });
    host.collect(); host.close();
}
}

TEST(SparkSqlExecution, ScopesAndEvents) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        scopes_and_events();
    });
    host.collect();
    host.close();
}

TEST(SparkSqlExecution, FinallyFailurePrecedence) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        finally_failure_precedence();
    });
    host.collect();
    host.close();
}

TEST(SparkSqlExecution, EagerCommandIntegration) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        eager_command_integration();
    });
    host.collect();
    host.close();
}

TEST(SparkSqlExecution, CapturedThreadScope) {
    captured_thread_scope();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
