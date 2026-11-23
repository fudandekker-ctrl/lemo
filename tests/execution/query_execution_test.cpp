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
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/lazy_expression.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/plans/logical/return_answer.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
using LP = c::LogicalPlan::Ptr;
using PP = e::SparkPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    bool rejected = false; try { action(); } catch (const Error &) { rejected = true; }
    check(rejected, "required exception was not preserved");
}
const c::TreeNodeTag<std::string> stage_tag{"phase_probe"};
struct ExecutionState {
    e::SparkPlan::BatchRDDPtr parent;
    std::function<void()> before_return;
    std::exception_ptr failure;
    int calls = 0;
};
class Physical final : public e::LeafExecNode {
public:
    explicit Physical(std::string name, Attributes output = {}, std::shared_ptr<ExecutionState> state = {})
        : name_(std::move(name)), output_(std::move(output)), execution_(std::move(state)) {}
    const std::shared_ptr<ExecutionState> &execution_state() const { return execution_; }
    Attributes output() const override { return output_; }
    std::string node_name() const override { return name_; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "fixture is leaf"); return std::make_shared<Physical>(name_, output_, execution_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "fixture has no expressions"); return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        return name_ == static_cast<const Physical &>(other).name_;
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(name_); }
    BatchRDDPtr do_execute() const override {
        if (execution_) {
            ++execution_->calls;
            if (execution_->before_return) execution_->before_return();
            if (execution_->failure) std::rethrow_exception(execution_->failure);
            if (execution_->parent) return execution_->parent;
        }
        throw std::logic_error("phase fixture cannot compute");
    }
private:
    const std::string name_;
    const Attributes output_;
    const std::shared_ptr<ExecutionState> execution_;
};
class Analyzer final : public c::Analyzer {
public:
    Analyzer() : c::Analyzer(nullptr) {}
    mutable int calls = 0;
    bool fail = false;
    Ptr execute_and_check(const Ptr &plan, c::QueryPlanningTracker &) const override {
        ++calls;
        if (fail) throw c::AnalysisException("PHASE_TEST", "42000", {}, {}, "analysis fixture failed");
        plan->set_analyzed(); return plan;
    }
    bool is_view(const std::vector<std::string> &) const override { return false; }
};
class Optimizer final : public c::Optimizer {
public:
    Optimizer() : c::Optimizer(nullptr) {}
    std::vector<Batch> default_batches() const override {
        return {{"fixture BooleanSimplification", fixed_point(10), {std::make_shared<c::BooleanSimplification>()}}};
    }
};
class Strategy final : public e::SparkStrategy {
public:
    std::shared_ptr<ExecutionState> execution = std::make_shared<ExecutionState>();
    mutable int calls = 0;
    bool fail = false;
    Candidates apply(const LP &plan) const override {
        ++calls;
        const auto answer = std::dynamic_pointer_cast<const c::ReturnAnswer>(plan);
        check(bool(answer), "QueryExecution must wrap ReturnAnswer before SparkPlanner");
        check(answer->child()->analyzed(), "planning clone retains analyzed marker");
        answer->child()->set_tag_value(stage_tag, std::string("planner"));
        if (fail) throw std::runtime_error("planning fixture failed");
        return {std::make_shared<Physical>("first", plan->output(), execution), std::make_shared<Physical>("second", plan->output(), execution)};
    }
};
class Planner final : public e::SparkPlanner {
public:
    std::shared_ptr<Strategy> strategy = std::make_shared<Strategy>();
    std::vector<StrategyPtr> strategies() const override { return {strategy}; }
};
class NormalizeRule final : public c::Rule<c::LogicalPlan> {
public:
    NormalizeRule(int &calls, const bool &fail) : Rule("test.QueryExecutionNormalization", true), calls_(calls), fail_(fail) {}
    Ptr apply(const Ptr &plan) const override {
        ++calls_; if (fail_) throw std::runtime_error("normalization fixture failed"); return plan;
    }
private:
    int &calls_; const bool &fail_;
};
class Session final : public e::QueryExecutionSession {
public:
    std::shared_ptr<cspark::sql::internal::SQLConf> configuration = std::make_shared<cspark::sql::internal::SQLConf>();
    mutable int conf_calls = 0;
    std::exception_ptr conf_failure;
    std::shared_ptr<const cspark::sql::internal::SQLConf> sql_conf() const override {
        ++conf_calls;
        if (conf_failure) std::rethrow_exception(conf_failure);
        return configuration;
    }
    std::shared_ptr<Analyzer> analysis = std::make_shared<Analyzer>();
    std::shared_ptr<Optimizer> optimization = std::make_shared<Optimizer>();
    std::shared_ptr<Planner> planning = std::make_shared<Planner>();
    mutable int active = 0, cache_calls = 0, check_calls = 0, analysis_errors = 0, normalize_calls = 0;
    bool fail_normalization = false, enable_check = true;
    mutable LP cache_input;
    struct Scope final : ActiveScope {
        explicit Scope(int &depth) : depth_(depth) { ++depth_; }
        ~Scope() override { --depth_; }
        int &depth_;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(active); }
    std::shared_ptr<const c::Analyzer> analyzer() const override { check(active > 0, "analysis requires active session"); return analysis; }
    std::shared_ptr<const c::Optimizer> optimizer() const override { check(active > 0, "optimization requires active session"); return optimization; }
    std::shared_ptr<const e::SparkPlanner> planner() const override { check(active > 0, "planning requires active session"); return planning; }
    LogicalRules plan_normalization_rules() const override {
        return {std::make_shared<NormalizeRule>(normalize_calls, fail_normalization)};
    }
    LP use_cached_data(const LP &plan) const override {
        check(active > 0, "cache substitution requires active session"); ++cache_calls; cache_input = plan; return plan;
    }
    bool unsupported_operation_check_enabled() const override { return enable_check; }
    void check_for_batch(const LP &) const override { ++check_calls; }
    void analysis_error(const e::QueryExecution &query, std::exception_ptr error) const override {
        check(bool(query.logical()), "analysis error event identifies its QueryExecution");
        check(bool(error), "analysis error event retains exception"); ++analysis_errors;
    }
};
class Events final : public c::QueryPlanningTrackerCallback {
public:
    int successes = 0, failures = 0, ready = 0;
    LP last_analyzed, last_failed;
    void analyzed(c::QueryPlanningTracker &tracker, const LP &plan) override {
        last_analyzed = plan;
        ++successes; check(tracker.phases().count(c::QueryPlanningTracker::analysis), "analysis callback follows successful phase");
    }
    void analysis_failed(c::QueryPlanningTracker &, const LP &plan) override { last_failed = plan; ++failures; }
    void ready_for_execution(c::QueryPlanningTracker &tracker) override {
        ++ready; check(tracker.phases().size() == 3, "ordinary ready follows analysis optimization and planning");
    }
};
class PrepareRule final : public c::Rule<e::SparkPlan> {
public:
    PrepareRule(int &calls, bool &fail) : Rule("test.QueryExecutionPreparation", true), calls_(calls), fail_(fail) {}
    Ptr apply(const Ptr &plan) const override {
        ++calls_; plan->set_tag_value(stage_tag, std::string("prepared"));
        if (fail_) throw std::runtime_error("preparation fixture failed");
        auto physical = std::dynamic_pointer_cast<const Physical>(plan);
        check(bool(physical), "preparation fixture requires its metadata physical leaf");
        return std::make_shared<Physical>("prepared", plan->output(), physical->execution_state());
    }
private:
    int &calls_; bool &fail_;
};
class Query final : public e::QueryExecution {
public:
    using QueryExecution::QueryExecution;
    mutable int prepare_calls = 0, planner_calls = 0;
    mutable bool fail_prepare = false;
protected:
    std::shared_ptr<const e::SparkPlanner> planner() const override {
        ++planner_calls; return QueryExecution::planner();
    }
    PhysicalRules preparations() const override {
        return {std::make_shared<e::exchange::EnsureRequirements>(), std::make_shared<PrepareRule>(prepare_calls, fail_prepare)};
    }
};
LP logical() {
    auto expression = std::make_shared<c::Or>(std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(false)),
        std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(true)));
    return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(expression, "value")},
        std::make_shared<c::OneRowRelation>());
}
void phases_and_clones() {
    auto session = std::make_shared<Session>(); auto events = std::make_shared<Events>();
    auto tracker = std::make_shared<c::QueryPlanningTracker>(events);
    std::vector<std::string> logs; c::PlanChangeLogSettings settings;
    settings.sink = [&](auto, const auto &text) { logs.push_back(text); };
    Query query(session, logical(), tracker, e::CommandExecutionMode::All, e::ShuffleCleanupMode::DoNotCleanup, settings);
    check(session->analysis->calls == 0 && tracker->phases().empty(), "construction does not evaluate phases");
    auto analyzed = query.analyzed(); check(analyzed == query.logical(), "analysis receives original plan identity");
    check(events->last_analyzed == analyzed && events->successes == 1 && !events->last_failed, "tracker callback receives actual analyzed LP identity after successful phase");
    auto cached = query.with_cached_data(); auto optimized = query.optimized_plan();
    check(analyzed != cached && cached != optimized && optimized->analyzed(), "each logical stage clones and retains analysis state");
    analyzed->set_tag_value(stage_tag, std::string("analyzed"));
    check(!cached->get_tag_value(stage_tag) && !optimized->get_tag_value(stage_tag), "analysis tag does not contaminate later stages");
    cached->set_tag_value(stage_tag, std::string("cached"));
    check(*analyzed->get_tag_value(stage_tag) == "analyzed" && !optimized->get_tag_value(stage_tag), "cache tag isolation");
    const auto project = std::dynamic_pointer_cast<const c::Project>(optimized);
    const auto value = std::dynamic_pointer_cast<const c::Literal>(std::dynamic_pointer_cast<const c::Alias>(project->project_list()[0])->child());
    check(value && value->value().GetValue<bool>(), "phase composition runs actual BooleanSimplification");
    query.assert_spark_plan_prepared(); auto candidate = query.spark_plan();
    check(candidate->node_name() == "first" && !optimized->get_tag_value(stage_tag), "first physical candidate selected from cloned LP");
    check(events->ready == 0, "candidate planning alone is not ready for execution");
    auto prepared = query.executed_plan();
    check(prepared->node_name() == "prepared" && !candidate->get_tag_value(stage_tag), "preparation receives cloned physical plan");
    check(query.executed_plan() == prepared && query.spark_plan() == candidate && events->ready == 1 &&
        query.prepare_calls == 1 && query.planner_calls == 1 && session->analysis->calls == 1 && session->planning->strategy->calls == 1,
        "each stage and readiness initialized only once");
    check(session->normalize_calls == 1 && session->cache_calls == 1 && session->check_calls == 1 && session->active == 0,
        "normalization cache support check and active scopes preserve lifecycle");
    check(tracker->rules().count("test.QueryExecutionNormalization") && logs.size() >= 2, "normalization metering and preparation logs");
    rejects<std::logic_error>([&] { query.to_rdd(); });
    check(session->conf_calls == 0 && session->planning->strategy->execution->calls == 1, "execute failure precedes config getter");
    rejects<std::logic_error>([&] { query.to_rdd(); });
    check(session->planning->strategy->execution->calls == 1, "toRdd application failure is cached");
}
class RDDContext final : public cspark::SparkContext {
public:
    int32_t next = 0;
    std::shared_ptr<LocalProperties> properties = std::make_shared<LocalProperties>();
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties; }
protected:
    cspark::util::CallSite capture_call_site() const override { return {"QE metadata fixture", "QE metadata fixture"}; }
};
class GraphParent final : public e::SparkPlan::BatchRDD {
public:
    using BatchRDD = e::SparkPlan::BatchRDD;
    explicit GraphParent(std::shared_ptr<RDDContext> context) : BatchRDD(std::move(context), {}) {}
    mutable std::string observed;
    IteratorPtr compute(const cspark::rdd::Partition &, cspark::TaskContext &) const override {
        observed = cspark::sql::internal::SQLConf::get()->get_conf_string("query.capture").value();
        throw std::runtime_error("metadata graph reached");
    }
protected:
    Partitions get_partitions() const override { return {std::make_shared<cspark::rdd::CheckpointRDDPartition>(0)}; }
};
void rdd_handoff() {
    auto session = std::make_shared<Session>();
    auto parent = std::make_shared<GraphParent>(std::make_shared<RDDContext>());
    auto execution = session->planning->strategy->execution;
    execution->parent = parent;
    session->configuration->set_conf_string("query.capture", "before-execute");
    execution->before_return = [conf = session->configuration] { conf->set_conf_string("query.capture", "during-execute"); };
    Query query(session, logical());
    auto result = query.to_rdd();
    auto wrapper = std::dynamic_pointer_cast<e::SQLExecutionRDD>(result);
    check(wrapper && wrapper->sql_rdd == parent && wrapper->first_parent<duckdb::DataChunk>() == parent,
        "QueryExecution returns the permanent SQLExecutionRDD around its prepared plan RDD");
    check(query.to_rdd() == result && execution->calls == 1 && session->conf_calls == 1,
        "toRdd LazyTry caches graph, physical execute and config access");
    session->configuration->set_conf_string("query.capture", "after-wrapper");
    auto context = std::make_shared<cspark::TaskContextImpl>(1, 0, 0, 0, 0, 1, nullptr,
        std::make_shared<cspark::LocalProperties>(), nullptr, nullptr, 1);
    cspark::TaskContext::set_task_context(context.get());
    auto split = wrapper->partitions()->at(0);
    rejects<std::runtime_error>([&] { wrapper->compute(*split, *context); });
    check(parent->observed == "during-execute", "source execute-before-conf order and wrapper creation-time capture");
    cspark::TaskContext::unset();
    auto failed = std::make_shared<Session>();
    failed->planning->strategy->execution->parent = parent;
    failed->conf_failure = std::make_exception_ptr(std::runtime_error("config acquisition failed"));
    Query bad(failed, logical());
    for (int i = 0; i < 2; ++i) {
        std::exception_ptr error; try { bad.to_rdd(); } catch (...) { error = std::current_exception(); }
        check(error == failed->conf_failure, "toRdd preserves config failure identity");
    }
    check(failed->conf_calls == 1 && failed->planning->strategy->execution->calls == 1,
        "toRdd config failure is cached after successful physical execute");
}
void cached_failures() {
    auto session = std::make_shared<Session>(); auto events = std::make_shared<Events>();
    auto tracker = std::make_shared<c::QueryPlanningTracker>(events);
    session->analysis->fail = true; Query query(session, logical(), tracker);
    rejects<c::AnalysisException>([&] { query.assert_analyzed(); });
    session->analysis->fail = false;
    rejects<c::AnalysisException>([&] { query.assert_analyzed(); });
    check(session->analysis->calls == 1 && events->failures == 1 && events->successes == 0 &&
        events->last_failed == query.logical() && !events->last_analyzed &&
        session->analysis_errors == 2 && tracker->phases().empty() && session->active == 0,
        "analysis failure cached, event per assert, no phase success or leaked active scope");
    auto normalize_session = std::make_shared<Session>(); normalize_session->fail_normalization = true;
    Query normalization(normalize_session, logical());
    rejects<std::runtime_error>([&] { normalization.optimized_plan(); });
    normalize_session->fail_normalization = false;
    rejects<std::runtime_error>([&] { normalization.optimized_plan(); });
    check(normalize_session->normalize_calls == 1 && normalize_session->cache_calls == 0 &&
        !normalization.tracker().phases().count(c::QueryPlanningTracker::optimization), "failed normalization never publishes optimization success");
    auto plan_session = std::make_shared<Session>(); plan_session->planning->strategy->fail = true;
    Query planning(plan_session, logical());
    rejects<std::runtime_error>([&] { planning.spark_plan(); });
    plan_session->planning->strategy->fail = false;
    rejects<std::runtime_error>([&] { planning.spark_plan(); });
    check(plan_session->planning->strategy->calls == 1 &&
        !planning.tracker().phases().count(c::QueryPlanningTracker::planning) && plan_session->active == 0,
        "failed candidate planning is cached without phase success");
    auto prepare_session = std::make_shared<Session>(); auto prepare_events = std::make_shared<Events>();
    Query preparation(prepare_session, logical(), std::make_shared<c::QueryPlanningTracker>(prepare_events));
    preparation.fail_prepare = true;
    rejects<std::runtime_error>([&] { preparation.executed_plan(); });
    preparation.fail_prepare = false;
    rejects<std::runtime_error>([&] { preparation.executed_plan(); });
    check(preparation.prepare_calls == 1 && prepare_events->ready == 0 && prepare_session->active == 0,
        "failed preparation cached and never notifies ready");
    e::QueryExecution defaults(std::make_shared<Session>(), logical());
    rejects<e::UnsupportedQueryExecutionPath>([&] { defaults.executed_plan(); });
}
class Command final : public c::LeafCommand {
public:
    std::string node_name() const override { return "PhaseCommand"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "command fixture is leaf"); return std::make_shared<Command>();
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "command fixture has no expressions"); return copy_with_children({});
    }
    bool same_parameters(const c::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
void command_modes() {
    auto session = std::make_shared<Session>(); auto command = std::make_shared<Command>();
    Query all(session, command);
    rejects<e::UnsupportedQueryExecutionPath>([&] { all.command_executed(); });
    Query non_root(session, command, nullptr, e::CommandExecutionMode::NonRoot);
    check(non_root.command_executed() == command, "NON_ROOT leaves root command for physical execution");
    Query skip(session, command, nullptr, e::CommandExecutionMode::Skip);
    check(skip.command_executed() == command, "SKIP preserves analyzed command");
    auto nested = std::make_shared<c::Project>(c::Project::ProjectList{}, command);
    Query non_root_nested(session, nested, nullptr, e::CommandExecutionMode::NonRoot);
    rejects<e::UnsupportedQueryExecutionPath>([&] { non_root_nested.command_executed(); });
}
void normalization_and_lazy_detection() {
    auto session = std::make_shared<Session>(); Query first(session, logical()), second(session, logical());
    check(first.id() != second.id(), "query identities unique");
    check(!first.is_lazy_analysis(), "ordinary expression is not LazyExpression");
    auto lazy = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(std::make_shared<c::LazyExpression>(std::make_shared<c::Literal>(duckdb::Value::INTEGER(1))), "lazy")},
        std::make_shared<c::OneRowRelation>());
    Query query(session, lazy); check(query.is_lazy_analysis() && session->analysis->calls == 0, "lazy detection does not trigger analysis");
    session->enable_check = false; first.with_cached_data(); check(session->check_calls == 0, "source support check flag respected");
    rejects<std::invalid_argument>([&] { e::QueryExecution::prepare_for_execution({nullptr}, std::make_shared<Physical>("x")); });
}
}
int main() { cspark::test::initialize_planner_conf();
    try { phases_and_clones(); rdd_handoff(); cached_failures(); command_modes(); normalization_and_lazy_detection(); }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
