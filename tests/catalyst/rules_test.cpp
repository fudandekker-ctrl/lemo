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
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/rules/rule_id_error.hpp"
#include <iostream>
#include <thread>

namespace {
using namespace cspark::catalyst;
class Node : public TreeNode<Node> {};
using Ptr = Node::Ptr;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
// Test metadata only; no SQL expression evaluation in the planning framework.
class Number final : public LeafLike<Node> {
public:
    explicit Number(int value) : LeafLike(Children{}), value(value) {}
    const int value;
    std::string node_name() const override { return "Number"; }
    std::string arg_string(size_t) const override { return std::to_string(value); }
    std::string code_arguments() const override { return std::to_string(value); }
    JsonFields json_fields() const override { return {{"value", std::to_string(value)}}; }
protected:
    bool same_parameters(const Node &other) const override { return value == dynamic_cast<const Number &>(other).value; }
    size_t parameter_hash() const override { return std::hash<int>{}(value); }
    Ptr copy_with_children(Children) const override { return std::make_shared<Number>(value); }
};
Ptr number(int value) { return std::make_shared<Number>(value); }
int value(const Ptr &node) { return dynamic_cast<const Number &>(*node).value; }
class Change final : public Rule<Node> {
public:
    Change(std::string name, std::function<Ptr(const Ptr &)> action) : Rule(std::move(name)), action_(std::move(action)) {}
    Ptr apply(const Ptr &node) const override { return action_(node); }
private:
    std::function<Ptr(const Ptr &)> action_;
};
using Executor = RuleExecutor<Node>;
auto decrement() { return std::make_shared<Change>("Decrement", [](const Ptr &node) { return number(std::max(0, value(node) - 1)); }); }
auto zero() { return std::make_shared<Change>("SetToZero", [](const Ptr &) { return number(0); }); }
class TestExecutor final : public Executor {
public:
    std::vector<Batch> sequence;
    RuleExecutorSettings configuration;
    std::set<std::string> exclusions;
    std::function<std::optional<std::string>(const Ptr &, const Ptr &)> full, light;
protected:
    std::string name() const override { return "TestExecutor"; }
    std::vector<Batch> batches() const override { return sequence; }
    RuleExecutorSettings settings() const override { return configuration; }
    std::set<std::string> excluded_once_batches() const override { return exclusions; }
    std::optional<std::string> validate_plan_changes(const Ptr &a, const Ptr &b) const override { return full ? full(a, b) : std::nullopt; }
    std::optional<std::string> validate_plan_changes_lightweight(const Ptr &a, const Ptr &b) const override { return light ? light(a, b) : std::nullopt; }
};
void strategy_contracts() {
    TestExecutor executor;
    executor.configuration.testing = true;
    executor.sequence = {{"idempotent", Executor::once, {zero()}}};
    check(value(executor.execute(number(10))) == 0 && value(executor.execute(number(0))) == 0, "Once idempotent result");
    executor.sequence = {{"single", Executor::fixed_point(1), {decrement()}}};
    check(value(executor.execute(number(10))) == 9, "FixedPoint(1) must not check idempotence");
    executor.sequence = {{"fixed", Executor::fixed_point(100), {decrement()}}};
    Executor::reset_metrics();
    check(value(executor.execute(number(10))) == 0, "fixed point result");
    auto metrics = Executor::get_current_metrics();
    check(metrics.num_runs == 11 && metrics.num_effective_runs == 10 && metrics.time >= metrics.time_effective, "fixed point metering");
    executor.sequence = {{"limit", Executor::fixed_point(10), {decrement()}}};
    rejects([&] { executor.execute(number(100)); }, "Max iterations (10) reached for batch limit");
    executor.sequence = {{"limit", Executor::fixed_point(2), {decrement()}}};
    // Second pass is unchanged, but the upstream limit check comes first.
    rejects([&] { executor.execute(number(1)); }, "Max iterations (2)");
    executor.sequence = {{"non-idempotent", Executor::once, {decrement()}}};
    rejects([&] { executor.execute(number(10)); }, "idempotence is broken");
    executor.exclusions = {"non-idempotent"};
    check(value(executor.execute(number(10))) == 9, "excluded Once batch");
    executor.configuration.testing = false;
    executor.sequence = {{"limit", Executor::fixed_point(2, true, "optimizer.maxIterations"), {decrement()}}};
    rejects([&] { executor.execute(number(100)); }, "optimizer.maxIterations");
    std::vector<std::pair<PlanChangeLogLevel, std::string>> logs;
    executor.configuration.plan_change_log.sink = [&](auto level, const auto &message) { logs.emplace_back(level, message); };
    executor.sequence = {{"limit", Executor::fixed_point(2), {decrement()}}};
    check(value(executor.execute(number(100))) == 98, "production max iteration returns last result");
    check(std::any_of(logs.begin(), logs.end(), [](const auto &entry) { return entry.first == PlanChangeLogLevel::Warn; }), "iteration warning missing");
    std::vector<std::string> order;
    auto record = [&](std::string name) {
        return std::make_shared<Change>(name, [&, name](const Ptr &node) { order.push_back(name); return node; });
    };
    executor.sequence = {{"a", Executor::once, {record("r1"), record("r2")}}, {"b", Executor::once, {record("r3")}}};
    executor.execute(number(1));
    check(order == std::vector<std::string>{"r1", "r2", "r3"}, "serial batch/rule order");
    Executor::reset_metrics();
    check(!Executor::dump_time_spent().empty() && Executor::get_current_metrics().num_runs == 0, "empty dump/reset");
}
void validation_contracts() {
    TestExecutor executor;
    executor.configuration.testing = true;
    executor.sequence = {{"once", Executor::fixed_point(1), {decrement()}}};
    int initial = 0, changed = 0;
    executor.full = [&](const Ptr &a, const Ptr &b) -> std::optional<std::string> {
        if (a == b) ++initial; else ++changed;
        return value(b) > 0 ? std::nullopt : std::optional<std::string>("not positive");
    };
    rejects([&] { executor.execute(number(0)); }, "input plan");
    check(initial == 1 && changed == 0, "initial full validation missing");
    try { executor.execute(number(1)); throw std::runtime_error("validation did not fail"); }
    catch (const PlanValidationError &error) {
        check(error.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && error.parameters().at("batch") == "once" &&
            error.parameters().at("rule") == "Decrement", "structured rule validation error");
    }
    executor.full = [](const Ptr &a, const Ptr &b) -> std::optional<std::string> {
        return a->fast_equals(*b) ? std::nullopt : std::optional<std::string>("value changed");
    };
    executor.light = [](const Ptr &, const Ptr &) -> std::optional<std::string> { return "lightweight failure"; };
    for (bool full : {false, true}) for (bool light : {false, true}) {
        executor.configuration.full_validation = full;
        executor.configuration.lightweight_validation = light;
        // Structural equality, even a fresh object, skips per-rule validation.
        check(value(executor.execute(number(0))) == 0, "equal result validation");
        if (full || light) rejects([&] { executor.execute(number(1)); }, full ? "value changed" : "lightweight failure");
        else check(value(executor.execute(number(1))) == 0, "disabled checks");
    }
    executor.configuration.full_validation = false;
    executor.configuration.lightweight_validation = false;
    executor.sequence = {{"null", Executor::once, {std::make_shared<Change>("Null", [](const Ptr &) -> Ptr { return {}; })}}};
    rejects([&] { executor.execute(number(1)); }, "null Catalyst rule plan");
    executor.sequence = {{"failure", Executor::once, {std::make_shared<Change>("Fail", [](const Ptr &) -> Ptr { throw std::runtime_error("rule failed"); })}}};
    Executor::reset_metrics();
    QueryPlanningTracker tracker;
    rejects([&] { executor.execute_and_track(number(1), tracker); }, "rule failed");
    check(!QueryPlanningTracker::get() && tracker.rules().empty() && Executor::get_current_metrics().num_runs == 0,
        "rule exception must propagate/restore tracker without counting success");
}
void ordered_failure_and_success_contracts() {
    auto &meter = QueryExecutionMetering::global();
    TestExecutor executor;
    executor.configuration.full_validation = true;
    QueryPlanningTracker tracker, outer;
    std::vector<std::string> events;
    bool ran_later = false;
    executor.configuration.plan_change_log.sink = [&](auto, const std::string &message) {
        if (message.find("Applying Rule") == std::string::npos) return;
        events.push_back("log");
        check(meter.get_metrics().num_effective_runs == 1 && meter.get_metrics().num_runs == 0 && tracker.rules().empty(),
            "effective meter precedes logging, successful invocation and tracker follow validation");
    };
    executor.full = [&](const Ptr &before, const Ptr &after) -> std::optional<std::string> {
        if (before == after) { events.push_back("initial"); return {}; }
        events.push_back("validate");
        check(meter.get_metrics().num_effective_runs == 1 && meter.get_metrics().num_runs == 0 && tracker.rules().empty(),
            "failed validation sees effective-only counters");
        return "invalid replacement";
    };
    auto change = std::make_shared<Change>("ordered", [&](const Ptr &) { events.push_back("apply"); return number(0); });
    auto later = std::make_shared<Change>("later", [&](const Ptr &node) { ran_later = true; return node; });
    executor.sequence = {{"validation-failure", Executor::fixed_point(1), {change, later}}};
    meter.reset_metrics();
    QueryPlanningTracker::with_tracker(outer, [&] {
        try { executor.execute_and_track(number(1), tracker); throw std::logic_error("missing validation failure"); }
        catch (const PlanValidationError &error) {
            check(error.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && error.parameters().at("rule") == "ordered" &&
                error.parameters().at("batch") == "validation-failure" && error.parameters().at("reason") == "invalid replacement", "validation error retains source fields");
        }
        check(QueryPlanningTracker::get() == &outer, "validation failure restores previous tracker");
    });
    check(events == std::vector<std::string>{"initial", "apply", "log", "validate"} && !ran_later &&
        meter.get_metrics().num_effective_runs == 1 && meter.get_metrics().num_runs == 0 && tracker.rules().empty() && outer.rules().empty(),
        "failed validation retains effective counters and aborts batch before success/next rule");
    meter.reset_metrics(); events.clear(); executor.configuration.full_validation = false;
    executor.light = [&](const Ptr &, const Ptr &) -> std::optional<std::string> { events.push_back("light"); return {}; };
    later = std::make_shared<Change>("later", [&](const Ptr &node) {
        events.push_back("later");
        check(meter.get_metrics().num_runs == 1 && tracker.rules().at("ordered").num_invocations == 1 &&
            tracker.rules().at("ordered").num_effective_invocations == 1, "successful meter and tracker publish before next rule");
        return node;
    });
    executor.sequence = {{"success", Executor::fixed_point(1), {change, later}}};
    check(value(executor.execute_and_track(number(1), tracker)) == 0 &&
        events == std::vector<std::string>{"apply", "log", "light", "later"} && meter.get_metrics().num_runs == 2, "success ordering and unchanged-result invocation");
}
void once_recheck_accounting() {
    TestExecutor executor; executor.configuration.testing = true;
    QueryPlanningTracker tracker;
    int calls = 0;
    auto rule = std::make_shared<Change>("once-accounting", [&](const Ptr &) {
        ++calls;
        check(Executor::get_current_metrics().num_runs == (calls == 1 ? 0 : 1), "idempotence probe does not enter successful counters");
        check((calls == 1 && tracker.rules().empty()) || (calls == 2 && tracker.rules().at("once-accounting").num_invocations == 1),
            "idempotence probe observes only first official tracker call");
        return number(0);
    });
    executor.sequence = {{"checked", Executor::once, {rule}}}; Executor::reset_metrics();
    check(value(executor.execute_and_track(number(1), tracker)) == 0 && calls == 2 &&
        Executor::get_current_metrics().num_runs == 1 && tracker.rules().at("once-accounting").num_invocations == 1, "successful Once replay is not an official invocation");
    int skipped = 0, checked = 0;
    auto excluded = std::make_shared<Change>("excluded", [&](const Ptr &node) { ++skipped; return node; });
    auto changing = std::make_shared<Change>("non-idempotent", [&](const Ptr &node) { ++checked; return number(value(node) - 1); });
    executor.exclusions = {"excluded"};
    executor.sequence = {{"excluded", Executor::once, {excluded}}, {"still-checked", Executor::once, {changing}}};
    Executor::reset_metrics(); QueryPlanningTracker failure_tracker;
    try { executor.execute_and_track(number(10), failure_tracker); throw std::logic_error("missing Once failure"); }
    catch (const PlanValidationError &error) {
        const auto &plan = error.parameters().at("plan");
        check(error.error_class() == "_LEGACY_ERROR_TEMP_2172" && error.parameters().at("batchName") == "still-checked" &&
            plan.find("Number 9") != std::string::npos && plan.find("Number 8") != std::string::npos && plan.front() == '!', "source Once error includes batch and side-by-side plans");
    }
    check(skipped == 1 && checked == 2 && Executor::get_current_metrics().num_runs == 2 &&
        failure_tracker.rules().at("non-idempotent").num_invocations == 1 && !QueryPlanningTracker::get(), "Once exclusion is local and failed probe restores scope without counting replay");
}
class RuleIdProbe final : public Rule<Node> {
public:
    explicit RuleIdProbe(std::string name, bool testing = false) : Rule(std::move(name), testing) {}
    Ptr apply(const Ptr &plan) const override { return plan; }
    RuleId id() const { return rule_id(); }
};
void rule_id_errors_and_laziness() {
    RuleIdProbe missing("unregistered-rule"); auto input = number(1);
    check(missing.apply(input) == input, "constructing and applying a rule need not read its ID");
    for (int attempt = 0; attempt < 2; ++attempt) {
        try { missing.id(); throw std::logic_error("missing RuleId error"); }
        catch (const RuleIdNotFoundError &error) {
            check(error.error_class() == "RULE_ID_NOT_FOUND" && error.parameters().at("ruleName") == "unregistered-rule" &&
                std::string(error.what()).find("RuleId not registered") != std::string::npos, "lazy missing rule identity and repeat failure");
        }
    }
    RuleIdProbe known("org.apache.spark.sql.catalyst.analysis.Analyzer$AddMetadataColumns");
    check(known.id().value() == 0 && known.id().value() == 0, "known rule uses stable pinned ID on repeat access");
    RuleIdProbe test_only("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StringLiteralCoercion");
    try { test_only.id(); throw std::logic_error("production accepted test-only ID"); }
    catch (const RuleIdNotFoundError &error) { check(error.parameters().at("ruleName") == test_only.rule_name(), "production registry retains test-only rejection"); }
    RuleIdProbe enabled(test_only.rule_name(), true);
    check(enabled.id().known(), "explicit source testing registry admits test-only rule");
}
class Callback final : public QueryPlanningTrackerCallback {
public:
    int failed = 0, analyzed_count = 0, ready = 0;
    void analysis_failed(QueryPlanningTracker &, const std::shared_ptr<const LogicalPlan> &) override { ++failed; }
    void analyzed(QueryPlanningTracker &, const std::shared_ptr<const LogicalPlan> &) override { ++analyzed_count; }
    void ready_for_execution(QueryPlanningTracker &) override { ++ready; }
};
void tracking_and_logging_contracts() {
    QueryPlanningTracker tracker, outer;
    TestExecutor executor;
    executor.sequence = {{"once", Executor::fixed_point(1), {decrement()}}};
    QueryPlanningTracker::with_tracker(outer, [&] {
        executor.execute_and_track(number(2), tracker);
        check(QueryPlanningTracker::get() == &outer, "nested tracker restoration");
    });
    check(!QueryPlanningTracker::get() && tracker.rules().at("Decrement").num_invocations == 1 &&
        tracker.rules().at("Decrement").num_effective_invocations == 1 && outer.rules().empty(), "executeAndTrack statistics");
    bool isolated = false;
    QueryPlanningTracker::with_tracker(outer, [&] { std::thread t([&] { isolated = !QueryPlanningTracker::get(); }); t.join(); });
    check(isolated, "tracker thread isolation");
    tracker.record_rule_invocation("r1", 1, false); tracker.record_rule_invocation("r2", 2, true);
    tracker.record_rule_invocation("r3", 1, false); tracker.record_rule_invocation("r3", 2, true);
    check(tracker.rules().at("r3").total_time_ns == 3 && tracker.rules().at("r3").num_invocations == 2 &&
        tracker.rules().at("r3").num_effective_invocations == 1, "rule summary accumulation");
    check(tracker.top_rules_by_time(0).empty() && tracker.top_rules_by_time(99).size() == 4, "top rules bounds");
    QueryPlanningTracker ranking;
    ranking.record_rule_invocation("r1", 1, false); ranking.record_rule_invocation("r4", 4, false);
    ranking.record_rule_invocation("r3", 3, false);
    check(ranking.top_rules_by_time(2)[0].first == "r4" && ranking.top_rules_by_time(2)[1].first == "r3", "top rules ordering");
    auto result = tracker.measure_phase("phase", [] { return 42; });
    auto first = tracker.phases().at("phase");
    tracker.measure_phase("phase", [] {});
    auto second = tracker.phases().at("phase");
    check(result == 42 && second.start_time_ms == first.start_time_ms && second.end_time_ms >= first.end_time_ms, "phase union interval");
    rejects([&] { tracker.measure_phase("failed", [] { throw std::runtime_error("phase failed"); }); }, "phase failed");
    check(!tracker.phases().count("failed"), "failed phase must not register completed interval");
    auto callback = std::make_shared<Callback>();
    QueryPlanningTracker notified(callback);
    notified.set_analysis_failed({}); notified.set_analysis_failed({});
    notified.set_analyzed({}); notified.set_analyzed({});
    notified.set_ready_for_execution(); notified.set_ready_for_execution();
    check(callback->failed == 2 && callback->analyzed_count == 2 && callback->ready == 1, "planning callback multiplicity");
    std::vector<std::string> messages;
    executor.configuration.plan_change_log.rules = std::set<std::string>{"other"};
    executor.configuration.plan_change_log.batches = std::set<std::string>{};
    executor.configuration.plan_change_log.sink = [&](auto, const auto &message) { messages.push_back(message); };
    executor.execute(number(10));
    check(messages.size() == 1 && messages[0].find("Metrics") != std::string::npos, "log rule/batch filters must not filter metrics");
    messages.clear();
    executor.configuration.plan_change_log.rules.reset(); executor.configuration.plan_change_log.batches.reset();
    executor.execute(number(10));
    check(messages.size() == 3 && messages[0].find("Applying Rule") != std::string::npos &&
        messages[1].find("Result of Batch") != std::string::npos, "plan change logging");
    auto &meter = QueryExecutionMetering::global();
    meter.reset_metrics();
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) threads.emplace_back([&] { for (int j = 0; j < 100; ++j) meter.inc_num_execution("parallel"); });
    for (auto &thread : threads) thread.join();
    check(meter.get_metrics().num_runs == 400, "global meter lost concurrent increments");
    auto before = meter.get_metrics(); meter.inc_execution_time_by("parallel", 5);
    check((meter.get_metrics() - before).time == 5, "metrics delta");
}
} // namespace
int main() {
    try { strategy_contracts(); validation_contracts(); ordered_failure_and_success_contracts(); once_recheck_accounting(); rule_id_errors_and_laziness(); tracking_and_logging_contracts(); std::cout << "Catalyst rules contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
