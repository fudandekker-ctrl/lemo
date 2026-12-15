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
#pragma once
#include <sstream>
#include "lemo/catalyst/rules/rule_executor_trace.hpp"
#include "lemo/common/compilation_diagnostic_scope.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/rules/query_execution_metering.hpp"
#include "lemo/catalyst/query_planning_tracker.hpp"
#include <chrono>
#include <set>

namespace lemo::sql::internal { class SQLConf; }
namespace lemo::catalyst {
enum class PlanChangeLogLevel { Trace, Debug, Info, Warn, Error };
struct PlanChangeLogSettings {
    PlanChangeLogLevel level = PlanChangeLogLevel::Trace;
    std::optional<std::set<std::string>> rules, batches;
    std::function<void(PlanChangeLogLevel, const std::string &)> sink;
};
// SQLConf-facing snapshot. The query configuration adapter supplies this at
// execute entry; no process-global SQLConf or backend engine dependency.
struct RuleExecutorSettings {
    bool testing = false;
    std::optional<bool> full_validation; // Defaults to testing, as in SQLConf.
    bool lightweight_validation = true;
    PlanChangeLogSettings plan_change_log;
    // Source lazy val: evaluated at most once per execute, only after an
    // effective change when full validation is disabled.
    std::function<bool()> lightweight_validation_provider;
};
RuleExecutorSettings rule_executor_settings_from_sql_conf(
    std::shared_ptr<lemo::sql::internal::SQLConf>,
    std::function<void(PlanChangeLogLevel, const std::string &)> sink = {});
class PlanValidationError : public std::runtime_error {
public:
    PlanValidationError(std::string error_class, std::map<std::string, std::string> parameters, std::string message)
        : std::runtime_error(std::move(message)), error_class_(std::move(error_class)), parameters_(std::move(parameters)) {}
    const auto &error_class() const { return error_class_; }
    const auto &parameters() const { return parameters_; }
private:
    const std::string error_class_;
    const std::map<std::string, std::string> parameters_;
};
template<class TreeType> class PlanChangeLogger {
public:
    using Ptr = typename TreeType::Ptr;
    explicit PlanChangeLogger(PlanChangeLogSettings settings) : settings_(std::move(settings)) {}
    void log_rule(const std::string &name, const Ptr &before, const Ptr &after) const {
        if (settings_.sink && !before->fast_equals(*after) && selected(settings_.rules, name))
            emit("=== Applying Rule " + name + " ===\n" + side_by_side(before, after));
    }
    void log_batch(const std::string &name, const Ptr &before, const Ptr &after) const {
        if (!settings_.sink || !selected(settings_.batches, name)) return;
        emit(before->fast_equals(*after) ? "Batch " + name + " has no effect." :
            "=== Result of Batch " + name + " ===\n" + side_by_side(before, after));
    }
    void log_warning(const std::string &message) const {
        if (settings_.sink) settings_.sink(PlanChangeLogLevel::Warn, message);
    }
    void log_metrics(const std::string &name, const QueryExecutionMetrics &metrics) const {
        if (!settings_.sink) return;
        std::ostringstream out;
        out << "=== Metrics of Executed Rules " << name << " ===\nTotal number of runs: " << metrics.num_runs
            << "\nTotal time: " << metrics.time / 1e6 << " ms\nTotal number of effective runs: " << metrics.num_effective_runs
            << "\nTotal time of effective runs: " << metrics.time_effective / 1e6 << " ms";
        emit(out.str());
    }
private:
    template<class> friend class RuleExecutor;
    static bool selected(const std::optional<std::set<std::string>> &filter, const std::string &name) {
        return !filter || filter->count(name);
    }
    static std::string side_by_side(const Ptr &before, const Ptr &after) {
        std::vector<std::string> left, right;
        const auto lines = [](const std::string &text, std::vector<std::string> &output) {
            std::istringstream input(text);
            std::string line;
            while (std::getline(input, line)) output.push_back(line);
        };
        lines(before->tree_string(), left); lines(after->tree_string(), right);
        size_t width = 0;
        for (const auto &line : left) width = std::max(width, line.size());
        std::string output;
        for (size_t index = 0; index < std::max(left.size(), right.size()); ++index) {
            const auto a = index < left.size() ? left[index] : std::string();
            const auto b = index < right.size() ? right[index] : std::string();
            output += (a == b ? " " : "!") + a + std::string(width - a.size() + 3, ' ') + b + '\n';
        }
        return output;
    }
    void emit(const std::string &message) const { settings_.sink(settings_.level, message); }
    const PlanChangeLogSettings settings_;
};
template<class TreeType> class RuleExecutor : public execution::PlanningHeapObject {
public:
    using Ptr = typename TreeType::Ptr;
    struct Strategy {
        enum class Kind { Once, FixedPoint };
        Kind kind;
        int max_iterations;
        bool error_on_exceed = false;
        std::optional<std::string> max_iterations_setting;
    };
    inline static const Strategy once{Strategy::Kind::Once, 1, false, {}};
    static Strategy fixed_point(int maximum, bool error = false, std::optional<std::string> setting = {}) {
        return {Strategy::Kind::FixedPoint, maximum, error, std::move(setting)};
    }
    struct Batch {
        std::string name;
        Strategy strategy;
        using RulePtr = PlanningBorrow<const Rule<TreeType>>;
        using StoredStrategy = std::tuple<typename Strategy::Kind, int, bool, std::optional<std::string>>;
        using Stored = std::tuple<std::string, StoredStrategy, std::vector<cppgc::Member<const Rule<TreeType>>>>;
        std::vector<RulePtr> rules;
        Stored store(PlanningOwnerAccess &access) const {
            std::vector<cppgc::Member<const Rule<TreeType>>> stored;
            stored.reserve(rules.size());
            for (const auto &rule : rules) stored.push_back(access.member(rule));
            return {name, {strategy.kind, strategy.max_iterations, strategy.error_on_exceed,
                strategy.max_iterations_setting}, std::move(stored)};
        }
        static Batch load(PlanningOwnerAccess &access, const Stored &stored) {
            const auto &strategy = std::get<1>(stored);
            Batch batch{std::get<0>(stored), {std::get<0>(strategy), std::get<1>(strategy),
                std::get<2>(strategy), std::get<3>(strategy)}, {}};
            for (const auto &rule : std::get<2>(stored)) batch.rules.push_back(access.local(rule));
            return batch;
        }
    };
    using StoredBatches = std::vector<typename Batch::Stored>;
    explicit RuleExecutor(PlanningOwnerAccess &access) noexcept : execution::PlanningHeapObject(access) {}
    virtual ~RuleExecutor() = default;
    static void reset_metrics() { QueryExecutionMetering::global().reset_metrics(); }
    static QueryExecutionMetrics get_current_metrics() { return QueryExecutionMetering::global().get_metrics(); }
    static std::string dump_time_spent() { return QueryExecutionMetering::global().dump_time_spent(); }
    virtual Ptr execute_and_track(const Ptr &plan, const QueryPlanningTracker &tracker) const {
        return QueryPlanningTracker::with_tracker(tracker, [&] { return execute(plan); });
    }
    virtual Ptr execute(const Ptr &plan) const {
        RuleExecutorTrace trace([&] { return name(); });
        using Phase = RuleExecutorTrace::Phase;
        require_plan(plan);
        auto current = plan;
        auto &meter = QueryExecutionMetering::global();
        auto configuration = settings();
        const PlanChangeLogger<TreeType> logger(std::move(configuration.plan_change_log));
        auto *tracker = QueryPlanningTracker::get();
        const auto before_metrics = get_current_metrics();
        const bool full = configuration.full_validation.value_or(configuration.testing);
        std::optional<bool> lightweight;
        const auto use_lightweight = [&] {
            if (!lightweight) lightweight = configuration.lightweight_validation_provider ?
                configuration.lightweight_validation_provider() : configuration.lightweight_validation;
            return *lightweight;
        };
        if (full) {
            if (auto reason = trace.measure(Phase::Validate, [&] { return validate_plan_changes(plan, plan); }))
                throw PlanValidationError("PLAN_VALIDATION_FAILED_RULE_EXECUTOR", {{"ruleExecutor", name()}, {"reason", *reason}},
                    "The input plan of " + name() + " is invalid: " + *reason);
        }
        for (const auto &batch : batches()) {
            const auto batch_start = current;
            auto last = current;
            int64_t iteration = 1;
            bool more = true;
            while (more) {
                for (const auto &rule : batch.rules) {
                    lemo::diagnose_compilation("rule.apply",__FILE__,__LINE__,
                        [&] { return "batch="+batch.name+" rule="+(rule?rule->rule_name():std::string("null"))+" iteration="+std::to_string(iteration); },[&] {
                    if (!rule) throw std::invalid_argument("null Catalyst rule");
                    const auto start = std::chrono::steady_clock::now();
                    auto result = trace.measure(Phase::Apply, [&] { return rule->apply(current); });
                    const auto time = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
                    require_plan(result);
                    const bool effective = trace.measure(Phase::Compare, [&] { return !result->fast_equals(*current); });
                    if (effective) {
                        meter.inc_num_effective_execution(rule->rule_name());
                        meter.inc_time_effective_execution_by(rule->rule_name(), time);
                        logger.log_rule(rule->rule_name(), current, result);
                        if (full || use_lightweight()) {
                            auto reason = trace.measure(Phase::Validate, [&] {
                                return full ? validate_plan_changes(current, result) : validate_plan_changes_lightweight(current, result);
                            });
                            if (reason) throw PlanValidationError("PLAN_VALIDATION_FAILED_RULE_IN_BATCH",
                                {{"rule", rule->rule_name()}, {"batch", batch.name}, {"reason", *reason}},
                                "Rule " + rule->rule_name() + " in batch " + batch.name + " generated an invalid plan: " + *reason);
                        }
                    }
                    meter.inc_execution_time_by(rule->rule_name(), time);
                    meter.inc_num_execution(rule->rule_name());
                    if (tracker) tracker->record_rule_invocation(rule->rule_name(), time, effective);
                    current = std::move(result);

                    });
                }
                ++iteration;
                // Preserve upstream ordering: exceeding the limit is considered
                // before the convergence check, even if this pass converged.
                if (iteration > batch.strategy.max_iterations) {
                    if (iteration != 2) {
                        auto message = "Max iterations (" + std::to_string(iteration - 1) + ") reached for batch " + batch.name;
                        message += batch.strategy.max_iterations_setting ?
                            ", please set '" + *batch.strategy.max_iterations_setting + "' to a larger value." : ".";
                        if (configuration.testing || batch.strategy.error_on_exceed) throw std::runtime_error(message);
                        logger.log_warning(message);
                    }
                    if (batch.strategy.kind == Strategy::Kind::Once && configuration.testing && !excluded_once_batches().count(batch.name))
                        check_batch_idempotence(batch, current, trace);
                    more = false;
                }
                if (trace.measure(Phase::Compare, [&] { return current->fast_equals(*last); })) more = false;
                last = current;
            }
            logger.log_batch(batch.name, batch_start, current);
        }
        logger.log_metrics(name(), get_current_metrics() - before_metrics);
        return current;
    }
protected:
    virtual std::string name() const = 0;
    virtual std::vector<Batch> batches() const = 0;
    virtual RuleExecutorSettings settings() const { return {}; }
    virtual std::set<std::string> excluded_once_batches() const { return {}; }
    virtual std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &) const { return {}; }
    virtual std::optional<std::string> validate_plan_changes_lightweight(const Ptr &, const Ptr &) const { return {}; }
private:
    static void require_plan(const Ptr &plan) { if (!plan) throw std::invalid_argument("null Catalyst rule plan"); }
    static void check_batch_idempotence(const Batch &batch, const Ptr &plan, RuleExecutorTrace &trace) {
        using Phase = RuleExecutorTrace::Phase;
        auto after = plan;
        for (const auto &rule : batch.rules) {
            after = trace.measure(Phase::Apply, [&] { return rule->apply(after); });
            require_plan(after);
        }
        if (trace.measure(Phase::Compare, [&] { return !plan->fast_equals(*after); })) {
            auto comparison = PlanChangeLogger<TreeType>::side_by_side(plan, after);
            if (!comparison.empty() && comparison.back() == '\n') comparison.pop_back();
            throw PlanValidationError("_LEGACY_ERROR_TEMP_2172", {{"batchName", batch.name}, {"plan", comparison}},
                "Once strategy idempotence is broken for batch " + batch.name + "\n" + comparison);
        }
    }
};
} // namespace lemo::catalyst
