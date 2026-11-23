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
#include <algorithm>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace cspark::catalyst {
class LogicalPlan;
class QueryPlanningTracker;
class QueryPlanningTrackerCallback {
public:
    virtual ~QueryPlanningTrackerCallback() = default;
    virtual void analysis_failed(QueryPlanningTracker &, const std::shared_ptr<const LogicalPlan> &) {}
    virtual void analyzed(QueryPlanningTracker &, const std::shared_ptr<const LogicalPlan> &) = 0;
    virtual void ready_for_execution(QueryPlanningTracker &) = 0;
};
class QueryPlanningTracker {
public:
    inline static constexpr const char *parsing = "parsing", *analysis = "analysis",
        *optimization = "optimization", *planning = "planning";
    struct RuleSummary {
        int64_t total_time_ns = 0, num_invocations = 0, num_effective_invocations = 0;
    };
    struct PhaseSummary {
        int64_t start_time_ms = 0, end_time_ms = 0;
        int64_t duration_ms() const { return end_time_ms - start_time_ms; }
    };
    explicit QueryPlanningTracker(std::shared_ptr<QueryPlanningTrackerCallback> callback = {})
        : callback_(std::move(callback)) {}
    static QueryPlanningTracker *get();
    class Scope {
    public:
        explicit Scope(QueryPlanningTracker &tracker);
        ~Scope();
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        QueryPlanningTracker *previous_;
    };
    template<class F> static decltype(auto) with_tracker(QueryPlanningTracker &tracker, F &&action) {
        Scope scope(tracker);
        return std::forward<F>(action)();
    }
    template<class F> decltype(auto) measure_phase(const std::string &phase, F &&action) {
        const auto start = time_ms();
        if constexpr (std::is_void_v<std::invoke_result_t<F>>) {
            std::forward<F>(action)();
            finish_phase(phase, start);
        } else {
            std::invoke_result_t<F> result = std::forward<F>(action)();
            finish_phase(phase, start);
            return result;
        }
    }
    void set_analysis_failed(const std::shared_ptr<const LogicalPlan> &plan);
    void set_analyzed(const std::shared_ptr<const LogicalPlan> &plan);
    void set_ready_for_execution();
    void record_rule_invocation(const std::string &rule, int64_t time_ns, bool effective);
    std::map<std::string, RuleSummary> rules() const { return rules_; }
    std::map<std::string, PhaseSummary> phases() const { return phases_; }
    std::vector<std::pair<std::string, RuleSummary>> top_rules_by_time(int count) const;
private:
    static int64_t time_ms();
    void finish_phase(const std::string &, int64_t start);
    std::map<std::string, RuleSummary> rules_;
    std::map<std::string, PhaseSummary> phases_;
    bool ready_for_execution_ = false;
    std::shared_ptr<QueryPlanningTrackerCallback> callback_;
};
} // namespace cspark::catalyst
