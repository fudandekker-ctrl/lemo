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
#include "cspark/catalyst/trees/planning_fields.hpp"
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
namespace planning_tracker_detail {
using RuleTimes = std::tuple<int64_t, int64_t, int64_t>;
using PhaseTimes = std::tuple<int64_t, int64_t>;
using Rules = std::map<std::string, RuleTimes>;
using Phases = std::map<std::string, PhaseTimes>;
}
// Exact native indexes: standard string ordering/allocation and scalar timing
// tuples only. This does not admit arbitrary map values or user policies.
template<> struct PlanningFieldTraits<planning_tracker_detail::Rules> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const planning_tracker_detail::Rules &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const planning_tracker_detail::Rules &) noexcept {}
};
template<> struct PlanningFieldTraits<planning_tracker_detail::Phases> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const planning_tracker_detail::Phases &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const planning_tracker_detail::Phases &) noexcept {}
};
class LogicalPlan;
class QueryPlanningTracker;
class QueryPlanningTrackerCallback : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const QueryPlanningTrackerCallback>;
    using LogicalPtr = execution::PlanningBorrow<const LogicalPlan>;
    virtual ~QueryPlanningTrackerCallback() = default;
    // Borrowed only for this owner callback; persistent ownership must be a
    // traced Member in a managed listener or an explicitly exported Root.
    virtual void analysis_failed(const QueryPlanningTracker &, LogicalPtr) const {}
    virtual void analyzed(const QueryPlanningTracker &, LogicalPtr) const = 0;
    virtual void ready_for_execution(const QueryPlanningTracker &) const = 0;
protected:
    explicit QueryPlanningTrackerCallback(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class QueryPlanningTracker : public execution::PlanningHeapObject {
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
    using Ptr = execution::PlanningBorrow<const QueryPlanningTracker>;
    using LogicalPtr = execution::PlanningBorrow<const LogicalPlan>;
    static const QueryPlanningTracker *get();
    class Scope {
    public:
        explicit Scope(const QueryPlanningTracker &tracker);
        ~Scope();
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        const QueryPlanningTracker *previous_;
        const Ptr current_;
    };
    template<class F> static decltype(auto) with_tracker(const QueryPlanningTracker &tracker, F &&action) {
        Scope scope(tracker);
        return std::forward<F>(action)();
    }
    template<class F> decltype(auto) measure_phase(const std::string &phase, F &&action) const {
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
    void set_analysis_failed(LogicalPtr plan) const;
    void set_analyzed(LogicalPtr plan) const;
    void set_ready_for_execution() const;
    void record_rule_invocation(const std::string &rule, int64_t time_ns, bool effective) const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    std::map<std::string, RuleSummary> rules() const;
    std::map<std::string, PhaseSummary> phases() const;
    std::vector<std::pair<std::string, RuleSummary>> top_rules_by_time(int count) const;
private:
    static int64_t time_ms();
    void finish_phase(const std::string &, int64_t start) const;
    using GCArgs = std::tuple<planning_tracker_detail::Rules, planning_tracker_detail::Phases,
        bool, cppgc::Member<const QueryPlanningTrackerCallback>>;
    mutable PlanningFields<planning_tracker_detail::Rules, planning_tracker_detail::Phases,
        bool, cppgc::Member<const QueryPlanningTrackerCallback>> fields_;
    friend struct NodeFactory<QueryPlanningTracker>;
    static GCArgs prepare(execution::PlanningOwnerAccess &access, QueryPlanningTrackerCallback::Ptr callback = {}) {
        return {planning_tracker_detail::Rules{}, planning_tracker_detail::Phases{}, false, access.member(callback)};
    }
public:
    QueryPlanningTracker(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args)) {}
};
} // namespace cspark::catalyst
