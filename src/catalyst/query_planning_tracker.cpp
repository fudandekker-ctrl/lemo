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
#include "cspark/catalyst/query_planning_tracker.hpp"

namespace cspark::catalyst {
namespace { thread_local const QueryPlanningTracker *current_tracker = nullptr; }
const QueryPlanningTracker *QueryPlanningTracker::get() { return current_tracker; }
QueryPlanningTracker::Scope::Scope(const QueryPlanningTracker &tracker)
    : previous_(current_tracker), current_(tracker.local_self<QueryPlanningTracker>()) { current_tracker = &tracker; }
QueryPlanningTracker::Scope::~Scope() { current_tracker = previous_; }
int64_t QueryPlanningTracker::time_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
void QueryPlanningTracker::finish_phase(const std::string &phase, int64_t start) const {
    const auto found = phases_.find(phase);
    phases_[phase] = {found == phases_.end() ? start : found->second.start_time_ms, time_ms()};
}
void QueryPlanningTracker::record_rule_invocation(const std::string &rule, int64_t time_ns, bool effective) const {
    auto &summary = rules_[rule];
    summary.total_time_ns += time_ns;
    ++summary.num_invocations;
    summary.num_effective_invocations += effective ? 1 : 0;
}
void QueryPlanningTracker::set_analysis_failed(LogicalPtr plan) const {
    auto access = execution::CurrentAccess::get();
    auto callback = access.local(callback_);
    if (callback) callback->analysis_failed(*this, std::move(plan));
}
void QueryPlanningTracker::set_analyzed(LogicalPtr plan) const {
    auto access = execution::CurrentAccess::get();
    auto callback = access.local(callback_);
    if (callback) callback->analyzed(*this, std::move(plan));
}
void QueryPlanningTracker::set_ready_for_execution() const {
    if (!ready_for_execution_) {
        ready_for_execution_ = true;
        auto access = execution::CurrentAccess::get();
        auto callback = access.local(callback_);
        if (callback) callback->ready_for_execution(*this);
    }
}
std::vector<std::pair<std::string, QueryPlanningTracker::RuleSummary>> QueryPlanningTracker::top_rules_by_time(int count) const {
    if (count <= 0) return {};
    std::vector<std::pair<std::string, RuleSummary>> result(rules_.begin(), rules_.end());
    const auto limit = std::min(result.size(), static_cast<size_t>(count));
    std::partial_sort(result.begin(), result.begin() + limit, result.end(), [](const auto &a, const auto &b) {
        return a.second.total_time_ns > b.second.total_time_ns;
    });
    result.resize(limit);
    return result;
}
} // namespace cspark::catalyst
