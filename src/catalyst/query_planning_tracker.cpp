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
    auto &phases = fields_.get<1>();
    const auto found = phases.find(phase);
    phases[phase] = {found == phases.end() ? start : std::get<0>(found->second), time_ms()};
}
void QueryPlanningTracker::record_rule_invocation(const std::string &rule, int64_t time_ns, bool effective) const {
    auto &summary = fields_.get<0>()[rule];
    std::get<0>(summary) += time_ns;
    ++std::get<1>(summary);
    std::get<2>(summary) += effective ? 1 : 0;
}
void QueryPlanningTracker::set_analysis_failed(LogicalPtr plan) const {
    auto access = execution::CurrentAccess::get();
    auto callback = access.local(fields_.get<3>());
    if (callback) callback->analysis_failed(*this, std::move(plan));
}
void QueryPlanningTracker::set_analyzed(LogicalPtr plan) const {
    auto access = execution::CurrentAccess::get();
    auto callback = access.local(fields_.get<3>());
    if (callback) callback->analyzed(*this, std::move(plan));
}
void QueryPlanningTracker::set_ready_for_execution() const {
    if (!fields_.get<2>()) {
        fields_.get<2>() = true;
        auto access = execution::CurrentAccess::get();
        auto callback = access.local(fields_.get<3>());
        if (callback) callback->ready_for_execution(*this);
    }
}
std::map<std::string, QueryPlanningTracker::RuleSummary> QueryPlanningTracker::rules() const {
    std::map<std::string, RuleSummary> result;
    for (const auto &entry : fields_.get<0>())
        result.emplace(entry.first, RuleSummary{std::get<0>(entry.second), std::get<1>(entry.second), std::get<2>(entry.second)});
    return result;
}
std::map<std::string, QueryPlanningTracker::PhaseSummary> QueryPlanningTracker::phases() const {
    std::map<std::string, PhaseSummary> result;
    for (const auto &entry : fields_.get<1>())
        result.emplace(entry.first, PhaseSummary{std::get<0>(entry.second), std::get<1>(entry.second)});
    return result;
}
std::vector<std::pair<std::string, QueryPlanningTracker::RuleSummary>> QueryPlanningTracker::top_rules_by_time(int count) const {
    if (count <= 0) return {};
    std::vector<std::pair<std::string, RuleSummary>> result;
    result.reserve(fields_.get<0>().size());
    for (const auto &entry : fields_.get<0>())
        result.emplace_back(entry.first, RuleSummary{std::get<0>(entry.second), std::get<1>(entry.second), std::get<2>(entry.second)});
    const auto limit = std::min(result.size(), static_cast<size_t>(count));
    std::partial_sort(result.begin(), result.begin() + limit, result.end(), [](const auto &a, const auto &b) {
        return a.second.total_time_ns > b.second.total_time_ns;
    });
    result.resize(limit);
    return result;
}
} // namespace cspark::catalyst
