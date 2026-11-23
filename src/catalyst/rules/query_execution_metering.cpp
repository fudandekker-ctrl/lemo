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
#include "cspark/catalyst/rules/query_execution_metering.hpp"
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <vector>

namespace cspark::catalyst {
QueryExecutionMetering &QueryExecutionMetering::global() { static QueryExecutionMetering meter; return meter; }
void QueryExecutionMetering::reset_metrics() { std::lock_guard<std::mutex> lock(mutex_); rules_.clear(); }
QueryExecutionMetrics QueryExecutionMetering::get_metrics() const {
    std::lock_guard<std::mutex> lock(mutex_);
    QueryExecutionMetrics sum;
    for (const auto &entry : rules_) {
        sum.time += entry.second.metrics.time; sum.num_runs += entry.second.metrics.num_runs;
        sum.num_effective_runs += entry.second.metrics.num_effective_runs; sum.time_effective += entry.second.metrics.time_effective;
    }
    return sum;
}
int64_t QueryExecutionMetering::total_time() const { return get_metrics().time; }
int64_t QueryExecutionMetering::total_num_runs() const { return get_metrics().num_runs; }
int64_t QueryExecutionMetering::total_num_effective_runs() const { return get_metrics().num_effective_runs; }
int64_t QueryExecutionMetering::total_effective_time() const { return get_metrics().time_effective; }
void QueryExecutionMetering::inc_execution_time_by(const std::string &name, int64_t time) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto &entry = rules_[name];
    entry.metrics.time += time;
    entry.has_execution_time = true;
}
void QueryExecutionMetering::inc_time_effective_execution_by(const std::string &name, int64_t time) {
    std::lock_guard<std::mutex> lock(mutex_); rules_[name].metrics.time_effective += time;
}
void QueryExecutionMetering::inc_num_effective_execution(const std::string &name) {
    std::lock_guard<std::mutex> lock(mutex_); ++rules_[name].metrics.num_effective_runs;
}
void QueryExecutionMetering::inc_num_execution(const std::string &name) {
    std::lock_guard<std::mutex> lock(mutex_); ++rules_[name].metrics.num_runs;
}
std::string QueryExecutionMetering::dump_time_spent() const {
    std::vector<std::pair<std::string, QueryExecutionMetrics>> entries;
    QueryExecutionMetrics total;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto &entry : rules_) {
            total.time += entry.second.metrics.time;
            total.num_runs += entry.second.metrics.num_runs;
            if (entry.second.has_execution_time) entries.emplace_back(entry.first, entry.second.metrics);
        }
    }
    std::sort(entries.begin(), entries.end(), [](const auto &a, const auto &b) { return a.second.time > b.second.time; });
    size_t width = 4;
    for (const auto &entry : entries) {
        width = std::max(width, entry.first.size());
    }
    std::ostringstream out;
    out << "\n=== Metrics of Analyzer/Optimizer Rules ===\nTotal number of runs: " << total.num_runs
        << "\nTotal time: " << total.time / 1e9 << " seconds\n\n" << std::left << std::setw(width) << "Rule"
        << ' ' << std::setw(47) << "Effective Time / Total Time" << ' ' << std::setw(47) << "Effective Runs / Total Runs" << '\n';
    for (const auto &entry : entries) {
        const auto &m = entry.second;
        out << std::setw(width) << entry.first << ' ' << std::setw(47) << (std::to_string(m.time_effective) + " / " + std::to_string(m.time))
            << ' ' << std::setw(47) << (std::to_string(m.num_effective_runs) + " / " + std::to_string(m.num_runs)) << '\n';
    }
    return out.str();
}
} // namespace cspark::catalyst
