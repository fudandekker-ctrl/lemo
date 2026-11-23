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
#include <cstdint>
#include <map>
#include <mutex>
#include <string>

namespace cspark::catalyst {
struct QueryExecutionMetrics {
    int64_t time = 0, num_runs = 0, num_effective_runs = 0, time_effective = 0;
    QueryExecutionMetrics operator-(const QueryExecutionMetrics &other) const {
        return {time - other.time, num_runs - other.num_runs,
            num_effective_runs - other.num_effective_runs, time_effective - other.time_effective};
    }
};
class QueryExecutionMetering {
public:
    static QueryExecutionMetering &global();
    void reset_metrics();
    QueryExecutionMetrics get_metrics() const;
    int64_t total_time() const;
    int64_t total_num_runs() const;
    int64_t total_num_effective_runs() const;
    int64_t total_effective_time() const;
    std::string dump_time_spent() const;
    void inc_execution_time_by(const std::string &, int64_t);
    void inc_time_effective_execution_by(const std::string &, int64_t);
    void inc_num_effective_execution(const std::string &);
    void inc_num_execution(const std::string &);
private:
    struct RuleMetrics {
        QueryExecutionMetrics metrics;
        // Spark dumpTimeSpent enumerates timeMap keys, including zero deltas.
        bool has_execution_time = false;
    };
    mutable std::mutex mutex_;
    std::map<std::string, RuleMetrics> rules_;
};
} // namespace cspark::catalyst
