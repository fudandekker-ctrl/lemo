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
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/command/command_result.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
namespace lemo::execution::datasources::v2 {
CollectedPlanResult::Ptr V2CommandExec::result() const {
    std::lock_guard<std::recursive_mutex> lock(result_mutex_);
    auto access = catalyst::CurrentAccess::get();
    if (!result_) {
        if (!session()) throw UnsupportedQueryExecutionPath("V2 command requires its actual Session");
        auto active = session()->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("V2 command Session activation unavailable");
        const auto rows = run();
        command::validate_command_result(spark_plan()->output(), rows);
        result_ = access.member(rows);
    }
    return access.local(result_);
}
bool V2CommandExec::has_completed_result(CollectedPlanResult::Ptr rows) const {
    std::lock_guard<std::recursive_mutex> lock(result_mutex_);
    return rows && catalyst::CurrentAccess::get().local(result_) == rows;
}
CollectedPlanResult::Ptr V2CommandExec::execute_collect() const { return result(); }
CollectedPlanResult::Ptr V2CommandExec::execute_take(int32_t limit) const { return result()->take(limit); }
CollectedPlanResult::Ptr V2CommandExec::execute_tail(int32_t limit) const { return result()->tail(limit); }
CollectedPlanResult::IteratorPtr V2CommandExec::execute_to_iterator() const { return result()->to_iterator(); }
PlanningRDD::Ptr V2CommandExec::command_rdd(PlanningBorrow<const SparkPlanRDDBackend> backend, CollectedPlanResult::Ptr rows) const {
    auto result = backend->completed_result_rdd(spark_plan(), rows, 1);
    if (!result) throw std::logic_error("completed V2 command backend returned no single-partition RDD");
    return result;
}
CollectedPlanResult::Ptr V2CommandExec::to_catalyst_row(CollectedPlanResult::Ptr row) const {
    command::validate_command_result(spark_plan()->output(), row);
    if (row->row_count() != 1) throw std::invalid_argument("V2 toCatalystRow requires one completed native row");
    return row; // Immutable native row is safe to retain without encoder.copy().
}
} // namespace lemo::execution::datasources::v2
