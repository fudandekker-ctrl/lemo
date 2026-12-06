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
#include "lemo/execution/command/data_writing_command_exec.hpp"
#include "lemo/execution/command/command_result.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
namespace lemo::execution::command {
namespace c = catalyst;
DataWritingCommandExec::GCArgs DataWritingCommandExec::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const DataWritingCommand> cmd, Ptr child, QueryExecutionSession::Ptr session) {
    if (!cmd || !session) throw std::invalid_argument("DataWritingCommandExec requires its actual command and Session");
    return {prepare_base(access, child), {access.member(cmd), access.member(session)}};
}
CollectedPlanResult::Ptr DataWritingCommandExec::side_effect_result() const {
    std::lock_guard<std::recursive_mutex> lock(result_mutex_);
    auto access = c::CurrentAccess::get();
    if (!result_) {
        auto active = session()->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("command Session activation unavailable");
        // Ordinary Scala lazy val: publish only a successful converted result.
        // A run/schema failure leaves this field empty and can be retried.
        const auto rows = cmd()->run(session(), child());
        validate_command_result(output(), rows);
        result_ = access.member(rows);
    }
    return access.local(result_);
}
metric::SQLMetricMap DataWritingCommandExec::metrics() const {
    std::lock_guard<std::recursive_mutex> lock(metrics_mutex_);
    if (!metrics_) metrics_.emplace(c::qualify_native(metric::SQLMetricMapLease::acquire(cmd()->metrics(session()))));
    return metrics_->get().get();
}
CollectedPlanResult::Ptr DataWritingCommandExec::execute_collect() const { return side_effect_result(); }
CollectedPlanResult::Ptr DataWritingCommandExec::execute_take(int32_t limit) const { return side_effect_result()->take(limit); }
CollectedPlanResult::Ptr DataWritingCommandExec::execute_tail(int32_t limit) const { return side_effect_result()->tail(limit); }
CollectedPlanResult::IteratorPtr DataWritingCommandExec::execute_to_iterator() const { return side_effect_result()->to_iterator(); }
PlanningRDD::Ptr DataWritingCommandExec::do_execute() const {
    const auto backend = rdd_backend();
    const auto rows = side_effect_result();
    auto result = backend->completed_result_rdd(local_self<SparkPlan>(), rows, 1);
    if (!result) throw std::logic_error("completed command result backend returned no single-partition RDD");
    return result;
}
SparkPlan::Ptr DataWritingCommandExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DataWritingCommandExec child arity");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<DataWritingCommandExec>::make(access, cmd(), children[0], session());
}
SparkPlan::Ptr DataWritingCommandExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("command exec has no ordinary expression arguments");
    return copy_with_children({child()});
}
bool DataWritingCommandExec::same_parameters(const SparkPlan &plan) const {
    return cmd()->fast_equals(*static_cast<const DataWritingCommandExec &>(plan).cmd());
}
size_t DataWritingCommandExec::parameter_hash() const { return cmd()->hash_code(); }
} // namespace lemo::execution::command
