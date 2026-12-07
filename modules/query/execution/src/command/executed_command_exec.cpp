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
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command/command_result.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
namespace lemo::execution::command {
namespace c = catalyst;
ExecutedCommandExec::GCArgs ExecutedCommandExec::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const c::Command> cmd, QueryExecutionSession::Ptr session) {
    if (!cmd || !session) throw std::invalid_argument("ExecutedCommandExec requires its actual command and Session");
    if (!dynamic_cast<const RunnableCommandRole *>(&*cmd))
        throw std::invalid_argument("ExecutedCommandExec requires a runnable command");
    if (const auto analysis_only = access.cast<const c::AnalysisOnlyCommand>(cmd);
            analysis_only && !analysis_only->is_analyzed())
        throw UnsupportedQueryExecutionPath("command planning requires completed command analysis");
    return {prepare_base(access), {access.member(cmd), access.member(session)}};
}
const RunnableCommandRole &ExecutedCommandExec::runnable() const {
    const auto logical_command = cmd();
    return dynamic_cast<const RunnableCommandRole &>(*logical_command);
}
CollectedPlanResult::Ptr ExecutedCommandExec::side_effect_result() const {
    std::lock_guard<std::recursive_mutex> lock(result_mutex_);
    auto access = c::CurrentAccess::get();
    if (!result_) {
        auto active = session()->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("command Session activation unavailable");
        // Ordinary Scala lazy val: publish only a successful converted result.
        // A run/schema failure leaves this field empty and can be retried.
        const auto rows = runnable().run(session());
        validate_command_result(output(), rows);
        result_ = access.member(rows);
    }
    return access.local(result_);
}
metric::SQLMetricMap ExecutedCommandExec::metrics() const {
    std::lock_guard<std::recursive_mutex> lock(metrics_mutex_);
    if (!metrics_) metrics_.emplace(c::qualify_native(metric::SQLMetricMapLease::acquire(runnable().metrics(session()))));
    return metrics_->get().get();
}
CollectedPlanResult::Ptr ExecutedCommandExec::execute_collect() const { return side_effect_result(); }
bool ExecutedCommandExec::has_completed_result(CollectedPlanResult::Ptr rows) const {
    std::lock_guard<std::recursive_mutex> lock(result_mutex_);
    return rows && c::CurrentAccess::get().local(result_) == rows;
}
CollectedPlanResult::Ptr ExecutedCommandExec::execute_take(int32_t limit) const { return side_effect_result()->take(limit); }
CollectedPlanResult::Ptr ExecutedCommandExec::execute_tail(int32_t limit) const { return side_effect_result()->tail(limit); }
CollectedPlanResult::IteratorPtr ExecutedCommandExec::execute_to_iterator() const { return side_effect_result()->to_iterator(); }
PlanningRDD::Ptr ExecutedCommandExec::do_execute() const {
    const auto backend = rdd_backend();
    const auto rows = side_effect_result();
    auto result = backend->completed_result_rdd(local_self<SparkPlan>(), rows, 1);
    if (!result) throw std::logic_error("completed command result backend returned no single-partition RDD");
    return result;
}
SparkPlan::Ptr ExecutedCommandExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ExecutedCommandExec child arity");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ExecutedCommandExec>::make(access, cmd(), session());
}
SparkPlan::Ptr ExecutedCommandExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("command exec has no ordinary expression arguments");
    return copy_with_children({});
}
bool ExecutedCommandExec::same_parameters(const SparkPlan &plan) const {
    return cmd()->fast_equals(*static_cast<const ExecutedCommandExec &>(plan).cmd());
}
size_t ExecutedCommandExec::parameter_hash() const { return cmd()->hash_code(); }
} // namespace lemo::execution::command
