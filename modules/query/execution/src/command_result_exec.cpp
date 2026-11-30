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
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/execution/sql_execution.hpp"
#include <algorithm>
namespace lemo::execution {
namespace c = catalyst;
CommandResultExec::GCArgs CommandResultExec::prepare(PlanningOwnerAccess &access, Attributes output,
        SparkPlan::Ptr physical, CollectedPlanResult::Ptr rows, QueryExecutionSession::Ptr session) {
    if (!physical || !rows || !session)
        throw std::invalid_argument("CommandResultExec requires actual command provenance, completed rows and Session");
    c::LocalRelation::validate_data_output(output, rows->data());
    return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, output), access.member(physical),
        access.member(rows), access.member(session)}};
}
metric::SQLMetricMap CommandResultExec::metrics() const {
    if (!metrics_) {
        const auto context = session()->spark_context();
        metrics_.emplace(c::qualify_native(metric::SQLMetricMapLease::acquire({
            {"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}})));
    }
    return metrics_->get().get();
}
void CommandResultExec::send_driver_metrics() const {
    const auto context = session()->spark_context();
    metric::SQLMetrics::post_driver_metric_updates(*context,
        context->get_local_property(SQLExecution::EXECUTION_ID_KEY), metrics());
}
CollectedPlanResult::Ptr CommandResultExec::execute_collect() const {
    auto active = session()->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("CommandResult Session activation unavailable");
    const auto result = rows();
    num_output_rows_metric()->add(static_cast<int64_t>(result->row_count()));
    send_driver_metrics();
    return result;
}
CollectedPlanResult::IteratorPtr CommandResultExec::execute_to_iterator() const {
    return rows()->to_iterator();
}
CollectedPlanResult::Ptr CommandResultExec::execute_take(int32_t limit) const {
    auto active = session()->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("CommandResult Session activation unavailable");
    const auto result = rows()->take(limit);
    num_output_rows_metric()->add(static_cast<int64_t>(result->row_count()));
    send_driver_metrics();
    return result;
}
CollectedPlanResult::Ptr CommandResultExec::execute_tail(int32_t limit) const {
    auto active = session()->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("CommandResult Session activation unavailable");
    const auto result = rows()->tail(limit);
    num_output_rows_metric()->add(static_cast<int64_t>(result->row_count()));
    send_driver_metrics();
    return result;
}
PlanningRDD::Ptr CommandResultExec::do_execute() const {
    auto access = c::CurrentAccess::get();
    if (!rdd_) {
        auto active = session()->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("CommandResult Session activation unavailable");
        const auto result = rows();
        const auto slices = result->row_count() == 0 ? 0 : static_cast<int32_t>(
            std::min<uint64_t>(result->row_count(), session()->leaf_node_default_parallelism()));
        const auto backend = session()->native_rdd_backend();
        if (!backend) throw UnsupportedQueryExecutionPath("CommandResult native RDD backend unavailable");
        const auto rdd = backend->completed_result_rdd(self(), result, slices);
        if (!rdd) throw std::logic_error("CommandResult backend returned no actual RDD");
        rdd_ = access.member(rdd);
    }
    return access.local(rdd_);
}
std::string CommandResultExec::arg_string(int32_t maximum) const {
    std::string text = rows()->row_count() == 0 ? "<empty> " : "";
    const auto attributes = output();
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(maximum); ++i) {
        if (i) text += ", ";
        text += attributes[i]->simple_string(maximum);
    }
    return text;
}
SparkPlan::Ptr CommandResultExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("CommandResultExec is a physical leaf");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<CommandResultExec>::make(access, output(), command_physical_plan(), rows(), session());
}
SparkPlan::Ptr CommandResultExec::copy_with_expressions(Expressions expressions) const {
    Attributes attributes;
    if (expressions.size() != output().size()) throw std::invalid_argument("CommandResultExec output arity changed");
    for (const auto &value : expressions) {
        auto attribute = c::CurrentAccess::get().cast<const c::Attribute>(value);
        if (!attribute) throw std::invalid_argument("CommandResultExec output requires attributes");
        attributes.push_back(attribute);
    }
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<CommandResultExec>::make(access, std::move(attributes), command_physical_plan(), rows(), session());
}
bool CommandResultExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CommandResultExec &>(plan);
    const auto left = output(), right = other.output();
    if (left.size() != right.size() || rows()->row_count() != other.rows()->row_count() ||
        !command_physical_plan()->fast_equals(*other.command_physical_plan())) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return rows()->data() == other.rows()->data() || rows()->data()->equals(*other.rows()->data());
}
size_t CommandResultExec::parameter_hash() const {
    size_t hash = command_physical_plan()->hash_code();
    for (const auto &attribute : output()) hash = hash * 31U + attribute->hash_code();
    return hash * 31U + rows()->row_count();
}
} // namespace lemo::execution
