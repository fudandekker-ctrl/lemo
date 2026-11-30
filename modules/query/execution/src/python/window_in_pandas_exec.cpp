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
// Spark 4.0.1 WindowInPandasExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/python/window_in_pandas_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution::python {
namespace {
template<class Sequence> std::string show(const Sequence &values, int32_t fields, bool json = false) {
    std::string result = "[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), values.size()); ++i) {
        if (i) result += ',';
        result += json ? values[i]->to_json() : values[i]->simple_string(fields);
    }
    return result + ']';
}
}
WindowInPandasExec::GCArgs WindowInPandasExec::prepare(PlanningOwnerAccess &access, NamedList windows,
        Expressions partitions, catalyst::SortOrder::Ordering orders, Ptr child) {
    return prepare(access, std::move(windows), std::move(partitions), std::move(orders), child,
        CopyMetrics{prepare_python_metrics(access)});
}
WindowInPandasExec::GCArgs WindowInPandasExec::prepare(PlanningOwnerAccess &access, NamedList windows,
        Expressions partitions, catalyst::SortOrder::Ordering orders, Ptr child, CopyMetrics captured) {
    auto base = UnaryExecNode::prepare_base(access, child);
    const auto store = [&](const auto &values) {
        for (auto value : values) if (!value) throw std::invalid_argument("null WindowInPandasExec field expression");
        return catalyst::FieldCodec<std::decay_t<decltype(values)>>::store(access, values);
    };
    return {std::move(base), {store(windows), store(partitions), store(orders)}, std::move(captured.metrics)};
}
bool WindowInPandasExec::require_all_cluster_keys_for_distribution() const {
    return sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution();
}
metric::SQLMetricMap WindowInPandasExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = python_metrics_session();
    auto context = session->spark_context();
    if (!context) throw std::logic_error("WindowInPandasExec spill metrics require the actual SparkContext");
    auto result = python_metrics();
    result.emplace("spillSize", metric::SQLMetrics::create_size_metric(*context, "spill size"));
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
SparkPlan::Expressions WindowInPandasExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(window_expressions(), partition_spec(), order_spec());
}
SparkPlan::Ptr WindowInPandasExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("WindowInPandasExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<WindowInPandasExec>::make(access, window_expressions(), partition_spec(), order_spec(), children[0],
        CopyMetrics{prepare_python_metrics_for_copy(access)});
}
SparkPlan::Ptr WindowInPandasExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto windows = rewrite.rewrite(window_expressions());
    auto partitions = rewrite.rewrite(partition_spec());
    auto orders = rewrite.rewrite(order_spec());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<WindowInPandasExec>::make(access, windows, partitions, orders, child(),
        CopyMetrics{prepare_python_metrics_for_copy(access)});
}
bool WindowInPandasExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const WindowInPandasExec &>(plan);
    if (window_expressions().size() != other.window_expressions().size() || partition_spec().size() != other.partition_spec().size() ||
        order_spec().size() != other.order_spec().size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t WindowInPandasExec::parameter_hash() const {
    size_t hash = window_expressions().size(); hash = hash * 31U + partition_spec().size(); hash = hash * 31U + order_spec().size();
    for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
    return hash;
}
std::string WindowInPandasExec::arg_string(int32_t fields) const {
    return show(window_expressions(), fields) + ", " + show(partition_spec(), fields) + ", " + show(order_spec(), fields);
}
SparkPlan::JsonFields WindowInPandasExec::json_fields() const {
    return {{"windowExpression", show(window_expressions(), window_expressions().size(), true)},
        {"partitionSpec", show(partition_spec(), partition_spec().size(), true)}, {"orderSpec", show(order_spec(), order_spec().size(), true)}};
}
PlanningRDD::Ptr WindowInPandasExec::do_execute() const {
    throw std::logic_error("WindowInPandasExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::python
