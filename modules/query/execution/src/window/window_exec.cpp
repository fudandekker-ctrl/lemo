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
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
namespace lemo::execution::window {
namespace {
template<class Sequence> std::string show(const Sequence &expressions, int32_t fields, bool json = false) {
    std::string result = "[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), expressions.size()); ++i) {
        if (i) result += ',';
        result += json ? expressions[i]->to_json() : expressions[i]->simple_string(fields);
    }
    return result + ']';
}
}
WindowExec::Prepared WindowExec::prepare(PlanningOwnerAccess &access, NamedList windows, Expressions partitions,
        catalyst::SortOrder::Ordering orders, Ptr child, bool require_all, bool global_ntile_phases) {
    if (global_ntile_phases && (!partitions.empty() || orders.empty() || windows.empty()))
        throw std::invalid_argument("Global NTILE phases require an ordered window without partition keys");
    StoredExpressions stored_partitions;
    StoredOrdering stored_orders;
    stored_partitions.reserve(partitions.size());
    stored_orders.reserve(orders.size());
    for (auto partition : partitions) {
        if (!partition) throw std::invalid_argument("Window requires partition expressions");
        stored_partitions.push_back(access.member(partition));
    }
    for (auto order : orders) {
        if (!order) throw std::invalid_argument("Window requires SortOrder keys");
        stored_orders.push_back(access.member(order));
    }
    StoredNamed stored_windows;
    stored_windows.reserve(windows.size());
    for (auto window : windows) {
        if (!window) throw std::invalid_argument("Window requires NamedExpression outputs");
        stored_windows.push_back(access.member(window));
    }
    return {{prepare_base(access, std::move(child)),
        {std::move(stored_windows), std::move(stored_partitions), std::move(stored_orders), require_all, global_ntile_phases}}};
}
WindowExec::WindowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : WindowExecBase(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
std::vector<PlanningBorrow<const catalyst::Distribution>> WindowExec::required_child_distribution() const {
    if (!uses_global_ntile_phases()) return WindowExecBase::required_child_distribution();
    auto access=catalyst::CurrentAccess::get();
    return {catalyst::NodeFactory<catalyst::OrderedDistribution>::make(access,order_spec())};
}
catalyst::SortOrder::Ordering WindowExec::output_ordering() const {
    if (uses_global_ntile_phases()) return {};
    return WindowExecBase::output_ordering();
}
catalyst::PartitioningPtr WindowExec::output_partitioning() const {
    if (!uses_global_ntile_phases()) return WindowExecBase::output_partitioning();
    auto access=catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<catalyst::UnknownPartitioning>::make(access,child()->output_partitioning()->num_partitions());
}
SparkPlan::Expressions WindowExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(window_expressions(), partition_spec(), order_spec());
}
SparkPlan::Ptr WindowExec::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("Window requires one child");
    return catalyst::NodeFactory<WindowExec>::make(access, window_expressions(), partition_spec(), order_spec(),
        children[0], require_all_cluster_keys_for_distribution(),uses_global_ntile_phases());
}
SparkPlan::Ptr WindowExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto windows = rewrite.rewrite(window_expressions());
    auto partitions = rewrite.rewrite(partition_spec());
    auto orders = rewrite.rewrite(order_spec());
    rewrite.require_consumed();
    return catalyst::NodeFactory<WindowExec>::make(access, windows, partitions, orders, child(),
        require_all_cluster_keys_for_distribution(),uses_global_ntile_phases());
}
bool WindowExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const WindowExec &>(plan);
    if(require_all_cluster_keys_for_distribution()!=other.require_all_cluster_keys_for_distribution())return false;
    if(uses_global_ntile_phases()!=other.uses_global_ntile_phases())return false;
    if (window_expressions().size() != other.window_expressions().size() || partition_spec().size() != other.partition_spec().size() || order_spec().size() != other.order_spec().size()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t WindowExec::parameter_hash() const {
    size_t result = window_expressions().size(); result = result * 31 + partition_spec().size(); result = result * 31 + order_spec().size();
    result = result * 31 + require_all_cluster_keys_for_distribution();
    result = result * 31 + uses_global_ntile_phases();
    for (const auto &expression : expression_arguments()) result = result * 31 + expression->hash_code();
    return result;
}
std::string WindowExec::arg_string(int32_t fields) const {
    return show(window_expressions(), fields) + ", " + show(partition_spec(), fields) + ", " + show(order_spec(), fields);
}
SparkPlan::JsonFields WindowExec::json_fields() const {
    return {{"windowExpression", show(window_expressions(), window_expressions().size(), true)},
        {"partitionSpec", show(partition_spec(), partition_spec().size(), true)}, {"orderSpec", show(order_spec(), order_spec().size(), true)}};
}
PlanningRDD::Ptr WindowExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->window(catalyst::CurrentAccess::get().cast<const WindowExec>(self()),child()->execute());
    if (!result) throw std::logic_error("Window RDD backend returned null");
    return result;
}
} // namespace lemo::execution::window
