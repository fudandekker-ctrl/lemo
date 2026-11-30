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
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::window {
namespace {
const char *mode_name(WindowGroupLimitMode mode) {
    switch (mode) {
    case WindowGroupLimitMode::Partial: return "Partial";
    case WindowGroupLimitMode::Final: return "Final";
    }
    throw std::invalid_argument("invalid WindowGroupLimit mode");
}
template<class Sequence> std::string show(const Sequence &expressions, int32_t fields, bool json = false) {
    std::string result = "[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), expressions.size()); ++i) {
        if (i) result += ',';
        result += json ? expressions[i]->to_json() : expressions[i]->simple_string(fields);
    }
    return result + ']';
}
}
WindowGroupLimitExec::Prepared WindowGroupLimitExec::prepare(PlanningOwnerAccess &access, Expressions partitions, catalyst::SortOrder::Ordering orders, catalyst::Expression::Ptr rank, int32_t limit, WindowGroupLimitMode mode, Ptr child, bool require_all) {
    StoredExpressions stored_partitions;
    StoredOrdering stored_orders;
    stored_partitions.reserve(partitions.size());
    stored_orders.reserve(orders.size());
    for (auto partition : partitions) {
        if (!partition) throw std::invalid_argument("WindowGroupLimit requires partition expressions");
        stored_partitions.push_back(access.member(partition));
    }
    for (auto order : orders) {
        if (!order) throw std::invalid_argument("WindowGroupLimit requires SortOrder keys");
        stored_orders.push_back(access.member(order));
    }
    if (!rank) throw std::invalid_argument("WindowGroupLimit requires a rank-like function");
    (void)mode_name(mode);
    return {{prepare_base(access, std::move(child)),
        {std::move(stored_partitions), std::move(stored_orders), access.member(rank), limit, mode, require_all}}};
}
WindowGroupLimitExec::WindowGroupLimitExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
std::vector<PlanningBorrow<const catalyst::Distribution>> WindowGroupLimitExec::required_child_distribution() const {
    auto access = catalyst::CurrentAccess::get();
    if (mode() == WindowGroupLimitMode::Partial) return {catalyst::NodeFactory<catalyst::UnspecifiedDistribution>::make(access)};
    if (partition_spec().empty()) return {catalyst::NodeFactory<catalyst::AllTuples>::make(access)};
    return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, partition_spec(), require_all_cluster_keys_for_distribution())};
}
std::vector<catalyst::SortOrder::Ordering> WindowGroupLimitExec::required_child_ordering() const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::SortOrder::Ordering result;
    for (const auto &partition : partition_spec())
        result.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, partition, catalyst::SortDirection::ascending()));
    const auto ordering = order_spec();
    result.insert(result.end(), ordering.begin(), ordering.end());
    return {result};
}
SparkPlan::Expressions WindowGroupLimitExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(partition_spec(), order_spec(), rank_like_function());
}
SparkPlan::Ptr WindowGroupLimitExec::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("WindowGroupLimit requires one child");
    return catalyst::NodeFactory<WindowGroupLimitExec>::make(access, partition_spec(), order_spec(), rank_like_function(), limit(), mode(), children[0], require_all_cluster_keys_for_distribution());
}
SparkPlan::Ptr WindowGroupLimitExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto partitions = rewrite.rewrite(partition_spec());
    auto orders = rewrite.rewrite(order_spec());
    auto rank = rewrite.rewrite(rank_like_function());
    rewrite.require_consumed();
    return catalyst::NodeFactory<WindowGroupLimitExec>::make(access, partitions, orders, rank, limit(), mode(), child(), require_all_cluster_keys_for_distribution());
}
bool WindowGroupLimitExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const WindowGroupLimitExec &>(plan);
    if(require_all_cluster_keys_for_distribution()!=other.require_all_cluster_keys_for_distribution())return false;
    if (partition_spec().size() != other.partition_spec().size() || order_spec().size() != other.order_spec().size() || limit() != other.limit() || mode() != other.mode()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t WindowGroupLimitExec::parameter_hash() const {
    size_t result = partition_spec().size(); result = result * 31 + order_spec().size();
    result = result * 31 + std::hash<int32_t>{}(limit()); result = result * 31 + static_cast<size_t>(mode());
    result = result * 31 + require_all_cluster_keys_for_distribution();
    for (const auto &expression : expression_arguments()) result = result * 31 + expression->hash_code();
    return result;
}
std::string WindowGroupLimitExec::arg_string(int32_t fields) const {
    return show(partition_spec(), fields) + ", " + show(order_spec(), fields) + ", " + rank_like_function()->simple_string(fields) +
        ", " + std::to_string(limit()) + ", " + mode_name(mode());
}
SparkPlan::JsonFields WindowGroupLimitExec::json_fields() const {
    return {{"partitionSpec", show(partition_spec(), partition_spec().size(), true)}, {"orderSpec", show(order_spec(), order_spec().size(), true)},
        {"rankLikeFunction", rank_like_function()->to_json()}, {"limit", std::to_string(limit())},
        {"mode", '"' + std::string(mode_name(mode())) + '"'}};
}
PlanningRDD::Ptr WindowGroupLimitExec::do_execute() const {
    auto input = child()->execute();
    auto result = rdd_backend()->window_group_limit(catalyst::CurrentAccess::get().cast<const WindowGroupLimitExec>(self()), std::move(input));
    if (!result) throw std::logic_error("WindowGroupLimit backend returned null");
    return result;
}
} // namespace lemo::execution::window
