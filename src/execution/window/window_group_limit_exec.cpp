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
#include "cspark/execution/window/window_group_limit_exec.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
namespace cspark::execution::window {
namespace {
const char *mode_name(WindowGroupLimitMode mode) {
    switch (mode) {
    case WindowGroupLimitMode::Partial: return "Partial";
    case WindowGroupLimitMode::Final: return "Final";
    }
    throw std::invalid_argument("invalid WindowGroupLimit mode");
}
template<class Sequence> std::string show(const Sequence &expressions, size_t fields, bool json = false) {
    std::string result = "[";
    for (size_t i = 0; i < std::min(fields, expressions.size()); ++i) {
        if (i) result += ',';
        result += json ? expressions[i]->to_json() : expressions[i]->simple_string(fields);
    }
    return result + ']';
}
}
WindowGroupLimitExec::WindowGroupLimitExec(Expressions partitions, catalyst::SortOrder::Ordering orders,
    catalyst::Expression::Ptr rank_like_function, int32_t limit, WindowGroupLimitMode mode, Ptr child)
    : UnaryExecNode(std::move(child)), partitions_(std::move(partitions)), orders_(std::move(orders)),
      rank_like_function_(std::move(rank_like_function)), limit_(limit), mode_(mode) {
    for (const auto &partition : partitions_) if (!partition) throw std::invalid_argument("WindowGroupLimit requires partition expressions");
    for (const auto &order : orders_) if (!order) throw std::invalid_argument("WindowGroupLimit requires SortOrder keys");
    if (!rank_like_function_) throw std::invalid_argument("WindowGroupLimit requires a rank-like function");
    (void)mode_name(mode_);
}
std::vector<std::shared_ptr<const catalyst::Distribution>> WindowGroupLimitExec::required_child_distribution() const {
    if (mode_ == WindowGroupLimitMode::Partial) return {std::make_shared<catalyst::UnspecifiedDistribution>()};
    if (partitions_.empty()) return {std::make_shared<catalyst::AllTuples>()};
    return {std::make_shared<catalyst::ClusteredDistribution>(partitions_)};
}
std::vector<catalyst::SortOrder::Ordering> WindowGroupLimitExec::required_child_ordering() const {
    catalyst::SortOrder::Ordering result;
    for (const auto &partition : partitions_)
        result.push_back(std::make_shared<catalyst::SortOrder>(partition, catalyst::SortDirection::ascending()));
    result.insert(result.end(), orders_.begin(), orders_.end());
    return {result};
}
SparkPlan::Expressions WindowGroupLimitExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(partitions_, orders_, rank_like_function_);
}
SparkPlan::Ptr WindowGroupLimitExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("WindowGroupLimit requires one child");
    return std::make_shared<WindowGroupLimitExec>(partitions_, orders_, rank_like_function_, limit_, mode_, children[0]);
}
SparkPlan::Ptr WindowGroupLimitExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto partitions = rewrite.rewrite(partitions_);
    auto orders = rewrite.rewrite(orders_);
    auto rank = rewrite.rewrite(rank_like_function_);
    rewrite.require_consumed();
    return std::make_shared<WindowGroupLimitExec>(partitions, orders, rank, limit_, mode_, child());
}
bool WindowGroupLimitExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const WindowGroupLimitExec &>(plan);
    if (partitions_.size() != other.partitions_.size() || orders_.size() != other.orders_.size() || limit_ != other.limit_ || mode_ != other.mode_) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t WindowGroupLimitExec::parameter_hash() const {
    size_t result = partitions_.size(); result = result * 31 + orders_.size();
    result = result * 31 + std::hash<int32_t>{}(limit_); result = result * 31 + static_cast<size_t>(mode_);
    for (const auto &expression : expression_arguments()) result = result * 31 + expression->hash_code();
    return result;
}
std::string WindowGroupLimitExec::arg_string(size_t fields) const {
    return show(partitions_, fields) + ", " + show(orders_, fields) + ", " + rank_like_function_->simple_string(fields) +
        ", " + std::to_string(limit_) + ", " + mode_name(mode_);
}
SparkPlan::JsonFields WindowGroupLimitExec::json_fields() const {
    return {{"partitionSpec", show(partitions_, partitions_.size(), true)}, {"orderSpec", show(orders_, orders_.size(), true)},
        {"rankLikeFunction", rank_like_function_->to_json()}, {"limit", std::to_string(limit_)},
        {"mode", '"' + std::string(mode_name(mode_)) + '"'}};
}
SparkPlan::BatchRDDPtr WindowGroupLimitExec::do_execute() const {
    throw std::logic_error("WindowGroupLimit requires the complete DuckDB Task backend");
}
} // namespace cspark::execution::window
