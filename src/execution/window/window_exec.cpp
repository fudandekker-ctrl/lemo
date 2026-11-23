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
#include "cspark/execution/window/window_exec.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
namespace cspark::execution::window {
namespace {
template<class Sequence> std::string show(const Sequence &expressions, size_t fields, bool json = false) {
    std::string result = "[";
    for (size_t i = 0; i < std::min(fields, expressions.size()); ++i) {
        if (i) result += ',';
        result += json ? expressions[i]->to_json() : expressions[i]->simple_string(fields);
    }
    return result + ']';
}
}
WindowExec::WindowExec(NamedList windows, Expressions partitions, catalyst::SortOrder::Ordering orders, Ptr child)
    : WindowExecBase(std::move(child)), windows_(std::move(windows)), partitions_(std::move(partitions)), orders_(std::move(orders)) {
    for (const auto &window : windows_) if (!window) throw std::invalid_argument("Window requires NamedExpression outputs");
    for (const auto &partition : partitions_) if (!partition) throw std::invalid_argument("Window requires partition expressions");
    for (const auto &order : orders_) if (!order) throw std::invalid_argument("Window requires SortOrder keys");
}
SparkPlan::Expressions WindowExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(windows_, partitions_, orders_);
}
SparkPlan::Ptr WindowExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Window requires one child");
    return std::make_shared<WindowExec>(windows_, partitions_, orders_, children[0]);
}
SparkPlan::Ptr WindowExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto windows = rewrite.rewrite(windows_);
    auto partitions = rewrite.rewrite(partitions_);
    auto orders = rewrite.rewrite(orders_);
    rewrite.require_consumed();
    return std::make_shared<WindowExec>(windows, partitions, orders, child());
}
bool WindowExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const WindowExec &>(plan);
    if (windows_.size() != other.windows_.size() || partitions_.size() != other.partitions_.size() || orders_.size() != other.orders_.size()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t WindowExec::parameter_hash() const {
    size_t result = windows_.size(); result = result * 31 + partitions_.size(); result = result * 31 + orders_.size();
    for (const auto &expression : expression_arguments()) result = result * 31 + expression->hash_code();
    return result;
}
std::string WindowExec::arg_string(size_t fields) const {
    return show(windows_, fields) + ", " + show(partitions_, fields) + ", " + show(orders_, fields);
}
SparkPlan::JsonFields WindowExec::json_fields() const {
    return {{"windowExpression", show(windows_, windows_.size(), true)},
        {"partitionSpec", show(partitions_, partitions_.size(), true)}, {"orderSpec", show(orders_, orders_.size(), true)}};
}
SparkPlan::BatchRDDPtr WindowExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->window(std::dynamic_pointer_cast<const WindowExec>(self()),child()->execute());
    if (!result) throw std::logic_error("Window RDD backend returned null");
    return result;
}
} // namespace cspark::execution::window
