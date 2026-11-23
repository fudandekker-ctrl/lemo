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
#include "cspark/execution/exchange/exchange.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include <algorithm>

namespace cspark::execution::exchange {
namespace c = catalyst;
std::string Exchange::arg_string(size_t) const { return "[plan_id=" + std::to_string(id()) + ']'; }
ReusedExchangeExec::ReusedExchangeExec(Attributes output, std::shared_ptr<const Exchange> child)
    : output_(std::move(output)), child_(std::move(child)) {
    if (!child_) throw std::invalid_argument("ReusedExchangeExec requires an Exchange");
    for (const auto &attribute : output_) if (!attribute) throw std::invalid_argument("null ReusedExchange output attribute");
}
c::Expression::Ptr ReusedExchangeExec::update_attr(const c::Expression::Ptr &expression) const {
    std::call_once(update_attr_once_, [&] {
        c::AttributeMap<c::AttributePtr>::Entries entries;
        const auto original = child_->output();
        // Scala zip truncates to the shorter sequence; do not invent an arity
        // repair or a Gather when a caller supplied a different output shape.
        for (size_t i = 0; i < std::min(original.size(), output_.size()); ++i)
            entries.emplace_back(original[i], output_[i]);
        original_to_new_ = c::AttributeMap<c::AttributePtr>(std::move(entries));
    });
    return expression->transform_down([&](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
        if (auto attribute = std::dynamic_pointer_cast<const c::Attribute>(node))
            return original_to_new_.get_or_else(*attribute, [&] { return attribute; });
        return {};
    });
}
c::PartitioningPtr ReusedExchangeExec::output_partitioning() const {
    auto partitioning = child_->output_partitioning();
    auto expression = std::dynamic_pointer_cast<const c::Expression>(partitioning);
    if (!expression) return partitioning;
    auto result = std::dynamic_pointer_cast<const c::Partitioning>(update_attr(expression));
    if (!result) throw std::logic_error("Exchange partitioning rewrite lost Partitioning type");
    return result;
}
c::SortOrder::Ordering ReusedExchangeExec::output_ordering() const {
    c::SortOrder::Ordering result;
    for (const auto &order : child_->output_ordering()) {
        auto rewritten = std::dynamic_pointer_cast<const c::SortOrder>(update_attr(order));
        if (!rewritten) throw std::logic_error("Exchange ordering rewrite lost SortOrder type");
        result.push_back(std::move(rewritten));
    }
    return result;
}
SparkPlan::Expressions ReusedExchangeExec::expression_arguments() const { return {output_.begin(), output_.end()}; }
SparkPlan::Ptr ReusedExchangeExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ReusedExchangeExec is a leaf");
    return std::make_shared<ReusedExchangeExec>(output_, child_);
}
SparkPlan::Ptr ReusedExchangeExec::copy_with_expressions(Expressions expressions) const {
    c::ExpressionFieldRewriter rewriter(expressions);
    auto output = rewriter.rewrite(output_); rewriter.require_consumed();
    return std::make_shared<ReusedExchangeExec>(std::move(output), child_);
}
bool ReusedExchangeExec::same_parameters(const SparkPlan &other) const {
    const auto &that = static_cast<const ReusedExchangeExec &>(other);
    if (output_.size() != that.output_.size() || !child_->fast_equals(*that.child_)) return false;
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*that.output_[i])) return false;
    return true;
}
size_t ReusedExchangeExec::parameter_hash() const {
    size_t result = child_->hash_code();
    for (const auto &attribute : output_) result ^= attribute->hash_code() + (result << 6) + (result >> 2);
    return result;
}
std::string ReusedExchangeExec::arg_string(size_t) const { return format_field("Output", output_) + ", " + child_->simple_string(); }
std::string ReusedExchangeExec::code_arguments() const {
    std::string result = "[";
    for (size_t i = 0; i < output_.size(); ++i) { if (i) result += ','; result += output_[i]->as_code(); }
    return result + "]," + child_->as_code();
}
SparkPlan::JsonFields ReusedExchangeExec::json_fields() const {
    std::string output = "[";
    for (size_t i = 0; i < output_.size(); ++i) { if (i) output += ','; output += output_[i]->to_json(); }
    return {{"output", output + ']'}, {"child", child_->to_json()}};
}
std::string ReusedExchangeExec::verbose_string_with_operator_id(size_t) const {
    const auto &ids = c::PlanOperatorIds::get();
    const auto found = ids.find(child_);
    const auto reuse_id = found == ids.end() ? "unknown" : std::to_string(found->second);
    return "\n" + formatted_node_name() + " [Reuses operator id: " + reuse_id + "]\n" + format_field("Output", output_) + "\n";
}
} // namespace cspark::execution::exchange
