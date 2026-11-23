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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
Window::Window(WindowExpressions windows, Expressions partitions, SortOrder::Ordering orders, Ptr child,
               std::shared_ptr<const WindowHint> hint)
    : UnaryNode(std::move(child)), windows_(std::move(windows)), partitions_(std::move(partitions)),
      orders_(std::move(orders)), hint_(std::move(hint)) {
    for (const auto &e : windows_) if (!e) throw std::invalid_argument("null Window named expression");
    for (const auto &e : partitions_) if (!e) throw std::invalid_argument("null Window partition expression");
    for (const auto &e : orders_) if (!e) throw std::invalid_argument("null Window sort order");
}
LogicalPlan::Attributes Window::output() const {
    auto result = child()->output();
    for (const auto &e : windows_) result.push_back(e->to_attribute());
    return result;
}
AttributeSet Window::window_output_set() const {
    Expressions output;
    for (const auto &e : windows_) output.push_back(e->to_attribute());
    return AttributeSet::from_expressions(output);
}
LogicalPlan::Expressions Window::expression_arguments() const {
    Expressions result(windows_.begin(), windows_.end());
    result.insert(result.end(), partitions_.begin(), partitions_.end());
    result.insert(result.end(), orders_.begin(), orders_.end());
    return result;
}
LogicalPlan::Ptr Window::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != windows_.size() + partitions_.size() + orders_.size())
        throw std::invalid_argument("Window expression field arity");
    size_t index = 0;
    WindowExpressions windows;
    for (size_t i = 0; i < windows_.size(); ++i) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(expressions[index++]);
        if (!named) throw std::invalid_argument("Window requires NamedExpression outputs");
        windows.push_back(std::move(named));
    }
    Expressions partitions;
    for (size_t i = 0; i < partitions_.size(); ++i) partitions.push_back(expressions[index++]);
    SortOrder::Ordering orders;
    for (size_t i = 0; i < orders_.size(); ++i) {
        auto order = std::dynamic_pointer_cast<const SortOrder>(expressions[index++]);
        if (!order) throw std::invalid_argument("Window requires SortOrder entries");
        orders.push_back(std::move(order));
    }
    return std::make_shared<Window>(std::move(windows), std::move(partitions), std::move(orders), child(), hint_);
}
bool Window::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Window &>(plan);
    if (hint_ != other.hint_ || windows_.size() != other.windows_.size() || partitions_.size() != other.partitions_.size() ||
        orders_.size() != other.orders_.size()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t Window::parameter_hash() const {
    size_t hash = std::hash<const WindowHint *>{}(hint_.get());
    auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    add(windows_.size()); add(partitions_.size()); add(orders_.size());
    for (const auto &e : expression_arguments()) add(e->hash_code());
    return hash;
}
std::string Window::arg_string(size_t fields) const {
    auto list = [&](const auto &expressions) {
        std::string text = "[";
        for (size_t i = 0; i < expressions.size() && i < fields; ++i) {
            if (i) text += ','; text += expressions[i]->simple_string(fields);
        }
        if (expressions.size() > fields) text += "...";
        return text + ']';
    };
    return list(windows_) + ',' + list(partitions_) + ',' + list(orders_);
}
Window::JsonFields Window::json_fields() const {
    return {{"windowExpressionCount", std::to_string(windows_.size())},
            {"partitionKeyCount", std::to_string(partitions_.size())}, {"orderKeyCount", std::to_string(orders_.size())},
            {"hasHint", hint_ ? "true" : "false"}};
}
WindowGroupLimit::WindowGroupLimit(Expressions partitions, SortOrder::Ordering orders,
                                   Expression::Ptr rank, int32_t limit, Ptr child)
    : UnaryNode(std::move(child)), partitions_(std::move(partitions)), orders_(std::move(orders)),
      rank_(std::move(rank)), limit_(limit) {
    if (orders_.empty() || limit_ <= 0)
        throw std::invalid_argument("WindowGroupLimit requires nonempty orderSpec and positive limit");
    if (!rank_) throw std::invalid_argument("null WindowGroupLimit rankLikeFunction");
    for (const auto &e : partitions_) if (!e) throw std::invalid_argument("null WindowGroupLimit partition expression");
    for (const auto &e : orders_) if (!e) throw std::invalid_argument("null WindowGroupLimit sort order");
}
LogicalPlan::Expressions WindowGroupLimit::expression_arguments() const {
    auto result = partitions_;
    result.insert(result.end(), orders_.begin(), orders_.end());
    result.push_back(rank_);
    return result;
}
LogicalPlan::Ptr WindowGroupLimit::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != partitions_.size() + orders_.size() + 1)
        throw std::invalid_argument("WindowGroupLimit expression field arity");
    Expressions partitions(expressions.begin(), expressions.begin() + partitions_.size());
    SortOrder::Ordering orders;
    for (size_t i = 0; i < orders_.size(); ++i) {
        auto order = std::dynamic_pointer_cast<const SortOrder>(expressions[partitions_.size() + i]);
        if (!order) throw std::invalid_argument("WindowGroupLimit requires SortOrder entries");
        orders.push_back(std::move(order));
    }
    return std::make_shared<WindowGroupLimit>(std::move(partitions), std::move(orders), expressions.back(), limit_, child());
}
bool WindowGroupLimit::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const WindowGroupLimit &>(plan);
    if (limit_ != other.limit_ || partitions_.size() != other.partitions_.size() || orders_.size() != other.orders_.size()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t WindowGroupLimit::parameter_hash() const {
    size_t hash = static_cast<size_t>(limit_);
    hash = hash * 31 + partitions_.size(); hash = hash * 31 + orders_.size();
    for (const auto &e : expression_arguments()) hash = hash * 31 + e->hash_code();
    return hash;
}
std::string WindowGroupLimit::arg_string(size_t fields) const {
    std::string result;
    const auto expressions = expression_arguments();
    for (size_t i = 0; i < expressions.size() && i < fields; ++i) {
        if (i) result += ", ";
        result += expressions[i]->simple_string(fields);
    }
    return result + ", " + std::to_string(limit_);
}
} // namespace cspark::catalyst
