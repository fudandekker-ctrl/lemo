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
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
namespace cspark::catalyst {
namespace {
Expression::Children collect_children(const Expression::Children &args, const std::optional<Expression::Ptr> &filter,
                                     const SortOrder::Ordering &ordering) {
    auto children = args;
    if (filter) children.push_back(*filter);
    children.insert(children.end(), ordering.begin(), ordering.end());
    for (const auto &child : children) if (!child) throw std::invalid_argument("null UnresolvedFunction child");
    return children;
}
}
UnresolvedFunction::UnresolvedFunction(std::vector<std::string> name, Children arguments, bool distinct,
    std::optional<Ptr> filter, bool ignore_nulls, SortOrder::Ordering ordering, bool internal)
    : name_parts_(std::move(name)), arguments_(std::move(arguments)), is_distinct_(distinct), filter_(std::move(filter)),
      ignore_nulls_(ignore_nulls), ordering_(std::move(ordering)), is_internal_(internal), children_(collect_children(arguments_, filter_, ordering_)) {}
std::string UnresolvedFunction::pretty_name() const { return quote_resolution_name(name_parts_); }
std::string UnresolvedFunction::arg_string(size_t fields) const {
    std::string result = "'" + pretty_name() + '(' + (is_distinct_ ? "distinct " : "");
    for (size_t i = 0; i < std::min(fields, children_.size()); ++i) { if (i) result += ", "; result += children_[i]->simple_string(fields); }
    return result + ')';
}
std::string UnresolvedFunction::code_arguments() const { return arg_string(children_.size()); }
UnresolvedFunction::JsonFields UnresolvedFunction::json_fields() const {
    std::string name = "[", args = "[", orders = "[";
    for (const auto &part : name_parts_) { if (name.size() > 1) name += ','; name += quote_json(part); }
    for (const auto &arg : arguments_) { if (args.size() > 1) args += ','; args += arg->to_json(); }
    for (const auto &order : ordering_) { if (orders.size() > 1) orders += ','; orders += order->to_json(); }
    return {{"nameParts", name + ']'}, {"arguments", args + ']'}, {"isDistinct", is_distinct_ ? "true" : "false"},
        {"filter", filter_ ? (*filter_)->to_json() : "null"}, {"ignoreNulls", ignore_nulls_ ? "true" : "false"},
        {"orderingWithinGroup", orders + ']'}, {"isInternal", is_internal_ ? "true" : "false"}};
}
Expression::Ptr UnresolvedFunction::copy_with_children(Children children) const {
    if (children.size() != children_.size()) throw std::invalid_argument("UnresolvedFunction child count changed");
    Children args(children.begin(), children.begin() + arguments_.size());
    std::optional<Ptr> filter;
    size_t offset = arguments_.size();
    if (filter_) filter = children[offset++];
    SortOrder::Ordering ordering;
    while (offset < children.size()) {
        auto order = std::dynamic_pointer_cast<const SortOrder>(children[offset++]);
        if (!order) throw std::invalid_argument("UnresolvedFunction ordering child must be SortOrder");
        ordering.push_back(std::move(order));
    }
    return std::make_shared<UnresolvedFunction>(name_parts_, std::move(args), is_distinct_, std::move(filter), ignore_nulls_, std::move(ordering), is_internal_);
}
bool UnresolvedFunction::same_parameters(const Expression &e) const {
    const auto &other = static_cast<const UnresolvedFunction &>(e);
    return name_parts_ == other.name_parts_ && arguments_.size() == other.arguments_.size() && is_distinct_ == other.is_distinct_ &&
        bool(filter_) == bool(other.filter_) && ignore_nulls_ == other.ignore_nulls_ && ordering_.size() == other.ordering_.size() && is_internal_ == other.is_internal_;
}
size_t UnresolvedFunction::parameter_hash() const {
    size_t result = arguments_.size();
    for (const auto &part : name_parts_) result ^= std::hash<std::string>{}(part) + 0x9e3779b9 + (result << 6) + (result >> 2);
    return result ^ (size_t(is_distinct_) << 1) ^ (size_t(bool(filter_)) << 2) ^ (size_t(ignore_nulls_) << 3) ^ (size_t(is_internal_) << 4) ^ ordering_.size();
}
} // namespace cspark::catalyst
