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
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
namespace lemo::catalyst {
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
UnresolvedFunction::Prepared UnresolvedFunction::prepare(PlanningOwnerAccess &access, std::vector<std::string> name, Children arguments, bool distinct,
    std::optional<Ptr> filter, bool ignore_nulls, SortOrder::Ordering ordering, bool internal) {
    auto origin = capture_origin();
    auto children = collect_children(arguments, filter, ordering);
    std::vector<cppgc::Member<const Expression>> stored_arguments, stored_children;
    std::vector<cppgc::Member<const SortOrder>> stored_orders;
    stored_arguments.reserve(arguments.size()); stored_children.reserve(children.size()); stored_orders.reserve(ordering.size());
    for (const auto &e : arguments) stored_arguments.push_back(access.member(e));
    for (const auto &e : children) stored_children.push_back(access.member(e));
    for (const auto &e : ordering) stored_orders.push_back(access.member(e));
    std::optional<cppgc::Member<const Expression>> stored_filter;
    if (filter) stored_filter.emplace(access.member(*filter));
    return {{std::move(origin), Fields(std::make_tuple(std::move(name), std::move(stored_arguments), distinct,
        std::move(stored_filter), ignore_nulls, std::move(stored_orders), internal, std::move(stored_children)))}};
}
std::string UnresolvedFunction::pretty_name() const { return quote_resolution_name(name_parts()); }
std::string UnresolvedFunction::arg_string(int32_t fields) const {
    std::string result = "'" + pretty_name() + '(' + (is_distinct() ? "distinct " : "");
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), this->children().size()); ++i) { if (i) result += ", "; result += this->children()[i]->simple_string(fields); }
    return result + ')';
}
std::string UnresolvedFunction::code_arguments() const { return arg_string(INT32_MAX); }
UnresolvedFunction::JsonFields UnresolvedFunction::json_fields() const {
    std::string name = "[", args = "[", orders = "[";
    for (const auto &part : name_parts()) { if (name.size() > 1) name += ','; name += quote_json(part); }
    for (const auto &arg : arguments()) { if (args.size() > 1) args += ','; args += arg->to_json(); }
    for (const auto &order : ordering_within_group()) { if (orders.size() > 1) orders += ','; orders += order->to_json(); }
    return {{"nameParts", name + ']'}, {"arguments", args + ']'}, {"isDistinct", is_distinct() ? "true" : "false"},
        {"filter", this->filter() ? (*this->filter())->to_json() : "null"}, {"ignoreNulls", ignore_nulls() ? "true" : "false"},
        {"orderingWithinGroup", orders + ']'}, {"isInternal", is_internal() ? "true" : "false"}};
}
Expression::Ptr UnresolvedFunction::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != this->children().size()) throw std::invalid_argument("UnresolvedFunction child count changed");
    Children args(children.begin(), children.begin() + arguments().size());
    std::optional<Ptr> filter;
    size_t offset = arguments().size();
    if (this->filter()) filter = children[offset++];
    SortOrder::Ordering ordering;
    while (offset < children.size()) {
        auto order = access.cast<const SortOrder>(children[offset++]);
        if (!order) throw std::invalid_argument("UnresolvedFunction ordering child must be SortOrder");
        ordering.push_back(std::move(order));
    }
    return NodeFactory<UnresolvedFunction>::make(access, name_parts(), std::move(args), is_distinct(), std::move(filter), ignore_nulls(), std::move(ordering), is_internal());
}
bool UnresolvedFunction::same_parameters(const Expression &e) const {
    const auto &other = static_cast<const UnresolvedFunction &>(e);
    return name_parts() == other.name_parts() && arguments().size() == other.arguments().size() && is_distinct() == other.is_distinct() &&
        bool(this->filter()) == bool(other.filter()) && ignore_nulls() == other.ignore_nulls() && ordering_within_group().size() == other.ordering_within_group().size() && is_internal() == other.is_internal();
}
size_t UnresolvedFunction::parameter_hash() const {
    size_t result = arguments().size();
    for (const auto &part : name_parts()) result ^= std::hash<std::string>{}(part) + 0x9e3779b9 + (result << 6) + (result >> 2);
    return result ^ (size_t(is_distinct()) << 1) ^ (size_t(bool(this->filter())) << 2) ^ (size_t(ignore_nulls()) << 3) ^ (size_t(is_internal()) << 4) ^ ordering_within_group().size();
}
} // namespace lemo::catalyst
