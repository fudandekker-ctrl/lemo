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
#include "cspark/catalyst/expressions/grouping.hpp"
#include "cspark/catalyst/expressions/virtual_column.hpp"
#include <limits>
namespace cspark::catalyst {
namespace {
using Children = Expression::Children;
using Groups = BaseGroupingSets::Groups;
using Indexes = BaseGroupingSets::Indexes;
void validate(const Children &children, const Indexes &indexes) {
    for (const auto &child : children) if (!child) throw std::invalid_argument("null grouping expression");
    for (const auto &group : indexes) for (int32_t index : group)
        if (index < 0 || static_cast<size_t>(index) >= children.size()) throw std::out_of_range("grouping set index");
}
Children concatenate(Children first, const Children &second) { first.insert(first.end(), second.begin(), second.end()); return first; }
size_t index_hash(const Indexes &indexes) {
    size_t hash = indexes.size();
    for (const auto &group : indexes) {
        hash ^= group.size() + (hash << 6) + (hash >> 2);
        for (int32_t index : group) hash ^= std::hash<int32_t>{}(index) + (hash << 6) + (hash >> 2);
    }
    return hash;
}
std::string index_json(const Indexes &indexes) {
    std::string text = "[";
    for (size_t i = 0; i < indexes.size(); ++i) {
        if (i) text += ','; text += '[';
        for (size_t j = 0; j < indexes[i].size(); ++j) { if (j) text += ','; text += std::to_string(indexes[i][j]); }
        text += ']';
    }
    return text + ']';
}
std::string expression_json(const Children &children) {
    std::string text = "[";
    for (size_t i = 0; i < children.size(); ++i) { if (i) text += ','; text += children[i]->to_json(); }
    return text + ']';
}
std::string arguments(const Indexes &indexes, const Children &children, size_t max_fields) {
    std::string text = index_json(indexes) + ", [";
    for (size_t i = 0; i < std::min(max_fields, children.size()); ++i) { if (i) text += ", "; text += children[i]->simple_string(max_fields); }
    return text + ']';
}
}
Expression::Children BaseGroupingSets::flatten(const Groups &groups) {
    Children result;
    for (const auto &group : groups) result.insert(result.end(), group.begin(), group.end());
    return result;
}
BaseGroupingSets::Groups BaseGroupingSets::select_groups(const Indexes &indexes, const Children &children) {
    Groups groups;
    for (const auto &index_group : indexes) {
        Children selected;
        for (int32_t index : index_group) selected.push_back(children.at(static_cast<size_t>(index)));
        groups.push_back(std::move(selected));
    }
    return groups;
}
Expression::Children BaseGroupingSets::group_by_exprs() const {
    if (!children_resolved()) throw std::logic_error("Cannot call BaseGroupingSets.group_by_exprs before children resolve");
    return distinct_group_by_exprs(children());
}
Expression::Children BaseGroupingSets::distinct_group_by_exprs(const Children &expressions) {
    Children result;
    for (const auto &expression : expressions)
        if (std::none_of(result.begin(), result.end(), [&](const auto &other) { return other->semantic_equals(*expression); })) result.push_back(expression);
    return result;
}
BaseGroupingSets::Groups BaseGroupingSets::rollup_exprs(const Groups &groups) {
    Groups result;
    for (size_t count = groups.size();; --count) {
        result.push_back(flatten(Groups(groups.begin(), groups.begin() + count)));
        if (count == 0) break;
    }
    return result;
}
BaseGroupingSets::Groups BaseGroupingSets::cube_exprs(const Groups &groups) {
    Groups result{Children{}};
    for (auto group = groups.rbegin(); group != groups.rend(); ++group) {
        if (result.size() > result.max_size() / 2) throw std::length_error("cube grouping set count exceeds container capacity");
        Groups next; next.reserve(result.size() * 2);
        for (const auto &tail : result) next.push_back(concatenate(*group, tail));
        next.insert(next.end(), result.begin(), result.end()); result = std::move(next);
    }
    return result;
}
BaseGroupingSets::Indexes BaseGroupingSets::compute_grouping_set_indexes(const Groups &groups) {
    Indexes result; size_t offset = 0;
    for (const auto &group : groups) {
        std::vector<int32_t> indexes;
        for (size_t i = 0; i < group.size(); ++i) {
            if (offset > static_cast<size_t>(std::numeric_limits<int32_t>::max()) || i > static_cast<size_t>(std::numeric_limits<int32_t>::max()) - offset)
                throw std::length_error("grouping set index exceeds Spark Int range");
            indexes.push_back(static_cast<int32_t>(offset + i));
        }
        if (group.size() > std::numeric_limits<size_t>::max() - offset) throw std::length_error("grouping set index overflow");
        offset += group.size(); result.push_back(std::move(indexes));
    }
    return result;
}
Cube::Cube(Indexes indexes, Children children) : indexes_(std::move(indexes)), children_(std::move(children)) { validate(children_, indexes_); }
Rollup::Rollup(Indexes indexes, Children children) : indexes_(std::move(indexes)), children_(std::move(children)) { validate(children_, indexes_); }
bool Cube::same_parameters(const Expression &e) const { return indexes_ == static_cast<const Cube &>(e).indexes_; }
bool Rollup::same_parameters(const Expression &e) const { return indexes_ == static_cast<const Rollup &>(e).indexes_; }
size_t Cube::parameter_hash() const { return index_hash(indexes_); }
size_t Rollup::parameter_hash() const { return index_hash(indexes_); }
std::string Cube::arg_string(size_t n) const { return arguments(indexes_, children_, n); }
std::string Rollup::arg_string(size_t n) const { return arguments(indexes_, children_, n); }
Expression::JsonFields Cube::json_fields() const { return {{"groupingSetIndexes", index_json(indexes_)}, {"children", expression_json(children_)}}; }
Expression::JsonFields Rollup::json_fields() const { return {{"groupingSetIndexes", index_json(indexes_)}, {"children", expression_json(children_)}}; }
GroupingSets::GroupingSets(Indexes indexes, Children flat, Children user, bool legacy)
    : indexes_(std::move(indexes)), flat_(std::move(flat)), user_(std::move(user)), legacy_(legacy),
      children_(legacy_ ? concatenate(flat_, user_) : concatenate(user_, flat_)) {
    validate(flat_, indexes_); for (const auto &expression : user_) if (!expression) throw std::invalid_argument("null user grouping expression");
}
Expression::Ptr GroupingSets::copy_with_children(Children children) const {
    if (legacy_) {
        // Source legacyWithNewChildren walks product fields flat then user,
        // retaining each structurally unchanged original child.
        for (size_t i = 0; i < children.size(); ++i) if (children[i]->fast_equals(*children_[i])) children[i] = children_[i];
        return std::make_shared<GroupingSets>(indexes_, Children(children.begin(), children.begin() + flat_.size()),
            Children(children.begin() + flat_.size(), children.end()), legacy_);
    }
    return std::make_shared<GroupingSets>(indexes_, Children(children.begin() + user_.size(), children.end()),
        Children(children.begin(), children.begin() + user_.size()), legacy_);
}
bool GroupingSets::same_parameters(const Expression &e) const {
    const auto &other = static_cast<const GroupingSets &>(e);
    return indexes_ == other.indexes_ && flat_.size() == other.flat_.size() && user_.size() == other.user_.size() && legacy_ == other.legacy_;
}
size_t GroupingSets::parameter_hash() const { return index_hash(indexes_) ^ (flat_.size() << 1) ^ (user_.size() << 3) ^ size_t(legacy_); }
std::string GroupingSets::arg_string(size_t n) const { return arguments(indexes_, children_, n) + (legacy_ ? ", legacyAppended=true" : ""); }
Expression::JsonFields GroupingSets::json_fields() const {
    return {{"groupingSetIndexes", index_json(indexes_)}, {"flatGroupingSets", expression_json(flat_)},
        {"userGivenGroupByExprs", expression_json(user_)}, {"legacyAppendedUserGroupBy", legacy_ ? "true" : "false"}};
}
AttributeSet Grouping::references() const {
    std::call_once(references_once_, [&] { references_ = AttributeSet(VirtualColumn::grouping_id_attribute()); });
    return references_;
}
AttributeSet GroupingID::references() const {
    std::call_once(references_once_, [&] { references_ = AttributeSet(VirtualColumn::grouping_id_attribute()); });
    return references_;
}
std::string GroupingID::arg_string(size_t max_fields) const {
    std::string text;
    for (size_t i = 0; i < std::min(children_.size(), max_fields); ++i) { if (i) text += ", "; text += children_[i]->simple_string(max_fields); }
    return text;
}
GroupingID::JsonFields GroupingID::json_fields() const {
    return {{"groupByExprs", expression_json(children_)}, {"legacyIntegerGroupingId", integer_ ? "true" : "false"}};
}
std::optional<GroupingAnalytics::Result> GroupingAnalytics::unapply(const Expression::Children &expressions) {
    if (std::none_of(expressions.begin(), expressions.end(), [](const auto &e) { return bool(std::dynamic_pointer_cast<const BaseGroupingSets>(e)); })) return {};
    for (const auto &expression : expressions) {
        const auto grouping = std::dynamic_pointer_cast<const BaseGroupingSets>(expression);
        if (grouping ? !grouping->children_resolved() : !expression->resolved()) return {};
    }
    Expression::Children groups;
    BaseGroupingSets::Groups selected;
    bool first = true;
    for (const auto &expression : expressions) {
        const auto grouping = std::dynamic_pointer_cast<const BaseGroupingSets>(expression);
        const auto keys = grouping ? grouping->group_by_exprs() : Expression::Children{expression};
        groups.insert(groups.end(), keys.begin(), keys.end());
        const auto choices = grouping ? grouping->selected_group_by_exprs() : BaseGroupingSets::Groups{Expression::Children{expression}};
        if (first) { selected = choices; first = false; }
        else {
            BaseGroupingSets::Groups product;
            if (!choices.empty() && selected.size() > product.max_size() / choices.size()) throw std::length_error("grouping Cartesian product exceeds container capacity");
            for (const auto &prefix : selected) for (const auto &suffix : choices) product.push_back(concatenate(prefix, suffix));
            selected = std::move(product);
        }
    }
    return Result{std::move(selected), BaseGroupingSets::distinct_group_by_exprs(groups)};
}
} // namespace cspark::catalyst
