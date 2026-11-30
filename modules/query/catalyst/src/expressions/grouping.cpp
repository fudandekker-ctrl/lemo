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
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/expressions/virtual_column.hpp"
#include <limits>
namespace lemo::catalyst {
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
template<class ChildRange> std::string expression_json(const ChildRange &children) {
    std::string text = "[";
    for (size_t i = 0; i < children.size(); ++i) { if (i) text += ','; text += children[i]->to_json(); }
    return text + ']';
}
template<class ChildRange> std::string arguments(const Indexes &indexes, const ChildRange &children, int32_t max_fields) {
    std::string text = index_json(indexes) + ", [";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(max_fields), children.size()); ++i) { if (i) text += ", "; text += children[i]->simple_string(max_fields); }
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
    return distinct_group_by_exprs(Children(children().begin(), children().end()));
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
Cube::Prepared Cube::prepare(PlanningOwnerAccess &access, Indexes indexes, Children children) {
    auto origin = capture_origin();
    validate(children, indexes);
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) stored.push_back(access.member(child));
    return {{std::move(origin), Fields(std::make_tuple(std::move(indexes), std::move(stored)))}};
}
Rollup::Prepared Rollup::prepare(PlanningOwnerAccess &access, Indexes indexes, Children children) {
    auto origin = capture_origin();
    validate(children, indexes);
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) stored.push_back(access.member(child));
    return {{std::move(origin), Fields(std::make_tuple(std::move(indexes), std::move(stored)))}};
}
bool Cube::same_parameters(const Expression &e) const { return grouping_set_indexes() == static_cast<const Cube &>(e).grouping_set_indexes(); }
bool Rollup::same_parameters(const Expression &e) const { return grouping_set_indexes() == static_cast<const Rollup &>(e).grouping_set_indexes(); }
size_t Cube::parameter_hash() const { return index_hash(grouping_set_indexes()); }
size_t Rollup::parameter_hash() const { return index_hash(grouping_set_indexes()); }
std::string Cube::arg_string(int32_t n) const { return arguments(grouping_set_indexes(), this->children(), n); }
std::string Rollup::arg_string(int32_t n) const { return arguments(grouping_set_indexes(), this->children(), n); }
Expression::JsonFields Cube::json_fields() const { return {{"groupingSetIndexes", index_json(grouping_set_indexes())}, {"children", expression_json(this->children())}}; }
Expression::JsonFields Rollup::json_fields() const { return {{"groupingSetIndexes", index_json(grouping_set_indexes())}, {"children", expression_json(this->children())}}; }
GroupingSets::Prepared GroupingSets::prepare(PlanningOwnerAccess &access, Indexes indexes, Children flat, Children user, bool legacy) {
    auto origin = capture_origin();
    auto children = legacy ? concatenate(flat, user) : concatenate(user, flat);
    validate(flat, indexes);
    for (const auto &expression : user) if (!expression) throw std::invalid_argument("null user grouping expression");
    auto store = [&](const Children &values) {
        std::vector<cppgc::Member<const Expression>> result;
        result.reserve(values.size());
        for (const auto &value : values) result.push_back(access.member(value));
        return result;
    };
    return {{std::move(origin), Fields(std::make_tuple(std::move(indexes), store(flat), store(user), legacy, store(children)))}};
}
GroupingID::Prepared GroupingID::prepare(PlanningOwnerAccess &access, Children children, bool legacy) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null grouping_id argument");
        stored.push_back(access.member(child));
    }
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored), legacy, std::optional<AttributeSetStored>{}))}};
}
Expression::Ptr GroupingSets::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (legacy_appended_user_group_by()) {
        // Source legacyWithNewChildren walks product fields flat then user,
        // retaining each structurally unchanged original child.
        for (size_t i = 0; i < children.size(); ++i) if (children[i]->fast_equals(*this->children()[i])) children[i] = this->children()[i];
        return NodeFactory<GroupingSets>::make(access, grouping_set_indexes(), Children(children.begin(), children.begin() + flat_grouping_sets().size()),
            Children(children.begin() + flat_grouping_sets().size(), children.end()), legacy_appended_user_group_by());
    }
    return NodeFactory<GroupingSets>::make(access, grouping_set_indexes(), Children(children.begin() + user_given_group_by_exprs().size(), children.end()),
        Children(children.begin(), children.begin() + user_given_group_by_exprs().size()), legacy_appended_user_group_by());
}
bool GroupingSets::same_parameters(const Expression &e) const {
    const auto &other = static_cast<const GroupingSets &>(e);
    return grouping_set_indexes() == other.grouping_set_indexes() && flat_grouping_sets().size() == other.flat_grouping_sets().size() && user_given_group_by_exprs().size() == other.user_given_group_by_exprs().size() && legacy_appended_user_group_by() == other.legacy_appended_user_group_by();
}
size_t GroupingSets::parameter_hash() const { return index_hash(grouping_set_indexes()) ^ (flat_grouping_sets().size() << 1) ^ (user_given_group_by_exprs().size() << 3) ^ size_t(legacy_appended_user_group_by()); }
std::string GroupingSets::arg_string(int32_t n) const { return arguments(grouping_set_indexes(), this->children(), n) + (legacy_appended_user_group_by() ? ", legacyAppended=true" : ""); }
Expression::JsonFields GroupingSets::json_fields() const {
    return {{"groupingSetIndexes", index_json(grouping_set_indexes())}, {"flatGroupingSets", expression_json(flat_grouping_sets())},
        {"userGivenGroupByExprs", expression_json(user_given_group_by_exprs())}, {"legacyAppendedUserGroupBy", legacy_appended_user_group_by() ? "true" : "false"}};
}
AttributeSet Grouping::references() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(references_once_, [&] { cache_.get<0>().emplace(FieldCodec<AttributeSet>::store(access, AttributeSet(VirtualColumn::grouping_id_attribute()))); });
    return FieldRead<AttributeSetStored>::read(access, *cache_.get<0>());
}
AttributeSet GroupingID::references() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(references_once_, [&] { fields_.get<2>().emplace(FieldCodec<AttributeSet>::store(access, AttributeSet(VirtualColumn::grouping_id_attribute()))); });
    return FieldRead<AttributeSetStored>::read(access, *fields_.get<2>());
}
std::string GroupingID::arg_string(int32_t max_fields) const {
    std::string text;
    for (size_t i = 0; i < std::min(this->children().size(), lemo::catalyst::diagnostic_field_count(max_fields)); ++i) { if (i) text += ", "; text += this->children()[i]->simple_string(max_fields); }
    return text;
}
GroupingID::JsonFields GroupingID::json_fields() const {
    return {{"groupByExprs", expression_json(this->children())}, {"legacyIntegerGroupingId", legacy_integer_grouping_id() ? "true" : "false"}};
}
std::optional<GroupingAnalytics::Result> GroupingAnalytics::unapply(const Expression::Children &expressions) {
    if (std::none_of(expressions.begin(), expressions.end(), [](const auto &e) { return bool(execution::CurrentAccess::get().cast<const BaseGroupingSets>(e)); })) return {};
    for (const auto &expression : expressions) {
        const auto grouping = execution::CurrentAccess::get().cast<const BaseGroupingSets>(expression);
        if (grouping ? !grouping->children_resolved() : !expression->resolved()) return {};
    }
    Expression::Children groups;
    BaseGroupingSets::Groups selected;
    bool first = true;
    for (const auto &expression : expressions) {
        const auto grouping = execution::CurrentAccess::get().cast<const BaseGroupingSets>(expression);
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
} // namespace lemo::catalyst
