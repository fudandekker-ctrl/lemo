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
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_visitor.hpp"

namespace lemo::catalyst {
Pivot::GCArgs Pivot::prepare(PlanningOwnerAccess &access, std::optional<NamedList> groups,
        Expression::Ptr column, Expressions values, Expressions aggregates, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (groups) for (const auto &group : *groups) if (!group) throw std::invalid_argument("null Pivot expression");
    if (!column) throw std::invalid_argument("null Pivot expression");
    for (const auto &value : values) if (!value) throw std::invalid_argument("null Pivot expression");
    for (const auto &aggregate : aggregates) if (!aggregate) throw std::invalid_argument("null Pivot expression");
    std::optional<StoredGroups> stored_groups;
    if (groups) {
        stored_groups.emplace();
        stored_groups->reserve(groups->size());
        for (const auto &group : *groups) stored_groups->push_back(access.member(group));
    }
    const auto store = [&](const Expressions &expressions) {
        StoredExpressions stored;
        stored.reserve(expressions.size());
        for (const auto &expression : expressions) stored.push_back(access.member(expression));
        return stored;
    };
    return {std::move(origin), std::move(children), {std::move(stored_groups), access.member(column), store(values), store(aggregates)}};
}
Pivot::Pivot(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::optional<Pivot::NamedList> Pivot::group_by_expressions() const { auto access = CurrentAccess::get(); return FieldRead<std::optional<StoredGroups>>::read(access, fields_.get<0>()); }
Expression::Ptr Pivot::pivot_column() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
LogicalPlan::Expressions Pivot::pivot_values() const { auto access = CurrentAccess::get(); return FieldRead<StoredExpressions>::read(access, fields_.get<2>()); }
LogicalPlan::Expressions Pivot::aggregates() const { auto access = CurrentAccess::get(); return FieldRead<StoredExpressions>::read(access, fields_.get<3>()); }
LogicalPlan::Attributes Pivot::output() const {
    auto access = CurrentAccess::get();
    const auto groups = group_by_expressions();
    const auto values = pivot_values(), aggregates = this->aggregates();
    Attributes pivot_attributes;
    const auto make_attribute = [&](std::string name, const Expression::Ptr &aggregate) {
        return NodeFactory<AttributeReference>::make(access, std::move(name), aggregate->data_type(), true, Metadata{},
            ExprId::new_expr_id(), std::vector<std::string>{}, aggregate->type_annotations());
    };
    for (const auto &value : values) {
        if (aggregates.size() == 1) {
            pivot_attributes.push_back(make_attribute(value->simple_string(), aggregates[0]));
        } else {
            for (const auto &aggregate : aggregates)
                pivot_attributes.push_back(make_attribute(value->simple_string() + "_" + aggregate->sql(), aggregate));
        }
    }
    Attributes result;
    if (groups) for (const auto &group : *groups) result.push_back(group->to_attribute());
    result.insert(result.end(), pivot_attributes.begin(), pivot_attributes.end());
    return result;
}
void Pivot::dispatch(LogicalPlanVisitorDispatch &visitor) const { visitor.visit_pivot(*this); }
LogicalPlan::Expressions Pivot::expression_arguments() const {
    const auto groups = group_by_expressions();
    const auto values = pivot_values(), aggregates = this->aggregates();
    Expressions result;
    if (groups) result.insert(result.end(), groups->begin(), groups->end());
    result.push_back(pivot_column());
    result.insert(result.end(), values.begin(), values.end());
    result.insert(result.end(), aggregates.begin(), aggregates.end());
    return result;
}
LogicalPlan::Ptr Pivot::copy_with_expressions(Expressions expressions) const {
    const size_t count = fields_.get<0>() ? fields_.get<0>()->size() : 0;
    const auto &values = fields_.get<2>(), &aggregates = fields_.get<3>();
    if (expressions.size() != count + 1 + values.size() + aggregates.size()) throw std::invalid_argument("Pivot expression arity");
    auto groups = group_by_expressions();
    auto access = CurrentAccess::get();
    for (size_t i = 0; i < count; ++i) {
        auto named = access.cast<const NamedExpression>(expressions[i]);
        if (!named) throw std::invalid_argument("Pivot grouping requires NamedExpression");
        groups->at(i) = std::move(named);
    }
    auto values_begin = expressions.begin() + count + 1;
    auto aggregates_begin = values_begin + values.size();
    return NodeFactory<Pivot>::make(access, std::move(groups), expressions[count], Expressions(values_begin, aggregates_begin),
        Expressions(aggregates_begin, expressions.end()), child());
}
LogicalPlan::Ptr Pivot::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Pivot child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<Pivot>::make(access, group_by_expressions(), pivot_column(), pivot_values(), aggregates(), children[0]);
}
bool Pivot::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Pivot &>(plan);
    const auto &groups = fields_.get<0>(), &other_groups = other.fields_.get<0>();
    const auto &values = fields_.get<2>(), &aggregates = fields_.get<3>();
    if (groups.has_value() != other_groups.has_value() || (groups && groups->size() != other_groups->size()) ||
        values.size() != other.fields_.get<2>().size() || aggregates.size() != other.fields_.get<3>().size()) return false;
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t Pivot::parameter_hash() const {
    const auto &groups = fields_.get<0>();
    const auto &values = fields_.get<2>(), &aggregates = fields_.get<3>();
    size_t result = groups.has_value();
    const auto combine = [&](size_t value) { result ^= value + (result << 6) + (result >> 2); };
    if (groups) combine(groups->size());
    combine(values.size()); combine(aggregates.size());
    for (const auto &expression : expression_arguments()) combine(expression->hash_code());
    return result;
}
std::string Pivot::arg_string(int32_t fields) const {
    const auto &groups = fields_.get<0>();
    std::string result = groups ? "groups=" + std::to_string(groups->size()) : "groups=None";
    size_t index = 0;
    for (const auto &expression : expression_arguments()) {
        if (index++ >= lemo::catalyst::diagnostic_field_count(fields)) { result += ", ..."; break; }
        result += ", " + expression->simple_string(fields);
    }
    return result;
}
namespace {
template<class T> std::string pivot_list(const std::vector<T> &values, bool json) {
    std::string text = "[";
    for (const auto &value : values) { if (text.size() > 1) text += ','; text += json ? value->to_json() : value->as_code(); }
    return text + ']';
}
}
std::string Pivot::code_arguments() const {
    const auto groups = group_by_expressions();
    return (groups ? pivot_list(*groups, false) : "None") + ',' + pivot_column()->as_code() + ',' +
        pivot_list(pivot_values(), false) + ',' + pivot_list(aggregates(), false) + ',' + child()->as_code();
}
Pivot::JsonFields Pivot::json_fields() const {
    const auto groups = group_by_expressions();
    return {{"groupByExprsOpt", groups ? pivot_list(*groups, true) : "null"}, {"pivotColumn", pivot_column()->to_json()},
        {"pivotValues", pivot_list(pivot_values(), true)}, {"aggregates", pivot_list(aggregates(), true)}, {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
