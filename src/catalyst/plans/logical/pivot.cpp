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
#include "cspark/catalyst/plans/logical/pivot.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_visitor.hpp"

namespace cspark::catalyst {
Pivot::Pivot(std::optional<NamedList> groups, Expression::Ptr column, Expressions values, Expressions aggregates, Ptr child)
    : UnaryNode(std::move(child)), groups_(std::move(groups)), column_(std::move(column)),
      values_(std::move(values)), aggregates_(std::move(aggregates)) {
    for (const auto &expression : expression_arguments())
        if (!expression) throw std::invalid_argument("null Pivot expression");
}
LogicalPlan::Attributes Pivot::output() const {
    Attributes pivot_attributes;
    const auto make_attribute = [](std::string name, const Expression::Ptr &aggregate) {
        return std::make_shared<AttributeReference>(std::move(name), aggregate->data_type(), true, Metadata{},
            ExprId::new_expr_id(), std::vector<std::string>{}, aggregate->type_annotations());
    };
    for (const auto &value : values_) {
        if (aggregates_.size() == 1) {
            pivot_attributes.push_back(make_attribute(value->simple_string(), aggregates_[0]));
        } else {
            for (const auto &aggregate : aggregates_)
                pivot_attributes.push_back(make_attribute(value->simple_string() + "_" + aggregate->sql(), aggregate));
        }
    }
    Attributes result;
    if (groups_) for (const auto &group : *groups_) result.push_back(group->to_attribute());
    result.insert(result.end(), pivot_attributes.begin(), pivot_attributes.end());
    return result;
}
void Pivot::dispatch(LogicalPlanVisitorDispatch &visitor) const { visitor.visit_pivot(*this); }
LogicalPlan::Expressions Pivot::expression_arguments() const {
    Expressions result;
    if (groups_) result.insert(result.end(), groups_->begin(), groups_->end());
    result.push_back(column_);
    result.insert(result.end(), values_.begin(), values_.end());
    result.insert(result.end(), aggregates_.begin(), aggregates_.end());
    return result;
}
LogicalPlan::Ptr Pivot::copy_with_expressions(Expressions expressions) const {
    const size_t count = groups_ ? groups_->size() : 0;
    if (expressions.size() != count + 1 + values_.size() + aggregates_.size()) throw std::invalid_argument("Pivot expression arity");
    auto groups = groups_;
    for (size_t i = 0; i < count; ++i) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(expressions[i]);
        if (!named) throw std::invalid_argument("Pivot grouping requires NamedExpression");
        groups->at(i) = std::move(named);
    }
    auto values_begin = expressions.begin() + count + 1;
    auto aggregates_begin = values_begin + values_.size();
    return std::make_shared<Pivot>(std::move(groups), expressions[count], Expressions(values_begin, aggregates_begin),
        Expressions(aggregates_begin, expressions.end()), child());
}
LogicalPlan::Ptr Pivot::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Pivot child arity");
    return std::make_shared<Pivot>(groups_, column_, values_, aggregates_, children[0]);
}
bool Pivot::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Pivot &>(plan);
    if (groups_.has_value() != other.groups_.has_value() || (groups_ && groups_->size() != other.groups_->size()) ||
        values_.size() != other.values_.size() || aggregates_.size() != other.aggregates_.size()) return false;
    const auto a = expression_arguments(), b = other.expression_arguments();
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t Pivot::parameter_hash() const {
    size_t result = groups_.has_value();
    const auto combine = [&](size_t value) { result ^= value + (result << 6) + (result >> 2); };
    if (groups_) combine(groups_->size());
    combine(values_.size()); combine(aggregates_.size());
    for (const auto &expression : expression_arguments()) combine(expression->hash_code());
    return result;
}
std::string Pivot::arg_string(size_t fields) const {
    std::string result = groups_ ? "groups=" + std::to_string(groups_->size()) : "groups=None";
    size_t index = 0;
    for (const auto &expression : expression_arguments()) {
        if (index++ >= fields) { result += ", ..."; break; }
        result += ", " + expression->simple_string(fields);
    }
    return result;
}
Pivot::JsonFields Pivot::json_fields() const {
    return {{"groupByDefined", groups_ ? "true" : "false"}, {"pivotColumn", column_->to_json()},
        {"pivotValuesCount", std::to_string(values_.size())}, {"aggregatesCount", std::to_string(aggregates_.size())}};
}
} // namespace cspark::catalyst
