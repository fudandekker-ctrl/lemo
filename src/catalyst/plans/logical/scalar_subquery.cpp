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
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
namespace cspark::catalyst {
ScalarSubquery::ScalarSubquery(PlanPtr plan, Expressions outer, ExprId id, Expressions join,
    std::shared_ptr<const HintInfo> hint, std::optional<bool> count_bug, std::optional<bool> single_join)
    : UnevaluableExpression<SubqueryExpression<LogicalPlan>>(std::move(plan), std::move(outer), id,
          std::move(join), std::move(hint)), count_bug_(count_bug), single_join_(single_join) {}
duckdb::LogicalType ScalarSubquery::data_type() const {
    const auto &fields = plan()->schema().fields;
    if (fields.empty()) throw ScalarSubqueryError(fields.size(), origin());
    // The source only guards zero columns here. CheckAnalysis owns the exact
    // one-column constraint; do not add a different check at this accessor.
    return fields.front().data_type;
}
std::shared_ptr<const PlanExpression<LogicalPlan>> ScalarSubquery::with_new_plan(PlanPtr next) const {
    return std::make_shared<ScalarSubquery>(std::move(next), outer_attrs(), expr_id(), join_cond(), hint(), count_bug_, single_join_);
}
std::shared_ptr<const SubqueryExpression<LogicalPlan>> ScalarSubquery::with_new_outer_attrs(Expressions next) const {
    return std::make_shared<ScalarSubquery>(plan(), std::move(next), expr_id(), join_cond(), hint(), count_bug_, single_join_);
}
std::shared_ptr<const SubqueryExpression<LogicalPlan>> ScalarSubquery::with_new_hint(std::shared_ptr<const HintInfo> next) const {
    return std::make_shared<ScalarSubquery>(plan(), outer_attrs(), expr_id(), join_cond(), std::move(next), count_bug_, single_join_);
}
Expression::Ptr ScalarSubquery::copy_with_children(Children children) const {
    if (children.size() != outer_attrs().size() + join_cond().size()) throw std::invalid_argument("ScalarSubquery expression arity");
    Expressions outer(children.begin(), children.begin() + outer_attrs().size());
    Expressions join(children.begin() + outer_attrs().size(), children.end());
    return std::make_shared<ScalarSubquery>(plan(), std::move(outer), expr_id(), std::move(join), hint(), count_bug_, single_join_);
}
Expression::Ptr ScalarSubquery::compute_canonicalized() const {
    Expressions outer, join;
    for (const auto &e : outer_attrs()) outer.push_back(e->canonicalized());
    for (const auto &e : join_cond()) join.push_back(e->canonicalized());
    return std::make_shared<ScalarSubquery>(plan()->canonicalized(), std::move(outer), ExprId(0), std::move(join));
}
bool ScalarSubquery::has_correlated_scalar_subquery(const Expression &expression) {
    return expression.exists([](const Ptr &e) {
        const auto *scalar = dynamic_cast<const ScalarSubquery *>(e.get());
        return scalar && scalar->is_correlated();
    });
}
bool ScalarSubquery::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const ScalarSubquery &>(expression);
    return expr_id() == other.expr_id() && count_bug_ == other.count_bug_ && single_join_ == other.single_join_ &&
        bool(hint()) == bool(other.hint()) && (!hint() || *hint() == *other.hint()) && plan()->fast_equals(*other.plan()) &&
        outer_attrs().size() == other.outer_attrs().size();
}
size_t ScalarSubquery::parameter_hash() const {
    size_t hash = expr_id().hash_code(); auto add = [&](size_t n) { hash ^= n + (hash << 6) + (hash >> 2); };
    add(plan()->hash_code()); add(outer_attrs().size()); add(bool(hint()));
    if (hint()) add(std::hash<std::string>{}(hint()->to_string()));
    add(count_bug_ ? (*count_bug_ ? 2 : 1) : 0); add(single_join_ ? (*single_join_ ? 2 : 1) : 0);
    return hash;
}
std::string ScalarSubquery::arg_string(size_t fields) const {
    std::string text = "scalar-subquery#" + std::to_string(expr_id().id) + " outer=[";
    for (size_t i = 0; i < outer_attrs().size() && i < fields; ++i) {
        if (i) text += ','; text += outer_attrs()[i]->simple_string(fields);
    }
    if (outer_attrs().size() > fields) text += "...";
    return text + "] joinConditions=" + std::to_string(join_cond().size());
}
std::string ScalarSubquery::code_arguments() const { return arg_string(25); }
ScalarSubquery::JsonFields ScalarSubquery::json_fields() const {
    auto flag = [](const std::optional<bool> &value) { return value ? (*value ? "true" : "false") : "null"; };
    return {{"exprId", std::to_string(expr_id().id)}, {"mayHaveCountBug", flag(count_bug_)}, {"needSingleJoin", flag(single_join_)}};
}
} // namespace cspark::catalyst
