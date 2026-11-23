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
#include "cspark/catalyst/expressions/exists.hpp"
namespace cspark::catalyst {
Exists::Exists(PlanPtr plan, Expressions outer, ExprId id, Expressions join, std::shared_ptr<const HintInfo> hint)
    : UnevaluableExpression<Predicate<SubqueryExpression<LogicalPlan>>>(std::move(plan), std::move(outer), id, std::move(join), std::move(hint)) {}
std::shared_ptr<const PlanExpression<LogicalPlan>> Exists::with_new_plan(PlanPtr next) const {
    return std::make_shared<Exists>(std::move(next), outer_attrs(), expr_id(), join_cond(), hint());
}
std::shared_ptr<const SubqueryExpression<LogicalPlan>> Exists::with_new_outer_attrs(Expressions next) const {
    return std::make_shared<Exists>(plan(), std::move(next), expr_id(), join_cond(), hint());
}
std::shared_ptr<const SubqueryExpression<LogicalPlan>> Exists::with_new_hint(std::shared_ptr<const HintInfo> next) const {
    return std::make_shared<Exists>(plan(), outer_attrs(), expr_id(), join_cond(), std::move(next));
}
Expression::Ptr Exists::copy_with_children(Children children) const {
    if (children.size() != outer_attrs().size() + join_cond().size()) throw std::invalid_argument("Exists expression arity");
    Expressions outer(children.begin(), children.begin() + outer_attrs().size());
    Expressions join(children.begin() + outer_attrs().size(), children.end());
    return std::make_shared<Exists>(plan(), std::move(outer), expr_id(), std::move(join), hint());
}
Expression::Ptr Exists::compute_canonicalized() const {
    const auto canonical_plan = plan()->canonicalized();
    Expressions outer, join;
    for (const auto &e : outer_attrs()) outer.push_back(e->canonicalized());
    for (const auto &e : join_cond()) join.push_back(e->canonicalized());
    return std::make_shared<Exists>(canonical_plan, std::move(outer), ExprId(0), std::move(join));
}
bool Exists::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const Exists &>(expression);
    return expr_id() == other.expr_id() && bool(hint()) == bool(other.hint()) && (!hint() || *hint() == *other.hint()) &&
        plan()->fast_equals(*other.plan()) && outer_attrs().size() == other.outer_attrs().size();
}
size_t Exists::parameter_hash() const {
    size_t hash = expr_id().hash_code(); auto add = [&](size_t n) { hash ^= n + (hash << 6) + (hash >> 2); };
    add(plan()->hash_code()); add(outer_attrs().size()); add(bool(hint()));
    if (hint()) add(std::hash<std::string>{}(hint()->to_string()));
    return hash;
}
std::string Exists::arg_string(size_t fields) const {
    std::string text = "exists#" + std::to_string(expr_id().id) + " outer=[";
    for (size_t i = 0; i < outer_attrs().size() && i < fields; ++i) {
        if (i) text += ','; text += outer_attrs()[i]->simple_string(fields);
    }
    if (outer_attrs().size() > fields) text += "...";
    return text + "] joinConditions=" + std::to_string(join_cond().size());
}
Exists::JsonFields Exists::json_fields() const { return {{"exprId", std::to_string(expr_id().id)}}; }
} // namespace cspark::catalyst
