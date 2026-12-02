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
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
namespace lemo::catalyst {

execution::PlanningBorrow<const PlanExpression<LogicalPlan>> LateralSubquery::with_new_plan(PlanPtr next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<LateralSubquery>::make(access, std::move(next), outer_attrs(), expr_id(), join_cond(), owned_hint());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> LateralSubquery::with_new_outer_attrs(Expressions next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<LateralSubquery>::make(access, plan(), std::move(next), expr_id(), join_cond(), owned_hint());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> LateralSubquery::with_new_hint(std::shared_ptr<const HintInfo> next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<LateralSubquery>::make(access, plan(), outer_attrs(), expr_id(), join_cond(), std::move(next));
}
Expression::Ptr LateralSubquery::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != outer_attrs().size() + join_cond().size()) throw std::invalid_argument("LateralSubquery expression arity");
    Expressions outer(children.begin(), children.begin() + outer_attrs().size());
    Expressions join(children.begin() + outer_attrs().size(), children.end());
    return NodeFactory<LateralSubquery>::make(access, plan(), std::move(outer), expr_id(), std::move(join), owned_hint());
}
Expression::Ptr LateralSubquery::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    Expressions outer, join;
    for (const auto &e : outer_attrs()) outer.push_back(e->canonicalized());
    for (const auto &e : join_cond()) join.push_back(e->canonicalized());
    return NodeFactory<LateralSubquery>::make(access, plan()->canonicalized(), std::move(outer), ExprId(0), std::move(join));
}
bool LateralSubquery::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const LateralSubquery &>(expression);
    return expr_id() == other.expr_id() && bool(hint()) == bool(other.hint()) && (!hint() || *hint() == *other.hint()) &&
        plan()->fast_equals(*other.plan()) && outer_attrs().size() == other.outer_attrs().size();
}
size_t LateralSubquery::parameter_hash() const {
    size_t hash = expr_id().hash_code(); auto add = [&](size_t n) { hash ^= n + (hash << 6) + (hash >> 2); };
    add(plan()->hash_code()); add(outer_attrs().size()); add(bool(hint()));
    if (hint()) add(std::hash<std::string>{}(hint()->to_string()));
    return hash;
}
std::string LateralSubquery::arg_string(int32_t fields) const {
    std::string text = "lateral-subquery#" + std::to_string(expr_id().id) + " outer=[";
    for (size_t i = 0; i < outer_attrs().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) text += ','; text += outer_attrs()[i]->simple_string(fields);
    }
    if (outer_attrs().size() > lemo::catalyst::diagnostic_field_count(fields)) text += "...";
    return text + "] joinConditions=" + std::to_string(join_cond().size());
}
namespace {
std::string lateral_expression_fields(const Expression::Children &expressions, bool code) {
    std::string text = "["; for (const auto &expression : expressions) { if (text.size() > 1) text += ','; text += code ? expression->as_code() : expression->to_json(); } return text + ']';
}
std::string lateral_expr_id(const ExprId &id) {
    std::string bytes = "["; for (const auto byte : id.process_id) { if (bytes.size() > 1) bytes += ','; bytes += std::to_string(byte); }
    return "{\"id\":" + std::to_string(id.id) + ",\"processId\":" + bytes + "]}";
}
}
std::string LateralSubquery::code_arguments() const {
    return plan()->as_code() + ',' + lateral_expression_fields(outer_attrs(), true) + ',' + lateral_expr_id(expr_id()) + ',' +
        lateral_expression_fields(join_cond(), true) + ',' + (hint() ? quote_json(hint()->to_string()) : "null");
}
LateralSubquery::JsonFields LateralSubquery::json_fields() const {
    return {{"plan", plan()->to_json()}, {"outerAttrs", lateral_expression_fields(outer_attrs(), false)}, {"exprId", lateral_expr_id(expr_id())},
        {"joinCond", lateral_expression_fields(join_cond(), false)}, {"hint", hint() ? quote_json(hint()->to_string()) : "null"}};
}
} // namespace lemo::catalyst
