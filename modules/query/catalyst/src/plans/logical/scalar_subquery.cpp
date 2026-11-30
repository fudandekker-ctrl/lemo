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
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
namespace lemo::catalyst {
std::shared_ptr<const HintInfo> NativeQualification<std::shared_ptr<const HintInfo>>::prepare(std::shared_ptr<const HintInfo> hint) {
    return hint ? std::make_shared<const HintInfo>(*hint) : std::shared_ptr<const HintInfo>{};
}
void NativeQualification<std::shared_ptr<const HintInfo>>::validate(const std::shared_ptr<const HintInfo> &) {
    // HintInfo owns only optional<final JoinStrategyHint>, a closed enum value.
}


duckdb::LogicalType ScalarSubquery::data_type() const {
    const auto &fields = plan()->schema().fields;
    if (fields.empty()) throw ScalarSubqueryError(fields.size(), origin());
    // The source only guards zero columns here. CheckAnalysis owns the exact
    // one-column constraint; do not add a different check at this accessor.
    return fields.front().data_type;
}
execution::PlanningBorrow<const PlanExpression<LogicalPlan>> ScalarSubquery::with_new_plan(PlanPtr next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ScalarSubquery>::make(access, std::move(next), outer_attrs(), expr_id(), join_cond(), owned_hint(), may_have_count_bug(), need_single_join());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> ScalarSubquery::with_new_outer_attrs(Expressions next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ScalarSubquery>::make(access, plan(), std::move(next), expr_id(), join_cond(), owned_hint(), may_have_count_bug(), need_single_join());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> ScalarSubquery::with_new_hint(std::shared_ptr<const HintInfo> next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ScalarSubquery>::make(access, plan(), outer_attrs(), expr_id(), join_cond(), std::move(next), may_have_count_bug(), need_single_join());
}
Expression::Ptr ScalarSubquery::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != outer_attrs().size() + join_cond().size()) throw std::invalid_argument("ScalarSubquery expression arity");
    Expressions outer(children.begin(), children.begin() + outer_attrs().size());
    Expressions join(children.begin() + outer_attrs().size(), children.end());
    return NodeFactory<ScalarSubquery>::make(access, plan(), std::move(outer), expr_id(), std::move(join), owned_hint(), may_have_count_bug(), need_single_join());
}
Expression::Ptr ScalarSubquery::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    Expressions outer, join;
    for (const auto &e : outer_attrs()) outer.push_back(e->canonicalized());
    for (const auto &e : join_cond()) join.push_back(e->canonicalized());
    return NodeFactory<ScalarSubquery>::make(access, plan()->canonicalized(), std::move(outer), ExprId(0), std::move(join));
}
bool ScalarSubquery::has_correlated_scalar_subquery(const Expression &expression) {
    return expression.exists([](const Ptr &e) {
        const auto *scalar = dynamic_cast<const ScalarSubquery *>(e.operator->());
        return scalar && scalar->is_correlated();
    });
}
bool ScalarSubquery::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const ScalarSubquery &>(expression);
    return expr_id() == other.expr_id() && may_have_count_bug() == other.may_have_count_bug() && need_single_join() == other.need_single_join() &&
        bool(hint()) == bool(other.hint()) && (!hint() || *hint() == *other.hint()) && plan()->fast_equals(*other.plan()) &&
        outer_attrs().size() == other.outer_attrs().size();
}
size_t ScalarSubquery::parameter_hash() const {
    size_t hash = expr_id().hash_code(); auto add = [&](size_t n) { hash ^= n + (hash << 6) + (hash >> 2); };
    add(plan()->hash_code()); add(outer_attrs().size()); add(bool(hint()));
    if (hint()) add(std::hash<std::string>{}(hint()->to_string()));
    add(may_have_count_bug() ? (*may_have_count_bug() ? 2 : 1) : 0); add(need_single_join() ? (*need_single_join() ? 2 : 1) : 0);
    return hash;
}
std::string ScalarSubquery::arg_string(int32_t fields) const {
    std::string text = "scalar-subquery#" + std::to_string(expr_id().id) + " outer=[";
    for (size_t i = 0; i < outer_attrs().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) text += ','; text += outer_attrs()[i]->simple_string(fields);
    }
    if (outer_attrs().size() > lemo::catalyst::diagnostic_field_count(fields)) text += "...";
    return text + "] joinConditions=" + std::to_string(join_cond().size());
}
std::string ScalarSubquery::code_arguments() const { return arg_string(25); }
ScalarSubquery::JsonFields ScalarSubquery::json_fields() const {
    auto flag = [](const std::optional<bool> &value) { return value ? (*value ? "true" : "false") : "null"; };
    return {{"exprId", std::to_string(expr_id().id)}, {"mayHaveCountBug", flag(may_have_count_bug())}, {"needSingleJoin", flag(need_single_join())}};
}
} // namespace lemo::catalyst
