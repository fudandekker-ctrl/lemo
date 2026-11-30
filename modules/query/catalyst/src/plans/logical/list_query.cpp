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
#include "lemo/catalyst/expressions/list_query.hpp"
namespace lemo::catalyst {

LogicalPlan::Attributes ListQuery::child_outputs() const {
    auto output = plan()->output();
    const size_t count = num_cols() < 0 ? 0 : std::min(output.size(), static_cast<size_t>(num_cols()));
    output.resize(count);
    return output;
}
PlanSchema ListQuery::output_schema() const {
    PlanSchema schema;
    for (const auto &attribute : child_outputs()) schema.fields.push_back({attribute->name(), attribute->data_type(),
        attribute->nullable(), attribute->metadata(), attribute->type_annotations()});
    return schema;
}
duckdb::LogicalType ListQuery::data_type() const {
    if (num_cols() > 1) return output_schema().data_type();
    const auto output = plan()->output();
    if (output.empty()) throw std::out_of_range("ListQuery empty plan output");
    return output.front()->data_type();
}
TypeAnnotationsPtr ListQuery::type_annotations() const {
    if (num_cols() > 1) {
        const auto schema = output_schema();
        return TypeAnnotations::struct_type(schema.data_type(), schema.fields);
    }
    const auto output = plan()->output();
    if (output.empty()) throw std::out_of_range("ListQuery empty plan output");
    return output.front()->type_annotations();
}
bool ListQuery::resolved() const {
    std::call_once(resolved_once_, [&] { resolved_ = children_resolved() && plan()->resolved() && num_cols() != -1; });
    return resolved_;
}
bool ListQuery::nullable() const {
    if (!legacy_in_subquery_nullability()) throw std::logic_error("ListQuery nullability is not defined. To restore the legacy behavior before "
        "Spark 3.5.0, set spark.sql.legacy.inSubqueryNullability=true");
    return false;
}
execution::PlanningBorrow<const PlanExpression<LogicalPlan>> ListQuery::with_new_plan(PlanPtr next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ListQuery>::make(access, std::move(next), outer_attrs(), expr_id(), num_cols(), join_cond(), owned_hint(), legacy_in_subquery_nullability());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> ListQuery::with_new_outer_attrs(Expressions next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ListQuery>::make(access, plan(), std::move(next), expr_id(), num_cols(), join_cond(), owned_hint(), legacy_in_subquery_nullability());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> ListQuery::with_new_hint(std::shared_ptr<const HintInfo> next) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ListQuery>::make(access, plan(), outer_attrs(), expr_id(), num_cols(), join_cond(), std::move(next), legacy_in_subquery_nullability());
}
Expression::Ptr ListQuery::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != outer_attrs().size() + join_cond().size()) throw std::invalid_argument("ListQuery expression arity");
    Expressions outer(children.begin(), children.begin() + outer_attrs().size());
    Expressions join(children.begin() + outer_attrs().size(), children.end());
    return NodeFactory<ListQuery>::make(access, plan(), std::move(outer), expr_id(), num_cols(), std::move(join), owned_hint(), legacy_in_subquery_nullability());
}
Expression::Ptr ListQuery::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    const auto canonical_plan = plan()->canonicalized();
    Expressions outer, join;
    for (const auto &e : outer_attrs()) outer.push_back(e->canonicalized());
    for (const auto &e : join_cond()) join.push_back(e->canonicalized());
    return NodeFactory<ListQuery>::make(access, canonical_plan, std::move(outer), ExprId(0), num_cols(), std::move(join), nullptr, legacy_in_subquery_nullability());
}
bool ListQuery::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const ListQuery &>(expression);
    return num_cols() == other.num_cols() && expr_id() == other.expr_id() && bool(hint()) == bool(other.hint()) && (!hint() || *hint() == *other.hint()) &&
        plan()->fast_equals(*other.plan()) && outer_attrs().size() == other.outer_attrs().size();
}
size_t ListQuery::parameter_hash() const {
    size_t hash = expr_id().hash_code(); auto add = [&](size_t n) { hash ^= n + (hash << 6) + (hash >> 2); };
    add(std::hash<int32_t>{}(num_cols())); add(plan()->hash_code()); add(outer_attrs().size()); add(bool(hint()));
    if (hint()) add(std::hash<std::string>{}(hint()->to_string()));
    return hash;
}
std::string ListQuery::arg_string(int32_t fields) const {
    std::string text = "list#" + std::to_string(expr_id().id) + " outer=[";
    for (size_t i = 0; i < outer_attrs().size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) text += ','; text += outer_attrs()[i]->simple_string(fields);
    }
    if (outer_attrs().size() > lemo::catalyst::diagnostic_field_count(fields)) text += "...";
    return text + "] joinConditions=" + std::to_string(join_cond().size());
}
ListQuery::JsonFields ListQuery::json_fields() const { return {{"exprId", std::to_string(expr_id().id)}, {"numCols", std::to_string(num_cols())}}; }
} // namespace lemo::catalyst
