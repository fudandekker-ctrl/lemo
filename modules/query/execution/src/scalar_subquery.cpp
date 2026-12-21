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
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/subquery_exec.hpp"
namespace lemo::execution {
namespace c = catalyst;
ScalarSubquery::GCArgs ScalarSubquery::prepare(PlanningOwnerAccess &access, PlanPtr plan,
        c::ExprId id, ScalarSubqueryRuntime::Ptr runtime, std::optional<MergedScalarColumn> column) {
    if (column) {
        const auto producer = access.cast<const SubqueryExec>(plan);
        if (!producer || producer->max_num_rows() != 2 || producer->output().size() < 2 ||
                column->index() >= producer->output().size() || !runtime ||
                !dynamic_cast<const MergedScalarRuntime *>(&*runtime))
            throw std::invalid_argument("invalid merged scalar producer or output column");
    } else if (!plan || plan->output().size() != 1)
        throw std::invalid_argument("ScalarSubquery requires exactly one output column");
    return {capture_origin(), prepare_children(access, {}), prepare_query_context(true),
        {access.member(plan), id, access.member(runtime), {}}, column};
}
void ScalarSubquery::update_result() const {
    auto access = c::CurrentAccess::get();
    const auto rows = plan()->execute_collect();
    if (!rows) throw std::logic_error("scalar subquery collect provider returned no completed result");
    if (rows->row_count() > 1) throw ScalarSubqueryTooManyRows(origin(), get_context_or_null());
    const auto type = data_type();
    if (rows->types().size() != plan()->output().size() || !rows->types()[ordinal()].EqualsIncludingCollation(type))
        throw std::logic_error("scalar subquery completed Schema differs from its actual output");
    PlanningBorrow<const c::Literal> value;
    if (rows->row_count() == 0) {
        value = c::NodeFactory<c::Literal>::make(access, duckdb::Value(type), type_annotations());
    } else {
        const auto provider = runtime();
        if (!provider) throw std::logic_error("scalar subquery native single-value provider unavailable");
        value = merged() ? dynamic_cast<const MergedScalarRuntime &>(*provider).value_at(
            rows, type, type_annotations(), ordinal()) : provider->single_value(rows, type, type_annotations());
        if (!value || !value->data_type().EqualsIncludingCollation(type) ||
                !c::same_type_annotations(value->type_annotations(), type_annotations()))
            throw std::logic_error("scalar subquery native provider changed its actual value type");
    }
    // Publish only after collection, cardinality, Schema and extraction succeed.
    fields_.get<3>() = access.member(value);
}
PlanningBorrow<const c::Literal> ScalarSubquery::to_literal() const {
    if (!updated()) throw std::logic_error("ScalarSubquery has not finished");
    auto access = c::CurrentAccess::get();
    const auto value = access.local(fields_.get<3>());
    return c::NodeFactory<c::Literal>::make(access, value->value(), type_annotations());
}
PlanningBorrow<const c::PlanExpression<BaseSubqueryExec>> ScalarSubquery::with_new_plan(PlanPtr next) const {
    auto access = c::CurrentAccess::get();
    if (merged() && next != plan() && (!next || !next->fast_equals(*plan())))
        throw std::logic_error("merged scalar producer changed during preparation");
    return c::NodeFactory<ScalarSubquery>::make(access, next, expr_id(), runtime(), column_);
}
c::Expression::Ptr ScalarSubquery::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ScalarSubquery is an expression leaf");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<ScalarSubquery>::make(access, plan(), expr_id(), runtime(), column_);
}
c::Expression::Ptr ScalarSubquery::compute_canonicalized() const {
    auto access = c::CurrentAccess::get();
    const auto canonical = access.cast<const BaseSubqueryExec>(plan()->canonicalized());
    if (!canonical) throw std::logic_error("scalar subquery canonicalization lost BaseSubqueryExec");
    return c::NodeFactory<ScalarSubquery>::make(access, canonical, c::ExprId(0), runtime(), column_);
}
bool ScalarSubquery::same_parameters(const c::Expression &expression) const {
    const auto &other = static_cast<const ScalarSubquery &>(expression);
    return ordinal() == other.ordinal() && expr_id() == other.expr_id() && plan()->fast_equals(*other.plan());
}
size_t ScalarSubquery::parameter_hash() const { return plan()->hash_code() * 31U + expr_id().hash_code() + ordinal(); }
} // namespace lemo::execution
