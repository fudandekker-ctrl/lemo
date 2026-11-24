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
#pragma once
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/plans/logical/hints.hpp"
#include <map>
namespace cspark::catalyst {
class ScalarSubqueryError final : public std::runtime_error {
public:
    ScalarSubqueryError(size_t number, Origin source_origin)
        : std::runtime_error("Scalar subquery must return only one column, but got " + std::to_string(number) + '.'),
          parameters{{"number", std::to_string(number)}}, origin(std::move(source_origin)) {}
    const std::string condition = "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN";
    const std::string sql_state = "42823";
    const std::map<std::string, std::string> parameters;
    const Origin origin;
};
// Concrete logical subquery expression belongs to the planning library: the
// generic expression library must not acquire a reverse dependency on LP.
class ScalarSubquery final : public UnevaluableExpression<SubqueryExpression<LogicalPlan>> {
    using LocalFields = PlanningFields<std::optional<bool>, std::optional<bool>>;
    struct GCArgs { PreparedBase base; LocalFields fields; };
    friend struct NodeFactory<ScalarSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanPtr plan, Expressions outer = {}, ExprId id = ExprId::new_expr_id(), Expressions join = {}, std::shared_ptr<const HintInfo> hint = {}, std::optional<bool> count_bug = {}, std::optional<bool> single_join = {}) {
        auto base = prepare_base(access, std::move(plan), std::move(outer), id, std::move(join), std::move(hint));
        return {std::move(base), LocalFields(std::make_tuple(count_bug, single_join))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, PlanPtr plan, Expressions outer, ExprId id, Expressions join, PreparedHint hint, std::optional<bool> count_bug = {}, std::optional<bool> single_join = {}) {
        auto base = prepare_base(access, std::move(plan), std::move(outer), id, std::move(join), std::move(hint));
        return {std::move(base), LocalFields(std::make_tuple(count_bug, single_join))};
    }
public:
    ScalarSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression<SubqueryExpression<LogicalPlan>>(access, std::move(args.base)), local_fields_(std::move(args.fields)) {}
    const std::optional<bool> &may_have_count_bug() const { return local_fields_.get<0>(); }
    const std::optional<bool> &need_single_join() const { return local_fields_.get<1>(); }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override { data_type(); return plan()->schema().fields.front().type_annotations; }
    bool nullable() const override { return true; }
    execution::PlanningBorrow<const PlanExpression<LogicalPlan>> with_new_plan(PlanPtr) const override;
    execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_outer_attrs(Expressions) const override;
    execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_hint(std::shared_ptr<const HintInfo>) const override;
    static bool has_correlated_scalar_subquery(const Expression &);
    std::string node_name() const override { return "ScalarSubquery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::SCALAR_SUBQUERY}; }
private:
    const LocalFields local_fields_;
public:
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression<SubqueryExpression<LogicalPlan>>::Trace(v); local_fields_.Trace(v); }

};
} // namespace cspark::catalyst
