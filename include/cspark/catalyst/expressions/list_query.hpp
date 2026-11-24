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
#include "cspark/catalyst/expressions/predicates.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/plans/logical/hints.hpp"

namespace cspark::catalyst {
// Concrete logical subquery; implementation belongs to cspark_catalyst_plans.
class ListQuery final : public UnevaluableExpression<SubqueryExpression<LogicalPlan>> {
    using LocalFields = PlanningFields<int32_t, bool>;
    struct GCArgs { PreparedBase base; LocalFields fields; };
    friend struct NodeFactory<ListQuery>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanPtr plan, Expressions outer = {}, ExprId id = ExprId::new_expr_id(), int32_t num_cols = -1, Expressions join = {}, std::shared_ptr<const HintInfo> hint = {}, bool legacy_nullability = false) {
        auto base = prepare_base(access, std::move(plan), std::move(outer), id, std::move(join), std::move(hint));
        return {std::move(base), LocalFields(std::make_tuple(num_cols, legacy_nullability))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, PlanPtr plan, Expressions outer, ExprId id, int32_t num_cols, Expressions join, PreparedHint hint, bool legacy_nullability = false) {
        auto base = prepare_base(access, std::move(plan), std::move(outer), id, std::move(join), std::move(hint));
        return {std::move(base), LocalFields(std::make_tuple(num_cols, legacy_nullability))};
    }
public:
    ListQuery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression<SubqueryExpression<LogicalPlan>>(access, std::move(args.base)), local_fields_(std::move(args.fields)) {}
    int32_t num_cols() const { return local_fields_.get<0>(); }
    bool legacy_in_subquery_nullability() const { return local_fields_.get<1>(); }
    LogicalPlan::Attributes child_outputs() const;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool resolved() const override;
    bool nullable() const override;
    execution::PlanningBorrow<const PlanExpression<LogicalPlan>> with_new_plan(PlanPtr) const override;
    execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_outer_attrs(Expressions) const override;
    execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_hint(std::shared_ptr<const HintInfo>) const override;
    std::string node_name() const override { return "ListQuery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::LIST_SUBQUERY}; }
private:
    PlanSchema output_schema() const;
    const LocalFields local_fields_;
    mutable std::once_flag resolved_once_;
    mutable bool resolved_ = false;
public:
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression<SubqueryExpression<LogicalPlan>>::Trace(v); local_fields_.Trace(v); }

};
} // namespace cspark::catalyst
