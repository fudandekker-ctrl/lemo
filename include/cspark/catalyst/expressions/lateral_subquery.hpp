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
// Concrete logical subquery: owned by cspark_catalyst_plans.
class LateralSubquery final : public UnevaluableExpression<SubqueryExpression<LogicalPlan>> {
public:
    LateralSubquery(PlanPtr plan, Expressions outer_attrs = {}, ExprId id = ExprId::new_expr_id(),
                   Expressions join_cond = {}, std::shared_ptr<const HintInfo> hint = {});
    duckdb::LogicalType data_type() const override { return plan()->schema().data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::struct_type(data_type(), plan()->schema().fields); }
    bool nullable() const override { return true; }
    std::shared_ptr<const PlanExpression<LogicalPlan>> with_new_plan(PlanPtr) const override;
    std::shared_ptr<const SubqueryExpression<LogicalPlan>> with_new_outer_attrs(Expressions) const override;
    std::shared_ptr<const SubqueryExpression<LogicalPlan>> with_new_hint(std::shared_ptr<const HintInfo>) const override;
    std::string node_name() const override { return "LateralSubquery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"exprId", std::to_string(expr_id().id)}}; }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::LATERAL_SUBQUERY}; }
};
} // namespace cspark::catalyst
