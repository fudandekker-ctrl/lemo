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
// C++ adaptation of Spark 4.0.1 DynamicPruning.scala, fixed commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/plans/logical/hints.hpp"
namespace lemo::catalyst {
class DynamicPruningSubquery final : public Predicate<UnevaluableExpression<SubqueryExpression<LogicalPlan>>>,
        public DynamicPruningMarker {
    using Base = Predicate<UnevaluableExpression<SubqueryExpression<LogicalPlan>>>;
    using StoredExpressions = typename FieldCodec<Expressions>::Stored;
    struct GCArgs { PreparedBase base; std::tuple<StoredExpressions, std::vector<int32_t>, bool> fields; };
    friend struct NodeFactory<DynamicPruningSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, PlanPtr, Expressions, std::vector<int32_t>, bool,
        ExprId = ExprId::new_expr_id(), std::shared_ptr<const HintInfo> = {});
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, PlanPtr, Expressions, std::vector<int32_t>, bool,
        ExprId, PreparedHint);
public:
    DynamicPruningSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.base)), local_fields_(std::move(args.fields)) {}
    Ptr pruning_key() const { return outer_attrs().at(0); }
    Ptr child() const { return pruning_key(); }
    PlanPtr build_plan() const { return plan(); }
    Expressions build_keys() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredExpressions>::read(access, local_fields_.get<0>());
    }
    const std::vector<int32_t> &broadcast_key_indices() const { return local_fields_.get<1>(); }
    bool only_in_broadcast() const { return local_fields_.get<2>(); }
    bool nullable() const override { return false; }
    bool resolved() const override;
    execution::PlanningBorrow<const PlanExpression<LogicalPlan>> with_new_plan(PlanPtr) const override;
    execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_outer_attrs(Expressions) const override;
    execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_hint(std::shared_ptr<const HintInfo>) const override;
    std::string node_name() const override { return "DynamicPruningSubquery"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"exprId", std::to_string(expr_id().id)}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); local_fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::DYNAMIC_PRUNING_SUBQUERY}; }
private:
    const PlanningFields<StoredExpressions, std::vector<int32_t>, bool> local_fields_;
    mutable std::once_flag resolved_once_;
    mutable bool resolved_ = false;
};
} // namespace lemo::catalyst
