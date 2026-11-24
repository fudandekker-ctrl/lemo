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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/expr_id.hpp"

namespace cspark::catalyst {
// Scala's PlanExpression[_] erases the concrete subtype of a plan family.
// Keep that traversal contract while retaining checked typed public access.
class PlanExpressionNode : public cppgc::GarbageCollectedMixin {
public:
    virtual ~PlanExpressionNode() = default;
    void Trace(cppgc::Visitor *) const override {}
    virtual AnyTreeNode::AnyPtr plan_node() const = 0;
    virtual Expression::Ptr with_new_plan_node(AnyTreeNode::AnyPtr) const = 0;
};
// PlanType is a whole plan family (LogicalPlan or PhysicalPlan), not a concrete
// operator. Plan references are not ordinary Expression children.
template<class PlanType> class PlanExpression : public Expression, public PlanExpressionNode {
public:
    using PlanPtr = PlanningBorrow<const PlanType>;
    void Trace(cppgc::Visitor *visitor) const override { Expression::Trace(visitor); PlanExpressionNode::Trace(visitor); }
    AnyTreeNode::AnyPtr plan_node() const final { return plan(); }
    Expression::Ptr with_new_plan_node(AnyTreeNode::AnyPtr node) const final {
        auto access = execution::CurrentAccess::get();
        auto typed = access.template cast<const PlanType>(node);
        if (!typed) throw std::invalid_argument("PlanExpression replacement has incompatible plan type");
        return with_new_plan(std::move(typed));
    }
    virtual ExprId expr_id() const = 0;
    virtual PlanPtr plan() const = 0;
    virtual PlanningBorrow<const PlanExpression> with_new_plan(PlanPtr) const = 0;
    bool deterministic() const override {
        std::call_once(deterministic_once_, [&] { deterministic_ = Expression::deterministic() && plan()->deterministic(); });
        return deterministic_;
    }
protected:
    PlanExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Expression(access, std::move(origin)) {}
    std::vector<TreePattern> node_patterns() const final {
        auto patterns = node_patterns_internal();
        patterns.insert(patterns.begin(), TreePattern::PLAN_EXPRESSION);
        return patterns;
    }
    virtual std::vector<TreePattern> node_patterns_internal() const { return {}; }
    TreePatternBits compute_pattern_bits() const override {
        auto bits = Expression::compute_pattern_bits();
        bits.merge(plan()->tree_pattern_bits());
        return bits;
    }
private:
    mutable std::once_flag deterministic_once_;
    mutable bool deterministic_ = false;
};
} // namespace cspark::catalyst
