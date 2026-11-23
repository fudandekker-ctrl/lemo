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
#include "cspark/catalyst/expressions/plan_expression.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"

namespace cspark::catalyst {
class LogicalPlan;
struct HintInfo;
// The logical plan family supplies resolved(). Concrete subquery kinds retain
// their own output/type/canonicalization contracts and withNew* constructors.
template<class PlanType> class SubqueryExpression : public PlanExpression<PlanType> {
public:
    using PlanPtr = typename PlanExpression<PlanType>::PlanPtr;
    using Expressions = Expression::Children;
    SubqueryExpression(PlanPtr plan, Expressions outer_attrs, ExprId id, Expressions join_cond,
        std::shared_ptr<const HintInfo> hint)
        : plan_(std::move(plan)), outer_attrs_(std::move(outer_attrs)), id_(id), join_cond_(std::move(join_cond)),
          hint_(std::move(hint)), children_(make_children(outer_attrs_, join_cond_)) {
        if (!plan_) throw std::invalid_argument("null subquery plan");
    }
    const PlanPtr &plan() const override { return plan_; }
    ExprId expr_id() const override { return id_; }
    const Expressions &outer_attrs() const { return outer_attrs_; }
    const Expressions &join_cond() const { return join_cond_; }
    const Expressions &children() const override { return children_; }
    bool resolved() const override {
        std::call_once(resolved_once_, [&] { resolved_ = this->children_resolved() && plan_->resolved(); });
        return resolved_;
    }
    AttributeSet references() const override { return AttributeSet::from_expressions(outer_attrs_); }
    bool is_correlated() const { return !outer_attrs_.empty(); }
    // Spark's companion methods search ordinary expression children. The
    // embedded plan is a separate scope and must not be traversed here.
    static bool has_correlated_subquery(const Expression &expression) {
        return expression.exists([](const Expression::Ptr &e) {
            const auto *subquery = dynamic_cast<const SubqueryExpression *>(e.get());
            return subquery && subquery->is_correlated();
        });
    }
    static bool has_in_or_correlated_exists_subquery(const Expression &);
    static bool has_subquery(const Expression &expression) {
        return expression.exists([](const Expression::Ptr &e) {
            return dynamic_cast<const SubqueryExpression *>(e.get()) != nullptr;
        });
    }
    virtual std::shared_ptr<const SubqueryExpression> with_new_outer_attrs(Expressions) const = 0;
    const std::shared_ptr<const HintInfo> &hint() const { return hint_; }
    virtual std::shared_ptr<const SubqueryExpression> with_new_hint(std::shared_ptr<const HintInfo>) const = 0;
private:
    static Expressions make_children(const Expressions &outer, const Expressions &join) {
        auto result = outer;
        result.insert(result.end(), join.begin(), join.end());
        for (const auto &expression : result) if (!expression) throw std::invalid_argument("null subquery child");
        return result;
    }
    const PlanPtr plan_;
    const Expressions outer_attrs_;
    const ExprId id_;
    const Expressions join_cond_;
    const std::shared_ptr<const HintInfo> hint_;
    const Expressions children_;
    mutable std::once_flag resolved_once_;
    mutable bool resolved_ = false;
};
template<> bool SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(const Expression &);
} // namespace cspark::catalyst
