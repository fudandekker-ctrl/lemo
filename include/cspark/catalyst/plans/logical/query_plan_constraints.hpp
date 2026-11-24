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
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include <mutex>

namespace cspark::catalyst {
class EqualNullSafe;
struct ConstraintOptions {
    using EqualityFactory = PlanningClosure<PlanningBorrow<const EqualNullSafe>(const Expression::Ptr &, const Expression::Ptr &)>;
    bool constraint_propagation_enabled = true;
    // A query-scoped semantic service, consumed synchronously during lazy
    // inference. Only resulting descriptions are retained in the plan cache.
    EqualityFactory null_safe_equality;
};
class ConstraintHelper {
public:
    static ExpressionSet infer_additional_constraints(const ExpressionSet &);
    static ExpressionSet construct_is_not_null_constraints(const ExpressionSet &, const std::vector<AttributePtr> &output);
};
// Scala self: LogicalPlan follows the same CRTP composition as stats and keys.
// The first successful read captures the query option snapshot; a failed lazy
// computation is retryable. This is not a second LogicalPlan representation.
template<class PlanType> class QueryPlanConstraints : public ConstraintHelper {
public:
    virtual ~QueryPlanConstraints() = default;
    virtual ExpressionSet constraints(const ConstraintOptions &options) const {
        auto access = CurrentAccess::get();
        auto &slot = fields_.template get<1>();
        if (!slot) {
            ExpressionSet next;
            if (options.constraint_propagation_enabled) {
                const auto valid = valid_constraints(options);
                const auto additional = infer_additional_constraints(valid);
                const auto &self = static_cast<const PlanType &>(*this);
                const auto not_null = construct_is_not_null_constraints(valid, self.output());
                const auto output = self.output_set();
                next = valid.concat(additional.iterator()).concat(not_null.iterator()).filter([&](const Expression::Ptr &expression) {
                    const auto references = expression->references();
                    return !references.empty() && references.subset_of(output) && expression->deterministic();
                });
            }
            if (!slot) slot.emplace(FieldCodec<ExpressionSet>::store(access, std::move(next)));
        }
        return FieldRead<ExpressionSetStored>::read(access, *slot);
    }
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
protected:
    QueryPlanConstraints() noexcept : fields_(std::tuple<std::optional<ExpressionSetStored>, std::optional<ExpressionSetStored>>{}) {}
    ExpressionSet valid_constraints(const ConstraintOptions &options) const {
        auto access = CurrentAccess::get();
        auto &slot = fields_.template get<0>();
        if (!slot) { auto next = compute_valid_constraints(options); if (!slot) slot.emplace(FieldCodec<ExpressionSet>::store(access, std::move(next))); }
        return FieldRead<ExpressionSetStored>::read(access, *slot);
    }
    virtual ExpressionSet compute_valid_constraints(const ConstraintOptions &) const { return {}; }
private:
    mutable PlanningFields<std::optional<ExpressionSetStored>, std::optional<ExpressionSetStored>> fields_;

};
} // namespace cspark::catalyst
