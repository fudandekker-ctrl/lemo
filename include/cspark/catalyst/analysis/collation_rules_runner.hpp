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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"

namespace cspark::catalyst {
// The two ordered rule slots are implemented with native collation semantics.
// There is no implicit no-op provider when native rules are unavailable.
class CollationRulesRunner : public execution::PlanningHeapObject {
public:
    using NativeRule = PlanningBorrow<const Rule<LogicalPlan>>;
private:
    struct GCArgs { std::tuple<cppgc::Member<const Rule<LogicalPlan>>, cppgc::Member<const Rule<LogicalPlan>>> fields; };
    friend struct NodeFactory<CollationRulesRunner>;
    static GCArgs prepare(PlanningOwnerAccess &access, NativeRule default_collation, NativeRule type_casts) {
        if (!default_collation || !type_casts) throw std::invalid_argument("missing native collation rule");
        return {{access.member(default_collation), access.member(type_casts)}};
    }
public:
    CollationRulesRunner(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &plan) const {
        if (!plan) throw std::invalid_argument("null collation rules plan");
        auto first = default_collation()->apply(plan);
        if (!first) throw std::logic_error("native default collation rule returned null");
        auto second = type_casts()->apply(first);
        if (!second) throw std::logic_error("native collation cast rule returned null");
        return second;
    }
private:
    NativeRule default_collation() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    NativeRule type_casts() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningFields<cppgc::Member<const Rule<LogicalPlan>>, cppgc::Member<const Rule<LogicalPlan>>> fields_;
};
} // namespace cspark::catalyst
