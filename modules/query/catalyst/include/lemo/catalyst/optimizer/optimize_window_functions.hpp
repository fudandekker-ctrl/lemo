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
// Fixed Spark 4.0.1 Optimizer.scala OptimizeWindowFunctions.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
namespace lemo::catalyst {
class Window;
class OptimizeWindowFunctionsBackend : public execution::PlanningHeapObject {
protected:
    explicit OptimizeWindowFunctionsBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~OptimizeWindowFunctionsBackend() = default;
    // Generic Spark rules keep their source domain; native backends may
    // decline a candidate before installation while preserving full Window.
    virtual bool supports_window_group_limit(const Window &, const Expression::Ptr &) const { return true; }
    virtual std::optional<bool> first_ignore_nulls(const AggregateFunction &) const = 0;
    virtual PlanningBorrow<const NthValue> bind_nth_value(const PlanningBorrow<const NthValue> &) const = 0;
};
class OptimizeWindowFunctions final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const OptimizeWindowFunctionsBackend>> fields; };
    friend struct NodeFactory<OptimizeWindowFunctions>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const OptimizeWindowFunctionsBackend> backend) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.OptimizeWindowFunctions");
        if (!backend) throw std::invalid_argument("OptimizeWindowFunctions requires native window backend");
        return {std::move(rule_name), {access.member(backend)}};
    }
public:
    OptimizeWindowFunctions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const OptimizeWindowFunctionsBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const OptimizeWindowFunctionsBackend>> fields_;
};
} // namespace lemo::catalyst
