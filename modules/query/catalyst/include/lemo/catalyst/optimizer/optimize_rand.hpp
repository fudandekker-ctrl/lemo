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
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
namespace lemo::catalyst {
class Rand;
class OptimizeRand final : public Rule<LogicalPlan> {
public:
    // Proves the selected native seeded implementation's [0,1) range and
    // that eliminating this occurrence preserves error/state obligations.
    using Qualification = PlanningClosure<bool(const Rand &)>;
private:
    using Stored = typename FieldCodec<Qualification>::Stored;
    struct GCArgs { std::string name; std::tuple<Stored> fields; };
    friend struct NodeFactory<OptimizeRand>;
    static GCArgs prepare(PlanningOwnerAccess &access, Qualification qualification = {}) {
        return {"org.apache.spark.sql.catalyst.optimizer.OptimizeRand",
            {FieldCodec<Qualification>::store(access, std::move(qualification))}};
    }
public:
    OptimizeRand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule<LogicalPlan>::Trace(v); fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
private:
    static PlanningBorrow<const BinaryComparison> swap_comparison(const PlanningBorrow<const BinaryComparison> &);
    static Expression::Ptr eliminate_rand(const PlanningBorrow<const BinaryComparison> &);
    Qualification qualification() const { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<0>()); }
    PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst
