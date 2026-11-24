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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"

namespace cspark::catalyst {
class SimplifyExtractValueOps final : public Rule<LogicalPlan> {
public:
    // Backend proof of map key validation and equality compatibility only.
    // Matching, traversal, discarded-value and repeated-key policy stay here.
    using EqualityFactory = PlanningClosure<PlanningBorrow<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)>;
    using MapKeyProof = PlanningClosure<bool(const CreateMap &, const Expression::Ptr &)>;
private:
    struct GCArgs { std::string rule_name; std::tuple<typename FieldCodec<EqualityFactory>::Stored, typename FieldCodec<MapKeyProof>::Stored> fields; };
    friend struct NodeFactory<SimplifyExtractValueOps>;
    static GCArgs prepare(PlanningOwnerAccess &access, EqualityFactory equality = {}, MapKeyProof map_keys = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.SimplifyExtractValueOps");
        return {std::move(rule_name), {FieldCodec<EqualityFactory>::store(access, equality), FieldCodec<MapKeyProof>::store(access, map_keys)}};
    }
public:
    SimplifyExtractValueOps(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    static bool discardable(const Expression::Ptr &);
    static bool others_discardable(const Expression::Children &, std::optional<size_t> keep = {});
    std::optional<Expression::Ptr> simplify(const Expression::Ptr &) const;

private:
    EqualityFactory equality_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<EqualityFactory>::Stored>::read(access, fields_.get<0>()); }
    MapKeyProof map_keys_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<MapKeyProof>::Stored>::read(access, fields_.get<1>()); }
    PlanningFields<typename FieldCodec<EqualityFactory>::Stored, typename FieldCodec<MapKeyProof>::Stored> fields_;
};
} // namespace cspark::catalyst
