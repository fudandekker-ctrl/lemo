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
#include "cspark/catalyst/plans/logical/hints.hpp"
#include "cspark/catalyst/plans/join_types.hpp"
namespace cspark::catalyst {
class ResolveNaturalAndUsingJoin final : public Rule<LogicalPlan> {
public:
    using Resolver = PlanningClosure<bool(const std::string &, const std::string &)>;
private:
    using ResolverStored = typename FieldCodec<Resolver>::Stored;
    struct GCArgs { std::string name; std::tuple<ResolverStored> fields; };
    friend struct NodeFactory<ResolveNaturalAndUsingJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access, Resolver resolver) {
        auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveNaturalAndUsingJoin");
        if (!resolver) throw std::invalid_argument("natural/using join requires a name resolver");
        return {std::move(name), {FieldCodec<Resolver>::store(access, std::move(resolver))}};
    }
public:
    ResolveNaturalAndUsingJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    Ptr common_natural_join_processing(const Ptr &, const Ptr &, const JoinType::Ptr &, const std::vector<std::string> &,
                                       std::optional<Expression::Ptr>, const JoinHint &) const;
    Resolver resolver_value() const { auto access = CurrentAccess::get(); return FieldRead<ResolverStored>::read(access, fields_.get<0>()); }
    PlanningFields<ResolverStored> fields_;
};
} // namespace cspark::catalyst
