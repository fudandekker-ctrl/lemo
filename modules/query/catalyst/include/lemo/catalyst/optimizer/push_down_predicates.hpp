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
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_join.hpp"
namespace lemo::catalyst {
class PushDownPredicates final : public Rule<LogicalPlan> {
private:
    using Fields = PlanningFields<cppgc::Member<const CombineFilters>, cppgc::Member<const PushPredicateThroughNonJoin>, cppgc::Member<const PushPredicateThroughJoin>>;
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const CombineFilters>, cppgc::Member<const PushPredicateThroughNonJoin>, cppgc::Member<const PushPredicateThroughJoin>> fields; };
    friend struct NodeFactory<PushDownPredicates>;
    static GCArgs prepare(PlanningOwnerAccess &access, CommutativeOptions options = {},
            PlanningBorrow<const CollationJoinBackend> keys = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.PushDownPredicates");
        auto combine = NodeFactory<CombineFilters>::make(access, options);
        auto non_join = NodeFactory<PushPredicateThroughNonJoin>::make(access, options, keys);
        auto join = NodeFactory<PushPredicateThroughJoin>::make(access, options);
        return {std::move(rule_name), {access.member(combine), access.member(non_join), access.member(join)}};
    }
public:
    PushDownPredicates(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const CombineFilters> combine() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningBorrow<const PushPredicateThroughNonJoin> non_join() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningBorrow<const PushPredicateThroughJoin> join() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    Fields fields_;
};
} // namespace lemo::catalyst
