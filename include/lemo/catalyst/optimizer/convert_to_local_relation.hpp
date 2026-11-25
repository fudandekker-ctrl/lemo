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
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::catalyst {
class ConvertToLocalRelation final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const LocalRelationEvaluator>, bool> fields; };
    friend struct NodeFactory<ConvertToLocalRelation>;
    // Source behavior is the default. Hosts may decline a materialized result
    // family while retaining the original legal computation as its fallback.
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const LocalRelationEvaluator> evaluator,
            bool materialize_nonempty_zero_column_relations = true) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation");
        if (!evaluator) throw std::invalid_argument("LocalRelation conversion requires native evaluator");
        return {std::move(rule_name), {access.member(evaluator), materialize_nonempty_zero_column_relations}};
    }
public:
    ConvertToLocalRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    static bool has_unevaluable_expr(const Expression::Ptr &);
    PlanningBorrow<const LocalRelationEvaluator> evaluator() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool materialize_nonempty_zero_column_relations() const { return fields_.get<1>(); }
    PlanningFields<cppgc::Member<const LocalRelationEvaluator>, bool> fields_;
};
} // namespace lemo::catalyst
