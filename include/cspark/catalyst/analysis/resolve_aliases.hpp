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
#include "cspark/catalyst/analysis/collation_rules_runner.hpp"

namespace cspark::catalyst {
class ResolveAliases final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const CollationRulesRunner>, bool> fields; };
    friend struct NodeFactory<ResolveAliases>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CollationRulesRunner> collation, bool run_collation = true) {
        auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveAliases");
        if (run_collation && !collation) throw std::invalid_argument("ResolveAliases requires native collation rules when enabled");
        return {std::move(name), {access.member(collation), run_collation}};
    }
public:
    ResolveAliases(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    std::optional<Ptr> apply_locally(const Ptr &) const;
    PlanningBorrow<const CollationRulesRunner> collation() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool run_collation() const { return fields_.get<1>(); }
    PlanningFields<cppgc::Member<const CollationRulesRunner>, bool> fields_;
};
} // namespace cspark::catalyst
