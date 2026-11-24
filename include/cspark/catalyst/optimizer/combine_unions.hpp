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
#include "cspark/catalyst/optimizer/collapse_project.hpp"
namespace cspark::catalyst {
class CombineUnions final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const CollapseProject>> fields; };
    friend struct NodeFactory<CombineUnions>;
    static GCArgs prepare(PlanningOwnerAccess &access, CollapseProjectOptions options = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.CombineUnions");
        auto collapse = NodeFactory<CollapseProject>::make(access, std::move(options));
        return {std::move(rule_name), {access.member(collapse)}};
    }
public:
    CombineUnions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const Union> flatten_union(const PlanningBorrow<const Union> &, bool flatten_distinct) const;
    PlanningBorrow<const CollapseProject> collapse() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const CollapseProject>> fields_;
};
} // namespace cspark::catalyst
