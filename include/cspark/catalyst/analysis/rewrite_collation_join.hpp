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
#include "cspark/catalyst/expressions/collation_key.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class RewriteCollationJoin final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name;std::tuple<cppgc::Member<const CollationJoinBackend>> fields; };
    friend struct NodeFactory<RewriteCollationJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CollationJoinBackend> backend) {
        std::string name="org.apache.spark.sql.catalyst.analysis.RewriteCollationJoin";
        if(!backend)throw std::invalid_argument("missing native collation join backend");
        return {std::move(name),{access.member(backend)}};
    }
public:
    RewriteCollationJoin(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v);fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
private:
    Expression::Ptr process(const Expression::Ptr &) const;
    PlanningBorrow<const CollationJoinBackend> backend() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningFields<cppgc::Member<const CollationJoinBackend>> fields_;
};
} // namespace cspark::catalyst
