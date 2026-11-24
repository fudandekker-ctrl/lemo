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
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
namespace cspark::catalyst {
class RewriteLateralSubquery final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string name; std::tuple<typename FieldCodec<DomainJoinRewriteOptions>::Stored> fields; };
    friend struct NodeFactory<RewriteLateralSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, DomainJoinRewriteOptions options) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.RewriteLateralSubquery");
        return {std::move(name), {FieldCodec<DomainJoinRewriteOptions>::store(access, std::move(options))}};
    }
public:
    RewriteLateralSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    DomainJoinRewriteOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<DomainJoinRewriteOptions>::Stored>::read(access, fields_.get<0>()); }
    PlanningFields<typename FieldCodec<DomainJoinRewriteOptions>::Stored> fields_;
};
} // namespace cspark::catalyst
