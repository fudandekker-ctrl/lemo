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
namespace cspark::catalyst {
class ResolveTimeZone final : public Rule<LogicalPlan> {
public:
    using ZoneProvider = PlanningClosure<std::string()>;
private:
    using StoredProvider = typename FieldCodec<ZoneProvider>::Stored;
    struct GCArgs { std::string rule_name; std::tuple<StoredProvider> fields; };
    friend struct NodeFactory<ResolveTimeZone>;
    static GCArgs prepare(PlanningOwnerAccess &access, ZoneProvider zone) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.ResolveTimeZone");
        if (!zone) throw std::invalid_argument("ResolveTimeZone requires a time zone provider");
        return {std::move(rule_name), {FieldCodec<ZoneProvider>::store(access, zone)}};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, std::string zone) {
        auto provider = ZoneProvider::make(access, std::tuple<std::string>{std::move(zone)},
            [](PlanningOwnerAccess &, const std::tuple<std::string> &values) { return std::get<0>(values); });
        return prepare(access, std::move(provider));
    }
public:
    ResolveTimeZone(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    Expression::Ptr resolve_time_zones(const Expression::Ptr &) const;
private:
    std::optional<Expression::Ptr> transform_time_zone_exprs(const Expression::Ptr &) const;
    ZoneProvider zone_value() const { auto access = CurrentAccess::get(); return FieldRead<StoredProvider>::read(access, fields_.get<0>()); }
    PlanningFields<StoredProvider> fields_;
};
} // namespace cspark::catalyst
