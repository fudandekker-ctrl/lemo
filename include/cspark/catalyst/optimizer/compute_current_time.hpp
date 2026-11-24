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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class CurrentTimeSnapshot : public execution::PlanningHeapObject {
protected:
    explicit CurrentTimeSnapshot(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~CurrentTimeSnapshot() = default;
    virtual duckdb::Value timestamp() const = 0;
    virtual duckdb::Value timezone() const = 0;
    virtual duckdb::Value date(const std::string &) const = 0;
    virtual duckdb::Value local_timestamp(const std::string &) const = 0;
};
class CurrentTimeProvider : public execution::PlanningHeapObject {
protected:
    explicit CurrentTimeProvider(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~CurrentTimeProvider() = default;
    virtual PlanningBorrow<const CurrentTimeSnapshot> capture() const = 0;
};
class ComputeCurrentTime final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const CurrentTimeProvider>> fields; };
    friend struct NodeFactory<ComputeCurrentTime>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CurrentTimeProvider> provider) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime");
        if (!provider) throw std::invalid_argument("current time requires native provider");
        return {std::move(rule_name), {access.member(provider)}};
    }
public:
    ComputeCurrentTime(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const CurrentTimeProvider> provider() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const CurrentTimeProvider>> fields_;
};
} // namespace cspark::catalyst
