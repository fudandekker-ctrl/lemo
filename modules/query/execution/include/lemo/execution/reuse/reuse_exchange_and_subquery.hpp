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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::execution::reuse {
class ReuseExchangeAndSubquery final : public catalyst::Rule<SparkPlan> {
    struct GCArgs { std::string name; std::tuple<bool, bool, bool> fields; };
    friend struct catalyst::NodeFactory<ReuseExchangeAndSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &, bool exchange_enabled = true, bool subquery_enabled = true, bool native_hash_only = false) {
        return {"org.apache.spark.sql.execution.reuse.ReuseExchangeAndSubquery", {exchange_enabled, subquery_enabled, native_hash_only}};
    }
public:
    inline static const catalyst::TreeNodeTag<bool> NATIVE_BROADCAST_OCCURRENCE{"native_broadcast_occurrence"};
    inline static const catalyst::TreeNodeTag<bool> NATIVE_SHUFFLE_OCCURRENCE{"native_shuffle_occurrence"};
    inline static const catalyst::TreeNodeTag<bool> NATIVE_GROUPED_JOIN_OCCURRENCE{"native_grouped_join_occurrence"};
    ReuseExchangeAndSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<SparkPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    Ptr reuse_native_join_subplans(const Ptr &, bool grouped_only = false) const;
private:
    bool exchange_reuse_enabled() const { return fields_.get<0>(); }
    bool subquery_reuse_enabled() const { return fields_.get<1>(); }
    catalyst::PlanningFields<bool, bool, bool> fields_;
};
} // namespace lemo::execution::reuse
