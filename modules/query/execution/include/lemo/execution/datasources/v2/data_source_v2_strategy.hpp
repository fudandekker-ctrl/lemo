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
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::execution::datasources::v2 {
// Fixed DataSourceV2Strategy.scala:144-156,689-701, ordinary batch ScanRelation.
// No LocalScan/V1/stream/write branches or fallback reader are installed here.
class DataSourceV2Strategy final : public SparkStrategy {
    struct GCArgs { std::tuple<cppgc::Member<const catalyst::PhysicalOperation>> fields; };
    friend struct catalyst::NodeFactory<DataSourceV2Strategy>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CollapseProjectOptions options = {}) {
        auto operation = catalyst::NodeFactory<catalyst::PhysicalOperation>::make(access, std::move(options));
        return {{access.member(operation)}};
    }
public:
    DataSourceV2Strategy(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), fields_(std::move(args.fields)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    static catalyst::connector::filter::Predicate::Ptr translate_filter_v2(catalyst::Expression::Ptr);
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v); fields_.Trace(v); }
private:
    PlanningBorrow<const catalyst::PhysicalOperation> operation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::PlanningFields<cppgc::Member<const catalyst::PhysicalOperation>> fields_;
};
} // namespace lemo::execution::datasources::v2
