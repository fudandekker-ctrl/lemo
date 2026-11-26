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
// Spark 4.0.1 V2CommandExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/collected_plan_result.hpp"
namespace lemo::execution::datasources::v2 {
class V2CommandExec : public SparkPlan {
public:
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    CollectedPlanResult::Ptr execute_collect() const override;
    CollectedPlanResult::Ptr execute_take(int32_t) const override;
    CollectedPlanResult::Ptr execute_tail(int32_t) const override;
    CollectedPlanResult::IteratorPtr execute_to_iterator() const override;
    QueryExecutionSession::Ptr session() const { return catalyst::CurrentAccess::get().local(session_); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlan::Trace(visitor); visitor->Trace(session_); visitor->Trace(result_); }
protected:
    using PreparedSession = cppgc::Member<const QueryExecutionSession>;
    static PreparedSession prepare_session(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session) {
        if (!session) throw std::invalid_argument("V2 command requires its actual Session");
        return access.member(session);
    }
    V2CommandExec(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedSession session) noexcept
        : SparkPlan(access, std::move(origin)), session_(session) {}
    virtual CollectedPlanResult::Ptr run() const = 0;
    // The source encoder's row role is one immutable native row supplied by
    // DuckDB. Validate its exact schema; never build a second value/serde layer.
    CollectedPlanResult::Ptr to_catalyst_row(CollectedPlanResult::Ptr) const;
    PlanningRDD::Ptr do_execute() const final;
private:
    CollectedPlanResult::Ptr result() const;
    cppgc::Member<const QueryExecutionSession> session_;
    mutable cppgc::Member<const CollectedPlanResult> result_;
    mutable std::recursive_mutex result_mutex_;
};
class LeafV2CommandExec : public catalyst::LeafLike<V2CommandExec> {
protected:
    using catalyst::LeafLike<V2CommandExec>::LeafLike;
};
} // namespace lemo::execution::datasources::v2
