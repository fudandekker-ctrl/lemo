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
// Spark 4.0.1 commands.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/collected_plan_result.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
namespace lemo::execution::command {
// Native completed batches replace Scala Row -> CatalystTypeConverter; the
// provider owns actual SQL/metadata execution, not this logical command trait.
// C++ self-type role for commands sharing another concrete Command family.
// This interface owns no plan state or GC root; consumers retain LogicalPlan.
class RunnableCommandRole {
public:
    virtual ~RunnableCommandRole() = default;
    virtual CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const = 0;
    virtual metric::SQLMetricMap metrics(QueryExecutionSession::Ptr) const { return {}; }
};
class RunnableCommand : public catalyst::Command, public RunnableCommandRole {
public:
    catalyst::PlanningChildrenView<const catalyst::LogicalPlan> children() const override {
        return this->member_view(empty_children_.get<0>());
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override = 0;
    metric::SQLMetricMap metrics(QueryExecutionSession::Ptr) const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { catalyst::Command::Trace(visitor); empty_children_.Trace(visitor); }
protected:
    RunnableCommand(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : catalyst::Command(access, std::move(origin)), empty_children_(std::tuple<std::vector<cppgc::Member<const catalyst::LogicalPlan>>>{}) {}
private:
    catalyst::PlanningFields<std::vector<cppgc::Member<const catalyst::LogicalPlan>>> empty_children_;
};
class LeafRunnableCommand : public catalyst::LeafLike<RunnableCommand> {
protected:
    using catalyst::LeafLike<RunnableCommand>::LeafLike;
};
class UnaryRunnableCommand : public catalyst::UnaryLike<RunnableCommand> {
protected:
    using catalyst::UnaryLike<RunnableCommand>::UnaryLike;
};
} // namespace lemo::execution::command
