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

// C++ adaptation of Spark 4.0.1 PlanDynamicPruningFilters.scala,
// fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
namespace lemo::execution::dynamicpruning {
class PlanDynamicPruningFilters final : public catalyst::Rule<SparkPlan> {
    using GCArgs = std::tuple<cppgc::Member<const QueryExecutionSession>,
        cppgc::Member<const adaptive::AdaptiveExecutionContext>, bool>;
    friend struct catalyst::NodeFactory<PlanDynamicPruningFilters>;
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
            bool prepare_native_independent = false, adaptive::AdaptiveExecutionContext::Ptr context = {}) {
        if (!session || (context && context->session() != session))
            throw std::invalid_argument("DPP requires its actual Session");
        return {access.member(session), access.member(context), prepare_native_independent};
    }
public:
    PlanDynamicPruningFilters(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.dynamicpruning.PlanDynamicPruningFilters"), session_(std::get<0>(args)), context_(std::get<1>(args)), prepare_native_independent_(std::get<2>(args)) {}
    sql::internal::SQLConf::Ptr conf() const override;
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); visitor->Trace(session_); visitor->Trace(context_); }
private:
    QueryExecutionSession::Ptr session() const { return catalyst::CurrentAccess::get().local(session_); }
    cppgc::Member<const QueryExecutionSession> session_;
    cppgc::Member<const adaptive::AdaptiveExecutionContext> context_;
    bool prepare_native_independent_;
};
} // namespace lemo::execution::dynamicpruning
