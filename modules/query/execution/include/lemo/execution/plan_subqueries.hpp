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
// Spark 4.0.1 subquery.scala PlanSubqueries, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
namespace lemo::execution {
// Source and aggregate implementation evidence belongs to the native Session.
// A group lives only during this invocation, never across prepare or retry.
class ScalarAggregatePlanner {
public:
    struct Group {
        catalyst::LogicalPlan::Ptr plan;
        std::vector<size_t> members;
    };
    virtual std::vector<Group> merge_scalar_aggregates(const catalyst::LogicalPlan::Children &) const = 0;
protected:
    ~ScalarAggregatePlanner() = default;
};
class PlanSubqueries final : public catalyst::Rule<SparkPlan> {
    struct GCArgs { std::string name; cppgc::Member<const QueryExecutionSession> session; };
    friend struct catalyst::NodeFactory<PlanSubqueries>;
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session) {
        if (!session) throw std::invalid_argument("PlanSubqueries requires its actual Session");
        return {"org.apache.spark.sql.execution.PlanSubqueries", access.member(session)};
    }
public:
    PlanSubqueries(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), session_(args.session) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { Rule<SparkPlan>::Trace(visitor); visitor->Trace(session_); }
private:
    cppgc::Member<const QueryExecutionSession> session_;
};
} // namespace lemo::execution
