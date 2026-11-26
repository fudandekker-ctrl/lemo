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
// Spark 4.0.1 PlanAdaptiveSubqueries.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include <map>

namespace lemo::execution::adaptive {
class PlanAdaptiveSubqueries final : public catalyst::Rule<SparkPlan> {
public:
    using SubqueryMap = std::map<int64_t, SparkPlan::Ptr>;
private:
    using StoredMap = std::vector<std::pair<int64_t, cppgc::Member<const SparkPlan>>>;
    struct GCArgs {
        std::tuple<StoredMap, cppgc::Member<const QueryExecutionSession>> fields;
    };
    friend struct catalyst::NodeFactory<PlanAdaptiveSubqueries>;
    static GCArgs prepare(PlanningOwnerAccess &, SubqueryMap, QueryExecutionSession::Ptr);
public:
    PlanAdaptiveSubqueries(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.adaptive.PlanAdaptiveSubqueries"),
          fields_(std::move(args.fields)) {}
    Ptr apply(const Ptr &) const override;
    SubqueryMap subquery_map() const;
    void Trace(cppgc::Visitor *visitor) const override {
        Rule<SparkPlan>::Trace(visitor); fields_.Trace(visitor);
    }
private:
    SparkPlan::Ptr subquery(int64_t) const;
    QueryExecutionSession::Ptr session() const {
        return catalyst::CurrentAccess::get().local(fields_.get<1>());
    }
    catalyst::PlanningFields<StoredMap, cppgc::Member<const QueryExecutionSession>> fields_;
};
} // namespace lemo::execution::adaptive
