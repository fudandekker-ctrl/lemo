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
#include "cspark/catalyst/analysis/parameter.hpp"
#include "cspark/catalyst/analysis/parameterized_query.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class MoveParameterizedQueriesDown final : public Rule<LogicalPlan> {
public:
    private:
    struct GCArgs { std::string rule_name; };
    friend struct NodeFactory<MoveParameterizedQueriesDown>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.analysis.MoveParameterizedQueriesDown"}; }
public:
    MoveParameterizedQueriesDown(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &) const override;
};
class BindParameters final : public Rule<LogicalPlan> {
public:
    private:
    struct GCArgs { std::string rule_name; };
    friend struct NodeFactory<BindParameters>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.analysis.BindParameters"}; }
public:
    BindParameters(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &) const override;
};
} // namespace cspark::catalyst
