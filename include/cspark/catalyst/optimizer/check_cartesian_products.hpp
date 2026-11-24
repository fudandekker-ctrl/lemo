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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <map>

namespace cspark::catalyst {
// C++ transport of QueryCompilationErrors.joinConditionMissingOrTrivialError.
// The legacy condition and its three parameters retain the fixed Spark identity.
class CartesianProductError final : public std::runtime_error {
public:
    explicit CartesianProductError(const Join &);
    const std::string condition = "_LEGACY_ERROR_TEMP_1211";
    const std::map<std::string, std::string> parameters;
};
class CheckCartesianProducts final : public Rule<LogicalPlan>, public PredicateHelper {
public:
    // Query-scoped snapshot of fixed SQLConf.crossJoinEnabled (default true).
    private:
    struct GCArgs { std::string rule_name; std::tuple<bool> fields; };
    friend struct NodeFactory<CheckCartesianProducts>;
    static GCArgs prepare(PlanningOwnerAccess &, bool cross_join_enabled = true) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.CheckCartesianProducts");
        return {std::move(rule_name), {cross_join_enabled}};
    }
public:
    CheckCartesianProducts(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    static bool is_cartesian_product(const Join &);
    Ptr apply(const Ptr &) const override;
private:
    bool cross_join_enabled_value() const { return fields_.get<0>(); }
    PlanningFields<bool> fields_;
};
} // namespace cspark::catalyst
