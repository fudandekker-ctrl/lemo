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
#include "cspark/catalyst/expressions/higher_order_functions.hpp"

namespace cspark::catalyst {
class ResolveLambdaVariables final : public Rule<LogicalPlan> {
public:
    struct Options {
        bool case_sensitive = false;
        bool allow_subqueries = false;
    };
private:
    struct GCArgs { std::string name; std::tuple<bool, bool> fields; };
    friend struct NodeFactory<ResolveLambdaVariables>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare(access, Options{}); }
    static GCArgs prepare(PlanningOwnerAccess &, Options options) {
        return {"org.apache.spark.sql.catalyst.analysis.ResolveLambdaVariables", {options.case_sensitive, options.allow_subqueries}};
    }
public:
    ResolveLambdaVariables(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    using LambdaMap = std::map<std::string, PlanningBorrow<const NamedExpression>>;
    Expression::Ptr resolve(const Expression::Ptr &, const LambdaMap &) const;
    PlanningBorrow<const LambdaFunction> create_lambda(const Expression::Ptr &, const HigherOrderFunction::ArgumentTypes &) const;
    std::string canonicalize(const std::string &) const;
    void check_subqueries(const Expression::Ptr &) const;
    Options options() const { return {fields_.get<0>(), fields_.get<1>()}; }
    PlanningFields<bool, bool> fields_;
};
} // namespace cspark::catalyst
