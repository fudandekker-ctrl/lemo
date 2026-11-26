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
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/expressions/function_table_subquery_argument_expression.hpp"
namespace lemo::catalyst {
// Source Analyzer.ResolveFunctions traversal and command/TVF routing;
// FunctionResolution owns scalar function routing and validation.
class ResolveFunctions final : public Rule<LogicalPlan> {
public:
private:
    using BindStruct = FunctionTableSubqueryArgumentExpression::BindStruct;
    using StoredBindStruct = FieldCodec<BindStruct>::Stored;
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const FunctionResolution>, StoredBindStruct> fields; };
    friend struct NodeFactory<ResolveFunctions>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const FunctionResolution> functions, BindStruct bind_struct = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveFunctions");
        if (!functions) throw std::invalid_argument("null ResolveFunctions dependency");
        return {std::move(name), {access.member(functions), FieldCodec<BindStruct>::store(access, bind_struct)}};
    }
public:
    ResolveFunctions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const FunctionResolution> function_resolution() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    BindStruct bind_struct() const { auto access = CurrentAccess::get(); return FieldRead<StoredBindStruct>::read(access, fields_.get<1>()); }
    PlanningFields<cppgc::Member<const FunctionResolution>, StoredBindStruct> fields_;
};
} // namespace lemo::catalyst
