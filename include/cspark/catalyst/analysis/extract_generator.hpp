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
#include "cspark/catalyst/expressions/alias_helper.hpp"
namespace cspark::catalyst {
class ExtractGenerator final : public Rule<LogicalPlan>, private AliasHelper {
private:
    struct GCArgs { std::string rule_name; std::tuple<size_t> fields; };
    friend struct NodeFactory<ExtractGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &, size_t max_to_string_fields = 25) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ExtractGenerator");
        return {std::move(rule_name), {max_to_string_fields}};
    }
public:
    ExtractGenerator(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    static bool has_generator(const Expression::Ptr &);
private:
    static bool has_nested_generator(const LogicalPlan::Named &);
private:
    size_t max_to_string_fields_value() const { return fields_.get<0>(); }
    PlanningFields<size_t> fields_;
};
} // namespace cspark::catalyst
