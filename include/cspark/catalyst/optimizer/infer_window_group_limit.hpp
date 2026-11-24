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
// Fixed Spark 4.0.1 InferWindowGroupLimit.scala, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>
namespace cspark::catalyst {
struct InferWindowGroupLimitOptions {
    int32_t threshold = 1000;
    int32_t top_k_sort_fallback_threshold = std::numeric_limits<int32_t>::max() - 15;
};
class InferWindowGroupLimit final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string rule_name; std::tuple<int32_t, int32_t> fields; };
    friend struct NodeFactory<InferWindowGroupLimit>;
    static GCArgs prepare(PlanningOwnerAccess &, InferWindowGroupLimitOptions = {});
public:
    InferWindowGroupLimit(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    std::optional<int32_t> extract_limits(const Expression::Ptr &, const AttributePtr &) const;
    Ptr apply(const Ptr &) const override;
private:
    static bool is_expanding_window(const NamedExpression::Ptr &);
    static bool supports(const Expression::Ptr &);
    InferWindowGroupLimitOptions options_value() const { return {fields_.get<0>(), fields_.get<1>()}; }
    PlanningFields<int32_t, int32_t> fields_;
};
} // namespace cspark::catalyst
