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

namespace cspark::catalyst {
class TypeCoercionRule : public Rule<LogicalPlan> {
public:
    using Rule<LogicalPlan>::Rule;
    virtual Expression::Rule transform() const = 0;
    Ptr apply(const Ptr &) const override;
private:
    static Ptr propagate_types(const Ptr &);
};
class CombinedTypeCoercionRule : public TypeCoercionRule {
public:
    using Rules = std::vector<std::shared_ptr<const TypeCoercionRule>>;
    explicit CombinedTypeCoercionRule(Rules rules,
        std::string canonical_name = "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CombinedTypeCoercionRule",
        bool testing_rules = false);
    Expression::Rule transform() const override;
private:
    const Rules rules_;
};
// AnsiTypeCoercion.scala:249. Separate source identity keeps ANSI/default
// traversal-pruning facts independent on the same immutable logical plan.
class AnsiCombinedTypeCoercionRule final : public CombinedTypeCoercionRule {
public:
    explicit AnsiCombinedTypeCoercionRule(Rules rules, bool testing_rules = false)
        : CombinedTypeCoercionRule(std::move(rules),
              "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$AnsiCombinedTypeCoercionRule", testing_rules) {}
};
} // namespace cspark::catalyst
