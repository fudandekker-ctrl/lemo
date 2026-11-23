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
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/in_set.hpp"

namespace cspark::catalyst {
class OptimizeIn final : public Rule<LogicalPlan> {
public:
    // Query-scoped native preparation only. The rule owns all rewrite policy;
    // callbacks must retain the exact proposed operands/set/configuration.
    struct Bindings {
        std::function<std::shared_ptr<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)> equality;
        std::function<std::shared_ptr<const In>(const std::shared_ptr<const In> &)> in;
        std::function<std::shared_ptr<const InSet>(const std::shared_ptr<const InSet> &)> in_set;
    };
    explicit OptimizeIn(int32_t conversion_threshold = 10, Bindings bindings = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.OptimizeIn"),
          conversion_threshold_(conversion_threshold), bindings_(std::move(bindings)) {}
    Ptr apply(const Ptr &) const override;
private:
    std::optional<Expression::Ptr> optimize(const Expression::Ptr &) const;
    const int32_t conversion_threshold_;
    const Bindings bindings_;
};
} // namespace cspark::catalyst
