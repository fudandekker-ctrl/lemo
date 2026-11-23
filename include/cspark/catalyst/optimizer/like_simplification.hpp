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
#include "cspark/catalyst/expressions/regexp_expressions.hpp"
#include "cspark/catalyst/expressions/string_expressions.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include <functional>
#include <stdexcept>

namespace cspark::catalyst {
class UnsupportedLikeSimplificationPath : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Query-owned native collaborators. No caller-supplied replacement rules,
// evaluator, type table or row matching implementation lives in Catalyst.
struct LikeSimplificationBindings {
    std::function<void(const Expression::Ptr &)> validate_source;
    std::function<std::shared_ptr<const StringPredicate>(const std::shared_ptr<const StringPredicate> &)> bind_string_predicate;
    std::function<std::shared_ptr<const Length>(const std::shared_ptr<const Length> &)> bind_length;
    std::function<std::shared_ptr<const BinaryComparison>(const std::shared_ptr<const BinaryComparison> &)> bind_comparison;
    std::function<std::shared_ptr<const MultiLikeBase>(const std::shared_ptr<const MultiLikeBase> &)> bind_multi;
};
class LikeSimplification final : public Rule<LogicalPlan>, public PredicateHelper {
public:
    explicit LikeSimplification(LikeSimplificationBindings bindings = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.LikeSimplification"), bindings_(std::move(bindings)) {}
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &) const override;
private:
    const LikeSimplificationBindings bindings_;
};
} // namespace cspark::catalyst
