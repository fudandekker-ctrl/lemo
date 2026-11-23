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
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
namespace cspark::catalyst {
struct RewriteDistinctAggregateBindings {
    using Function = std::shared_ptr<const AggregateFunction>;
    std::function<Function(const Expression::Ptr &)> max;
    std::function<Function(const Expression::Ptr &, bool ignore_nulls)> first;
    std::function<std::shared_ptr<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)> equality;
};
class RewriteDistinctAggregates final : public Rule<LogicalPlan> {
public:
    explicit RewriteDistinctAggregates(RewriteDistinctAggregateBindings bindings = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.RewriteDistinctAggregates"), bindings_(std::move(bindings)) {}
    Ptr apply(const Ptr &) const override;
    std::shared_ptr<const Aggregate> rewrite(const std::shared_ptr<const Aggregate> &) const;
private:
    Expression::Ptr equality(const Expression::Ptr &, const Expression::Ptr &) const;
    std::shared_ptr<const AggregateFunction> max(const Expression::Ptr &) const;
    std::shared_ptr<const AggregateFunction> first(const Expression::Ptr &) const;
    const RewriteDistinctAggregateBindings bindings_;
};
} // namespace cspark::catalyst
