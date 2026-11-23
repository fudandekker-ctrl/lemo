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
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
struct InferFiltersFromGenerateOptions {
    using ComparisonBinder = std::function<std::shared_ptr<const BinaryComparison>(std::shared_ptr<const BinaryComparison>)>;
    ConstraintOptions constraints;
    CommutativeOptions conjunction;
    AliasProjectionOptions projection;
    bool legacy_size_of_null = false;
    ComparisonBinder bind_comparison;
};
class InferFiltersFromGenerate final : public Rule<LogicalPlan> {
public:
    explicit InferFiltersFromGenerate(InferFiltersFromGenerateOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.InferFiltersFromGenerate"), options_(std::move(options)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool can_infer_filters(const Generator &);
    const InferFiltersFromGenerateOptions options_;
};
} // namespace cspark::catalyst
