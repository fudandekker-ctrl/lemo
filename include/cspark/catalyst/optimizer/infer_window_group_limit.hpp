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
    explicit InferWindowGroupLimit(InferWindowGroupLimitOptions options = {});
    std::optional<int32_t> extract_limits(const Expression::Ptr &, const AttributePtr &) const;
    Ptr apply(const Ptr &) const override;
private:
    static bool is_expanding_window(const NamedExpression::Ptr &);
    static bool supports(const Expression::Ptr &);
    const InferWindowGroupLimitOptions options_;
};
} // namespace cspark::catalyst
