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
// The two ordered rule slots are implemented with native collation semantics.
// There is no implicit no-op provider when native rules are unavailable.
class CollationRulesRunner {
public:
    using NativeRule = std::shared_ptr<const Rule<LogicalPlan>>;
    CollationRulesRunner(NativeRule apply_default_collation, NativeRule collation_type_casts)
        : default_collation_(std::move(apply_default_collation)), type_casts_(std::move(collation_type_casts)) {
        if (!default_collation_ || !type_casts_) throw std::invalid_argument("missing native collation rule");
    }
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &plan) const {
        if (!plan) throw std::invalid_argument("null collation rules plan");
        auto first = default_collation_->apply(plan);
        if (!first) throw std::logic_error("native default collation rule returned null");
        auto second = type_casts_->apply(first);
        if (!second) throw std::logic_error("native collation cast rule returned null");
        return second;
    }
private:
    const NativeRule default_collation_, type_casts_;
};
} // namespace cspark::catalyst
