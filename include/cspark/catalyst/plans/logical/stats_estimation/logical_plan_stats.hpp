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
#include <limits>
#include "cspark/catalyst/plans/logical/statistics.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_distinct_keys.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"

namespace cspark::catalyst {
// Query configuration snapshot at the call boundary, matching RuleExecutor's
// configuration adaptation. A cache hit deliberately ignores a new snapshot.
struct StatisticsOptions {
    bool cbo_enabled = false;
    bool testing = false;
    bool local_relation_row_count_in_tests = false;
    DistinctKeyOptions distinct_keys;
    ConstantEvaluator constant_evaluator;
    int64_t default_size_in_bytes = std::numeric_limits<int64_t>::max();
    // SQLConf.scala:3028-3046; immutable query snapshot, not estimator policy.
    bool histogram_enabled = false;
    int32_t histogram_num_bins = 254;
};
template<class PlanType> class BasicStatsPlanVisitor;
template<class PlanType> class SizeInBytesOnlyStatsPlanVisitor;

// Scala's self: LogicalPlan is expressed with the same plan-family CRTP used
// by QueryPlan/AnalysisHelper. Visitor definitions belong to the logical-node
// module; this trait does not provide a substitute estimation policy.
template<class PlanType> class LogicalPlanStats {
public:
    virtual ~LogicalPlanStats() = default;
    virtual Statistics stats(const StatisticsOptions &options) const {
        if (!stats_cache_) {
            const auto &self = static_cast<const PlanType &>(*this);
            if (options.cbo_enabled) stats_cache_ = BasicStatsPlanVisitor<PlanType>::visit(self, options);
            else stats_cache_ = SizeInBytesOnlyStatsPlanVisitor<PlanType>::visit(self, options);
        }
        return *stats_cache_;
    }
    virtual void invalidate_stats_cache() const final {
        stats_cache_.reset();
        for (const auto &child : static_cast<const PlanType &>(*this).children()) child->invalidate_stats_cache();
    }
protected:
    mutable std::optional<Statistics> stats_cache_;
};
} // namespace cspark::catalyst
