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
#include "lemo/execution/aggregate/base_aggregate_exec.hpp"
namespace lemo::execution { class SparkPlannerBackend; }
namespace lemo::execution::aggregate {
// Named arguments for the unchanged source aggregate-node constructor fields.
// This is a planner call, not a new plan node, task protocol or data layout.
struct AggregateExecRequest {
    std::optional<SparkPlan::Expressions> required_child_distribution_expressions;
    bool is_streaming = false;
    std::optional<int32_t> num_shuffle_partitions;
    BaseAggregateExec<>::NamedList grouping_expressions;
    BaseAggregateExec<>::AggregateList aggregate_expressions;
    SparkPlan::Attributes aggregate_attributes;
    int32_t initial_input_buffer_offset = 0;
    BaseAggregateExec<>::NamedList result_expressions;
    SparkPlan::Ptr child;
};
class AggUtils {
public:
    using NamedList = BaseAggregateExec<>::NamedList;
    using AggregateList = BaseAggregateExec<>::AggregateList;
    // Source createAggregate's local implementation selection is a backend
    // boundary: Spark UnsafeRow/JVM-object capability is not DuckDB capability.
    // A production provider must qualify the native implementation explicitly.
    // No implicit Hash/Sort/Single fallback is supplied by this module.
    explicit AggUtils(PlanningBorrow<const SparkPlannerBackend>, bool state_aggregates = true);
    std::vector<SparkPlan::Ptr> plan_aggregate_without_distinct(const NamedList &, const AggregateList &,
        const NamedList &result_expressions, SparkPlan::Ptr child) const;
    std::vector<SparkPlan::Ptr> plan_aggregate_with_one_distinct(const NamedList &,
        const AggregateList &functions_with_distinct, const AggregateList &functions_without_distinct,
        const SparkPlan::Expressions &distinct_expressions, const NamedList &normalized_named_distinct_expressions,
        const NamedList &result_expressions, SparkPlan::Ptr child) const;
private:
    SparkPlan::Ptr create_aggregate(AggregateExecRequest) const;
    // Stack-local utility; never an owning field of a managed strategy.
    PlanningBorrow<const SparkPlannerBackend> backend_;
    bool state_aggregates_;
};
} // namespace lemo::execution::aggregate
