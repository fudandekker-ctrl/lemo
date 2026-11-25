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
// C++ adaptation of Spark 4.0.1 bucketing/CoalesceBucketsInJoin.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/file_source_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_join.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::execution::bucketing {
struct ExtractJoinWithBuckets {
    struct Result { PlanningBorrow<const joins::ShuffledJoin> join; int32_t left, right; };
    static std::optional<Result> unapply(SparkPlan::Ptr);
private:
    static bool has_scan_operation(SparkPlan::Ptr);
    static std::optional<catalyst::BucketSpec> get_bucket_spec(SparkPlan::Ptr);
    static bool satisfies_output_partitioning(const SparkPlan::Expressions &, catalyst::PartitioningPtr);
};
class CoalesceBucketsInJoin final : public catalyst::Rule<SparkPlan> {
    struct GCArgs {}; friend struct catalyst::NodeFactory<CoalesceBucketsInJoin>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    CoalesceBucketsInJoin(PlanningOwnerAccess &access, GCArgs &&) noexcept
        : Rule(access, "org.apache.spark.sql.execution.bucketing.CoalesceBucketsInJoin") {}
    Ptr apply(const Ptr &) const override;
};
} // namespace lemo::execution::bucketing
