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
#include "cspark/execution/joins/shuffled_join.hpp"

namespace cspark::execution::joins {
namespace c = catalyst;
namespace {
void append(SparkPlan::Attributes &output, SparkPlan::Attributes values, bool nullable = false) {
    for (const auto &attribute : values) output.push_back(nullable ? attribute->with_nullability(true) : attribute);
}
bool is_left_outer_or_single(const c::JoinType::Ptr &type) {
    return c::CurrentAccess::get().cast<const c::LeftOuter>(type) || c::CurrentAccess::get().cast<const c::LeftSingle>(type);
}
}
std::string ShuffledJoin::node_name() const { return shuffled_join_node_name() + (is_skew_join() ? "(skew=true)" : ""); }
std::vector<PlanningBorrow<const c::Distribution>> ShuffledJoin::required_child_distribution() const {
    auto access = c::CurrentAccess::get();
    if (is_skew_join()) return {c::NodeFactory<c::UnspecifiedDistribution>::make(access), c::NodeFactory<c::UnspecifiedDistribution>::make(access)};
    return {c::NodeFactory<c::ClusteredDistribution>::make(access, left_keys(), require_all_cluster_keys_for_distribution()),
            c::NodeFactory<c::ClusteredDistribution>::make(access, right_keys(), require_all_cluster_keys_for_distribution())};
}
c::PartitioningPtr ShuffledJoin::output_partitioning() const {
    auto access = c::CurrentAccess::get();
    const auto &type = join_type();
    if (c::CurrentAccess::get().cast<const c::InnerLike>(type))
        return c::NodeFactory<c::PartitioningCollection>::make(access, std::vector<c::PartitioningPtr>{left()->output_partitioning(), right()->output_partitioning()});
    if (is_left_outer_or_single(type)) return left()->output_partitioning();
    if (c::CurrentAccess::get().cast<const c::RightOuter>(type)) return right()->output_partitioning();
    if (c::CurrentAccess::get().cast<const c::FullOuter>(type)) return c::NodeFactory<c::UnknownPartitioning>::make(access, left()->output_partitioning()->num_partitions());
    if (c::LeftExistence::unapply(type)) return left()->output_partitioning();
    throw std::invalid_argument("ShuffledJoin should not take " + type->to_string() + " as the JoinType");
}
SparkPlan::Attributes ShuffledJoin::output() const {
    const auto &type = join_type();
    Attributes result;
    if (c::CurrentAccess::get().cast<const c::InnerLike>(type)) { append(result, left()->output()); append(result, right()->output()); }
    else if (is_left_outer_or_single(type)) { append(result, left()->output()); append(result, right()->output(), true); }
    else if (c::CurrentAccess::get().cast<const c::RightOuter>(type)) { append(result, left()->output(), true); append(result, right()->output()); }
    else if (c::CurrentAccess::get().cast<const c::FullOuter>(type)) { append(result, left()->output(), true); append(result, right()->output(), true); }
    else if (const auto existence = c::CurrentAccess::get().cast<const c::ExistenceJoin>(type)) { append(result, left()->output()); result.push_back(existence->exists()); }
    else if (c::LeftExistence::unapply(type)) append(result, left()->output());
    else throw std::invalid_argument(class_name() + " not take " + type->to_string() + " as the JoinType");
    return result;
}
} // namespace cspark::execution::joins
