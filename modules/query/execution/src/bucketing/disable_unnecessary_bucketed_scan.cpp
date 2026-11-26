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
// C++ adaptation of Spark 4.0.1 bucketing/DisableUnnecessaryBucketedScan.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/bucketing/disable_unnecessary_bucketed_scan.hpp"
#include "lemo/execution/file_source_scan_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
namespace lemo::execution::bucketing {
namespace c = catalyst;
bool DisableUnnecessaryBucketedScan::has_interesting_partition(const Ptr &plan) {
    auto access = c::CurrentAccess::get();
    for (auto distribution : plan->required_child_distribution())
        if (access.cast<const c::ClusteredDistribution>(distribution) || access.cast<const c::AllTuples>(distribution)) return true;
    return false;
}
bool DisableUnnecessaryBucketedScan::is_allowed_unary_exec_node(const Ptr &plan) {
    auto access = c::CurrentAccess::get();
    if (access.cast<const SortExec>(plan) || access.cast<const ProjectExec>(plan) || access.cast<const FilterExec>(plan)) return true;
    if (auto node = access.cast<const aggregate::BaseAggregateExec<>>(plan))
        return !node->required_child_distribution_expressions();
    using OrderedAggregate = aggregate::BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
    if (auto aggregate = access.cast<const OrderedAggregate>(plan)) return !aggregate->required_child_distribution_expressions();
    return false;
}
DisableUnnecessaryBucketedScan::Ptr DisableUnnecessaryBucketedScan::disable(const Ptr &plan, bool interesting, bool exchange, bool allowed) {
    auto access = c::CurrentAccess::get();
    if (has_interesting_partition(plan)) return plan->map_children([&](const Ptr &child) { return disable(child, true, false, true); });
    if (access.cast<const ::lemo::execution::exchange::Exchange>(plan))
        return plan->map_children([&](const Ptr &child) { return disable(child, interesting, true, allowed); });
    if (auto scan = access.cast<const FileSourceScanExec>(plan)) {
        if (scan->bucketed_scan() && (!interesting || (exchange && allowed))) {
            auto result = scan->with_bucket_options(scan->optional_num_coalesced_buckets(), true);
            if (auto logical = scan->logical_link()) result->set_logical_link(logical);
            return result;
        }
        return plan;
    }
    return plan->map_children([&](const Ptr &child) { return disable(child, interesting, exchange, allowed && is_allowed_unary_exec_node(plan)); });
}
DisableUnnecessaryBucketedScan::Ptr DisableUnnecessaryBucketedScan::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("DisableUnnecessaryBucketedScan requires a physical plan");
    if (!conf()->bucketing_enabled() || !conf()->auto_bucketed_scan_enabled()) return plan;
    if (!plan->exists([](const Ptr &node) { auto scan = c::CurrentAccess::get().cast<const FileSourceScanExec>(node); return scan && scan->bucketed_scan(); })) return plan;
    return disable(plan, false, false, true);
}
} // namespace lemo::execution::bucketing
