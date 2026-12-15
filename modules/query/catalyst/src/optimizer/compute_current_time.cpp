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
#include "lemo/catalyst/optimizer/compute_current_time.hpp"
#include "lemo/catalyst/expressions/current_time.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <unordered_map>
namespace lemo::catalyst {
LogicalPlan::Ptr ComputeCurrentTime::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null current time plan");
    // Keep one snapshot per invocation, but acquire it only when a clock
    // expression is actually rewritten (including a held subquery).
    PlanningBorrow<const CurrentTimeSnapshot> snapshot;
    PlanningBorrow<const Literal> current_time, timezone;
    const auto require_snapshot = [&] {
        if (snapshot) return;
        const auto next = provider()->capture();
        if (!next) throw std::logic_error("native current-time provider returned no snapshot");
        auto access = CurrentAccess::get();
        const auto timestamp = NodeFactory<Literal>::make(access, next->timestamp());
        const auto zone = NodeFactory<Literal>::make(access, next->timezone());
        if (timestamp->data_type() != duckdb::LogicalType::TIMESTAMP_TZ || timestamp->nullable() ||
            zone->data_type() != duckdb::LogicalType::VARCHAR || zone->nullable())
            throw std::logic_error("invalid native current-time snapshot");
        current_time = timestamp;
        timezone = zone;
        snapshot = next;
    };
    std::unordered_map<std::string,PlanningBorrow<const Literal>> dates,local_timestamps;
    auto condition=[](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::CURRENT_LIKE);};
    auto cached=[&](auto &cache,const std::string &zone,bool date)->Expression::Ptr {
        const auto found=cache.find(zone); if (found!=cache.end()) return found->second;
        require_snapshot();
        auto value=[&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, date?snapshot->date(zone):snapshot->local_timestamp(zone)); }();
        if (value->nullable() || value->data_type()!=(date?duckdb::LogicalType::DATE:duckdb::LogicalType::TIMESTAMP))
            throw std::logic_error("invalid native zoned current-time value");
        cache.emplace(zone,value); return value;
    };
    return plan->transform_down_with_subqueries_and_pruning(condition,unknown_rule_id,
        [&](const Ptr &node)->std::optional<Ptr> {
            return node->transform_all_expressions_with_pruning(condition,unknown_rule_id,
                [&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
                    if (const auto date=dynamic_cast<const CurrentDate *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return cached(dates,date->zone_id(),true);
                    if (dynamic_cast<const CurrentTimestamp *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Now *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) { require_snapshot(); return current_time; }
                    if (dynamic_cast<const CurrentTimeZone *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) { require_snapshot(); return timezone; }
                    if (const auto local=dynamic_cast<const LocalTimestamp *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return cached(local_timestamps,local->zone_id(),false);
                    return {};
                });
        });
}
} // namespace lemo::catalyst
