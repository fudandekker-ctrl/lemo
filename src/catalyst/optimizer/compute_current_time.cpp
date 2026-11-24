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
#include "cspark/catalyst/optimizer/compute_current_time.hpp"
#include "cspark/catalyst/expressions/current_time.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <unordered_map>
namespace cspark::catalyst {
LogicalPlan::Ptr ComputeCurrentTime::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null current time plan");
    const auto snapshot=provider()->capture();
    if (!snapshot) throw std::logic_error("native current-time provider returned no snapshot");
    const auto current_time=[&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, snapshot->timestamp()); }();
    const auto timezone=[&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, snapshot->timezone()); }();
    if (current_time->data_type()!=duckdb::LogicalType::TIMESTAMP_TZ || current_time->nullable() ||
        timezone->data_type()!=duckdb::LogicalType::VARCHAR || timezone->nullable())
        throw std::logic_error("invalid native current-time snapshot");
    std::unordered_map<std::string,PlanningBorrow<const Literal>> dates,local_timestamps;
    auto condition=[](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::CURRENT_LIKE);};
    auto cached=[&](auto &cache,const std::string &zone,bool date)->Expression::Ptr {
        const auto found=cache.find(zone); if (found!=cache.end()) return found->second;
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
                    if (dynamic_cast<const CurrentTimestamp *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Now *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return current_time;
                    if (dynamic_cast<const CurrentTimeZone *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return timezone;
                    if (const auto local=dynamic_cast<const LocalTimestamp *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return cached(local_timestamps,local->zone_id(),false);
                    return {};
                });
        });
}
} // namespace cspark::catalyst
