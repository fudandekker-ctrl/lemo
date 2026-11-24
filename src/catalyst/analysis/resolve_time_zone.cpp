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
#include "cspark/catalyst/analysis/resolve_time_zone.hpp"
#include "cspark/catalyst/expressions/time_zone_aware_expression.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
namespace cspark::catalyst {
std::optional<Expression::Ptr> ResolveTimeZone::transform_time_zone_exprs(const Expression::Ptr &e) const {
    if (const auto aware=dynamic_cast<const TimeZoneAwareExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); aware && !aware->time_zone_id())
        return aware->with_time_zone(zone_value()());
    if (const auto list=CurrentAccess::get().cast<const ListQuery>(e)) return list->with_new_plan(apply(list->plan()));
    return {};
}
LogicalPlan::Ptr ResolveTimeZone::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null time zone plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::TIME_ZONE_AWARE_EXPRESSION);
    },rule_id(),[&](const Expression::Ptr &e){return transform_time_zone_exprs(e);});
}
Expression::Ptr ResolveTimeZone::resolve_time_zones(const Expression::Ptr &e) const {
    if (!e) throw std::invalid_argument("null time zone expression");
    return e->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::TIME_ZONE_AWARE_EXPRESSION);
    },unknown_rule_id,[&](const Expression::Ptr &e){return transform_time_zone_exprs(e);});
}
} // namespace cspark::catalyst
