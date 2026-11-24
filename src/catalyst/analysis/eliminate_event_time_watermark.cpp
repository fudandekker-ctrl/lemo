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
#include "cspark/catalyst/analysis/eliminate_event_time_watermark.hpp"
#include "cspark/catalyst/plans/logical/event_time_watermark.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr EliminateEventTimeWatermark::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null EliminateEventTimeWatermark plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::EVENT_TIME_WATERMARK);
    },unknown_rule_id,[](const Ptr &node)->std::optional<Ptr> {
        if(const auto *watermark=dynamic_cast<const EventTimeWatermark *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());watermark&&watermark->child()->resolved()&&!watermark->child()->is_streaming())return watermark->child();
        if(const auto *update=dynamic_cast<const UpdateEventTimeWatermarkColumn *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());update&&update->child()->resolved()&&!update->child()->is_streaming())return update->child();
        return {};
    });
}
} // namespace cspark::catalyst
