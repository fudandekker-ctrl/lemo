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
#include "cspark/catalyst/analysis/resolve_update_event_time_watermark_column.hpp"
#include "cspark/catalyst/plans/logical/event_time_watermark.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveUpdateEventTimeWatermarkColumn::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null ResolveUpdateEventTimeWatermarkColumn plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UPDATE_EVENT_TIME_WATERMARK_COLUMN);
    },rule_id(),[](const Ptr &node)->std::optional<Ptr> {
        const auto update = CurrentAccess::get().cast<const UpdateEventTimeWatermarkColumn>(node);
        if(!update||update->delay()||!update->children_resolved())return {};
        const auto delays=update->child()->collect<duckdb::interval_t>([](const Ptr &child)->std::optional<duckdb::interval_t> {
            if(const auto watermark = CurrentAccess::get().cast<const EventTimeWatermark>(child))return watermark->delay();
            return {};
        });
        if(delays.empty())throw QueryCompilationErrors::cannot_assign_event_time_column();
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<UpdateEventTimeWatermarkColumn>::make(access, update->event_time(),delays.front(),update->child()); }();
    });
}
} // namespace cspark::catalyst
