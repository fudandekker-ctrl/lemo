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
#include "lemo/execution/adaptive/stage_materialization_event.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
StageMaterializationEvent::GCArgs StageMaterializationEvent::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const QueryStageExec> stage,MaterializationOutcome::Ptr outcome) {
    if (!stage || !outcome || !outcome->ready()) throw std::logic_error("AQE completion event requires actual ready submission");
    auto failure=outcome->failure();
    std::optional<c::QualifiedNative<NativeMaterializationResult>> result;
    if (!failure) result.emplace(c::qualify_native(outcome->get_ready()));
    return {{access.member(stage),std::move(result),access.member(failure)}};
}
NativeMaterializationResult StageMaterializationEvent::result() const {
    if (!fields_.get<1>()) throw std::logic_error("failed AQE completion event has no result");
    return fields_.get<1>()->get();
}
void StageMaterializationQueue::enqueue(StageMaterializationEvent::Ptr event) const {
    if (!event) throw std::invalid_argument("null AQE completion event");
    fields_.get<0>().push_back(c::CurrentAccess::get().member(event));
}
std::vector<StageMaterializationEvent::Ptr> StageMaterializationQueue::drain() const {
    auto access=c::CurrentAccess::get();std::vector<StageMaterializationEvent::Ptr> events;
    for (auto event : fields_.get<0>()) events.push_back(access.local(event));
    fields_.get<0>().clear();return events;
}
StageMaterializationSubmission::GCArgs StageMaterializationSubmission::prepare(PlanningOwnerAccess &access,
        Source source,StageMaterializationQueue::Ptr queue,AdaptiveExecutionContext::Ptr context) {
    if (!source.stage || !source.outcome || !queue || !context) throw std::invalid_argument("AQE submission requires exact stage/future/action queue");
    return {{access.member(source.stage),access.member(source.outcome),access.member(queue),access.member(context),false}};
}
MaterializationHandle StageMaterializationSubmission::future() const {
    auto access=c::CurrentAccess::get();return MaterializationHandle::export_handle(access,access.local(fields_.get<1>()));
}
void StageMaterializationSubmission::deliver_ready() const {
    if (fields_.get<4>()) return;
    auto access=c::CurrentAccess::get();auto outcome=access.local(fields_.get<1>());
    if (!outcome->ready()) throw std::logic_error("cannot deliver pending AQE stage materialization");
    const auto current=stage();
    if (!outcome->failure()) current->plan()->foreach([&](const SparkPlan::Ptr &node) {
        if (auto shuffle=access.cast<const exchange::ShuffleExchangeLike>(node)) {
            auto shuffle_stage=access.cast<const ShuffleQueryStageExec>(current);
            if (!shuffle_stage || shuffle_stage->shuffle()!=shuffle)
                throw std::logic_error("actual Shuffle ID provider unavailable for completed stage");
            access.local(fields_.get<3>())->record_shuffle_id(shuffle_stage->runtime()->shuffle_id(shuffle));
        }
    });
    auto event=c::NodeFactory<StageMaterializationEvent>::make(access,current,outcome);
    access.local(fields_.get<2>())->enqueue(event);
    fields_.get<4>()=true;
    // If cleanup throws, the actual event remains queued, as in the source
    // callback's offer-before-cleanup order. It is not changed into failure.
    current->cleanup_resources();
}
} // namespace lemo::execution::adaptive
