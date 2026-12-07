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
// Spark 4.0.1 AdaptiveSparkPlanExec.scala StageMaterializationEvent/queue,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Managed owner-side adaptation.
#pragma once
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
namespace lemo::execution::adaptive {
class StageMaterializationSubmission;
class StageMaterializationEvent final : public PlanningHeapObject {
    struct GCArgs { std::tuple<cppgc::Member<const QueryStageExec>,
        std::optional<catalyst::QualifiedNative<NativeMaterializationResult>>,cppgc::Member<const catalyst::PlanningFailure>> fields; };
    friend struct catalyst::NodeFactory<StageMaterializationEvent>;
    friend class StageMaterializationSubmission;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const QueryStageExec>,MaterializationOutcome::Ptr);
public:
    using Ptr = PlanningBorrow<const StageMaterializationEvent>;
    StageMaterializationEvent(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    PlanningBorrow<const QueryStageExec> stage() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::PlanningFailure::Ptr failure() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    NativeMaterializationResult result() const;
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v);fields_.Trace(v); }
private:
    catalyst::PlanningFields<cppgc::Member<const QueryStageExec>,
        std::optional<catalyst::QualifiedNative<NativeMaterializationResult>>,cppgc::Member<const catalyst::PlanningFailure>> fields_;
};
class StageMaterializationQueue final : public PlanningHeapObject {
    struct GCArgs {}; friend struct catalyst::NodeFactory<StageMaterializationQueue>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
    friend class AdaptiveSparkPlanExec;
    friend class StageMaterializationSubmission;
    void enqueue(StageMaterializationEvent::Ptr) const;
    std::vector<StageMaterializationEvent::Ptr> drain() const;
public:
    using Ptr = PlanningBorrow<const StageMaterializationQueue>;
    StageMaterializationQueue(PlanningOwnerAccess &access,GCArgs &&) noexcept : PlanningHeapObject(access) {}
    size_t size() const { return fields_.get<0>().size(); }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v);fields_.Trace(v); }
private:
    mutable catalyst::PlanningFields<std::vector<cppgc::Member<const StageMaterializationEvent>>> fields_{
        std::make_tuple(std::vector<cppgc::Member<const StageMaterializationEvent>>{})};
};
// The record binds one actual materialize() return to its Stage and action
// queue. No arbitrary result/error injection, native graph capture or wait.
class StageMaterializationSubmission final : public PlanningHeapObject {
    struct GCArgs { std::tuple<cppgc::Member<const QueryStageExec>,cppgc::Member<const MaterializationOutcome>,
        cppgc::Member<const StageMaterializationQueue>,cppgc::Member<const AdaptiveExecutionContext>,bool> fields; };
    friend struct catalyst::NodeFactory<StageMaterializationSubmission>;
    friend class AdaptiveSparkPlanExec;
    struct Source { PlanningBorrow<const QueryStageExec> stage; MaterializationOutcome::Ptr outcome; };
    static GCArgs prepare(PlanningOwnerAccess &,Source,StageMaterializationQueue::Ptr,AdaptiveExecutionContext::Ptr);
public:
    using Ptr = PlanningBorrow<const StageMaterializationSubmission>;
    StageMaterializationSubmission(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    PlanningBorrow<const QueryStageExec> stage() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    MaterializationOutcome::Ptr outcome() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    MaterializationHandle future() const;
    // Completion adapter invokes this on the original owner after readiness;
    // enqueue precedes cleanup, and repeated delivery cannot repeat cleanup.
    void deliver_ready() const;
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v);fields_.Trace(v); }
private:
    bool delivered() const { return fields_.get<4>(); }
    mutable catalyst::PlanningFields<cppgc::Member<const QueryStageExec>,cppgc::Member<const MaterializationOutcome>,
        cppgc::Member<const StageMaterializationQueue>,cppgc::Member<const AdaptiveExecutionContext>,bool> fields_;
};
} // namespace lemo::execution::adaptive
