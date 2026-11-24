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
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
namespace cspark::catalyst {
AnalysisContext::GCArgs AnalysisContext::prepare(PlanningOwnerAccess &access,Values value,PlanningBorrow<const AnalyzerBridgeState> bridge) {
    if (!value.relation_cache) value.relation_cache=NodeFactory<RelationCache>::make(access);
    if (!value.referred_temp_function_names) value.referred_temp_function_names=NodeFactory<AnalysisFunctionNames>::make(access);
    return {Fields(std::make_tuple(std::move(value.catalog_and_namespace),value.nested_view_depth,value.max_nested_view_depth,access.member(value.relation_cache),std::move(value.referred_temp_view_names),access.member(value.referred_temp_function_names),std::move(value.referred_temp_variable_names),access.member(value.outer_plan),value.is_execute_immediate,std::move(value.collation),access.member(bridge)))};
}
void AnalysisContext::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
AnalysisContext::Values AnalysisContext::values() const {
    auto access=CurrentAccess::get();return {fields_.get<0>(),fields_.get<1>(),fields_.get<2>(),access.local(fields_.get<3>()),fields_.get<4>(),access.local(fields_.get<5>()),fields_.get<6>(),access.local(fields_.get<7>()),fields_.get<8>(),fields_.get<9>()};
}
void AnalysisContext::set_single_pass_resolver_bridge_state(PlanningBorrow<const AnalyzerBridgeState> state) const { auto access=CurrentAccess::get();fields_.get<10>()=access.member(state); }
PlanningBorrow<const AnalyzerBridgeState> AnalysisContext::get_single_pass_resolver_bridge_state() const { auto access=CurrentAccess::get();return access.local(fields_.get<10>()); }
class AnalysisContextSlot final : public execution::PlanningHeapObject {
    struct GCArgs { std::tuple<cppgc::Member<const AnalysisContext>> fields; };
    friend struct NodeFactory<AnalysisContextSlot>;
    static GCArgs prepare(PlanningOwnerAccess &access) { auto initial=NodeFactory<AnalysisContext>::make(access);return {{access.member(initial)}}; }
public:
    AnalysisContextSlot(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    AnalysisContext::Ptr current() const { auto access=CurrentAccess::get();return access.local(fields_.get<0>()); }
    void set(AnalysisContext::Ptr context) const { auto access=CurrentAccess::get();fields_.get<0>()=access.member(context); }
private:mutable PlanningFields<cppgc::Member<const AnalysisContext>> fields_;
};
namespace {
PlanningBorrow<const AnalysisContextSlot> context_slot() {
    auto access=CurrentAccess::get();return access.host_service<AnalysisContextSlot>("analysis.context",[](PlanningOwnerAccess &a){return NodeFactory<AnalysisContextSlot>::make(a);});
}
}
AnalysisContext::Ptr AnalysisContext::get() { return context_slot()->current(); }
void AnalysisContext::set(Ptr value) { context_slot()->set(std::move(value)); }
void AnalysisContext::reset() {
    auto previous=get();auto access=CurrentAccess::get();
    auto fresh=NodeFactory<AnalysisContext>::make(access,Values{},previous->get_single_pass_resolver_bridge_state());set(std::move(fresh));
}
AnalysisContext::RestoreScope::RestoreScope():slot_(context_slot()),previous_(slot_->current()) {}
AnalysisContext::RestoreScope::~RestoreScope() { slot_->set(std::move(previous_)); }
} // namespace cspark::catalyst
