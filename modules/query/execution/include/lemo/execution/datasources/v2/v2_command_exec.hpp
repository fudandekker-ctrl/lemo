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
// Spark 4.0.1 V2CommandExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/collected_plan_result.hpp"
#include <type_traits>
namespace lemo::execution::datasources::v2 {
template<class Base> class V2CommandExecNode;
// Source abstract class's SparkPlan supertype is enforced by closed native
// composition. The role has no second plan/heap root; spark_plan() is its
// explicit view of the one actual plan, not a wrapper or another allocation.
class V2CommandExec : public cppgc::GarbageCollectedMixin {
public:
    virtual SparkPlan::Ptr spark_plan() const = 0;
    virtual catalyst::AttributeSet produced_attributes() const { return spark_plan()->output_set(); }
    virtual CollectedPlanResult::Ptr execute_collect() const;
    bool has_completed_result(CollectedPlanResult::Ptr rows) const;
    virtual CollectedPlanResult::Ptr execute_take(int32_t) const;
    virtual CollectedPlanResult::Ptr execute_tail(int32_t) const;
    virtual CollectedPlanResult::IteratorPtr execute_to_iterator() const;
    QueryExecutionSession::Ptr session() const { return catalyst::CurrentAccess::get().local(session_); }
    void Trace(cppgc::Visitor *visitor) const override { visitor->Trace(session_); visitor->Trace(result_); }
protected:
    using PreparedSession = cppgc::Member<const QueryExecutionSession>;
    static PreparedSession prepare_session(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session) {
        if (!session) throw std::invalid_argument("V2 command requires its actual Session");
        return access.member(session);
    }
    virtual CollectedPlanResult::Ptr run() const = 0;
    // The source encoder's row role is one immutable native row supplied by
    // DuckDB. Validate its exact schema; never build a second value/serde layer.
    CollectedPlanResult::Ptr to_catalyst_row(CollectedPlanResult::Ptr) const;
private:
    explicit V2CommandExec(PreparedSession session) noexcept : session_(session) {}
    V2CommandExec(const V2CommandExec &) = delete;
    V2CommandExec &operator=(const V2CommandExec &) = delete;
    template<class Base> friend class V2CommandExecNode;
    CollectedPlanResult::Ptr result() const;
    PlanningRDD::Ptr command_rdd(PlanningBorrow<const SparkPlanRDDBackend>, CollectedPlanResult::Ptr) const;
    cppgc::Member<const QueryExecutionSession> session_;
    mutable cppgc::Member<const CollectedPlanResult> result_;
    mutable std::recursive_mutex result_mutex_;
};
// Native composition aid, not an additional Spark PP. Base retains the exact
// source family (including LeafLike/UnaryLike where no ExecNode is specified).
template<class Base> class V2CommandExecNode : public Base, public V2CommandExec {
    static_assert(std::is_base_of_v<SparkPlan, Base> && std::is_convertible_v<const Base *, const SparkPlan *> &&
        !std::is_base_of_v<V2CommandExec, Base>, "V2 command requires one SparkPlan family and one command role");
public:
    using Ptr = typename Base::Ptr;
    SparkPlan::Ptr spark_plan() const final {
        auto access = catalyst::CurrentAccess::get();
        return access.template cast<const SparkPlan>(this->self());
    }
    catalyst::AttributeSet produced_attributes() const override { return V2CommandExec::produced_attributes(); }
    CollectedPlanResult::Ptr execute_collect() const override { return V2CommandExec::execute_collect(); }
    CollectedPlanResult::Ptr execute_take(int32_t n) const override { return V2CommandExec::execute_take(n); }
    CollectedPlanResult::Ptr execute_tail(int32_t n) const override { return V2CommandExec::execute_tail(n); }
    CollectedPlanResult::IteratorPtr execute_to_iterator() const override { return V2CommandExec::execute_to_iterator(); }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); V2CommandExec::Trace(visitor); }
protected:
    template<class... BaseArgs>
    V2CommandExecNode(PlanningOwnerAccess &access, PreparedSession session, BaseArgs &&...base_args) noexcept
        : Base(access, std::forward<BaseArgs>(base_args)...), V2CommandExec(session) {}
    PlanningRDD::Ptr do_execute() const override {
        const auto rows = V2CommandExec::result();
        return command_rdd(this->rdd_backend(), rows);
    }
};
class LeafV2CommandExec : public V2CommandExecNode<catalyst::LeafLike<SparkPlan>> {
    using Shape = V2CommandExecNode<catalyst::LeafLike<SparkPlan>>;
protected:
    LeafV2CommandExec(PlanningOwnerAccess &access, PreparedChildren &&children,
            PreparedOrigin &&origin, PreparedSession session) noexcept
        : Shape(access, session, std::move(children), std::move(origin)) {}
};
} // namespace lemo::execution::datasources::v2
