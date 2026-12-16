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
#pragma once
// Test-only construction guard and metric Session owner for SparkPlan copy tests.
// No conversion, batch adaptation or product execution capability.
#include "lemo/execution/query_execution.hpp"
namespace lemo::execution {
class CopyContextGuardProbe final : public UnaryExecNode {
    using Shape = UnaryExecNode;
    using Fields = catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { GCBase base; Fields fields; };
    struct CopySession { QueryExecutionSession::Ptr session; };
    friend struct catalyst::NodeFactory<CopyContextGuardProbe>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, CopySession);
public:
    CopyContextGuardProbe(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)),
          metrics_(std::make_tuple(std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    metric::SQLMetricMap metrics() const override;
    // Source override exposes doExecute publicly.
    PlanningRDD::Ptr do_execute() const override;
    std::string node_name() const override { return "CopyContextGuardProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    QueryExecutionSession::Ptr copy_context_session() const override { return metric_session(); }
private:
    QueryExecutionSession::Ptr metric_session() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }

    Fields fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};

inline CopyContextGuardProbe::GCArgs CopyContextGuardProbe::prepare(PlanningOwnerAccess &access, Ptr child) {
    return prepare(access, child, CopySession{QueryExecutionSession::active_session()});
}
inline CopyContextGuardProbe::GCArgs CopyContextGuardProbe::prepare(PlanningOwnerAccess &access, Ptr child, CopySession captured) {
    // Observe the active construction context through the test child policy.
    if (!child->supports_columnar())
        throw std::logic_error("CopyContextGuardProbe assertion failed: test child must allow construction");
    return {prepare_base(access, child), Fields(std::make_tuple(access.member(captured.session)))};
}

inline metric::SQLMetricMap CopyContextGuardProbe::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = metric_session();
    if (!session) throw std::logic_error("CopyContextGuardProbe metrics require the captured Session");
    const auto context = [&] {
        auto actual = session->spark_context();
        if (!actual) throw std::logic_error("CopyContextGuardProbe metrics require the actual SparkContext");
        return actual;
    };
    metric::SQLMetricMap result{
        {"numOutputRows", metric::SQLMetrics::create_metric(*context(), "number of output rows")},
        {"numInputBatches", metric::SQLMetrics::create_metric(*context(), "number of input batches")}};
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
inline SparkPlan::Ptr CopyContextGuardProbe::copy_with_children(Children replacement) const {
    if (replacement.size() != 1) throw std::invalid_argument("CopyContextGuardProbe requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CopyContextGuardProbe>::make(access, replacement[0]);
}
inline SparkPlan::Ptr CopyContextGuardProbe::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("CopyContextGuardProbe has no ordinary expression fields");
    return copy_with_children({child()});
}
inline PlanningRDD::Ptr CopyContextGuardProbe::do_execute() const {
    throw std::logic_error("CopyContextGuardProbe execution is not implemented (definition-only translation)");
}
}
