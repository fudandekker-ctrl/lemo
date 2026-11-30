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
// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v1_fallback_writers.hpp"
namespace lemo::execution::datasources::v2 {
class OverwriteByExpressionExecV1 final : public V1FallbackWriters {
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::SupportsWrite>, cppgc::Member<const catalyst::LogicalPlan>,
        cppgc::Member<const UnitFunction0>, cppgc::Member<const catalyst::connector::V1Write>>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<OverwriteByExpressionExecV1>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, PlanningBorrow<const catalyst::SupportsWrite>,
        PlanningBorrow<const catalyst::LogicalPlan>, UnitFunction0::Ptr, PlanningBorrow<const catalyst::connector::V1Write>);
public:
    OverwriteByExpressionExecV1(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V1FallbackWriters(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::SupportsWrite> table() const override { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const catalyst::LogicalPlan> plan() const override { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    UnitFunction0::Ptr refresh_cache() const override { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    PlanningBorrow<const catalyst::connector::V1Write> write() const override { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    std::string node_name() const override { return "OverwriteByExpressionExecV1"; }
    std::string arg_string(int32_t) const override { return "V1FallbackWrite"; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { V1FallbackWriters::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::execution::datasources::v2
