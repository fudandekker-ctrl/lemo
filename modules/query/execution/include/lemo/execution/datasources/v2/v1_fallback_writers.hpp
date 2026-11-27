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
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/datasources/v2/supports_v1_write.hpp"
#include "lemo/execution/unit_function0.hpp"
#include "lemo/catalyst/catalog/supports_write.hpp"
#include "lemo/catalyst/connector/write/v1_write.hpp"
namespace lemo::execution::datasources::v2 {
class AppendDataExecV1;
class OverwriteByExpressionExecV1;
// The source sealed trait's only concrete descendants are named friends.
class V1FallbackWriters : public SupportsV1WriteNode<LeafV2CommandExec> {
    using Shape = SupportsV1WriteNode<LeafV2CommandExec>;
protected:
    struct GCBase {
        PreparedOrigin origin; PreparedChildren children; PreparedSession session;
        catalyst::QualifiedNative<metric::SQLMetricMapLease> metrics;
    };
    static GCBase prepare_base(PlanningOwnerAccess &, QueryExecutionSession::Ptr, PlanningBorrow<const catalyst::connector::V1Write>);
public:
    virtual PlanningBorrow<const catalyst::SupportsWrite> table() const = 0;
    virtual UnitFunction0::Ptr refresh_cache() const = 0;
    virtual PlanningBorrow<const catalyst::connector::V1Write> write() const = 0;
    Attributes output() const override { return {}; }
    metric::SQLMetricMap metrics() const override { return metrics_.get<0>().get().get(); }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); metrics_.Trace(visitor); }
    CollectedPlanResult::Ptr run() const override;
private:
    V1FallbackWriters(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : Shape(access, std::move(base.children), std::move(base.origin), base.session), metrics_(std::make_tuple(std::move(base.metrics))) {}
    friend class AppendDataExecV1;
    friend class OverwriteByExpressionExecV1;
    const catalyst::PlanningFields<catalyst::QualifiedNative<metric::SQLMetricMapLease>> metrics_;
};
} // namespace lemo::execution::datasources::v2
