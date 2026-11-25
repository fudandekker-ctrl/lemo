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
#pragma once
#include "lemo/catalyst/optimizer/decimal_aggregates.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
namespace lemo {
class NativeDecimalAggregateBackend final : public catalyst::DecimalAggregateBackend {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeDecimalAggregateBackend>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection connection) {
        return {Fields(std::make_tuple(catalyst::qualify_native(std::move(connection))))};
    }
public:
    NativeDecimalAggregateBackend(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : catalyst::DecimalAggregateBackend(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { catalyst::DecimalAggregateBackend::Trace(v); fields_.Trace(v); }
    catalyst::DecimalAggregateKind qualify(const catalyst::AggregateExpression &, bool window) const override;
    catalyst::PlanningBorrow<const catalyst::UnscaledValue> bind_unscaled(
        const catalyst::PlanningBorrow<const catalyst::UnscaledValue> &) const override;
    catalyst::PlanningBorrow<const catalyst::AggregateFunction> bind_aggregate(catalyst::DecimalAggregateKind,
        catalyst::Expression::Ptr, const catalyst::AggregateFunction &) const override;
    catalyst::PlanningBorrow<const catalyst::MakeDecimal> bind_decimal(
        const catalyst::PlanningBorrow<const catalyst::MakeDecimal> &) const override;
    catalyst::PlanningBorrow<const catalyst::Divide> bind_divide(
        const catalyst::PlanningBorrow<const catalyst::Divide> &) const override;
    catalyst::PlanningBorrow<const catalyst::Cast> bind_cast(
        const catalyst::PlanningBorrow<const catalyst::Cast> &) const override;
private:
    duckdb::Connection &connection() const { return *fields_.get<0>().get().get(); }
    const Fields fields_;
};
} // namespace lemo
