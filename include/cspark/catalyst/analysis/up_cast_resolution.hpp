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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include <functional>
namespace cspark::catalyst {
class UpCastResolution : public execution::PlanningHeapObject {
public:
    struct NativeBindings {
        // nullopt is an unported/unproven type domain, not a negative verdict.
        PlanningClosure<std::optional<bool>(const duckdb::LogicalType &, const duckdb::LogicalType &)> can_up_cast;
        PlanningClosure<PlanningBorrow<const Cast>(const PlanningBorrow<const Cast> &)> bind_cast;
    };
private:
    using Can = decltype(NativeBindings::can_up_cast);
    using Bind = decltype(NativeBindings::bind_cast);
    using CanStored = typename FieldCodec<Can>::Stored;
    using BindStored = typename FieldCodec<Bind>::Stored;
    struct GCArgs { std::tuple<CanStored, BindStored, bool> fields; };
    friend struct NodeFactory<UpCastResolution>;
    static GCArgs prepare(PlanningOwnerAccess &, NativeBindings, bool legacy_loose_upcast = false);
public:
    UpCastResolution(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr resolve(const PlanningBorrow<const UpCast> &) const;
private:
    NativeBindings bindings() const {
        auto access = CurrentAccess::get();
        return {FieldRead<CanStored>::read(access, fields_.get<0>()), FieldRead<BindStored>::read(access, fields_.get<1>())};
    }
    bool legacy_loose_upcast() const { return fields_.get<2>(); }
    PlanningFields<CanStored, BindStored, bool> fields_;
};
} // namespace cspark::catalyst
