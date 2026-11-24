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
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/plans/logical/as_of_join.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeAsOfJoinBackend final : public catalyst::AsOfJoinBackend {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&value) noexcept : fields(std::move(value)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<NativeAsOfJoinBackend>;
    static Prepared prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection connection) {
        if (!connection) throw std::invalid_argument("missing AsOfJoin native connection");
        return {GCArgs(Fields(std::make_tuple(catalyst::qualify_native(std::move(connection)))))};
    }
public:
    NativeAsOfJoinBackend(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : catalyst::AsOfJoinBackend(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::AsOfJoinBackend::Trace(visitor); fields_.Trace(visitor); }
    catalyst::Expression::Ptr add(catalyst::Expression::Ptr,catalyst::Expression::Ptr) const override;
    catalyst::Expression::Ptr subtract(catalyst::Expression::Ptr,catalyst::Expression::Ptr) const override;
    catalyst::Expression::Ptr default_value(const catalyst::Expression::Ptr &) const override;
    catalyst::Expression::Ptr create_struct(const catalyst::LogicalPlan::Attributes &) const override;
    execution::PlanningBorrow<const catalyst::AggregateFunction> min_by(catalyst::Expression::Ptr,catalyst::Expression::Ptr) const override;
    // Bind comparisons, then fold the source tolerance assertion with DuckDB.
    // No engine connection/evaluator is retained by the returned plan.
    execution::PlanningBorrow<const catalyst::AsOfJoin> bind(const execution::PlanningBorrow<const catalyst::AsOfJoin> &) const;
private:
    const Fields fields_;
    std::shared_ptr<duckdb::Connection> owner() const { return fields_.get<0>().get().get(); }
};
} // namespace cspark
