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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
namespace cspark::catalyst {
class SimplifyCasts final : public Rule<LogicalPlan> {
public:
    using CastBinder = PlanningClosure<PlanningBorrow<const Cast>(const PlanningBorrow<const Cast> &)>;
    struct Bindings {
        PlanningClosure<bool(const duckdb::LogicalType &, const duckdb::LogicalType &)> is_safe_numeric_widening;
        CastBinder bind_cast;
    };
private:
    using Stored_is_safe_numeric_widening = typename FieldCodec<decltype(Bindings::is_safe_numeric_widening)>::Stored;
    using Stored_bind_cast = typename FieldCodec<decltype(Bindings::bind_cast)>::Stored;
    struct GCArgs { std::string rule_name; std::tuple<Stored_is_safe_numeric_widening, Stored_bind_cast> fields; };
    friend struct NodeFactory<SimplifyCasts>;
    static GCArgs prepare(PlanningOwnerAccess &access, Bindings bindings = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.SimplifyCasts");
        return {std::move(rule_name), {FieldCodec<decltype(Bindings::is_safe_numeric_widening)>::store(access, bindings.is_safe_numeric_widening), FieldCodec<decltype(Bindings::bind_cast)>::store(access, bindings.bind_cast)}};
    }
public:
    SimplifyCasts(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    Bindings bindings_value() const {
        auto access = CurrentAccess::get();
        return {FieldRead<Stored_is_safe_numeric_widening>::read(access, fields_.get<0>()), FieldRead<Stored_bind_cast>::read(access, fields_.get<1>())};
    }
    PlanningFields<Stored_is_safe_numeric_widening, Stored_bind_cast> fields_;
};
} // namespace cspark::catalyst
