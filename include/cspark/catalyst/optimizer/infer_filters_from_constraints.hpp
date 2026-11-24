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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
struct InferFiltersFromConstraintsOptions {
    ConstraintOptions constraints;
    CommutativeOptions conjunction;
    AliasProjectionOptions projection;
};
class InferFiltersFromConstraintsOptionsStored {
    friend struct FieldCodec<InferFiltersFromConstraintsOptions>;
    friend struct FieldRead<InferFiltersFromConstraintsOptionsStored>;
    using S0 = typename FieldCodec<decltype(InferFiltersFromConstraintsOptions::constraints)>::Stored;
    using S1 = typename FieldCodec<decltype(InferFiltersFromConstraintsOptions::conjunction)>::Stored;
    using S2 = typename FieldCodec<decltype(InferFiltersFromConstraintsOptions::projection)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit InferFiltersFromConstraintsOptionsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    InferFiltersFromConstraintsOptionsStored(InferFiltersFromConstraintsOptionsStored &&) noexcept = default;
    InferFiltersFromConstraintsOptionsStored(const InferFiltersFromConstraintsOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<InferFiltersFromConstraintsOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const InferFiltersFromConstraintsOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const InferFiltersFromConstraintsOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<InferFiltersFromConstraintsOptions> {
    using Stored = InferFiltersFromConstraintsOptionsStored;
    static Stored store(PlanningOwnerAccess &access, InferFiltersFromConstraintsOptions value) {
        return Stored({FieldCodec<decltype(InferFiltersFromConstraintsOptions::constraints)>::store(access, std::move(value.constraints)),
            FieldCodec<decltype(InferFiltersFromConstraintsOptions::conjunction)>::store(access, std::move(value.conjunction)),
            FieldCodec<decltype(InferFiltersFromConstraintsOptions::projection)>::store(access, std::move(value.projection))});
    }
};
template<> struct FieldRead<InferFiltersFromConstraintsOptionsStored> {
    using Local = InferFiltersFromConstraintsOptions;
    static Local read(PlanningOwnerAccess &access, const InferFiltersFromConstraintsOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(InferFiltersFromConstraintsOptions::constraints)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(InferFiltersFromConstraintsOptions::conjunction)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(InferFiltersFromConstraintsOptions::projection)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class InferFiltersFromConstraints final : public Rule<LogicalPlan>, public PredicateHelper, public ConstraintHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<InferFiltersFromConstraintsOptionsStored> fields; };
    friend struct NodeFactory<InferFiltersFromConstraints>;
    static GCArgs prepare(PlanningOwnerAccess &access, InferFiltersFromConstraintsOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.InferFiltersFromConstraints");

        return {std::move(name), {FieldCodec<InferFiltersFromConstraintsOptions>::store(access, std::move(options))}};
    }
public:
    InferFiltersFromConstraints(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    ExpressionSet get_all_constraints(const Ptr &, const Ptr &, const std::optional<Expression::Ptr> &) const;
    Ptr infer_new_filter(const Ptr &, const ExpressionSet &) const;
    Expression::Ptr conjunction(const ExpressionSet &) const;
    InferFiltersFromConstraintsOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<InferFiltersFromConstraintsOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<InferFiltersFromConstraintsOptionsStored> fields_;
};
} // namespace cspark::catalyst
