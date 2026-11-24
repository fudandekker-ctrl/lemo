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
#include "cspark/catalyst/expressions/least.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"

namespace cspark::catalyst {
struct EliminateLimitsOptions {
    ConstantEvaluator evaluate;
    using LeastBinder = PlanningClosure<PlanningBorrow<const Least>(const PlanningBorrow<const Least> &)>;
    LeastBinder bind_least;
};
class EliminateLimitsOptionsStored {
    friend struct FieldCodec<EliminateLimitsOptions>;
    friend struct FieldRead<EliminateLimitsOptionsStored>;
    using S0 = typename FieldCodec<decltype(EliminateLimitsOptions::evaluate)>::Stored;
    using S1 = typename FieldCodec<decltype(EliminateLimitsOptions::bind_least)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit EliminateLimitsOptionsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    EliminateLimitsOptionsStored(EliminateLimitsOptionsStored &&) noexcept = default;
    EliminateLimitsOptionsStored(const EliminateLimitsOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<EliminateLimitsOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const EliminateLimitsOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const EliminateLimitsOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<EliminateLimitsOptions> {
    using Stored = EliminateLimitsOptionsStored;
    static Stored store(PlanningOwnerAccess &access, EliminateLimitsOptions value) {
        return Stored({FieldCodec<decltype(EliminateLimitsOptions::evaluate)>::store(access, std::move(value.evaluate)),
            FieldCodec<decltype(EliminateLimitsOptions::bind_least)>::store(access, std::move(value.bind_least))});
    }
};
template<> struct FieldRead<EliminateLimitsOptionsStored> {
    using Local = EliminateLimitsOptions;
    static Local read(PlanningOwnerAccess &access, const EliminateLimitsOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(EliminateLimitsOptions::evaluate)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(EliminateLimitsOptions::bind_least)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

class EliminateLimits final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<EliminateLimitsOptionsStored> fields; };
    friend struct NodeFactory<EliminateLimits>;
    static GCArgs prepare(PlanningOwnerAccess &access, EliminateLimitsOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.EliminateLimits");

        return {std::move(name), {FieldCodec<EliminateLimitsOptions>::store(access, std::move(options))}};
    }
public:
    EliminateLimits(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    int32_t evaluate_integer(const Expression::Ptr &) const;
    bool can_eliminate(const Expression::Ptr &, const Ptr &) const;
    Expression::Ptr combined_count(const Expression::Ptr &inner, const Expression::Ptr &outer) const;
    EliminateLimitsOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<EliminateLimitsOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<EliminateLimitsOptionsStored> fields_;
};
} // namespace cspark::catalyst
