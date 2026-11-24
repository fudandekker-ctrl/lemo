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
#include "cspark/catalyst/expressions/constant_evaluation.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"

namespace cspark::catalyst {
struct EliminateOffsetsOptions {
    ConstantEvaluator evaluate;
    using AddBinder = PlanningClosure<PlanningBorrow<const Add>(const PlanningBorrow<const Add> &)>;
    AddBinder bind_add;
    EvalMode arithmetic_mode = EvalMode::Ansi;
};
class EliminateOffsetsOptionsStored {
    friend struct FieldCodec<EliminateOffsetsOptions>;
    friend struct FieldRead<EliminateOffsetsOptionsStored>;
    using S0 = typename FieldCodec<decltype(EliminateOffsetsOptions::evaluate)>::Stored;
    using S1 = typename FieldCodec<decltype(EliminateOffsetsOptions::bind_add)>::Stored;
    using S2 = typename FieldCodec<decltype(EliminateOffsetsOptions::arithmetic_mode)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit EliminateOffsetsOptionsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    EliminateOffsetsOptionsStored(EliminateOffsetsOptionsStored &&) noexcept = default;
    EliminateOffsetsOptionsStored(const EliminateOffsetsOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<EliminateOffsetsOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const EliminateOffsetsOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const EliminateOffsetsOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<EliminateOffsetsOptions> {
    using Stored = EliminateOffsetsOptionsStored;
    static Stored store(PlanningOwnerAccess &access, EliminateOffsetsOptions value) {
        return Stored({FieldCodec<decltype(EliminateOffsetsOptions::evaluate)>::store(access, std::move(value.evaluate)),
            FieldCodec<decltype(EliminateOffsetsOptions::bind_add)>::store(access, std::move(value.bind_add)),
            FieldCodec<decltype(EliminateOffsetsOptions::arithmetic_mode)>::store(access, std::move(value.arithmetic_mode))});
    }
};
template<> struct FieldRead<EliminateOffsetsOptionsStored> {
    using Local = EliminateOffsetsOptions;
    static Local read(PlanningOwnerAccess &access, const EliminateOffsetsOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(EliminateOffsetsOptions::evaluate)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(EliminateOffsetsOptions::bind_add)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(EliminateOffsetsOptions::arithmetic_mode)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class EliminateOffsets final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<EliminateOffsetsOptionsStored> fields; };
    friend struct NodeFactory<EliminateOffsets>;
    static GCArgs prepare(PlanningOwnerAccess &access, EliminateOffsetsOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.EliminateOffsets");

        return {std::move(name), {FieldCodec<EliminateOffsetsOptions>::store(access, std::move(options))}};
    }
public:
    EliminateOffsets(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    int32_t evaluate_integer(const Expression::Ptr &) const;
    EliminateOffsetsOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<EliminateOffsetsOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<EliminateOffsetsOptionsStored> fields_;
};
} // namespace cspark::catalyst
