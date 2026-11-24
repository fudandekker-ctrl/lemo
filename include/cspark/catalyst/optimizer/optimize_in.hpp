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
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/in_set.hpp"

namespace cspark::catalyst {
class OptimizeIn final : public Rule<LogicalPlan> {
public:
    // Query-scoped native preparation only. The rule owns all rewrite policy;
    // callbacks must retain the exact proposed operands/set/configuration.
    struct Bindings {
        PlanningClosure<PlanningBorrow<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)> equality;
        PlanningClosure<PlanningBorrow<const In>(const PlanningBorrow<const In> &)> in;
        PlanningClosure<PlanningBorrow<const InSet>(const PlanningBorrow<const InSet> &)> in_set;
    };
private:
    using Stored_equality = typename FieldCodec<decltype(Bindings::equality)>::Stored;
    using Stored_in = typename FieldCodec<decltype(Bindings::in)>::Stored;
    using Stored_in_set = typename FieldCodec<decltype(Bindings::in_set)>::Stored;
    struct GCArgs { std::string rule_name; std::tuple<int32_t, Stored_equality, Stored_in, Stored_in_set> fields; };
    friend struct NodeFactory<OptimizeIn>;
    static GCArgs prepare(PlanningOwnerAccess &access, int32_t conversion_threshold = 10, Bindings bindings = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.OptimizeIn");
        return {std::move(rule_name), {conversion_threshold, FieldCodec<decltype(Bindings::equality)>::store(access, bindings.equality), FieldCodec<decltype(Bindings::in)>::store(access, bindings.in), FieldCodec<decltype(Bindings::in_set)>::store(access, bindings.in_set)}};
    }
public:
    OptimizeIn(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    std::optional<Expression::Ptr> optimize(const Expression::Ptr &) const;


private:
    int32_t conversion_threshold_value() const { return fields_.get<0>(); }
    Bindings bindings_value() const {
        auto access = CurrentAccess::get();
        return {FieldRead<Stored_equality>::read(access, fields_.get<1>()), FieldRead<Stored_in>::read(access, fields_.get<2>()), FieldRead<Stored_in_set>::read(access, fields_.get<3>())};
    }
    PlanningFields<int32_t, Stored_equality, Stored_in, Stored_in_set> fields_;
};

class OptimizeInBindingsStored {
    friend struct FieldCodec<OptimizeIn::Bindings>;
    friend struct FieldRead<OptimizeInBindingsStored>;
    using S0 = typename FieldCodec<decltype(OptimizeIn::Bindings::equality)>::Stored;
    using S1 = typename FieldCodec<decltype(OptimizeIn::Bindings::in)>::Stored;
    using S2 = typename FieldCodec<decltype(OptimizeIn::Bindings::in_set)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit OptimizeInBindingsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    OptimizeInBindingsStored(OptimizeInBindingsStored &&) noexcept = default;
    OptimizeInBindingsStored(const OptimizeInBindingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<OptimizeInBindingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const OptimizeInBindingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const OptimizeInBindingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<OptimizeIn::Bindings> {
    using Stored = OptimizeInBindingsStored;
    static Stored store(PlanningOwnerAccess &access, OptimizeIn::Bindings value) {
        return Stored({FieldCodec<decltype(OptimizeIn::Bindings::equality)>::store(access, std::move(value.equality)),
            FieldCodec<decltype(OptimizeIn::Bindings::in)>::store(access, std::move(value.in)),
            FieldCodec<decltype(OptimizeIn::Bindings::in_set)>::store(access, std::move(value.in_set))});
    }
};
template<> struct FieldRead<OptimizeInBindingsStored> {
    using Local = OptimizeIn::Bindings;
    static Local read(PlanningOwnerAccess &access, const OptimizeInBindingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(OptimizeIn::Bindings::equality)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(OptimizeIn::Bindings::in)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(OptimizeIn::Bindings::in_set)>::Stored>::read(access, value.fields_.get<2>())};
    }
};
} // namespace cspark::catalyst
