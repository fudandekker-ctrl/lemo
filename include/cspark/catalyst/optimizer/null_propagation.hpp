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
#include "cspark/catalyst/analysis/cast_support.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class NullPropagation final : public Rule<LogicalPlan>, public CastSupport {
public:
    struct Bindings {
        PlanningClosure<bool(const AggregateFunction &)> is_count;
        PlanningClosure<PlanningBorrow<const AggregateFunction>(Expression::Ptr)> count;
    };
    struct Options {
        bool ansi_enabled = true;
        std::optional<bool> legacy_null_in_empty_behavior;
        bool legacy() const { return legacy_null_in_empty_behavior.value_or(!ansi_enabled); }
    };
private:
    using IsCountStored = typename FieldCodec<decltype(Bindings::is_count)>::Stored;
    using CountStored = typename FieldCodec<decltype(Bindings::count)>::Stored;
    struct GCArgs { std::string name; PreparedCast cast; std::tuple<IsCountStored, CountStored, bool, std::optional<bool>> fields; };
    friend struct NodeFactory<NullPropagation>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory casts = {}, Bindings bindings = {}) {
        return prepare(access, std::move(casts), std::move(bindings), Options{});
    }
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory casts, Bindings bindings, Options options) {
        return {"org.apache.spark.sql.catalyst.optimizer.NullPropagation", prepare_cast(access, casts),
            {FieldCodec<decltype(Bindings::is_count)>::store(access, std::move(bindings.is_count)),
                FieldCodec<decltype(Bindings::count)>::store(access, std::move(bindings.count)), options.ansi_enabled, options.legacy_null_in_empty_behavior}};
    }
public:
    NullPropagation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    std::optional<Expression::Ptr> propagate(const Expression::Ptr &) const;
    Expression::Ptr zero(const Expression::Ptr &) const;
    Bindings bindings() const { auto access = CurrentAccess::get(); return {FieldRead<IsCountStored>::read(access, fields_.get<0>()), FieldRead<CountStored>::read(access, fields_.get<1>())}; }
    Options options_value() const { return {fields_.get<2>(), fields_.get<3>()}; }
    PlanningFields<IsCountStored, CountStored, bool, std::optional<bool>> fields_;
};

class NullPropagationBindingsStored {
    friend struct FieldCodec<NullPropagation::Bindings>;
    friend struct FieldRead<NullPropagationBindingsStored>;
    using S0 = typename FieldCodec<decltype(NullPropagation::Bindings::is_count)>::Stored;
    using S1 = typename FieldCodec<decltype(NullPropagation::Bindings::count)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit NullPropagationBindingsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    NullPropagationBindingsStored(NullPropagationBindingsStored &&) noexcept = default;
    NullPropagationBindingsStored(const NullPropagationBindingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<NullPropagationBindingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const NullPropagationBindingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const NullPropagationBindingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<NullPropagation::Bindings> {
    using Stored = NullPropagationBindingsStored;
    static Stored store(PlanningOwnerAccess &access, NullPropagation::Bindings value) {
        return Stored({FieldCodec<decltype(NullPropagation::Bindings::is_count)>::store(access, std::move(value.is_count)),
            FieldCodec<decltype(NullPropagation::Bindings::count)>::store(access, std::move(value.count))});
    }
};
template<> struct FieldRead<NullPropagationBindingsStored> {
    using Local = NullPropagation::Bindings;
    static Local read(PlanningOwnerAccess &access, const NullPropagationBindingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(NullPropagation::Bindings::is_count)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(NullPropagation::Bindings::count)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

class NullPropagationOptionsStored {
    friend struct FieldCodec<NullPropagation::Options>;
    friend struct FieldRead<NullPropagationOptionsStored>;
    using S0 = typename FieldCodec<decltype(NullPropagation::Options::ansi_enabled)>::Stored;
    using S1 = typename FieldCodec<decltype(NullPropagation::Options::legacy_null_in_empty_behavior)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit NullPropagationOptionsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    NullPropagationOptionsStored(NullPropagationOptionsStored &&) noexcept = default;
    NullPropagationOptionsStored(const NullPropagationOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<NullPropagationOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const NullPropagationOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const NullPropagationOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<NullPropagation::Options> {
    using Stored = NullPropagationOptionsStored;
    static Stored store(PlanningOwnerAccess &access, NullPropagation::Options value) {
        return Stored({FieldCodec<decltype(NullPropagation::Options::ansi_enabled)>::store(access, std::move(value.ansi_enabled)),
            FieldCodec<decltype(NullPropagation::Options::legacy_null_in_empty_behavior)>::store(access, std::move(value.legacy_null_in_empty_behavior))});
    }
};
template<> struct FieldRead<NullPropagationOptionsStored> {
    using Local = NullPropagation::Options;
    static Local read(PlanningOwnerAccess &access, const NullPropagationOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(NullPropagation::Options::ansi_enabled)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(NullPropagation::Options::legacy_null_in_empty_behavior)>::Stored>::read(access, value.fields_.get<1>())};
    }
};
} // namespace cspark::catalyst
