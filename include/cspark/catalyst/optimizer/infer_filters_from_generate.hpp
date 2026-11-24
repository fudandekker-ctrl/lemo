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
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
struct InferFiltersFromGenerateOptions {
    using ComparisonBinder = PlanningClosure<PlanningBorrow<const BinaryComparison>(PlanningBorrow<const BinaryComparison>)>;
    ConstraintOptions constraints;
    CommutativeOptions conjunction;
    AliasProjectionOptions projection;
    bool legacy_size_of_null = false;
    ComparisonBinder bind_comparison;
};
class InferFiltersFromGenerateOptionsStored {
    friend struct FieldCodec<InferFiltersFromGenerateOptions>;
    friend struct FieldRead<InferFiltersFromGenerateOptionsStored>;
    using S0 = typename FieldCodec<decltype(InferFiltersFromGenerateOptions::constraints)>::Stored;
    using S1 = typename FieldCodec<decltype(InferFiltersFromGenerateOptions::conjunction)>::Stored;
    using S2 = typename FieldCodec<decltype(InferFiltersFromGenerateOptions::projection)>::Stored;
    using S3 = typename FieldCodec<decltype(InferFiltersFromGenerateOptions::legacy_size_of_null)>::Stored;
    using S4 = typename FieldCodec<decltype(InferFiltersFromGenerateOptions::bind_comparison)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4>;
    explicit InferFiltersFromGenerateOptionsStored(std::tuple<S0, S1, S2, S3, S4> &&values) noexcept : fields_(std::move(values)) {}
public:
    InferFiltersFromGenerateOptionsStored(InferFiltersFromGenerateOptionsStored &&) noexcept = default;
    InferFiltersFromGenerateOptionsStored(const InferFiltersFromGenerateOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<InferFiltersFromGenerateOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const InferFiltersFromGenerateOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const InferFiltersFromGenerateOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<InferFiltersFromGenerateOptions> {
    using Stored = InferFiltersFromGenerateOptionsStored;
    static Stored store(PlanningOwnerAccess &access, InferFiltersFromGenerateOptions value) {
        return Stored({FieldCodec<decltype(InferFiltersFromGenerateOptions::constraints)>::store(access, std::move(value.constraints)),
            FieldCodec<decltype(InferFiltersFromGenerateOptions::conjunction)>::store(access, std::move(value.conjunction)),
            FieldCodec<decltype(InferFiltersFromGenerateOptions::projection)>::store(access, std::move(value.projection)),
            FieldCodec<decltype(InferFiltersFromGenerateOptions::legacy_size_of_null)>::store(access, std::move(value.legacy_size_of_null)),
            FieldCodec<decltype(InferFiltersFromGenerateOptions::bind_comparison)>::store(access, std::move(value.bind_comparison))});
    }
};
template<> struct FieldRead<InferFiltersFromGenerateOptionsStored> {
    using Local = InferFiltersFromGenerateOptions;
    static Local read(PlanningOwnerAccess &access, const InferFiltersFromGenerateOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(InferFiltersFromGenerateOptions::constraints)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(InferFiltersFromGenerateOptions::conjunction)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(InferFiltersFromGenerateOptions::projection)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(InferFiltersFromGenerateOptions::legacy_size_of_null)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(InferFiltersFromGenerateOptions::bind_comparison)>::Stored>::read(access, value.fields_.get<4>())};
    }
};

class InferFiltersFromGenerate final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<InferFiltersFromGenerateOptionsStored> fields; };
    friend struct NodeFactory<InferFiltersFromGenerate>;
    static GCArgs prepare(PlanningOwnerAccess &access, InferFiltersFromGenerateOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.InferFiltersFromGenerate");

        return {std::move(name), {FieldCodec<InferFiltersFromGenerateOptions>::store(access, std::move(options))}};
    }
public:
    InferFiltersFromGenerate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    static bool can_infer_filters(const Generator &);
    InferFiltersFromGenerateOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<InferFiltersFromGenerateOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<InferFiltersFromGenerateOptionsStored> fields_;
};
} // namespace cspark::catalyst
