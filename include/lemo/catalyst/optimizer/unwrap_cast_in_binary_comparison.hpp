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
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::catalyst {
// Source rule with query-native qualifications; unsupported casts retain their original expression.
class UnwrapCastInBinaryComparison final : public Rule<LogicalPlan> {
public:
    // Native evaluations only: inverse/endpoint literal, comparison with source
    // min/max in target order, and comparison with the round-trip value.
    using NumericEvaluation = std::optional<std::tuple<std::optional<duckdb::Value>, int, int, int>>;
    using NumericLiteral = PlanningClosure<NumericEvaluation(
        PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using NumericQualification = PlanningClosure<bool(PlanningBorrow<const Cast>)>;
    using TemporalEvaluation = std::optional<std::pair<std::vector<duckdb::Value>, bool>>;
    using TemporalLiteral = PlanningClosure<TemporalEvaluation(
        PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using ComparisonBinder = PlanningClosure<PlanningBorrow<const BinaryComparison>(
        PlanningBorrow<const BinaryComparison>)>;
    using InBinder = PlanningClosure<PlanningBorrow<const In>(PlanningBorrow<const In>)>;
    using InSetBinder = PlanningClosure<PlanningBorrow<const InSet>(PlanningBorrow<const InSet>)>;
    // Trusted query-native proof: lossless column cast plus exact constant round trip.
    using FloatingLiteral = PlanningClosure<std::optional<duckdb::Value>(
        PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using RoundedFloating = PlanningClosure<std::optional<std::pair<duckdb::Value, int>>(
        PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using FloatingEndpoint = PlanningClosure<int(PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using RoundedDecimal = RoundedFloating;
    using DecimalQualification = PlanningClosure<bool(PlanningBorrow<const Cast>)>;
    using DecimalLiteral = PlanningClosure<std::optional<duckdb::Value>(
        PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using BooleanFloatingOrder = PlanningClosure<std::optional<std::pair<int,int>>(
        PlanningBorrow<const Cast>, PlanningBorrow<const Literal>)>;
    using BooleanQualification = PlanningClosure<bool(PlanningBorrow<const Cast>)>;
    using FloatingQualification = PlanningClosure<bool(PlanningBorrow<const Cast>)>;
private:
    using Stored = typename FieldCodec<ComparisonBinder>::Stored;
    using InStored = typename FieldCodec<InBinder>::Stored;
    using InSetStored = typename FieldCodec<InSetBinder>::Stored;
    using FloatingStored = typename FieldCodec<FloatingLiteral>::Stored;
    using QualificationStored = typename FieldCodec<FloatingQualification>::Stored;
    using RoundedStored = typename FieldCodec<RoundedFloating>::Stored;
    using EndpointStored = typename FieldCodec<FloatingEndpoint>::Stored;
    using BooleanStored = typename FieldCodec<BooleanQualification>::Stored;
    using BooleanOrderStored = typename FieldCodec<BooleanFloatingOrder>::Stored;
    using DecimalStored = typename FieldCodec<DecimalLiteral>::Stored;
    using DecimalQualificationStored = typename FieldCodec<DecimalQualification>::Stored;
    using RoundedDecimalStored = typename FieldCodec<RoundedDecimal>::Stored;
    using NumericStored = typename FieldCodec<NumericLiteral>::Stored;
    using NumericQualificationStored = typename FieldCodec<NumericQualification>::Stored;
    using TemporalStored = typename FieldCodec<TemporalLiteral>::Stored;
    struct GCArgs { std::string name; std::tuple<Stored, InStored, InSetStored, FloatingStored, QualificationStored, RoundedStored, EndpointStored, BooleanStored, BooleanOrderStored, DecimalStored, DecimalQualificationStored, RoundedDecimalStored, NumericStored, NumericQualificationStored, TemporalStored> fields; };
    friend struct NodeFactory<UnwrapCastInBinaryComparison>;
    static GCArgs prepare(PlanningOwnerAccess &access, ComparisonBinder binder = {}, InBinder in = {}, InSetBinder in_set = {}, FloatingLiteral floating = {}, FloatingQualification qualification = {}, RoundedFloating rounded = {}, FloatingEndpoint endpoint = {}, BooleanQualification boolean = {}, BooleanFloatingOrder boolean_order = {}, DecimalLiteral decimal = {}, DecimalQualification decimal_qualification = {}, RoundedDecimal rounded_decimal = {}, NumericLiteral numeric = {}, NumericQualification numeric_qualification = {}, TemporalLiteral temporal = {}) {
        return {"org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison",
            {FieldCodec<ComparisonBinder>::store(access, std::move(binder)),
                FieldCodec<InBinder>::store(access, std::move(in)), FieldCodec<InSetBinder>::store(access, std::move(in_set)),
                FieldCodec<FloatingLiteral>::store(access, std::move(floating)),
                FieldCodec<FloatingQualification>::store(access, std::move(qualification)),
                FieldCodec<RoundedFloating>::store(access, std::move(rounded)),
                FieldCodec<FloatingEndpoint>::store(access, std::move(endpoint)),
                FieldCodec<BooleanQualification>::store(access, std::move(boolean)),
                FieldCodec<BooleanFloatingOrder>::store(access, std::move(boolean_order)),
                FieldCodec<DecimalLiteral>::store(access, std::move(decimal)),
                FieldCodec<DecimalQualification>::store(access, std::move(decimal_qualification)),
                FieldCodec<RoundedDecimal>::store(access, std::move(rounded_decimal)),
                FieldCodec<NumericLiteral>::store(access, std::move(numeric)),
                FieldCodec<NumericQualification>::store(access, std::move(numeric_qualification)),
                FieldCodec<TemporalLiteral>::store(access, std::move(temporal))}};
    }
public:
    UnwrapCastInBinaryComparison(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    Expression::Ptr unwrap(const Expression::Ptr &) const;
    Expression::Ptr simplify_numeric_comparison(const PlanningBorrow<const BinaryComparison> &) const;
    Expression::Ptr unwrap_temporal(const PlanningBorrow<const BinaryComparison> &) const;
    PlanningBorrow<const BinaryComparison> bind_replacement(const PlanningBorrow<const BinaryComparison> &) const;
    Expression::Ptr unwrap_decimal(const PlanningBorrow<const BinaryComparison> &) const;
    Expression::Ptr unwrap_membership(const Expression::Ptr &) const;
    ComparisonBinder binder() const {
        auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<0>());
    }
    PlanningFields<Stored, InStored, InSetStored, FloatingStored, QualificationStored, RoundedStored, EndpointStored, BooleanStored, BooleanOrderStored, DecimalStored, DecimalQualificationStored, RoundedDecimalStored, NumericStored, NumericQualificationStored, TemporalStored> fields_;
};
} // namespace lemo::catalyst
