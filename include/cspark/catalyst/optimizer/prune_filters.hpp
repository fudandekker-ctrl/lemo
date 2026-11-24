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
struct PruneFiltersOptions {
    bool can_prune_streaming_subplan = false;
    ConstraintOptions constraints;
    CommutativeOptions conjunction;
};
class PruneFiltersOptionsStored {
    friend struct FieldCodec<PruneFiltersOptions>;
    friend struct FieldRead<PruneFiltersOptionsStored>;
    using S0 = typename FieldCodec<decltype(PruneFiltersOptions::can_prune_streaming_subplan)>::Stored;
    using S1 = typename FieldCodec<decltype(PruneFiltersOptions::constraints)>::Stored;
    using S2 = typename FieldCodec<decltype(PruneFiltersOptions::conjunction)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit PruneFiltersOptionsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    PruneFiltersOptionsStored(PruneFiltersOptionsStored &&) noexcept = default;
    PruneFiltersOptionsStored(const PruneFiltersOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<PruneFiltersOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PruneFiltersOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PruneFiltersOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<PruneFiltersOptions> {
    using Stored = PruneFiltersOptionsStored;
    static Stored store(PlanningOwnerAccess &access, PruneFiltersOptions value) {
        return Stored({FieldCodec<decltype(PruneFiltersOptions::can_prune_streaming_subplan)>::store(access, std::move(value.can_prune_streaming_subplan)),
            FieldCodec<decltype(PruneFiltersOptions::constraints)>::store(access, std::move(value.constraints)),
            FieldCodec<decltype(PruneFiltersOptions::conjunction)>::store(access, std::move(value.conjunction))});
    }
};
template<> struct FieldRead<PruneFiltersOptionsStored> {
    using Local = PruneFiltersOptions;
    static Local read(PlanningOwnerAccess &access, const PruneFiltersOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(PruneFiltersOptions::can_prune_streaming_subplan)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(PruneFiltersOptions::constraints)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(PruneFiltersOptions::conjunction)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class PruneFilters final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<PruneFiltersOptionsStored> fields; };
    friend struct NodeFactory<PruneFilters>;
    static GCArgs prepare(PlanningOwnerAccess &access, PruneFiltersOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.PruneFilters");

        return {std::move(name), {FieldCodec<PruneFiltersOptions>::store(access, std::move(options))}};
    }
public:
    PruneFilters(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    bool should_apply(const Ptr &child) const;
    PruneFiltersOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<PruneFiltersOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<PruneFiltersOptionsStored> fields_;
};
} // namespace cspark::catalyst
