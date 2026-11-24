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

namespace cspark::catalyst {
struct EliminateOuterJoinOptions {
    ConstantEvaluator evaluate;
    ConstraintOptions constraints;
    DistinctKeyOptions distinct_keys;
};
class EliminateOuterJoinOptionsStored {
    friend struct FieldCodec<EliminateOuterJoinOptions>;
    friend struct FieldRead<EliminateOuterJoinOptionsStored>;
    using S0 = typename FieldCodec<decltype(EliminateOuterJoinOptions::evaluate)>::Stored;
    using S1 = typename FieldCodec<decltype(EliminateOuterJoinOptions::constraints)>::Stored;
    using S2 = typename FieldCodec<decltype(EliminateOuterJoinOptions::distinct_keys)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit EliminateOuterJoinOptionsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    EliminateOuterJoinOptionsStored(EliminateOuterJoinOptionsStored &&) noexcept = default;
    EliminateOuterJoinOptionsStored(const EliminateOuterJoinOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<EliminateOuterJoinOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const EliminateOuterJoinOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const EliminateOuterJoinOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<EliminateOuterJoinOptions> {
    using Stored = EliminateOuterJoinOptionsStored;
    static Stored store(PlanningOwnerAccess &access, EliminateOuterJoinOptions value) {
        return Stored({FieldCodec<decltype(EliminateOuterJoinOptions::evaluate)>::store(access, std::move(value.evaluate)),
            FieldCodec<decltype(EliminateOuterJoinOptions::constraints)>::store(access, std::move(value.constraints)),
            FieldCodec<decltype(EliminateOuterJoinOptions::distinct_keys)>::store(access, std::move(value.distinct_keys))});
    }
};
template<> struct FieldRead<EliminateOuterJoinOptionsStored> {
    using Local = EliminateOuterJoinOptions;
    static Local read(PlanningOwnerAccess &access, const EliminateOuterJoinOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(EliminateOuterJoinOptions::evaluate)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(EliminateOuterJoinOptions::constraints)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(EliminateOuterJoinOptions::distinct_keys)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class EliminateOuterJoin final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<EliminateOuterJoinOptionsStored> fields; };
    friend struct NodeFactory<EliminateOuterJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access, EliminateOuterJoinOptions options) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.EliminateOuterJoin");
        if (!options.evaluate) throw std::invalid_argument("EliminateOuterJoin requires native constant evaluation");
        return {std::move(name), {FieldCodec<EliminateOuterJoinOptions>::store(access, std::move(options))}};
    }
public:
    EliminateOuterJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &plan) const override;
private:
    bool can_filter_out_null(const Expression::Ptr &) const;
    JoinType::Ptr build_new_join_type(const Filter &, const Join &) const;
    static bool all_duplicate_agnostic(const Aggregate &);
    EliminateOuterJoinOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<EliminateOuterJoinOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<EliminateOuterJoinOptionsStored> fields_;
};
} // namespace cspark::catalyst
