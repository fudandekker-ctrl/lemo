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
#include "cspark/catalyst/expressions/arithmetic.hpp"

namespace cspark::catalyst {
struct LimitPushDownOptions {
    using AddBinder = PlanningClosure<PlanningBorrow<const Add>(const PlanningBorrow<const Add> &)>;
    AddBinder bind_add;
    EvalMode arithmetic_mode = EvalMode::Ansi;
    AliasProjectionOptions projection;
};
class LimitPushDownOptionsStored {
    friend struct FieldCodec<LimitPushDownOptions>;
    friend struct FieldRead<LimitPushDownOptionsStored>;
    using S0 = typename FieldCodec<decltype(LimitPushDownOptions::bind_add)>::Stored;
    using S1 = typename FieldCodec<decltype(LimitPushDownOptions::arithmetic_mode)>::Stored;
    using S2 = typename FieldCodec<decltype(LimitPushDownOptions::projection)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit LimitPushDownOptionsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    LimitPushDownOptionsStored(LimitPushDownOptionsStored &&) noexcept = default;
    LimitPushDownOptionsStored(const LimitPushDownOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<LimitPushDownOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const LimitPushDownOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const LimitPushDownOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<LimitPushDownOptions> {
    using Stored = LimitPushDownOptionsStored;
    static Stored store(PlanningOwnerAccess &access, LimitPushDownOptions value) {
        return Stored({FieldCodec<decltype(LimitPushDownOptions::bind_add)>::store(access, std::move(value.bind_add)),
            FieldCodec<decltype(LimitPushDownOptions::arithmetic_mode)>::store(access, std::move(value.arithmetic_mode)),
            FieldCodec<decltype(LimitPushDownOptions::projection)>::store(access, std::move(value.projection))});
    }
};
template<> struct FieldRead<LimitPushDownOptionsStored> {
    using Local = LimitPushDownOptions;
    static Local read(PlanningOwnerAccess &access, const LimitPushDownOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(LimitPushDownOptions::bind_add)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(LimitPushDownOptions::arithmetic_mode)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(LimitPushDownOptions::projection)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class LimitPushDown final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<LimitPushDownOptionsStored> fields; };
    friend struct NodeFactory<LimitPushDown>;
    static GCArgs prepare(PlanningOwnerAccess &access, LimitPushDownOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.LimitPushDown");

        return {std::move(name), {FieldCodec<LimitPushDownOptions>::store(access, std::move(options))}};
    }
public:
    LimitPushDown(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &plan) const override;
private:
    Ptr maybe_push_local_limit(const Expression::Ptr &, const Ptr &) const;
    Ptr push_local_limit_through_join(const Expression::Ptr &, const PlanningBorrow<const Join> &) const;
    Ptr group_only_limit_one(const Expression::Ptr &, const PlanningBorrow<const Aggregate> &) const;
    AliasProjectionOptions projection_options() const;
    LimitPushDownOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<LimitPushDownOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<LimitPushDownOptionsStored> fields_;
};
} // namespace cspark::catalyst
