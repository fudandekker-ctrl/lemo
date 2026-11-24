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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
struct ReplaceNullWithFalseOptions {
    bool testing = false;
    PlanningClosure<void(const std::string &)> warning;
};
class ReplaceNullWithFalseOptionsStored {
    friend struct FieldCodec<ReplaceNullWithFalseOptions>;
    friend struct FieldRead<ReplaceNullWithFalseOptionsStored>;
    using Values = std::tuple<typename FieldCodec<decltype(ReplaceNullWithFalseOptions::testing)>::Stored, typename FieldCodec<decltype(ReplaceNullWithFalseOptions::warning)>::Stored>;
    explicit ReplaceNullWithFalseOptionsStored(Values &&values) noexcept : fields_(std::move(values)) {}
public:
    ReplaceNullWithFalseOptionsStored(const ReplaceNullWithFalseOptionsStored &) = default;
    ReplaceNullWithFalseOptionsStored(ReplaceNullWithFalseOptionsStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<typename FieldCodec<decltype(ReplaceNullWithFalseOptions::testing)>::Stored, typename FieldCodec<decltype(ReplaceNullWithFalseOptions::warning)>::Stored> fields_;
};
template<> struct PlanningFieldTraits<ReplaceNullWithFalseOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ReplaceNullWithFalseOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ReplaceNullWithFalseOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ReplaceNullWithFalseOptions> {
    using Stored = ReplaceNullWithFalseOptionsStored;
    static Stored store(PlanningOwnerAccess &access, ReplaceNullWithFalseOptions value) {
        return Stored({FieldCodec<decltype(ReplaceNullWithFalseOptions::testing)>::store(access, std::move(value.testing)), FieldCodec<decltype(ReplaceNullWithFalseOptions::warning)>::store(access, std::move(value.warning))});
    }
};
template<> struct FieldRead<ReplaceNullWithFalseOptionsStored> {
    using Local = ReplaceNullWithFalseOptions;
    static Local read(PlanningOwnerAccess &access, const ReplaceNullWithFalseOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ReplaceNullWithFalseOptions::testing)>::Stored>::read(access, value.fields_.get<0>()), FieldRead<typename FieldCodec<decltype(ReplaceNullWithFalseOptions::warning)>::Stored>::read(access, value.fields_.get<1>())};
    }
};
class ReplaceNullWithFalseInPredicate final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string name; std::tuple<typename FieldCodec<ReplaceNullWithFalseOptions>::Stored> fields; };
    friend struct NodeFactory<ReplaceNullWithFalseInPredicate>;
    static GCArgs prepare(PlanningOwnerAccess &access, ReplaceNullWithFalseOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.ReplaceNullWithFalseInPredicate");
        return {std::move(name), {FieldCodec<ReplaceNullWithFalseOptions>::store(access, std::move(options))}};
    }
public:
    ReplaceNullWithFalseInPredicate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    Expression::Ptr replace_null_with_false(const Expression::Ptr &) const;
    ReplaceNullWithFalseOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<ReplaceNullWithFalseOptions>::Stored>::read(access, fields_.get<0>()); }
    PlanningFields<typename FieldCodec<ReplaceNullWithFalseOptions>::Stored> fields_;
};
} // namespace cspark::catalyst
