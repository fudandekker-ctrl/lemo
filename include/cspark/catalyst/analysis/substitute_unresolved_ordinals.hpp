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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
struct SubstituteUnresolvedOrdinalsSettings {
    bool order_by_ordinal = true, group_by_ordinal = true;
};
class SubstituteUnresolvedOrdinalsSettingsStored {
    friend struct FieldCodec<SubstituteUnresolvedOrdinalsSettings>;
    friend struct FieldRead<SubstituteUnresolvedOrdinalsSettingsStored>;
    using S0 = typename FieldCodec<decltype(SubstituteUnresolvedOrdinalsSettings::order_by_ordinal)>::Stored;
    using S1 = typename FieldCodec<decltype(SubstituteUnresolvedOrdinalsSettings::group_by_ordinal)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit SubstituteUnresolvedOrdinalsSettingsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    SubstituteUnresolvedOrdinalsSettingsStored(SubstituteUnresolvedOrdinalsSettingsStored &&) noexcept = default;
    SubstituteUnresolvedOrdinalsSettingsStored(const SubstituteUnresolvedOrdinalsSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<SubstituteUnresolvedOrdinalsSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const SubstituteUnresolvedOrdinalsSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const SubstituteUnresolvedOrdinalsSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<SubstituteUnresolvedOrdinalsSettings> {
    using Stored = SubstituteUnresolvedOrdinalsSettingsStored;
    static Stored store(PlanningOwnerAccess &access, SubstituteUnresolvedOrdinalsSettings value) {
        return Stored({FieldCodec<decltype(SubstituteUnresolvedOrdinalsSettings::order_by_ordinal)>::store(access, std::move(value.order_by_ordinal)),
            FieldCodec<decltype(SubstituteUnresolvedOrdinalsSettings::group_by_ordinal)>::store(access, std::move(value.group_by_ordinal))});
    }
};
template<> struct FieldRead<SubstituteUnresolvedOrdinalsSettingsStored> {
    using Local = SubstituteUnresolvedOrdinalsSettings;
    static Local read(PlanningOwnerAccess &access, const SubstituteUnresolvedOrdinalsSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(SubstituteUnresolvedOrdinalsSettings::order_by_ordinal)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(SubstituteUnresolvedOrdinalsSettings::group_by_ordinal)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

class SubstituteUnresolvedOrdinals final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<bool, bool> fields; };
    friend struct NodeFactory<SubstituteUnresolvedOrdinals>;
    static GCArgs prepare(PlanningOwnerAccess &, SubstituteUnresolvedOrdinalsSettings settings = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.SubstituteUnresolvedOrdinals");
        return {std::move(rule_name), {settings.order_by_ordinal, settings.group_by_ordinal}};
    }
public:
    SubstituteUnresolvedOrdinals(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    SubstituteUnresolvedOrdinalsSettings settings_value() const { return {fields_.get<0>(), fields_.get<1>()}; }
    PlanningFields<bool, bool> fields_;
};
} // namespace cspark::catalyst
