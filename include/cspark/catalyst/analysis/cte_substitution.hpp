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
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/internal/legacy_behavior_policy.hpp"
namespace cspark::catalyst {
class UnresolvedRelation;
struct CTESubstitutionSettings {
    LegacyBehaviorPolicy precedence_policy = LegacyBehaviorPolicy::CORRECTED;
    bool legacy_inline_cte_in_commands = false;
    using Resolver = PlanningClosure<bool(const std::string &, const std::string &)>;
    Resolver resolver = [] {
        auto access = CurrentAccess::get();
        return Resolver::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const std::string &a, const std::string &b) {
                return duckdb::Identifier(a) == duckdb::Identifier(b);
            });
    }();
};
class CTESubstitutionSettingsStored {
    friend struct FieldCodec<CTESubstitutionSettings>;
    friend struct FieldRead<CTESubstitutionSettingsStored>;
    using S0 = typename FieldCodec<decltype(CTESubstitutionSettings::precedence_policy)>::Stored;
    using S1 = typename FieldCodec<decltype(CTESubstitutionSettings::legacy_inline_cte_in_commands)>::Stored;
    using S2 = typename FieldCodec<decltype(CTESubstitutionSettings::resolver)>::Stored;
    using Fields = PlanningFields<S0, S1, S2>;
    explicit CTESubstitutionSettingsStored(std::tuple<S0, S1, S2> &&values) noexcept : fields_(std::move(values)) {}
public:
    CTESubstitutionSettingsStored(CTESubstitutionSettingsStored &&) noexcept = default;
    CTESubstitutionSettingsStored(const CTESubstitutionSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<CTESubstitutionSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const CTESubstitutionSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const CTESubstitutionSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<CTESubstitutionSettings> {
    using Stored = CTESubstitutionSettingsStored;
    static Stored store(PlanningOwnerAccess &access, CTESubstitutionSettings value) {
        return Stored({FieldCodec<decltype(CTESubstitutionSettings::precedence_policy)>::store(access, std::move(value.precedence_policy)),
            FieldCodec<decltype(CTESubstitutionSettings::legacy_inline_cte_in_commands)>::store(access, std::move(value.legacy_inline_cte_in_commands)),
            FieldCodec<decltype(CTESubstitutionSettings::resolver)>::store(access, std::move(value.resolver))});
    }
};
template<> struct FieldRead<CTESubstitutionSettingsStored> {
    using Local = CTESubstitutionSettings;
    static Local read(PlanningOwnerAccess &access, const CTESubstitutionSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(CTESubstitutionSettings::precedence_policy)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(CTESubstitutionSettings::legacy_inline_cte_in_commands)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(CTESubstitutionSettings::resolver)>::Stored>::read(access, value.fields_.get<2>())};
    }
};

class CTESubstitution final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<CTESubstitutionSettingsStored> fields; };
    friend struct NodeFactory<CTESubstitution>;
    static GCArgs prepare(PlanningOwnerAccess &access, CTESubstitutionSettings settings = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.analysis.CTESubstitution");
        if (!settings.resolver) throw std::invalid_argument("empty CTE name resolver");
        return {std::move(name), {FieldCodec<CTESubstitutionSettings>::store(access, std::move(settings))}};
    }
public:
    CTESubstitution(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    using Def = PlanningBorrow<const CTERelationDef>;
    using Relations = std::vector<std::pair<std::string, Def>>;
    using Recursive = std::optional<std::pair<std::string, Def>>;
    using Definitions = WithCTE::Definitions;
    void assert_no_name_conflicts(const Ptr &, std::vector<std::string> outer = {}, bool start_of_query = true) const;
    Ptr legacy_traverse(const Ptr &, Definitions &) const;
    std::pair<Ptr, Ptr> traverse(const Ptr &, bool force_inline, const Relations &, Definitions &) const;
    Relations resolve_cte_relations(const UnresolvedWith::Relations &, bool legacy, bool force_inline,
                                   const Relations &, Definitions &, bool allow_recursion) const;
    Ptr resolve_with_cte_relations(const std::string &, bool always_inline, const Relations &,
                                  const Recursive &, const PlanningBorrow<const UnresolvedRelation> &) const;
    Ptr substitute_cte(const Ptr &, bool always_inline, const Relations &, const Recursive &) const;
    static Ptr with_cte_defs(const Ptr &, const Definitions &);
    CTESubstitutionSettings settings_value() const { auto access = CurrentAccess::get(); return FieldRead<CTESubstitutionSettingsStored>::read(access, fields_.get<0>()); }
    PlanningFields<CTESubstitutionSettingsStored> fields_;
};
} // namespace cspark::catalyst
