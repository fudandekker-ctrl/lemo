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
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/internal/legacy_behavior_policy.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// Typed values of the corresponding SQLConf entries; the query owner supplies
// the configuration snapshot rather than introducing a second global SQLConf.
enum class HiveCaseSensitiveInferenceMode { INFER_AND_SAVE, INFER_ONLY, NEVER_INFER };
struct ResolverGuardSettings {
    static ResolverGuardSettings from_current_sql_conf();
    bool case_sensitive_analysis = false;
    HiveCaseSensitiveInferenceMode case_sensitive_inference_mode = HiveCaseSensitiveInferenceMode::NEVER_INFER;
    bool legacy_inline_cte_in_commands = false;
    LegacyBehaviorPolicy legacy_cte_precedence_policy = LegacyBehaviorPolicy::CORRECTED;
};
class ResolverGuardSettingsStored {
    friend struct FieldCodec<ResolverGuardSettings>;
    friend struct FieldRead<ResolverGuardSettingsStored>;
    using S0 = typename FieldCodec<decltype(ResolverGuardSettings::case_sensitive_analysis)>::Stored;
    using S1 = typename FieldCodec<decltype(ResolverGuardSettings::case_sensitive_inference_mode)>::Stored;
    using S2 = typename FieldCodec<decltype(ResolverGuardSettings::legacy_inline_cte_in_commands)>::Stored;
    using S3 = typename FieldCodec<decltype(ResolverGuardSettings::legacy_cte_precedence_policy)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3>;
    explicit ResolverGuardSettingsStored(std::tuple<S0, S1, S2, S3> &&values) noexcept : fields_(std::move(values)) {}
public:
    ResolverGuardSettingsStored(ResolverGuardSettingsStored &&) noexcept = default;
    ResolverGuardSettingsStored(const ResolverGuardSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ResolverGuardSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ResolverGuardSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ResolverGuardSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ResolverGuardSettings> {
    using Stored = ResolverGuardSettingsStored;
    static Stored store(PlanningOwnerAccess &access, ResolverGuardSettings value) {
        return Stored({FieldCodec<decltype(ResolverGuardSettings::case_sensitive_analysis)>::store(access, std::move(value.case_sensitive_analysis)),
            FieldCodec<decltype(ResolverGuardSettings::case_sensitive_inference_mode)>::store(access, std::move(value.case_sensitive_inference_mode)),
            FieldCodec<decltype(ResolverGuardSettings::legacy_inline_cte_in_commands)>::store(access, std::move(value.legacy_inline_cte_in_commands)),
            FieldCodec<decltype(ResolverGuardSettings::legacy_cte_precedence_policy)>::store(access, std::move(value.legacy_cte_precedence_policy))});
    }
};
template<> struct FieldRead<ResolverGuardSettingsStored> {
    using Local = ResolverGuardSettings;
    static Local read(PlanningOwnerAccess &access, const ResolverGuardSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ResolverGuardSettings::case_sensitive_analysis)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(ResolverGuardSettings::case_sensitive_inference_mode)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(ResolverGuardSettings::legacy_inline_cte_in_commands)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(ResolverGuardSettings::legacy_cte_precedence_policy)>::Stored>::read(access, value.fields_.get<3>())};
    }
};

// Source one-shot shape guard. Acceptance is not native binding or validation.
class ResolverGuard : public execution::PlanningHeapObject {
protected:
    struct BaseGCArgs { std::tuple<cppgc::Member<const CatalogManager>, ResolverGuardSettingsStored> fields; };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, ResolverGuardSettings = {});
    ResolverGuard(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
private:
    struct GCArgs { BaseGCArgs base; };
    friend struct NodeFactory<ResolverGuard>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogManager> catalog,
        ResolverGuardSettings settings = {}) {
        return {prepare_base(access, catalog, std::move(settings))};
    }
public:
    ResolverGuard(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ResolverGuard(access, std::move(args.base)) {}
    void Trace(cppgc::Visitor *visitor) const override;
    virtual ~ResolverGuard() = default;
    virtual bool apply(const LogicalPlan::Ptr &) const;
private:
    bool check_conf_values() const;
    bool check_variables() const;
    bool check_operator(const LogicalPlan &) const;
    bool check_expression(const Expression &) const;
    PlanningBorrow<const CatalogManager> catalog_manager() const;
    ResolverGuardSettings settings() const { auto access = CurrentAccess::get(); return FieldRead<ResolverGuardSettingsStored>::read(access, fields_.get<1>()); }
    PlanningFields<cppgc::Member<const CatalogManager>, ResolverGuardSettingsStored> fields_;
};
} // namespace lemo::catalyst
