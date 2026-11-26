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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
namespace lemo::catalyst {
class VariableReference;
class UnresolvedDataFrameStar;
class ResolvedStar;
struct ColumnResolutionSettings {
    PlanningClosure<bool(const std::string &, const std::string &)> name_comparator;
    bool lateral_column_alias_implicit_enabled = true;
};
class ColumnResolutionSettingsStored {
    friend struct FieldCodec<ColumnResolutionSettings>;
    friend struct FieldRead<ColumnResolutionSettingsStored>;
    using S0 = typename FieldCodec<decltype(ColumnResolutionSettings::name_comparator)>::Stored;
    using S1 = typename FieldCodec<decltype(ColumnResolutionSettings::lateral_column_alias_implicit_enabled)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit ColumnResolutionSettingsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    ColumnResolutionSettingsStored(ColumnResolutionSettingsStored &&) noexcept = default;
    ColumnResolutionSettingsStored(const ColumnResolutionSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ColumnResolutionSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ColumnResolutionSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ColumnResolutionSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ColumnResolutionSettings> {
    using Stored = ColumnResolutionSettingsStored;
    static Stored store(PlanningOwnerAccess &access, ColumnResolutionSettings value) {
        return Stored({FieldCodec<decltype(ColumnResolutionSettings::name_comparator)>::store(access, std::move(value.name_comparator)),
            FieldCodec<decltype(ColumnResolutionSettings::lateral_column_alias_implicit_enabled)>::store(access, std::move(value.lateral_column_alias_implicit_enabled))});
    }
};
template<> struct FieldRead<ColumnResolutionSettingsStored> {
    using Local = ColumnResolutionSettings;
    static Local read(PlanningOwnerAccess &access, const ColumnResolutionSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ColumnResolutionSettings::name_comparator)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(ColumnResolutionSettings::lateral_column_alias_implicit_enabled)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

// ColumnResolutionHelper.scala's shared fixed-point analyzer trait.
class ColumnResolutionHelper {
public:

    virtual ~ColumnResolutionHelper() = default;
    Expression::Ptr resolve_expression_by_plan_output(const Expression::Ptr &, const LogicalPlan::Ptr &,
        bool throws = false, bool include_last_resort = false) const;
    Expression::Ptr resolve_expression_by_plan_children(const Expression::Ptr &, const LogicalPlan::Ptr &,
        bool include_last_resort = false) const;
    std::optional<Expression::Ptr> try_resolve_column_by_plan_children(
        const PlanningBorrow<const UnresolvedAttribute> &, const LogicalPlan::Ptr &, bool include_last_resort = false) const;
    Expression::Ptr resolve_expr_in_assignment(const Expression::Ptr &, const LogicalPlan::Ptr &) const;
    std::optional<PlanningBorrow<const VariableReference>> lookup_variable(const std::vector<std::string> &) const;
protected:
    using Exprs = std::vector<Expression::Ptr>;
    std::pair<Exprs, LogicalPlan::Ptr> resolve_exprs_and_add_missing_attrs(const Exprs &, const LogicalPlan::Ptr &) const;
    // The same propagation for frontend-bound identities, without name/catalog resolution.
    static std::pair<Exprs, LogicalPlan::Ptr> add_missing_attrs_for_bound_exprs(const Exprs &, const LogicalPlan::Ptr &);
    Expression::Ptr resolve_outer_ref(const Expression::Ptr &) const;
    Expression::Ptr resolve_variables(const Expression::Ptr &) const;
    Expression::Ptr resolve_col_with_agg(const Expression::Ptr &, const LogicalPlan::Ptr &) const;
    Exprs resolve_lateral_column_alias(const Exprs &) const;
    Expression::Ptr resolve_cols_last_resort(const Expression::Ptr &) const;
    using GCBase = std::tuple<cppgc::Member<const CatalogManager>, ColumnResolutionSettingsStored>;
    static GCBase prepare_base(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, ColumnResolutionSettings);
    ColumnResolutionHelper(PlanningOwnerAccess &, GCBase &&base) noexcept : fields_(std::move(base)) {}
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    PlanningBorrow<const CatalogManager> catalog_manager() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    ColumnResolutionSettings column_resolution_settings() const { auto access = CurrentAccess::get(); return FieldRead<ColumnResolutionSettingsStored>::read(access, fields_.get<1>()); }
private:
    using ByName = std::function<std::optional<Expression::Ptr>(const std::vector<std::string> &)>;
    Expression::Ptr resolve_expression(const Expression::Ptr &, const ByName &,
        const std::function<LogicalPlan::Attributes()> &, bool throws, bool include_last_resort) const;
    Expression::Ptr try_resolve_data_frame_columns(const Expression::Ptr &, const std::vector<LogicalPlan::Ptr> &) const;
    using DataFrameCandidate = std::pair<NamedExpressionPtr, int32_t>;
    using DataFrameResult = std::pair<std::optional<DataFrameCandidate>, bool>;
    std::optional<NamedExpressionPtr> resolve_data_frame_column(const PlanningBorrow<const UnresolvedAttribute> &,
        const std::vector<LogicalPlan::Ptr> &) const;
    DataFrameResult resolve_data_frame_column_by_plan_id(const PlanningBorrow<const UnresolvedAttribute> &,
        int64_t, bool metadata, const std::vector<LogicalPlan::Ptr> &, int32_t depth) const;
    DataFrameResult resolve_data_frame_column_recursively(const PlanningBorrow<const UnresolvedAttribute> &,
        int64_t, bool metadata, const LogicalPlan::Ptr &, int32_t depth) const;
    PlanningBorrow<const ResolvedStar> resolve_data_frame_star_by_plan_id(const PlanningBorrow<const UnresolvedDataFrameStar> &,
        int64_t, const std::vector<LogicalPlan::Ptr> &) const;
    PlanningBorrow<const ResolvedStar> resolve_data_frame_star_recursively(const PlanningBorrow<const UnresolvedDataFrameStar> &,
        int64_t, const LogicalPlan::Ptr &) const;
    std::optional<Expression::Ptr> resolve_literal_function(const std::vector<std::string> &) const;
    PlanningFields<cppgc::Member<const CatalogManager>, ColumnResolutionSettingsStored> fields_;
};
} // namespace lemo::catalyst
