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
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
#include "lemo/catalyst/analysis/validate_subquery_expression.hpp"
#include "lemo/catalyst/expressions/expr_utils.hpp"
#include "lemo/catalyst/expressions/constant_evaluation.hpp"
#include <exception>
#include <functional>
#include <optional>
#include <type_traits>
namespace lemo::catalyst {
class CatalogManager;
class PreemptedError {
    friend class CheckAnalysis;
    PreemptedError() noexcept : fields_(std::tuple<cppgc::Member<const PlanningFailure>, int>{}) {}
public:
    PreemptedError(PreemptedError &&) noexcept = default;
    PreemptedError(const PreemptedError &) = default;
    template<class Error> void set(Error error, std::optional<int> priority = {}) {
        static_assert(std::is_base_of_v<AnalysisException, Error> || std::is_base_of_v<CatalystInternalError, Error>,
                      "preempted errors must retain a structured Spark error identity");
        auto access = CurrentAccess::get();
        const auto calculated = priority.value_or(error.condition.compare(0, 14, "INTERNAL_ERROR") == 0 ? 1 : 2);
        if (!fields_.get<0>() || calculated > fields_.get<1>()) {
            const auto failure = PlanningFailure::capture(access, std::make_exception_ptr(std::move(error)));
            fields_.get<0>() = access.member(failure);
            fields_.get<1>() = calculated;
        }
    }
    PlanningFailure::Ptr get_error_opt() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void clear() { fields_.get<0>() = nullptr; }
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { (void)access.local(fields_.get<0>()); }
private:
    PlanningFields<cppgc::Member<const PlanningFailure>, int> fields_;
};
template<> struct PlanningFieldTraits<PreemptedError> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PreemptedError &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PreemptedError &value) { value.pin_into(access); }
};
class UnsupportedAnalysisPath : public std::runtime_error, public PlanningNativeError<UnsupportedAnalysisPath> {
public:
    explicit UnsupportedAnalysisPath(std::string feature)
        : std::runtime_error("Unsupported analysis path: " + feature), feature_(std::move(feature)) {}
    const std::string &feature() const { return feature_; }
private:
    const std::string feature_;
};
template<> struct NativeQualification<UnsupportedAnalysisPath> {
    static UnsupportedAnalysisPath prepare(UnsupportedAnalysisPath value) { return value; }
    // This exact error owns only standard native diagnostic strings/maps.
    static void validate(const UnsupportedAnalysisPath &) {}
};

enum class SetOperationTypeCheck { Union, IntersectDistinct, Other, ExceptDistinct, IntersectAll, ExceptAll };

struct CheckAnalysisSettings {
    // Query-scoped native capabilities. An absent dependency rejects its path;
    // there is no second Catalyst type system or constant evaluator.
    ExprUtils::GroupingTypeCheck grouping_type_check;
    ExprUtils::GroupingTypeCheck ordering_type_check;
    PlanningClosure<bool(const duckdb::LogicalType &, const duckdb::LogicalType &, SetOperationTypeCheck)> set_operation_types_compatible;
    ConstantEvaluator constant_evaluator;
    PlanningClosure<bool(const std::string &, const std::string &)> name_comparator;
    // PG/DuckDB signed BIGINT initialization counts allow NULL and independent
    // scalar subqueries. Default Spark remains foldable non-NULL INTEGER.
    bool native_bigint_slice_counts = false;
};
class CheckAnalysisSettingsStored {
    using Fields = PlanningFields<typename FieldCodec<decltype(CheckAnalysisSettings::grouping_type_check)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::ordering_type_check)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::set_operation_types_compatible)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::constant_evaluator)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::name_comparator)>::Stored, bool>;
    friend struct FieldCodec<CheckAnalysisSettings>;
    friend struct FieldRead<CheckAnalysisSettingsStored>;
    explicit CheckAnalysisSettingsStored(std::tuple<typename FieldCodec<decltype(CheckAnalysisSettings::grouping_type_check)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::ordering_type_check)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::set_operation_types_compatible)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::constant_evaluator)>::Stored, typename FieldCodec<decltype(CheckAnalysisSettings::name_comparator)>::Stored, bool> &&values) noexcept : fields_(std::move(values)) {}
public:
    CheckAnalysisSettingsStored(CheckAnalysisSettingsStored &&) noexcept = default;
    CheckAnalysisSettingsStored(const CheckAnalysisSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<CheckAnalysisSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const CheckAnalysisSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const CheckAnalysisSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<CheckAnalysisSettings> {
    using Stored = CheckAnalysisSettingsStored;
    static Stored store(PlanningOwnerAccess &access, CheckAnalysisSettings value) {
        return Stored({FieldCodec<decltype(CheckAnalysisSettings::grouping_type_check)>::store(access, value.grouping_type_check), FieldCodec<decltype(CheckAnalysisSettings::ordering_type_check)>::store(access, value.ordering_type_check), FieldCodec<decltype(CheckAnalysisSettings::set_operation_types_compatible)>::store(access, value.set_operation_types_compatible), FieldCodec<decltype(CheckAnalysisSettings::constant_evaluator)>::store(access, value.constant_evaluator), FieldCodec<decltype(CheckAnalysisSettings::name_comparator)>::store(access, value.name_comparator), value.native_bigint_slice_counts});
    }
};
template<> struct FieldRead<CheckAnalysisSettingsStored> {
    using Local = CheckAnalysisSettings;
    static Local read(PlanningOwnerAccess &access, const CheckAnalysisSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(CheckAnalysisSettings::grouping_type_check)>::Stored>::read(access, value.fields_.get<0>()), FieldRead<typename FieldCodec<decltype(CheckAnalysisSettings::ordering_type_check)>::Stored>::read(access, value.fields_.get<1>()), FieldRead<typename FieldCodec<decltype(CheckAnalysisSettings::set_operation_types_compatible)>::Stored>::read(access, value.fields_.get<2>()), FieldRead<typename FieldCodec<decltype(CheckAnalysisSettings::constant_evaluator)>::Stored>::read(access, value.fields_.get<3>()), FieldRead<typename FieldCodec<decltype(CheckAnalysisSettings::name_comparator)>::Stored>::read(access, value.fields_.get<4>()), value.fields_.get<5>()};
    }
};
// CheckAnalysis.scala's ordered validation and successful-analysis lifecycle.
class Filter;
class CheckAnalysis {
    friend class ResolveReferences;
public:
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    template<class Error> void set_preempted_error(Error error, std::optional<int> priority = {}) const {
        deferred_error().set(std::move(error), priority);
    }
    PlanningFailure::Ptr preempted_error() const { return deferred_error().get_error_opt(); }
    CheckAnalysis(const CheckAnalysis &) = delete;
    CheckAnalysis &operator=(const CheckAnalysis &) = delete;
    virtual ~CheckAnalysis() = default;
    using ExtendedCheck = PlanningClosure<void(const LogicalPlan::Ptr &)>;
    virtual std::vector<ExtendedCheck> extended_check_rules() const { return {}; }
    virtual void check_analysis(const LogicalPlan::Ptr &) const;
    virtual void check_analysis0(const LogicalPlan::Ptr &) const;
    [[noreturn]] static void fail_non_boolean_filter(const Filter &);
    void check_subquery_expression(const LogicalPlan::Ptr &, const PlanningBorrow<const SubqueryExpression<LogicalPlan>> &) const;
    inline static const TreeNodeTag<bool> data_type_mismatch_error{"dataTypeMismatchError"};
    inline static const TreeNodeTag<bool> invalid_format_error{"invalidFormatError"};
protected:
    using GCBase = std::tuple<SubqueryValidationSettingsStored, CheckAnalysisSettingsStored, PreemptedError>;
    static GCBase prepare_base(PlanningOwnerAccess &access, SubqueryValidationSettings settings, CheckAnalysisSettings checks) {
        return {FieldCodec<SubqueryValidationSettings>::store(access, std::move(settings)),
            FieldCodec<CheckAnalysisSettings>::store(access, std::move(checks)), PreemptedError{}};
    }
    CheckAnalysis(PlanningOwnerAccess &, GCBase &&base) noexcept : fields_(std::move(base)) {}
    virtual PlanningBorrow<const CatalogManager> catalog_manager() const {
        throw UnsupportedAnalysisPath("CheckAnalysis CatalogManager unavailable");
    }
    virtual bool is_view(const std::vector<std::string> &) const = 0;
    static void check_trailing_comma_in_select(const LogicalPlan::Ptr &, bool star_removed = false);
    duckdb::Value evaluate_constant(const Expression::Ptr &) const;
    void clear_preempted_error() const { deferred_error().clear(); }
private:
    void check_limit_like_clause(const std::string &, const Expression::Ptr &) const;
    void fail_type_check(const Expression::Ptr &, const TypeCheckResult &) const;
    static Expression::Children get_all_expressions(const LogicalPlan::Ptr &);
    static void check_collected_metrics(const LogicalPlan::Ptr &);
    SubqueryValidationSettings subquery_settings_value() const { auto access = CurrentAccess::get(); return FieldRead<SubqueryValidationSettingsStored>::read(access, fields_.get<0>()); }
    CheckAnalysisSettings checks_value() const { auto access = CurrentAccess::get(); return FieldRead<CheckAnalysisSettingsStored>::read(access, fields_.get<1>()); }
    PreemptedError &deferred_error() const { return fields_.get<2>(); }
    mutable PlanningFields<SubqueryValidationSettingsStored, CheckAnalysisSettingsStored, PreemptedError> fields_;
};
} // namespace lemo::catalyst
