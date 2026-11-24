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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
struct SubqueryValidationSettings {
    bool scalar_subquery_use_single_join = true;
    bool legacy_scalar_group_by_non_equality = false;
    bool allow_group_by_column_equal_to_constant = true;
    bool decorrelate_inner_query_enabled = true;
    bool decorrelate_inner_query_enabled_for_exists_in = true;
    bool decorrelate_set_ops_enabled = true;
    bool decorrelate_limit_enabled = true;
    bool decorrelate_offset_enabled = true;
    bool optimize_one_row_relation_subquery = true;
    PlanningClosure<void(const std::string &)> warning_sink;
};
class SubqueryValidationSettingsStored {
    using Fields = PlanningFields<bool, bool, bool, bool, bool, bool, bool, bool, bool, typename FieldCodec<decltype(SubqueryValidationSettings::warning_sink)>::Stored>;
    friend struct FieldCodec<SubqueryValidationSettings>;
    friend struct FieldRead<SubqueryValidationSettingsStored>;
    explicit SubqueryValidationSettingsStored(std::tuple<bool, bool, bool, bool, bool, bool, bool, bool, bool, typename FieldCodec<decltype(SubqueryValidationSettings::warning_sink)>::Stored> &&values) noexcept : fields_(std::move(values)) {}
public:
    SubqueryValidationSettingsStored(SubqueryValidationSettingsStored &&) noexcept = default;
    SubqueryValidationSettingsStored(const SubqueryValidationSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<SubqueryValidationSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const SubqueryValidationSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const SubqueryValidationSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<SubqueryValidationSettings> {
    using Stored = SubqueryValidationSettingsStored;
    static Stored store(PlanningOwnerAccess &access, SubqueryValidationSettings value) {
        return Stored({value.scalar_subquery_use_single_join, value.legacy_scalar_group_by_non_equality, value.allow_group_by_column_equal_to_constant, value.decorrelate_inner_query_enabled, value.decorrelate_inner_query_enabled_for_exists_in, value.decorrelate_set_ops_enabled, value.decorrelate_limit_enabled, value.decorrelate_offset_enabled, value.optimize_one_row_relation_subquery, FieldCodec<decltype(SubqueryValidationSettings::warning_sink)>::store(access, value.warning_sink)});
    }
};
template<> struct FieldRead<SubqueryValidationSettingsStored> {
    using Local = SubqueryValidationSettings;
    static Local read(PlanningOwnerAccess &access, const SubqueryValidationSettingsStored &value) {
        value.pin_into(access);
        return {value.fields_.get<0>(), value.fields_.get<1>(), value.fields_.get<2>(), value.fields_.get<3>(), value.fields_.get<4>(), value.fields_.get<5>(), value.fields_.get<6>(), value.fields_.get<7>(), value.fields_.get<8>(), FieldRead<typename FieldCodec<decltype(SubqueryValidationSettings::warning_sink)>::Stored>::read(access, value.fields_.get<9>())};
    }
};
class ValidateSubqueryExpression : public execution::PlanningHeapObject {
public:
private:
    struct GCArgs { std::tuple<SubqueryValidationSettingsStored> fields; };
    friend struct NodeFactory<ValidateSubqueryExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, SubqueryValidationSettings settings = {}) {
        return {{FieldCodec<SubqueryValidationSettings>::store(access, std::move(settings))}};
    }
public:
    ValidateSubqueryExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    void apply(const LogicalPlan::Ptr &, const PlanningBorrow<const SubqueryExpression<LogicalPlan>> &) const;
private:
    void check_correlations_in_subquery(const LogicalPlan::Ptr &, bool is_scalar = false, bool is_lateral = false) const;
    SubqueryValidationSettings settings_value() const { auto access = CurrentAccess::get(); return FieldRead<SubqueryValidationSettingsStored>::read(access, fields_.get<0>()); }
    PlanningFields<SubqueryValidationSettingsStored> fields_;
};
} // namespace cspark::catalyst
