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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
namespace lemo::catalyst {
// Query-owned native binding; no evaluator or connection is stored in the LP.
using CorrelationComparisonBinder = PlanningClosure<PlanningBorrow<const BinaryComparison>(PlanningBorrow<const BinaryComparison>)>;
struct DomainJoinRewriteOptions {
    bool decorrelate_set_ops_enabled = true;
    CorrelationComparisonBinder bind_comparison;
};
class DomainJoinRewriteOptionsStored {
    friend struct FieldCodec<DomainJoinRewriteOptions>;
    friend struct FieldRead<DomainJoinRewriteOptionsStored>;
    using S0 = typename FieldCodec<decltype(DomainJoinRewriteOptions::decorrelate_set_ops_enabled)>::Stored;
    using S1 = typename FieldCodec<decltype(DomainJoinRewriteOptions::bind_comparison)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit DomainJoinRewriteOptionsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    DomainJoinRewriteOptionsStored(DomainJoinRewriteOptionsStored &&) noexcept = default;
    DomainJoinRewriteOptionsStored(const DomainJoinRewriteOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<DomainJoinRewriteOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const DomainJoinRewriteOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const DomainJoinRewriteOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<DomainJoinRewriteOptions> {
    using Stored = DomainJoinRewriteOptionsStored;
    static Stored store(PlanningOwnerAccess &access, DomainJoinRewriteOptions value) {
        return Stored({FieldCodec<decltype(DomainJoinRewriteOptions::decorrelate_set_ops_enabled)>::store(access, std::move(value.decorrelate_set_ops_enabled)),
            FieldCodec<decltype(DomainJoinRewriteOptions::bind_comparison)>::store(access, std::move(value.bind_comparison))});
    }
};
template<> struct FieldRead<DomainJoinRewriteOptionsStored> {
    using Local = DomainJoinRewriteOptions;
    static Local read(PlanningOwnerAccess &access, const DomainJoinRewriteOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(DomainJoinRewriteOptions::decorrelate_set_ops_enabled)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(DomainJoinRewriteOptions::bind_comparison)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

struct DecorrelateInnerQueryServices {
    DomainJoinRewriteOptions domain;
    bool decorrelate_join_predicate_enabled = true;
    bool decorrelate_union_or_set_op_under_limit_enabled = true;
    // DuckDB owns generated window/arithmetic and empty-input aggregate values.
    PlanningClosure<PlanningBorrow<const WindowExpression>(Expression::Children, SortOrder::Ordering)> row_number;
    PlanningClosure<Expression::Ptr(Expression::Ptr, Expression::Ptr)> add_offset_limit;
    PlanningClosure<AttributeMap<Expression::Ptr>(const Aggregate &)> eval_aggregate_on_zero_tuples;
};
class DecorrelateInnerQueryServicesStored {
    friend struct FieldCodec<DecorrelateInnerQueryServices>;
    friend struct FieldRead<DecorrelateInnerQueryServicesStored>;
    using S0 = typename FieldCodec<decltype(DecorrelateInnerQueryServices::domain)>::Stored;
    using S1 = typename FieldCodec<decltype(DecorrelateInnerQueryServices::decorrelate_join_predicate_enabled)>::Stored;
    using S2 = typename FieldCodec<decltype(DecorrelateInnerQueryServices::decorrelate_union_or_set_op_under_limit_enabled)>::Stored;
    using S3 = typename FieldCodec<decltype(DecorrelateInnerQueryServices::row_number)>::Stored;
    using S4 = typename FieldCodec<decltype(DecorrelateInnerQueryServices::add_offset_limit)>::Stored;
    using S5 = typename FieldCodec<decltype(DecorrelateInnerQueryServices::eval_aggregate_on_zero_tuples)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5>;
    explicit DecorrelateInnerQueryServicesStored(std::tuple<S0, S1, S2, S3, S4, S5> &&values) noexcept : fields_(std::move(values)) {}
public:
    DecorrelateInnerQueryServicesStored(DecorrelateInnerQueryServicesStored &&) noexcept = default;
    DecorrelateInnerQueryServicesStored(const DecorrelateInnerQueryServicesStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<DecorrelateInnerQueryServicesStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const DecorrelateInnerQueryServicesStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const DecorrelateInnerQueryServicesStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<DecorrelateInnerQueryServices> {
    using Stored = DecorrelateInnerQueryServicesStored;
    static Stored store(PlanningOwnerAccess &access, DecorrelateInnerQueryServices value) {
        return Stored({FieldCodec<decltype(DecorrelateInnerQueryServices::domain)>::store(access, std::move(value.domain)),
            FieldCodec<decltype(DecorrelateInnerQueryServices::decorrelate_join_predicate_enabled)>::store(access, std::move(value.decorrelate_join_predicate_enabled)),
            FieldCodec<decltype(DecorrelateInnerQueryServices::decorrelate_union_or_set_op_under_limit_enabled)>::store(access, std::move(value.decorrelate_union_or_set_op_under_limit_enabled)),
            FieldCodec<decltype(DecorrelateInnerQueryServices::row_number)>::store(access, std::move(value.row_number)),
            FieldCodec<decltype(DecorrelateInnerQueryServices::add_offset_limit)>::store(access, std::move(value.add_offset_limit)),
            FieldCodec<decltype(DecorrelateInnerQueryServices::eval_aggregate_on_zero_tuples)>::store(access, std::move(value.eval_aggregate_on_zero_tuples))});
    }
};
template<> struct FieldRead<DecorrelateInnerQueryServicesStored> {
    using Local = DecorrelateInnerQueryServices;
    static DomainJoinRewriteOptions domain(PlanningOwnerAccess &access, const DecorrelateInnerQueryServicesStored &value) {
        return FieldRead<typename FieldCodec<DomainJoinRewriteOptions>::Stored>::read(access, value.fields_.get<0>());
    }
    static Local read(PlanningOwnerAccess &access, const DecorrelateInnerQueryServicesStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(DecorrelateInnerQueryServices::domain)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(DecorrelateInnerQueryServices::decorrelate_join_predicate_enabled)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(DecorrelateInnerQueryServices::decorrelate_union_or_set_op_under_limit_enabled)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(DecorrelateInnerQueryServices::row_number)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(DecorrelateInnerQueryServices::add_offset_limit)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(DecorrelateInnerQueryServices::eval_aggregate_on_zero_tuples)>::Stored>::read(access, value.fields_.get<5>())};
    }
};

// Source object mechanisms; services bind computation, never plan globally.
class DecorrelateInnerQuery {
public:
    static std::pair<LogicalPlan::Ptr, Expression::Children> apply(const LogicalPlan::Ptr &inner_plan,
        const LogicalPlan::Ptr &outer_plan, const DecorrelateInnerQueryServices &, bool handle_count_bug = false);
    static bool can_pull_up_over_agg(const Expression::Ptr &);
    static std::pair<LogicalPlan::Ptr, Expression::Children> deduplicate(
        const LogicalPlan::Ptr &, const Expression::Children &, const AttributeSet &outer_output);
    static Expression::Children push_domain_conditions_through_set_operation(
        const Expression::Children &, const LogicalPlan::Ptr &set_operation, const LogicalPlan::Ptr &child,
        const CorrelationComparisonBinder &);
    static Expression::Children push_domain_conditions_through_semi_anti_join(
        const Expression::Children &, const Join &, const DomainJoinRewriteOptions &);
    static LogicalPlan::Ptr rewrite_domain_joins(const LogicalPlan::Ptr &outer_plan,
        const LogicalPlan::Ptr &inner_plan, const Expression::Children &, const DomainJoinRewriteOptions &);
};
} // namespace lemo::catalyst
