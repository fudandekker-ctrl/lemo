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
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
namespace cspark::catalyst {
struct PredicateSubqueryRewriteOptions {
    DomainJoinRewriteOptions domain;
    bool legacy_exists_in_incorrect_count_handling = false;
    bool decorrelate_predicate_subqueries_in_join_condition = true;
    bool optimize_uncorrelated_in_subqueries_in_join_condition = true;
    bool wrap_exists_in_aggregate_function = true;
    PlanningClosure<PlanningBorrow<const AggregateFunction>(Expression::Ptr)> first;
};
class PredicateSubqueryRewriteOptionsStored {
    friend struct FieldCodec<PredicateSubqueryRewriteOptions>;
    friend struct FieldRead<PredicateSubqueryRewriteOptionsStored>;
    using S0 = typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::domain)>::Stored;
    using S1 = typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::legacy_exists_in_incorrect_count_handling)>::Stored;
    using S2 = typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::decorrelate_predicate_subqueries_in_join_condition)>::Stored;
    using S3 = typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::optimize_uncorrelated_in_subqueries_in_join_condition)>::Stored;
    using S4 = typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::wrap_exists_in_aggregate_function)>::Stored;
    using S5 = typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::first)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5>;
    explicit PredicateSubqueryRewriteOptionsStored(std::tuple<S0, S1, S2, S3, S4, S5> &&values) noexcept : fields_(std::move(values)) {}
public:
    PredicateSubqueryRewriteOptionsStored(PredicateSubqueryRewriteOptionsStored &&) noexcept = default;
    PredicateSubqueryRewriteOptionsStored(const PredicateSubqueryRewriteOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<PredicateSubqueryRewriteOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PredicateSubqueryRewriteOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PredicateSubqueryRewriteOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<PredicateSubqueryRewriteOptions> {
    using Stored = PredicateSubqueryRewriteOptionsStored;
    static Stored store(PlanningOwnerAccess &access, PredicateSubqueryRewriteOptions value) {
        return Stored({FieldCodec<decltype(PredicateSubqueryRewriteOptions::domain)>::store(access, std::move(value.domain)),
            FieldCodec<decltype(PredicateSubqueryRewriteOptions::legacy_exists_in_incorrect_count_handling)>::store(access, std::move(value.legacy_exists_in_incorrect_count_handling)),
            FieldCodec<decltype(PredicateSubqueryRewriteOptions::decorrelate_predicate_subqueries_in_join_condition)>::store(access, std::move(value.decorrelate_predicate_subqueries_in_join_condition)),
            FieldCodec<decltype(PredicateSubqueryRewriteOptions::optimize_uncorrelated_in_subqueries_in_join_condition)>::store(access, std::move(value.optimize_uncorrelated_in_subqueries_in_join_condition)),
            FieldCodec<decltype(PredicateSubqueryRewriteOptions::wrap_exists_in_aggregate_function)>::store(access, std::move(value.wrap_exists_in_aggregate_function)),
            FieldCodec<decltype(PredicateSubqueryRewriteOptions::first)>::store(access, std::move(value.first))});
    }
};
template<> struct FieldRead<PredicateSubqueryRewriteOptionsStored> {
    using Local = PredicateSubqueryRewriteOptions;
    static Local read(PlanningOwnerAccess &access, const PredicateSubqueryRewriteOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::domain)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::legacy_exists_in_incorrect_count_handling)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::decorrelate_predicate_subqueries_in_join_condition)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::optimize_uncorrelated_in_subqueries_in_join_condition)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::wrap_exists_in_aggregate_function)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(PredicateSubqueryRewriteOptions::first)>::Stored>::read(access, value.fields_.get<5>())};
    }
};

class RewritePredicateSubquery final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<PredicateSubqueryRewriteOptionsStored> fields; };
    friend struct NodeFactory<RewritePredicateSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, PredicateSubqueryRewriteOptions options) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery");

        return {std::move(name), {FieldCodec<PredicateSubqueryRewriteOptions>::store(access, std::move(options))}};
    }
public:
    RewritePredicateSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    static bool expr_contains_aggregate_in_subquery(const Expression &);
    static bool exprs_contains_aggregate_in_subquery(const Expression::Children &);
private:
    struct Rewritten { std::optional<Expression::Ptr> expression; Ptr plan; LogicalPlan::Attributes attributes; };
    static Ptr dedup_subquery(const Ptr &,const Ptr &,const std::optional<Expression::Children> &,
        const std::optional<Expression::Ptr> & = {});
    Ptr domain(const Ptr &,const Ptr &,const std::optional<Expression::Ptr> &) const;
    Ptr build_join(const Ptr &,const Ptr &,JoinType::Ptr,const std::optional<Expression::Ptr> &,const std::shared_ptr<const HintInfo> &) const;
    Expression::Children in_conditions(const InSubquery &,const Ptr &,bool value_context) const;
    Rewritten rewrite_existential(const Expression::Children &,const Ptr &) const;
    Ptr handle_unary(const PlanningBorrow<const UnaryNode> &) const;
    PredicateSubqueryRewriteOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<PredicateSubqueryRewriteOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<PredicateSubqueryRewriteOptionsStored> fields_;
};
} // namespace cspark::catalyst
