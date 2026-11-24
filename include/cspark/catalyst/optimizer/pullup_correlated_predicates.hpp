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
namespace cspark::catalyst {
struct PullupCorrelatedPredicatesOptions {
    bool decorrelate_inner_query_enabled = true;
    bool legacy_scalar_subquery_count_bug_handling = false;
    bool scalar_subquery_use_single_join = true;
    bool legacy_exists_in_incorrect_count_handling = false;
    bool decorrelate_predicate_subqueries_in_join_condition = true;
};
class PullupCorrelatedPredicatesOptionsStored {
    friend struct FieldCodec<PullupCorrelatedPredicatesOptions>;
    friend struct FieldRead<PullupCorrelatedPredicatesOptionsStored>;
    using S0 = typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::decorrelate_inner_query_enabled)>::Stored;
    using S1 = typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::legacy_scalar_subquery_count_bug_handling)>::Stored;
    using S2 = typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::scalar_subquery_use_single_join)>::Stored;
    using S3 = typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::legacy_exists_in_incorrect_count_handling)>::Stored;
    using S4 = typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::decorrelate_predicate_subqueries_in_join_condition)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4>;
    explicit PullupCorrelatedPredicatesOptionsStored(std::tuple<S0, S1, S2, S3, S4> &&values) noexcept : fields_(std::move(values)) {}
public:
    PullupCorrelatedPredicatesOptionsStored(PullupCorrelatedPredicatesOptionsStored &&) noexcept = default;
    PullupCorrelatedPredicatesOptionsStored(const PullupCorrelatedPredicatesOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<PullupCorrelatedPredicatesOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PullupCorrelatedPredicatesOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PullupCorrelatedPredicatesOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<PullupCorrelatedPredicatesOptions> {
    using Stored = PullupCorrelatedPredicatesOptionsStored;
    static Stored store(PlanningOwnerAccess &access, PullupCorrelatedPredicatesOptions value) {
        return Stored({FieldCodec<decltype(PullupCorrelatedPredicatesOptions::decorrelate_inner_query_enabled)>::store(access, std::move(value.decorrelate_inner_query_enabled)),
            FieldCodec<decltype(PullupCorrelatedPredicatesOptions::legacy_scalar_subquery_count_bug_handling)>::store(access, std::move(value.legacy_scalar_subquery_count_bug_handling)),
            FieldCodec<decltype(PullupCorrelatedPredicatesOptions::scalar_subquery_use_single_join)>::store(access, std::move(value.scalar_subquery_use_single_join)),
            FieldCodec<decltype(PullupCorrelatedPredicatesOptions::legacy_exists_in_incorrect_count_handling)>::store(access, std::move(value.legacy_exists_in_incorrect_count_handling)),
            FieldCodec<decltype(PullupCorrelatedPredicatesOptions::decorrelate_predicate_subqueries_in_join_condition)>::store(access, std::move(value.decorrelate_predicate_subqueries_in_join_condition))});
    }
};
template<> struct FieldRead<PullupCorrelatedPredicatesOptionsStored> {
    using Local = PullupCorrelatedPredicatesOptions;
    static Local read(PlanningOwnerAccess &access, const PullupCorrelatedPredicatesOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::decorrelate_inner_query_enabled)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::legacy_scalar_subquery_count_bug_handling)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::scalar_subquery_use_single_join)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::legacy_exists_in_incorrect_count_handling)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(PullupCorrelatedPredicatesOptions::decorrelate_predicate_subqueries_in_join_condition)>::Stored>::read(access, value.fields_.get<4>())};
    }
};

class PullupCorrelatedPredicates final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<DecorrelateInnerQueryServicesStored, PullupCorrelatedPredicatesOptionsStored> fields; };
    friend struct NodeFactory<PullupCorrelatedPredicates>;
    static GCArgs prepare(PlanningOwnerAccess &access, DecorrelateInnerQueryServices services, PullupCorrelatedPredicatesOptions options = {}) {
        return {"org.apache.spark.sql.catalyst.optimizer.PullupCorrelatedPredicates",
            {FieldCodec<DecorrelateInnerQueryServices>::store(access, std::move(services)), FieldCodec<PullupCorrelatedPredicatesOptions>::store(access, std::move(options))}};
    }
public:
    PullupCorrelatedPredicates(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    static std::pair<Ptr,Expression::Children> pull_out_correlated_predicates(const Ptr &, const Ptr &);
    static bool guaranteed_to_return_one_row(const Ptr &);
    Ptr rewrite_subqueries(const Ptr &) const;
    DecorrelateInnerQueryServices services() const { auto access = CurrentAccess::get(); return FieldRead<DecorrelateInnerQueryServicesStored>::read(access, fields_.get<0>()); }
    PullupCorrelatedPredicatesOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<PullupCorrelatedPredicatesOptionsStored>::read(access, fields_.get<1>()); }
    PlanningFields<DecorrelateInnerQueryServicesStored, PullupCorrelatedPredicatesOptionsStored> fields_;
};
} // namespace cspark::catalyst
