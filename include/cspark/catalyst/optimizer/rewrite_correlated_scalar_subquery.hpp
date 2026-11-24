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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/attribute_map.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
namespace cspark::catalyst {
struct ScalarSubqueryRewriteOptions {
    DomainJoinRewriteOptions domain;
    ConstantEvaluator evaluator;
    bool legacy_duplicate_between_input = false;
    bool legacy_incorrect_count_handling = false;
    bool testing = false;
};
class ScalarSubqueryRewriteOptionsStored {
    friend struct FieldCodec<ScalarSubqueryRewriteOptions>;
    friend struct FieldRead<ScalarSubqueryRewriteOptionsStored>;
    using S0 = typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::domain)>::Stored;
    using S1 = typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::evaluator)>::Stored;
    using S2 = typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::legacy_duplicate_between_input)>::Stored;
    using S3 = typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::legacy_incorrect_count_handling)>::Stored;
    using S4 = typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::testing)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4>;
    explicit ScalarSubqueryRewriteOptionsStored(std::tuple<S0, S1, S2, S3, S4> &&values) noexcept : fields_(std::move(values)) {}
public:
    ScalarSubqueryRewriteOptionsStored(ScalarSubqueryRewriteOptionsStored &&) noexcept = default;
    ScalarSubqueryRewriteOptionsStored(const ScalarSubqueryRewriteOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ScalarSubqueryRewriteOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ScalarSubqueryRewriteOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ScalarSubqueryRewriteOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ScalarSubqueryRewriteOptions> {
    using Stored = ScalarSubqueryRewriteOptionsStored;
    static Stored store(PlanningOwnerAccess &access, ScalarSubqueryRewriteOptions value) {
        return Stored({FieldCodec<decltype(ScalarSubqueryRewriteOptions::domain)>::store(access, std::move(value.domain)),
            FieldCodec<decltype(ScalarSubqueryRewriteOptions::evaluator)>::store(access, std::move(value.evaluator)),
            FieldCodec<decltype(ScalarSubqueryRewriteOptions::legacy_duplicate_between_input)>::store(access, std::move(value.legacy_duplicate_between_input)),
            FieldCodec<decltype(ScalarSubqueryRewriteOptions::legacy_incorrect_count_handling)>::store(access, std::move(value.legacy_incorrect_count_handling)),
            FieldCodec<decltype(ScalarSubqueryRewriteOptions::testing)>::store(access, std::move(value.testing))});
    }
};
template<> struct FieldRead<ScalarSubqueryRewriteOptionsStored> {
    using Local = ScalarSubqueryRewriteOptions;
    static Local read(PlanningOwnerAccess &access, const ScalarSubqueryRewriteOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::domain)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::evaluator)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::legacy_duplicate_between_input)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::legacy_incorrect_count_handling)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(ScalarSubqueryRewriteOptions::testing)>::Stored>::read(access, value.fields_.get<4>())};
    }
};

class RewriteCorrelatedScalarSubquery final : public Rule<LogicalPlan>, protected AliasHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<ScalarSubqueryRewriteOptionsStored> fields; };
    friend struct NodeFactory<RewriteCorrelatedScalarSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, ScalarSubqueryRewriteOptions options) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.RewriteCorrelatedScalarSubquery");
        if (!options.evaluator) throw std::invalid_argument("scalar rewrite requires native constant evaluator");
        return {std::move(name), {FieldCodec<ScalarSubqueryRewriteOptions>::store(access, std::move(options))}};
    }
public:
    RewriteCorrelatedScalarSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    struct SplitSubquery {
        LogicalPlan::Children top_part;
        PlanningBorrow<const Filter> having;
        PlanningBorrow<const Aggregate> aggregate;
    };
    static SplitSubquery split_subquery(const LogicalPlan::Ptr &);
    static AttributeMap<Expression::Ptr> eval_aggregate_on_zero_tuples(const Aggregate &, const ConstantEvaluator &);
private:
    using Subqueries = std::vector<PlanningBorrow<const ScalarSubquery>>;
    static Expression::Ptr extract(const Expression::Ptr &, Subqueries &);
    Expression::Ptr try_eval(const Expression::Ptr &) const;
    Expression::Ptr binding_expr(const Expression::Ptr &, const AttributeMap<Expression::Ptr> &) const;
    std::optional<Expression::Ptr> eval_subquery_on_zero_tuples(const Ptr &) const;
    std::pair<Ptr, AttributeMap<AttributePtr>> construct_left_joins(const Ptr &, const Subqueries &) const;
    static Expression::Ptr update_attrs(const Expression::Ptr &, const AttributeMap<AttributePtr> &);
    ScalarSubqueryRewriteOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<ScalarSubqueryRewriteOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<ScalarSubqueryRewriteOptionsStored> fields_;
};
} // namespace cspark::catalyst
