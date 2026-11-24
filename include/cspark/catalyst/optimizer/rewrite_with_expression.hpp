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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/with.hpp"
#include <unordered_set>
namespace cspark::catalyst {
struct RewriteWithExpressionOptions {
    bool use_common_expr_id_for_alias = true;
    bool testing = false;
};
class RewriteWithExpressionOptionsStored {
    friend struct FieldCodec<RewriteWithExpressionOptions>;
    friend struct FieldRead<RewriteWithExpressionOptionsStored>;
    using S0 = typename FieldCodec<decltype(RewriteWithExpressionOptions::use_common_expr_id_for_alias)>::Stored;
    using S1 = typename FieldCodec<decltype(RewriteWithExpressionOptions::testing)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit RewriteWithExpressionOptionsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    RewriteWithExpressionOptionsStored(RewriteWithExpressionOptionsStored &&) noexcept = default;
    RewriteWithExpressionOptionsStored(const RewriteWithExpressionOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<RewriteWithExpressionOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const RewriteWithExpressionOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const RewriteWithExpressionOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<RewriteWithExpressionOptions> {
    using Stored = RewriteWithExpressionOptionsStored;
    static Stored store(PlanningOwnerAccess &access, RewriteWithExpressionOptions value) {
        return Stored({FieldCodec<decltype(RewriteWithExpressionOptions::use_common_expr_id_for_alias)>::store(access, std::move(value.use_common_expr_id_for_alias)),
            FieldCodec<decltype(RewriteWithExpressionOptions::testing)>::store(access, std::move(value.testing))});
    }
};
template<> struct FieldRead<RewriteWithExpressionOptionsStored> {
    using Local = RewriteWithExpressionOptions;
    static Local read(PlanningOwnerAccess &access, const RewriteWithExpressionOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(RewriteWithExpressionOptions::use_common_expr_id_for_alias)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(RewriteWithExpressionOptions::testing)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

class RewriteWithExpression final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<RewriteWithExpressionOptionsStored> fields; };
    friend struct NodeFactory<RewriteWithExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, RewriteWithExpressionOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.RewriteWithExpression");

        return {std::move(name), {FieldCodec<RewriteWithExpressionOptions>::store(access, std::move(options))}};
    }
public:
    RewriteWithExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    struct IdHash {
        size_t operator()(const CommonExpressionId &id) const {
            return std::hash<int64_t>{}(id.id) ^ (static_cast<size_t>(id.canonicalized) << 1);
        }
    };
    using IdSet = std::unordered_set<CommonExpressionId, IdHash>;
    using CommonExpressions = std::vector<std::vector<std::pair<PlanningBorrow<const Alias>, int64_t>>>;
    Ptr apply_internal(const Ptr &) const;
    Expression::Ptr rewrite(const Expression::Ptr &, const LogicalPlan::Children &, CommonExpressions &, const IdSet &, bool nested = false) const;
    RewriteWithExpressionOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<RewriteWithExpressionOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<RewriteWithExpressionOptionsStored> fields_;
};
} // namespace cspark::catalyst
