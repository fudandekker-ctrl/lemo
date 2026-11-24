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
#include "cspark/catalyst/optimizer/join_selection_helper.hpp"

namespace cspark::catalyst {
struct LeftSemiAntiPushDownOptions {
    JoinSelectionOptions join_selection;
    ExtractEquiJoinKeys::DefaultLiteralFactory default_literal;
    JoinSelectionHelper::HashKeySupport hash_key_support;
    CommutativeOptions conjunction;
};
class LeftSemiAntiPushDownOptionsStored {
    friend struct FieldCodec<LeftSemiAntiPushDownOptions>;
    friend struct FieldRead<LeftSemiAntiPushDownOptionsStored>;
    using S0 = typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::join_selection)>::Stored;
    using S1 = typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::default_literal)>::Stored;
    using S2 = typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::hash_key_support)>::Stored;
    using S3 = typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::conjunction)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3>;
    explicit LeftSemiAntiPushDownOptionsStored(std::tuple<S0, S1, S2, S3> &&values) noexcept : fields_(std::move(values)) {}
public:
    LeftSemiAntiPushDownOptionsStored(LeftSemiAntiPushDownOptionsStored &&) noexcept = default;
    LeftSemiAntiPushDownOptionsStored(const LeftSemiAntiPushDownOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<LeftSemiAntiPushDownOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const LeftSemiAntiPushDownOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const LeftSemiAntiPushDownOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<LeftSemiAntiPushDownOptions> {
    using Stored = LeftSemiAntiPushDownOptionsStored;
    static Stored store(PlanningOwnerAccess &access, LeftSemiAntiPushDownOptions value) {
        return Stored({FieldCodec<decltype(LeftSemiAntiPushDownOptions::join_selection)>::store(access, std::move(value.join_selection)),
            FieldCodec<decltype(LeftSemiAntiPushDownOptions::default_literal)>::store(access, std::move(value.default_literal)),
            FieldCodec<decltype(LeftSemiAntiPushDownOptions::hash_key_support)>::store(access, std::move(value.hash_key_support)),
            FieldCodec<decltype(LeftSemiAntiPushDownOptions::conjunction)>::store(access, std::move(value.conjunction))});
    }
};
template<> struct FieldRead<LeftSemiAntiPushDownOptionsStored> {
    using Local = LeftSemiAntiPushDownOptions;
    static Local read(PlanningOwnerAccess &access, const LeftSemiAntiPushDownOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::join_selection)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::default_literal)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::hash_key_support)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(LeftSemiAntiPushDownOptions::conjunction)>::Stored>::read(access, value.fields_.get<3>())};
    }
};

class PushDownLeftSemiAntiJoin final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<LeftSemiAntiPushDownOptionsStored> fields; };
    friend struct NodeFactory<PushDownLeftSemiAntiJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access, LeftSemiAntiPushDownOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin");

        return {std::move(name), {FieldCodec<LeftSemiAntiPushDownOptions>::store(access, std::move(options))}};
    }
public:
    PushDownLeftSemiAntiJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &plan) const override;
private:
    static bool can_push_through_condition(const LogicalPlan::Children &, const std::optional<Expression::Ptr> &, const LogicalPlan &);
    Expression::Ptr conjunction(const Expression::Children &) const;
    Ptr push_down_join(const PlanningBorrow<const Join> &, const std::function<bool(const Expression::Ptr &)> &,
        const std::function<Expression::Ptr(const Expression::Children &)> &) const;
    LeftSemiAntiPushDownOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<LeftSemiAntiPushDownOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<LeftSemiAntiPushDownOptionsStored> fields_;
};
class PushLeftSemiLeftAntiThroughJoin final : public Rule<LogicalPlan>, public PredicateHelper {
private:
    struct GCArgs { std::string rule_name; };
    friend struct NodeFactory<PushLeftSemiLeftAntiThroughJoin>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.optimizer.PushLeftSemiLeftAntiThroughJoin"}; }
public:
    PushLeftSemiLeftAntiThroughJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &plan) const override;
private:
    enum class PushdownDirection { ToLeftBranch, ToRightBranch, None };
    static PushdownDirection push_to(const Join &, const LogicalPlan &, const std::optional<Expression::Ptr> &);
};
} // namespace cspark::catalyst
