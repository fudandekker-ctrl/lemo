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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/optimizer/join_selection_helper.hpp"

namespace cspark::catalyst {
struct LeftSemiAntiPushDownOptions {
    JoinSelectionOptions join_selection;
    ExtractEquiJoinKeys::DefaultLiteralFactory default_literal;
    JoinSelectionHelper::HashKeySupport hash_key_support;
    CommutativeOptions conjunction;
};
class PushDownLeftSemiAntiJoin final : public Rule<LogicalPlan>, public PredicateHelper {
public:
    explicit PushDownLeftSemiAntiJoin(LeftSemiAntiPushDownOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin"), options_(std::move(options)) {}
    Ptr apply(const Ptr &plan) const override;
private:
    static bool can_push_through_condition(const LogicalPlan::Children &, const std::optional<Expression::Ptr> &, const LogicalPlan &);
    Expression::Ptr conjunction(const Expression::Children &) const;
    Ptr push_down_join(const std::shared_ptr<const Join> &, const std::function<bool(const Expression::Ptr &)> &,
        const std::function<Expression::Ptr(const Expression::Children &)> &) const;
    const LeftSemiAntiPushDownOptions options_;
};
class PushLeftSemiLeftAntiThroughJoin final : public Rule<LogicalPlan>, public PredicateHelper {
public:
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
