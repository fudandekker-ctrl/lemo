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
#include "cspark/catalyst/optimizer/star_schema_detection.hpp"
#include <set>
#include <functional>

namespace cspark::catalyst {
struct CostBasedJoinReorderOptions {
    bool join_reorder_enabled = false;
    int32_t dp_threshold = 12;
    double cardinality_weight = 0.7;
    bool dp_star_filter = false;
    StarSchemaDetectionOptions star_schema;
    // Language adapter for source Logging.logDebug, disabled unless supplied.
    std::function<void(const std::string &)> debug_log;
    void validate() const;
};
struct Cost {
    BigInt card, size;
    Cost operator+(const Cost &other) const { return {card + other.card, size + other.size}; }
};
using JoinItemIds = std::set<int32_t>;
struct JoinGraphInfo { JoinItemIds star_joins, non_star_joins; };
struct JoinReorderDPFilters {
    using ItemIndex = std::vector<std::pair<LogicalPlan::Ptr, int32_t>>;
    static std::optional<JoinGraphInfo> build_join_graph_info(const CostBasedJoinReorderOptions &,
        const std::vector<LogicalPlan::Ptr> &, const ExpressionSet &, const ItemIndex &);
    static bool star_join_filter(const JoinItemIds &, const JoinItemIds &, const JoinGraphInfo &);
};
// Source OrderedJoin marker is a real BinaryNode, not another planner model.
// It intentionally has no INNER_LIKE_JOIN own pattern and is removed by apply.
class OrderedJoin final : public BinaryNode {
public:
    OrderedJoin(Ptr left, Ptr right, JoinType::Ptr type, std::optional<Expression::Ptr> condition);
    const JoinType::Ptr &join_type() const { return join_type_; }
    const std::optional<Expression::Ptr> &condition() const { return condition_; }
    Attributes output() const override;
    std::string node_name() const override { return "OrderedJoin"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return condition_ ? Expressions{*condition_} : Expressions{}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const JoinType::Ptr join_type_;
    const std::optional<Expression::Ptr> condition_;
};
class JoinReorderDP final : public PredicateHelper {
public:
    struct JoinPlan {
        JoinItemIds item_ids;
        LogicalPlan::Ptr plan;
        ExpressionSet join_conditions;
        Cost plan_cost;
        Cost root_cost(const CostBasedJoinReorderOptions &) const;
        bool better_than(const JoinPlan &, const CostBasedJoinReorderOptions &) const;
    };
    static LogicalPlan::Ptr search(const CostBasedJoinReorderOptions &, const std::vector<LogicalPlan::Ptr> &,
        const ExpressionSet &, const LogicalPlan::Attributes &);
private:
    static std::optional<JoinPlan> build_join(const JoinPlan &, const JoinPlan &, const CostBasedJoinReorderOptions &,
        const ExpressionSet &, const AttributeSet &, const std::optional<JoinGraphInfo> &);
};
class CostBasedJoinReorder final : public Rule<LogicalPlan>, public PredicateHelper {
public:
    explicit CostBasedJoinReorder(CostBasedJoinReorderOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.CostBasedJoinReorder"), options_(std::move(options)) { options_.validate(); }
    Ptr apply(const Ptr &) const override;
private:
    using Items = std::vector<Ptr>;
    static std::pair<Items, ExpressionSet> extract_inner_joins(const Ptr &);
    static Ptr replace_with_ordered_join(const Ptr &);
    Ptr reorder(const Ptr &, const LogicalPlan::Attributes &) const;
    const CostBasedJoinReorderOptions options_;
};
} // namespace cspark::catalyst
