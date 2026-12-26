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
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/optimizer/star_schema_detection.hpp"
#include <set>
#include <functional>

namespace lemo::catalyst {
struct CostBasedJoinReorderOptions {
    bool join_reorder_enabled = false;
    int32_t dp_threshold = 12;
    double cardinality_weight = 0.7;
    bool dp_star_filter = false;
    StarSchemaDetectionOptions star_schema;
    // Language adapter for source Logging.logDebug, disabled unless supplied.
    PlanningClosure<void(const std::string &)> debug_log;
    void validate() const;
};
class CostBasedJoinReorderOptionsStored {
    friend struct FieldCodec<CostBasedJoinReorderOptions>;
    friend struct FieldRead<CostBasedJoinReorderOptionsStored>;
    using S0 = typename FieldCodec<decltype(CostBasedJoinReorderOptions::join_reorder_enabled)>::Stored;
    using S1 = typename FieldCodec<decltype(CostBasedJoinReorderOptions::dp_threshold)>::Stored;
    using S2 = typename FieldCodec<decltype(CostBasedJoinReorderOptions::cardinality_weight)>::Stored;
    using S3 = typename FieldCodec<decltype(CostBasedJoinReorderOptions::dp_star_filter)>::Stored;
    using S4 = typename FieldCodec<decltype(CostBasedJoinReorderOptions::star_schema)>::Stored;
    using S5 = typename FieldCodec<decltype(CostBasedJoinReorderOptions::debug_log)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5>;
    explicit CostBasedJoinReorderOptionsStored(std::tuple<S0, S1, S2, S3, S4, S5> &&values) noexcept : fields_(std::move(values)) {}
public:
    CostBasedJoinReorderOptionsStored(CostBasedJoinReorderOptionsStored &&) noexcept = default;
    CostBasedJoinReorderOptionsStored(const CostBasedJoinReorderOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<CostBasedJoinReorderOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const CostBasedJoinReorderOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const CostBasedJoinReorderOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<CostBasedJoinReorderOptions> {
    using Stored = CostBasedJoinReorderOptionsStored;
    static Stored store(PlanningOwnerAccess &access, CostBasedJoinReorderOptions value) {
        return Stored({FieldCodec<decltype(CostBasedJoinReorderOptions::join_reorder_enabled)>::store(access, std::move(value.join_reorder_enabled)),
            FieldCodec<decltype(CostBasedJoinReorderOptions::dp_threshold)>::store(access, std::move(value.dp_threshold)),
            FieldCodec<decltype(CostBasedJoinReorderOptions::cardinality_weight)>::store(access, std::move(value.cardinality_weight)),
            FieldCodec<decltype(CostBasedJoinReorderOptions::dp_star_filter)>::store(access, std::move(value.dp_star_filter)),
            FieldCodec<decltype(CostBasedJoinReorderOptions::star_schema)>::store(access, std::move(value.star_schema)),
            FieldCodec<decltype(CostBasedJoinReorderOptions::debug_log)>::store(access, std::move(value.debug_log))});
    }
};
template<> struct FieldRead<CostBasedJoinReorderOptionsStored> {
    using Local = CostBasedJoinReorderOptions;
    static Local read(PlanningOwnerAccess &access, const CostBasedJoinReorderOptionsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(CostBasedJoinReorderOptions::join_reorder_enabled)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(CostBasedJoinReorderOptions::dp_threshold)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(CostBasedJoinReorderOptions::cardinality_weight)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(CostBasedJoinReorderOptions::dp_star_filter)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(CostBasedJoinReorderOptions::star_schema)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(CostBasedJoinReorderOptions::debug_log)>::Stored>::read(access, value.fields_.get<5>())};
    }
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
    using StoredCondition = std::optional<cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const JoinType>, StoredCondition> fields;
    };
    friend struct NodeFactory<OrderedJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Ptr, JoinType::Ptr, std::optional<Expression::Ptr>);
public:
    OrderedJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    JoinType::Ptr join_type() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    std::optional<Expression::Ptr> condition() const {
        auto access = CurrentAccess::get();
        const auto &value = fields_.get<1>();
        return value ? std::optional<Expression::Ptr>(access.local(*value)) : std::nullopt;
    }
    Attributes output() const override;
    std::string node_name() const override { return "OrderedJoin"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { BinaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto value = condition(); return value ? Expressions{*value} : Expressions{}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const JoinType>, StoredCondition> fields_;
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
    friend class CostBasedJoinReorder;
    static LogicalPlan::Ptr search_region(const CostBasedJoinReorderOptions &, const std::vector<LogicalPlan::Ptr> &,
        const ExpressionSet &, const LogicalPlan::Attributes &, const LogicalPlan::Ptr &original);
    class JoinPlanMap;
};
class CostBasedJoinReorder final : public Rule<LogicalPlan>, public PredicateHelper {
public:
private:
    struct GCArgs { std::string name; std::tuple<CostBasedJoinReorderOptionsStored> fields; };
    friend struct NodeFactory<CostBasedJoinReorder>;
    static GCArgs prepare(PlanningOwnerAccess &access, CostBasedJoinReorderOptions options = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.CostBasedJoinReorder");
        options.validate();
        return {std::move(name), {FieldCodec<CostBasedJoinReorderOptions>::store(access, std::move(options))}};
    }
public:
    CostBasedJoinReorder(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    using Items = std::vector<Ptr>;
    static std::pair<Items, ExpressionSet> extract_inner_joins(const Ptr &);
    static Ptr replace_with_ordered_join(const Ptr &);
    Ptr reorder(const Ptr &, const LogicalPlan::Attributes &) const;
    CostBasedJoinReorderOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<CostBasedJoinReorderOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<CostBasedJoinReorderOptionsStored> fields_;
};
} // namespace lemo::catalyst
