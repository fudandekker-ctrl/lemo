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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/detail/distinct_key_helpers.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/project_estimation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/aggregate_estimation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/filter_estimation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/join_estimation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/union_estimation.hpp"

namespace lemo::catalyst {
namespace {
class DefaultStatisticsVisitor final : public LogicalPlanVisitor<Statistics> {
public:
    DefaultStatisticsVisitor(StatisticsOptions options,bool basic) : options_(options), basic_(basic) {}
    Statistics visit_default(const LogicalPlan &plan) const override {
        if (const auto *leaf = dynamic_cast<const LeafNode *>(&plan)) return leaf->compute_stats(options_);
        BigInt bytes = 1, rows = 1;
        bool all_rows_known = true;
        for (const auto &child : plan.children()) {
            const auto stats = child->stats(options_);
            if (stats.size_in_bytes > 0) bytes *= stats.size_in_bytes;
            if (!stats.row_count) all_rows_known = false;
            else if (*stats.row_count > 0) rows *= *stats.row_count;
        }
        return Statistics(std::move(bytes),basic_ && all_rows_known ? std::optional<BigInt>(std::move(rows)) : std::nullopt);
    }
    Statistics visit_aggregate(const Aggregate &plan) const override {
        if (basic_) if (const auto estimated = AggregateEstimation::estimate(plan, options_)) return *estimated;
        if (plan.grouping_expressions().empty()) return Statistics(EstimationUtils::get_output_size(plan.output(), BigInt(1)), BigInt(1));
        return visit_unary_node(plan);
    }
    Statistics visit_distinct(const Distinct &distinct) const override {
        if(basic_){auto output=distinct.child()->output();auto access=CurrentAccess::get();auto aggregate=NodeFactory<Aggregate>::make(access,LogicalPlan::Expressions(output.begin(),output.end()),Aggregate::AggregateList(output.begin(),output.end()),distinct.child());return visit_aggregate(*aggregate);}
        return visit_unary_node(distinct);
    }
    Statistics visit_except(const Except &plan) const override { return plan.left()->stats(options_); }
    Statistics visit_expand(const Expand &plan) const override {
        return Statistics(visit_unary_node(plan).size_in_bytes * plan.projections().size());
    }
    Statistics visit_filter(const Filter &filter) const override {
        if (basic_) { const auto estimated = FilterEstimation::estimate(filter, options_); if (estimated) return *estimated; }
        const auto stats=filter.child()->stats(options_);
        // Source visitUnaryNode's input/output row widths are identical for
        // Filter, so their ratio cancels exactly. Do not fabricate native row
        // widths or retain row/column/runtime facts in this size-only branch.
        return Statistics(stats.size_in_bytes==0 ? BigInt(1) : stats.size_in_bytes);
    }
    Statistics visit_generate(const Generate &plan) const override { return visit_default(plan); }
    Statistics visit_global_limit(const GlobalLimit &plan) const override {
        return limit_stats(plan.limit_expr(), plan);
    }
    Statistics visit_offset(const Offset &plan) const override {
        if (unknown_native_count(plan.offset_expr())) return Statistics(plan.child()->stats(options_).size_in_bytes);
        const auto offset = evaluate_integer(plan.offset_expr());
        const auto child = plan.child()->stats(options_);
        // A wider native OFFSET is still only a slice, not proof of empty
        // input when the child's cardinality is unknown.
        if (!child.row_count && plan.offset_expr()->data_type() == duckdb::LogicalType::BIGINT)
            return Statistics(child.size_in_bytes);
        BigInt rows = child.row_count ? BigInt(*child.row_count - offset) : BigInt(0);
        if (rows < 0) rows = 0;
        return Statistics(EstimationUtils::get_output_size(plan.output(), rows, child.attribute_stats), rows);
    }
    Statistics visit_intersect(const Intersect &plan) const override {
        const auto left=plan.left()->stats(options_),right=plan.right()->stats(options_);const auto &chosen=left.size_in_bytes<right.size_in_bytes?left:right;
        return Statistics(chosen.size_in_bytes,basic_?chosen.row_count:std::nullopt);
    }
    Statistics visit_join(const Join &join) const override {
        if (basic_) {
            if (const auto estimated = JoinEstimation::estimate(join, options_)) return *estimated;
            return DefaultStatisticsVisitor(options_, false).visit_join(join);
        }
        const auto &type = join.join_type();
        if (CurrentAccess::get().cast<const LeftAnti>(type) || CurrentAccess::get().cast<const LeftSemi>(type))
            return join.left()->stats(options_);
        if (CurrentAccess::get().cast<const Inner>(type) || CurrentAccess::get().cast<const LeftOuter>(type) ||
            CurrentAccess::get().cast<const RightOuter>(type) || CurrentAccess::get().cast<const FullOuter>(type)) {
            if (const auto keys = ExtractEquiJoinKeys::unapply(join, options_.distinct_keys.default_literal)) {
                const auto unique = [&](const LogicalPlan::Ptr &child, const Expression::Children &join_keys) {
                    for (const auto &key : child->distinct_keys(options_.distinct_keys)) {
                        const ExpressionSet set(join_keys);
                        if (key.difference(set.iterator()).empty()) return true;
                    }
                    return false;
                };
                if (unique(join.left(), keys->left_keys) || unique(join.right(), keys->right_keys)) {
                    BigInt bytes = 0;
                    for (const auto &child : join.children()) {
                        const auto size = child->stats(options_).size_in_bytes;
                        if (size > 1) bytes += size;
                    }
                    return Statistics(std::move(bytes));
                }
            }
        }
        return visit_default(join);
    }
    Statistics visit_local_limit(const LocalLimit &limit) const override {
        if (unknown_native_count(limit.limit_expr())) return Statistics(limit.child()->stats(options_).size_in_bytes);
        const auto value = evaluate_integer(limit.limit_expr());
        const auto stats=limit.child()->stats(options_);
        if (value==0) return Statistics(1,BigInt(0));
        auto result=stats;
        result.attribute_stats=AttributeMap<ColumnStat>{};
        return result;
    }
    Statistics visit_pivot(const Pivot &plan) const override { return visit_default(plan); }
    Statistics visit_project(const Project &plan) const override {
        if (basic_) if (const auto estimated = ProjectEstimation::estimate(plan, options_)) return *estimated;
        return visit_unary_node(plan);
    }
    Statistics visit_repartition(const Repartition &plan) const override { return plan.child()->stats(options_); }
    Statistics visit_repartition_by_expr(const RepartitionByExpression &plan) const override { return plan.child()->stats(options_); }
    Statistics visit_rebalance_partitions(const RebalancePartitions &plan) const override { return plan.child()->stats(options_); }
    Statistics visit_sample(const Sample &plan) const override {
        const double ratio = plan.upper_bound() - plan.lower_bound();
        BigInt bytes = EstimationUtils::ceil_count_product(plan.child()->stats(options_).size_in_bytes, ratio);
        if (bytes == 0) bytes = 1;
        const auto child_rows = plan.child()->stats(options_).row_count;
        std::optional<BigInt> rows;
        if (child_rows) rows = EstimationUtils::ceil_count_product(*child_rows, ratio);
        return Statistics(std::move(bytes), std::move(rows));
    }
    Statistics visit_script_transform(const ScriptTransformation &plan) const override { return visit_default(plan); }
    Statistics visit_union(const Union &plan) const override {
        if (basic_) if (const auto estimated = UnionEstimation::estimate(plan, options_)) return *estimated;
        BigInt bytes=0;for (const auto &child:plan.children()) bytes+=child->stats(options_).size_in_bytes;
        return Statistics(std::move(bytes));
    }
    Statistics visit_window(const Window &plan) const override {
        return visit_unary_node(plan);
    }
    Statistics visit_tail(const Tail &plan) const override {
        return limit_stats(plan.limit_expr(), plan);
    }
    Statistics visit_sort(const Sort &sort) const override { return sort.child()->stats(options_); }
    Statistics visit_with_cte(const WithCTE &plan) const override { return plan.plan()->stats(options_); }
private:
    bool unknown_native_count(const Expression::Ptr &expression) const {
        if (expression->data_type()!=duckdb::LogicalType::BIGINT) return false;
        const auto literal=CurrentAccess::get().cast<const Literal>(expression);
        // Initialization expressions/NULL are not numeric cardinality facts.
        // Statistics never execute a count, even if it is marked foldable.
        return !literal || literal->value().IsNull();
    }
    int64_t evaluate_integer(const Expression::Ptr &expression) const {
        if (const auto literal = CurrentAccess::get().cast<const Literal>(expression)) {
            if (!literal->value().IsNull() && literal->value().type() == duckdb::LogicalType::BIGINT)
                return literal->value().GetValue<int64_t>();
            if (literal->value().IsNull() || literal->value().type() != duckdb::LogicalType::INTEGER)
                throw std::invalid_argument("statistics row boundary requires a non-NULL native INTEGER");
            return literal->value().GetValue<int32_t>();
        }
        if (!options_.constant_evaluator) throw std::logic_error("native constant evaluator is required for statistics row boundaries");
        const auto evaluated = options_.constant_evaluator(expression);
        if (evaluated.error()) std::rethrow_exception(evaluated.error());
        const auto value = evaluated.value();
        if (!value) throw std::logic_error("statistics row boundary is not natively evaluable as a constant");
        if (value->IsNull() || value->type() != duckdb::LogicalType::INTEGER)
            throw std::invalid_argument("statistics row boundary requires a non-NULL native INTEGER");
        return value->GetValue<int32_t>();
    }
    Statistics limit_stats(const Expression::Ptr &expression, const UnaryNode &plan) const {
        if (unknown_native_count(expression)) return Statistics(plan.child()->stats(options_).size_in_bytes);
        const BigInt limit = evaluate_integer(expression);
        const auto stats = plan.child()->stats(options_);
        const BigInt rows = stats.row_count && *stats.row_count < limit ? *stats.row_count : limit;
        return Statistics(EstimationUtils::get_output_size(plan.output(), rows, stats.attribute_stats), rows);
    }
    // Fixed SizeInBytesOnlyStatsPlanVisitor.visitUnaryNode, shared by the
    // source Expand and Window fallback branches.
    Statistics visit_unary_node(const UnaryNode &plan) const {
        const auto child_row_size = EstimationUtils::get_size_per_row(plan.child()->output());
        const auto output_row_size = EstimationUtils::get_size_per_row(plan.output());
        BigInt bytes = plan.child()->stats(options_).size_in_bytes * output_row_size / child_row_size;
        if (bytes == 0) bytes = 1;
        return Statistics(std::move(bytes));
    }
    const StatisticsOptions options_;
    const bool basic_;
};
class DefaultDistinctKeyVisitor final : public LogicalPlanVisitor<DistinctKeys> {
public:
    explicit DefaultDistinctKeyVisitor(DistinctKeyOptions options) : options_(options) {}
    DistinctKeys visit_default(const LogicalPlan &) const override { return {}; }
    DistinctKeys visit_aggregate(const Aggregate &aggregate) const override {
        auto keys=detail::add_distinct_key(aggregate.child()->distinct_keys(options_),ExpressionSet(aggregate.grouping_expressions()));
        return detail::project_distinct_keys(keys,aggregate.aggregate_expressions());
    }
    DistinctKeys visit_distinct(const Distinct &distinct) const override { auto output=distinct.output();return {ExpressionSet({output.begin(),output.end()})}; }
    DistinctKeys visit_except(const Except &plan) const override { auto output=plan.output();return plan.is_all()?DistinctKeys{}:DistinctKeys{ExpressionSet({output.begin(),output.end()})}; }
    DistinctKeys visit_expand(const Expand &plan) const override { return visit_default(plan); }
    DistinctKeys visit_filter(const Filter &filter) const override { return filter.child()->distinct_keys(options_); }
    DistinctKeys visit_generate(const Generate &plan) const override { return visit_default(plan); }
    DistinctKeys visit_global_limit(const GlobalLimit &plan) const override {
        const auto maximum=plan.max_rows();
        if (maximum && *maximum<=1) {
            DistinctKeys keys;
            for (const auto &attribute : plan.output()) keys.insert(ExpressionSet({attribute}));
            return keys;
        }
        return plan.child()->distinct_keys(options_);
    }
    DistinctKeys visit_offset(const Offset &plan) const override {
        const auto maximum=plan.max_rows();
        if (maximum && *maximum<=1) {
            DistinctKeys keys;
            for (const auto &attribute : plan.output()) keys.insert(ExpressionSet({attribute}));
            return keys;
        }
        return plan.child()->distinct_keys(options_);
    }
    DistinctKeys visit_intersect(const Intersect &plan) const override { auto output=plan.output();return plan.is_all()?DistinctKeys{}:DistinctKeys{ExpressionSet({output.begin(),output.end()})}; }
    DistinctKeys visit_join(const Join &join) const override {
        if (LeftSemiOrAnti::unapply(join.join_type())) return join.left()->distinct_keys(options_);
        const auto keys = ExtractEquiJoinKeys::unapply(join, options_.default_literal);
        if (!keys) return visit_default(join);
        const auto left = join.left()->distinct_keys(options_);
        // Source nonEmpty || nonEmpty is short-circuited; do not query the
        // right side before the guard needs it.
        if (left.empty() && join.right()->distinct_keys(options_).empty()) return visit_default(join);
        const ExpressionSet right_join(keys->right_keys);
        const ExpressionSet left_join(keys->left_keys);
        const auto unique = [](const DistinctKeys &keys, const ExpressionSet &join_keys) {
            for (const auto &key : keys) if (key.difference(join_keys.iterator()).empty()) return true;
            return false;
        };
        const bool inner = bool(CurrentAccess::get().cast<const Inner>(join.join_type()));
        if (inner && unique(left, left_join) && unique(join.right()->distinct_keys(options_), right_join)) {
            auto result = left;
            const auto right = join.right()->distinct_keys(options_);
            result.insert(right.begin(), right.end());
            return result;
        }
        if ((inner || CurrentAccess::get().cast<const LeftOuter>(join.join_type())) &&
            unique(join.right()->distinct_keys(options_), right_join)) return left;
        if ((inner || CurrentAccess::get().cast<const RightOuter>(join.join_type())) && unique(left, left_join))
            return join.right()->distinct_keys(options_);
        return visit_default(join);
    }
    DistinctKeys visit_local_limit(const LocalLimit &plan) const override { return plan.child()->distinct_keys(options_); }
    DistinctKeys visit_pivot(const Pivot &plan) const override { return visit_default(plan); }
    DistinctKeys visit_project(const Project &project) const override {
        const auto keys = project.child()->distinct_keys(options_);
        return keys.empty() ? DistinctKeys{} : detail::project_distinct_keys(keys,project.project_list().to_vector());
    }
    DistinctKeys visit_repartition(const Repartition &plan) const override { return plan.child()->distinct_keys(options_); }
    DistinctKeys visit_repartition_by_expr(const RepartitionByExpression &plan) const override { return plan.child()->distinct_keys(options_); }
    DistinctKeys visit_rebalance_partitions(const RebalancePartitions &plan) const override { return plan.child()->distinct_keys(options_); }
    DistinctKeys visit_sample(const Sample &plan) const override { return plan.with_replacement() ? visit_default(plan) : plan.child()->distinct_keys(options_); }
    DistinctKeys visit_script_transform(const ScriptTransformation &plan) const override { return visit_default(plan); }
    DistinctKeys visit_union(const Union &plan) const override { return visit_default(plan); }
    DistinctKeys visit_window(const Window &plan) const override { return plan.child()->distinct_keys(options_); }
    DistinctKeys visit_tail(const Tail &plan) const override { return plan.child()->distinct_keys(options_); }
    DistinctKeys visit_sort(const Sort &sort) const override { return sort.child()->distinct_keys(options_); }
    DistinctKeys visit_with_cte(const WithCTE &plan) const override { return plan.plan()->distinct_keys(options_); }
private:
    const DistinctKeyOptions options_;
};
}
Statistics BasicStatsPlanVisitor<LogicalPlan>::visit(const LogicalPlan &plan,const StatisticsOptions &options) {
    return DefaultStatisticsVisitor(options,true).visit(plan);
}
Statistics SizeInBytesOnlyStatsPlanVisitor<LogicalPlan>::visit(const LogicalPlan &plan,const StatisticsOptions &options) {
    return DefaultStatisticsVisitor(options,false).visit(plan);
}
DistinctKeys DistinctKeyVisitor<LogicalPlan>::visit(const LogicalPlan &plan,const DistinctKeyOptions &options) {
    return DefaultDistinctKeyVisitor(options).visit(plan);
}
void dispatch_logical_plan(const LogicalPlan &plan,LogicalPlanVisitorDispatch &visitor) { plan.dispatch(visitor); }
} // namespace lemo::catalyst
