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
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/local_table_scan_exec.hpp"
#include "cspark/execution/empty_relation_exec.hpp"
#include "cspark/execution/range_exec.hpp"
#include "cspark/catalyst/plans/logical/empty_relation.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/expand_exec.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/execution/window/window_exec.hpp"
#include "cspark/execution/window/window_group_limit_exec.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/plans/logical/return_answer.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <limits>
namespace cspark::execution {
namespace {
int32_t limit_offset_sum(int32_t offset, int32_t limit) {
    const auto bits = static_cast<uint32_t>(offset) + static_cast<uint32_t>(limit);
    return bits <= static_cast<uint32_t>(std::numeric_limits<int32_t>::max())
        ? static_cast<int32_t>(bits)
        : -static_cast<int32_t>(std::numeric_limits<uint32_t>::max() - bits) - 1;
}
}
PlanLater::PlanLater(catalyst::LogicalPlan::Ptr plan) : plan_(std::move(plan)) {
    if (!plan_) throw std::invalid_argument("PlanLater requires a LogicalPlan");
}
SparkPlan::Ptr PlanLater::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("PlanLater is a physical leaf");
    return std::make_shared<PlanLater>(plan_);
}
SparkPlan::Ptr PlanLater::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("PlanLater has no ordinary expression fields");
    return std::make_shared<PlanLater>(plan_);
}
bool PlanLater::same_parameters(const SparkPlan &other) const { return plan_->fast_equals(*static_cast<const PlanLater &>(other).plan_); }
SparkPlan::BatchRDDPtr PlanLater::do_execute() const { throw std::logic_error("PlanLater is not executable"); }
SparkStrategy::PhysicalPtr SparkStrategy::plan_later(const catalyst::LogicalPlan::Ptr &plan) const { return std::make_shared<PlanLater>(plan); }
Aggregation::Aggregation(aggregate::AggUtils::NodeFactory factory, NormalizeKey normalize_key)
    : aggregates_(factory ? std::optional<aggregate::AggUtils>(std::in_place, std::move(factory))
                          : std::optional<aggregate::AggUtils>{}),
      normalize_key_(std::move(normalize_key)) {}
Aggregation::Candidates Aggregation::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    namespace c = catalyst;
    const auto extracted = c::PhysicalAggregation::unapply(plan);
    if (!extracted) return {};
    // Match the source PhysicalAggregation branch before demanding its native
    // collaborators. An unrelated read strategy must not need aggregate code.
    if (!aggregates_) throw std::invalid_argument("AggUtils requires an explicit native aggregate node factory");
    if (!normalize_key_) throw std::invalid_argument("Aggregation requires explicit backend key normalization");
    aggregate::AggUtils::AggregateList distinct, ordinary;
    std::vector<c::ExpressionSet> distinct_sets;
    for (const auto &expression : extracted->aggregate_expressions) {
        if (!expression->is_distinct()) { ordinary.push_back(expression); continue; }
        distinct.push_back(expression);
        c::Expression::Children keys;
        for (const auto &key : expression->aggregate_function()->children())
            if (!key->foldable()) keys.push_back(key);
        c::ExpressionSet set(std::move(keys));
        if (std::find(distinct_sets.begin(), distinct_sets.end(), set) == distinct_sets.end())
            distinct_sets.push_back(std::move(set));
    }
    if (distinct_sets.size() > 1)
        throw std::logic_error("Aggregation found multiple DISTINCT argument sets; RewriteDistinctAggregates must run first");
    const auto normalize = [&](const c::Expression::Ptr &key) {
        auto normalized = normalize_key_(key);
        if (!normalized || !normalized->resolved() ||
            !normalized->data_type().EqualsIncludingCollation(key->data_type()) ||
            !c::same_type_annotations(normalized->type_annotations(), key->type_annotations()))
            throw std::invalid_argument("Aggregation key normalization changed its resolved type contract");
        return normalized;
    };
    aggregate::AggUtils::NamedList grouping;
    for (const auto &key : extracted->grouping_expressions) {
        const auto normalized = normalize(key);
        auto named = std::dynamic_pointer_cast<const c::NamedExpression>(normalized);
        if (!named) named = std::make_shared<c::Alias>(normalized, key->name(), key->expr_id());
        grouping.push_back(std::move(named));
    }
    if (distinct.empty())
        return aggregates_->plan_aggregate_without_distinct(grouping, extracted->aggregate_expressions,
            extracted->result_expressions, plan_later(extracted->child));
    c::Expression::Children distinct_keys;
    aggregate::AggUtils::NamedList named_distinct;
    for (const auto &key : distinct.front()->aggregate_function()->children()) {
        if (key->foldable()) continue;
        const auto sort = std::dynamic_pointer_cast<const c::SortOrder>(key);
        const auto input = sort ? sort->child() : key;
        distinct_keys.push_back(input);
        const auto normalized = normalize(input);
        auto named = std::dynamic_pointer_cast<const c::NamedExpression>(normalized);
        if (!named) {
            const auto original_named = std::dynamic_pointer_cast<const c::NamedExpression>(input);
            named = std::make_shared<c::Alias>(normalized, original_named ? original_named->name() : input->simple_string());
        }
        named_distinct.push_back(std::move(named));
    }
    return aggregates_->plan_aggregate_with_one_distinct(grouping, distinct, ordinary, distinct_keys,
        named_distinct, extracted->result_expressions, plan_later(extracted->child));
}
std::optional<SpecialLimits::PhysicalPtr> SpecialLimits::plan_take_ordered(const catalyst::LogicalPlan::Ptr &plan) const {
    namespace c = catalyst;
    const auto top_k = [&](int32_t limit, int32_t offset, const c::LogicalPlan::Ptr &child) -> std::optional<PhysicalPtr> {
        if (limit >= top_k_sort_fallback_threshold_) return {};
        if (auto sort = std::dynamic_pointer_cast<const c::Sort>(child); sort && sort->global()) {
            const auto attributes = sort->child()->output();
            TakeOrderedAndProjectExec::NamedList projects(attributes.begin(), attributes.end());
            return std::make_shared<TakeOrderedAndProjectExec>(limit, sort->order(), std::move(projects), plan_later(sort->child()), offset);
        }
        if (auto project = std::dynamic_pointer_cast<const c::Project>(child)) {
            auto sort = std::dynamic_pointer_cast<const c::Sort>(project->child());
            if (sort && sort->global()) return std::make_shared<TakeOrderedAndProjectExec>(limit, sort->order(),
                project->project_list(), plan_later(sort->child()), offset, project->projection_options());
        }
        return {};
    };
    if (auto offset = std::dynamic_pointer_cast<const c::Offset>(plan)) {
        if (auto combined = c::LimitAndOffset::unapply(*offset)) {
            const auto &[limit, skip, child] = *combined; return top_k(limit, skip, child);
        }
    }
    if (auto global = std::dynamic_pointer_cast<const c::GlobalLimit>(plan)) {
        if (auto combined = c::OffsetAndLimit::unapply(*global)) {
            const auto &[skip, limit, child] = *combined; return top_k(limit_offset_sum(skip, limit), skip, child);
        }
        if (auto combined = c::Limit::unapply(*global)) {
            if (auto limit = c::IntegerLiteral::unapply(*combined->first)) return top_k(*limit, 0, combined->second);
        }
    }
    return {};
}
SpecialLimits::Candidates SpecialLimits::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    namespace c = catalyst;
    auto answer = std::dynamic_pointer_cast<const c::ReturnAnswer>(plan);
    const auto &root = answer ? answer->child() : plan;
    if (auto top_k = plan_take_ordered(root)) return {*top_k};
    if (!answer) return {};
    if (auto offset = std::dynamic_pointer_cast<const c::Offset>(root)) {
        if (auto combined = c::LimitAndOffset::unapply(*offset)) {
            const auto &[limit, skip, child] = *combined;
            return {std::make_shared<CollectLimitExec>(limit, plan_later(child), skip)};
        }
    }
    if (auto global = std::dynamic_pointer_cast<const c::GlobalLimit>(root)) {
        if (auto combined = c::OffsetAndLimit::unapply(*global)) {
            const auto &[skip, limit, child] = *combined;
            return {std::make_shared<CollectLimitExec>(limit_offset_sum(skip, limit), plan_later(child), skip)};
        }
        if (auto combined = c::Limit::unapply(*global)) {
            if (auto limit = c::IntegerLiteral::unapply(*combined->first))
                return {std::make_shared<CollectLimitExec>(*limit, plan_later(combined->second))};
        }
    }
    if (auto offset = std::dynamic_pointer_cast<const c::Offset>(root)) {
        if (auto skip = c::IntegerLiteral::unapply(*offset->offset_expr()))
            return {std::make_shared<CollectLimitExec>(-1, plan_later(offset->child()), *skip)};
    }
    if (auto tail = std::dynamic_pointer_cast<const c::Tail>(root)) {
        if (auto limit = c::IntegerLiteral::unapply(*tail->limit_expr()))
            return {std::make_shared<CollectTailExec>(*limit, plan_later(tail->child()))};
    }
    return {plan_later(root)};
}
BasicOperators::Candidates BasicOperators::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    namespace c=catalyst;
    if(const auto sort=std::dynamic_pointer_cast<const c::Sort>(plan))return {std::make_shared<SortExec>(sort->order(),sort->global(),plan_later(sort->child()))};
    if(const auto project=std::dynamic_pointer_cast<const c::Project>(plan))return {std::make_shared<ProjectExec>(project->project_list(),plan_later(project->child()))};
    if(const auto filter=std::dynamic_pointer_cast<const c::Filter>(plan))return {std::make_shared<FilterExec>(filter->condition(),plan_later(filter->child()))};
    if (const auto repartition = std::dynamic_pointer_cast<const c::Repartition>(plan)) {
        if (repartition->shuffle()) return {std::make_shared<exchange::ShuffleExchangeExec>(
            repartition->partitioning(), plan_later(repartition->child()), exchange::ShuffleOrigin::REPARTITION_BY_NUM)};
        return {std::make_shared<CoalesceExec>(repartition->num_partitions(), plan_later(repartition->child()))};
    }
    if (const auto union_plan = std::dynamic_pointer_cast<const c::Union>(plan)) {
        SparkPlan::Children children;
        for (const auto &child : union_plan->children()) children.push_back(plan_later(child));
        return {std::make_shared<UnionExec>(std::move(children))};
    }
    if (const auto repartition = std::dynamic_pointer_cast<const c::RepartitionByExpression>(plan)) {
        auto origin = exchange::ShuffleOrigin::REPARTITION_BY_NUM;
        if (repartition->partition_expressions().empty() && !repartition->opt_num_partitions())
            origin = exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE;
        else if (!repartition->opt_num_partitions()) origin = exchange::ShuffleOrigin::REPARTITION_BY_COL;
        return {std::make_shared<exchange::ShuffleExchangeExec>(repartition->partitioning(),
            plan_later(repartition->child()), origin, repartition->opt_advisory_partition_size())};
    }
    if (const auto rebalance = std::dynamic_pointer_cast<const c::RebalancePartitions>(plan)) {
        const auto origin = rebalance->partition_expressions().empty()
            ? exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE : exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL;
        return {std::make_shared<exchange::ShuffleExchangeExec>(rebalance->partitioning(),
            plan_later(rebalance->child()), origin, rebalance->opt_advisory_partition_size())};
    }
    if(const auto expand=std::dynamic_pointer_cast<const c::Expand>(plan))return {std::make_shared<ExpandExec>(expand->projections(),expand->output(),plan_later(expand->child()))};
    if (const auto range = std::dynamic_pointer_cast<const c::Range>(plan))
        return {std::make_shared<RangeExec>(range, leaf_node_default_parallelism_)};
    if (const auto empty = std::dynamic_pointer_cast<const c::EmptyRelation>(plan))
        return {std::make_shared<EmptyRelationExec>(empty->logical())};
    if (const auto local = std::dynamic_pointer_cast<const c::LocalRelation>(plan))
        return {std::make_shared<LocalTableScanExec>(local->output(), local->data(), local->get_stream(), leaf_node_default_parallelism_)};
    // SparkStrategies.scala:1017-1031: match composite shapes before their
    // individual nodes, retaining the local reduction before AllTuples.
    if (const auto offset = std::dynamic_pointer_cast<const c::Offset>(plan)) {
        if (const auto combined = c::LimitAndOffset::unapply(*offset)) {
            const auto &[limit, skip, child] = *combined;
            return {std::make_shared<GlobalLimitExec>(limit,
                std::make_shared<LocalLimitExec>(limit, plan_later(child)), skip)};
        }
    }
    if (const auto global = std::dynamic_pointer_cast<const c::GlobalLimit>(plan)) {
        if (const auto combined = c::OffsetAndLimit::unapply(*global)) {
            const auto &[skip, limit, child] = *combined;
            // Scala Int addition wraps. Do not introduce signed C++ overflow
            // or silently widen this source node's constructor contract.
            const auto count = limit_offset_sum(skip, limit);
            return {std::make_shared<GlobalLimitExec>(count,
                std::make_shared<LocalLimitExec>(count, plan_later(child)), skip)};
        }
    }
    if (const auto local = std::dynamic_pointer_cast<const c::LocalLimit>(plan)) {
        if (const auto count = c::IntegerLiteral::unapply(*local->limit_expr()))
            return {std::make_shared<LocalLimitExec>(*count, plan_later(local->child()))};
    }
    if (const auto global = std::dynamic_pointer_cast<const c::GlobalLimit>(plan)) {
        if (const auto count = c::IntegerLiteral::unapply(*global->limit_expr()))
            return {std::make_shared<GlobalLimitExec>(*count, plan_later(global->child()))};
    }
    if (const auto offset = std::dynamic_pointer_cast<const c::Offset>(plan)) {
        if (const auto skip = c::IntegerLiteral::unapply(*offset->offset_expr()))
            return {std::make_shared<GlobalLimitExec>(-1, plan_later(offset->child()), *skip)};
    }
    if(std::dynamic_pointer_cast<const c::Distinct>(plan) || std::dynamic_pointer_cast<const c::Intersect>(plan) ||
        std::dynamic_pointer_cast<const c::Except>(plan) || std::dynamic_pointer_cast<const c::ResolvedHint>(plan) ||
        (std::dynamic_pointer_cast<const c::Deduplicate>(plan) && !plan->is_streaming()))
        throw std::logic_error("BasicOperators requires DISTINCT/set/hint/deduplication optimizer lowering before physical planning");
    return {};
}
SparkStrategies::Plans SparkStrategies::plan(const catalyst::LogicalPlan::Ptr &logical) const {
    return catalyst::QueryPlanner<SparkPlan>::plan(logical).map<PhysicalPtr>([logical](const PhysicalPtr &physical) {
        const auto answer = std::dynamic_pointer_cast<const catalyst::ReturnAnswer>(logical);
        physical->set_logical_link(answer ? answer->child() : logical);
        return physical;
    });
}
Window::Candidates Window::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    const auto extracted = catalyst::PhysicalWindow::unapply(plan);
    if (!extracted) return {};
    if (extracted->window_function_type != catalyst::WindowFunctionType::SQL)
        throw std::logic_error("Python WindowInPandas planning is not supported");
    return {std::make_shared<window::WindowExec>(extracted->window_expressions, extracted->partition_spec,
                                                extracted->order_spec, plan_later(extracted->child))};
}
WindowGroupLimit::Candidates WindowGroupLimit::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    const auto logical = std::dynamic_pointer_cast<const catalyst::WindowGroupLimit>(plan);
    if (!logical) return {};
    auto partial = std::make_shared<window::WindowGroupLimitExec>(logical->partition_spec(), logical->order_spec(),
        logical->rank_like_function(), logical->limit(), window::WindowGroupLimitMode::Partial, plan_later(logical->child()));
    return {std::make_shared<window::WindowGroupLimitExec>(logical->partition_spec(), logical->order_spec(),
        logical->rank_like_function(), logical->limit(), window::WindowGroupLimitMode::Final, std::move(partial))};
}
} // namespace cspark::execution
