#include "lemo/execution/rdd_scan_exec.hpp"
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
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/stream_source_aware_spark_plan.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/execution/insert_sort_for_limit_and_offset.hpp"
#include "lemo/execution/replace_hash_with_sort_agg.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/remove_redundant_window_group_limits.hpp"
#include "lemo/catalyst/expressions/plan_expression.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <unordered_set>

namespace lemo::execution {
namespace {
namespace c = catalyst;
// Spark binds SortOrder expressions against the real input (SortExec) and
// projects sampled/main Range keys separately (ShuffleExchangeExec). Native
// transport uses actual slots: materialize the same checked expression in a
// Task-local DuckDB Project, after its original child, before requirements.
SparkPlan::Ptr materialize_sort_keys(const SparkPlan::Ptr &plan) {
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        const auto sort = access.cast<const SortExec>(node);
        const auto topk = access.cast<const TakeOrderedAndProjectExec>(node);
        if (!sort && !topk) return {};
        auto order = sort ? sort->sort_order() : topk->sort_order();
        bool needed = false;
        for (const auto &key : order) needed |= c::is_bound_bigint_column_offset(*key->child());
        if (!needed) return {};
        const auto child = sort ? sort->child() : topk->child();
        ProjectExec::NamedList projects;
        for (const auto &attribute : child->output()) projects.push_back(attribute);
        for (auto &key : order) {
            if (!c::is_bound_bigint_column_offset(*key->child())) continue;
            if (!key->same_order_expressions().empty())
                throw UnsupportedNativePreparation("native arithmetic sort keys require ordinary ordering");
            auto slot = c::NodeFactory<c::Alias>::make(access, key->child(), "__native_sort_key");
            projects.push_back(slot);
            key = c::NodeFactory<c::SortOrder>::make(access, slot->to_attribute(), key->direction(), key->null_ordering());
        }
        auto input = c::NodeFactory<ProjectExec>::make(access, projects, child);
        if (const auto logical = child->logical_link())
            input->set_logical_link(c::NodeFactory<c::Project>::make(access, projects, logical));
        if (topk) return topk->with_sort_order_and_child(std::move(order), input);
        auto sorted = c::NodeFactory<SortExec>::make(access, order, sort->global(), input, sort->test_spill_frequency());
        if (const auto logical = input->logical_link())
            sorted->set_logical_link(c::NodeFactory<c::Sort>::make(access, order, sort->global(), logical));
        ProjectExec::NamedList output;
        for (const auto &attribute : sort->output()) output.push_back(attribute);
        auto result = c::NodeFactory<ProjectExec>::make(access, std::move(output), sorted);
        result->copy_tags_from(*sort);
        return result;
    });
}
void validate_options(const NativeBatchPreparationOptions &options) {
    if (options.adaptive_execution)
        throw UnsupportedNativePreparation("AdaptiveSparkPlan execution is not installed");
    if (options.exchange_reuse || options.subquery_reuse)
        throw UnsupportedNativePreparation("ReuseExchangeAndSubquery is not installed");
    // Validate the same mandatory configuration before any rule can mutate tags.
    auto access = catalyst::CurrentAccess::get();
    (void)catalyst::NodeFactory<exchange::EnsureRequirements>::make(access,
        options.optimize_out_repartition, exchange::EnsureRequirements::DistributionPtr{}, options.requirements);
}
bool supported_internal_node(const SparkPlan &node) {
    return dynamic_cast<const RDDScanExec *>(&node) || dynamic_cast<const EmptyRelationExec *>(&node) || dynamic_cast<const ProjectExec *>(&node) || dynamic_cast<const FilterExec *>(&node) ||
        dynamic_cast<const SortExec *>(&node) || dynamic_cast<const BaseLimitExec *>(&node) ||
        dynamic_cast<const CollectLimitExec *>(&node) || dynamic_cast<const CollectTailExec *>(&node) ||
        dynamic_cast<const TakeOrderedAndProjectExec *>(&node) || dynamic_cast<const UnionExec *>(&node) ||
        dynamic_cast<const CoalesceExec *>(&node) || dynamic_cast<const ExpandExec *>(&node) ||
        dynamic_cast<const aggregate::HashAggregateExec *>(&node) ||
        dynamic_cast<const aggregate::SortAggregateExec *>(&node) ||
        dynamic_cast<const joins::BroadcastHashJoinExec *>(&node) ||
        dynamic_cast<const joins::BroadcastNestedLoopJoinExec *>(&node) ||
        dynamic_cast<const joins::CartesianProductExec *>(&node) ||
        dynamic_cast<const joins::ShuffledHashJoinExec *>(&node) ||
        dynamic_cast<const joins::SortMergeJoinExec *>(&node) ||
        dynamic_cast<const window::WindowExec *>(&node) ||
        dynamic_cast<const window::WindowGroupLimitExec *>(&node) ||
        dynamic_cast<const exchange::ShuffleExchangeExec *>(&node) ||
        dynamic_cast<const exchange::BroadcastExchangeExec *>(&node);
}
void validate_expression(const c::Expression &node) {
    if (dynamic_cast<const c::PlanExpressionNode *>(&node))
        throw UnsupportedNativePreparation("logical/physical subquery preparation is not installed");
    if (node.tree_pattern_bits().contains_pattern(c::TreePattern::DYNAMIC_PRUNING_EXPRESSION) ||
        node.tree_pattern_bits().contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY))
        throw UnsupportedNativePreparation("dynamic pruning preparation is not installed");
    for (auto pattern : {c::TreePattern::PYTHON_UDF, c::TreePattern::SCALA_UDF,
            c::TreePattern::INVOKE, c::TreePattern::MAP_OBJECTS,
            c::TreePattern::SERIALIZE_FROM_OBJECT, c::TreePattern::DESERIALIZE_TO_OBJECT}) {
        if (node.tree_pattern_bits().contains_pattern(pattern))
            throw UnsupportedNativePreparation("JVM/Python object expression preparation is not installed");
    }
}
}
void validate_native_batch_preparation_input(const SparkPlan::Ptr &plan,
    const NativeBatchPreparationOptions &options) {
    validate_options(options);
    if (!plan) throw std::invalid_argument("native batch preparation requires a physical plan");
    auto access = catalyst::CurrentAccess::get();
    // Preflight-local identity keys; the active frame pins every visited node.
    std::unordered_set<const c::AnyTreeNode *> visited;
    std::function<void(const c::AnyTreeNode::AnyPtr &)> visit;
    visit = [&](const c::AnyTreeNode::AnyPtr &tree) {
        if (!tree) throw std::invalid_argument("null inner child in native batch preparation");
        if (!visited.insert(&*tree).second) return;
        if (const auto expression = access.cast<const c::Expression>(tree))
            validate_expression(*expression);
        if (const auto logical = access.cast<const c::LogicalPlan>(tree);
                logical && logical->is_streaming())
            throw UnsupportedNativePreparation("streaming logical input is outside the batch preparation domain");
        if (auto node = access.cast<const SparkPlan>(tree)) {
            if (access.cast<const PlanLater>(node))
                throw UnsupportedNativePreparation("PlanLater must be resolved by the Planner");
            if (access.cast<const adaptive::QueryStageExec>(node))
                throw UnsupportedNativePreparation("AQE query stages are outside native batch preparation");
            if (access.cast<const exchange::ReusedExchangeExec>(node))
                throw UnsupportedNativePreparation("Exchange reuse is not installed");
            if (access.cast<const BaseSubqueryExec>(node))
                throw UnsupportedNativePreparation("physical subquery execution is not installed");
            if (const auto *stream = dynamic_cast<const StreamSourceAwareSparkPlan *>(&*node);
                    stream && stream->get_stream())
                throw UnsupportedNativePreparation("streaming source is outside the batch preparation domain");
            if (const auto range = access.cast<const RangeExec>(node);
                    range && range->range()->is_streaming())
                throw UnsupportedNativePreparation("streaming Range is outside the batch preparation domain");
            if (const auto hash = access.cast<const aggregate::HashAggregateExec>(node);
                    hash && hash->is_streaming())
                throw UnsupportedNativePreparation("streaming aggregate is outside the batch preparation domain");
            if (const auto sort = access.cast<const aggregate::SortAggregateExec>(node);
                    sort && sort->is_streaming())
                throw UnsupportedNativePreparation("streaming aggregate is outside the batch preparation domain");
            if (!access.cast<const LeafExecNode>(node) && !supported_internal_node(*node))
                throw UnsupportedNativePreparation("physical node " + node->node_name() + " has no installed preparation contract");
            if (access.cast<const LeafExecNode>(node) && !node->output_partitioning())
                throw std::invalid_argument("native preparation input has no output partitioning contract");
            for (const auto &attribute : node->output())
                if (!attribute) throw std::invalid_argument("native preparation input has a null output attribute");
            for (const auto &expression : node->expressions()) visit(expression);
        }
        if (const auto logical = access.cast<const c::LogicalPlan>(tree))
            for (const auto &expression : logical->expressions()) visit(expression);
        // Ordinary foreach does not visit inner children (including expression
        // subplans). Preflight must not hide unsupported work in those fields.
        for (const auto &child : tree->inner_children()) visit(child);
        for (const auto &child : tree->display_children()) visit(child);
    };
    visit(plan);
}
void validate_native_batch_preparation_output(const SparkPlan::Ptr &plan,
    const NativeBatchPreparationOptions &options) {
    validate_native_batch_preparation_input(plan, options);
    if (!exchange::ValidateRequirements::validate(*plan))
        throw std::invalid_argument("native batch preparation left unmet distribution or ordering requirements");
}
NativeBatchPreparationOptions::Stored NativeBatchPreparationOptions::store(PlanningOwnerAccess &access,
        const NativeBatchPreparationOptions &value) {
    return {exchange::EnsureRequirements::store_options(access, value.requirements), value.remove_redundant_projects,
        value.ordering_aware_limit_offset, value.replace_hash_with_sort_aggregate, value.remove_redundant_sorts,
        value.remove_redundant_window_group_limits, value.optimize_out_repartition, value.adaptive_execution,
        value.exchange_reuse, value.subquery_reuse};
}
NativeBatchPreparationOptions NativeBatchPreparationOptions::read(PlanningOwnerAccess &access, const Stored &stored) {
    return {exchange::EnsureRequirements::read_options(access, std::get<0>(stored)), std::get<1>(stored),
        std::get<2>(stored), std::get<3>(stored), std::get<4>(stored), std::get<5>(stored), std::get<6>(stored),
        std::get<7>(stored), std::get<8>(stored), std::get<9>(stored)};
}
NativeBatchPreparationRules build_native_batch_preparations(const NativeBatchPreparationOptions &options) {
    auto access = catalyst::CurrentAccess::get();
    validate_options(options);
    // QueryExecution.scala:531-563, preserving the relative order of these six
    // real rules. Bucket/DPP/subquery/AQE/reuse and JVM codegen are not claimed
    // by this explicitly bounded native batch installer.
    return {
        catalyst::NodeFactory<RemoveRedundantProjects>::make(access, options.remove_redundant_projects),
        catalyst::NodeFactory<exchange::EnsureRequirements>::make(access, options.optimize_out_repartition,
            exchange::EnsureRequirements::DistributionPtr{}, options.requirements),
        catalyst::NodeFactory<InsertSortForLimitAndOffset>::make(access, options.ordering_aware_limit_offset),
        catalyst::NodeFactory<ReplaceHashWithSortAgg>::make(access, options.replace_hash_with_sort_aggregate),
        catalyst::NodeFactory<RemoveRedundantSorts>::make(access, options.remove_redundant_sorts),
        catalyst::NodeFactory<RemoveRedundantWindowGroupLimits>::make(access, options.remove_redundant_window_group_limits)};
}
SparkPlan::Ptr prepare_native_batch_plan(const SparkPlan::Ptr &plan,
    const NativeBatchPreparationOptions &options, catalyst::PlanChangeLogSettings logging) {
    validate_native_batch_preparation_input(plan, options);
    auto result = QueryExecution::prepare_for_execution(build_native_batch_preparations(options), materialize_sort_keys(plan),
        std::move(logging));
    validate_native_batch_preparation_output(result, options);
    return result;
}
} // namespace lemo::execution
