#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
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
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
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
#include "lemo/execution/joins/native_broadcast_join.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/optimizer/infer_window_group_limit.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include "lemo/catalyst/expressions/normalize_nan_and_zero.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/execution/insert_sort_for_limit_and_offset.hpp"
#include "lemo/execution/replace_hash_with_sort_agg.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/remove_redundant_window_group_limits.hpp"
#include "lemo/catalyst/expressions/plan_expression.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <algorithm>
#include <unordered_set>

namespace lemo::execution {
namespace {
namespace c = catalyst;
// Source NormalizeFloatingNumbers rewrites the Window partition tuple, while
// its WindowExpressions retain their original input specification.
c::Expression::Ptr window_partition_input(const c::Expression::Ptr &key) {
    auto access=c::CurrentAccess::get();
    const auto known=access.cast<const c::KnownFloatingPointNormalized>(key);
    const auto normalized=known?access.cast<const c::NormalizeNaNAndZero>(known->child()):nullptr;
    if(normalized && normalized->binding_matches_input() &&
        access.cast<const c::AttributeReference>(normalized->child())) return normalized->child();
    return key;
}
// InferWindowGroupLimit is optional early pruning. The native candidate
// backend has a narrower domain than the complete ranking Window backend.
// Retract only an authenticated inferred pair, retaining its original Filter;
// a standalone WindowGroupLimit remains an operator, never a removable hint.
SparkPlan::Ptr retract_unsupported_window_candidates(const SparkPlan::Ptr &plan) {
    auto access=c::CurrentAccess::get();
    const auto inference=c::NodeFactory<c::InferWindowGroupLimit>::make(access);
    return plan->transform_up([&](const SparkPlan::Ptr &node)->std::optional<SparkPlan::Ptr> {
        const auto filter=access.cast<const FilterExec>(node);
        const auto project=filter?access.cast<const ProjectExec>(filter->child()):nullptr;
        const auto window_node=filter?access.cast<const window::WindowExec>(project?project->child():filter->child()):nullptr;
        // LP key preparation may restore public output through a Project.
        // Only an exact attribute selection is transparent to the existing
        // Filter/ranking proof; never move across computed expressions.
        if(project && window_node) {
            const auto output=window_node->output();
            for(const auto &named:project->project_list()) {
                const auto attribute=access.cast<const c::AttributeReference>(named);
                if(!attribute || std::none_of(output.begin(),output.end(),[&](const auto &actual) {
                    return attribute->fast_equals(*actual);
                }))return {};
            }
        }
        const auto final=window_node?access.cast<const window::WindowGroupLimitExec>(window_node->child()):nullptr;
        const auto partial=final?access.cast<const window::WindowGroupLimitExec>(final->child()):nullptr;
        if(!partial || final->mode()!=window::WindowGroupLimitMode::Final ||
            partial->mode()!=window::WindowGroupLimitMode::Partial || final->limit()<=0 ||
            final->limit()!=partial->limit())return {};
        const auto function=access.cast<const c::RankingWindowFunction>(final->rank_like_function());
        const auto original=access.cast<const c::RankingWindowFunction>(partial->rank_like_function());
        if(!function || !original || !function->binding_matches_input() || !original->binding_matches_input() ||
            function->kind()!=original->kind() || !function->fast_equals(*original))return {};
        const auto same_expressions=[](const auto &left,const auto &right) {
            if(left.size()!=right.size())return false;
            for(size_t i=0;i<left.size();++i)if(!left[i]->fast_equals(*right[i]))return false;
            return true;
        };
        const auto window_partitions=window_node->partition_spec();
        auto partition_inputs=window_partitions;
        for(auto &key:partition_inputs)key=window_partition_input(key);
        if(!same_expressions(final->partition_spec(),partial->partition_spec()) ||
            !same_expressions(final->partition_spec(),partition_inputs) ||
            !same_expressions(final->order_spec(),partial->order_spec()) ||
            !same_expressions(final->order_spec(),window_node->order_spec()))return {};
        bool filtered_result=false;
        for(const auto &named:window_node->window_expressions()) {
            const auto alias=access.cast<const c::Alias>(named);
            const auto expression=alias?access.cast<const c::WindowExpression>(alias->child()):nullptr;
            const auto rank=expression?access.cast<const c::RankingWindowFunction>(expression->window_function()):nullptr;
            const auto aggregate=expression?access.cast<const c::AggregateExpression>(expression->window_function()):nullptr;
            const auto native=aggregate?access.cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()):nullptr;
            const auto nth=expression?access.cast<const c::NthValue>(expression->window_function()):nullptr;
            const bool size_based=expression && access.cast<const c::SizeBasedWindowFunction>(expression->window_function());
            const bool bound_function=!size_based && ((rank && rank->binding_matches_input()) ||
                (nth && nth->binding_matches_input()) ||
                (native && native->binding_matches_input() && aggregate->mode()==c::AggregateMode::Complete &&
                 !aggregate->is_distinct() && !aggregate->filter()));
            const auto frame=expression?access.cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):nullptr;
            if(!bound_function || !frame || frame->exclusion()!=c::WindowFrameExclusion::NoOthers || !(frame->frame_type()==c::RowFrame) ||
                !access.cast<const c::UnboundedPreceding>(frame->lower()) ||
                !access.cast<const c::CurrentRow>(frame->upper()) ||
                (!same_expressions(expression->window_spec()->partition_spec(),final->partition_spec()) &&
                 !same_expressions(expression->window_spec()->partition_spec(),window_partitions)) ||
                !same_expressions(expression->window_spec()->order_spec(),final->order_spec()))return {};
            const bool matching=rank && rank->kind()==function->kind() && rank->fast_equals(*function);
            const auto bound=matching?inference->extract_limits(filter->condition(),alias->to_attribute()):std::optional<int32_t>{};
            filtered_result |= bound && *bound>0 && *bound<=final->limit();
        }
        if(!filtered_result)return {};
        // Requirement preparation owns any needed Single/Hash Exchange and
        // Sort. A complete computed child need not manufacture a Shuffle.
        const bool direct_partitions=std::all_of(window_partitions.begin(),window_partitions.end(),
            [&](const auto &key){return bool(access.cast<const c::AttributeReference>(key));});
        const bool installed=direct_partitions && !final->order_spec().empty() &&
            (function->kind()==c::RankingWindowKind::RowNumber || function->kind()==c::RankingWindowKind::Rank ||
             function->kind()==c::RankingWindowKind::DenseRank);
        if(installed)return {};
        auto complete=window_node->with_new_children({partial->child()});
        if(project)complete=project->with_new_children({complete});
        return filter->with_new_children({complete});
    });
}
// Spark's Hash Exchange evaluates the partition expression for every input
// row. Native Shuffle routes stored scalar slots, so compute the same bound
// values inside the existing Task before its actual Exchange writer.
SparkPlan::Ptr materialize_window_partition_keys(const SparkPlan::Ptr &plan) {
    auto access=c::CurrentAccess::get();
    auto complete=retract_unsupported_window_candidates(plan);
    return complete->transform_up([&](const SparkPlan::Ptr &node)->std::optional<SparkPlan::Ptr> {
        const auto window_node=access.cast<const window::WindowExec>(node);
        if(!window_node)return {};
        const auto original_partitions=window_node->partition_spec();
        auto partitions=original_partitions;
        ProjectExec::NamedList values;
        for(const auto &attribute:window_node->child()->output())values.push_back(attribute);
        const auto width=values.size();
        for(auto &key:partitions) {
            if(access.cast<const c::AttributeReference>(key))continue;
            if(window_partition_input(key)==key || !key->resolved() || !key->deterministic() || key->throwable())
                throw UnsupportedNativePreparation("Window partition requires its qualified normalized input");
            auto slot=c::NodeFactory<c::Alias>::make(access,key,"__native_window_partition");
            values.push_back(slot);key=slot->to_attribute();
        }
        if(values.size()==width)return {};
        window::WindowExec::NamedList windows;
        for(const auto &named:window_node->window_expressions()) {
            const auto alias=access.cast<const c::Alias>(named);
            const auto expression=alias?access.cast<const c::WindowExpression>(alias->child()):nullptr;
            if(!expression)throw UnsupportedNativePreparation("Window partition slots require named WindowExpressions");
            const auto original=expression->window_spec();
            if(original->partition_spec().size()!=original_partitions.size())
                throw UnsupportedNativePreparation("Window partition specification width differs");
            for(size_t i=0;i<original_partitions.size();++i)
                if(!original->partition_spec()[i]->fast_equals(*original_partitions[i]) &&
                   !original->partition_spec()[i]->fast_equals(*window_partition_input(original_partitions[i])))
                    throw UnsupportedNativePreparation("Window partition specification differs from its actual input");
            auto spec=c::CurrentOrigin::with_origin(original->origin(),[&] {
                return c::NodeFactory<c::WindowSpecDefinition>::make(access,partitions,original->order_spec().to_vector(),
                    original->frame_specification(),original->native_binding());
            });
            spec->copy_tags_from(*original);
            auto rewritten=expression->with_new_children({expression->window_function(),spec});
            windows.push_back(access.cast<const c::NamedExpression>(alias->with_new_children({rewritten})));
        }
        auto input=c::NodeFactory<ProjectExec>::make(access,std::move(values),window_node->child());
        if(const auto logical=window_node->child()->logical_link())input->set_logical_link(logical);
        auto prepared=c::NodeFactory<window::WindowExec>::make(access,std::move(windows),partitions,window_node->order_spec(),input,window_node->require_all_cluster_keys_for_distribution());
        prepared->copy_tags_from(*window_node);
        if(const auto logical=window_node->logical_link())prepared->set_logical_link(logical);
        ProjectExec::NamedList output;
        for(const auto &attribute:window_node->output())output.push_back(attribute);
        auto result=c::NodeFactory<ProjectExec>::make(access,std::move(output),prepared);
        result->copy_tags_from(*window_node);
        return result;
    });
}
SparkPlan::Ptr materialize_hash_keys(const SparkPlan::Ptr &plan) {
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        const auto shuffle = access.cast<const exchange::ShuffleExchangeExec>(node);
        const auto hash = shuffle ? access.cast<const c::HashPartitioning>(shuffle->output_partitioning()) :
            PlanningBorrow<const c::HashPartitioning>{};
        if (!hash) return {};
        auto keys = hash->expressions();
        const auto requires_slot = [&](const c::Expression::Ptr &key) {
            return !access.cast<const c::AttributeReference>(key);
        };
        if (!std::any_of(keys.begin(), keys.end(), requires_slot)) return {};
        ProjectExec::NamedList projects;
        for (const auto &attribute : shuffle->child()->output()) projects.push_back(attribute);
        for (auto &key : keys) {
            if (!requires_slot(key)) continue;
            if (!key->resolved() || !key->deterministic())
                throw UnsupportedNativePreparation("native computed Hash keys require resolved deterministic expressions");
            auto slot = c::NodeFactory<c::Alias>::make(access, key, "__native_hash_key");
            projects.push_back(slot);
            key = slot->to_attribute();
        }
        auto input = c::NodeFactory<ProjectExec>::make(access, std::move(projects), shuffle->child());
        if (const auto logical = shuffle->child()->logical_link()) input->set_logical_link(logical);
        auto partitioning = c::NodeFactory<c::HashPartitioning>::make(access, std::move(keys), hash->num_partitions());
        auto routed = c::NodeFactory<exchange::ShuffleExchangeExec>::make(access, partitioning, input,
            shuffle->shuffle_origin(), shuffle->advisory_partition_size());
        routed->copy_tags_from(*shuffle);
        ProjectExec::NamedList output;
        for (const auto &attribute : shuffle->output()) output.push_back(attribute);
        auto result = c::NodeFactory<ProjectExec>::make(access, std::move(output), routed);
        result->copy_tags_from(*shuffle);
        return result;
    });
}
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
        const auto requires_slot = [&](const auto &key) {
            const auto expression = key->child();
            if (access.cast<const c::AttributeReference>(expression)) return false;
            // Keep the installed arithmetic profile. New expression families
            // must be safe to evaluate before comparison: Spark's comparator
            // may skip later keys, and TopK may compare only a subset of rows.
            return c::is_bound_bigint_column_offset(*expression) ||
                (expression->resolved() && expression->deterministic() && !expression->throwable());
        };
        if (!std::any_of(order.begin(), order.end(), requires_slot)) return {};
        const auto child = sort ? sort->child() : topk->child();
        ProjectExec::NamedList projects;
        for (const auto &attribute : child->output()) projects.push_back(attribute);
        for (auto &key : order) {
            if (!requires_slot(key)) continue;
            // Evaluation remains in the native Project/compiler. Materializing
            // a slot does not grant an unresolved or volatile expression native
            // eligibility, and must not evaluate equivalent-order annotations.
            if (!key->child()->resolved() || !key->child()->deterministic())
                throw UnsupportedNativePreparation("native computed sort keys require resolved deterministic expressions");
            auto slot = c::NodeFactory<c::Alias>::make(access, key->child(), "__native_sort_key");
            projects.push_back(slot);
            key = c::NodeFactory<c::SortOrder>::make(access, slot->to_attribute(), key->direction(), key->null_ordering(),
                key->same_order_expressions(), key->native_binding());
        }
        auto input = c::NodeFactory<ProjectExec>::make(access, projects, child);
        if (const auto logical = child->logical_link())
            input->set_logical_link(logical);
        if (topk) return topk->with_sort_order_and_child(std::move(order), input);
        auto sorted = c::NodeFactory<SortExec>::make(access, order, sort->global(), input, sort->test_spill_frequency());
        if (const auto logical = sort->logical_link())
            sorted->set_logical_link(logical);
        ProjectExec::NamedList output;
        for (const auto &attribute : sort->output()) output.push_back(attribute);
        auto result = c::NodeFactory<ProjectExec>::make(access, std::move(output), sorted);
        result->copy_tags_from(*sort);
        return result;
    });
}
SparkPlan::Ptr materialize_join_keys(const SparkPlan::Ptr &plan, bool at_shuffle = false) {
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        if (const auto loop = access.cast<const joins::BroadcastNestedLoopJoinExec>(node);
                !at_shuffle && loop && loop->build_side()==c::BuildLeft && c::LeftSemiOrAnti::unapply(loop->join_type())) {
            // Spark may choose the smaller left side as the final equi-join
            // fallback. The native semi/anti kernel preserves streamed left
            // rows and requires a complete right build. Select that existing
            // legal source orientation before EnsureRequirements/AQE stages.
            auto adjusted=c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access,
                loop->left(),loop->right(),c::BuildRight,loop->join_type(),loop->condition());
            adjusted->copy_tags_from(*loop);
            if (const auto logical=loop->logical_link()) adjusted->set_logical_link(logical);
            return adjusted;
        }
        const auto shuffled = access.cast<const joins::ShuffledHashJoinExec>(node);
        const auto broadcast = access.cast<const joins::BroadcastHashJoinExec>(node);
        const auto merge = access.cast<const joins::SortMergeJoinExec>(node);
        if ((!shuffled && !broadcast && !merge) || (at_shuffle && broadcast)) return {};
        if (at_shuffle && ((merge && merge->is_skew_join()) || (shuffled && shuffled->is_skew_join()))) return {};
        auto left_keys = shuffled ? shuffled->left_keys() : broadcast ? broadcast->left_keys() : merge->left_keys();
        auto right_keys = shuffled ? shuffled->right_keys() : broadcast ? broadcast->right_keys() : merge->right_keys();
        const auto requires_slot = [&](const c::Expression::Ptr &key) {
            if (at_shuffle)
                return !access.cast<const c::AttributeReference>(key) && key->resolved() && key->deterministic();
            const auto args = key->children();
            const auto coalesce = access.cast<const c::Coalesce>(key);
            const auto is_null = access.cast<const c::IsNull>(key);
            return (coalesce && args.size() == 2 &&
                access.cast<const c::AttributeReference>(args[0]) && access.cast<const c::Literal>(args[1]) &&
                !args[1]->nullable()) ||
                (is_null && access.cast<const c::AttributeReference>(is_null->child())) ||
                (!access.cast<const c::AttributeReference>(key) && native_join_key_can_be_materialized(key));
        };
        const auto needs_slots = [&](const SparkPlan::Expressions &keys) {
            return std::any_of(keys.begin(), keys.end(), requires_slot);
        };
        if (!needs_slots(left_keys) && !needs_slots(right_keys)) return {};
        if (left_keys.empty() || left_keys.size() != right_keys.size())
            throw std::invalid_argument("native Join requires paired nonempty keys");
        if ((broadcast && broadcast->is_null_aware_anti_join()) || (shuffled && shuffled->is_skew_join()) ||
                (merge && merge->is_skew_join()))
            throw UnsupportedNativePreparation("native computed Join keys require ordinary non-skew/non-NAAJ input");
        const auto materialize = [&](SparkPlan::Ptr child, SparkPlan::Expressions &keys) -> SparkPlan::Ptr {
            if (!needs_slots(keys)) return child;
            const auto original = keys;
            PlanningBorrow<const SortExec> sort;
            PlanningBorrow<const exchange::ShuffleExchangeExec> shuffle;
            auto input = child;
            if (at_shuffle) {
                sort = access.cast<const SortExec>(child);
                if (sort && sort->global()) return child;
                shuffle = access.cast<const exchange::ShuffleExchangeExec>(sort ? sort->child() : child);
                if (!shuffle) return child;
                const auto hash = access.cast<const c::HashPartitioning>(shuffle->output_partitioning());
                if (!hash) return child;
                const auto route = hash->expressions();
                if (route.size() != original.size() ||
                    !std::equal(route.begin(), route.end(), original.begin(),
                        [](const auto &actual, const auto &key) { return actual->semantic_equals(*key); }))
                    return child;
                // This Exchange already evaluates the complete key on every
                // routed row. Keep evaluation immediately at that boundary.
                input = shuffle->child();
            }
            ProjectExec::NamedList projects;
            for (const auto &attribute : input->output()) projects.push_back(attribute);
            for (size_t index = 0; index < keys.size(); ++index) {
                auto &key = keys[index];
                if (!requires_slot(key)) continue;
                if (at_shuffle) {
                    const auto previous = std::find_if(original.begin(), original.begin() + index,
                        [&](const auto &other) { return other->semantic_equals(*key); });
                    if (previous != original.begin() + index) {
                        key = keys[previous - original.begin()];
                        continue;
                    }
                }
                if (!key->resolved() || !key->deterministic())
                    throw UnsupportedNativePreparation("native computed Join key requires a resolved deterministic expression");
                auto slot = c::NodeFactory<c::Alias>::make(access, key, "__native_join_key");
                projects.push_back(slot);
                key = slot->to_attribute();
            }
            auto projected = c::NodeFactory<ProjectExec>::make(access, projects, input);
            if (const auto logical = input->logical_link())
                projected->set_logical_link(logical);
            if (!shuffle) return projected;
            auto partitioning = c::NodeFactory<c::HashPartitioning>::make(access, keys,
                shuffle->output_partitioning()->num_partitions());
            auto routed = c::NodeFactory<exchange::ShuffleExchangeExec>::make(access, partitioning,
                projected, shuffle->shuffle_origin(), shuffle->advisory_partition_size());
            routed->copy_tags_from(*shuffle);
            if (!sort) return routed;
            const auto slot_for = [&](const c::Expression::Ptr &expression) {
                const auto match = std::find_if(original.begin(), original.end(),
                    [&](const auto &key) { return expression->semantic_equals(*key); });
                return match == original.end() ? expression : keys[match - original.begin()];
            };
            auto orders = sort->sort_order();
            for (auto &order : orders) {
                const auto primary = slot_for(order->child());
                auto equivalents = order->same_order_expressions();
                std::transform(equivalents.begin(), equivalents.end(), equivalents.begin(), slot_for);
                if (primary == order->child() && equivalents == order->same_order_expressions()) continue;
                order = c::NodeFactory<c::SortOrder>::make(access, primary, order->direction(),
                    order->null_ordering(), equivalents, order->native_binding());
            }
            auto sorted = c::NodeFactory<SortExec>::make(access, orders, false, routed, sort->test_spill_frequency());
            sorted->copy_tags_from(*sort);
            return sorted;
        };
        auto left = materialize(node->children()[0], left_keys);
        auto right = materialize(node->children()[1], right_keys);
        if (left == node->children()[0] && right == node->children()[1]) return {};
        SparkPlan::Ptr joined;
        if (shuffled)
            joined = c::NodeFactory<joins::ShuffledHashJoinExec>::make(access, left_keys, right_keys,
                shuffled->join_type(), shuffled->build_side(), shuffled->condition(), left, right,
                shuffled->is_skew_join(), shuffled->require_all_cluster_keys_for_distribution());
        else if (broadcast)
            joined = c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, left_keys, right_keys,
                broadcast->join_type(), broadcast->build_side(), broadcast->condition(), left, right,
                broadcast->is_null_aware_anti_join(), broadcast->options());
        else
            joined = c::NodeFactory<joins::SortMergeJoinExec>::make(access, left_keys, right_keys,
                merge->join_type(), merge->condition(), left, right, merge->is_skew_join(),
                merge->require_all_cluster_keys_for_distribution());
        if (const auto logical = node->logical_link()) {
            // These slots implement the original key expressions. They do
            // not introduce logical nodes absent from AQE's current LP.
            joined->set_logical_link(logical);
        }
        // Hidden slots belong only to this Join's input/output domain. In
        // particular Semi/Anti retains its original left occurrence exactly.
        ProjectExec::NamedList output;
        for (const auto &attribute : node->output()) output.push_back(attribute);
        auto result = c::NodeFactory<ProjectExec>::make(access, std::move(output), joined);
        result->copy_tags_from(*node);
        return result;
    });
}
void validate_options(const NativeBatchPreparationOptions &options) {
    if (options.adaptive_execution)
        throw UnsupportedNativePreparation("AdaptiveSparkPlan execution is not installed");
    // Validate the same mandatory configuration before any rule can mutate tags.
    auto access = catalyst::CurrentAccess::get();
    (void)catalyst::NodeFactory<exchange::EnsureRequirements>::make(access,
        options.optimize_out_repartition, exchange::EnsureRequirements::DistributionPtr{}, options.requirements);
}
bool supported_internal_node(const SparkPlan &node) {
    return dynamic_cast<const SubqueryExec *>(&node) || dynamic_cast<const ReusedSubqueryExec *>(&node) ||
        dynamic_cast<const RDDScanExec *>(&node) || dynamic_cast<const EmptyRelationExec *>(&node) || dynamic_cast<const ProjectExec *>(&node) || dynamic_cast<const FilterExec *>(&node) ||
        dynamic_cast<const SortExec *>(&node) || dynamic_cast<const BaseLimitExec *>(&node) ||
        dynamic_cast<const CollectMetricsExec *>(&node) || dynamic_cast<const CollectLimitExec *>(&node) || dynamic_cast<const CollectTailExec *>(&node) ||
        dynamic_cast<const TakeOrderedAndProjectExec *>(&node) || dynamic_cast<const UnionExec *>(&node) ||
        dynamic_cast<const CoalesceExec *>(&node) || dynamic_cast<const ExpandExec *>(&node) ||
        dynamic_cast<const GenerateExec *>(&node) || dynamic_cast<const SampleExec *>(&node) ||
        dynamic_cast<const ReplicateRowsExec *>(&node) ||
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
bool is_bounded_scalar_subquery(SparkPlan::Ptr plan) {
    auto access = c::CurrentAccess::get();
    const auto reused = access.cast<const ReusedSubqueryExec>(plan);
    const auto scalar = access.cast<const SubqueryExec>(reused ? reused->child() : plan);
    return scalar && scalar->max_num_rows() == std::optional<int32_t>(2) && scalar->output().size() == 1;
}
void validate_expression(const c::Expression &node) {
    if (dynamic_cast<const c::PlanExpressionNode *>(&node) && !dynamic_cast<const ScalarSubquery *>(&node))
        throw UnsupportedNativePreparation("logical/physical subquery preparation requires an installed ordinary scalar descriptor");
    if (const auto *scalar=dynamic_cast<const ScalarSubquery *>(&node)) {
        if (!scalar->merged() && !is_bounded_scalar_subquery(scalar->plan()))
            throw UnsupportedNativePreparation("scalar subquery requires its actual bounded ordinary SubqueryExec");
    }
    const auto &patterns = node.tree_pattern_bits();
    if (patterns.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_EXPRESSION) ||
        patterns.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY))
        throw UnsupportedNativePreparation("dynamic pruning preparation is not installed");
    for (auto pattern : {c::TreePattern::PYTHON_UDF, c::TreePattern::SCALA_UDF,
            c::TreePattern::INVOKE, c::TreePattern::MAP_OBJECTS,
            c::TreePattern::SERIALIZE_FROM_OBJECT, c::TreePattern::DESERIALIZE_TO_OBJECT}) {
        if (patterns.contains_pattern(pattern))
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
    std::unordered_set<const BaseSubqueryExec *> qualified_pruning_subqueries;
    std::unordered_set<const BaseSubqueryExec *> merged_producers;
    std::unordered_set<const exchange::ReusedExchangeExec *> broadcast_views;
    std::unordered_set<const exchange::BroadcastExchangeExec *> broadcast_producers;
    std::function<void(const c::AnyTreeNode::AnyPtr &, bool)> visit_edge;
    const auto visit = [&](const c::AnyTreeNode::AnyPtr &tree) { visit_edge(tree, false); };
    visit_edge = [&](const c::AnyTreeNode::AnyPtr &tree, bool broadcast_build) {
        if (!tree) throw std::invalid_argument("null inner child in native batch preparation");
        // A shared node can occur under multiple parents. Check the incoming
        // edge before deduplicating the subtree, including stream positions.
        if (const auto view = access.cast<const exchange::ReusedExchangeExec>(tree)) {
            if (!broadcast_build ||
                    !view->get_tag_value(reuse::ReuseExchangeAndSubquery::NATIVE_BROADCAST_OCCURRENCE).value_or(false))
                throw UnsupportedNativePreparation("Exchange reuse is not installed");
            broadcast_views.insert(&*view);
        }
        if (!visited.insert(&*tree).second) return;
        std::optional<size_t> build_index;
        if (const auto expression = access.cast<const c::Expression>(tree)) {
            validate_expression(*expression);
            if (const auto scalar = access.cast<const ScalarSubquery>(expression); scalar && scalar->merged()) {
                if (!options.subquery_reuse)
                    throw UnsupportedNativePreparation("merged scalar requires subquery reuse");
                merged_producers.insert(&*scalar->plan());
            }
        }
        const auto logical = access.cast<const c::LogicalPlan>(tree);
        if (logical && logical->is_streaming())
            throw UnsupportedNativePreparation("streaming logical input is outside the batch preparation domain");
        std::unordered_set<const c::AnyTreeNode *> prepared_scan_subqueries;
        if (auto node = access.cast<const SparkPlan>(tree)) {
            if (access.cast<const PlanLater>(node))
                throw UnsupportedNativePreparation("PlanLater must be resolved by the Planner");
            if (access.cast<const adaptive::QueryStageExec>(node))
                throw UnsupportedNativePreparation("AQE query stages are outside native batch preparation");
            if (const auto hash = access.cast<const joins::BroadcastHashJoinExec>(node);
                    hash && options.exchange_reuse && !hash->is_null_aware_anti_join() &&
                    access.cast<const c::Inner>(hash->join_type())) {
                build_index = joins::NativeBroadcastJoinSides(hash->build_side()).build_index;
                const auto build = hash->children()[*build_index];
                if (const auto producer = access.cast<const exchange::BroadcastExchangeExec>(build))
                    broadcast_producers.insert(&*producer);
            }
            if (const auto subquery = access.cast<const BaseSubqueryExec>(node)) {
                if (!qualified_pruning_subqueries.count(&*subquery) && !merged_producers.count(&*subquery) &&
                        !is_bounded_scalar_subquery(node))
                    throw UnsupportedNativePreparation("physical subquery execution requires a bounded ordinary scalar SubqueryExec");
            }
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
            if (const auto sample = access.cast<const SampleExec>(node))
                sample->validate_native_parameters(0);
            if (access.cast<const LeafExecNode>(node)) {
                if (!node->output_partitioning())
                    throw std::invalid_argument("native preparation input has no output partitioning contract");
            } else if (!supported_internal_node(*node)) {
                throw UnsupportedNativePreparation("physical node " + node->node_name() + " has no installed preparation contract");
            }
            for (const auto &attribute : node->output())
                if (!attribute) throw std::invalid_argument("native preparation input has a null output attribute");
            const auto scan = access.cast<const datasources::v2::BatchScanExec>(node);
            for (const auto &expression : node->expressions()) {
                if (scan) {
                    if (const auto pruning = access.cast<const c::DynamicPruningExpression>(expression)) {
                        const auto member = access.cast<const InSubqueryExec>(pruning->child());
                        if (member && member->is_dynamic_pruning()) {
                            const auto subquery = access.cast<const SubqueryExec>(member->plan());
                            const auto key = access.cast<const c::AttributeReference>(member->child());
                            const auto output = scan->output();
                            if (subquery && key && !subquery->max_num_rows() && subquery->output().size()==1 &&
                                    (key->data_type()==duckdb::LogicalType::INTEGER || key->data_type()==duckdb::LogicalType::BIGINT) &&
                                    subquery->output().front()->data_type()==key->data_type() &&
                                    std::any_of(output.begin(),output.end(),[&](const auto &column) {
                                        return column->expr_id() == key->expr_id() &&
                                            column->name() == key->name() &&
                                            column->data_type() == key->data_type();
                                    })) {
                                visit(key);
                                if (const auto child = access.cast<const adaptive::AdaptiveSparkPlanExec>(subquery->child())) {
                                    if (key->data_type() != duckdb::LogicalType::BIGINT ||
                                            child->context()->session() != QueryExecutionSession::active_session())
                                        throw UnsupportedNativePreparation("independent DPP has a foreign native key preparation");
                                    prepared_scan_subqueries.insert(&*subquery);
                                } else {
                                    qualified_pruning_subqueries.insert(&*subquery);
                                    visit(subquery);
                                }
                                continue;
                            }
                        }
                    }
                }
                visit(expression);
            }
            if (const auto cache_scan = access.cast<const columnar::InMemoryTableScanExec>(node);
                    cache_scan && cache_scan->relation()->cache_builder()->disk_cache_statistics()) {
                // A sealed cache scan reads the published RDD. Its inner
                // display tree is the historical producer, not a Task input.
                return;
            }
        }
        if (logical)
            for (const auto &expression : logical->expressions()) visit(expression);
        // Ordinary foreach does not visit inner children (including expression
        // subplans). Preflight must not hide unsupported work in those fields.
        for (const auto &child : tree->inner_children())
            if (!prepared_scan_subqueries.count(&*child)) visit(child);
        const auto children = tree->display_children();
        for (size_t i = 0; i < children.size(); ++i)
            if (!prepared_scan_subqueries.count(&*children[i])) visit_edge(children[i], build_index == i);
    };
    visit(plan);
    for (const auto *view : broadcast_views) {
        const auto producer = access.cast<const exchange::BroadcastExchangeExec>(view->child());
        if (!producer || !broadcast_producers.count(&*producer))
            throw UnsupportedNativePreparation("native broadcast reuse lost its original Hash Join producer");
    }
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
    // real rules. QueryExecution installs ordinary PlanSubqueries with its
    // actual Session before this bounded installer. Main's optional native Hash
    // exchange and bounded scalar reuse follow these six rules.
    // Bucket/DPP/AQE and JVM codegen are outside this sequence.
    return {
        catalyst::NodeFactory<RemoveRedundantProjects>::make(access, options.remove_redundant_projects),
        catalyst::NodeFactory<exchange::EnsureRequirements>::make(access, options.optimize_out_repartition,
            exchange::EnsureRequirements::DistributionPtr{}, options.requirements),
        catalyst::NodeFactory<InsertSortForLimitAndOffset>::make(access, options.ordering_aware_limit_offset),
        catalyst::NodeFactory<ReplaceHashWithSortAgg>::make(access, options.replace_hash_with_sort_aggregate),
        catalyst::NodeFactory<RemoveRedundantSorts>::make(access, options.remove_redundant_sorts),
        catalyst::NodeFactory<RemoveRedundantWindowGroupLimits>::make(access, options.remove_redundant_window_group_limits)};
}
SparkPlan::Ptr prepare_native_window_frames(const SparkPlan::Ptr &plan) {
    if(!plan)throw std::invalid_argument("null native Window frame input");
    auto access=c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node)->std::optional<SparkPlan::Ptr> {
        const auto window_node=access.cast<const window::WindowExec>(node);
        if(!window_node)return {};
        const auto windows=window_node->window_expressions();
        struct Group { PlanningBorrow<const c::WindowFrame> frame; std::vector<size_t> indices; };
        std::vector<Group> groups;
        for(size_t i=0;i<windows.size();++i) {
            const auto alias=access.cast<const c::Alias>(windows[i]);
            const auto expression=alias?access.cast<const c::WindowExpression>(alias->child()):nullptr;
            if(!expression)throw UnsupportedNativePreparation("Window frame preparation requires named WindowExpressions");
            const auto frame=expression->window_spec()->frame_specification();
            auto group=std::find_if(groups.begin(),groups.end(),[&](const Group &value){return value.frame->fast_equals(*frame);});
            if(group==groups.end())groups.push_back({frame,{i}});
            else group->indices.push_back(i);
        }
        if(groups.size()<2)return {};
        if(!exchange::ValidateRequirements::validate_node(*window_node))
            throw UnsupportedNativePreparation("Window frame splitting requires its actual prepared distribution and ordering");
        auto source=window_node->child();
        while(access.cast<const ProjectExec>(source) || access.cast<const FilterExec>(source) || access.cast<const SortExec>(source))
            source=source->children()[0];
        if(access.cast<const window::WindowGroupLimitExec>(source))
            throw UnsupportedNativePreparation("WindowGroupLimit cannot certify different complete Window frames");
        ProjectExec::NamedList values;
        for(const auto &attribute:window_node->child()->output())values.push_back(attribute);
        const auto original_width=values.size();
        auto rewritten=windows;
        // Keep every original argument occurrence and its order. Evaluate the
        // shared input projection AFTER the prepared Sort/Exchange and BEFORE
        // any frame group; never move observable expressions across them.
        for(size_t i=0;i<windows.size();++i) {
            const auto alias=access.cast<const c::Alias>(windows[i]);
            const auto expression=access.cast<const c::WindowExpression>(alias->child());
            const auto function=expression->window_function();
            const auto aggregate=access.cast<const c::AggregateExpression>(function);
            // The frame group owns FILTER and its arguments. Hoisting an
            // argument would run it for rows the predicate rejects.
            if (aggregate && aggregate->filter()) continue;
            const auto native=aggregate?access.cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()):nullptr;
            const auto nth=access.cast<const c::NthValue>(function);
            const auto navigation=access.cast<const c::LeadLag>(function);
            if(access.cast<const c::RankingWindowFunction>(function))continue;
            const auto window_function=access.cast<const c::WindowFunction>(function);
            if (window_function && window_function->keeps_arguments_in_frame()) continue;
            const c::Expression::Ptr value_function=nth?c::Expression::Ptr(nth):navigation?c::Expression::Ptr(navigation):c::Expression::Ptr(native);
            if(!value_function)throw UnsupportedNativePreparation("Window frame splitting requires its bound native function family");
            const auto original=value_function->children();
            c::Expression::Children arguments(original.begin(),original.end());
            const auto count=(nth || navigation)?size_t(1):arguments.size();
            bool changed=false;
            for(size_t j=0;j<count;++j) {
                if(access.cast<const c::AttributeReference>(arguments[j]))continue;
                auto slot=c::NodeFactory<c::Alias>::make(access,arguments[j],"__native_window_frame_argument");
                values.push_back(slot);arguments[j]=slot->to_attribute();changed=true;
            }
            if(!changed)continue;
            auto prepared=value_function->with_new_children(std::move(arguments));
            if(aggregate)prepared=aggregate->with_new_children({prepared});
            const auto next=expression->with_new_children({prepared,expression->window_spec()});
            rewritten[i]=access.cast<const c::NamedExpression>(alias->with_new_children({next}));
        }
        SparkPlan::Ptr result=window_node->child();
        if(values.size()!=original_width) {
            // A Window retains source PP ordering but does not publish EP order.
            // Restore a real local Sort before evaluating private value slots
            // over that computed output, just as for ordered Window consumers.
            auto ordered_source=result;
            while(access.cast<const ProjectExec>(ordered_source) || access.cast<const FilterExec>(ordered_source))
                ordered_source=ordered_source->children()[0];
            if(access.cast<const window::WindowExec>(ordered_source) && !result->output_ordering().empty()) {
                auto sorted=c::NodeFactory<SortExec>::make(access,result->output_ordering(),false,result);
                if(const auto logical=result->logical_link())sorted->set_logical_link(logical);
                result=sorted;
            }
            result=c::NodeFactory<ProjectExec>::make(access,std::move(values),result);
        }
        for(const auto &group:groups) {
            window::WindowExec::NamedList expressions;
            for(auto index:group.indices)expressions.push_back(rewritten[index]);
            result=c::NodeFactory<window::WindowExec>::make(access,std::move(expressions),
                window_node->partition_spec(),window_node->order_spec(),result,window_node->require_all_cluster_keys_for_distribution());
        }
        ProjectExec::NamedList output;
        for(const auto &attribute:window_node->output())output.push_back(attribute);
        result=c::NodeFactory<ProjectExec>::make(access,std::move(output),result);
        result->copy_tags_from(*node);
        if(!exchange::ValidateRequirements::validate(*result))
            throw UnsupportedNativePreparation("Window frame splitting changed prepared distribution or ordering");
        return result;
    });
}
namespace {
class PrepareNativeWindowFrames final : public c::Rule<SparkPlan> {
    struct GCArgs { std::string name; };
    friend struct c::NodeFactory<PrepareNativeWindowFrames>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"lemo.execution.PrepareNativeWindowFrames"}; }
public:
    PrepareNativeWindowFrames(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Rule(access,std::move(args.name)) {}
    Ptr apply(const Ptr &plan) const override { return prepare_native_window_frames(plan); }
};
}
PlanningBorrow<const catalyst::Rule<SparkPlan>> native_window_frame_preparation() {
    auto access=c::CurrentAccess::get();return c::NodeFactory<PrepareNativeWindowFrames>::make(access);
}
SparkPlan::Ptr prepare_native_window_consumers(const SparkPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null native Window consumer input");
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        const auto limit = access.cast<const BaseLimitExec>(node);
        if (!limit) return {};
        auto input = limit->child();
        auto source = input;
        while (access.cast<const ProjectExec>(source) || access.cast<const FilterExec>(source)) {
            if (source->children().size() != 1) return {};
            source = source->children()[0];
        }
        if (!access.cast<const window::WindowExec>(source)) return {};
        const auto inherited = input->output_ordering();
        if (inherited.empty()) return {};
        // Retain the complete inherited PP ordering, including equivalences
        // used by already-prepared ancestors. NativeSortBinding binds primary
        // keys against the actual computed layout; the Sort publishes real EP
        // ordering without inferring materialized order from Window metadata.
        auto sorted = c::NodeFactory<SortExec>::make(access, inherited, false, input);
        if (const auto logical = input->logical_link()) sorted->set_logical_link(logical);
        return limit->with_new_children({sorted});
    });
}
namespace {
class PrepareNativeWindowConsumers final : public c::Rule<SparkPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<PrepareNativeWindowConsumers>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"lemo.execution.PrepareNativeWindowConsumers"};
    }
public:
    PrepareNativeWindowConsumers(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &plan) const override { return prepare_native_window_consumers(plan); }
};
}
PlanningBorrow<const catalyst::Rule<SparkPlan>> native_window_consumer_preparation() {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<PrepareNativeWindowConsumers>::make(access);
}
namespace {
bool ordinary_aggregate_phase(const SparkPlan::Ptr &plan, c::AggregateMode mode) {
    auto access = c::CurrentAccess::get();
    const auto hash = access.cast<const aggregate::HashAggregateExec>(plan);
    const auto sorted = access.cast<const aggregate::SortAggregateExec>(plan);
    if (!hash && !sorted) return false;
    const auto calls = hash ? hash->aggregate_expressions() : sorted->aggregate_expressions();
    return !calls.empty() && std::all_of(calls.begin(), calls.end(), [mode](const auto &call) {
        return call->mode() == mode && !call->is_distinct();
    });
}

PlanningBorrow<const c::HashPartitioning> grouped_hash_route(
        const c::PartitioningPtr &partitioning, const c::ClusteredDistribution &distribution) {
    auto access = c::CurrentAccess::get();
    if (const auto collection = access.cast<const c::PartitioningCollection>(partitioning)) {
        for (const auto &candidate : collection->partitionings())
            if (const auto route = grouped_hash_route(candidate, distribution)) return route;
    }
    const auto hash = access.cast<const c::HashPartitioning>(partitioning);
    return hash && hash->satisfies(distribution) ? hash : nullptr;
}

SparkPlan::Ptr prepare_native_grouped_final_inputs(const SparkPlan::Ptr &plan) {
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        if (!ordinary_aggregate_phase(node, c::AggregateMode::Final)) return {};
        const auto distribution = access.cast<const c::ClusteredDistribution>(node->required_child_distribution().at(0));
        if (!distribution) return {};
        auto partial = node->children()[0];
        while (const auto sort = access.cast<const SortExec>(partial)) {
            if (sort->global()) return {};
            partial = sort->child();
        }
        if (!ordinary_aggregate_phase(partial, c::AggregateMode::Partial)) return {};
        const auto route = grouped_hash_route(partial->output_partitioning(), *distribution);
        if (!route || route->num_partitions() <= 1) return {};
        auto source = partial->children()[0];
        while (access.cast<const ProjectExec>(source) || access.cast<const FilterExec>(source) ||
                access.cast<const SortExec>(source)) {
            source = source->children()[0];
        }
        const auto join = access.cast<const joins::SortMergeJoinExec>(source);
        if (!join) return {};
        // Ordinary Inner SMJ publishes routing-key lineage through the
        // inherited Partial/local Final keyed chain. Other Join variants keep
        // their existing materialized proof boundary.
        if (access.cast<const c::Inner>(join->join_type())) return {};

        SparkPlan::Ptr input = c::NodeFactory<exchange::ShuffleExchangeExec>::make(access,
            route, partial, exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
        const auto ordering = node->required_child_ordering().at(0);
        if (!c::SortOrder::ordering_satisfies(input->output_ordering(), ordering))
            input = c::NodeFactory<SortExec>::make(access, ordering, false, input);
        return node->with_new_children({input});
    });
}
// These ordered fragments preserve partitioning in Spark, while their native
// codecs certify only input routing. Materialize an actual route for the consumer.
SparkPlan::Ptr prepare_native_merge_join_inputs(const SparkPlan::Ptr &plan) {
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        const auto join = access.cast<const joins::SortMergeJoinExec>(node);
        if (!join || join->is_skew_join()) return {};
        SparkPlan::Children inputs{node->children()[0], node->children()[1]};
        const auto distributions = node->required_child_distribution();
        const auto orderings = node->required_child_ordering();
        bool changed = false;
        for (size_t side = 0; side < inputs.size(); ++side) {
            auto source = inputs[side];
            while (access.cast<const ProjectExec>(source) || access.cast<const FilterExec>(source) ||
                   access.cast<const SortExec>(source)) {
                source = source->children()[0];
            }
            const auto producer = access.cast<const joins::SortMergeJoinExec>(source);
            if (!producer || (!c::LeftSemiOrAnti::unapply(producer->join_type()) &&
                              !access.cast<const c::ExistenceJoin>(producer->join_type()))) continue;
            const auto distribution = access.cast<const c::ClusteredDistribution>(distributions[side]);
            if (!distribution) continue;
            const auto route = grouped_hash_route(inputs[side]->output_partitioning(), *distribution);
            if (!route || route->num_partitions() <= 1) continue;
            auto input = inputs[side];
            if (const auto sort = access.cast<const SortExec>(input); sort && !sort->global())
                input = sort->child();
            SparkPlan::Ptr exchange = c::NodeFactory<exchange::ShuffleExchangeExec>::make(
                access, route, input, exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
            inputs[side] = c::NodeFactory<SortExec>::make(access, orderings[side], false, exchange);
            changed = true;
        }
        if (changed) return node->with_new_children(inputs);
        return {};
    });
}

}
SparkPlan::Ptr prepare_native_batch_plan(const SparkPlan::Ptr &plan,
    const NativeBatchPreparationOptions &options, catalyst::PlanChangeLogSettings logging) {
    validate_native_batch_preparation_input(plan, options);
    auto candidate=retract_unsupported_window_candidates(plan);
    auto result = QueryExecution::prepare_for_execution(build_native_batch_preparations(options), candidate,
        std::move(logging));
    const auto grouped = prepare_native_grouped_final_inputs(result);
    if (!grouped->fast_equals(*result) && !exchange::ValidateRequirements::validate(*grouped)) {
        auto access = c::CurrentAccess::get();
        auto requirements = c::NodeFactory<exchange::EnsureRequirements>::make(access,
            options.optimize_out_repartition, exchange::EnsureRequirements::DistributionPtr{}, options.requirements);
        result = requirements->apply(grouped);
    } else {
        result = grouped;
    }
    result = prepare_native_window_frames(result);
    result = prepare_native_window_consumers(result);
    result = prepare_native_shuffle_join_keys(prepare_native_merge_join_inputs(result));
    {
        auto access = catalyst::CurrentAccess::get();
        auto rule = catalyst::NodeFactory<reuse::ReuseExchangeAndSubquery>::make(access, options.exchange_reuse, options.subquery_reuse, true);
        auto reused = rule->apply(result);
        // Native reuse represents output remapping with Project/Alias. Finish
        // redundant-view cleanup before RDD lowering signs Exchange identities;
        // otherwise AQE's initial preparation can copy an enclosing signed
        // Exchange when it removes an identity-only occurrence view.
        reused = catalyst::NodeFactory<RemoveRedundantProjects>::make(access,
            options.remove_redundant_projects)->apply(reused);
        reused = rule->reuse_native_join_subplans(reused);
        if (!exchange::ValidateRequirements::validate(*reused))
            throw UnsupportedNativePreparation("native CTE/exchange sharing changed required properties");
        result = std::move(reused);
    }
    validate_native_batch_preparation_output(result, options);
    return result;
}
SparkPlan::Ptr prepare_native_shuffle_join_keys(const SparkPlan::Ptr &plan) {
    return materialize_join_keys(plan, true);
}
bool native_join_key_can_be_materialized(const catalyst::Expression::Ptr &key) {
    if (!key || !key->resolved() || !key->deterministic()) return false;
    if (!key->throwable()) return true;
    const auto cast = catalyst::CurrentAccess::get().cast<const catalyst::Cast>(key);
    // DuckDB conservatively marks decimal casts as throwable. Only this
    // key projection may use the already bound default, lossless widening.
    return cast && cast->data_type().id() == duckdb::LogicalTypeId::DECIMAL &&
        cast->binding_matches_input() && cast->native_binding()->safe_numeric_widening &&
        cast->native_binding()->consistent && !cast->native_binding()->volatile_expression &&
        !cast->child()->throwable();
}
SparkPlan::Ptr prepare_native_expression_keys(const SparkPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null native expression-key input");
    // Preserve the shared slot when a child already has its final Hash route.
    auto routed = prepare_native_shuffle_join_keys(plan);
    return materialize_join_keys(materialize_sort_keys(materialize_hash_keys(materialize_window_partition_keys(routed))));
}
} // namespace lemo::execution
