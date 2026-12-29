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
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/native_rdd_attributes.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/execution/subquery.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/native_broadcast_join.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include <unordered_map>
#include <algorithm>
namespace lemo::execution::reuse {
namespace c = catalyst;
namespace {
struct PlanHash {
    size_t operator()(const SparkPlan::Ptr &plan) const { return plan->hash_code(); }
};
struct PlanEqual {
    bool operator()(const SparkPlan::Ptr &left, const SparkPlan::Ptr &right) const {
        return left->fast_equals(*right);
    }
};
using Exchange = PlanningBorrow<const exchange::Exchange>;
using Shuffle = PlanningBorrow<const exchange::ShuffleExchangeExec>;

SparkPlan::Ptr cte_comparison_tree(PlanningOwnerAccess &access, const SparkPlan::Ptr &canonical) {
    // Canonical parent expressions already address their inputs by ordinal.
    // Join input views are already handled by ProjectExec::do_canonicalize.
    // Nested materialized CTEs additionally require the same definition ID.
    if (const auto project = access.cast<const ProjectExec>(canonical);
            project && project->get_tag_value(ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE).value_or(false)) {
        const auto logical = project->logical_link();
        const auto shuffle = access.cast<const exchange::ShuffleExchangeExec>(project->child());
        const auto producer = shuffle ? shuffle->logical_link() : nullptr;
        const auto id = logical ? logical->get_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID) : std::nullopt;
        const auto producer_id = producer ?
            producer->get_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID) : std::nullopt;
        if (id && producer_id == id) {
            const auto projects = project->project_list();
            const auto input = project->child()->output();
            bool positional = projects.size() == input.size();
            for (size_t i = 0; positional && i < projects.size(); ++i) {
                const auto alias = access.cast<const c::Alias>(projects[i]);
                const auto attribute = alias ? access.cast<const c::AttributeReference>(alias->child()) : nullptr;
                positional = attribute && attribute->expr_id() == c::ExprId(static_cast<int64_t>(i)) &&
                    attribute->data_type().EqualsIncludingCollation(input[i]->data_type()) &&
                    c::same_type_annotations(attribute->type_annotations(), input[i]->type_annotations());
            }
            if (positional) return cte_comparison_tree(access, shuffle);
        }
    }
    return canonical->map_children([&](const SparkPlan::Ptr &child) {
        return cte_comparison_tree(access, child);
    });
}

SparkPlan::Ptr alias_output(PlanningOwnerAccess &access, SparkPlan::Ptr producer, SparkPlan::Ptr occurrence) {
    const auto original = producer->output(), expected = occurrence->output();
    if (original.size() != expected.size()) return {};
    ProjectExec::NamedList aliases;
    for (size_t i = 0; i < original.size(); ++i) {
        const auto attribute = expected[i];
        auto alias = c::NodeFactory<c::Alias>::make(access, original[i], attribute->name(),
            attribute->expr_id(), attribute->qualifier(), std::optional<c::Metadata>(attribute->metadata()));
        if (!alias->to_attribute()->fast_equals(*attribute)) return {};
        aliases.push_back(alias);
    }
    auto projected = c::NodeFactory<ProjectExec>::make(access, std::move(aliases), producer);
    projected->copy_tags_from(*occurrence);
    return projected;
}

SparkPlan::Ptr project_occurrence(PlanningOwnerAccess &access, Exchange producer, Exchange occurrence,
        c::LogicalPlan::Ptr logical) {
    const auto projected = alias_output(access, producer, occurrence);
    if (!projected) return {};
    projected->set_tag_value(SparkPlan::LOGICAL_PLAN_TAG, logical);
    projected->set_tag_value(ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE, true);
    return projected;
}

c::LogicalPlan::Ptr requirements_occurrence(PlanningOwnerAccess &access, Shuffle shuffle) {
    if (!shuffle || shuffle->shuffle_origin() != exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
            shuffle->advisory_partition_size() ||
            !access.cast<const c::HashPartitioning>(shuffle->output_partitioning()) || !shuffle->deterministic()) return {};
    const auto logical = shuffle->child()->logical_link();
    if (!logical) return {};
    const auto physical_output = shuffle->output(), logical_output = logical->output();
    if (physical_output.size() != logical_output.size() || !std::equal(physical_output.begin(), physical_output.end(),
            logical_output.begin(), [](const auto &physical, const auto &bound) {
                // Physical Filter can prove non-nullability that the LP does not expose.
                return (!physical->nullable() || bound->nullable()) &&
                    physical->with_nullability(bound->nullable())->fast_equals(*bound);
            })) return {};
    return logical;
}

// SQL equality need not preserve a literal's representation (signed zero,
// intervals, nested values). Also avoid reordering potentially failing inputs
// when canonicalizing commutative predicates.
bool unsafe_scalar_expression(const c::Expression::Ptr &expression) {
    const auto *expr = &*expression;
    if (const auto *literal = dynamic_cast<const c::Literal *>(expr)) {
        const auto type = literal->data_type();
        using Id = duckdb::LogicalTypeId;
        return !type.IsIntegral() && type.id() != Id::BOOLEAN && type.id() != Id::DECIMAL &&
            type.id() != Id::DATE;
    }
    if (dynamic_cast<const c::And *>(expr) || dynamic_cast<const c::Or *>(expr) ||
            dynamic_cast<const c::In *>(expr) || dynamic_cast<const c::BinaryComparison *>(expr)) {
        for (const auto &child : expr->children()) if (child->throwable()) return true;
    }
    return false;
}

// A canonical match is useful only for a pure computation with a fixed input.
// In particular, exclude dynamic filters, nested plans, metrics, LIMIT/sample,
// adaptive stages and opaque leaves. BatchScan equality requires the same Batch.
bool fixed_scalar_input(const SparkPlan::Ptr &node, bool staged_scans = false) {
    if (staged_scans) {
        if (const auto *stage = dynamic_cast<const adaptive::ShuffleQueryStageExec *>(&*node))
            return stage->is_materialized() && fixed_scalar_input(stage->shuffle());
    }
    if (const auto *scan = dynamic_cast<const datasources::v2::BatchScanExec *>(&*node))
        return scan->runtime_filters().empty();
    if (const auto *range = dynamic_cast<const RangeExec *>(&*node))
        return !range->range()->is_streaming() && range->range()->num_slices().has_value();
    const auto *op = &*node;
    const auto *hash = dynamic_cast<const aggregate::HashAggregateExec *>(op);
    // HashAggregate includes the result attributes in its canonical input
    // ordinals. SortAggregate cannot prove that two result slots coincide.
    if (hash) {
        if (hash->is_streaming()) return false;
        for (const auto &call : hash->aggregate_expressions()) {
            const auto function = c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(call->aggregate_function());
            if (!function || function->order_dependent()) return false;
        }
    } else if (!dynamic_cast<const ProjectExec *>(op) && !dynamic_cast<const FilterExec *>(op) &&
            !dynamic_cast<const UnionExec *>(op) && !dynamic_cast<const SortExec *>(op) &&
            !dynamic_cast<const joins::SortMergeJoinExec *>(op) &&
            !dynamic_cast<const joins::ShuffledHashJoinExec *>(op) &&
            !dynamic_cast<const joins::BroadcastHashJoinExec *>(op) &&
            !dynamic_cast<const exchange::ShuffleExchangeExec *>(op) &&
            !dynamic_cast<const exchange::BroadcastExchangeExec *>(op)) return false;
    for (const auto &expression : node->expressions())
        if (expression->exists(unsafe_scalar_expression)) return false;
    for (const auto &child : node->children()) if (!fixed_scalar_input(child, staged_scans)) return false;
    return true;
}

bool reusable_scalar(const BaseSubqueryExec &plan) {
    const auto *ordinary = dynamic_cast<const SubqueryExec *>(&plan);
    if (!ordinary || ordinary->max_num_rows() != 2 || ordinary->output().size() != 1) return false;
    const auto child = ordinary->child();
    return !child->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION) &&
        fixed_scalar_input(child) && child->deterministic();
}

using Broadcast = PlanningBorrow<const exchange::BroadcastExchangeExec>;
using BroadcastProducers = std::unordered_map<SparkPlan::Ptr, Broadcast, PlanHash, PlanEqual>;

// Only ordinary broadcast filters may admit a direct binary string equality.
// Literal::same_parameters compares the stored VARCHAR bytes, including their
// length. A collation, alias or an intervening expression needs a separate proof.
bool safe_broadcast_filter(PlanningOwnerAccess &access, const c::Expression::Ptr &expr) {
    if (const auto both = access.cast<const c::And>(expr))
        return !unsafe_scalar_expression(expr) && safe_broadcast_filter(access, both->left()) &&
            safe_broadcast_filter(access, both->right());
    if (const auto equal = access.cast<const c::EqualTo>(expr)) {
        const auto column = access.cast<const c::AttributeReference>(equal->left());
        const auto literal = access.cast<const c::Literal>(equal->right());
        if (column && literal && literal->data_type().id() == duckdb::LogicalTypeId::VARCHAR) {
            const auto plain = [](const duckdb::LogicalType &type) {
                return type.id() == duckdb::LogicalTypeId::VARCHAR && !type.HasAlias() &&
                    duckdb::StringType::GetCollation(type).empty();
            };
            return !literal->nullable() && equal->binding_matches_input() &&
                plain(column->data_type()) && plain(literal->data_type()) && plain(equal->native_binding()->input_type);
        }
    }
    return !expr->exists(unsafe_scalar_expression);
}

// Limit ordinary native broadcast reuse to row-local, fixed scan builds.
// BatchScanExec equality requires the very same Batch, not just a table name.
bool fixed_scan_input(PlanningOwnerAccess &access, SparkPlan::Ptr input, bool ordinary_broadcast = false) {
    while (access.cast<const ProjectExec>(input) || access.cast<const FilterExec>(input)) {
        const bool filter = ordinary_broadcast && access.cast<const FilterExec>(input);
        for (const auto &expr : input->expressions()) {
            if (!expr->deterministic() || expr->throwable() ||
                    expr->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION) ||
                    (filter ? !safe_broadcast_filter(access, expr) : expr->exists(unsafe_scalar_expression))) return false;
        }
        input = input->children().front();
    }
    const auto scan = access.cast<const datasources::v2::BatchScanExec>(input);
    return scan && scan->runtime_filters().empty() && scan->deterministic();
}

// A build may additionally filter a fixed scan by an already shared
// semi-join exchange. The right side must be the same materialization,
// not two independent plans which happen to have the same result.
Shuffle shared_semi_input(PlanningOwnerAccess &access, const SparkPlan::Ptr &input) {
    const auto semi = access.cast<const joins::SortMergeJoinExec>(input);
    if (!semi || semi->is_skew_join() || semi->condition() || !access.cast<const c::LeftSemi>(semi->join_type()) ||
            !semi->deterministic() || input->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION)) return {};
    const auto left = access.cast<const SortExec>(semi->left());
    const auto right = access.cast<const SortExec>(semi->right());
    if (!left || !right || left->global() || right->global()) return {};
    const auto scan = access.cast<const exchange::ShuffleExchangeExec>(left->child());
    const auto view = access.cast<const ProjectExec>(right->child());
    if (!requirements_occurrence(access, scan) || !fixed_scan_input(access, scan->child()) || !view ||
            !view->get_tag_value(ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE).value_or(false)) return {};
    for (const auto &key : semi->left_keys()) if (!access.cast<const c::AttributeReference>(key)) return {};
    for (const auto &key : semi->right_keys()) if (!access.cast<const c::AttributeReference>(key)) return {};
    return access.cast<const exchange::ShuffleExchangeExec>(view->child());
}

SparkPlan::Ptr reuse_native_broadcast(PlanningOwnerAccess &access, SparkPlan::Ptr node,
        BroadcastProducers &producers) {
    const auto join = access.cast<const joins::BroadcastHashJoinExec>(node);
    if (!join || join->is_null_aware_anti_join() || !access.cast<const c::Inner>(join->join_type())) return {};
    const auto side = joins::NativeBroadcastJoinSides(join->build_side()).build_index;
    const auto exchange = access.cast<const exchange::BroadcastExchangeExec>(join->children()[side]);
    if (!exchange) return {};
    const auto mode = access.cast<const joins::HashedRelationBroadcastMode>(exchange->mode());
    if (!mode || mode->is_null_aware()) return {};
    for (const auto &key : mode->keys()) {
        if (!key->deterministic() || key->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION))
            return {};
    }
    const auto shared = shared_semi_input(access, exchange->child());
    if (!shared && !fixed_scan_input(access, exchange->child(), true)) return {};
    const auto producer = producers.emplace(exchange->canonicalized(), exchange).first->second;
    // BroadcastPartitioning satisfies a consumer by the actual bound
    // mode. Canonicalization alone can normalize distinct comparisons.
    if (producer == exchange || !(*producer->mode() == *exchange->mode()) ||
            (shared && shared != shared_semi_input(access, producer->child()))) return {};
    const auto writer = producer->output(), reader = exchange->output();
    if (writer.size() != reader.size()) return {};
    for (size_t i = 0; i < reader.size(); ++i) {
        if (writer[i]->nullable() != reader[i]->nullable() ||
                !writer[i]->data_type().EqualsIncludingCollation(reader[i]->data_type()) ||
                !c::same_type_annotations(writer[i]->type_annotations(), reader[i]->type_annotations())) return {};
    }
    auto children = join->children().to_vector();
    children[side] = c::NodeFactory<exchange::ReusedExchangeExec>::make(access, reader, producer);
    children[side]->set_tag_value(ReuseExchangeAndSubquery::NATIVE_BROADCAST_OCCURRENCE, true);
    return join->with_new_children(children);
}

// Two independent Hash writers can feed different broadcast joins from one
// fixed partition. Keep the very same stream root (and therefore the same
// execution RDD) and restore reader ExprIds *above* the join. An alias under
// the join would create two different narrow region roots.
using PlanProducers = std::unordered_map<SparkPlan::Ptr, SparkPlan::Ptr, PlanHash, PlanEqual>;

SparkPlan::Ptr reuse_fixed_probe(PlanningOwnerAccess &access, Shuffle writer, PlanProducers &inputs) {
    if (writer->shuffle_origin() != exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
            !access.cast<const c::HashPartitioning>(writer->output_partitioning()) ||
            writer->advisory_partition_size()) return {};
    const auto project = access.cast<const ProjectExec>(writer->child());
    const auto join = access.cast<const joins::BroadcastHashJoinExec>(project ? project->child() : writer->child());
    if (!join || join->condition() || join->is_null_aware_anti_join() ||
            !access.cast<const c::Inner>(join->join_type())) return {};
    const joins::NativeBroadcastJoinSides sides(join->build_side());
    auto children = join->children().to_vector();
    const auto build_input = children[sides.build_index];
    const auto reused = access.cast<const exchange::ReusedExchangeExec>(build_input);
    const auto build = access.cast<const exchange::BroadcastExchangeExec>(reused ? reused->child() : build_input);
    const auto stream = children[sides.stream_index];
    if (!build || !fixed_scan_input(access, build->child(), true) || !fixed_scan_input(access, stream)) return {};
    auto left = join->left_keys(), right = join->right_keys();
    auto &keys = sides.stream_index == 0 ? left : right;
    if (keys.size() != 1) return {};
    const auto reference = access.cast<const c::AttributeReference>(keys.front());
    if (!reference) return {};

    const auto canonical = stream->canonicalized();
    auto [entry, inserted] = inputs.emplace(canonical, stream);
    if (inserted || !entry->second || entry->second == stream) return {};
    const auto source = entry->second;
    const auto original = source->output(), expected = stream->output();
    if (original.size() != expected.size()) return {};
    const auto other = build_input->output();
    std::optional<size_t> key;
    for (size_t i = 0; i < original.size(); ++i) {
        if (original[i]->nullable() != expected[i]->nullable() ||
                !original[i]->data_type().EqualsIncludingCollation(expected[i]->data_type()) ||
                !c::same_type_annotations(original[i]->type_annotations(), expected[i]->type_annotations())) return {};
        for (const auto &attr : other) if (attr->expr_id() == original[i]->expr_id()) return {};
        for (size_t j = 0; j < i; ++j)
            if (original[i]->expr_id() == original[j]->expr_id() || expected[i]->expr_id() == expected[j]->expr_id())
                return {};
        // Bind by ExprId as BindReferences does. A physical IsNotNull
        // may tighten nullability and a qualifier is not a different slot.
        if (expected[i]->expr_id() == reference->expr_id()) {
            if (!native_rdd::same_key_reference(*reference, *expected[i])) return {};
            key = i;
        }
    }
    if (!key) return {};
    keys.front() = original[*key];
    children[sides.stream_index] = source;
    auto rebound = c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, std::move(left), std::move(right),
        join->join_type(), join->build_side(), std::nullopt, children[0], children[1], false, join->options());
    const auto view = alias_output(access, rebound, join);
    if (!view) return {};
    // Bound the simultaneous build and writer fanout to one pair.
    entry->second = {};
    return writer->with_new_children({project ? project->with_new_children({view}) : view});
}

using JoinProducers = std::unordered_map<SparkPlan::Ptr, Shuffle, PlanHash, PlanEqual>;

// Only share the rows above a finished aggregation. The Partial buffers
// and their exact binding to Final stay inside the original producer.
bool fixed_final_aggregate_input(PlanningOwnerAccess &access, Shuffle shuffle) {
    auto input = shuffle->child();
    while (access.cast<const ProjectExec>(input) || access.cast<const FilterExec>(input))
        input = input->children().front();
    const auto hash = access.cast<const aggregate::HashAggregateExec>(input);
    if (!hash || hash->aggregate_expressions().empty()) return false;
    for (const auto &call : hash->aggregate_expressions())
        if (call->mode() != c::AggregateMode::Final) return false;
    return !shuffle->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION) &&
        fixed_scalar_input(shuffle);
}

bool fixed_merge_scan(PlanningOwnerAccess &access, Shuffle occurrence) {
    if (!fixed_scan_input(access, occurrence->child())) return false;
    const auto hash = access.cast<const c::HashPartitioning>(occurrence->output_partitioning());
    for (const auto &key : hash->expressions())
        if (!access.cast<const c::AttributeReference>(key)) return false;
    return true;
}

// Keep Partial's opaque state slots and their Final consumer together. Only
// ordinary result columns can be rebound at the second occurrence.
SparkPlan::Ptr reuse_grouped_join(PlanningOwnerAccess &access, SparkPlan::Ptr node, PlanProducers &producers) {
    using Hash = aggregate::HashAggregateExec;
    const auto final = access.cast<const Hash>(node);
    if (!final || final->grouping_expressions().empty() || final->aggregate_expressions().empty()) return {};
    const auto shuffle = access.cast<const exchange::ShuffleExchangeExec>(final->child());
    if (!shuffle || shuffle->shuffle_origin() != exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
            shuffle->advisory_partition_size() || !access.cast<const c::HashPartitioning>(shuffle->output_partitioning())) return {};
    const auto partial = access.cast<const Hash>(shuffle->child());
    if (!partial || partial->required_child_distribution_expressions() ||
            partial->aggregate_expressions().size() != final->aggregate_expressions().size()) return {};
    const auto project = access.cast<const ProjectExec>(partial->child());
    const auto join = access.cast<const joins::SortMergeJoinExec>(project ? project->child() : partial->child());
    if (!join || join->is_skew_join() || join->condition() || !access.cast<const c::Inner>(join->join_type())) return {};
    for (const auto &side : join->children()) {
        const auto sort = access.cast<const SortExec>(side);
        if (!sort || sort->global()) return {};
        const auto view = access.cast<const ProjectExec>(sort->child());
        if (view && !view->get_tag_value(ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE).value_or(false)) return {};
        const auto input = view ? view->child() : sort->child();
        const auto stage = access.cast<const adaptive::ShuffleQueryStageExec>(input);
        const auto scan = access.cast<const exchange::ShuffleExchangeExec>(stage ? stage->shuffle() : input);
        if (!requirements_occurrence(access, scan) || !fixed_merge_scan(access, scan)) return {};
    }
    for (const auto &call : final->aggregate_expressions())
        if (call->mode() != c::AggregateMode::Final || call->is_distinct()) return {};
    for (const auto &call : partial->aggregate_expressions())
        if (call->mode() != c::AggregateMode::Partial || call->is_distinct()) return {};
    if (node->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION) ||
            !node->deterministic() || !fixed_scalar_input(node, true)) return {};
    const auto producer = producers.emplace(node->canonicalized(), node).first->second;
    if (producer == node || !node->logical_link()) return {};
    const auto occurrence = alias_output(access, producer, node);
    if (!occurrence) return {};
    occurrence->set_tag_value(SparkPlan::LOGICAL_PLAN_TAG, node->logical_link());
    occurrence->set_tag_value(ReuseExchangeAndSubquery::NATIVE_GROUPED_JOIN_OCCURRENCE, true);
    return occurrence;
}

SparkPlan::Ptr reuse_native_merge_inputs(PlanningOwnerAccess &access, SparkPlan::Ptr node,
        JoinProducers &semi_producers, JoinProducers &aggregate_producers, JoinProducers &scan_producers) {
    const auto join = access.cast<const joins::SortMergeJoinExec>(node);
    if (!join || join->is_skew_join()) return {};
    const bool inner = bool(access.cast<const c::Inner>(join->join_type()));
    if (!inner && !access.cast<const c::LeftSemi>(join->join_type())) return {};

    // After CTE inlining, pushdown may change just one input. Match each
    // existing exchange independently, keeping the consumer's local sort.
    SparkPlan::Children inputs{join->left(), join->right()};
    bool changed = false;
    for (size_t side = inner ? 0 : 1; side < inputs.size(); ++side) {
        const auto sort = access.cast<const SortExec>(inputs[side]);
        if (!sort || sort->global()) continue;
        const auto occurrence = access.cast<const exchange::ShuffleExchangeExec>(sort->child());
        const auto logical = requirements_occurrence(access, occurrence);
        if (!logical) continue;
        const bool scan = inner && fixed_merge_scan(access, occurrence);
        if (inner && !scan && !fixed_final_aggregate_input(access, occurrence)) continue;
        auto &producers = !inner ? semi_producers : (scan ? scan_producers : aggregate_producers);
        const auto producer = producers.emplace(occurrence->canonicalized(), occurrence).first->second;
        // A self-join must still have distinct logical occurrences, as in
        // the paired-input rule. Never turn one binding into both sides.
        if (producer == occurrence || (inner && producer->child()->logical_link() == logical)) continue;
        if (const auto view = project_occurrence(access, producer, occurrence, logical)) {
            inputs[side] = sort->with_new_children({view});
            changed = true;
        }
    }
    return changed ? join->with_new_children(std::move(inputs)) : SparkPlan::Ptr{};
}

SparkPlan::Ptr reuse_native_join_shuffle(PlanningOwnerAccess &access, SparkPlan::Ptr node, JoinProducers &producers) {
    if (const auto hash = access.cast<const joins::ShuffledHashJoinExec>(node)) {
        if (hash->is_skew_join() || !access.cast<const c::Inner>(hash->join_type())) return {};
        SparkPlan::Children children;
        bool changed=false;
        for (auto input : hash->children()) {
            const auto occurrence=access.cast<const exchange::ShuffleExchangeExec>(input);
            const auto logical=requirements_occurrence(access,occurrence);
            if (!logical) { children.push_back(input); continue; }
            const auto producer=producers.emplace(occurrence->canonicalized(),occurrence).first->second;
            if (producer!=occurrence) {
                if (const auto view=project_occurrence(access,producer,occurrence,logical)) {
                    children.push_back(view);changed=true;continue;
                }
            }
            children.push_back(input);
        }
        return changed ? hash->with_new_children(std::move(children)) : SparkPlan::Ptr{};
    }
    const auto join = access.cast<const joins::SortMergeJoinExec>(node);
    if (!join || join->is_skew_join() || !access.cast<const c::Inner>(join->join_type())) return {};
    const auto left = access.cast<const SortExec>(join->left()), right = access.cast<const SortExec>(join->right());
    if (!left || !right || left->global() || right->global()) return {};
    const auto producer = access.cast<const exchange::ShuffleExchangeExec>(left->child());
    const auto occurrence = access.cast<const exchange::ShuffleExchangeExec>(right->child());
    const auto left_logical = requirements_occurrence(access, producer), right_logical = requirements_occurrence(access, occurrence);
    if (!left_logical || !right_logical || left_logical == right_logical ||
            !producer->canonicalized()->fast_equals(*occurrence->canonicalized())) return {};
    const auto key = producer->canonicalized();
    const auto previous = producers.find(key);
    if (previous != producers.end() && previous->second != producer) {
        auto left_view = project_occurrence(access, previous->second, producer, left_logical);
        auto right_view = project_occurrence(access, previous->second, occurrence, right_logical);
        if (left_view && right_view)
            return join->with_new_children({left->with_new_children({left_view}), right->with_new_children({right_view})});
    }
    auto projected = project_occurrence(access, producer, occurrence, right_logical);
    if (!projected) return {};
    producers.emplace(key, producer);
    return join->with_new_children({left, right->with_new_children({projected})});
}

}
SparkPlan::Ptr ReuseExchangeAndSubquery::reuse_native_join_subplans(const Ptr &plan, bool grouped_only) const {
    if (!fields_.get<2>() || !exchange_reuse_enabled()) return plan;
    // Run after redundant occurrence cleanup. A retained view must reference
    // a surviving producer, and revisiting a shared shuffle must not copy it.
    auto access = c::CurrentAccess::get();
    // Leave range-stage replanning and its broadcast materializations to AQE.
    const bool skip_broadcast = grouped_only || plan->exists([&](const Ptr &node) {
        const auto shuffle = access.cast<const exchange::ShuffleExchangeExec>(node);
        return shuffle && access.cast<const c::RangePartitioning>(shuffle->output_partitioning());
    });
    BroadcastProducers producers;
    PlanProducers probes, grouped_joins;
    std::unordered_map<const SparkPlan *, Ptr> visited;
    const auto visit = [&](const auto &self, const Ptr &node) -> Ptr {
        if (!node->tree_pattern_bits().contains_pattern(c::TreePattern::EXCHANGE)) return node;
        if (const auto it = visited.find(&*node); it != visited.end()) return it->second;
        auto current = node->map_children([&](const Ptr &child) { return self(self, child); });
        // Materialized CTE identities have already been checked. Visiting each
        // retained producer once avoids inserting a view inside its definition.
        if (auto grouped = reuse_grouped_join(access, current, grouped_joins)) current = grouped;
        if (!skip_broadcast) {
            if (auto joined = reuse_native_broadcast(access, current, producers)) current = joined;
            if (const auto writer = access.cast<const exchange::ShuffleExchangeExec>(current))
                if (auto shared = reuse_fixed_probe(access, writer, probes)) current = shared;
        }
        visited.emplace(&*node, current);
        return current;
    };
    return visit(visit, plan);
}

SparkPlan::Ptr ReuseExchangeAndSubquery::apply(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (!plan) throw std::invalid_argument("null reuse preparation input");
    if (!fields_.get<2>() && !exchange_reuse_enabled() && !subquery_reuse_enabled()) return plan;
    std::unordered_map<int64_t, Exchange> cte_producers;
    std::unordered_map<Ptr, PlanningBorrow<const exchange::Exchange>, PlanHash, PlanEqual> exchanges;
    std::unordered_map<Ptr, PlanningBorrow<const BaseSubqueryExec>, PlanHash, PlanEqual> subqueries;
    const auto has_plan_expression = [](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::PLAN_EXPRESSION);
    };
    const auto reuse = [&](const auto &self, const Ptr &current, JoinProducers &scan_producers) -> Ptr {
        JoinProducers join_producers;
        JoinProducers semi_join_producers, aggregate_producers;
        return current->transform_up_with_pruning([](const c::TreePatternBits &bits) {
            return bits.contains_pattern(c::TreePattern::EXCHANGE) ||
                bits.contains_pattern(c::TreePattern::PLAN_EXPRESSION);
        }, c::unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
            // Required sharing is keyed by the lexical CTE definition, never by
            // structural equivalence or the optional exchange-reuse switch.
            if (fields_.get<2>()) if (auto occurrence = access.cast<const exchange::ShuffleExchangeExec>(node)) {
                const auto logical = occurrence->logical_link();
                const auto id = logical ? logical->get_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID) : std::nullopt;
                if (id) {
                    const auto repartition = access.cast<const c::Repartition>(logical);
                    const auto by_expression = access.cast<const c::RepartitionByExpression>(logical);
                    const auto partitioning = occurrence->output_partitioning();
                    const auto round_robin = access.cast<const c::RoundRobinPartitioning>(partitioning);
                    const bool gather = repartition && repartition->shuffle() && repartition->num_partitions() == 1 &&
                        access.cast<const c::SinglePartition>(partitioning);
                    const bool partitioned = by_expression && round_robin &&
                        occurrence->shuffle_origin() == exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE &&
                        by_expression->partition_expressions().empty() && !by_expression->opt_num_partitions() &&
                        !by_expression->opt_advisory_partition_size() &&
                        round_robin->num_partitions() == by_expression->num_partitions() &&
                        access.cast<const c::Union>(by_expression->child());
                    if (!gather && !partitioned)
                        throw std::invalid_argument("native CTE lost its materialized Shuffle boundary");
                    auto producer = cte_producers.emplace(*id, occurrence).first->second;
                    if (producer == occurrence) return node;
                    const auto canonical_producer = producer->canonicalized();
                    const auto canonical_occurrence = occurrence->canonicalized();
                    if (!canonical_producer->fast_equals(*canonical_occurrence) &&
                            !cte_comparison_tree(access, canonical_producer)->fast_equals(
                                *cte_comparison_tree(access, canonical_occurrence)))
                        throw std::invalid_argument("native CTE definition changed between references");
                    auto view = project_occurrence(access, producer, occurrence, logical);
                    if (!view) throw std::invalid_argument("native CTE reference output differs from its producer");
                    return view;
                }
            }
            if (exchange_reuse_enabled()) {
                const bool native_hash = fields_.get<2>();
                if (native_hash) {
                    if (auto joined = reuse_native_join_shuffle(access, node, join_producers)) return joined;
                    if (auto joined = reuse_native_merge_inputs(access, node, semi_join_producers,
                            aggregate_producers, scan_producers)) return joined;
                }
                if (auto exchange_plan = access.cast<const exchange::Exchange>(node)) {
                    if (native_hash && (!access.cast<const exchange::ShuffleExchangeExec>(exchange_plan) ||
                            !access.cast<const c::HashPartitioning>(exchange_plan->output_partitioning()) ||
                            !access.cast<const c::RepartitionByExpression>(exchange_plan->logical_link()))) return {};
                    auto cached = exchanges.emplace(exchange_plan->canonicalized(), exchange_plan).first->second;
                    if (native_hash && cached != exchange_plan) {
                        auto projected = project_occurrence(access, cached, exchange_plan, exchange_plan->logical_link());
                        if (!projected) return {};
                        return projected;
                    }
                    if (cached != exchange_plan) {
                        const auto output = exchange_plan->output();
                        if (!cached->can_supply_output(output)) return {};
                        return c::NodeFactory<exchange::ReusedExchangeExec>::make(access, output, std::move(cached));
                    }
                    return cached;
                }
            }
            return node->transform_expressions_up_with_pruning(has_plan_expression, c::unknown_rule_id,
                [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
                    auto sub = c::CurrentAccess::get().cast<const ExecSubqueryExpression>(expression);
                    if (!sub) return {};
                    // An ordinary scalar preparation and its parent share the SQL
                    // execution domain. Only fixed scan Shuffles may cross that
                    // boundary. Keep other subquery kinds and their children local.
                    JoinProducers local_scans;
                    const auto ordinary = access.cast<const SubqueryExec>(sub->plan());
                    const bool scalar = fields_.get<2>() && exchange_reuse_enabled() &&
                        access.cast<const ScalarSubquery>(expression) && ordinary &&
                        ordinary->max_num_rows() == 2 && ordinary->output().size() == 1 &&
                        !has_plan_expression(ordinary->child()->tree_pattern_bits());
                    auto subquery = access.cast<const BaseSubqueryExec>(self(self, sub->plan(),
                        scalar ? scan_producers : local_scans));
                    if (!subquery) throw std::logic_error("subquery reuse lost BaseSubqueryExec type");
                    if (subquery_reuse_enabled() && (!fields_.get<2>() ||
                            (access.cast<const ScalarSubquery>(expression) && reusable_scalar(*subquery)))) {
                        auto cached = subqueries.emplace(subquery->canonicalized(), subquery).first->second;
                        if (cached != subquery) {
                            if (fields_.get<2>()) {
                                const auto original = subquery->output().front(), retained = cached->output().front();
                                if (!original->data_type().EqualsIncludingCollation(retained->data_type()) ||
                                        original->nullable() != retained->nullable() ||
                                        !c::same_type_annotations(original->type_annotations(), retained->type_annotations()))
                                    return sub->with_new_plan(subquery);
                            }
                            subquery = c::NodeFactory<ReusedSubqueryExec>::make(access, std::move(cached));
                        }
                    }
                    return sub->with_new_plan(std::move(subquery));
                });
        });
    };
    JoinProducers scan_producers;
    return reuse(reuse, plan, scan_producers);
}
} // namespace lemo::execution::reuse
