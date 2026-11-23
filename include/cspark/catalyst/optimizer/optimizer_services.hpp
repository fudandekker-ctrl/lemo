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
#include "cspark/catalyst/optimizer/finish_analysis.hpp"
#include "cspark/catalyst/plans/logical/set_operation_backend.hpp"
#include "cspark/catalyst/optimizer/like_simplification.hpp"
#include "cspark/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "cspark/catalyst/optimizer/infer_window_group_limit.hpp"
#include "cspark/catalyst/optimizer/optimize_window_functions.hpp"
#include "cspark/catalyst/optimizer/eliminate_limits.hpp"
#include "cspark/catalyst/optimizer/rewrite_with_expression.hpp"
#include "cspark/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "cspark/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "cspark/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "cspark/catalyst/optimizer/limit_push_down.hpp"
#include "cspark/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "cspark/catalyst/optimizer/infer_filters_from_generate.hpp"
#include "cspark/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "cspark/catalyst/optimizer/nested_column_aliasing.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/analysis/cast_support.hpp"
#include "cspark/catalyst/plans/alias_aware_output_expression.hpp"
#include "cspark/catalyst/optimizer/update_fields.hpp"
#include "cspark/catalyst/optimizer/reorder_join.hpp"
#include "cspark/catalyst/optimizer/eliminate_outer_join.hpp"
#include "cspark/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "cspark/catalyst/optimizer/optimize_join_condition.hpp"
#include "cspark/catalyst/optimizer/eliminate_offsets.hpp"
#include "cspark/catalyst/optimizer/null_propagation.hpp"
#include "cspark/catalyst/optimizer/optimize_in.hpp"
#include "cspark/catalyst/optimizer/eliminate_aggregate_filter.hpp"
#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/optimizer/simplify_casts.hpp"
#include "cspark/catalyst/optimizer/simplify_case_conversion_expressions.hpp"
#include "cspark/catalyst/optimizer/combine_concats.hpp"
#include "cspark/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
namespace cspark::catalyst {
// Query-owned native collaborators and SQLConf snapshots for the original
// default batches. No caller-supplied replacement rule lists.
struct OptimizerServices {
    OptimizeUpdateFields::Binder update_fields_binder;
    ReorderJoinOptions reorder_join;
    EliminateOuterJoinOptions eliminate_outer_join;
    LeftSemiAntiPushDownOptions semi_anti_push_down;
    OptimizeJoinCondition::EqualityFactory join_condition_equality;
    EliminateOffsetsOptions eliminate_offsets;
    NullPropagation::Bindings null_propagation;
    NullPropagation::Options null_propagation_options;
    OptimizeIn::Bindings optimize_in;
    int32_t in_set_conversion_threshold = 10;
    EliminateAggregateFilter::EmptyEvaluator empty_aggregate;
    PruneFiltersOptions prune_filters;
    SimplifyCasts::Bindings simplify_casts;
    SimplifyCaseConversionExpressions::Qualification case_conversion;
    CombineConcats::Bindings combine_concats;
    ScalarSubqueryRewriteOptions scalar_subqueries;
    LikeSimplificationBindings like_simplification;
    NormalizeFloatingNumbersBindings normalize_floating_numbers;
    FinishAnalysisServices finish_analysis;
    RewriteWithExpressionOptions with_expression;
    CollapseProjectOptions collapse_project;
    DistinctKeyOptions distinct_keys;
    std::shared_ptr<const LocalRelationEvaluator> local_relations;
    CastSupport::CastFactory cast;
    AliasProjectionOptions alias_projection;
    StatisticsOptions statistics;
    CostBasedJoinReorderOptions join_reorder;
    RewriteDistinctAggregateBindings distinct_aggregates;
    PartitionExpressionOptions partition_expression_options;
    PredicateSubqueryRewriteOptions predicate_subqueries;
    LimitPushDownOptions limit_push_down;
    NestedColumnAliasingOptions column_pruning;
    CommutativeOptions predicate_comparisons;
    bool exclude_subquery_refs_from_remove_redundant_aliases = true;
    DecorrelateInnerQueryServices decorrelation;
    PullupCorrelatedPredicatesOptions pullup_correlated_predicates;
    bool optimize_one_row_relation_subquery = true;
    bool always_inline_one_row_relation_subquery = true;
    bool pull_out_nested_data_outer_ref_expressions_enabled = true;
    InferFiltersFromConstraintsOptions infer_filters;
    InferFiltersFromGenerateOptions::ComparisonBinder generate_comparison;
    bool legacy_size_of_null = false;
    bool cross_join_enabled = true;
    std::shared_ptr<const OptimizeWindowFunctionsBackend> window_functions;
    InferWindowGroupLimitOptions window_group_limit;
    ConstantEvaluator constant_evaluator;
    EliminateLimitsOptions::LeastBinder bind_least;
    std::shared_ptr<const SetOperationBackend> set_operations;
};
} // namespace cspark::catalyst
