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
#include "lemo/catalyst/optimizer/object_rules.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/finish_analysis.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/optimizer/replace_operators.hpp"
#include "lemo/catalyst/optimizer/replace_distinct_with_aggregate.hpp"
#include "lemo/catalyst/optimizer/eliminate_distinct.hpp"
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/optimizer/combine_unions.hpp"
#include "lemo/catalyst/optimizer/remove_noop_union.hpp"
#include "lemo/catalyst/optimizer/convert_to_local_relation.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/optimizer/remove_literal_from_group_expressions.hpp"
#include "lemo/catalyst/optimizer/remove_repetition_from_group_expressions.hpp"
#include "lemo/catalyst/optimizer/pushdown_predicates_and_prune_columns_for_cte_def.hpp"
#include "lemo/catalyst/optimizer/check_cartesian_products.hpp"
#include "lemo/catalyst/optimizer/update_fields.hpp"
#include "lemo/catalyst/analysis/update_attribute_nullability.hpp"
#include "lemo/catalyst/optimizer/eliminate_sorts.hpp"
#include "lemo/catalyst/optimizer/optimize_one_row_plan.hpp"
#include "lemo/catalyst/optimizer/remove_redundant_sorts.hpp"
#include "lemo/catalyst/optimizer/remove_redundant_aliases.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_join.hpp"
#include "lemo/catalyst/optimizer/push_extra_predicate_through_join.hpp"
#include "lemo/catalyst/optimizer/push_down_predicates.hpp"
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/optimizer/optimize_one_row_relation_subquery.hpp"
#include "lemo/catalyst/optimizer/pull_out_nested_data_outer_ref_expressions.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_union.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_limit.hpp"
#include "lemo/catalyst/optimizer/reorder_join.hpp"
#include "lemo/catalyst/optimizer/eliminate_outer_join.hpp"
#include "lemo/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "lemo/catalyst/optimizer/optimize_join_condition.hpp"
#include "lemo/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "lemo/catalyst/optimizer/generate_optimization.hpp"
#include "lemo/catalyst/optimizer/collapse_repartition.hpp"
#include "lemo/catalyst/optimizer/optimize_window_functions.hpp"
#include "lemo/catalyst/optimizer/collapse_window.hpp"
#include "lemo/catalyst/optimizer/eliminate_offsets.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/optimize_repartition.hpp"
#include "lemo/catalyst/optimizer/eliminate_window_partitions.hpp"
#include "lemo/catalyst/optimizer/transpose_window.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/rewrite_non_correlated_exists.hpp"
#include "lemo/catalyst/optimizer/null_down_propagation.hpp"
#include "lemo/catalyst/optimizer/constant_propagation.hpp"
#include "lemo/catalyst/optimizer/foldable_propagation.hpp"
#include "lemo/catalyst/optimizer/optimize_in.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/eliminate_aggregate_filter.hpp"
#include "lemo/catalyst/optimizer/like_simplification.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/optimizer/push_foldable_into_branches.hpp"
#include "lemo/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "lemo/catalyst/optimizer/replace_null_with_false_in_predicate.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
#include "lemo/catalyst/optimizer/simplify_casts.hpp"
#include "lemo/catalyst/optimizer/simplify_case_conversion_expressions.hpp"
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "lemo/catalyst/optimizer/rewrite_lateral_subquery.hpp"
#include "lemo/catalyst/optimizer/remove_redundant_aggregates.hpp"
#include "lemo/catalyst/optimizer/simplify_extract_value_ops.hpp"
#include "lemo/catalyst/optimizer/combine_concats.hpp"
#include "lemo/catalyst/optimizer/reorder_associative_operator.hpp"
#include "lemo/catalyst/optimizer/eliminate_serialization.hpp"
#include "lemo/catalyst/optimizer/optimize_csv_json_exprs.hpp"
#include "lemo/catalyst/optimizer/decimal_aggregates.hpp"
#include "lemo/catalyst/optimizer/optimize_rand.hpp"
#include "lemo/catalyst/optimizer/push_foldable_into_branches.hpp"
#include "lemo/catalyst/optimizer/unwrap_cast_in_binary_comparison.hpp"

namespace lemo::catalyst {
// Optimizer.scala:98-275. Fully assemble before RuleExecutor executes any rule.
std::vector<Optimizer::Batch> Optimizer::default_batches() const {
    auto operators = operator_optimization_batches();
    // Append directly in source order. An initializer_list would copy every
    // rule list through const NestedBatch entries before flattening.
    std::vector<Batch> result;
    result.reserve(25 + operators.size());
    result.push_back(finish_analysis_batch());
    result.push_back(rewrite_with_expression_batch());
    result.push_back(eliminate_distinct_batch());
    result.push_back(inline_cte_batch());
    result.push_back(union_batch());
    result.push_back(local_relation_early_batch());
    result.push_back(pullup_correlated_expressions_batch());
    result.push_back(subquery_batch());
    result.push_back(replace_operators_batch());
    result.push_back(aggregate_batch());
    for (auto &batch : operators) result.push_back(std::move(batch));
    result.push_back(clean_up_temporary_cte_info_batch());
    result.push_back(Batch{"Pre CBO Rules", once, pre_cbo_rules()});
    result.push_back(Batch{"Early Filter and Projection Push-Down", once, early_scan_push_down_rules()});
    result.push_back(update_cte_relation_stats_batch());
    result.push_back(join_reorder_batch());
    result.push_back(eliminate_sorts_batch());
    result.push_back(decimal_optimizations_batch());
    result.push_back(distinct_aggregate_rewrite_batch());
    result.push_back(object_expressions_optimization_batch());
    result.push_back(local_relation_batch());
    result.push_back(optimize_one_row_plan_batch());
    result.push_back(check_cartesian_products_batch());
    result.push_back(rewrite_subquery_batch());
    result.push_back(normalize_floating_numbers_batch());
    result.push_back(replace_update_fields_expression_batch());
    result.erase(std::remove_if(result.begin(), result.end(),
        [](const Batch &batch) { return batch.rules.empty(); }), result.end());
    return result;
}
std::vector<Optimizer::Batch> Optimizer::operator_optimization_batches() const {
    auto rules = operator_optimization_rule_set();
    auto extra = extended_operator_optimization_rules();
    rules.insert(rules.end(), extra.begin(), extra.end());
    std::vector<Batch> result;
    result.reserve(4);
    result.push_back({"Operator Optimization before Inferring Filters", optimizer_fixed_point(), rules});
    result.push_back(infer_filters_batch());
    result.push_back({"Operator Optimization after Inferring Filters", optimizer_fixed_point(), std::move(rules)});
    result.push_back(push_extra_predicate_through_join_batch());
    return result;
}
Optimizer::Batch Optimizer::finish_analysis_batch() const {
    return {"Finish Analysis", fixed_point(1), {[&] { auto access = CurrentAccess::get(); return NodeFactory<FinishAnalysis>::make(access, access.local(fields_.get<0>()), service_context()->finish_analysis()); }()}};
}
Optimizer::Batch Optimizer::rewrite_with_expression_batch() const {
    return {"Rewrite With expression", optimizer_fixed_point(), {[&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteWithExpression>::make(access, service_context()->with_expression()); }()}};
}
Optimizer::Batch Optimizer::eliminate_distinct_batch() const {
    return {"Eliminate Distinct", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateDistinct>::make(access, service_context()->distinct_keys()); }()}};
}
Optimizer::Batch Optimizer::inline_cte_batch() const {
    return {"Inline CTE", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<InlineCTE>::make(access); }()}};
}
Optimizer::Batch Optimizer::union_batch() const {
    return {"Union", optimizer_fixed_point(), {[&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveNoopOperators>::make(access); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<CombineUnions>::make(access, service_context()->collapse_project()); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveNoopUnion>::make(access); }()}};
}
Optimizer::Batch Optimizer::local_relation_early_batch() const {
    return {"LocalRelation early", optimizer_fixed_point(), {[&] { auto access = CurrentAccess::get(); const auto context = service_context(); return NodeFactory<ConvertToLocalRelation>::make(access, context->local_relations(), context->materialize_nonempty_zero_column_relations()); }(), [&] { auto access = CurrentAccess::get(); const auto context = service_context(); return NodeFactory<PropagateEmptyRelation>::make(access, context->cast_factory(), context->alias_projection()); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<UpdateAttributeNullability>::make(access); }()}};
}
Optimizer::Batch Optimizer::aggregate_batch() const {
    return {"Aggregate", optimizer_fixed_point(), {[&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveLiteralFromGroupExpressions>::make(access); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveRepetitionFromGroupExpressions>::make(access); }()}};
}
Optimizer::Batch Optimizer::clean_up_temporary_cte_info_batch() const {
    return {"Clean Up Temporary CTE Info", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<CleanUpTempCTEInfo>::make(access); }()}};
}
Optimizer::Batch Optimizer::update_cte_relation_stats_batch() const {
    return {"Update CTE Relation Stats", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<UpdateCTERelationStats>::make(access, service_context()->statistics()); }()}};
}
Optimizer::Batch Optimizer::join_reorder_batch() const {
    return {"Join Reorder", fixed_point(1), {[&] { auto access = CurrentAccess::get(); return NodeFactory<CostBasedJoinReorder>::make(access, service_context()->join_reorder()); }()}};
}
Optimizer::Batch Optimizer::distinct_aggregate_rewrite_batch() const {
    return {"Distinct Aggregate Rewrite", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteDistinctAggregates>::make(access, service_context()->distinct_aggregates()); }()}};
}
Optimizer::Batch Optimizer::check_cartesian_products_batch() const {
    return {"Check Cartesian Products", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<CheckCartesianProducts>::make(access, service_context()->cross_join_enabled()); }()}};
}
Optimizer::Batch Optimizer::replace_update_fields_expression_batch() const {
    return {"ReplaceUpdateFieldsExpression", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceUpdateFieldsExpression>::make(access); }()}};
}
Optimizer::Batch Optimizer::local_relation_batch() const {
    auto batch = local_relation_early_batch();
    batch.name = "LocalRelation";
    return batch;
}
// Missing complete source groups refuse assembly. They are never rules which
// execute and return their input, and are not configurable replacement slots.
Optimizer::RuleList Optimizer::operator_optimization_rule_set() const {
    const auto excluded = excluded_rules_for_assembly();
    static const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    RuleList result;
    result.reserve(54);
    const auto append = [&](const char *name, const auto &build) {
        if (excluded.empty() || !excluded.count(prefix + name)) result.push_back(build());
    };
    append("PushProjectionThroughUnion", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PushProjectionThroughUnion>::make(access); }(); });
    append("PushProjectionThroughLimit", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PushProjectionThroughLimit>::make(access); }(); });
    append("ReorderJoin", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<ReorderJoin>::make(access, service_context()->reorder_join()); }(); });
    append("EliminateOuterJoin", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateOuterJoin>::make(access, service_context()->eliminate_outer_join()); }(); });
    append("PushDownPredicates", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PushDownPredicates>::make(access,
        service_context()->predicate_comparisons(), service_context()->finish_analysis().collation_join); }(); });
    append("PushDownLeftSemiAntiJoin", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PushDownLeftSemiAntiJoin>::make(access, service_context()->semi_anti_push_down()); }(); });
    append("PushLeftSemiLeftAntiThroughJoin", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PushLeftSemiLeftAntiThroughJoin>::make(access); }(); });
    append("OptimizeJoinCondition", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeJoinCondition>::make(access, service_context()->join_condition_equality()); }(); });
    append("LimitPushDown", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<LimitPushDown>::make(access, service_context()->limit_push_down()); }(); });
    append("LimitPushDownThroughWindow", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<LimitPushDownThroughWindow>::make(access, service_context()->window_top_k_sort_fallback_threshold()); }(); });
    append("ColumnPruning", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<ColumnPruning>::make(access, service_context()->column_pruning()); }(); });
    append("GenerateOptimization", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<GenerateOptimization>::make(access); }(); });
    append("CollapseRepartition", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<CollapseRepartition>::make(access); }(); });
    append("CollapseProject", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<CollapseProject>::make(access, service_context()->collapse_project()); }(); });
    append("OptimizeWindowFunctions", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeWindowFunctions>::make(access, service_context()->window_functions()); }(); });
    append("CollapseWindow", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<CollapseWindow>::make(access); }(); });
    append("EliminateOffsets", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateOffsets>::make(access, service_context()->eliminate_offsets()); }(); });
    append("EliminateLimits", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateLimits>::make(access, service_context()->eliminate_limits()); }(); });
    append("CombineUnions", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<CombineUnions>::make(access, service_context()->collapse_project()); }(); });
    append("OptimizeRepartition", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeRepartition>::make(access); }(); });
    append("EliminateWindowPartitions", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateWindowPartitions>::make(access); }(); });
    append("TransposeWindow", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<TransposeWindow>::make(access, service_context()->alias_projection()); }(); });
    append("NullPropagation", [&] { auto access = CurrentAccess::get(); return NodeFactory<NullPropagation>::make(access, service_context()->cast_factory(), service_context()->null_propagation_bindings()); });
    append("RewriteNonCorrelatedExists", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteNonCorrelatedExists>::make(access); }(); });
    append("NullDownPropagation", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<NullDownPropagation>::make(access); }(); });
    append("ConstantPropagation", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<ConstantPropagation>::make(access); }(); });
    append("FoldablePropagation", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<FoldablePropagation>::make(access); }(); });
    append("OptimizeIn", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeIn>::make(access, service_context()->in_set_conversion_threshold(), service_context()->optimize_in()); }(); });
    append("OptimizeRand", [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeRand>::make(access, service_context()->random_range()); });
    append("ConstantFolding", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<ConstantFolding>::make(access, service_context()->constant_evaluator(), prevent_constant_folding_for_count_bug(), service_context()->associative_arithmetic()); }(); });
    append("EliminateAggregateFilter", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateAggregateFilter>::make(access, service_context()->empty_aggregate()); }(); });
    append("ReorderAssociativeOperator", [&] { auto access = CurrentAccess::get(); return NodeFactory<ReorderAssociativeOperator>::make(access, service_context()->associative_arithmetic()); });
    append("LikeSimplification", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<LikeSimplification>::make(access, service_context()->like_simplification()); }(); });
    append("BooleanSimplification", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<BooleanSimplification>::make(access, service_context()->predicate_comparisons()); }(); });
    append("SimplifyConditionals", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyConditionals>::make(access, service_context()->conditional_equality()); }(); });
    append("PushFoldableIntoBranches", [&] { auto access = CurrentAccess::get(); return NodeFactory<PushFoldableIntoBranches>::make(access); });
    append("SimplifyBinaryComparison", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyBinaryComparison>::make(access); }(); });
    append("ReplaceNullWithFalseInPredicate", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceNullWithFalseInPredicate>::make(access); }(); });
    append("PruneFilters", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PruneFilters>::make(access, service_context()->prune_filters()); }(); });
    append("SimplifyCasts", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyCasts>::make(access, service_context()->simplify_casts()); }(); });
    append("SimplifyCaseConversionExpressions", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyCaseConversionExpressions>::make(access, service_context()->case_conversion()); }(); });
    append("RewriteCorrelatedScalarSubquery", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteCorrelatedScalarSubquery>::make(access, service_context()->scalar_subqueries()); }(); });
    append("RewriteLateralSubquery", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteLateralSubquery>::make(access, service_context()->lateral_domain()); }(); });
    append("EliminateSerialization", [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSerialization>::make(access); });
    append("RemoveRedundantAliases", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveRedundantAliases>::make(access, service_context()->exclude_subquery_refs_from_remove_redundant_aliases()); }(); });
    append("RemoveRedundantAggregates", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveRedundantAggregates>::make(access, service_context()->distinct_keys(), service_context()->alias_projection()); }(); });
    append("UnwrapCastInBinaryComparison", [&] {
        auto access = CurrentAccess::get();
        using R = UnwrapCastInBinaryComparison;
        const auto native = service_context();
        return NodeFactory<R>::make(access, native->unwrap_comparison(), native->unwrap_in(), native->unwrap_in_set(),
            R::FloatingLiteral{}, R::FloatingQualification{}, R::RoundedFloating{}, R::FloatingEndpoint{},
            R::BooleanQualification{}, R::BooleanFloatingOrder{}, R::DecimalLiteral{}, R::DecimalQualification{},
            R::RoundedDecimal{}, native->unwrap_numeric_literal(), native->unwrap_numeric_qualification(), native->unwrap_temporal_literal());
    });
    append("RemoveNoopOperators", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveNoopOperators>::make(access); }(); });
    append("OptimizeUpdateFields", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeUpdateFields>::make(access, service_context()->update_fields_binder()); }(); });
    append("SimplifyExtractValueOps", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyExtractValueOps>::make(access, service_context()->extract_value_equality(), service_context()->map_key_proof()); }(); });
    append("OptimizeCsvJsonExprs", [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeCsvJsonExprs>::make(access, service_context()->format_expressions()); });
    append("CombineConcats", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<CombineConcats>::make(access, service_context()->combine_concats()); }(); });
    append("PushdownPredicatesAndPruneColumnsForCTEDef", [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<PushdownPredicatesAndPruneColumnsForCTEDef>::make(access, service_context()->collapse_project()); }(); });
    return result;
}

Optimizer::Batch Optimizer::pullup_correlated_expressions_batch() const {
    const auto native = service_context();
    OptimizeOneRowRelationSubqueryOptions one_row{native->optimize_one_row_relation_subquery(),
        native->always_inline_one_row_relation_subquery(), native->collapse_project(), native->alias_projection()};
    return {"Pullup Correlated Expressions", once, {
        [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeOneRowRelationSubquery>::make(access, one_row); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<PullOutNestedDataOuterRefExpressions>::make(access, native->pull_out_nested_data_outer_ref_expressions_enabled(), native->alias_projection()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<PullupCorrelatedPredicates>::make(access, native->decorrelation(), native->pullup_correlated_predicates()); }()}};
}
Optimizer::Batch Optimizer::subquery_batch() const {
    const auto native = service_context();
    OptimizeOneRowRelationSubqueryOptions one_row{native->optimize_one_row_relation_subquery(),
        native->always_inline_one_row_relation_subquery(), native->collapse_project(), native->alias_projection()};
    return {"Subquery", fixed_point(1), {[&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeSubqueries>::make(access, *this); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeOneRowRelationSubquery>::make(access, one_row); }()}};
}
Optimizer::Batch Optimizer::replace_operators_batch() const {
    const auto backend = service_context()->set_operations();
    if (!backend) throw UnsupportedOptimizerPath("Replace Operators requires native set-operation backend");
    return {"Replace Operators", optimizer_fixed_point(), {
        [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteExceptAll>::make(access, backend); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteIntersectAll>::make(access, backend); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceIntersectWithSemiJoin>::make(access, backend); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceExceptWithFilter>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceExceptWithAntiJoin>::make(access, backend); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceDistinctWithAggregate>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceDeduplicateWithAggregate>::make(access, backend); }()}};
}
Optimizer::Batch Optimizer::infer_filters_batch() const {
    const auto native = service_context();
    const auto filters = native->infer_filters();
    InferFiltersFromGenerateOptions generate{filters.constraints, filters.conjunction,
        filters.projection, native->generate_comparison()};
    return {"Infer Filters", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<InferFiltersFromGenerate>::make(access, generate); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<InferFiltersFromConstraints>::make(access, filters); }()}};
}
Optimizer::Batch Optimizer::push_extra_predicate_through_join_batch() const {
    const auto options = service_context()->predicate_comparisons();
    return {"Push extra predicate through join", optimizer_fixed_point(), {
        [&] { auto access = CurrentAccess::get(); return NodeFactory<PushExtraPredicateThroughJoin>::make(access, options); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<PushDownPredicates>::make(access, options,
            service_context()->finish_analysis().collation_join); }()}};
}
Optimizer::Batch Optimizer::eliminate_sorts_batch() const {
    return {"Eliminate Sorts", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSorts>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveRedundantSorts>::make(access, service_context()->partition_expression_options()); }()}};
}
Optimizer::Batch Optimizer::decimal_optimizations_batch() const {
    if (excluded_rules_for_assembly().count("org.apache.spark.sql.catalyst.optimizer.DecimalAggregates"))
        return {"Decimal Optimizations", optimizer_fixed_point(), {}};
    const auto backend = service_context()->decimal_aggregates();
    if (!has_read_profile() && !backend)
        throw UnsupportedOptimizerPath("DecimalAggregates requires a qualified native aggregate backend");
    auto access = CurrentAccess::get();
    return {"Decimal Optimizations", optimizer_fixed_point(),
        {NodeFactory<DecimalAggregates>::make(access, backend)}};
}
Optimizer::Batch Optimizer::object_expressions_optimization_batch() const {
    auto access = CurrentAccess::get();
    return {"Object Expressions Optimization", optimizer_fixed_point(), {
        NodeFactory<EliminateMapObjects>::make(access), NodeFactory<CombineTypedFilters>::make(access),
        NodeFactory<ObjectSerializerPruning>::make(access, service_context()->named_struct_binder()),
        NodeFactory<ReassignLambdaVariableID>::make(access)}};
}
Optimizer::Batch Optimizer::optimize_one_row_plan_batch() const {
    return {"Optimize One Row Plan", optimizer_fixed_point(), {[&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeOneRowPlan>::make(access); }()}};
}
Optimizer::Batch Optimizer::rewrite_subquery_batch() const {
    return {"RewriteSubquery", once, {
        [&] { auto access = CurrentAccess::get(); return NodeFactory<RewritePredicateSubquery>::make(access, service_context()->predicate_subqueries()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<PushPredicateThroughJoin>::make(access, service_context()->predicate_comparisons()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<LimitPushDown>::make(access, service_context()->limit_push_down()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ColumnPruning>::make(access, service_context()->column_pruning()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<CollapseProject>::make(access, service_context()->collapse_project()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveRedundantAliases>::make(access, service_context()->exclude_subquery_refs_from_remove_redundant_aliases()); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveNoopOperators>::make(access); }()}};
}
Optimizer::Batch Optimizer::normalize_floating_numbers_batch() const {
    return {"NormalizeFloatingNumbers", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<NormalizeFloatingNumbers>::make(access, service_context()->normalize_floating_numbers()); }()}};
}
} // namespace lemo::catalyst
