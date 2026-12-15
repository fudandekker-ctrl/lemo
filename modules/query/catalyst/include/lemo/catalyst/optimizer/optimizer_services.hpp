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
#include "lemo/catalyst/optimizer/finish_analysis_services.hpp"
#include "lemo/catalyst/optimizer/reorder_associative_operator.hpp"
#include "lemo/catalyst/optimizer/unwrap_cast_in_binary_comparison.hpp"
#include "lemo/catalyst/optimizer/optimize_csv_json_exprs.hpp"
#include "lemo/catalyst/optimizer/decimal_aggregates.hpp"
#include "lemo/catalyst/optimizer/optimize_rand.hpp"
#include "lemo/catalyst/plans/logical/set_operation_backend.hpp"
#include "lemo/catalyst/optimizer/like_simplification.hpp"
#include "lemo/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "lemo/catalyst/optimizer/infer_window_group_limit.hpp"
#include "lemo/catalyst/optimizer/optimize_window_functions.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/rewrite_with_expression.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "lemo/catalyst/optimizer/limit_push_down.hpp"
#include "lemo/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "lemo/catalyst/optimizer/infer_filters_from_generate.hpp"
#include "lemo/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "lemo/catalyst/optimizer/nested_column_aliasing.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/cast_support.hpp"
#include "lemo/catalyst/plans/alias_aware_output_expression.hpp"
#include "lemo/catalyst/optimizer/update_fields.hpp"
#include "lemo/catalyst/optimizer/reorder_join.hpp"
#include "lemo/catalyst/optimizer/eliminate_outer_join.hpp"
#include "lemo/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "lemo/catalyst/optimizer/optimize_join_condition.hpp"
#include "lemo/catalyst/optimizer/eliminate_offsets.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/optimize_in.hpp"
#include "lemo/catalyst/optimizer/eliminate_aggregate_filter.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
#include "lemo/catalyst/optimizer/simplify_casts.hpp"
#include "lemo/catalyst/optimizer/simplify_case_conversion_expressions.hpp"
#include "lemo/catalyst/optimizer/combine_concats.hpp"
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
namespace lemo::catalyst {
// Query-owned native collaborators and SQLConf snapshots for the original
// default batches. No caller-supplied replacement rule lists.
class OptimizerServices final : public execution::PlanningHeapObject {
public:
    struct Arguments {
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
    PlanningBorrow<const LocalRelationEvaluator> local_relations;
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
    PlanningBorrow<const OptimizeWindowFunctionsBackend> window_functions;
    InferWindowGroupLimitOptions window_group_limit;
    ConstantEvaluator constant_evaluator;
    EliminateLimitsOptions::LeastBinder bind_least;
    PlanningBorrow<const SetOperationBackend> set_operations;
    ReorderAssociativeOperator::Binder associative_arithmetic;
    UnwrapCastInBinaryComparison::ComparisonBinder unwrap_comparison;
    UnwrapCastInBinaryComparison::InBinder unwrap_in;
    UnwrapCastInBinaryComparison::InSetBinder unwrap_in_set;
    UnwrapCastInBinaryComparison::NumericLiteral unwrap_numeric_literal;
    UnwrapCastInBinaryComparison::NumericQualification unwrap_numeric_qualification;
    UnwrapCastInBinaryComparison::TemporalLiteral unwrap_temporal_literal;
    PlanningBorrow<const FormatOptimizerBackend> format_expressions;
    PlanningBorrow<const DecimalAggregateBackend> decimal_aggregates;
    OptimizeRand::Qualification random_range;
    bool materialize_nonempty_zero_column_relations = true;
    };
private:
    using S0 = typename FieldCodec<decltype(Arguments::update_fields_binder)>::Stored;
    using S1 = typename FieldCodec<decltype(Arguments::reorder_join)>::Stored;
    using S2 = typename FieldCodec<decltype(Arguments::eliminate_outer_join)>::Stored;
    using S3 = typename FieldCodec<decltype(Arguments::semi_anti_push_down)>::Stored;
    using S4 = typename FieldCodec<decltype(Arguments::join_condition_equality)>::Stored;
    using S5 = typename FieldCodec<decltype(Arguments::eliminate_offsets)>::Stored;
    using S6 = typename FieldCodec<decltype(Arguments::null_propagation)>::Stored;
    using S7 = typename FieldCodec<decltype(Arguments::null_propagation_options)>::Stored;
    using S8 = typename FieldCodec<decltype(Arguments::optimize_in)>::Stored;
    using S9 = typename FieldCodec<decltype(Arguments::in_set_conversion_threshold)>::Stored;
    using S10 = typename FieldCodec<decltype(Arguments::empty_aggregate)>::Stored;
    using S11 = typename FieldCodec<decltype(Arguments::prune_filters)>::Stored;
    using S12 = typename FieldCodec<decltype(Arguments::simplify_casts)>::Stored;
    using S13 = typename FieldCodec<decltype(Arguments::case_conversion)>::Stored;
    using S14 = typename FieldCodec<decltype(Arguments::combine_concats)>::Stored;
    using S15 = typename FieldCodec<decltype(Arguments::scalar_subqueries)>::Stored;
    using S16 = typename FieldCodec<decltype(Arguments::like_simplification)>::Stored;
    using S17 = typename FieldCodec<decltype(Arguments::normalize_floating_numbers)>::Stored;
    using S18 = typename FieldCodec<decltype(Arguments::finish_analysis)>::Stored;
    using S19 = typename FieldCodec<decltype(Arguments::with_expression)>::Stored;
    using S20 = typename FieldCodec<decltype(Arguments::collapse_project)>::Stored;
    using S21 = typename FieldCodec<decltype(Arguments::distinct_keys)>::Stored;
    using S22 = typename FieldCodec<decltype(Arguments::local_relations)>::Stored;
    using S23 = typename FieldCodec<decltype(Arguments::cast)>::Stored;
    using S24 = typename FieldCodec<decltype(Arguments::alias_projection)>::Stored;
    using S25 = typename FieldCodec<decltype(Arguments::statistics)>::Stored;
    using S26 = typename FieldCodec<decltype(Arguments::join_reorder)>::Stored;
    using S27 = typename FieldCodec<decltype(Arguments::distinct_aggregates)>::Stored;
    using S28 = typename FieldCodec<decltype(Arguments::partition_expression_options)>::Stored;
    using S29 = typename FieldCodec<decltype(Arguments::predicate_subqueries)>::Stored;
    using S30 = typename FieldCodec<decltype(Arguments::limit_push_down)>::Stored;
    using S31 = typename FieldCodec<decltype(Arguments::column_pruning)>::Stored;
    using S32 = typename FieldCodec<decltype(Arguments::predicate_comparisons)>::Stored;
    using S33 = typename FieldCodec<decltype(Arguments::exclude_subquery_refs_from_remove_redundant_aliases)>::Stored;
    using S34 = typename FieldCodec<decltype(Arguments::decorrelation)>::Stored;
    using S35 = typename FieldCodec<decltype(Arguments::pullup_correlated_predicates)>::Stored;
    using S36 = typename FieldCodec<decltype(Arguments::optimize_one_row_relation_subquery)>::Stored;
    using S37 = typename FieldCodec<decltype(Arguments::always_inline_one_row_relation_subquery)>::Stored;
    using S38 = typename FieldCodec<decltype(Arguments::pull_out_nested_data_outer_ref_expressions_enabled)>::Stored;
    using S39 = typename FieldCodec<decltype(Arguments::infer_filters)>::Stored;
    using S40 = typename FieldCodec<decltype(Arguments::generate_comparison)>::Stored;
    using S41 = typename FieldCodec<decltype(Arguments::legacy_size_of_null)>::Stored;
    using S42 = typename FieldCodec<decltype(Arguments::cross_join_enabled)>::Stored;
    using S43 = typename FieldCodec<decltype(Arguments::window_functions)>::Stored;
    using S44 = typename FieldCodec<decltype(Arguments::window_group_limit)>::Stored;
    using S45 = typename FieldCodec<decltype(Arguments::constant_evaluator)>::Stored;
    using S46 = typename FieldCodec<decltype(Arguments::bind_least)>::Stored;
    using S47 = typename FieldCodec<decltype(Arguments::set_operations)>::Stored;
    using S48 = typename FieldCodec<decltype(Arguments::associative_arithmetic)>::Stored;
    using S49 = typename FieldCodec<decltype(Arguments::unwrap_comparison)>::Stored;
    using S50 = typename FieldCodec<decltype(Arguments::unwrap_in)>::Stored;
    using S51 = typename FieldCodec<decltype(Arguments::unwrap_in_set)>::Stored;
    using S52 = typename FieldCodec<decltype(Arguments::unwrap_numeric_literal)>::Stored;
    using S53 = typename FieldCodec<decltype(Arguments::unwrap_numeric_qualification)>::Stored;
    using S54 = typename FieldCodec<decltype(Arguments::unwrap_temporal_literal)>::Stored;
    using S55 = typename FieldCodec<decltype(Arguments::format_expressions)>::Stored;
    using S56 = typename FieldCodec<decltype(Arguments::decimal_aggregates)>::Stored;
    using S57 = typename FieldCodec<decltype(Arguments::random_range)>::Stored;
    using S58 = typename FieldCodec<decltype(Arguments::materialize_nonempty_zero_column_relations)>::Stored;
    struct GCArgs { std::tuple<S0, S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11, S12, S13, S14, S15, S16, S17, S18, S19, S20, S21, S22, S23, S24, S25, S26, S27, S28, S29, S30, S31, S32, S33, S34, S35, S36, S37, S38, S39, S40, S41, S42, S43, S44, S45, S46, S47, S48, S49, S50, S51, S52, S53, S54, S55, S56, S57, S58> fields; };
    friend struct NodeFactory<OptimizerServices>;
    static GCArgs prepare(PlanningOwnerAccess &access, Arguments args) {
        return {{FieldCodec<decltype(Arguments::update_fields_binder)>::store(access, std::move(args.update_fields_binder)),
            FieldCodec<decltype(Arguments::reorder_join)>::store(access, std::move(args.reorder_join)),
            FieldCodec<decltype(Arguments::eliminate_outer_join)>::store(access, std::move(args.eliminate_outer_join)),
            FieldCodec<decltype(Arguments::semi_anti_push_down)>::store(access, std::move(args.semi_anti_push_down)),
            FieldCodec<decltype(Arguments::join_condition_equality)>::store(access, std::move(args.join_condition_equality)),
            FieldCodec<decltype(Arguments::eliminate_offsets)>::store(access, std::move(args.eliminate_offsets)),
            FieldCodec<decltype(Arguments::null_propagation)>::store(access, std::move(args.null_propagation)),
            FieldCodec<decltype(Arguments::null_propagation_options)>::store(access, std::move(args.null_propagation_options)),
            FieldCodec<decltype(Arguments::optimize_in)>::store(access, std::move(args.optimize_in)),
            FieldCodec<decltype(Arguments::in_set_conversion_threshold)>::store(access, std::move(args.in_set_conversion_threshold)),
            FieldCodec<decltype(Arguments::empty_aggregate)>::store(access, std::move(args.empty_aggregate)),
            FieldCodec<decltype(Arguments::prune_filters)>::store(access, std::move(args.prune_filters)),
            FieldCodec<decltype(Arguments::simplify_casts)>::store(access, std::move(args.simplify_casts)),
            FieldCodec<decltype(Arguments::case_conversion)>::store(access, std::move(args.case_conversion)),
            FieldCodec<decltype(Arguments::combine_concats)>::store(access, std::move(args.combine_concats)),
            FieldCodec<decltype(Arguments::scalar_subqueries)>::store(access, std::move(args.scalar_subqueries)),
            FieldCodec<decltype(Arguments::like_simplification)>::store(access, std::move(args.like_simplification)),
            FieldCodec<decltype(Arguments::normalize_floating_numbers)>::store(access, std::move(args.normalize_floating_numbers)),
            FieldCodec<decltype(Arguments::finish_analysis)>::store(access, std::move(args.finish_analysis)),
            FieldCodec<decltype(Arguments::with_expression)>::store(access, std::move(args.with_expression)),
            FieldCodec<decltype(Arguments::collapse_project)>::store(access, std::move(args.collapse_project)),
            FieldCodec<decltype(Arguments::distinct_keys)>::store(access, std::move(args.distinct_keys)),
            FieldCodec<decltype(Arguments::local_relations)>::store(access, std::move(args.local_relations)),
            FieldCodec<decltype(Arguments::cast)>::store(access, std::move(args.cast)),
            FieldCodec<decltype(Arguments::alias_projection)>::store(access, std::move(args.alias_projection)),
            FieldCodec<decltype(Arguments::statistics)>::store(access, std::move(args.statistics)),
            FieldCodec<decltype(Arguments::join_reorder)>::store(access, std::move(args.join_reorder)),
            FieldCodec<decltype(Arguments::distinct_aggregates)>::store(access, std::move(args.distinct_aggregates)),
            FieldCodec<decltype(Arguments::partition_expression_options)>::store(access, std::move(args.partition_expression_options)),
            FieldCodec<decltype(Arguments::predicate_subqueries)>::store(access, std::move(args.predicate_subqueries)),
            FieldCodec<decltype(Arguments::limit_push_down)>::store(access, std::move(args.limit_push_down)),
            FieldCodec<decltype(Arguments::column_pruning)>::store(access, std::move(args.column_pruning)),
            FieldCodec<decltype(Arguments::predicate_comparisons)>::store(access, std::move(args.predicate_comparisons)),
            FieldCodec<decltype(Arguments::exclude_subquery_refs_from_remove_redundant_aliases)>::store(access, std::move(args.exclude_subquery_refs_from_remove_redundant_aliases)),
            FieldCodec<decltype(Arguments::decorrelation)>::store(access, std::move(args.decorrelation)),
            FieldCodec<decltype(Arguments::pullup_correlated_predicates)>::store(access, std::move(args.pullup_correlated_predicates)),
            FieldCodec<decltype(Arguments::optimize_one_row_relation_subquery)>::store(access, std::move(args.optimize_one_row_relation_subquery)),
            FieldCodec<decltype(Arguments::always_inline_one_row_relation_subquery)>::store(access, std::move(args.always_inline_one_row_relation_subquery)),
            FieldCodec<decltype(Arguments::pull_out_nested_data_outer_ref_expressions_enabled)>::store(access, std::move(args.pull_out_nested_data_outer_ref_expressions_enabled)),
            FieldCodec<decltype(Arguments::infer_filters)>::store(access, std::move(args.infer_filters)),
            FieldCodec<decltype(Arguments::generate_comparison)>::store(access, std::move(args.generate_comparison)),
            FieldCodec<decltype(Arguments::legacy_size_of_null)>::store(access, std::move(args.legacy_size_of_null)),
            FieldCodec<decltype(Arguments::cross_join_enabled)>::store(access, std::move(args.cross_join_enabled)),
            FieldCodec<decltype(Arguments::window_functions)>::store(access, std::move(args.window_functions)),
            FieldCodec<decltype(Arguments::window_group_limit)>::store(access, std::move(args.window_group_limit)),
            FieldCodec<decltype(Arguments::constant_evaluator)>::store(access, std::move(args.constant_evaluator)),
            FieldCodec<decltype(Arguments::bind_least)>::store(access, std::move(args.bind_least)),
            FieldCodec<decltype(Arguments::set_operations)>::store(access, std::move(args.set_operations)),
            FieldCodec<decltype(Arguments::associative_arithmetic)>::store(access, std::move(args.associative_arithmetic)),
            FieldCodec<decltype(Arguments::unwrap_comparison)>::store(access, std::move(args.unwrap_comparison)),
            FieldCodec<decltype(Arguments::unwrap_in)>::store(access, std::move(args.unwrap_in)),
            FieldCodec<decltype(Arguments::unwrap_in_set)>::store(access, std::move(args.unwrap_in_set)),
            FieldCodec<decltype(Arguments::unwrap_numeric_literal)>::store(access, std::move(args.unwrap_numeric_literal)),
            FieldCodec<decltype(Arguments::unwrap_numeric_qualification)>::store(access, std::move(args.unwrap_numeric_qualification)),
            FieldCodec<decltype(Arguments::unwrap_temporal_literal)>::store(access, std::move(args.unwrap_temporal_literal)),
            FieldCodec<decltype(Arguments::format_expressions)>::store(access, std::move(args.format_expressions)),
            FieldCodec<decltype(Arguments::decimal_aggregates)>::store(access, std::move(args.decimal_aggregates)),
            FieldCodec<decltype(Arguments::random_range)>::store(access, std::move(args.random_range)),
            FieldCodec<decltype(Arguments::materialize_nonempty_zero_column_relations)>::store(access, args.materialize_nonempty_zero_column_relations)}};
    }
public:
    OptimizerServices(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    // Read only this rule group's dependencies into the current owner frame.
    // The query-owned service graph remains the single owner; no snapshot cache.
    FinishAnalysisServices finish_analysis() const {
        auto access = CurrentAccess::get();
        return FieldRead<S18>::read(access, fields_.get<18>());
    }
    ReorderJoinOptions reorder_join() const {
        auto access = CurrentAccess::get();
        return FieldRead<S1>::read(access, fields_.get<1>());
    }
    EliminateOuterJoinOptions eliminate_outer_join() const {
        auto access = CurrentAccess::get();
        return FieldRead<S2>::read(access, fields_.get<2>());
    }
    LeftSemiAntiPushDownOptions semi_anti_push_down() const {
        auto access = CurrentAccess::get();
        return FieldRead<S3>::read(access, fields_.get<3>());
    }
    OptimizeJoinCondition::EqualityFactory join_condition_equality() const {
        auto access = CurrentAccess::get();
        return FieldRead<S4>::read(access, fields_.get<4>());
    }
    OptimizeRand::Qualification random_range() const {
        auto access = CurrentAccess::get();
        return FieldRead<S57>::read(access, fields_.get<57>());
    }
    DistinctKeyOptions distinct_keys() const {
        auto access = CurrentAccess::get();
        return FieldRead<S21>::read(access, fields_.get<21>());
    }
    PlanningBorrow<const FormatOptimizerBackend> format_expressions() const {
        auto access = CurrentAccess::get();
        return FieldRead<S55>::read(access, fields_.get<55>());
    }
    UnwrapCastInBinaryComparison::ComparisonBinder unwrap_comparison() const {
        auto access = CurrentAccess::get();
        return FieldRead<S49>::read(access, fields_.get<49>());
    }
    UnwrapCastInBinaryComparison::InBinder unwrap_in() const {
        auto access = CurrentAccess::get();
        return FieldRead<S50>::read(access, fields_.get<50>());
    }
    UnwrapCastInBinaryComparison::InSetBinder unwrap_in_set() const {
        auto access = CurrentAccess::get();
        return FieldRead<S51>::read(access, fields_.get<51>());
    }
    UnwrapCastInBinaryComparison::NumericLiteral unwrap_numeric_literal() const {
        auto access = CurrentAccess::get();
        return FieldRead<S52>::read(access, fields_.get<52>());
    }
    UnwrapCastInBinaryComparison::NumericQualification unwrap_numeric_qualification() const {
        auto access = CurrentAccess::get();
        return FieldRead<S53>::read(access, fields_.get<53>());
    }
    UnwrapCastInBinaryComparison::TemporalLiteral unwrap_temporal_literal() const {
        auto access = CurrentAccess::get();
        return FieldRead<S54>::read(access, fields_.get<54>());
    }
    StatisticsOptions statistics() const {
        auto access = CurrentAccess::get();
        return FieldRead<S25>::read(access, fields_.get<25>());
    }
    CostBasedJoinReorderOptions join_reorder() const {
        auto access = CurrentAccess::get();
        return FieldRead<S26>::read(access, fields_.get<26>());
    }
    RewriteDistinctAggregateBindings distinct_aggregates() const {
        auto access = CurrentAccess::get();
        return FieldRead<S27>::read(access, fields_.get<27>());
    }
    PlanningBorrow<const SetOperationBackend> set_operations() const {
        auto access = CurrentAccess::get();
        return FieldRead<S47>::read(access, fields_.get<47>());
    }
    PlanningBorrow<const DecimalAggregateBackend> decimal_aggregates() const {
        auto access = CurrentAccess::get();
        return FieldRead<S56>::read(access, fields_.get<56>());
    }
    PredicateSubqueryRewriteOptions predicate_subqueries() const {
        auto access = CurrentAccess::get();
        return FieldRead<S29>::read(access, fields_.get<29>());
    }
    DecorrelateInnerQueryServices decorrelation() const {
        auto access = CurrentAccess::get();
        return FieldRead<S34>::read(access, fields_.get<34>());
    }
    PullupCorrelatedPredicatesOptions pullup_correlated_predicates() const {
        auto access = CurrentAccess::get();
        return FieldRead<S35>::read(access, fields_.get<35>());
    }
    bool optimize_one_row_relation_subquery() const {
        auto access = CurrentAccess::get();
        return FieldRead<S36>::read(access, fields_.get<36>());
    }
    bool always_inline_one_row_relation_subquery() const {
        auto access = CurrentAccess::get();
        return FieldRead<S37>::read(access, fields_.get<37>());
    }
    bool pull_out_nested_data_outer_ref_expressions_enabled() const {
        auto access = CurrentAccess::get();
        return FieldRead<S38>::read(access, fields_.get<38>());
    }
    InferFiltersFromConstraintsOptions infer_filters() const {
        auto access = CurrentAccess::get();
        return FieldRead<S39>::read(access, fields_.get<39>());
    }
    InferFiltersFromGenerateOptions::ComparisonBinder generate_comparison() const {
        auto access = CurrentAccess::get();
        return FieldRead<S40>::read(access, fields_.get<40>());
    }
    bool legacy_size_of_null() const {
        auto access = CurrentAccess::get();
        return FieldRead<S41>::read(access, fields_.get<41>());
    }
    decltype(NormalizeFloatingNumbersBindings::default_literal) default_literal_factory() const {
        auto access = CurrentAccess::get();
        return FieldRead<S17>::default_literal(access, fields_.get<17>());
    }
    decltype(NormalizeFloatingNumbersBindings::bind_named_struct) named_struct_binder() const {
        auto access = CurrentAccess::get();
        return FieldRead<S17>::named_struct(access, fields_.get<17>());
    }
    NormalizeFloatingNumbersBindings normalize_floating_numbers() const {
        auto access = CurrentAccess::get();
        return FieldRead<S17>::read(access, fields_.get<17>());
    }
    ScalarSubqueryRewriteOptions scalar_subqueries() const {
        auto access = CurrentAccess::get();
        return FieldRead<S15>::read(access, fields_.get<15>());
    }
    DomainJoinRewriteOptions lateral_domain() const {
        auto access = CurrentAccess::get();
        return FieldRead<S34>::domain(access, fields_.get<34>());
    }
    RewriteWithExpressionOptions with_expression() const {
        auto access = CurrentAccess::get();
        return FieldRead<S19>::read(access, fields_.get<19>());
    }
    PlanningBorrow<const LocalRelationEvaluator> local_relations() const {
        auto access = CurrentAccess::get();
        return FieldRead<S22>::read(access, fields_.get<22>());
    }
    bool materialize_nonempty_zero_column_relations() const {
        auto access = CurrentAccess::get();
        return FieldRead<S58>::read(access, fields_.get<58>());
    }
    bool exclude_subquery_refs_from_remove_redundant_aliases() const {
        auto access = CurrentAccess::get();
        return FieldRead<S33>::read(access, fields_.get<33>());
    }
    bool cross_join_enabled() const {
        auto access = CurrentAccess::get();
        return FieldRead<S42>::read(access, fields_.get<42>());
    }
    PartitionExpressionOptions partition_expression_options() const {
        auto access = CurrentAccess::get();
        return FieldRead<S28>::read(access, fields_.get<28>());
    }
    OptimizeIn::Bindings optimize_in() const {
        auto access = CurrentAccess::get();
        return FieldRead<S8>::read(access, fields_.get<8>());
    }
    int32_t in_set_conversion_threshold() const {
        auto access = CurrentAccess::get();
        return FieldRead<S9>::read(access, fields_.get<9>());
    }
    SimplifyCaseConversionExpressions::Qualification case_conversion() const {
        auto access = CurrentAccess::get();
        return FieldRead<S13>::read(access, fields_.get<13>());
    }
    EliminateAggregateFilter::EmptyEvaluator empty_aggregate() const {
        auto access = CurrentAccess::get();
        return FieldRead<S10>::read(access, fields_.get<10>());
    }
    SimplifyCasts::Bindings simplify_casts() const {
        auto access = CurrentAccess::get();
        return FieldRead<S12>::read(access, fields_.get<12>());
    }
    LikeSimplificationBindings like_simplification() const {
        auto access = CurrentAccess::get();
        return FieldRead<S16>::read(access, fields_.get<16>());
    }
    CombineConcats::Bindings combine_concats() const {
        auto access = CurrentAccess::get();
        return FieldRead<S14>::read(access, fields_.get<14>());
    }
    NullPropagation::Bindings null_propagation_bindings() const {
        auto access = CurrentAccess::get();
        return FieldRead<S6>::read(access, fields_.get<6>());
    }
    NullPropagation::Options null_propagation_options() const {
        auto access = CurrentAccess::get();
        return FieldRead<S7>::read(access, fields_.get<7>());
    }
    CastSupport::CastFactory cast_factory() const {
        auto access = CurrentAccess::get();
        return FieldRead<S23>::read(access, fields_.get<23>());
    }
    AliasProjectionOptions alias_projection() const {
        auto access = CurrentAccess::get();
        return FieldRead<S24>::read(access, fields_.get<24>());
    }
    OptimizeUpdateFields::Binder update_fields_binder() const {
        auto access = CurrentAccess::get();
        return FieldRead<S0>::read(access, fields_.get<0>());
    }
    SimplifyExtractValueOps::EqualityFactory extract_value_equality() const {
        auto access = CurrentAccess::get();
        return FieldRead<S20>::extract_value_equality(access, fields_.get<20>());
    }
    SimplifyExtractValueOps::MapKeyProof map_key_proof() const {
        auto access = CurrentAccess::get();
        return FieldRead<S20>::map_key_proof(access, fields_.get<20>());
    }
    SimplifyConditionals::EqualityFactory conditional_equality() const {
        auto access = CurrentAccess::get();
        return FieldRead<S20>::null_safe_equality(access, fields_.get<20>());
    }
    CollapseProjectOptions collapse_project() const {
        auto access = CurrentAccess::get();
        return FieldRead<S20>::read(access, fields_.get<20>());
    }
    ConstantEvaluator constant_evaluator() const {
        auto access = CurrentAccess::get();
        return FieldRead<S45>::read(access, fields_.get<45>());
    }
    ReorderAssociativeOperator::Binder associative_arithmetic() const {
        auto access = CurrentAccess::get();
        return FieldRead<S48>::read(access, fields_.get<48>());
    }
    EliminateLimitsOptions eliminate_limits() const {
        auto access = CurrentAccess::get();
        return {FieldRead<S45>::read(access, fields_.get<45>()),
            FieldRead<S46>::read(access, fields_.get<46>())};
    }
    EliminateOffsetsOptions eliminate_offsets() const {
        auto access = CurrentAccess::get();
        return FieldRead<S5>::read(access, fields_.get<5>());
    }
    LimitPushDownOptions limit_push_down() const {
        auto access = CurrentAccess::get();
        return FieldRead<S30>::read(access, fields_.get<30>());
    }
    PruneFiltersOptions prune_filters() const {
        auto access = CurrentAccess::get();
        return FieldRead<S11>::read(access, fields_.get<11>());
    }
    NestedColumnAliasingOptions column_pruning() const {
        auto access = CurrentAccess::get();
        return FieldRead<S31>::read(access, fields_.get<31>());
    }
    CommutativeOptions predicate_comparisons() const {
        auto access = CurrentAccess::get();
        return FieldRead<S32>::read(access, fields_.get<32>());
    }
    PlanningBorrow<const OptimizeWindowFunctionsBackend> window_functions() const {
        auto access = CurrentAccess::get();
        return FieldRead<S43>::read(access, fields_.get<43>());
    }
    int32_t window_top_k_sort_fallback_threshold() const {
        auto access = CurrentAccess::get();
        return FieldRead<S44>::top_k_sort_fallback_threshold(access, fields_.get<44>());
    }
    InferWindowGroupLimitOptions window_group_limit() const {
        auto access = CurrentAccess::get();
        return FieldRead<S44>::read(access, fields_.get<44>());
    }
    Arguments values() const {
        auto access = CurrentAccess::get();
        return {FieldRead<S0>::read(access, fields_.get<0>()),
            FieldRead<S1>::read(access, fields_.get<1>()),
            FieldRead<S2>::read(access, fields_.get<2>()),
            FieldRead<S3>::read(access, fields_.get<3>()),
            FieldRead<S4>::read(access, fields_.get<4>()),
            FieldRead<S5>::read(access, fields_.get<5>()),
            FieldRead<S6>::read(access, fields_.get<6>()),
            FieldRead<S7>::read(access, fields_.get<7>()),
            FieldRead<S8>::read(access, fields_.get<8>()),
            FieldRead<S9>::read(access, fields_.get<9>()),
            FieldRead<S10>::read(access, fields_.get<10>()),
            FieldRead<S11>::read(access, fields_.get<11>()),
            FieldRead<S12>::read(access, fields_.get<12>()),
            FieldRead<S13>::read(access, fields_.get<13>()),
            FieldRead<S14>::read(access, fields_.get<14>()),
            FieldRead<S15>::read(access, fields_.get<15>()),
            FieldRead<S16>::read(access, fields_.get<16>()),
            FieldRead<S17>::read(access, fields_.get<17>()),
            FieldRead<S18>::read(access, fields_.get<18>()),
            FieldRead<S19>::read(access, fields_.get<19>()),
            FieldRead<S20>::read(access, fields_.get<20>()),
            FieldRead<S21>::read(access, fields_.get<21>()),
            FieldRead<S22>::read(access, fields_.get<22>()),
            FieldRead<S23>::read(access, fields_.get<23>()),
            FieldRead<S24>::read(access, fields_.get<24>()),
            FieldRead<S25>::read(access, fields_.get<25>()),
            FieldRead<S26>::read(access, fields_.get<26>()),
            FieldRead<S27>::read(access, fields_.get<27>()),
            FieldRead<S28>::read(access, fields_.get<28>()),
            FieldRead<S29>::read(access, fields_.get<29>()),
            FieldRead<S30>::read(access, fields_.get<30>()),
            FieldRead<S31>::read(access, fields_.get<31>()),
            FieldRead<S32>::read(access, fields_.get<32>()),
            FieldRead<S33>::read(access, fields_.get<33>()),
            FieldRead<S34>::read(access, fields_.get<34>()),
            FieldRead<S35>::read(access, fields_.get<35>()),
            FieldRead<S36>::read(access, fields_.get<36>()),
            FieldRead<S37>::read(access, fields_.get<37>()),
            FieldRead<S38>::read(access, fields_.get<38>()),
            FieldRead<S39>::read(access, fields_.get<39>()),
            FieldRead<S40>::read(access, fields_.get<40>()),
            FieldRead<S41>::read(access, fields_.get<41>()),
            FieldRead<S42>::read(access, fields_.get<42>()),
            FieldRead<S43>::read(access, fields_.get<43>()),
            FieldRead<S44>::read(access, fields_.get<44>()),
            FieldRead<S45>::read(access, fields_.get<45>()),
            FieldRead<S46>::read(access, fields_.get<46>()),
            FieldRead<S47>::read(access, fields_.get<47>()),
            FieldRead<S48>::read(access, fields_.get<48>()),
            FieldRead<S49>::read(access, fields_.get<49>()),
            FieldRead<S50>::read(access, fields_.get<50>()),
            FieldRead<S51>::read(access, fields_.get<51>()),
            FieldRead<S52>::read(access, fields_.get<52>()),
            FieldRead<S53>::read(access, fields_.get<53>()),
            FieldRead<S54>::read(access, fields_.get<54>()),
            FieldRead<S55>::read(access, fields_.get<55>()),
            FieldRead<S56>::read(access, fields_.get<56>()),
            FieldRead<S57>::read(access, fields_.get<57>()),
            FieldRead<S58>::read(access, fields_.get<58>())};
    }
private:
    PlanningFields<S0, S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11, S12, S13, S14, S15, S16, S17, S18, S19, S20, S21, S22, S23, S24, S25, S26, S27, S28, S29, S30, S31, S32, S33, S34, S35, S36, S37, S38, S39, S40, S41, S42, S43, S44, S45, S46, S47, S48, S49, S50, S51, S52, S53, S54, S55, S56, S57, S58> fields_;
};
} // namespace lemo::catalyst
