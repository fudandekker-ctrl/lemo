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
// Fixed Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/spark_optimizer.hpp"
#include <algorithm>
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/optimizer/push_down_predicates.hpp"
#include "lemo/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include "lemo/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/limit_push_down.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/optimizer/check_cartesian_products.hpp"
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/optimizer/inject_runtime_filter.hpp"
#include "lemo/catalyst/optimizer/merge_scalar_subqueries.hpp"
#include "lemo/catalyst/optimizer/extract_native_scalar_udf_from_join_condition.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_limit.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/execution/datasources/v2/v2_scan_partitioning_and_ordering.hpp"
#include "lemo/execution/datasources/schema_pruning.hpp"
#include "lemo/execution/datasources/push_variant_into_scan.hpp"
#include "lemo/execution/datasources/prune_file_source_partitions.hpp"
#include "lemo/execution/optimize_metadata_only_query.hpp"
#include "lemo/execution/datasources/v2/write_preparation.hpp"
#include "lemo/execution/datasources/v2/group_based_row_level_operation_scan_planning.hpp"
#include "lemo/execution/datasources/v2/optimize_metadata_only_delete_from_table.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/native_scalar/extract_native_scalar_udfs.hpp"
#include "lemo/execution/dynamicpruning/partition_pruning.hpp"
#include "lemo/execution/dynamicpruning/row_level_operation_runtime_group_filtering.hpp"
#include "lemo/execution/dynamicpruning/cleanup_dynamic_pruning_filters.hpp"
namespace lemo::execution {
SparkOptimizer::GCBase SparkOptimizer::prepare_optimizer(PlanningOwnerAccess &access,
        PlanningBorrow<const catalyst::CatalogManager> manager,
        PlanningBorrow<const catalyst::SessionCatalog> catalog,
        PlanningBorrow<const sql::ExperimentalMethods> experimental, catalyst::OptimizerSettings settings) {
    if (!experimental) throw std::invalid_argument("SparkOptimizer requires ExperimentalMethods");
    auto stored_catalog = access.member(catalog); auto stored_experimental = access.member(experimental);
    return {prepare_base(access, manager, std::move(settings)), {stored_catalog, stored_experimental}};
}
SparkOptimizer::SparkOptimizer(PlanningOwnerAccess &access, GCBase &&args) noexcept
    : Optimizer(access, std::move(args.base)), fields_(std::move(args.fields)) {}
SparkOptimizer::RuleList SparkOptimizer::early_scan_push_down_rules() const {
    auto access = catalyst::CurrentAccess::get();
    const auto session = QueryExecutionSession::active_session();
    // WritePreparation owns only file-output preparation.
    // Optional native adapters decide qualification inside their own boundary;
    // this list is not conditional on the earlier conservative read proof.
    return {catalyst::NodeFactory<datasources::SchemaPruning>::make(access),
        catalyst::NodeFactory<datasources::v2::GroupBasedRowLevelOperationScanPlanning>::make(access, service_context()->collapse_project(),
            session ? session->legacy_scan_filter_translation() : datasources::v2::LegacyFilterTranslation::Ptr{}),
        catalyst::NodeFactory<datasources::v2::V2ScanRelationPushDown>::make(access, service_context()->collapse_project(),
            session ? session->scan_aggregate_pushdown_resolution() : datasources::v2::ScanAggregatePushdownResolution::Ptr{},
            session ? session->legacy_scan_filter_translation() : datasources::v2::LegacyFilterTranslation::Ptr{}),
        catalyst::NodeFactory<datasources::v2::V2ScanPartitioningAndOrdering>::make(access),
        catalyst::NodeFactory<datasources::v2::WritePreparation>::make(access),
        catalyst::NodeFactory<datasources::PruneFileSourcePartitions>::make(access,
            service_context()->collapse_project(), service_context()->statistics()),
        catalyst::NodeFactory<datasources::PushVariantIntoScan>::make(access, service_context()->collapse_project(),
            session ? session->variant_scan_host() : datasources::VariantScanHost::Ptr{})};
}
SparkOptimizer::RuleList SparkOptimizer::pre_cbo_rules() const {
    auto access = catalyst::CurrentAccess::get();
    return {catalyst::NodeFactory<datasources::v2::OptimizeMetadataOnlyDeleteFromTable>::make(access)};
}
std::vector<SparkOptimizer::Batch> SparkOptimizer::default_batches() const {
    // Explicit statement order mirrors eager Scala Seq construction: no partial
    // list is returned or executed if any required group cannot be assembled.
    auto result = pre_optimization_batches();
    auto catalyst_batches = Optimizer::default_batches();
    result.reserve(result.size() + catalyst_batches.size() + 10);
    for (auto &batch : catalyst_batches) result.push_back(std::move(batch));
    result.push_back(optimize_metadata_only_query_batch());
    result.push_back(partition_pruning_batch());
    result.push_back(inject_runtime_filter_batch());
    result.push_back(merge_scalar_subqueries_batch());
    result.push_back(pushdown_partition_pruning_filters_batch());
    result.push_back(cleanup_partition_pruning_filters_batch());
    for (auto &batch : post_hoc_optimization_batches()) result.push_back(std::move(batch));
    result.push_back(extract_native_scalar_udfs_batch());
    result.push_back(infer_window_group_limit_batch());
    result.push_back(user_provided_optimizers_batch());
    result.push_back(replace_cte_with_repartition_batch());
    // Match the source empty-group filtering after removing only proven
    // inapplicable, unported rules. No executable identity group is installed.
    if (has_read_profile())
        result.erase(std::remove_if(result.begin(), result.end(),
            [](const Batch &batch) { return batch.rules.empty(); }), result.end());
    return result;
}
std::vector<std::string> SparkOptimizer::non_excludable_rules() const {
    auto result = Optimizer::non_excludable_rules();
    const std::vector<std::string> additional{
        "org.apache.spark.sql.catalyst.optimizer.ExtractNativeScalarUDFFromJoinCondition",
        "org.apache.spark.sql.execution.native_scalar.ExtractNativeScalarUDFFromAggregate",
        "org.apache.spark.sql.execution.native_scalar.ExtractGroupingNativeScalarUDFFromAggregate",
        "org.apache.spark.sql.execution.native_scalar.ExtractNativeScalarUDFs",
        "org.apache.spark.sql.execution.datasources.v2.GroupBasedRowLevelOperationScanPlanning",
        "org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown",
        "org.apache.spark.sql.execution.datasources.v2.V2ScanPartitioningAndOrdering",
        "lemo.query.WritePreparation",
        "org.apache.spark.sql.catalyst.optimizer.ReplaceCTERefWithRepartition"};
    result.insert(result.end(), additional.begin(), additional.end());
    return result;
}
SparkOptimizer::Batch SparkOptimizer::optimize_metadata_only_query_batch() const {
    auto access = catalyst::CurrentAccess::get();
    const auto session = QueryExecutionSession::active_session();
    return {"Optimize Metadata Only Query", once, {
        catalyst::NodeFactory<OptimizeMetadataOnlyQuery>::make(access, catalog(),
            session ? session->metadata_only_query_host() : MetadataOnlyQueryHost::Ptr{})}};
}
SparkOptimizer::Batch SparkOptimizer::partition_pruning_batch() const {
    auto access = catalyst::CurrentAccess::get();
    return {"PartitionPruning", once, {
        catalyst::NodeFactory<dynamicpruning::PartitionPruning>::make(access,
            service_context()->statistics(), service_context()->default_literal_factory()),
        catalyst::NodeFactory<dynamicpruning::RowLevelOperationRuntimeGroupFiltering>::make(access,
            catalyst::NodeFactory<catalyst::Optimizer::OptimizeSubqueries>::make(access, *this),
            service_context()->predicate_subqueries())}};
}
SparkOptimizer::Batch SparkOptimizer::inject_runtime_filter_batch() const {
    auto access = catalyst::CurrentAccess::get();
    const auto session = QueryExecutionSession::active_session();
    return {"InjectRuntimeFilter", fixed_point(1), {
        catalyst::NodeFactory<catalyst::InjectRuntimeFilter>::make(access,
            session ? session->runtime_filter_backend() : catalyst::RuntimeFilterBackend::Ptr{},
            service_context()->statistics(), service_context()->default_literal_factory(),
            service_context()->column_pruning(), service_context()->constant_evaluator())}};
}
SparkOptimizer::Batch SparkOptimizer::merge_scalar_subqueries_batch() const {
    auto access = catalyst::CurrentAccess::get();
    const auto session = QueryExecutionSession::active_session();
    return {"MergeScalarSubqueries", once, {
        catalyst::NodeFactory<catalyst::MergeScalarSubqueries>::make(access,
            service_context()->named_struct_binder(),
            session ? session->scalar_subquery_aggregate_support() : catalyst::ScalarSubqueryAggregateSupport::Ptr{}),
        catalyst::NodeFactory<catalyst::RewriteDistinctAggregates>::make(access, service_context()->distinct_aggregates())}};
}
SparkOptimizer::Batch SparkOptimizer::pushdown_partition_pruning_filters_batch() const {
    auto access = catalyst::CurrentAccess::get();
    return Batch{"Pushdown Filters from PartitionPruning", optimizer_fixed_point(),
        {catalyst::NodeFactory<catalyst::PushDownPredicates>::make(access, service_context()->predicate_comparisons(),
            service_context()->finish_analysis().collation_join)}};
}
SparkOptimizer::Batch SparkOptimizer::cleanup_partition_pruning_filters_batch() const {
    auto access = catalyst::CurrentAccess::get();
    return {"Cleanup filters that cannot be pushed down", once, {
        catalyst::NodeFactory<dynamicpruning::CleanupDynamicPruningFilters>::make(access),
        catalyst::NodeFactory<catalyst::BooleanSimplification>::make(access, service_context()->predicate_comparisons()),
        catalyst::NodeFactory<catalyst::PruneFilters>::make(access, service_context()->prune_filters())}};
}
SparkOptimizer::Batch SparkOptimizer::extract_native_scalar_udfs_batch() const {
    auto access = catalyst::CurrentAccess::get();
    return {"Extract Native Scalar UDFs", once, {
        catalyst::NodeFactory<catalyst::ExtractNativeScalarUDFFromJoinCondition>::make(access),
        catalyst::NodeFactory<catalyst::CheckCartesianProducts>::make(access, service_context()->cross_join_enabled()),
        catalyst::NodeFactory<native_scalar::ExtractNativeScalarUDFFromAggregate>::make(access),
        catalyst::NodeFactory<native_scalar::ExtractGroupingNativeScalarUDFFromAggregate>::make(access),
        catalyst::NodeFactory<native_scalar::ExtractNativeScalarUDFs>::make(access),
        catalyst::NodeFactory<catalyst::ColumnPruning>::make(access, service_context()->column_pruning()),
        catalyst::NodeFactory<catalyst::LimitPushDown>::make(access, service_context()->limit_push_down()),
        catalyst::NodeFactory<catalyst::PushPredicateThroughNonJoin>::make(access, service_context()->predicate_comparisons(),
            service_context()->finish_analysis().collation_join),
        catalyst::NodeFactory<catalyst::PushProjectionThroughLimit>::make(access),
        catalyst::NodeFactory<catalyst::RemoveNoopOperators>::make(access)}};
}
SparkOptimizer::Batch SparkOptimizer::infer_window_group_limit_batch() const {
    auto access = catalyst::CurrentAccess::get();
    const auto context = service_context();
    const auto evaluator = context->constant_evaluator();
    if (!evaluator) throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Infer window group limit requires native constant evaluation");
    const auto window = context->window_group_limit();
    return Batch{"Infer window group limit", once, {
        catalyst::NodeFactory<catalyst::InferWindowGroupLimit>::make(access, window),
        catalyst::NodeFactory<catalyst::LimitPushDown>::make(access, context->limit_push_down()),
        catalyst::NodeFactory<catalyst::LimitPushDownThroughWindow>::make(access, window.top_k_sort_fallback_threshold),
        catalyst::NodeFactory<catalyst::EliminateLimits>::make(access, context->eliminate_limits()),
        catalyst::NodeFactory<catalyst::ConstantFolding>::make(access, evaluator, prevent_constant_folding_for_count_bug(), context->associative_arithmetic())}};
}
SparkOptimizer::Batch SparkOptimizer::user_provided_optimizers_batch() const {
    return Batch{"User Provided Optimizers", optimizer_fixed_point(), experimental_methods()->extra_optimizations()};
}
SparkOptimizer::Batch SparkOptimizer::replace_cte_with_repartition_batch() const {
    auto access = catalyst::CurrentAccess::get();
    return Batch{"Replace CTE with Repartition", once, {catalyst::NodeFactory<catalyst::ReplaceCTERefWithRepartition>::make(access, service_context()->partition_expression_options(), has_read_profile())}};
}
} // namespace lemo::execution
