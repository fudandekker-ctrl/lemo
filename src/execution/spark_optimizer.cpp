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
#include "cspark/execution/spark_optimizer.hpp"
#include <algorithm>
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/optimizer/push_down_predicates.hpp"
#include "cspark/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include "cspark/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/limit_push_down.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "cspark/catalyst/optimizer/check_cartesian_products.hpp"
#include "cspark/catalyst/optimizer/column_pruning.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "cspark/catalyst/optimizer/push_projection_through_limit.hpp"
#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
namespace cspark::execution {
SparkOptimizer::SparkOptimizer(std::shared_ptr<catalyst::CatalogManager> manager,
    std::shared_ptr<catalyst::SessionCatalog> catalog, std::shared_ptr<sql::ExperimentalMethods> experimental,
    catalyst::OptimizerSettings settings)
    : Optimizer(std::move(manager), std::move(settings)), catalog_(std::move(catalog)),
      experimental_methods_(std::move(experimental)) {
    if (!experimental_methods_) throw std::invalid_argument("SparkOptimizer requires ExperimentalMethods");
}
SparkOptimizer::RuleList SparkOptimizer::early_scan_push_down_rules() const {
    if (has_read_profile()) {
        // Exact read proof excludes V1 files, row-level operations, writes,
        // variant extraction and scans implementing report-partition/order.
        return {std::make_shared<datasources::v2::V2ScanRelationPushDown>()};
    }
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Early Filter and Projection Push-Down: SchemaPruning, GroupBasedRowLevelOperationScanPlanning, V1Writes, V2ScanRelationPushDown, V2ScanPartitioningAndOrdering, V2Writes, PruneFileSourcePartitions, PushVariantIntoScan are not assembled");
}
SparkOptimizer::RuleList SparkOptimizer::pre_cbo_rules() const {
    if (has_read_profile()) return {}; // No DeleteFromTable producer.
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Pre CBO Rules: OptimizeMetadataOnlyDeleteFromTable is not ported");
}
std::vector<SparkOptimizer::Batch> SparkOptimizer::default_batches() const {
    // Explicit statement order mirrors eager Scala Seq construction: no partial
    // list is returned or executed if any required group cannot be assembled.
    const auto before = pre_optimization_batches();
    const auto catalyst_batches = Optimizer::default_batches();
    auto result = flatten_batches({before, catalyst_batches,
        optimize_metadata_only_query_batch(), partition_pruning_batch(),
        inject_runtime_filter_batch(), merge_scalar_subqueries_batch(),
        pushdown_partition_pruning_filters_batch(), cleanup_partition_pruning_filters_batch(),
        post_hoc_optimization_batches(), extract_python_udfs_batch(),
        infer_window_group_limit_batch(), user_provided_optimizers_batch(),
        replace_cte_with_repartition_batch()});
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
        "org.apache.spark.sql.catalyst.optimizer.ExtractPythonUDFFromJoinCondition",
        "org.apache.spark.sql.execution.python.ExtractPythonUDFFromAggregate",
        "org.apache.spark.sql.execution.python.ExtractGroupingPythonUDFFromAggregate",
        "org.apache.spark.sql.execution.python.ExtractPythonUDFs",
        "org.apache.spark.sql.execution.datasources.v2.GroupBasedRowLevelOperationScanPlanning",
        "org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown",
        "org.apache.spark.sql.execution.datasources.v2.V2ScanPartitioningAndOrdering",
        "org.apache.spark.sql.execution.datasources.v2.V2Writes",
        "org.apache.spark.sql.catalyst.optimizer.ReplaceCTERefWithRepartition"};
    result.insert(result.end(), additional.begin(), additional.end());
    return result;
}
SparkOptimizer::Batch SparkOptimizer::optimize_metadata_only_query_batch() const {
    if (has_read_profile()) return {"Optimize Metadata Only Query", once, {}}; // No V1 aggregate.
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Optimize Metadata Only Query: OptimizeMetadataOnlyQuery requires SessionCatalog integration");
}
SparkOptimizer::Batch SparkOptimizer::partition_pruning_batch() const {
    if (has_read_profile()) return {"PartitionPruning", once, {}}; // No Join/dynamic pruning/row-level operation.
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer PartitionPruning: PartitionPruning and RowLevelOperationRuntimeGroupFiltering(OptimizeSubqueries) are not ported");
}
SparkOptimizer::Batch SparkOptimizer::inject_runtime_filter_batch() const {
    if (has_read_profile()) return {"InjectRuntimeFilter", fixed_point(1), {}}; // No Join.
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer InjectRuntimeFilter/FixedPoint(1): InjectRuntimeFilter is not ported");
}
SparkOptimizer::Batch SparkOptimizer::merge_scalar_subqueries_batch() const {
    if (has_read_profile()) return {"MergeScalarSubqueries", once,
        {std::make_shared<catalyst::RewriteDistinctAggregates>(services().distinct_aggregates)}};
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer MergeScalarSubqueries: MergeScalarSubqueries is not ported; RewriteDistinctAggregates alone is not this batch");
}
SparkOptimizer::Batch SparkOptimizer::pushdown_partition_pruning_filters_batch() const {
    return Batch{"Pushdown Filters from PartitionPruning", optimizer_fixed_point(),
        {std::make_shared<catalyst::PushDownPredicates>(services().predicate_comparisons)}};
}
SparkOptimizer::Batch SparkOptimizer::cleanup_partition_pruning_filters_batch() const {
    if (has_read_profile()) return {"Cleanup filters that cannot be pushed down", once, {
        std::make_shared<catalyst::BooleanSimplification>(services().predicate_comparisons),
        std::make_shared<catalyst::PruneFilters>(services().prune_filters)}};
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Cleanup filters that cannot be pushed down: CleanupDynamicPruningFilters is not ported; BooleanSimplification/PruneFilters alone are not this batch");
}
SparkOptimizer::Batch SparkOptimizer::extract_python_udfs_batch() const {
    if (has_read_profile()) return {"Extract Python UDFs", once, {
        std::make_shared<catalyst::CheckCartesianProducts>(services().cross_join_enabled),
        std::make_shared<catalyst::ColumnPruning>(services().column_pruning),
        std::make_shared<catalyst::LimitPushDown>(services().limit_push_down),
        std::make_shared<catalyst::PushPredicateThroughNonJoin>(services().predicate_comparisons),
        std::make_shared<catalyst::PushProjectionThroughLimit>(),
        std::make_shared<catalyst::RemoveNoopOperators>()}};
    throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Extract Python UDFs: full ExtractPythonUDFFromJoinCondition, CheckCartesianProducts, ExtractPythonUDFFromAggregate, ExtractGroupingPythonUDFFromAggregate, ExtractPythonUDFs, ExtractPythonUDTFs, ColumnPruning, LimitPushDown, PushPredicateThroughNonJoin, PushProjectionThroughLimit, RemoveNoopOperators is not assembled");
}
SparkOptimizer::Batch SparkOptimizer::infer_window_group_limit_batch() const {
    const auto &native = services();
    if (!native.constant_evaluator) throw catalyst::UnsupportedOptimizerPath("SparkOptimizer Infer window group limit requires native constant evaluation");
    return Batch{"Infer window group limit", once, {
        std::make_shared<catalyst::InferWindowGroupLimit>(native.window_group_limit),
        std::make_shared<catalyst::LimitPushDown>(native.limit_push_down),
        std::make_shared<catalyst::LimitPushDownThroughWindow>(native.window_group_limit.top_k_sort_fallback_threshold),
        std::make_shared<catalyst::EliminateLimits>(catalyst::EliminateLimitsOptions{native.constant_evaluator, native.bind_least}),
        std::make_shared<catalyst::ConstantFolding>(native.constant_evaluator, prevent_constant_folding_for_count_bug())}};
}
SparkOptimizer::Batch SparkOptimizer::user_provided_optimizers_batch() const {
    return Batch{"User Provided Optimizers", optimizer_fixed_point(), experimental_methods_->extra_optimizations()};
}
SparkOptimizer::Batch SparkOptimizer::replace_cte_with_repartition_batch() const {
    return Batch{"Replace CTE with Repartition", once, {std::make_shared<catalyst::ReplaceCTERefWithRepartition>(services().partition_expression_options)}};
}
} // namespace cspark::execution
