# Included from the project root; source paths remain root-relative.
lemo_module(lemo_spark_execution
  modules/query/execution/src/python/extract_python_udfs.cpp
  modules/query/execution/src/python/eval_python_exec.cpp
  modules/query/execution/src/python/python_evals.cpp
  modules/query/execution/src/cache_manager.cpp
  modules/query/execution/src/optimize_metadata_only_query.cpp
  modules/query/execution/src/columnar/cached_batch_serializer.cpp
  modules/query/execution/src/columnar/in_memory_relation.cpp
  modules/query/execution/src/columnar/in_memory_table_scan_exec.cpp
  modules/query/execution/src/columnar/in_memory_scans.cpp
  modules/query/execution/src/datasources/v2/cache_table_exec.cpp
  modules/query/execution/src/collected_plan_result.cpp
  modules/query/execution/src/command_result.cpp
  modules/query/execution/src/command_result_exec.cpp
  modules/query/execution/src/sql_execution.cpp
  modules/query/execution/src/aggregating_accumulator.cpp
  modules/query/execution/src/collect_metrics_exec.cpp
  modules/query/execution/src/metric/sql_metrics.cpp
  modules/query/execution/src/datasources/basic_write_job_stats_tracker.cpp
  modules/query/execution/src/datasources/v1_writes.cpp
  modules/query/execution/src/datasources/v2/v2_scan_partitioning_and_ordering.cpp
  modules/query/execution/src/datasources/v2/v2_expression_utils.cpp
  modules/query/execution/src/datasources/v2/distribution_and_ordering_utils.cpp
  modules/query/execution/src/datasources/v2/push_down_utils.cpp
  modules/query/execution/src/datasources/v2/scan_builder_holder.cpp
  modules/query/execution/src/datasources/v2/group_based_row_level_operation_scan_planning.cpp
  modules/query/execution/src/datasources/v2/v2_writes.cpp
  modules/query/execution/src/datasources/v2/optimize_metadata_only_delete_from_table.cpp
  modules/query/execution/src/datasources/insert_into_hadoop_fs_relation_command.cpp
  modules/query/execution/src/datasources/write_files.cpp
  modules/query/execution/src/datasources/write_job_description.cpp
  modules/query/execution/src/datasources/file_format_writer.cpp
  modules/query/execution/src/datasources/file_format.cpp
  modules/query/execution/src/datasources/data_source_utils.cpp
  modules/query/execution/src/datasources/file_index.cpp
  modules/query/execution/src/datasources/file_status_cache.cpp
  modules/query/execution/src/datasources/path_filters.cpp
  modules/query/execution/src/datasources/partition_spec.cpp
  modules/query/execution/src/datasources/partitioning_aware_file_index.cpp
  modules/query/execution/src/datasources/in_memory_file_index.cpp
  modules/query/execution/src/datasources/catalog_file_index.cpp
  modules/query/execution/src/datasources/prune_file_source_partitions.cpp
  modules/query/execution/src/datasources/hadoop_fs_relation.cpp
  modules/query/execution/src/datasources/logical_relation.cpp
  modules/query/execution/src/datasources/schema_pruning.cpp
  modules/query/execution/src/datasources/push_variant_into_scan.cpp
  modules/query/execution/src/datasources/file_format_data_writer.cpp
  modules/query/execution/src/command/executed_command_exec.cpp
  modules/query/execution/src/command/data_writing_command.cpp
  modules/query/execution/src/command/data_writing_command_exec.cpp
  modules/query/execution/src/command/explain_command.cpp
  modules/query/execution/src/command/external_command_executor.cpp
  modules/query/execution/src/datasources/v2/v2_command_exec.cpp
  modules/query/execution/src/plan_subqueries.cpp
  modules/query/execution/src/adaptive/adaptive_spark_plan_helper.cpp
  modules/query/execution/src/adaptive/insert_adaptive_spark_plan.cpp
  modules/query/execution/src/adaptive/plan_adaptive_subqueries.cpp
  modules/query/execution/src/dynamicpruning/plan_dynamic_pruning_filters.cpp
  modules/query/execution/src/dynamicpruning/row_level_operation_runtime_group_filtering.cpp
  modules/query/execution/src/dynamicpruning/partition_pruning.cpp
  modules/query/execution/src/dynamicpruning/cleanup_dynamic_pruning_filters.cpp
  modules/query/execution/src/multi_result_exec.cpp
  modules/query/execution/src/datasources/v2/explain_only_spark_plan.cpp
  modules/query/execution/src/python/attach_distributed_sequence_exec.cpp
  modules/query/execution/src/columnar.cpp
  modules/query/execution/src/datasources/v2/describe_table_exec.cpp
  modules/query/execution/src/datasources/v2/describe_column_exec.cpp
  modules/query/execution/src/datasources/v2/show_table_properties_exec.cpp
  modules/query/execution/src/datasources/v2/drop_namespace_exec.cpp
  modules/query/execution/src/datasources/v2/alter_namespace_set_properties_exec.cpp
  modules/query/execution/src/scalar_subquery.cpp modules/query/execution/src/subquery_exec.cpp modules/query/execution/src/adaptive/plan_adaptive_dynamic_pruning_filters.cpp modules/query/execution/src/file_source_scan_exec.cpp modules/query/execution/src/objects.cpp modules/query/execution/src/bucketing/coalesce_buckets_in_join.cpp modules/query/execution/src/bucketing/disable_unnecessary_bucketed_scan.cpp modules/query/execution/src/adaptive/adjust_shuffle_exchange_position.cpp modules/query/execution/src/datasources/v2/batch_scan_exec.cpp modules/query/execution/src/datasources/v2/data_source_v2_strategy.cpp modules/query/execution/src/datasources/v2/v2_scan_relation_push_down.cpp modules/query/execution/src/native_preparations.cpp modules/query/execution/src/experimental_methods.cpp modules/query/execution/src/spark_optimizer.cpp modules/query/execution/src/range_exec.cpp modules/query/execution/src/empty_relation_exec.cpp modules/query/execution/src/local_table_scan_exec.cpp modules/query/execution/src/window/window_exec.cpp modules/query/execution/src/window/window_group_limit_exec.cpp modules/query/execution/src/remove_redundant_window_group_limits.cpp modules/query/execution/src/limit.cpp modules/query/execution/src/insert_sort_for_limit_and_offset.cpp modules/query/execution/src/reused_subquery_exec.cpp modules/query/execution/src/subquery_adaptive_broadcast_exec.cpp modules/query/execution/src/in_subquery_exec.cpp modules/query/execution/src/reuse/reuse_exchange_and_subquery.cpp modules/query/execution/src/adaptive/query_stage_exec.cpp modules/query/execution/src/adaptive/broadcast_query_stage_exec.cpp modules/query/execution/src/adaptive/result_query_stage_exec.cpp modules/query/execution/src/adaptive/adaptive_execution_context.cpp modules/query/execution/src/adaptive/adaptive_spark_plan_exec.cpp modules/query/execution/src/adaptive/cost_evaluator.cpp modules/query/execution/src/adaptive/invalid_aqe_plan_exception.cpp modules/query/execution/src/adaptive/stage_materialization_event.cpp modules/query/execution/src/adaptive/stage_materialization_exception.cpp modules/query/execution/src/adaptive/aqe_shuffle_read_exec.cpp modules/query/execution/src/adaptive/shuffle_partitions_util.cpp modules/query/execution/src/adaptive/coalesce_shuffle_partitions.cpp modules/query/execution/src/adaptive/optimize_shuffle_with_local_read.cpp modules/query/execution/src/adaptive/optimize_skew_in_rebalance_partitions.cpp modules/query/execution/src/adaptive/optimize_skewed_join.cpp modules/query/execution/src/adaptive/reuse_adaptive_subquery.cpp modules/query/execution/src/adaptive/materialization_future.cpp modules/query/execution/src/adaptive/logical_query_stage.cpp modules/query/execution/src/adaptive/logical_query_stage_strategy.cpp modules/query/execution/src/adaptive/aqe_propagate_empty_relation.cpp modules/query/execution/src/adaptive/dynamic_join_selection.cpp modules/query/execution/src/adaptive/aqe_optimizer.cpp modules/query/execution/src/adaptive/aqe_utils.cpp modules/query/execution/src/adaptive/validate_spark_plan.cpp modules/query/execution/src/adaptive/adaptive_rules_holder.cpp modules/query/execution/src/remove_redundant_projects.cpp modules/query/execution/src/remove_redundant_sorts.cpp modules/query/execution/src/replace_hash_with_sort_agg.cpp modules/query/execution/src/query_execution.cpp modules/query/execution/src/sql_execution_rdd.cpp modules/query/execution/src/basic_physical_operators.cpp modules/query/execution/src/sort_exec.cpp modules/query/execution/src/expand_exec.cpp modules/query/execution/src/replicate_rows_exec.cpp modules/query/execution/src/joins/full_outer_stage_exec.cpp modules/query/execution/src/spark_strategies.cpp modules/query/execution/src/join_selection.cpp modules/query/execution/src/spark_planner.cpp modules/query/execution/src/spark_plan.cpp modules/query/execution/src/exchange/exchange.cpp modules/query/execution/src/exchange/shuffle_exchange_exec.cpp modules/query/execution/src/exchange/broadcast_exchange_exec.cpp modules/query/execution/src/exchange/ensure_requirements.cpp
  modules/query/execution/src/aggregate/sort_aggregate_exec.cpp modules/query/execution/src/aggregate/hash_aggregate_exec.cpp modules/query/execution/src/aggregate/agg_utils.cpp
  modules/query/execution/src/joins/base_join_exec.cpp modules/query/execution/src/joins/shuffled_join.cpp modules/query/execution/src/joins/sort_merge_join_exec.cpp modules/query/execution/src/joins/shuffled_hash_join_exec.cpp modules/query/execution/src/joins/cartesian_product_exec.cpp modules/query/execution/src/joins/broadcast_nested_loop_join_exec.cpp modules/query/execution/src/joins/broadcast_hash_join_exec.cpp
  modules/query/execution/src/exchange/validate_requirements.cpp)
target_link_libraries(lemo_spark_execution PUBLIC lemo_planning_owner lemo_catalyst_plans lemo_catalyst_optimizer lemo_rdd
  PRIVATE lemo_configuration)
target_include_directories(lemo_spark_execution PUBLIC modules/query/execution/include)
