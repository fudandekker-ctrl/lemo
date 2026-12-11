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
// Fixed Spark 4.0.1 SQLConf companion: typed declarations in source order.
#pragma once
#include "lemo/configuration/config_builder.hpp"
namespace lemo::sql::internal {
class SQLConfModule {
public:
    static const SQLConfModule &get();
    SQLConfModule(const SQLConfModule &) = delete;
    SQLConfModule &operator=(const SQLConfModule &) = delete;
    template<class T> using Entry = std::shared_ptr<lemo::internal::config::ConfigEntry<T>>;
    const Entry<int32_t> analyzer_max_iterations;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<std::string>> optimizer_excluded_rules;
    const Entry<int32_t> optimizer_max_iterations;
    const Entry<int32_t> optimizer_in_set_conversion_threshold;
    const Entry<bool> avoid_collapse_udf_with_expensive_expr;
    const Entry<bool> serializer_nested_schema_pruning_enabled;
    const Entry<bool> arrow_spark_r_enabled;
    const Entry<bool> lazy_set_operator_output;
    const Entry<bool> legacy_array_exists_follows_three_valued_logic;
    const Entry<std::string> map_key_dedup_policy;
    const Entry<bool> legacy_disable_map_key_normalization;
    const Entry<bool> legacy_negative_index_in_array_insert;
    const Entry<bool> chunk_base64_string_enabled;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<bool>> legacy_null_in_empty_list_behavior;
    const Entry<std::string> plan_change_log_level;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<std::string>> plan_change_log_rules;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<std::string>> plan_change_log_batches;
    const Entry<bool> plan_change_validation;
    const Entry<bool> lightweight_plan_change_validation;
    const Entry<bool> case_sensitive_analysis;
    const Entry<std::string> session_local_time_zone;
    const Entry<bool> streaming_optimize_one_row_plan_enabled;
    const Entry<int64_t> shuffle_target_postshuffle_input_size;
    const Entry<bool> replace_except_with_filter;
    const Entry<bool> json_expression_optimization;
    const Entry<bool> csv_expression_optimization;
    const Entry<std::string> column_name_of_corrupt_record;
    const Entry<bool> cbo_enabled;
    const Entry<bool> join_reorder_enabled;
    const Entry<int32_t> join_reorder_dp_threshold;
    const Entry<double> join_reorder_card_weight;
    const Entry<bool> join_reorder_dp_star_filter;
    const Entry<double> star_schema_ft_ratio;
    const Entry<bool> radix_sort_enabled;
    const Entry<bool> exchange_reuse_enabled;
    const Entry<bool> subquery_reuse_enabled;
    const Entry<bool> adaptive_execution_enabled;
    const Entry<bool> adaptive_force_apply;
    const Entry<bool> adaptive_apply_final_stage_shuffle_optimizations;
    const Entry<bool> adaptive_force_optimize_skewed_join;
    const Entry<int64_t> auto_broadcast_join_threshold;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<int64_t>> adaptive_auto_broadcast_join_threshold;
    const Entry<int32_t> runtime_filter_number_threshold;
    const Entry<bool> runtime_filter_bloom_filter_enabled;
    const Entry<int64_t> runtime_filter_creation_side_threshold;
    const Entry<int64_t> runtime_bloom_filter_application_side_scan_size_threshold;
    const Entry<int64_t> runtime_bloom_filter_expected_num_items;
    const Entry<int64_t> runtime_bloom_filter_max_num_items;
    const Entry<int64_t> runtime_bloom_filter_num_bits;
    const Entry<int64_t> runtime_bloom_filter_max_num_bits;
    const Entry<bool> runtime_row_level_operation_group_filter_enabled;
    const Entry<bool> dynamic_partition_pruning_enabled;
    const Entry<bool> dynamic_partition_pruning_use_stats;
    const Entry<double> dynamic_partition_pruning_fallback_filter_ratio;
    const Entry<bool> dynamic_partition_pruning_reuse_broadcast_only;
    const Entry<bool> nested_schema_pruning_enabled;
    const Entry<bool> push_variant_into_scan;
    const Entry<bool> optimizer_metadata_only;
    const Entry<bool> data_source_dont_assert_on_predicate;
    const Entry<bool> metastore_partition_pruning;
    const Entry<int64_t> filesource_partition_file_cache_size;
    const Entry<int64_t> metadata_cache_ttl;
    const Entry<bool> partition_column_type_inference_enabled;
    const Entry<int32_t> parallel_partition_discovery_threshold;
    const Entry<int32_t> parallel_partition_discovery_parallelism;
    const Entry<bool> ignore_data_locality;
    const Entry<std::string> use_list_files_filesystem_list;
    const Entry<bool> ignore_missing_files;
    const Entry<bool> ignore_invalid_partition_paths;
    const Entry<bool> validate_partition_columns;
    const Entry<int64_t> default_size_in_bytes;
    const Entry<double> file_compression_factor;
    const Entry<bool> plan_stats_enabled;
    const Entry<int32_t> max_metadata_string_length;
    const Entry<bool> bucketing_enabled;
    const Entry<bool> auto_bucketed_scan_enabled;
    const Entry<bool> use_compression;
    const Entry<int32_t> column_batch_size;
    const Entry<bool> cache_vectorized_reader_enabled;
    const Entry<bool> in_memory_partition_pruning;
    const Entry<bool> in_memory_table_scan_statistics_enabled;
    const Entry<bool> can_change_cached_plan_output_partitioning;
    const Entry<bool> legacy_bucketed_table_scan_output_ordering;
    const Entry<bool> coalesce_buckets_in_join_enabled;
    const Entry<int32_t> coalesce_buckets_in_join_max_bucket_ratio;
    const Entry<int32_t> default_num_shuffle_partitions;
    const Entry<bool> tvf_allow_multiple_table_arguments_enabled;
    const Entry<bool> allow_star_with_single_table_identifier_in_count;
    const Entry<std::string> hive_case_sensitive_inference_mode;
    const Entry<bool> legacy_inline_cte_in_commands;
    const Entry<std::string> legacy_cte_precedence_policy;
    const Entry<bool> view_schema_binding_enabled;
    const Entry<bool> view_schema_compensation;
    const Entry<bool> v1_identifier_no_catalog;
    const Entry<int32_t> max_nested_view_depth;
    const Entry<bool> use_current_sql_configs_for_view;
    const Entry<bool> assume_ansi_false_if_not_persisted;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<int32_t>> coalesce_partitions_initial_partition_num;
    const Entry<int64_t> max_single_partition_bytes;
    const Entry<bool> require_all_cluster_keys_for_co_partition;
    const Entry<bool> allow_non_empty_location_in_ctas;
    const Entry<bool> allow_collations_in_map_keys;
    const Entry<std::string> file_commit_protocol_class;
    const Entry<bool> manage_filesource_partitions;
    const Entry<std::string> partition_overwrite_mode;
    const Entry<bool> planned_write_enabled;
    const Entry<int32_t> max_concurrent_output_file_writers;
    const Entry<bool> remove_redundant_projects;
    const Entry<bool> remove_redundant_sorts;
    const Entry<bool> replace_hash_with_sort_agg;
    const Entry<bool> ordering_aware_limit_offset;
    const Entry<bool> skew_join_enabled;
    const Entry<double> skew_join_skewed_partition_factor;
    const Entry<int64_t> skew_join_skewed_partition_threshold;
    const Entry<bool> require_all_cluster_keys_for_distribution;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<std::string>> adaptive_custom_cost_evaluator_class;
    const Entry<int64_t> advisory_partition_size_in_bytes;
    const Entry<double> non_empty_partition_ratio_for_broadcast_join;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<std::string>> adaptive_optimizer_excluded_rules;
    const Entry<int64_t> adaptive_max_shuffled_hash_join_local_map_threshold;
    const Entry<bool> coalesce_partitions_enabled;
    const Entry<bool> local_shuffle_reader_enabled;
    const Entry<bool> adaptive_optimize_skews_in_rebalance_partitions_enabled;
    const Entry<double> adaptive_rebalance_partitions_small_partition_factor;
    const Entry<bool> coalesce_partitions_parallelism_first;
    const Entry<int64_t> coalesce_partitions_min_partition_size;
    const std::shared_ptr<lemo::internal::config::OptionalConfigEntry<int32_t>> coalesce_partitions_min_partition_num;
    const Entry<bool> ansi_enabled;
    const Entry<bool> enforce_reserved_keywords;
    const Entry<bool> double_quoted_identifiers;
    const Entry<bool> set_ops_precedence_enforced;
    const Entry<bool> exponent_literal_as_decimal_enabled;
    const Entry<bool> allow_negative_scale_of_decimal_enabled;
    const Entry<bool> legacy_allow_untyped_scala_udfs;
    const Entry<int32_t> max_to_string_fields;
    const Entry<int64_t> max_plan_string_length;
    const Entry<bool> whole_stage_use_id_in_class_name;
    const Entry<int32_t> whole_stage_max_num_fields;
    const Entry<int32_t> broadcast_cleaned_source_threshold;
    const Entry<std::string> timestamp_type;
    const Entry<bool> datetime_java8_api_enabled;
    const Entry<std::string> legacy_time_parser_policy;
    const Entry<bool> char_varchar_as_string;
    const Entry<bool> preserve_char_varchar_type_info;
    const Entry<int32_t> stack_traces_in_dataframe_context;
    const Entry<bool> dataframe_query_context_enabled;
private:
    static lemo::internal::config::ConfigBuilder::Ptr declaration(const std::string &, const std::string &, const std::string &, bool);
    explicit SQLConfModule(std::optional<bool> testing);
};
} // namespace lemo::sql::internal
