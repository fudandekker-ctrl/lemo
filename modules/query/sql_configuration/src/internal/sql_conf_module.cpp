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
// Fixed Spark 4.0.1 SQLConf.scala: API-facing declarations and getters.
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include "lemo/sql/internal/sql_api_conf_helper.hpp"
#include "lemo/configuration/config_helpers.hpp"
#include <cstdlib>
#include <atomic>
#include <limits>
namespace lemo::sql::internal {
namespace {
bool default_ansi() {
    const auto *value = std::getenv("SPARK_ANSI_SQL_MODE");
    return !value || std::string(value) != "false";
}
std::string root_upper(std::string value) {
    for (auto &byte : value) {
        const auto code = static_cast<unsigned char>(byte);
        if (code > 127) throw UnsupportedSQLConfPath("Unicode ROOT uppercase configuration qualification is not ported");
        if (byte >= 'a' && byte <= 'z') byte = static_cast<char>(byte - 'a' + 'A');
    }
    return value;
}
std::string root_lower(std::string value) {
    for (auto &byte : value) {
        if (static_cast<unsigned char>(byte) > 127)
            throw UnsupportedSQLConfPath("Unicode ROOT lowercase configuration qualification is not ported");
        if (byte >= 'A' && byte <= 'Z') byte = static_cast<char>(byte - 'A' + 'a');
    }
    return value;
}
std::shared_ptr<config::ConfigEntry<bool>> validation_default(config::ConfigBuilder::Ptr builder, std::optional<bool> testing) {
    // Source createWithDefault(Utils.isTesting) captures during companion init.
    if (testing) return builder->boolean_conf().create_with_default(*testing);
    // Keep the unknown fact unknown. A later host installation must not
    // silently recapture a different default or poison unrelated declarations.
    return builder->boolean_conf().create_with_default_function([]() -> bool {
        throw UnsupportedSQLConfPath("plan validation default requires testing host at SQLConf module initialization");
    });
}
std::string qualify_timezone(std::string) {
    throw UnsupportedSQLConfPath("native time zone validation/structured TIME_ZONE qualification is not connected");
}
std::string default_timezone() {
    throw UnsupportedSQLConfPath("native default time zone is not connected");
}
}
config::ConfigBuilder::Ptr SQLConfModule::declaration(const std::string &key, const std::string &doc,
    const std::string &version, bool internal) {
    auto builder = SQLConf::build_conf_raw(key);
    builder->doc(doc).version(version);
    if (internal) builder->internal();
    return builder;
}
SQLConfModule::SQLConfModule(std::optional<bool> testing)
    : analyzer_max_iterations(declaration("spark.sql.analyzer.maxIterations", "The max number of iterations the analyzer runs.", "3.0.0", true)->int_conf().create_with_default(100)),
      optimizer_excluded_rules(declaration("spark.sql.optimizer.excludedRules", "Configures a list of rules to be disabled in the optimizer, in which the rules are specified by their rule names and separated by comma. It is not guaranteed that all the rules in this configuration will eventually be excluded, as some rules are necessary for correctness. The optimizer will log the rules that have indeed been excluded.", "2.4.0", false)->string_conf().create_optional()),
      optimizer_max_iterations(declaration("spark.sql.optimizer.maxIterations", "The max number of iterations the optimizer runs.", "2.0.0", true)->int_conf().create_with_default(100)),
      optimizer_in_set_conversion_threshold(declaration("spark.sql.optimizer.inSetConversionThreshold", "The threshold of set size for InSet conversion.", "2.0.0", true)->int_conf().create_with_default(10)),
      avoid_collapse_udf_with_expensive_expr(declaration("spark.sql.optimizer.avoidCollapseUDFWithExpensiveExpr", "Whether to avoid collapsing projections that would duplicate expensive expressions in UDFs.", "4.0.0", false)->boolean_conf().create_with_default(true)),
      serializer_nested_schema_pruning_enabled(declaration("spark.sql.optimizer.serializer.nestedSchemaPruning.enabled", "Prune nested fields from object serialization operator which are unnecessary in satisfying a query. This optimization allows object serializers to avoid executing unnecessary nested expressions.", "3.0.0", true)->boolean_conf().create_with_default(true)),
      arrow_spark_r_enabled(declaration("spark.sql.execution.arrow.sparkr.enabled", "Use Arrow for SparkR columnar transfer descriptions; no native R runtime is enabled.", "3.0.0", false)->boolean_conf().create_with_default(false)),
      lazy_set_operator_output(declaration("spark.sql.lazySetOperatorOutput.enabled", "Cache set-operator output attributes lazily.", "4.0.0", false)->boolean_conf().create_with_default(true)),
      legacy_array_exists_follows_three_valued_logic(declaration("spark.sql.legacy.followThreeValuedLogicInArrayExists", "When true, the ArrayExists will follow the three-valued boolean logic.", "3.0.0", true)->boolean_conf().create_with_default(true)),
      map_key_dedup_policy(declaration("spark.sql.mapKeyDedupPolicy", "Duplicate map key policy for map construction.", "3.0.0", false)->string_conf().transform(root_upper).check_values({"EXCEPTION", "LAST_WIN"}).create_with_default("EXCEPTION")),
      legacy_disable_map_key_normalization(declaration("spark.sql.legacy.disableMapKeyNormalization", "Preserve legacy floating map keys without zero normalization.", "4.0.0", true)->boolean_conf().create_with_default(false)),
      legacy_negative_index_in_array_insert(declaration("spark.sql.legacy.negativeIndexInArrayInsert", "Use zero-based negative insertion indexes; -1 inserts before the last element.", "3.4.2", true)->boolean_conf().create_with_default(false)),
      chunk_base64_string_enabled(declaration("spark.sql.chunkBase64String.enabled", "Whether Base64 strings are chunked into lines of at most 76 characters.", "3.5.2", false)->boolean_conf().create_with_default(true)),
      legacy_null_in_empty_list_behavior(declaration("spark.sql.legacy.nullInEmptyListBehavior", "Restores the legacy NULL result for NULL IN an empty list; when unset defaults to the inverse of ANSI mode.", "3.5.0", true)->boolean_conf().create_optional()),
      plan_change_log_level(declaration("spark.sql.planChangeLog.level", "Configures the log level for logging the change from the original plan to the new plan after a rule or batch is applied. The value can be 'trace', 'debug', 'info', 'warn', or 'error'. The default log level is 'trace'.", "3.1.0", true)->string_conf().transform(root_upper).check_value([](const std::string &value) { return std::set<std::string>{"TRACE", "DEBUG", "INFO", "WARN", "ERROR"}.count(value) != 0; }, "Invalid value for 'spark.sql.planChangeLog.level'. Valid values are 'trace', 'debug', 'info', 'warn' and 'error'.").create_with_default("trace")),
      plan_change_log_rules(declaration("spark.sql.planChangeLog.rules", "Configures a list of rules for logging plan changes, in which the rules are specified by their rule names and separated by comma.", "3.1.0", true)->string_conf().create_optional()),
      plan_change_log_batches(declaration("spark.sql.planChangeLog.batches", "Configures a list of batches for logging plan changes, in which the batches are specified by their batch names and separated by comma.", "3.1.0", true)->string_conf().create_optional()),
      plan_change_validation(validation_default(declaration("spark.sql.planChangeValidation", "If true, Spark will validate all the plan changes made by analyzer/optimizer and other catalyst rules, to make sure every rule returns a valid plan", "3.4.0", true), testing)),
      lightweight_plan_change_validation(declaration("spark.sql.lightweightPlanChangeValidation", "Similar to spark.sql.planChangeValidation, this validates plan changes and runs after every rule, however it is enabled by default and so it should be lightweight.", "4.0.0", true)->boolean_conf().create_with_default(true)),
      case_sensitive_analysis(declaration("spark.sql.caseSensitive", "Whether the query analyzer should be case sensitive or not. Default to case insensitive. It is highly discouraged to turn on case sensitive mode.", "1.4.0", true)->boolean_conf().create_with_default(false)),
      session_local_time_zone(declaration("spark.sql.session.timeZone", "The ID of session local timezone in the format of either region-based zone IDs or zone offsets. Region IDs must have the form 'area/city', such as 'America/Los_Angeles'. Zone offsets must be in the format '(+|-)HH', '(+|-)HH:mm' or '(+|-)HH:mm:ss', e.g '-08', '+01:00' or '-13:33:33'. Also 'UTC' and 'Z' are supported as aliases of '+00:00'. Other short names are not recommended to use because they can be ambiguous.", "2.2.0", false)->string_conf().transform(qualify_timezone).create_with_default_function(default_timezone)),
      streaming_optimize_one_row_plan_enabled(declaration("spark.sql.streaming.optimizeOneRowPlan.enabled", "When true, enable OptimizeOneRowPlan rule for the case where the child is a streaming Dataset. This is a fallback flag to revert the 'incorrect' behavior, hence this configuration must not be used without understanding in depth. Use this only to quickly recover failure in existing query!", "4.0.0", true)->boolean_conf().create_with_default(false)),
      shuffle_target_postshuffle_input_size(declaration("spark.sql.adaptive.shuffle.targetPostShuffleInputSize", "(Deprecated since Spark 3.0)", "1.6.0", true)->bytes_conf(lemo::network::util::ByteUnit::BYTE).check_value([](int64_t value) { return value > 0; }, "advisoryPartitionSizeInBytes must be positive").create_with_default_string("64MB")),
      replace_except_with_filter(declaration("spark.sql.optimizer.replaceExceptWithFilter", "Replace eligible same-source EXCEPT with a negated right filter.", "2.3.0", true)->boolean_conf().create_with_default(true)),
      json_expression_optimization(declaration("spark.sql.optimizer.enableJsonExpressionOptimization", "Enable JSON expression simplification and schema pruning.", "3.1.0", true)->boolean_conf().create_with_default(true)),
      csv_expression_optimization(declaration("spark.sql.optimizer.enableCsvExpressionOptimization", "Enable CSV expression schema pruning.", "3.2.0", true)->boolean_conf().create_with_default(true)),
      column_name_of_corrupt_record(declaration("spark.sql.columnNameOfCorruptRecord", "Column name used to retain corrupt JSON and CSV input.", "1.2.0", false)->string_conf().create_with_default("_corrupt_record")),
      cbo_enabled(declaration("spark.sql.cbo.enabled", "Enables CBO for estimation of plan statistics when set true.", "2.2.0", false)->boolean_conf().create_with_default(false)),
      join_reorder_enabled(declaration("spark.sql.cbo.joinReorder.enabled", "Enables join reorder in CBO.", "2.2.0", false)->boolean_conf().create_with_default(false)),
      join_reorder_dp_threshold(declaration("spark.sql.cbo.joinReorder.dp.threshold", "The maximum number of joined nodes allowed in the dynamic programming algorithm.", "2.2.0", false)->int_conf().check_value([](int32_t number) { return number > 0; }, "The maximum number must be a positive integer.").create_with_default(12)),
      join_reorder_card_weight(declaration("spark.sql.cbo.joinReorder.card.weight", "The weight of the ratio of cardinalities (number of rows) in the cost comparison function. The ratio of sizes in bytes has weight 1 - this value. The weighted geometric mean of these ratios is used to decide which of the candidate plans will be chosen by the CBO.", "2.2.0", true)->double_conf().check_value([](double weight) { return weight >= 0 && weight <= 1; }, "The weight value must be in [0, 1].").create_with_default(0.7)),
      join_reorder_dp_star_filter(declaration("spark.sql.cbo.joinReorder.dp.star.filter", "Applies star-join filter heuristics to cost based join enumeration.", "2.2.0", false)->boolean_conf().create_with_default(false)),
      star_schema_ft_ratio(declaration("spark.sql.cbo.starJoinFTRatio", "Specifies the upper limit of the ratio between the largest fact tables for a star join to be considered. ", "2.2.0", true)->double_conf().create_with_default(0.9)),
      radix_sort_enabled(declaration("spark.sql.sort.enableRadixSort", "When true, enable use of radix sort when possible. Radix sort is much faster but requires additional memory to be reserved up-front. The memory overhead may be significant when sorting very small rows (up to 50% more in this case).", "2.0.0", true)->boolean_conf().create_with_default(true)),
      exchange_reuse_enabled(declaration("spark.sql.exchange.reuse", "When true, the planner will try to find out duplicated exchanges and re-use them.", "2.0.0", true)->boolean_conf().create_with_default(true)),
      subquery_reuse_enabled(declaration("spark.sql.execution.reuseSubquery", "When true, the planner will try to find out duplicated subqueries and re-use them.", "3.0.0", true)->boolean_conf().create_with_default(true)),
      adaptive_execution_enabled(declaration("spark.sql.adaptive.enabled", "When true, enable adaptive query execution, which re-optimizes the query plan in the middle of query execution, based on accurate runtime statistics.", "1.6.0", false)->boolean_conf().create_with_default(true)),
      adaptive_force_apply(declaration("spark.sql.adaptive.forceApply", "Force adaptive query execution for all supported queries, including those without exchanges or subqueries.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      adaptive_apply_final_stage_shuffle_optimizations(declaration("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "Whether adaptive query execution applies shuffle coalescing and local shuffle read optimization for the final query stage.", "3.4.2", true)->boolean_conf().create_with_default(true)),
      adaptive_force_optimize_skewed_join(declaration("spark.sql.adaptive.forceOptimizeSkewedJoin", "When true, force enable OptimizeSkewedJoin even if it introduces extra shuffle.", "3.3.0", false)->boolean_conf().create_with_default(false)),
      auto_broadcast_join_threshold(declaration("spark.sql.autoBroadcastJoinThreshold", "Maximum table bytes eligible for broadcast during join planning; -1 disables broadcasting.", "1.1.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default_string("10MB")),
      adaptive_auto_broadcast_join_threshold(declaration("spark.sql.adaptive.autoBroadcastJoinThreshold", "Adaptive broadcast byte threshold; if unset, use spark.sql.autoBroadcastJoinThreshold.", "3.2.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_optional()),
      runtime_filter_number_threshold(declaration("spark.sql.optimizer.runtimeFilter.number.threshold", "Maximum number of injected non-DPP runtime filters for one query.", "3.3.0", false)->int_conf().check_value([](int32_t value) { return value >= 0; }, "The threshold should be >= 0").create_with_default(10)),
      runtime_filter_bloom_filter_enabled(declaration("spark.sql.optimizer.runtime.bloomFilter.enabled", "Insert a runtime Bloom filter when a shuffle-join side has a selective predicate.", "3.3.0", false)->boolean_conf().create_with_default(true)),
      runtime_filter_creation_side_threshold(declaration("spark.sql.optimizer.runtime.bloomFilter.creationSideThreshold", "Maximum estimated bytes of the runtime Bloom filter creation plan.", "3.3.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default_string("10MB")),
      runtime_bloom_filter_application_side_scan_size_threshold(declaration("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold", "Minimum application-side scan bytes eligible for a runtime Bloom filter.", "3.3.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default_string("10GB")),
      runtime_bloom_filter_expected_num_items(declaration("spark.sql.optimizer.runtime.bloomFilter.expectedNumItems", "Default expected number of runtime Bloom filter items.", "3.3.0", false)->long_conf().create_with_default(1000000)),
      runtime_bloom_filter_max_num_items(declaration("spark.sql.optimizer.runtime.bloomFilter.maxNumItems", "Maximum expected number of runtime Bloom filter items.", "3.3.0", false)->long_conf().create_with_default(4000000)),
      runtime_bloom_filter_num_bits(declaration("spark.sql.optimizer.runtime.bloomFilter.numBits", "Default runtime Bloom filter bit count.", "3.3.0", false)->long_conf().create_with_default(8388608)),
      runtime_bloom_filter_max_num_bits(declaration("spark.sql.optimizer.runtime.bloomFilter.maxNumBits", "Maximum runtime Bloom filter bit count.", "3.3.0", false)->long_conf().create_with_default(67108864)),
      runtime_row_level_operation_group_filter_enabled(declaration("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled", "Enable runtime group filtering for group-based row-level operations using matching records to discard groups that do not need rewriting.", "3.4.0", false)->boolean_conf().create_with_default(true)),
      dynamic_partition_pruning_enabled(declaration("spark.sql.optimizer.dynamicPartitionPruning.enabled", "Generate partition pruning predicates when partition columns are join keys.", "3.0.0", false)->boolean_conf().create_with_default(true)),
      dynamic_partition_pruning_use_stats(declaration("spark.sql.optimizer.dynamicPartitionPruning.useStats", "Use distinct-count statistics to estimate pruning benefit before adding a separate subquery.", "3.0.0", true)->boolean_conf().create_with_default(true)),
      dynamic_partition_pruning_fallback_filter_ratio(declaration("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio", "Fallback retained-data estimate when pruning statistics are unavailable or disabled.", "3.0.0", true)->double_conf().create_with_default(0.5)),
      dynamic_partition_pruning_reuse_broadcast_only(declaration("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly", "Apply dynamic partition pruning only when its broadcast exchange can be reused.", "3.0.0", true)->boolean_conf().create_with_default(true)),
      nested_schema_pruning_enabled(declaration("spark.sql.optimizer.nestedSchemaPruning.enabled", "Prune unneeded nested fields for supporting Parquet and ORC file sources.", "2.4.1", true)->boolean_conf().create_with_default(true)),
      push_variant_into_scan(declaration("spark.sql.variant.pushVariantIntoScan", "Replace variant type in a scan schema with a struct containing requested fields.", "4.0.0", true)->boolean_conf().create_with_default(false)),
      optimizer_metadata_only(declaration("spark.sql.optimizer.metadataOnly", "Enable the deprecated source metadata-only partition query optimization.", "2.1.1", true)->boolean_conf().create_with_default(false)),
      data_source_dont_assert_on_predicate(declaration("spark.sql.dataSource.skipAssertOnPredicatePushdown", "Skip source assertions when an expression cannot be translated to a predicate.", "", true)->boolean_conf().create_with_default(!testing.value_or(false))),
      metastore_partition_pruning(declaration("spark.sql.hive.metastorePartitionPruning", "Push eligible partition predicates to the actual metastore.", "1.5.0", false)->boolean_conf().create_with_default(true)),
      filesource_partition_file_cache_size(declaration("spark.sql.hive.filesourcePartitionFileCacheSize", "Shared file-status cache capacity in bytes for managed file-source partitions.", "2.1.1", false)->long_conf().create_with_default(250LL * 1024 * 1024)),
      metadata_cache_ttl(SQLConf::build_static_conf_raw("spark.sql.metadataCacheTTLSeconds")->doc("Metadata cache time to live in seconds; non-positive values disable expiry.").version("3.1.0").time_conf(lemo::util::TimeUnit::SECONDS).create_with_default(-1)),
      partition_column_type_inference_enabled(declaration("spark.sql.sources.partitionColumnTypeInference.enabled", "Infer partition column types during partition discovery.", "1.5.0", false)->boolean_conf().create_with_default(true)),
      parallel_partition_discovery_threshold(declaration("spark.sql.sources.parallelPartitionDiscovery.threshold", "Maximum root paths listed at the driver before source parallel listing.", "1.5.0", false)->int_conf().check_value([](int32_t value) { return value >= 0; }, "The maximum number of paths allowed for listing files at driver side must not be negative").create_with_default(32)),
      parallel_partition_discovery_parallelism(declaration("spark.sql.sources.parallelPartitionDiscovery.parallelism", "Maximum source parallelism for recursive file listing.", "2.1.1", true)->int_conf().create_with_default(10000)),
      ignore_data_locality(declaration("spark.sql.sources.ignoreDataLocality", "Do not fetch file block locations during listing.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      use_list_files_filesystem_list(declaration("spark.sql.sources.useListFilesFileSystemList", "Comma-separated filesystem schemes using listFiles for a single root.", "4.0.0", true)->string_conf().transform(root_lower).create_with_default("s3a")),
      ignore_missing_files(declaration("spark.sql.files.ignoreMissingFiles", "Continue file-based reads when files are missing, retaining contents already read.", "2.3.0", false)->boolean_conf().create_with_default(false)),
      ignore_invalid_partition_paths(declaration("spark.sql.files.ignoreInvalidPartitionPaths", "Ignore invalid partition directories that do not match column=value.", "4.0.0", false)->boolean_conf().create_with_default(false)),
      validate_partition_columns(declaration("spark.sql.sources.validatePartitionColumns", "Validate partition constants against the supplied schema; otherwise invalid casts become NULL.", "3.0.0", true)->boolean_conf().create_with_default(true)),
      default_size_in_bytes(declaration("spark.sql.defaultSizeInBytes", "Conservative default table size used when query planning has no table size statistics.", "1.1.0", true)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default(std::numeric_limits<int64_t>::max())),
      file_compression_factor(declaration("spark.sql.sources.fileCompressionFactor", "Multiply file sizes by this factor when estimating the output size of a table scan.", "2.3.1", true)->double_conf().check_value([](double value) { return value > 0; }, "the value of fileCompressionFactor must be greater than 0").create_with_default(1.0)),
      plan_stats_enabled(declaration("spark.sql.cbo.planStats.enabled", "Fetch row counts and column statistics from the catalog.", "3.0.0", false)->boolean_conf().create_with_default(false)),
      max_metadata_string_length(declaration("spark.sql.maxMetadataStringLength", "Maximum display length of a metadata string.", "3.1.0", false)->int_conf().check_value([](int32_t value) { return value > 3; }, "This value must be bigger than 3.").create_with_default(100)),
      bucketing_enabled(declaration("spark.sql.sources.bucketing.enabled", "Use bucket metadata for eligible file scans.", "2.0.0", false)->boolean_conf().create_with_default(true)),
      auto_bucketed_scan_enabled(declaration("spark.sql.sources.bucketing.autoBucketedScan.enabled", "Disable bucketed scans when their partitioning is unnecessary.", "3.1.0", false)->boolean_conf().create_with_default(true)),
      use_compression(declaration("spark.sql.inMemoryColumnarStorage.compressed", "Select compression for cached columns from their statistics.", "1.0.1", false)->boolean_conf().create_with_default(true)),
      column_batch_size(declaration("spark.sql.inMemoryColumnarStorage.batchSize", "Controls columnar cache batch size; larger batches can improve compression and memory utilization but risk OOM.", "1.1.1", false)->int_conf().create_with_default(10000)),
      cache_vectorized_reader_enabled(declaration("spark.sql.inMemoryColumnarStorage.enableVectorizedReader", "Enables vectorized readers for columnar caching.", "2.3.1", false)->boolean_conf().create_with_default(true)),
      in_memory_partition_pruning(declaration("spark.sql.inMemoryColumnarStorage.partitionPruning", "Enables partition pruning for in-memory columnar tables.", "1.2.0", true)->boolean_conf().create_with_default(true)),
      in_memory_table_scan_statistics_enabled(declaration("spark.sql.inMemoryTableScanStatistics.enable", "Enables in-memory table scan accumulators.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      can_change_cached_plan_output_partitioning(declaration("spark.sql.optimizer.canChangeCachedPlanOutputPartitioning", "Allows cache planning optimizations that change output partitioning, possibly requiring another shuffle when reading the cache.", "3.2.0", true)->boolean_conf().create_with_default(false)),
      legacy_bucketed_table_scan_output_ordering(declaration("spark.sql.legacy.bucketedTableScan.outputOrdering", "Derive legacy scan ordering from sorted single-file buckets.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      coalesce_buckets_in_join_enabled(declaration("spark.sql.bucketing.coalesceBucketsInJoin.enabled", "Coalesce compatible bucket counts before join distribution preparation.", "3.1.0", false)->boolean_conf().create_with_default(false)),
      coalesce_buckets_in_join_max_bucket_ratio(declaration("spark.sql.bucketing.coalesceBucketsInJoin.maxBucketRatio", "Maximum ratio between join bucket counts eligible for coalescing.", "3.1.0", false)->int_conf().check_value([](int32_t value) { return value > 0; }, "must be positive").create_with_default(4)),
      default_num_shuffle_partitions(declaration("spark.sql.shuffle.partitions", "Default number of partitions for joins and aggregations.", "1.1.0", false)->int_conf().check_value([](int32_t value) { return value > 0; }, "must be positive").create_with_default(200)),
      tvf_allow_multiple_table_arguments_enabled(declaration("spark.sql.tvf.allowMultipleTableArguments.enabled", "Allow multiple table arguments, receiving their cartesian product.", "3.5.0", false)->boolean_conf().create_with_default(false)),
      allow_star_with_single_table_identifier_in_count(declaration("spark.sql.legacy.allowStarWithSingleTableIdentifierInCount", "Allow count(table.*) expansion.", "3.2", true)->boolean_conf().create_with_default(false)),
      hive_case_sensitive_inference_mode(declaration("spark.sql.hive.caseSensitiveInferenceMode", "Action for case-sensitive Hive schema inference.", "2.1.1", true)->string_conf().transform(root_upper).check_values({"INFER_AND_SAVE", "INFER_ONLY", "NEVER_INFER"}).create_with_default("NEVER_INFER")),
      legacy_inline_cte_in_commands(declaration("spark.sql.legacy.inlineCTEInCommands", "Always inline CTEs in commands under legacy semantics.", "4.0.0", true)->boolean_conf().create_with_default(false)),
      legacy_cte_precedence_policy(declaration("spark.sql.legacy.ctePrecedencePolicy", "Precedence of nested CTE definitions.", "3.0.0", true)->string_conf().transform(root_upper).check_values({"LEGACY", "EXCEPTION", "CORRECTED"}).create_with_default("CORRECTED")),
      view_schema_binding_enabled(declaration("spark.sql.legacy.viewSchemaBindingMode", "Enable view schema binding modes.", "4.0.0", true)->boolean_conf().create_with_default(true)),
      view_schema_compensation(declaration("spark.sql.legacy.viewSchemaCompensation", "Allow compensation casts for legacy view schemas.", "4.0.0", true)->boolean_conf().create_with_default(true)),
      v1_identifier_no_catalog(declaration("spark.sql.legacy.v1IdentifierNoCatalog", "Omit the catalog from V1 identifiers in command output.", "3.4.0", true)->boolean_conf().create_with_default(false)),
      max_nested_view_depth(declaration("spark.sql.view.maxNestedViewDepth", "Maximum nested view resolution depth.", "2.2.0", true)->int_conf().check_value([](int32_t value) { return value > 0; }, "must be positive").create_with_default(100)),
      use_current_sql_configs_for_view(declaration("spark.sql.legacy.useCurrentConfigsForView", "Use active session settings for permanent views instead of captured settings.", "3.1.0", true)->boolean_conf().create_with_default(false)),
      assume_ansi_false_if_not_persisted(declaration("spark.sql.assumeAnsiFalseIfNotPersisted.enabled", "Assume ANSI is false when not persisted for views or SQL routines.", "4.0.1", true)->boolean_conf().create_with_default(true)),
      coalesce_partitions_initial_partition_num(declaration("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "Initial shuffle partition count when AQE partition coalescing is enabled.", "3.0.0", false)->int_conf().check_value([](int32_t value) { return value > 0; }, "must be positive").create_optional()),
      max_single_partition_bytes(declaration("spark.sql.maxSinglePartitionBytes", "Maximum single-partition bytes before introducing shuffle for parallelism.", "3.4.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default_string("128m")),
      require_all_cluster_keys_for_co_partition(declaration("spark.sql.requireAllClusterKeysForCoPartition", "Require all clustering keys when proving children are co-partitioned.", "3.3.0", true)->boolean_conf().create_with_default(true)),
      allow_non_empty_location_in_ctas(declaration("spark.sql.legacy.allowNonEmptyLocationInCTAS", "When false, CTAS with LOCATION throws an analysis exception if the location is not empty.", "3.2.0", true)->boolean_conf().create_with_default(false)),
      allow_collations_in_map_keys(declaration("spark.sql.collation.allowInMapKeys", "Allow non-UTF8_BINARY collated strings in map keys.", "4.0.0", false)->boolean_conf().create_with_default(false)),
      file_commit_protocol_class(declaration("spark.sql.sources.commitProtocolClass", "File commit protocol implementation identity; the native factory validates the registered protocol before use.", "2.1.1", true)->string_conf().create_with_default("org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol")),
      manage_filesource_partitions(declaration("spark.sql.hive.manageFilesourcePartitions", "Enable catalog partition management for file source tables.", "2.1.1", false)->boolean_conf().create_with_default(true)),
      partition_overwrite_mode(declaration("spark.sql.sources.partitionOverwriteMode", "Static overwrite deletes matching partitions first; dynamic overwrite replaces only partitions with actual written data. The output option takes precedence.", "2.3.0", false)->string_conf().transform(root_upper).check_values({"STATIC", "DYNAMIC"}).create_with_default("STATIC")),
      planned_write_enabled(declaration("spark.sql.optimizer.plannedWrite.enabled", "Add logical sorting to V1 writes when needed, avoiding FileFormatWriter physical sorting.", "3.4.0", true)->boolean_conf().create_with_default(true)),
      max_concurrent_output_file_writers(declaration("spark.sql.maxConcurrentOutputFileWriters", "Maximum concurrent output writers; reaching the limit sorts remaining output before writing.", "3.2.0", true)->int_conf().create_with_default(0)),
      remove_redundant_projects(declaration("spark.sql.execution.removeRedundantProjects", "Remove redundant physical Project operators.", "3.1.0", true)->boolean_conf().create_with_default(true)),
      remove_redundant_sorts(declaration("spark.sql.execution.removeRedundantSorts", "Remove physical Sort operators whose requirements are already satisfied.", "2.4.8", true)->boolean_conf().create_with_default(true)),
      replace_hash_with_sort_agg(declaration("spark.sql.execution.replaceHashWithSortAgg", "Replace eligible hash aggregates with sort aggregates.", "3.3.0", true)->boolean_conf().create_with_default(false)),
      ordering_aware_limit_offset(declaration("spark.sql.orderingAwareLimitOffset", "Preserve required ordering for Limit and Offset.", "4.0.0", true)->boolean_conf().create_with_default(true)),
      skew_join_enabled(declaration("spark.sql.adaptive.skewJoin.enabled", "When AQE is enabled, handle skew in sort-merge and shuffled hash joins by splitting and replicating skewed partitions.", "3.0.0", false)->boolean_conf().create_with_default(true)),
      skew_join_skewed_partition_factor(declaration("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "A skewed partition must exceed both this factor times the median partition size and the skewed partition byte threshold.", "3.0.0", false)->double_conf().check_value([](double value) { return value >= 0; }, "The skew factor cannot be negative.").create_with_default(5.0)),
      skew_join_skewed_partition_threshold(declaration("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "A skewed partition must exceed this byte threshold and the median partition size times skewedPartitionFactor.", "3.0.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default_string("256MB")),
      require_all_cluster_keys_for_distribution(declaration("spark.sql.requireAllClusterKeysForDistribution", "When true, clustered distribution requires all clustering keys in the same order to avoid eliminating a shuffle using a subset of keys.", "3.3.0", true)->boolean_conf().create_with_default(false)),
      adaptive_custom_cost_evaluator_class(declaration("spark.sql.adaptive.customCostEvaluatorClass", "The custom cost evaluator class to be used for adaptive execution. If not set, Spark uses SimpleCostEvaluator.", "3.2.0", false)->string_conf().create_optional()),
      advisory_partition_size_in_bytes(declaration("spark.sql.adaptive.advisoryPartitionSizeInBytes", "The advisory size in bytes of the shuffle partition during adaptive optimization (when spark.sql.adaptive.enabled is true). It takes effect when Spark coalesces small shuffle partitions or splits skewed shuffle partition.", "3.0.0", false)->fallback_conf(shuffle_target_postshuffle_input_size)),
      non_empty_partition_ratio_for_broadcast_join(declaration("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin", "The relation with a non-empty partition ratio lower than this config will not be considered as the build side of a broadcast-hash join in adaptive execution regardless of its size. This configuration only has an effect when spark.sql.adaptive.enabled is true.", "3.0.0", true)->double_conf().check_value([](double value) { return value >= 0; }, "The non-empty partition ratio must be positive number.").create_with_default(0.2)),
      adaptive_optimizer_excluded_rules(declaration("spark.sql.adaptive.optimizer.excludedRules", "Configures a list of rules to be disabled in the adaptive optimizer, specified by rule name and separated by comma. The optimizer logs the rules that have indeed been excluded.", "3.1.0", false)->string_conf().create_optional()),
      adaptive_max_shuffled_hash_join_local_map_threshold(declaration("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "Maximum size in bytes per partition for building a local hash map. If not smaller than the advisory partition size and all partitions fit, prefer shuffled hash join regardless of preferSortMergeJoin.", "3.2.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).create_with_default(0)),
      coalesce_partitions_enabled(declaration("spark.sql.adaptive.coalescePartitions.enabled", "When true and spark.sql.adaptive.enabled is true, Spark will coalesce contiguous shuffle partitions according to the target size to avoid too many small tasks.", "3.0.0", false)->boolean_conf().create_with_default(true)),
      local_shuffle_reader_enabled(declaration("spark.sql.adaptive.localShuffleReader.enabled", "When true and spark.sql.adaptive.enabled is true, use local shuffle reader when shuffle partitioning is not needed, for example after converting sort-merge join to broadcast-hash join.", "3.0.0", false)->boolean_conf().create_with_default(true)),
      adaptive_optimize_skews_in_rebalance_partitions_enabled(declaration("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled", "Optimize skewed shuffle partitions in RebalancePartitions using advisory partition size when AQE is enabled.", "3.2.0", false)->boolean_conf().create_with_default(true)),
      adaptive_rebalance_partitions_small_partition_factor(declaration("spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor", "Merge a partition during splitting when its size is smaller than this factor times the advisory partition size.", "3.3.0", false)->double_conf().check_value([](double value) { return value > 0 && value < 1; }, "the factor must be in (0, 1)").create_with_default(0.2)),
      coalesce_partitions_parallelism_first(declaration("spark.sql.adaptive.coalescePartitions.parallelismFirst", "When true, adapt the coalesced target size according to default cluster parallelism while respecting the minimum partition size.", "3.2.0", false)->boolean_conf().create_with_default(true)),
      coalesce_partitions_min_partition_size(declaration("spark.sql.adaptive.coalescePartitions.minPartitionSize", "The minimum size of shuffle partitions after coalescing. This is useful when the adaptively calculated target size is too small during partition coalescing.", "3.2.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).check_value([](int64_t value) { return value > 0; }, "minPartitionSize must be positive").create_with_default_string("1MB")),
      coalesce_partitions_min_partition_num(declaration("spark.sql.adaptive.coalescePartitions.minPartitionNum", "(deprecated) Suggested minimum shuffle partitions after coalescing; falls back to Spark cluster default parallelism.", "3.0.0", true)->int_conf().check_value([](int32_t value) { return value > 0; }, "The minimum number of partitions must be positive.").create_optional()),
      ansi_enabled(declaration("spark.sql.ansi.enabled", "When true, Spark SQL uses an ANSI compliant dialect instead of being Hive compliant. For example, Spark will throw an exception at runtime instead of returning null results when the inputs to a SQL operator/function are invalid. For full details of this dialect, you can find them in the section \"ANSI Compliance\" of Spark's documentation. Some ANSI dialect features may be not from the ANSI SQL standard directly, but their behaviors align with ANSI SQL's style", "3.0.0", false)->boolean_conf().create_with_default(default_ansi())),
      enforce_reserved_keywords(declaration("spark.sql.ansi.enforceReservedKeywords", "When true and 'spark.sql.ansi.enabled' is true, the Spark SQL parser enforces the ANSI reserved keywords and forbids SQL queries that use reserved keywords as alias names and/or identifiers for table, view, function, etc.", "3.3.0", false)->boolean_conf().create_with_default(false)),
      double_quoted_identifiers(declaration("spark.sql.ansi.doubleQuotedIdentifiers", "When true and 'spark.sql.ansi.enabled' is true, Spark SQL reads literals enclosed in double quoted (\") as identifiers. When false they are read as string literals.", "3.4.0", false)->boolean_conf().create_with_default(false)),
      set_ops_precedence_enforced(declaration("spark.sql.legacy.setopsPrecedence.enabled", "When set to true and the order of evaluation is not specified by parentheses, the set operations are performed from left to right as they appear in the query. When set to false and order of evaluation is not specified by parentheses, INTERSECT operations are performed before any UNION, EXCEPT and MINUS operations.", "2.4.0", true)->boolean_conf().create_with_default(false)),
      exponent_literal_as_decimal_enabled(declaration("spark.sql.legacy.exponentLiteralAsDecimal.enabled", "When set to true, a literal with an exponent (e.g. 1E-30) would be parsed as Decimal rather than Double.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      allow_negative_scale_of_decimal_enabled(declaration("spark.sql.legacy.allowNegativeScaleOfDecimal", "When set to true, negative scale of Decimal type is allowed. For example, the type of number 1E10BD under legacy mode is DecimalType(2, -9), but is Decimal(11, 0) in non legacy mode.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      legacy_allow_untyped_scala_udfs(declaration("spark.sql.legacy.allowUntypedScalaUDF", "When set to true, user is allowed to use org.apache.spark.sql.functions. udf(f: AnyRef, dataType: DataType). Otherwise, an exception will be thrown at runtime.", "3.0.0", true)->boolean_conf().create_with_default(false)),
      max_to_string_fields(declaration("spark.sql.debug.maxToStringFields", "Maximum number of fields of sequence-like entries can be converted to strings in debug output. Any elements beyond the limit will be dropped and replaced by a  \"... N more fields\" placeholder.", "3.0.0", false)->int_conf().create_with_default(25)),
      max_plan_string_length(declaration("spark.sql.maxPlanStringLength", "Maximum number of characters to output for a plan string; lower limits bound diagnostic memory.", "3.0.0", false)->bytes_conf(lemo::network::util::ByteUnit::BYTE).check_value([](int64_t value) { return value >= 0 && value <= int64_t(INT32_MAX) - 15; }, "Invalid value for 'spark.sql.maxPlanStringLength'. Length must be nonnegative and no longer than the maximum array size.").create_with_default_string("2147483632")),
      whole_stage_use_id_in_class_name(declaration("spark.sql.codegen.useIdInClassName", "Embed the whole-stage codegen stage ID in generated class names.", "2.3.1", true)->boolean_conf().create_with_default(true)),
      whole_stage_max_num_fields(declaration("spark.sql.codegen.maxFields", "Maximum number of fields, including nested fields, supported by whole-stage codegen.", "2.0.0", true)->int_conf().create_with_default(100)),
      broadcast_cleaned_source_threshold(declaration("spark.sql.codegen.broadcastCleanedSourceThreshold", "Broadcast generated code only above this string-length threshold; negative values disable it.", "4.0.0", true)->int_conf().create_with_default(-1)),
      timestamp_type(declaration("spark.sql.timestampType", "Configures the default timestamp type of Spark SQL, including SQL DDL, Cast clause, type literal and the schema inference of data sources. Setting the configuration as TIMESTAMP_NTZ will use TIMESTAMP WITHOUT TIME ZONE as the default type while putting it as TIMESTAMP_LTZ will use TIMESTAMP WITH LOCAL TIME ZONE. Before the 3.4.0 release, Spark only supports the TIMESTAMP WITH LOCAL TIME ZONE type.", "3.4.0", false)->string_conf().transform(root_upper).check_values({"TIMESTAMP_LTZ", "TIMESTAMP_NTZ"}).create_with_default("TIMESTAMP_LTZ")),
      datetime_java8_api_enabled(declaration("spark.sql.datetime.java8API.enabled", "If the configuration property is set to true, java.time.Instant and java.time.LocalDate classes of Java 8 API are used as external types for Catalyst's TimestampType and DateType. If it is set to false, java.sql.Timestamp and java.sql.Date are used for the same purpose.", "3.0.0", false)->boolean_conf().create_with_default(false)),
      legacy_time_parser_policy(declaration("spark.sql.legacy.timeParserPolicy", "When LEGACY, java.text.SimpleDateFormat is used for formatting and parsing dates/timestamps in a locale-sensitive manner, which is the approach before Spark 3.0. When set to CORRECTED, classes from java.time.* packages are used for the same purpose. When set to EXCEPTION, RuntimeException is thrown when we will get different results. The default is CORRECTED.", "3.0.0", true)->string_conf().transform(root_upper).check_values({"EXCEPTION", "LEGACY", "CORRECTED"}).create_with_default("CORRECTED")),
      char_varchar_as_string(declaration("spark.sql.legacy.charVarcharAsString", "When true, Spark treats CHAR/VARCHAR type the same as STRING type, which is the behavior of Spark 3.0 and earlier. This means no length check for CHAR/VARCHAR type and no padding for CHAR type when writing data to the table.", "3.1.0", true)->boolean_conf().create_with_default(false)),
      preserve_char_varchar_type_info(declaration("spark.sql.preserveCharVarcharTypeInfo", "When true, Spark does not replace CHAR/VARCHAR types the STRING type, which is the default behavior of Spark 3.0 and earlier versions. This means the length checks for CHAR/VARCHAR types is enforced and CHAR type is also properly padded.", "4.0.0", false)->boolean_conf().create_with_default(false)),
      stack_traces_in_dataframe_context(declaration("spark.sql.stackTracesInDataFrameContext", "The number of non-Spark stack traces in the captured DataFrame query context.", "4.0.0", false)->int_conf().check_value([](int32_t value) { return value > 0; }, "The number of stack traces in the DataFrame context must be positive.").create_with_default(1)),
      dataframe_query_context_enabled(declaration("spark.sql.dataFrameQueryContext.enabled", "Enable the DataFrame query context. This feature is enabled by default, but has a non-trivial performance overhead because of the stack trace collection.", "4.0.0", true)->boolean_conf().create_with_default(true)) {}
const SQLConfModule &SQLConfModule::get() {
    // A failed companion load is permanent, including already registered prefix fields.
    struct State {
        std::unique_ptr<SQLConfModule> value;
        std::exception_ptr error;
        std::shared_ptr<const SqlApiConfHelper::Getter> retired_getter;
    };
    static auto state = [] {
        // A captured native object's destructor can reenter API.get. Keep the
        // replaced getter alive until the C++ module initialization guard exits.
        auto retired = SqlApiConfHelper::get_conf_getter();
        try {
            SqlApiConfHelper::set_conf_getter([] { return SQLConf::get(); });
            return State{std::unique_ptr<SQLConfModule>(new SQLConfModule(SQLConf::testing_mode())), {}, std::move(retired)};
        } catch (...) { return State{nullptr, std::current_exception(), std::move(retired)}; }
    }();
    auto retired = std::atomic_exchange(&state.retired_getter, std::shared_ptr<const SqlApiConfHelper::Getter>{});
    if (state.error) std::rethrow_exception(state.error);
    return *state.value;
}
bool SQLConf::replace_except_with_filter() const { return get_conf(*SQLConfModule::get().replace_except_with_filter); }
bool SQLConf::json_expression_optimization() const { return get_conf(*SQLConfModule::get().json_expression_optimization); }
bool SQLConf::csv_expression_optimization() const { return get_conf(*SQLConfModule::get().csv_expression_optimization); }
std::string SQLConf::column_name_of_corrupt_record() const { return get_conf(*SQLConfModule::get().column_name_of_corrupt_record); }
bool SQLConf::cbo_enabled() const { return get_conf(*SQLConfModule::get().cbo_enabled); }
bool SQLConf::join_reorder_enabled() const { return get_conf(*SQLConfModule::get().join_reorder_enabled); }
int32_t SQLConf::join_reorder_dp_threshold() const { return get_conf(*SQLConfModule::get().join_reorder_dp_threshold); }
double SQLConf::join_reorder_card_weight() const { return get_conf(*SQLConfModule::get().join_reorder_card_weight); }
bool SQLConf::join_reorder_dp_star_filter() const { return get_conf(*SQLConfModule::get().join_reorder_dp_star_filter); }
double SQLConf::star_schema_ft_ratio() const { return get_conf(*SQLConfModule::get().star_schema_ft_ratio); }
bool SQLConf::arrow_spark_r_enabled() const { return get_conf(*SQLConfModule::get().arrow_spark_r_enabled); }
bool SQLConf::lazy_set_operator_output() const { return get_conf(*SQLConfModule::get().lazy_set_operator_output); }
bool SQLConf::enable_radix_sort() const { return get_conf(*SQLConfModule::get().radix_sort_enabled); }
bool SQLConf::exchange_reuse_enabled() const { return get_conf(*SQLConfModule::get().exchange_reuse_enabled); }
bool SQLConf::subquery_reuse_enabled() const { return get_conf(*SQLConfModule::get().subquery_reuse_enabled); }
bool SQLConf::adaptive_execution_enabled() const { return get_conf(*SQLConfModule::get().adaptive_execution_enabled); }
bool SQLConf::adaptive_force_apply() const { return get_conf(*SQLConfModule::get().adaptive_force_apply); }
bool SQLConf::adaptive_apply_final_stage_shuffle_optimizations() const { return get_conf(*SQLConfModule::get().adaptive_apply_final_stage_shuffle_optimizations); }
bool SQLConf::adaptive_force_optimize_skewed_join() const { return get_conf(*SQLConfModule::get().adaptive_force_optimize_skewed_join); }
int64_t SQLConf::auto_broadcast_join_threshold() const { return get_conf(*SQLConfModule::get().auto_broadcast_join_threshold); }
std::optional<int64_t> SQLConf::adaptive_auto_broadcast_join_threshold() const { return get_conf(*SQLConfModule::get().adaptive_auto_broadcast_join_threshold); }
int32_t SQLConf::runtime_filter_number_threshold() const { return get_conf(*SQLConfModule::get().runtime_filter_number_threshold); }
bool SQLConf::runtime_filter_bloom_filter_enabled() const { return get_conf(*SQLConfModule::get().runtime_filter_bloom_filter_enabled); }
int64_t SQLConf::runtime_filter_creation_side_threshold() const { return get_conf(*SQLConfModule::get().runtime_filter_creation_side_threshold); }
int64_t SQLConf::runtime_bloom_filter_application_side_scan_size_threshold() const { return get_conf(*SQLConfModule::get().runtime_bloom_filter_application_side_scan_size_threshold); }
int64_t SQLConf::runtime_bloom_filter_expected_num_items() const { return get_conf(*SQLConfModule::get().runtime_bloom_filter_expected_num_items); }
int64_t SQLConf::runtime_bloom_filter_max_num_items() const { return get_conf(*SQLConfModule::get().runtime_bloom_filter_max_num_items); }
int64_t SQLConf::runtime_bloom_filter_num_bits() const { return get_conf(*SQLConfModule::get().runtime_bloom_filter_num_bits); }
int64_t SQLConf::runtime_bloom_filter_max_num_bits() const { return get_conf(*SQLConfModule::get().runtime_bloom_filter_max_num_bits); }
bool SQLConf::runtime_row_level_operation_group_filter_enabled() const { return get_conf(*SQLConfModule::get().runtime_row_level_operation_group_filter_enabled); }
bool SQLConf::dynamic_partition_pruning_enabled() const { return get_conf(*SQLConfModule::get().dynamic_partition_pruning_enabled); }
bool SQLConf::dynamic_partition_pruning_use_stats() const { return get_conf(*SQLConfModule::get().dynamic_partition_pruning_use_stats); }
double SQLConf::dynamic_partition_pruning_fallback_filter_ratio() const { return get_conf(*SQLConfModule::get().dynamic_partition_pruning_fallback_filter_ratio); }
bool SQLConf::dynamic_partition_pruning_reuse_broadcast_only() const { return get_conf(*SQLConfModule::get().dynamic_partition_pruning_reuse_broadcast_only); }
bool SQLConf::nested_schema_pruning_enabled() const { return get_conf(*SQLConfModule::get().nested_schema_pruning_enabled); }
bool SQLConf::push_variant_into_scan() const { return get_conf(*SQLConfModule::get().push_variant_into_scan); }
bool SQLConf::optimizer_metadata_only() const { return get_conf(*SQLConfModule::get().optimizer_metadata_only); }
bool SQLConf::data_source_dont_assert_on_predicate() const { return get_conf(*SQLConfModule::get().data_source_dont_assert_on_predicate); }
bool SQLConf::metastore_partition_pruning() const { return get_conf(*SQLConfModule::get().metastore_partition_pruning); }
int64_t SQLConf::filesource_partition_file_cache_size() const { return get_conf(*SQLConfModule::get().filesource_partition_file_cache_size); }
int64_t SQLConf::metadata_cache_ttl() const { return get_conf(*SQLConfModule::get().metadata_cache_ttl); }
bool SQLConf::partition_column_type_inference_enabled() const { return get_conf(*SQLConfModule::get().partition_column_type_inference_enabled); }
int32_t SQLConf::parallel_partition_discovery_threshold() const { return get_conf(*SQLConfModule::get().parallel_partition_discovery_threshold); }
int32_t SQLConf::parallel_partition_discovery_parallelism() const { return get_conf(*SQLConfModule::get().parallel_partition_discovery_parallelism); }
bool SQLConf::ignore_data_locality() const { return get_conf(*SQLConfModule::get().ignore_data_locality); }
std::string SQLConf::use_list_files_filesystem_list() const { return get_conf(*SQLConfModule::get().use_list_files_filesystem_list); }
bool SQLConf::ignore_missing_files() const { return get_conf(*SQLConfModule::get().ignore_missing_files); }
bool SQLConf::ignore_invalid_partition_paths() const { return get_conf(*SQLConfModule::get().ignore_invalid_partition_paths); }
bool SQLConf::validate_partition_columns() const { return get_conf(*SQLConfModule::get().validate_partition_columns); }
int64_t SQLConf::default_size_in_bytes() const { return get_conf(*SQLConfModule::get().default_size_in_bytes); }
double SQLConf::file_compression_factor() const { return get_conf(*SQLConfModule::get().file_compression_factor); }
bool SQLConf::plan_stats_enabled() const { return get_conf(*SQLConfModule::get().plan_stats_enabled); }
int32_t SQLConf::max_metadata_string_length() const { return get_conf(*SQLConfModule::get().max_metadata_string_length); }
bool SQLConf::bucketing_enabled() const { return get_conf(*SQLConfModule::get().bucketing_enabled); }
bool SQLConf::auto_bucketed_scan_enabled() const { return get_conf(*SQLConfModule::get().auto_bucketed_scan_enabled); }
bool SQLConf::use_compression() const { return get_conf(*SQLConfModule::get().use_compression); }
int32_t SQLConf::column_batch_size() const { return get_conf(*SQLConfModule::get().column_batch_size); }
bool SQLConf::cache_vectorized_reader_enabled() const { return get_conf(*SQLConfModule::get().cache_vectorized_reader_enabled); }
bool SQLConf::in_memory_partition_pruning() const { return get_conf(*SQLConfModule::get().in_memory_partition_pruning); }
bool SQLConf::in_memory_table_scan_statistics_enabled() const { return get_conf(*SQLConfModule::get().in_memory_table_scan_statistics_enabled); }
bool SQLConf::can_change_cached_plan_output_partitioning() const { return get_conf(*SQLConfModule::get().can_change_cached_plan_output_partitioning); }
bool SQLConf::legacy_bucketed_table_scan_output_ordering() const { return get_conf(*SQLConfModule::get().legacy_bucketed_table_scan_output_ordering); }
bool SQLConf::coalesce_buckets_in_join_enabled() const { return get_conf(*SQLConfModule::get().coalesce_buckets_in_join_enabled); }
int32_t SQLConf::coalesce_buckets_in_join_max_bucket_ratio() const { return get_conf(*SQLConfModule::get().coalesce_buckets_in_join_max_bucket_ratio); }
int32_t SQLConf::default_num_shuffle_partitions() const { return get_conf(*SQLConfModule::get().default_num_shuffle_partitions); }
bool SQLConf::tvf_allow_multiple_table_arguments() const { return get_conf(*SQLConfModule::get().tvf_allow_multiple_table_arguments_enabled); }
bool SQLConf::allow_star_with_single_table_identifier_in_count() const { return get_conf(*SQLConfModule::get().allow_star_with_single_table_identifier_in_count); }
std::string SQLConf::hive_case_sensitive_inference_mode() const { return get_conf(*SQLConfModule::get().hive_case_sensitive_inference_mode); }
bool SQLConf::legacy_inline_cte_in_commands() const { return get_conf(*SQLConfModule::get().legacy_inline_cte_in_commands); }
std::string SQLConf::legacy_cte_precedence_policy() const { return get_conf(*SQLConfModule::get().legacy_cte_precedence_policy); }
bool SQLConf::view_schema_binding_enabled() const { return get_conf(*SQLConfModule::get().view_schema_binding_enabled); }
bool SQLConf::view_schema_compensation() const { return get_conf(*SQLConfModule::get().view_schema_compensation); }
bool SQLConf::v1_identifier_no_catalog() const { return get_conf(*SQLConfModule::get().v1_identifier_no_catalog); }
int32_t SQLConf::max_nested_view_depth() const { return get_conf(*SQLConfModule::get().max_nested_view_depth); }
bool SQLConf::use_current_sql_configs_for_view() const { return get_conf(*SQLConfModule::get().use_current_sql_configs_for_view); }
bool SQLConf::assume_ansi_false_if_not_persisted() const { return get_conf(*SQLConfModule::get().assume_ansi_false_if_not_persisted); }
std::optional<int32_t> SQLConf::coalesce_partitions_initial_partition_num() const { return get_conf(*SQLConfModule::get().coalesce_partitions_initial_partition_num); }
int64_t SQLConf::max_single_partition_bytes() const { return get_conf(*SQLConfModule::get().max_single_partition_bytes); }
bool SQLConf::require_all_cluster_keys_for_co_partition() const { return get_conf(*SQLConfModule::get().require_all_cluster_keys_for_co_partition); }
bool SQLConf::allow_non_empty_location_in_ctas() const { return get_conf(*SQLConfModule::get().allow_non_empty_location_in_ctas); }
bool SQLConf::allow_collations_in_map_keys() const { return get_conf(*SQLConfModule::get().allow_collations_in_map_keys); }
std::string SQLConf::file_commit_protocol_class() const { return get_conf(*SQLConfModule::get().file_commit_protocol_class); }
bool SQLConf::manage_filesource_partitions() const { return get_conf(*SQLConfModule::get().manage_filesource_partitions); }
PartitionOverwriteMode SQLConf::partition_overwrite_mode() const {
    const auto value = get_conf(*SQLConfModule::get().partition_overwrite_mode);
    if (value == "STATIC") return PartitionOverwriteMode::STATIC;
    if (value == "DYNAMIC") return PartitionOverwriteMode::DYNAMIC;
    throw std::invalid_argument("Unknown partition overwrite mode: " + value);
}
bool SQLConf::planned_write_enabled() const { return get_conf(*SQLConfModule::get().planned_write_enabled); }
int32_t SQLConf::max_concurrent_output_file_writers() const { return get_conf(*SQLConfModule::get().max_concurrent_output_file_writers); }
bool SQLConf::remove_redundant_projects() const { return get_conf(*SQLConfModule::get().remove_redundant_projects); }
bool SQLConf::remove_redundant_sorts() const { return get_conf(*SQLConfModule::get().remove_redundant_sorts); }
bool SQLConf::replace_hash_with_sort_agg() const { return get_conf(*SQLConfModule::get().replace_hash_with_sort_agg); }
bool SQLConf::ordering_aware_limit_offset() const { return get_conf(*SQLConfModule::get().ordering_aware_limit_offset); }
int32_t SQLConf::num_shuffle_partitions() const {
    if (adaptive_execution_enabled() && coalesce_shuffle_partitions_enabled())
        return coalesce_partitions_initial_partition_num().value_or(default_num_shuffle_partitions());
    return default_num_shuffle_partitions();
}
bool SQLConf::skew_join_enabled() const { return get_conf(*SQLConfModule::get().skew_join_enabled); }
double SQLConf::skew_join_skewed_partition_factor() const { return get_conf(*SQLConfModule::get().skew_join_skewed_partition_factor); }
int64_t SQLConf::skew_join_skewed_partition_threshold() const { return get_conf(*SQLConfModule::get().skew_join_skewed_partition_threshold); }
bool SQLConf::require_all_cluster_keys_for_distribution() const { return get_conf(*SQLConfModule::get().require_all_cluster_keys_for_distribution); }
std::optional<std::string> SQLConf::adaptive_custom_cost_evaluator_class() const { return get_conf(*SQLConfModule::get().adaptive_custom_cost_evaluator_class); }
bool SQLConf::coalesce_shuffle_partitions_enabled() const { return get_conf(*SQLConfModule::get().coalesce_partitions_enabled); }
bool SQLConf::local_shuffle_reader_enabled() const { return get_conf(*SQLConfModule::get().local_shuffle_reader_enabled); }
bool SQLConf::adaptive_optimize_skews_in_rebalance_partitions_enabled() const { return get_conf(*SQLConfModule::get().adaptive_optimize_skews_in_rebalance_partitions_enabled); }
double SQLConf::adaptive_rebalance_partitions_small_partition_factor() const { return get_conf(*SQLConfModule::get().adaptive_rebalance_partitions_small_partition_factor); }
bool SQLConf::coalesce_partitions_parallelism_first() const { return get_conf(*SQLConfModule::get().coalesce_partitions_parallelism_first); }
int64_t SQLConf::advisory_partition_size_in_bytes() const { return get_conf(*SQLConfModule::get().advisory_partition_size_in_bytes); }
double SQLConf::non_empty_partition_ratio_for_broadcast_join() const { return get_conf(*SQLConfModule::get().non_empty_partition_ratio_for_broadcast_join); }
std::optional<std::string> SQLConf::adaptive_optimizer_excluded_rules() const { return get_conf(*SQLConfModule::get().adaptive_optimizer_excluded_rules); }
std::vector<std::string> SQLConf::adaptive_optimizer_excluded_rule_names() const {
    const auto configured = adaptive_optimizer_excluded_rules();
    return configured ? lemo::internal::config::ConfigHelpers::string_to_seq(*configured) : std::vector<std::string>{};
}
int64_t SQLConf::adaptive_max_shuffled_hash_join_local_map_threshold() const { return get_conf(*SQLConfModule::get().adaptive_max_shuffled_hash_join_local_map_threshold); }
int64_t SQLConf::coalesce_partitions_min_partition_size() const { return get_conf(*SQLConfModule::get().coalesce_partitions_min_partition_size); }
std::optional<int32_t> SQLConf::coalesce_partitions_min_partition_num() const { return get_conf(*SQLConfModule::get().coalesce_partitions_min_partition_num); }
int32_t SQLConf::analyzer_max_iterations() const { return get_conf(*SQLConfModule::get().analyzer_max_iterations); }
int32_t SQLConf::optimizer_max_iterations() const { return get_conf(*SQLConfModule::get().optimizer_max_iterations); }
int32_t SQLConf::optimizer_in_set_conversion_threshold() const { return get_conf(*SQLConfModule::get().optimizer_in_set_conversion_threshold); }
bool SQLConf::avoid_collapse_udf_with_expensive_expr() const { return get_conf(*SQLConfModule::get().avoid_collapse_udf_with_expensive_expr); }
bool SQLConf::serializer_nested_schema_pruning_enabled() const { return get_conf(*SQLConfModule::get().serializer_nested_schema_pruning_enabled); }
bool SQLConf::legacy_array_exists_follows_three_valued_logic() const { return get_conf(*SQLConfModule::get().legacy_array_exists_follows_three_valued_logic); }
bool SQLConf::chunk_base64_string_enabled() const { return get_conf(*SQLConfModule::get().chunk_base64_string_enabled); }
std::string SQLConf::map_key_dedup_policy() const { return get_conf(*SQLConfModule::get().map_key_dedup_policy); }
bool SQLConf::legacy_disable_map_key_normalization() const { return get_conf(*SQLConfModule::get().legacy_disable_map_key_normalization); }
bool SQLConf::legacy_negative_index_in_array_insert() const { return get_conf(*SQLConfModule::get().legacy_negative_index_in_array_insert); }
bool SQLConf::legacy_null_in_empty_behavior() const {
    return get_conf(*SQLConfModule::get().legacy_null_in_empty_list_behavior).value_or(!ansi_enabled());
}
std::optional<std::string> SQLConf::optimizer_excluded_rules() const { return get_conf(*SQLConfModule::get().optimizer_excluded_rules); }
bool SQLConf::ansi_enabled() const { return get_conf(*SQLConfModule::get().ansi_enabled); }
bool SQLConf::case_sensitive_analysis() const { return get_conf(*SQLConfModule::get().case_sensitive_analysis); }
int32_t SQLConf::max_to_string_fields() const { return get_conf(*SQLConfModule::get().max_to_string_fields); }
int32_t SQLConf::max_plan_string_length() const { return static_cast<int32_t>(get_conf(*SQLConfModule::get().max_plan_string_length)); }
bool SQLConf::whole_stage_use_id_in_class_name() const { return get_conf(*SQLConfModule::get().whole_stage_use_id_in_class_name); }
int32_t SQLConf::whole_stage_max_num_fields() const { return get_conf(*SQLConfModule::get().whole_stage_max_num_fields); }
int32_t SQLConf::broadcast_cleaned_source_threshold() const { return get_conf(*SQLConfModule::get().broadcast_cleaned_source_threshold); }
bool SQLConf::set_ops_precedence_enforced() const { return get_conf(*SQLConfModule::get().set_ops_precedence_enforced); }
bool SQLConf::exponent_literal_as_decimal_enabled() const { return get_conf(*SQLConfModule::get().exponent_literal_as_decimal_enabled); }
bool SQLConf::allow_negative_scale_of_decimal_enabled() const { return get_conf(*SQLConfModule::get().allow_negative_scale_of_decimal_enabled); }
bool SQLConf::char_varchar_as_string() const { return get_conf(*SQLConfModule::get().char_varchar_as_string); }
bool SQLConf::preserve_char_varchar_type_info() const { return get_conf(*SQLConfModule::get().preserve_char_varchar_type_info); }
bool SQLConf::datetime_java8_api_enabled() const { return get_conf(*SQLConfModule::get().datetime_java8_api_enabled); }
int32_t SQLConf::stack_traces_in_dataframe_context() const { return get_conf(*SQLConfModule::get().stack_traces_in_dataframe_context); }
bool SQLConf::dataframe_query_context_enabled() const { return get_conf(*SQLConfModule::get().dataframe_query_context_enabled); }
bool SQLConf::legacy_allow_untyped_scala_udfs() const { return get_conf(*SQLConfModule::get().legacy_allow_untyped_scala_udfs); }
std::string SQLConf::session_local_time_zone() const { return get_conf(*SQLConfModule::get().session_local_time_zone); }
bool SQLConf::enforce_reserved_keywords() const { return ansi_enabled() && get_conf(*SQLConfModule::get().enforce_reserved_keywords); }
bool SQLConf::double_quoted_identifiers() const { return ansi_enabled() && get_conf(*SQLConfModule::get().double_quoted_identifiers); }
SqlApiConf::NativeType SQLConf::timestamp_type() const {
    const auto kind = get_conf(*SQLConfModule::get().timestamp_type);
    throw UnsupportedSQLConfPath("native SQL API timestamp type mapping is not connected: " + kind);
}
LegacyBehaviorPolicy SQLConf::legacy_time_parser_policy() const {
    const auto value = get_conf(*SQLConfModule::get().legacy_time_parser_policy);
    if (value == "EXCEPTION") return LegacyBehaviorPolicy::EXCEPTION;
    if (value == "LEGACY") return LegacyBehaviorPolicy::LEGACY;
    if (value == "CORRECTED") return LegacyBehaviorPolicy::CORRECTED;
    throw std::logic_error("invalid validated LegacyBehaviorPolicy");
}
} // namespace lemo::sql::internal
