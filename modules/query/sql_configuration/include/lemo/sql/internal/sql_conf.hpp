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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: sql/catalyst/.../internal/SQLConf.scala companion and instance core.
#pragma once
#include "lemo/configuration/config_builder.hpp"
#include "lemo/sql/internal/sql_api_conf.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
namespace lemo::catalyst { class Analyzer; class View; }
namespace lemo::sql::internal {
namespace config = lemo::internal::config;
class UnsupportedSQLConfPath : public std::logic_error {
public:
    explicit UnsupportedSQLConfPath(const std::string &message) : std::logic_error("Unsupported SQLConf path: " + message) {}
};
// Native observations of SparkContext.getActive/eventThread and Utils.isTesting.
// The host owns these facts; SQLConf does not create another scheduler authority.
class SQLConfRuntime {
public:
    virtual ~SQLConfRuntime() = default;
    virtual bool is_scheduler_event_loop_thread() const = 0;
    virtual bool is_testing() const = 0;
};
enum class PartitionOverwriteMode { STATIC, DYNAMIC };
class SQLConfModule;
class SQLConf : public SqlApiConf {
public:
    using Ptr = std::shared_ptr<SQLConf>;
    using Entries = std::map<std::string, std::string>;
    using Overrides = std::vector<std::pair<std::string, std::string>>;
    using Warning = std::function<void(const std::string &)>;
    // Qualified native attachment: only this factory creates the default
    // implementation with no caller-owned warning callback/control block.
    static Ptr create_native_safe();
    static bool is_native_safe(const Ptr &);
    // A synchronous observer borrows an active lexical frame; this native
    // interface owns no callback or graph reference. Scopes must remain alive
    // throughout dispatch and leave in stack order on their constructing thread.
    class WarningObserver {
    public:
        virtual ~WarningObserver() noexcept = default;
        virtual bool on_warning(const SQLConf &, const std::string &) = 0;
    };
    class WarningScope {
    public:
        explicit WarningScope(WarningObserver &);
        ~WarningScope() noexcept;
        WarningScope(const WarningScope &) = delete;
        WarningScope &operator=(const WarningScope &) = delete;
        WarningScope(WarningScope &&) = delete;
        WarningScope &operator=(WarningScope &&) = delete;
    private:
        friend class SQLConf;
        static bool dispatch(const SQLConf &, const std::string &);
        static thread_local WarningScope *current_;
        WarningObserver *observer_;
        WarningScope *previous_;
        const std::thread::id thread_ = std::this_thread::get_id();
    };
    explicit SQLConf(Warning warning = {});
    virtual ~SQLConf() = default;
    SQLConf(const SQLConf &) = delete;
    SQLConf &operator=(const SQLConf &) = delete;
    using Getter = std::function<Ptr()>;
    static Ptr get();
    static Ptr get_fallback_conf();
    static void set_sql_conf_getter(Getter);
    static void set_runtime(std::shared_ptr<const SQLConfRuntime>);
    // Host observation, without initializing the SQLConf companion recursively.
    static std::optional<bool> testing_mode();
    // Ownable withExistingConf frame. Construct and destroy on the same thread;
    // query activation may own it, but it never creates a second config stack.
    class ExistingScope {
    public:
        explicit ExistingScope(Ptr);
        ~ExistingScope() noexcept;
        ExistingScope(const ExistingScope &) = delete;
        ExistingScope &operator=(const ExistingScope &) = delete;
        ExistingScope(ExistingScope &&) = delete;
        ExistingScope &operator=(ExistingScope &&) = delete;
    private:
        Ptr previous_;
        const std::thread::id thread_ = std::this_thread::get_id();
    };
    template<class F> static decltype(auto) with_existing_conf(Ptr conf, F &&action) {
        ExistingScope scope(std::move(conf));
        return std::forward<F>(action)();
    }
    bool replace_except_with_filter() const;
    bool json_expression_optimization() const;
    bool csv_expression_optimization() const;
    std::string column_name_of_corrupt_record() const;
    bool cbo_enabled() const;
    bool join_reorder_enabled() const;
    int32_t join_reorder_dp_threshold() const;
    double join_reorder_card_weight() const;
    bool join_reorder_dp_star_filter() const;
    double star_schema_ft_ratio() const;
    bool enable_radix_sort() const;
    bool exchange_reuse_enabled() const;
    bool subquery_reuse_enabled() const;
    bool adaptive_execution_enabled() const;
    bool adaptive_force_apply() const;
    bool adaptive_apply_final_stage_shuffle_optimizations() const;
    bool adaptive_force_optimize_skewed_join() const;
    int64_t auto_broadcast_join_threshold() const;
    std::optional<int64_t> adaptive_auto_broadcast_join_threshold() const;
    int32_t runtime_filter_number_threshold() const;
    bool runtime_filter_bloom_filter_enabled() const;
    int64_t runtime_filter_creation_side_threshold() const;
    int64_t runtime_bloom_filter_application_side_scan_size_threshold() const;
    int64_t runtime_bloom_filter_expected_num_items() const;
    int64_t runtime_bloom_filter_max_num_items() const;
    int64_t runtime_bloom_filter_num_bits() const;
    int64_t runtime_bloom_filter_max_num_bits() const;
    bool runtime_row_level_operation_group_filter_enabled() const;
    bool dynamic_partition_pruning_enabled() const;
    bool dynamic_partition_pruning_use_stats() const;
    double dynamic_partition_pruning_fallback_filter_ratio() const;
    bool dynamic_partition_pruning_reuse_broadcast_only() const;
    bool nested_schema_pruning_enabled() const;
    bool push_variant_into_scan() const;
    bool optimizer_metadata_only() const;
    bool data_source_dont_assert_on_predicate() const;
    bool metastore_partition_pruning() const;
    int64_t filesource_partition_file_cache_size() const;
    int64_t metadata_cache_ttl() const;
    bool partition_column_type_inference_enabled() const;
    int32_t parallel_partition_discovery_threshold() const;
    int32_t parallel_partition_discovery_parallelism() const;
    bool ignore_data_locality() const;
    std::string use_list_files_filesystem_list() const;
    bool ignore_missing_files() const;
    bool ignore_invalid_partition_paths() const;
    bool validate_partition_columns() const;
    int64_t default_size_in_bytes() const;
    double file_compression_factor() const;
    bool plan_stats_enabled() const;
    int32_t max_metadata_string_length() const;
    bool bucketing_enabled() const;
    bool auto_bucketed_scan_enabled() const;
    bool use_compression() const;
    int32_t column_batch_size() const;
    bool cache_vectorized_reader_enabled() const;
    bool in_memory_partition_pruning() const;
    bool in_memory_table_scan_statistics_enabled() const;
    bool can_change_cached_plan_output_partitioning() const;
    bool legacy_bucketed_table_scan_output_ordering() const;
    bool coalesce_buckets_in_join_enabled() const;
    int32_t coalesce_buckets_in_join_max_bucket_ratio() const;
    int32_t default_num_shuffle_partitions() const;
    bool tvf_allow_multiple_table_arguments() const;
    bool allow_star_with_single_table_identifier_in_count() const;
    std::string hive_case_sensitive_inference_mode() const;
    bool legacy_inline_cte_in_commands() const;
    std::string legacy_cte_precedence_policy() const;
    bool view_schema_binding_enabled() const;
    bool view_schema_compensation() const;
    bool v1_identifier_no_catalog() const;
    int32_t max_nested_view_depth() const;
    bool use_current_sql_configs_for_view() const;
    bool assume_ansi_false_if_not_persisted() const;
    std::optional<int32_t> coalesce_partitions_initial_partition_num() const;
    int64_t max_single_partition_bytes() const;
    bool require_all_cluster_keys_for_co_partition() const;
    bool allow_non_empty_location_in_ctas() const;
    bool allow_collations_in_map_keys() const;
    std::string file_commit_protocol_class() const;
    bool manage_filesource_partitions() const;
    PartitionOverwriteMode partition_overwrite_mode() const;
    bool planned_write_enabled() const;
    int32_t max_concurrent_output_file_writers() const;
    bool remove_redundant_projects() const;
    bool remove_redundant_sorts() const;
    bool replace_hash_with_sort_agg() const;
    bool ordering_aware_limit_offset() const;
    int32_t num_shuffle_partitions() const;
    bool skew_join_enabled() const;
    double skew_join_skewed_partition_factor() const;
    int64_t skew_join_skewed_partition_threshold() const;
    bool require_all_cluster_keys_for_distribution() const;
    std::optional<std::string> adaptive_custom_cost_evaluator_class() const;
    bool coalesce_shuffle_partitions_enabled() const;
    bool local_shuffle_reader_enabled() const;
    bool adaptive_optimize_skews_in_rebalance_partitions_enabled() const;
    double adaptive_rebalance_partitions_small_partition_factor() const;
    bool coalesce_partitions_parallelism_first() const;
    int64_t advisory_partition_size_in_bytes() const;
    double non_empty_partition_ratio_for_broadcast_join() const;
    std::optional<std::string> adaptive_optimizer_excluded_rules() const;
    std::vector<std::string> adaptive_optimizer_excluded_rule_names() const;
    int64_t adaptive_max_shuffled_hash_join_local_map_threshold() const;
    int64_t coalesce_partitions_min_partition_size() const;
    std::optional<int32_t> coalesce_partitions_min_partition_num() const;
    int32_t analyzer_max_iterations() const;
    int32_t optimizer_max_iterations() const;
    int32_t optimizer_in_set_conversion_threshold() const;
    bool avoid_collapse_udf_with_expensive_expr() const;
    bool serializer_nested_schema_pruning_enabled() const;
    bool arrow_spark_r_enabled() const;
    bool lazy_set_operator_output() const;
    bool legacy_array_exists_follows_three_valued_logic() const;
    bool chunk_base64_string_enabled() const;
    bool legacy_null_in_empty_behavior() const;
    std::string map_key_dedup_policy() const;
    bool legacy_disable_map_key_normalization() const;
    bool legacy_negative_index_in_array_insert() const;
    std::optional<std::string> optimizer_excluded_rules() const;
    bool ansi_enabled() const override;
    bool case_sensitive_analysis() const override;
    int32_t max_to_string_fields() const override;
    int32_t max_plan_string_length() const;
    bool whole_stage_use_id_in_class_name() const;
    int32_t whole_stage_max_num_fields() const;
    int32_t broadcast_cleaned_source_threshold() const;
    bool set_ops_precedence_enforced() const override;
    bool exponent_literal_as_decimal_enabled() const override;
    bool enforce_reserved_keywords() const override;
    bool double_quoted_identifiers() const override;
    NativeType timestamp_type() const override;
    bool allow_negative_scale_of_decimal_enabled() const override;
    bool char_varchar_as_string() const override;
    bool preserve_char_varchar_type_info() const override;
    bool datetime_java8_api_enabled() const override;
    std::string session_local_time_zone() const override;
    LegacyBehaviorPolicy legacy_time_parser_policy() const override;
    int32_t stack_traces_in_dataframe_context() const override;
    bool dataframe_query_context_enabled() const override;
    bool legacy_allow_untyped_scala_udfs() const override;
    static config::ConfigBuilder::Ptr build_conf(std::string key);
    static config::ConfigBuilder::Ptr build_static_conf(std::string key);
    static config::ConfigEntryNode::Ptr get_config_entry(const std::string &);
    static std::vector<config::ConfigEntryNode::Ptr> get_config_entries();
    static bool contains_config_entry(const config::ConfigEntryNode &);
    static bool contains_config_key(const std::string &);
    static void unregister(const config::ConfigEntryNode &); // Source test-only SQL registration removal.
    static void register_static_config_key(const std::string &);
    static bool is_static_config_key(const std::string &);
    static void merge_non_static_sql_configs(SQLConf &, const Entries &);
    static void merge_spark_conf(SQLConf &, const lemo::ReadOnlySparkConf &);
    void set_conf_string(const std::string &, const std::string &);
    void set_conf(const Entries &);
    template<class T> void set_conf(const config::ConfigEntry<T> &entry, const T &value) {
        require_registered(entry);
        const auto converted = entry.string_converter(value);
        if (!converted) throw UnsupportedSQLConfPath("null converted setting value");
        set_conf_with_check(entry.key, *converted);
    }
    // Spark String may be null for a registered, unset OptionalConfigEntry.
    std::optional<std::string> get_conf_string(const std::string &) const;
    std::optional<std::string> get_conf_string(const std::string &, std::optional<std::string> default_value) const;
    template<class T> T get_conf(const config::ConfigEntry<T> &entry) const {
        require_registered(entry);
        return entry.read_from(config_reader());
    }
    template<class T> T get_conf(const config::ConfigEntry<T> &entry, const T &default_value) const {
        require_registered(entry);
        const auto value = raw_get(entry.key);
        return value ? entry.value_converter(*value) : default_value;
    }
    bool contains(const std::string &) const;
    Entries get_all_confs() const;
    virtual void unset_conf(const std::string &);
    void unset_conf(const config::ConfigEntryNode &entry) { unset_conf(entry.key); }
    virtual void clear();
    virtual Ptr clone() const;
    // Native string-domain of source test-only value.toString overrides.
    virtual Ptr copy(const Overrides &) const;
    bool is_modifiable(const std::string &) const;
protected:
    virtual void with_settings_lock(const std::function<void()> &) const;
    virtual void set_conf_with_check(const std::string &, const std::string &);
    virtual std::optional<std::string> raw_get(const std::string &) const;
    virtual Entries raw_snapshot() const;
    virtual const config::ConfigReader &config_reader() const;
private:
    static thread_local Ptr existing_conf_;
    struct Settings {
        std::recursive_mutex mutex;
        Entries values;
    };
    friend class SQLConfModule;
    // These source owners populate captured settings directly, before reads.
    // Keep that path distinct from public validated SET operations.
    friend class lemo::catalyst::Analyzer;
    friend class lemo::catalyst::View;
    static config::ConfigBuilder::Ptr build_conf_raw(std::string);
    static config::ConfigBuilder::Ptr build_static_conf_raw(std::string);
    static void register_static_config_key_raw(const std::string &);
    static void register_entry(config::ConfigEntryNode::Ptr);
    static void require_registered(const config::ConfigEntryNode &);
    void log_deprecation_warning(const std::string &) const;
    const std::shared_ptr<Settings> settings_;
    const config::ConfigReader reader_;
    const Warning warning_;
    // Factory provenance, not a self-owning edge. Qualification compares both
    // the object and its exact factory control block, rejecting wrapper owners.
    std::weak_ptr<SQLConf> native_factory_identity_;
};
} // namespace lemo::sql::internal
