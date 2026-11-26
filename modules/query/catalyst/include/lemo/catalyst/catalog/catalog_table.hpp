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
#include "lemo/catalyst/table_identifier.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include <map>
#include <chrono>
namespace lemo::catalyst {
// Catalog metadata has no Attribute identity and retains external min/max strings.
struct CatalogColumnStat {
    std::optional<BigInt> distinct_count;
    std::optional<std::string> min, max;
    std::optional<BigInt> null_count;
    std::optional<int64_t> avg_len, max_len;
    std::optional<Histogram> histogram;
    int version = 2;
    bool operator==(const CatalogColumnStat &o) const {
        return std::tie(distinct_count,min,max,null_count,avg_len,max_len,histogram,version) ==
            std::tie(o.distinct_count,o.min,o.max,o.null_count,o.avg_len,o.max_len,o.histogram,o.version);
    }
    ColumnStat to_plan_stat(const std::string &, const duckdb::LogicalType &) const;
    std::map<std::string,std::string> to_map(const std::string &) const;
};
struct CatalogStatistics {
    BigInt size_in_bytes;
    std::optional<BigInt> row_count;
    std::map<std::string,CatalogColumnStat> col_stats;
    bool operator==(const CatalogStatistics &o) const {
        return size_in_bytes == o.size_in_bytes && row_count == o.row_count && col_stats == o.col_stats;
    }
    Statistics to_plan_stats(const std::vector<AttributePtr> &, bool) const;
};
struct CatalogStorageFormat {
    // Owned URI text: adapter validates/interprets it; this descriptor performs no I/O.
    std::optional<std::string> location_uri, input_format, output_format, serde;
    bool compressed = false;
    std::map<std::string,std::string> properties;
    bool operator==(const CatalogStorageFormat &o) const {
        return std::tie(location_uri,input_format,output_format,serde,compressed,properties) ==
            std::tie(o.location_uri,o.input_format,o.output_format,o.serde,o.compressed,o.properties);
    }
};
// interface.scala:194-200. Metastore partition metadata only; this value
// neither selects files nor parses partition rows in C++.
struct CatalogTablePartition {
    std::map<std::string,std::string> spec;
    CatalogStorageFormat storage;
    std::map<std::string,std::string> parameters;
    int64_t create_time = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    int64_t last_access_time = -1;
    std::optional<CatalogStatistics> stats;
    std::string location() const;
    bool operator==(const CatalogTablePartition &other) const {
        return std::tie(spec,storage,parameters,create_time,last_access_time,stats) ==
            std::tie(other.spec,other.storage,other.parameters,other.create_time,other.last_access_time,other.stats);
    }
};
struct BucketSpec {
    int32_t num_buckets;
    std::vector<std::string> bucket_column_names, sort_column_names;
    // Query configuration is supplied by the caller, not a process-global SQLConf.
    BucketSpec(int32_t, std::vector<std::string>, std::vector<std::string>, int32_t max_buckets);
    bool operator==(const BucketSpec &o) const {
        return std::tie(num_buckets,bucket_column_names,sort_column_names) ==
            std::tie(o.num_buckets,o.bucket_column_names,o.sort_column_names);
    }
};
enum class ViewSchemaMode { Binding, Compensation, TypeEvolution, Unsupported, Evolution };
enum class CatalogTableType { EXTERNAL, MANAGED, VIEW };
struct CatalogTable {
    TableIdentifier identifier;
    CatalogTableType table_type;
    CatalogStorageFormat storage;
    PlanSchema schema;
    std::optional<std::string> provider;
    std::vector<std::string> partition_column_names;
    std::optional<BucketSpec> bucket_spec;
    std::string owner;
    int64_t create_time, last_access_time;
    std::string create_version;
    std::map<std::string,std::string> properties;
    std::optional<CatalogStatistics> stats;
    std::optional<std::string> view_text, comment, collation;
    std::vector<std::string> unsupported_features;
    bool tracks_partitions_in_catalog, schema_preserves_case;
    std::map<std::string,std::string> ignored_properties;
    std::optional<std::string> view_original_text;
    // All 21 fields are explicit. Owner and timestamps are supplied by the
    // frontend/catalog authority, never synthesized here.
    CatalogTable(
        TableIdentifier identifier_value,
        CatalogTableType table_type_value,
        CatalogStorageFormat storage_value,
        PlanSchema schema_value,
        std::optional<std::string> provider_value,
        std::vector<std::string> partition_column_names_value,
        std::optional<BucketSpec> bucket_spec_value,
        std::string owner_value,
        int64_t create_time_value,
        int64_t last_access_time_value,
        std::string create_version_value,
        std::map<std::string,std::string> properties_value,
        std::optional<CatalogStatistics> stats_value,
        std::optional<std::string> view_text_value,
        std::optional<std::string> comment_value,
        std::optional<std::string> collation_value,
        std::vector<std::string> unsupported_features_value,
        bool tracks_partitions_in_catalog_value,
        bool schema_preserves_case_value,
        std::map<std::string,std::string> ignored_properties_value,
        std::optional<std::string> view_original_text_value)
        : identifier(std::move(identifier_value)),
          table_type(std::move(table_type_value)),
          storage(std::move(storage_value)),
          schema(std::move(schema_value)),
          provider(std::move(provider_value)),
          partition_column_names(std::move(partition_column_names_value)),
          bucket_spec(std::move(bucket_spec_value)),
          owner(std::move(owner_value)),
          create_time(std::move(create_time_value)),
          last_access_time(std::move(last_access_time_value)),
          create_version(std::move(create_version_value)),
          properties(std::move(properties_value)),
          stats(std::move(stats_value)),
          view_text(std::move(view_text_value)),
          comment(std::move(comment_value)),
          collation(std::move(collation_value)),
          unsupported_features(std::move(unsupported_features_value)),
          tracks_partitions_in_catalog(std::move(tracks_partitions_in_catalog_value)),
          schema_preserves_case(std::move(schema_preserves_case_value)),
          ignored_properties(std::move(ignored_properties_value)),
          view_original_text(std::move(view_original_text_value)) {}

    inline static const std::string view_storing_analyzed_plan = "view.storingAnalyzedPlan";
    bool operator==(const CatalogTable &) const;
    size_t hash_code() const;
    static CatalogTable normalize(CatalogTable);
    PlanSchema partition_schema() const;
    PlanSchema data_schema() const;
    std::map<std::string,std::string> view_sql_configs() const;
    ViewSchemaMode view_schema_mode(bool schema_binding_enabled) const;
    std::vector<std::string> view_catalog_and_namespace() const;
    std::vector<std::vector<std::string>> view_referred_temp_view_names() const;
    std::vector<std::string> view_referred_temp_function_names() const;
    std::vector<std::vector<std::string>> view_referred_temp_variable_names() const;
};
} // namespace lemo::catalyst
