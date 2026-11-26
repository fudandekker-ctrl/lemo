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
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/catalog/function_properties.hpp"
#include <algorithm>
#include <set>
#include <duckdb/common/types/value.hpp>
namespace lemo::catalyst {
BucketSpec::BucketSpec(int32_t count, std::vector<std::string> bucket, std::vector<std::string> sort, int32_t max_buckets)
    : num_buckets(count), bucket_column_names(std::move(bucket)), sort_column_names(std::move(sort)) {
    if (count <= 0 || count > max_buckets)
        throw AnalysisException("_LEGACY_ERROR_TEMP_1083", "", {{"bucketingMaxBuckets",std::to_string(max_buckets)},{"numBuckets",std::to_string(count)}},
            CurrentOrigin::get(), "Number of buckets should be greater than 0 but less than or equal to bucketing.maxBuckets (`" +
            std::to_string(max_buckets) + "`). Got `" + std::to_string(count) + "`.");
}
ColumnStat CatalogColumnStat::to_plan_stat(const std::string &name, const duckdb::LogicalType &type) const {
    const auto parse = [&](const std::optional<std::string> &text) -> std::optional<duckdb::Value> {
        if (!text) return {};
        using T = duckdb::LogicalTypeId;
        switch (type.id()) {
        // Spark deliberately ignores external binary/string min/max.
        case T::VARCHAR: case T::BLOB: return duckdb::Value(type);
        case T::BOOLEAN: case T::TINYINT: case T::SMALLINT: case T::INTEGER: case T::BIGINT:
        case T::FLOAT: case T::DOUBLE: case T::DECIMAL:
            return duckdb::Value(*text).DefaultCastAs(type);
        case T::DATE: case T::TIMESTAMP: case T::TIMESTAMP_TZ:
            // Spark v1 used JVM default timezone/rebasing. A DuckDB cast cannot
            // certify that domain; require the real legacy conversion provider.
            if (version == 1) throw std::logic_error("legacy JVM date/timestamp column statistics provider unavailable: " + name);
            return duckdb::Value(*text).DefaultCastAs(type);
        default: throw std::logic_error("column statistics external-string type provider unavailable: " + name + " (" + type.ToString() + ")");
        }
    };
    return ColumnStat{distinct_count,parse(min),parse(max),null_count,avg_len,max_len,histogram,version};
}
CatalogColumnStat ColumnStat::to_catalog_column_stat(const std::string &name, const duckdb::LogicalType &type) const {
    // Statistics.scala:113-124 / CatalogColumnStat.toExternalString. This is
    // catalog metadata serialization, never a Task value transport format.
    const auto external = [&](const std::optional<duckdb::Value> &value) -> std::optional<std::string> {
        if (!value) return {};
        if (!value->type().EqualsIncludingCollation(type) || value->IsNull())
            throw std::invalid_argument("column statistics bound/type mismatch: " + name);
        using Id = duckdb::LogicalTypeId;
        switch (type.id()) {
        case Id::BOOLEAN: case Id::TINYINT: case Id::SMALLINT: case Id::INTEGER: case Id::BIGINT:
        case Id::FLOAT: case Id::DOUBLE: case Id::DECIMAL:
            return value->ToString();
        case Id::DATE: case Id::TIMESTAMP:
            if (version == 1) throw std::logic_error("legacy JVM statistics formatting provider unavailable: " + name);
            return value->ToString();
        default:
            // Do not invent Spark timestamp-zone/rebase or extension-type
            // formatting, nor serialize ignored binary/string min/max.
            throw std::logic_error("column statistics external formatting provider unavailable: " + name + " (" + type.ToString() + ")");
        }
    };
    return CatalogColumnStat{distinct_count,external(min),external(max),null_count,avg_len,max_len,histogram,version};
}
std::map<std::string,std::string> CatalogColumnStat::to_map(const std::string &) const {
    throw std::logic_error("CatalogColumnStat property encoding is not supported");
}
Statistics CatalogStatistics::to_plan_stats(const std::vector<AttributePtr> &output, bool plan_stats_enabled) const {
    if (!plan_stats_enabled || !row_count) return Statistics(size_in_bytes);
    AttributeMap<ColumnStat>::Entries entries;
    for (const auto &attribute : output) {
        const auto found = col_stats.find(attribute->name());
        if (found != col_stats.end()) entries.emplace_back(attribute,found->second.to_plan_stat(attribute->name(),attribute->data_type()));
    }
    AttributeMap<ColumnStat> attributes(std::move(entries));
    const auto bytes = EstimationUtils::get_output_size(output,*row_count,attributes);
    return Statistics(bytes,row_count,std::move(attributes));
}
std::string CatalogTablePartition::location() const {
    if (!storage.location_uri) throw std::logic_error("partition does not specify a location URI");
    return *storage.location_uri;
}
CatalogTable CatalogTable::normalize(CatalogTable table) {
    static const std::set<std::string> nondeterministic = {"CreateTime","transient_lastDdlTime","grantTime", "lastUpdateTime",
        "last_modified_by","last_modified_time","Owner:","totalNumberFiles","maxFileSize","minFileSize"};
    table.create_time = 0; table.last_access_time = 0;
    for (auto it=table.properties.begin();it!=table.properties.end();) {
        if (nondeterministic.count(it->first)) it=table.properties.erase(it); else ++it;
    }
    table.stats.reset(); table.ignored_properties.clear();
    return table;
}
bool CatalogTable::operator==(const CatalogTable &o) const {
    return identifier == o.identifier && schema.fields == o.schema.fields &&
        std::tie(table_type,storage,provider,partition_column_names,bucket_spec,owner,create_time,last_access_time,create_version,
            properties,stats,view_text,comment,collation,unsupported_features,tracks_partitions_in_catalog,schema_preserves_case,
            ignored_properties,view_original_text) ==
        std::tie(o.table_type,o.storage,o.provider,o.partition_column_names,o.bucket_spec,o.owner,o.create_time,o.last_access_time,o.create_version,
            o.properties,o.stats,o.view_text,o.comment,o.collation,o.unsupported_features,o.tracks_partitions_in_catalog,o.schema_preserves_case,
            o.ignored_properties,o.view_original_text);
}
size_t CatalogTable::hash_code() const {
    size_t h = 0;
    auto mix = [&](size_t v) { h ^= v + size_t{0x9e3779b9} + (h << 6) + (h >> 2); };
    auto text = [&](const std::string &v) { mix(std::hash<std::string>{}(v)); };
    auto option = [&](const std::optional<std::string> &v) { mix(v.has_value()); if (v) text(*v); };
    auto strings = [&](const std::vector<std::string> &v) { mix(v.size()); for (const auto &x : v) text(x); };
    auto properties_hash = [&](const std::map<std::string,std::string> &v) {
        mix(v.size()); for (const auto &x : v) { text(x.first); text(x.second); }
    };
    auto bigint = [&](const std::optional<BigInt> &v) { mix(v.has_value()); if (v) text(v->convert_to<std::string>()); };
    auto integer = [&](const std::optional<int64_t> &v) { mix(v.has_value()); if (v) mix(std::hash<int64_t>{}(*v)); };
    text(identifier.table); option(identifier.database); option(identifier.catalog); mix(static_cast<size_t>(table_type));
    option(storage.location_uri); option(storage.input_format); option(storage.output_format); option(storage.serde);
    mix(storage.compressed); properties_hash(storage.properties);
    mix(schema.fields.size()); for (const auto &f : schema.fields) mix(f.hash_code());
    option(provider); strings(partition_column_names); mix(bucket_spec.has_value());
    if (bucket_spec) { mix(bucket_spec->num_buckets); strings(bucket_spec->bucket_column_names); strings(bucket_spec->sort_column_names); }
    text(owner); mix(std::hash<int64_t>{}(create_time)); mix(std::hash<int64_t>{}(last_access_time)); text(create_version);
    properties_hash(properties); mix(stats.has_value());
    if (stats) {
        text(stats->size_in_bytes.convert_to<std::string>()); bigint(stats->row_count); mix(stats->col_stats.size());
        for (const auto &entry : stats->col_stats) {
            text(entry.first); const auto &c = entry.second;
            bigint(c.distinct_count); option(c.min); option(c.max); bigint(c.null_count); integer(c.avg_len); integer(c.max_len);
            mix(c.histogram.has_value()); if (c.histogram) mix(c.histogram->hash_code()); mix(c.version);
        }
    }
    option(view_text); option(comment); option(collation); strings(unsupported_features);
    mix(tracks_partitions_in_catalog); mix(schema_preserves_case); properties_hash(ignored_properties); option(view_original_text);
    return h;
}
PlanSchema CatalogTable::partition_schema() const {
    if (partition_column_names.size() > schema.fields.size())
        throw std::invalid_argument("partition schema exceeds table schema");
    if (partition_column_names.size() > schema.fields.size()) throw std::invalid_argument("partition schema exceeds table schema");
    const auto start = schema.fields.size() - partition_column_names.size();
    for (size_t i = 0; i < partition_column_names.size(); ++i)
        if (schema.fields[start+i].name != partition_column_names[i]) throw std::invalid_argument("partition schema must be trailing table columns");
    return PlanSchema{{schema.fields.begin()+start,schema.fields.end()}};
}
PlanSchema CatalogTable::data_schema() const {
    const auto count = std::min(partition_column_names.size(),schema.fields.size());
    return PlanSchema{{schema.fields.begin(),schema.fields.end()-count}};
}
std::map<std::string,std::string> CatalogTable::view_sql_configs() const {
    std::map<std::string,std::string> result;
    const std::string prefix = "view.sqlConfig.";
    for (const auto &entry : properties) if (entry.first.compare(0,prefix.size(),prefix)==0)
        result.emplace(entry.first.substr(prefix.size()),entry.second);
    return result;
}
ViewSchemaMode CatalogTable::view_schema_mode(bool schema_binding_enabled) const {
    if (!schema_binding_enabled) return ViewSchemaMode::Unsupported;
    const auto found = properties.find("view.schemaMode");
    const auto mode = found == properties.end() ? std::string("BINDING") : found->second;
    if (mode == "BINDING") return ViewSchemaMode::Binding;
    if (mode == "COMPENSATION") return ViewSchemaMode::Compensation;
    if (mode == "TYPE EVOLUTION") return ViewSchemaMode::TypeEvolution;
    if (mode == "EVOLUTION") return ViewSchemaMode::Evolution;
    throw std::logic_error("Unexpected ViewSchemaMode");
}
std::vector<std::string> CatalogTable::view_catalog_and_namespace() const {
    if (const auto count = properties.find("view.catalogAndNamespace.numParts"); count != properties.end()) {
        size_t consumed = 0;
        const auto parts = std::stoi(count->second, &consumed);
        if (consumed != count->second.size()) throw std::invalid_argument("invalid view catalog namespace count");
        std::vector<std::string> result;
        for (int i = 0; i < parts; ++i) {
            const auto found = properties.find("view.catalogAndNamespace.part." + std::to_string(i));
            if (found == properties.end())
                throw AnalysisException("INTERNAL_ERROR_METADATA_CATALOG.TABLE_NAME_CONTEXT", "",
                    {{"numParts", std::to_string(parts)}, {"index", std::to_string(i)}}, CurrentOrigin::get(),
                    "missing view catalog namespace component");
            result.push_back(found->second);
        }
        return result;
    }
    if (const auto db = properties.find("view.default.database"); db != properties.end()) return {"spark_catalog", db->second};
    return {};
}
std::vector<std::vector<std::string>> CatalogTable::view_referred_temp_view_names() const {
    try {
        const auto found = properties.find("view.referredTempViewNames");
        return found == properties.end() ? std::vector<std::vector<std::string>>{} : function_multipart_names_from_json(found->second);
    } catch (const std::exception &) {
        throw AnalysisException("INTERNAL_ERROR_METADATA_CATALOG.TEMP_VIEW_REFERENCE", "", {}, CurrentOrigin::get(),
            "corrupted view temporary view references", std::current_exception());
    }
}
std::vector<std::string> CatalogTable::view_referred_temp_function_names() const {
    try {
        const auto found = properties.find("view.referredTempFunctionsNames");
        return found == properties.end() ? std::vector<std::string>{} : function_names_from_json(found->second);
    } catch (const std::exception &) {
        throw AnalysisException("INTERNAL_ERROR_METADATA_CATALOG.TEMP_FUNCTION_REFERENCE", "", {}, CurrentOrigin::get(),
            "corrupted view temporary function references", std::current_exception());
    }
}
std::vector<std::vector<std::string>> CatalogTable::view_referred_temp_variable_names() const {
    try {
        const auto found = properties.find("view.referredTempVariablesNames");
        return found == properties.end() ? std::vector<std::vector<std::string>>{} : function_multipart_names_from_json(found->second);
    } catch (const std::exception &) {
        throw AnalysisException("INTERNAL_ERROR_METADATA_CATALOG.TEMP_VARIABLE_REFERENCE", "", {}, CurrentOrigin::get(),
            "corrupted view temporary variable references", std::current_exception());
    }
}
} // namespace lemo::catalyst
