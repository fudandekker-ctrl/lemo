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
#include "lemo/execution/command/legacy_column_schema_descriptions.hpp"
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
#include <sstream>
#include <limits>
#include <locale>
#include <iomanip>
namespace lemo::execution::command {
// Diagnostic JSON only: no persisted/wire representation or row/value codec.
namespace table_creation_detail {
using table_description_detail::json;
inline std::string decimal_text(double value) {
    std::ostringstream text; text.imbue(std::locale::classic()); text << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
    return json(text.str());
}
inline std::string stats_json(const std::optional<catalyst::CatalogStatistics> &stats) {
    if (!stats) return "null";
    const auto bigint = [](const std::optional<catalyst::BigInt> &value) { return value ? value->convert_to<std::string>() : "null"; };
    const auto number = [](const std::optional<int64_t> &value) { return value ? std::to_string(*value) : "null"; };
    std::string columns = "{";
    for (const auto &entry : stats->col_stats) {
        if (columns.size() > 1) columns += ',';
        const auto &value = entry.second;
        std::string histogram = "null";
        if (value.histogram) {
            std::string bins = "[";
            for (const auto &bin : value.histogram->bins) {
                if (bins.size() > 1) bins += ',';
                bins += "{\"lo\":" + decimal_text(bin.lo) + ",\"hi\":" + decimal_text(bin.hi) + ",\"ndv\":" + std::to_string(bin.ndv) + '}';
            }
            histogram = "{\"height\":" + decimal_text(value.histogram->height) + ",\"bins\":" + bins + "]}";
        }
        columns += json(entry.first) + ":{\"distinctCount\":" + bigint(value.distinct_count) + ",\"min\":" + json(value.min) + ",\"max\":" + json(value.max) +
            ",\"nullCount\":" + bigint(value.null_count) + ",\"avgLen\":" + number(value.avg_len) + ",\"maxLen\":" + number(value.max_len) +
            ",\"histogram\":" + histogram + ",\"version\":" + std::to_string(value.version) + '}';
    }
    return "{\"sizeInBytes\":" + stats->size_in_bytes.convert_to<std::string>() + ",\"rowCount\":" + bigint(stats->row_count) + ",\"colStats\":" + columns + "}}";
}
inline std::string table_json(const catalyst::CatalogTable &table) {
    std::string bucket = "null";
    if (table.bucket_spec) bucket = "{\"numBuckets\":" + std::to_string(table.bucket_spec->num_buckets) + ",\"bucketColumnNames\":" + json(table.bucket_spec->bucket_column_names) +
        ",\"sortColumnNames\":" + json(table.bucket_spec->sort_column_names) + '}';
    const auto &storage = table.storage;
    const auto storage_text = "{\"locationUri\":" + json(storage.location_uri) + ",\"inputFormat\":" + json(storage.input_format) +
        ",\"outputFormat\":" + json(storage.output_format) + ",\"serde\":" + json(storage.serde) + ",\"compressed\":" + json(storage.compressed) + ",\"properties\":" + json(storage.properties) + '}';
    const auto type = table.table_type == catalyst::CatalogTableType::EXTERNAL ? "EXTERNAL" : table.table_type == catalyst::CatalogTableType::MANAGED ? "MANAGED" : "VIEW";
    return "{\"identifier\":" + json(table_description_detail::store_identifier(table.identifier)) + ",\"tableType\":" + json(std::string(type)) +
        ",\"storage\":" + storage_text + ",\"schema\":" + column_schema_detail::schema_json(table.schema) + ",\"provider\":" + json(table.provider) +
        ",\"partitionColumnNames\":" + json(table.partition_column_names) + ",\"bucketSpec\":" + bucket + ",\"owner\":" + json(table.owner) +
        ",\"createTime\":" + std::to_string(table.create_time) + ",\"lastAccessTime\":" + std::to_string(table.last_access_time) + ",\"createVersion\":" + json(table.create_version) +
        ",\"properties\":" + json(table.properties) + ",\"stats\":" + stats_json(table.stats) + ",\"viewText\":" + json(table.view_text) + ",\"comment\":" + json(table.comment) +
        ",\"collation\":" + json(table.collation) + ",\"unsupportedFeatures\":" + json(table.unsupported_features) + ",\"tracksPartitionsInCatalog\":" + json(table.tracks_partitions_in_catalog) +
        ",\"schemaPreservesCase\":" + json(table.schema_preserves_case) + ",\"ignoredProperties\":" + json(table.ignored_properties) + ",\"viewOriginalText\":" + json(table.view_original_text) + '}';
}
}
class CreateTableCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<catalyst::QualifiedNative<catalyst::CatalogTable>, bool> fields; };
    friend struct catalyst::NodeFactory<CreateTableCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CatalogTable table, bool ignore_if_exists) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {catalyst::qualify_native(std::move(table)), ignore_if_exists}};
    }
public:
    CreateTableCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const catalyst::CatalogTable &table() const { return fields_.get<0>().get(); }
    bool ignore_if_exists() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateTableCommand LP has no enabled table creation consumer"); }
    std::string node_name() const override { return "CreateTableCommand"; }
    std::string arg_string(int32_t) const override { return table().identifier.to_string() + ',' + (ignore_if_exists() ? "true" : "false"); }
    std::string code_arguments() const override { return table_creation_detail::table_json(table()) + ',' + (ignore_if_exists() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table_creation_detail::table_json(table())}, {"ignoreIfExists", ignore_if_exists() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateTableCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<CreateTableCommand>::make(access, table(), ignore_if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateTableCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateTableCommand &>(plan); return table() == other.table() && ignore_if_exists() == other.ignore_if_exists();
    }
    size_t parameter_hash() const override { return table().hash_code() * 31 + size_t(ignore_if_exists()); }
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<catalyst::CatalogTable>, bool> fields_;
};
class CreateDataSourceTableCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<catalyst::QualifiedNative<catalyst::CatalogTable>, bool> fields; };
    friend struct catalyst::NodeFactory<CreateDataSourceTableCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CatalogTable table, bool ignore_if_exists) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {catalyst::qualify_native(std::move(table)), ignore_if_exists}};
    }
public:
    CreateDataSourceTableCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const catalyst::CatalogTable &table() const { return fields_.get<0>().get(); }
    bool ignore_if_exists() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateDataSourceTableCommand LP has no enabled table creation consumer"); }
    std::string node_name() const override { return "CreateDataSourceTableCommand"; }
    std::string arg_string(int32_t) const override { return table().identifier.to_string() + ',' + (ignore_if_exists() ? "true" : "false"); }
    std::string code_arguments() const override { return table_creation_detail::table_json(table()) + ',' + (ignore_if_exists() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table_creation_detail::table_json(table())}, {"ignoreIfExists", ignore_if_exists() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateDataSourceTableCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<CreateDataSourceTableCommand>::make(access, table(), ignore_if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateDataSourceTableCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateDataSourceTableCommand &>(plan); return table() == other.table() && ignore_if_exists() == other.ignore_if_exists();
    }
    size_t parameter_hash() const override { return table().hash_code() * 31 + size_t(ignore_if_exists()); }
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<catalyst::CatalogTable>, bool> fields_;
};
} // namespace lemo::execution::command
