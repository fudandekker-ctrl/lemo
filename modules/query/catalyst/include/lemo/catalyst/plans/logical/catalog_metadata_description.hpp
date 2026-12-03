// Spark 4.0.1 catalog/interface.scala and TreeNode Product diagnostics;
// fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache-2.0.
#pragma once
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/plans/logical/column_definition.hpp"
#include <algorithm>
#include <initializer_list>

namespace lemo::catalyst::catalog_metadata_description {
// Compiler metadata diagnostics only: no parser, wire format, row codec,
// catalog lookup, Value evaluation or resource ownership is provided here.
inline std::string quote(const std::string &value) { return AnyTreeNode::quote_json(value); }
inline std::string object(std::initializer_list<std::pair<std::string, std::string>> fields) {
    std::string result = "{";
    for (const auto &field : fields) {
        if (result.size() > 1) result += ',';
        result += quote(field.first) + ':' + field.second;
    }
    return result + '}';
}
inline std::string strings(const std::vector<std::string> &values) {
    std::string result = "[";
    for (const auto &value : values) { if (result.size() > 1) result += ','; result += quote(value); }
    return result + ']';
}
inline std::string properties(const std::map<std::string, std::string> &values) {
    std::string result = "{";
    for (const auto &value : values) { if (result.size() > 1) result += ','; result += quote(value.first) + ':' + quote(value.second); }
    return result + '}';
}
inline std::string optional_text(const std::optional<std::string> &value) { return value ? quote(*value) : "null"; }
inline std::string optional_count(const std::optional<BigInt> &value) { return value ? value->convert_to<std::string>() : "null"; }
inline std::string optional_length(const std::optional<int64_t> &value) { return value ? std::to_string(*value) : "null"; }
inline std::string number(double value) {
    if (std::isnan(value)) return quote("NaN");
    if (std::isinf(value)) return quote(value > 0 ? "Infinity" : "-Infinity");
    std::ostringstream out; out.imbue(std::locale::classic()); out << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
    return out.str();
}
inline std::string histogram(const std::optional<Histogram> &value) {
    if (!value) return "null";
    std::string bins = "[";
    for (const auto &bin : value->bins) {
        if (bins.size() > 1) bins += ',';
        bins += object({{"lo", number(bin.lo)}, {"hi", number(bin.hi)}, {"ndv", std::to_string(bin.ndv)}});
    }
    return object({{"height", number(value->height)}, {"bins", bins + ']'}});
}
inline std::string catalog_column_stat(const CatalogColumnStat &value) {
    return object({{"distinctCount", optional_count(value.distinct_count)}, {"min", optional_text(value.min)},
        {"max", optional_text(value.max)}, {"nullCount", optional_count(value.null_count)},
        {"avgLen", optional_length(value.avg_len)}, {"maxLen", optional_length(value.max_len)},
        {"histogram", histogram(value.histogram)}, {"version", std::to_string(value.version)}});
}
inline std::string catalog_statistics(const std::optional<CatalogStatistics> &value) {
    if (!value) return "null";
    std::string columns = "{";
    for (const auto &column : value->col_stats) {
        if (columns.size() > 1) columns += ',';
        columns += quote(column.first) + ':' + catalog_column_stat(column.second);
    }
    return object({{"sizeInBytes", value->size_in_bytes.convert_to<std::string>()},
        {"rowCount", optional_count(value->row_count)}, {"colStats", columns + '}'}});
}
inline std::string schema(const std::vector<StructField> &);
inline std::string annotations(const TypeAnnotationsPtr &value) {
    if (!value) return "null";
    std::string children = "[";
    for (const auto &child : value->children()) { if (children.size() > 1) children += ','; children += annotations(child); }
    return object({{"fields", schema(value->fields())}, {"containsNull", value->contains_null() ? (*value->contains_null() ? "true" : "false") : "null"},
        {"children", children + ']'}});
}
inline std::string schema(const std::vector<StructField> &values) {
    std::string result = "[";
    for (const auto &field : values) {
        if (result.size() > 1) result += ',';
        result += object({{"name", quote(field.name)}, {"dataType", quote(field.data_type.ToString())},
            {"nullable", field.nullable ? "true" : "false"}, {"metadata", column_definition_detail::metadata_json(field.metadata)},
            {"annotations", annotations(field.type_annotations)}});
    }
    return result + ']';
}
inline std::string storage(const CatalogStorageFormat &value) {
    return object({{"locationUri", optional_text(value.location_uri)}, {"inputFormat", optional_text(value.input_format)},
        {"outputFormat", optional_text(value.output_format)}, {"serde", optional_text(value.serde)},
        {"compressed", value.compressed ? "true" : "false"}, {"properties", properties(value.properties)}});
}
inline std::string table_type(CatalogTableType value) {
    switch (value) {
    case CatalogTableType::EXTERNAL: return quote("EXTERNAL");
    case CatalogTableType::MANAGED: return quote("MANAGED");
    case CatalogTableType::VIEW: return quote("VIEW");
    }
    throw std::invalid_argument("unknown CatalogTableType in plan diagnostic");
}
inline std::string table(const CatalogTable &value) {
    const auto bucket = value.bucket_spec ? object({{"numBuckets", std::to_string(value.bucket_spec->num_buckets)},
        {"bucketColumnNames", strings(value.bucket_spec->bucket_column_names)}, {"sortColumnNames", strings(value.bucket_spec->sort_column_names)}}) : "null";
    return object({{"identifier", object({{"table", quote(value.identifier.table)}, {"database", optional_text(value.identifier.database)}, {"catalog", optional_text(value.identifier.catalog)}})},
        {"tableType", table_type(value.table_type)}, {"storage", storage(value.storage)}, {"schema", schema(value.schema.fields)},
        {"provider", optional_text(value.provider)}, {"partitionColumnNames", strings(value.partition_column_names)}, {"bucketSpec", bucket},
        {"owner", quote(value.owner)}, {"createTime", std::to_string(value.create_time)}, {"lastAccessTime", std::to_string(value.last_access_time)},
        {"createVersion", quote(value.create_version)}, {"properties", properties(value.properties)}, {"stats", catalog_statistics(value.stats)},
        {"viewText", optional_text(value.view_text)}, {"comment", optional_text(value.comment)}, {"collation", optional_text(value.collation)},
        {"unsupportedFeatures", strings(value.unsupported_features)}, {"tracksPartitionsInCatalog", value.tracks_partitions_in_catalog ? "true" : "false"},
        {"schemaPreservesCase", value.schema_preserves_case ? "true" : "false"}, {"ignoredProperties", properties(value.ignored_properties)},
        {"viewOriginalText", optional_text(value.view_original_text)}});
}
inline std::string partitions(const std::optional<std::vector<CatalogTablePartition>> &values) {
    if (!values) return "null";
    std::string result = "[";
    for (const auto &value : *values) {
        if (result.size() > 1) result += ',';
        result += object({{"spec", properties(value.spec)}, {"storage", storage(value.storage)}, {"parameters", properties(value.parameters)},
            {"createTime", std::to_string(value.create_time)}, {"lastAccessTime", std::to_string(value.last_access_time)}, {"stats", catalog_statistics(value.stats)}});
    }
    return result + ']';
}
inline std::string bound(const std::optional<duckdb::Value> &value) {
    return value ? object({{"type", quote(value->type().ToString())}, {"literal", quote(value->ToSQLString())}}) : "null";
}
inline std::string statistics(const std::optional<Statistics> &value) {
    if (!value) return "null";
    std::vector<std::string> entries;
    for (const auto &entry : value->attribute_stats.iterator()) {
        const auto &column = entry.second;
        entries.push_back(object({{"attribute", entry.first->to_json()},
            {"columnStat", object({{"distinctCount", optional_count(column.distinct_count)}, {"min", bound(column.min)}, {"max", bound(column.max)},
                {"nullCount", optional_count(column.null_count)}, {"avgLen", optional_length(column.avg_len)}, {"maxLen", optional_length(column.max_len)},
                {"histogram", histogram(column.histogram)}, {"version", std::to_string(column.version)}})}}));
    }
    std::sort(entries.begin(), entries.end());
    std::string attributes = "[";
    for (const auto &entry : entries) { if (attributes.size() > 1) attributes += ','; attributes += entry; }
    return object({{"sizeInBytes", value->size_in_bytes.convert_to<std::string>()}, {"rowCount", optional_count(value->row_count)},
        {"attributeStats", attributes + ']'}, {"isRuntime", value->is_runtime ? "true" : "false"}});
}
} // namespace lemo::catalyst::catalog_metadata_description
