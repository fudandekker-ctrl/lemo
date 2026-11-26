// Apache Spark 4.0.1 HadoopFsRelation.scala. Apache License 2.0.
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include <duckdb/common/string_util.hpp>
#include <cmath>
#include <limits>
namespace lemo::execution::datasources {
namespace c = catalyst;
HadoopFsRelation::GCArgs HadoopFsRelation::prepare(PlanningOwnerAccess &access, FileIndex::Ptr index,
        c::PlanSchema partition, c::PlanSchema data, std::optional<c::BucketSpec> bucket,
        FileFormat::Ptr format, std::map<std::string,std::string> options, QueryExecutionSession::Ptr session) {
    if (!index || !format || !session) throw std::invalid_argument("HadoopFsRelation requires actual location, format and Session");
    const bool case_sensitive = session->sql_conf()->case_sensitive_analysis();
    auto key = [case_sensitive](const std::string &name) { return case_sensitive ? name : duckdb::StringUtil::Lower(name); };
    std::map<std::string,c::StructField> overlaps;
    for (const auto &part : partition.fields) {
        for (const auto &field : data.fields) if (key(field.name) == key(part.name)) {
            overlaps.insert_or_assign(key(part.name), part); break;
        }
    }
    c::PlanSchema merged;
    for (const auto &field : data.fields) {
        auto found = overlaps.find(key(field.name));
        merged.fields.push_back(found == overlaps.end() ? field : found->second);
    }
    for (const auto &field : partition.fields) if (!overlaps.count(key(field.name))) merged.fields.push_back(field);
    HadoopFsRelationMetadata metadata{std::move(partition),std::move(data),std::move(merged),
        std::move(overlaps),std::move(bucket),std::move(options)};
    return {Fields({access.member(index),c::qualify_native(std::move(metadata)),access.member(format),access.member(session)})};
}
HadoopFsRelation::Ptr HadoopFsRelation::with_data_schema(c::PlanSchema schema) const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<HadoopFsRelation>::make(access,location(),partition_schema(),std::move(schema),
        bucket_spec(),file_format(),options(),spark_session());
}
int64_t HadoopFsRelation::size_in_bytes() const {
    // JVM Double.toLong saturates and truncates; it never rounds to nearest.
    const double value = static_cast<double>(location()->size_in_bytes()) * spark_session()->sql_conf()->file_compression_factor();
    if (std::isnan(value)) return 0;
    if (value >= static_cast<double>(std::numeric_limits<int64_t>::max())) return std::numeric_limits<int64_t>::max();
    if (value <= static_cast<double>(std::numeric_limits<int64_t>::min())) return std::numeric_limits<int64_t>::min();
    return static_cast<int64_t>(value);
}
std::string HadoopFsRelation::to_string() const {
    auto name = file_format()->short_name();
    return name ? *name : "HadoopFiles";
}
bool HadoopFsRelation::equals(const BaseRelation &base) const {
    auto other = dynamic_cast<const HadoopFsRelation *>(&base);
    return other && location()->equals(*other->location()) && partition_schema().fields == other->partition_schema().fields &&
        data_schema().fields == other->data_schema().fields && bucket_spec() == other->bucket_spec() &&
        file_format() == other->file_format() && options() == other->options();
}
size_t HadoopFsRelation::hash_code() const {
    size_t result = location()->hash_code();
    auto mix = [&](size_t value) { result = result * 31 + value; };
    for (const auto &field : partition_schema().fields) mix(field.hash_code());
    for (const auto &field : data_schema().fields) mix(field.hash_code());
    if (auto bucket = bucket_spec()) {
        mix(std::hash<int32_t>{}(bucket->num_buckets));
        for (const auto &name : bucket->bucket_column_names) mix(std::hash<std::string>{}(name));
        for (const auto &name : bucket->sort_column_names) mix(std::hash<std::string>{}(name));
    }
    auto access = c::CurrentAccess::get(); mix(access.identity_hash(file_format()));
    for (const auto &entry : options()) { mix(std::hash<std::string>{}(entry.first)); mix(std::hash<std::string>{}(entry.second)); }
    return result;
}
}
