// Spark 4.0.1 Hive LP descriptions; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/execution/command/create_data_source_table_as_select_command.hpp"
#include "lemo/execution/datasources/file_write_support.hpp"
#include "lemo/execution/datasources/file_format.hpp"
#include <set>
#include "lemo/execution/datasources/write_files.hpp"
namespace lemo::catalyst {
// Exact CatalogStorageFormat is six owned optional-string/map/scalar fields;
// it has no graph pointers, callbacks, native extensions or virtual payloads.
template<> struct NativeQualification<CatalogStorageFormat> {
    static CatalogStorageFormat prepare(CatalogStorageFormat value) { return value; }
    static void validate(const CatalogStorageFormat &) {}
};
}
namespace lemo::execution::hive {
namespace c = catalyst;
class HiveTempPathDescription : public PlanningHeapObject {
protected: explicit HiveTempPathDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class HiveHadoopConfigurationDescription : public PlanningHeapObject {
protected: explicit HiveHadoopConfigurationDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class SaveAsHiveFileRole { public: virtual ~SaveAsHiveFileRole() = default; };
// The source trait's DataWritingCommand role composes with FileWriteCommand.
// Hive file-format/commit/staging execution remains unavailable in this port.
template<class Base> class SaveAsHiveFile : public Base, public SaveAsHiveFileRole {
protected:
    using Base::Base;
    using CustomPartitionLocations = std::map<datasources::TablePartitionSpec, std::string>;
    std::set<std::string> save_as_hive_file(QueryExecutionSession::Ptr, SparkPlan::Ptr,
            PlanningBorrow<const HiveHadoopConfigurationDescription>, datasources::FileFormat::Ptr,
            std::string, CustomPartitionLocations = {}, c::LogicalPlan::Attributes = {},
            std::optional<c::BucketSpec> = {}, datasources::WriteOptions = {}) const {
        throw c::UnsupportedMetadataOperation("native Hive FileFormatWriter/commit/staging backend is unavailable");
    }
};
namespace hive_write_description {
using PartitionValue = std::optional<std::optional<std::string>>;
using PartitionMap = std::map<std::string, PartitionValue>;
inline std::string storage_json(const c::CatalogStorageFormat &s) {
    using command::table_description_detail::json;
    return "{\"locationUri\":" + json(s.location_uri) + ",\"inputFormat\":" + json(s.input_format) + ",\"outputFormat\":" + json(s.output_format) +
        ",\"serde\":" + json(s.serde) + ",\"compressed\":" + json(s.compressed) + ",\"properties\":" + json(s.properties) + '}';
}
inline std::string partitions_json(const PartitionMap &partitions) {
    std::string text = "{";
    for (const auto &entry : partitions) {
        if (text.size() > 1) text += ',';
        text += c::AnyTreeNode::quote_json(entry.first) + ':';
        if (!entry.second) text += "null";
        else text += "{\"defined\":true,\"value\":" + (*entry.second ? c::AnyTreeNode::quote_json(**entry.second) : "null") + '}';
    }
    return text + '}';
}
template<class T> std::string identity(PlanningBorrow<const T> ref) { return "{\"identity\":" + std::to_string(c::CurrentAccess::get().identity_hash(ref)) + '}'; }
inline std::string attributes_json(const c::LogicalPlan::Attributes &attributes, bool json) { std::string text = "["; for (auto attr : attributes) { if (text.size() > 1) text += ','; text += json ? attr->to_json() : attr->as_code(); } return text + ']'; }
inline std::string bucket_json(const std::optional<c::BucketSpec> &bucket) {
    using command::table_description_detail::json;
    return bucket ? "{\"numBuckets\":" + std::to_string(bucket->num_buckets) + ",\"bucketColumnNames\":" + json(bucket->bucket_column_names) + ",\"sortColumnNames\":" + json(bucket->sort_column_names) + '}' : "null";
}
}
class V1WritesHiveUtils {
public:
    static std::map<std::string, std::string> get_partition_spec(const hive_write_description::PartitionMap &partitions) {
        std::map<std::string, std::string> result;
        for (const auto &entry : partitions) result.emplace(entry.first, !entry.second ? "" : !*entry.second ? "__HIVE_DEFAULT_PARTITION__" : **entry.second);
        return result;
    }
    static std::map<std::string, std::string> get_options_with_hive_bucket_write(const std::optional<c::BucketSpec> &bucket) {
        return bucket ? std::map<std::string, std::string>{{"__hive_compatible_bucketed_table_insertion__", "true"}} : std::map<std::string, std::string>{};
    }
};
class CreateHiveTableAsSelectCommand final : public command::LeafRunnableCommand, public c::CTEInChildrenMarker {
    using Fields = c::PlanningFields<c::QualifiedNative<c::CatalogTable>, cppgc::Member<const c::LogicalPlan>, std::vector<std::string>, sql::SaveMode>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; }; friend struct c::NodeFactory<CreateHiveTableAsSelectCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, c::CatalogTable table, Ptr query, std::vector<std::string> names, sql::SaveMode mode) {
        if (!query || !query->resolved()) throw std::invalid_argument("Hive CTAS query must be resolved");
        return {capture_origin(), c::LeafLike<command::RunnableCommand>::prepare_children(access, {}), Fields({c::qualify_native(std::move(table)), access.member(query), std::move(names), mode})};
    }
public:
    CreateHiveTableAsSelectCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const c::CatalogTable &table_desc() const { return fields_.get<0>().get(); }
    Ptr query() const { return c::CurrentAccess::get().local(fields_.get<1>()); }
    const std::vector<std::string> &output_column_names() const { return fields_.get<2>(); }
    sql::SaveMode mode() const { return fields_.get<3>(); }
    const c::TableIdentifier &table_identifier() const { return table_desc().identifier; }
    std::vector<AnyPtr> inner_children() const override { return {query()}; }
    Ptr with_cte_defs(const c::WithCTE::Definitions &definitions) const override { auto access = c::CurrentAccess::get(); return c::NodeFactory<CreateHiveTableAsSelectCommand>::make(access, table_desc(), c::NodeFactory<c::WithCTE>::make(access, query(), definitions), output_column_names(), mode()); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("Hive CTAS LP has no enabled catalog/create/insert/cleanup consumer"); }
    std::string node_name() const override { return "CreateHiveTableAsSelectCommand"; }
    std::string arg_string(int32_t) const override { if (!table_identifier().database) throw std::invalid_argument("Hive CTAS table requires database for diagnostic"); return "[Database: " + *table_identifier().database + ", TableName: " + table_identifier().table + ']'; }
    std::string code_arguments() const override { return command::table_creation_detail::table_json(table_desc()) + ',' + query()->as_code() + ',' + command::table_description_detail::json(output_column_names()) + ',' + command::ctas_description_detail::mode_json(mode()); }
    JsonFields json_fields() const override { return {{"tableDesc", command::table_creation_detail::table_json(table_desc())}, {"query", query()->to_json()}, {"outputColumnNames", command::table_description_detail::json(output_column_names())}, {"mode", command::ctas_description_detail::mode_json(mode())}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("Hive CTAS is a leaf"); auto access = c::CurrentAccess::get(); return c::NodeFactory<CreateHiveTableAsSelectCommand>::make(access, table_desc(), query(), output_column_names(), mode()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("Hive CTAS has no Product expressions"); return copy_with_children({}); }
    bool same_parameters(const c::LogicalPlan &plan) const override { const auto &other = static_cast<const CreateHiveTableAsSelectCommand &>(plan); return table_desc() == other.table_desc() && query()->fast_equals(*other.query()) && output_column_names() == other.output_column_names() && mode() == other.mode(); }
    size_t parameter_hash() const override { size_t hash = table_desc().hash_code() ^ query()->hash_code() ^ static_cast<size_t>(mode()); for (const auto &name : output_column_names()) hash = hash * 31U + std::hash<std::string>{}(name); return hash; }
private: Fields fields_;
};
class InsertIntoHiveDirCommand final : public SaveAsHiveFile<command::DataWritingCommand>, public V1WritesHiveUtils {
    using Base = SaveAsHiveFile<command::DataWritingCommand>;
    using Fields = c::PlanningFields<bool, c::QualifiedNative<c::CatalogStorageFormat>, bool, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; c::UnaryLike<c::Command>::PreparedChildren children; Fields fields; }; friend struct c::NodeFactory<InsertIntoHiveDirCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, bool local, c::CatalogStorageFormat storage, Ptr query, bool overwrite, std::vector<std::string> names) {
        return {capture_origin(), c::UnaryLike<c::Command>::prepare_children(access, {std::move(query)}), Fields({local, c::qualify_native(std::move(storage)), overwrite, std::move(names)})};
    }
public:
    InsertIntoHiveDirCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool is_local() const { return fields_.get<0>(); }
    const c::CatalogStorageFormat &storage() const { return fields_.get<1>().get(); }
    bool overwrite() const { return fields_.get<2>(); }
    std::vector<std::string> output_column_names() const override { return fields_.get<3>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr, SparkPlan::Ptr) const override { throw std::logic_error("Hive directory LP has no enabled write/staging/cleanup consumer"); }
    std::string node_name() const override { return "InsertIntoHiveDirCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return std::string(is_local() ? "true" : "false") + ',' + hive_write_description::storage_json(storage()) + ',' + query()->as_code() + ',' + (overwrite() ? "true" : "false") + ',' + command::table_description_detail::json(output_column_names()); }
    JsonFields json_fields() const override { return {{"isLocal", is_local() ? "true" : "false"}, {"storage", hive_write_description::storage_json(storage())}, {"query", query()->to_json()}, {"overwrite", overwrite() ? "true" : "false"}, {"outputColumnNames", command::table_description_detail::json(output_column_names())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("Hive directory requires query child"); auto access = c::CurrentAccess::get(); return c::NodeFactory<InsertIntoHiveDirCommand>::make(access, is_local(), storage(), children[0], overwrite(), output_column_names()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("Hive directory has no Product expressions"); return copy_with_children({query()}); }
    bool same_parameters(const c::LogicalPlan &plan) const override { const auto &other = static_cast<const InsertIntoHiveDirCommand &>(plan); return is_local() == other.is_local() && storage() == other.storage() && overwrite() == other.overwrite() && output_column_names() == other.output_column_names(); }
    size_t parameter_hash() const override { size_t hash = static_cast<size_t>(is_local()) ^ static_cast<size_t>(overwrite()); const auto &s = storage(); for (const auto &v : {s.location_uri, s.input_format, s.output_format, s.serde}) hash = hash * 31U + (v ? std::hash<std::string>{}(*v) + 1U : 0U); hash = hash * 31U + s.compressed; for (const auto &e : s.properties) hash = hash * 31U + std::hash<std::string>{}(e.first) + std::hash<std::string>{}(e.second); for (const auto &n : output_column_names()) hash = hash * 31U + std::hash<std::string>{}(n); return hash; }
private: Fields fields_;
};
class InsertIntoHiveTable final : public SaveAsHiveFile<datasources::FileWriteCommand>, public V1WritesHiveUtils {
    using Base = SaveAsHiveFile<datasources::FileWriteCommand>;
public: using PartitionMap = hive_write_description::PartitionMap;
private:
    using StoredAttributes = std::vector<cppgc::Member<const c::Attribute>>;
    using Fields = c::PlanningFields<c::QualifiedNative<c::CatalogTable>, PartitionMap, bool, bool, std::vector<std::string>, StoredAttributes,
        std::optional<c::QualifiedNative<c::BucketSpec>>, datasources::WriteOptions, cppgc::Member<const datasources::FileFormat>, cppgc::Member<const HiveTempPathDescription>, std::optional<datasources::TablePartitionSpec>>;
    struct GCArgs { PreparedOrigin origin; c::UnaryLike<c::Command>::PreparedChildren children; Fields fields; }; friend struct c::NodeFactory<InsertIntoHiveTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, c::CatalogTable table, PartitionMap partition, Ptr query, bool overwrite, bool if_missing,
            std::vector<std::string> names, Attributes columns, std::optional<c::BucketSpec> bucket, datasources::WriteOptions options,
            datasources::FileFormat::Ptr format, PlanningBorrow<const HiveTempPathDescription> path) {
        if (!format || !path) throw std::invalid_argument("Hive insert requires file format and temporary-path metadata references");
        StoredAttributes stored; for (auto attr : columns) { if (!attr) throw std::invalid_argument("null Hive partition column"); stored.push_back(access.member(attr)); }
        std::optional<c::QualifiedNative<c::BucketSpec>> stored_bucket; if (bucket) stored_bucket.emplace(c::qualify_native(std::move(*bucket)));
        return {capture_origin(), c::UnaryLike<c::Command>::prepare_children(access, {std::move(query)}), Fields({c::qualify_native(std::move(table)), std::move(partition), overwrite, if_missing, std::move(names), std::move(stored), std::move(stored_bucket), std::move(options), access.member(format), access.member(path), std::nullopt})};
    }
public:
    InsertIntoHiveTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const c::CatalogTable &table() const { return fields_.get<0>().get(); }
    const PartitionMap &partition() const { return fields_.get<1>(); }
    bool overwrite() const { return fields_.get<2>(); }
    bool if_partition_not_exists() const { return fields_.get<3>(); }
    std::vector<std::string> output_column_names() const override { return fields_.get<4>(); }
    Attributes partition_columns() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, fields_.get<5>()); }
    std::optional<c::BucketSpec> bucket_spec() const override { return fields_.get<6>() ? std::optional<c::BucketSpec>(fields_.get<6>()->get()) : std::nullopt; }
    const datasources::WriteOptions &options() const override { return fields_.get<7>(); }
    datasources::FileFormat::Ptr file_format() const override { return c::CurrentAccess::get().local(fields_.get<8>()); }
    auto hive_tmp_path() const { return c::CurrentAccess::get().local(fields_.get<9>()); }
    const datasources::TablePartitionSpec &static_partitions() const override {
        auto &cached = fields_.get<10>();
        if (!cached) { datasources::TablePartitionSpec result; for (const auto &entry : partition()) if (entry.second) {
            if (!*entry.second) throw c::UnsupportedMetadataOperation("static Hive Some(null) is not representable in native V1 string partition map");
            result.emplace(entry.first, **entry.second);
        } cached.emplace(std::move(result)); }
        return *cached;
    }
    c::SortOrder::Ordering required_ordering() const override { return datasources::FileWriteUtils::get_sort_order(output_columns(), partition_columns(), bucket_spec(), options()); }
    inline static const c::TreeNodeTag<std::monostate> by_ctas{"by_ctas"};
    static Ptr apply(PlanningOwnerAccess &, c::CatalogTable, PartitionMap, Ptr, bool, bool, std::vector<std::string>) {
        throw c::UnsupportedMetadataOperation("Hive LP factory requires unported Hive file-format/Hadoop/temporary-path preparation; no physical Hive consumer enabled");
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr, SparkPlan::Ptr) const override { throw std::logic_error("Hive insert LP has no enabled write/catalog/staging/cleanup consumer"); }
    std::string node_name() const override { return "InsertIntoHiveTable"; }
    std::string arg_string(int32_t limit) const override { return code_arguments(); }
    std::string code_arguments() const override { return command::table_creation_detail::table_json(table()) + ',' + hive_write_description::partitions_json(partition()) + ',' + query()->as_code() + ',' + (overwrite() ? "true" : "false") + ',' + (if_partition_not_exists() ? "true" : "false") + ',' + command::table_description_detail::json(output_column_names()) + ',' + hive_write_description::attributes_json(partition_columns(), false) + ',' + hive_write_description::bucket_json(bucket_spec()) + ',' + command::table_description_detail::json(options()) + ',' + hive_write_description::identity(file_format()) + ',' + hive_write_description::identity(hive_tmp_path()); }
    JsonFields json_fields() const override { return {{"table", command::table_creation_detail::table_json(table())}, {"partition", hive_write_description::partitions_json(partition())}, {"query", query()->to_json()}, {"overwrite", overwrite() ? "true" : "false"}, {"ifPartitionNotExists", if_partition_not_exists() ? "true" : "false"}, {"outputColumnNames", command::table_description_detail::json(output_column_names())}, {"partitionColumns", hive_write_description::attributes_json(partition_columns(), true)}, {"bucketSpec", hive_write_description::bucket_json(bucket_spec())}, {"options", command::table_description_detail::json(options())}, {"fileFormat", hive_write_description::identity(file_format())}, {"hiveTmpPath", hive_write_description::identity(hive_tmp_path())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { const auto attrs = partition_columns(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("Hive insert requires query child"); auto access = c::CurrentAccess::get(); return c::NodeFactory<InsertIntoHiveTable>::make(access, table(), partition(), children[0], overwrite(), if_partition_not_exists(), output_column_names(), partition_columns(), bucket_spec(), options(), file_format(), hive_tmp_path()); }
    Ptr copy_with_expressions(Expressions expressions) const override { auto access = c::CurrentAccess::get(); Attributes attrs; if (expressions.size() != partition_columns().size()) throw std::invalid_argument("Hive insert partition expression arity"); for (auto e : expressions) { const auto a = access.cast<const c::Attribute>(e); if (!a) throw std::invalid_argument("Hive partition requires Attribute"); attrs.push_back(a); } return c::NodeFactory<InsertIntoHiveTable>::make(access, table(), partition(), query(), overwrite(), if_partition_not_exists(), output_column_names(), attrs, bucket_spec(), options(), file_format(), hive_tmp_path()); }
    bool same_parameters(const c::LogicalPlan &plan) const override { const auto &other = static_cast<const InsertIntoHiveTable &>(plan); if (!(table() == other.table()) || partition() != other.partition() || overwrite() != other.overwrite() || if_partition_not_exists() != other.if_partition_not_exists() || output_column_names() != other.output_column_names() || (bucket_spec().has_value() != other.bucket_spec().has_value() || (bucket_spec() && !(*bucket_spec() == *other.bucket_spec()))) || options() != other.options() || file_format() != other.file_format() || hive_tmp_path() != other.hive_tmp_path()) return false; const auto lhs = partition_columns(), rhs = other.partition_columns(); if (lhs.size() != rhs.size()) return false; for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false; return true; }
    size_t parameter_hash() const override { auto access = c::CurrentAccess::get(); size_t hash = table().hash_code() ^ static_cast<size_t>(overwrite()) ^ static_cast<size_t>(if_partition_not_exists()) ^ access.identity_hash(file_format()) ^ access.identity_hash(hive_tmp_path()); for (const auto &e : partition()) { hash = hash * 31U + std::hash<std::string>{}(e.first); if (e.second) hash = hash * 31U + (*e.second ? std::hash<std::string>{}(**e.second) + 2U : 1U); } for (const auto &n : output_column_names()) hash = hash * 31U + std::hash<std::string>{}(n); for (auto a : partition_columns()) hash = hash * 31U + a->hash_code(); for (const auto &e : options()) hash = hash * 31U + std::hash<std::string>{}(e.first) + std::hash<std::string>{}(e.second); return hash; }
private: mutable Fields fields_;
};
} // namespace lemo::execution::hive
