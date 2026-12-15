// Licensed under the Apache License, Version 2.0.
// Spark 4.0.1 InsertIntoHadoopFsRelationCommand.scala,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/insert_into_hadoop_fs_relation_command.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include "lemo/catalyst/plans/logical/catalog_metadata_description.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <limits>
#include <set>
#include <regex>
#include <locale>

namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
template<class T> size_t mix(size_t seed, const T &value) {
    return seed ^ (std::hash<T>{}(value) + size_t(0x9e3779b9) + (seed << 6) + (seed >> 2));
}
size_t strings_hash(const std::vector<std::string> &values) {
    size_t hash = 0; for (const auto &value : values) hash = mix(hash, value); return hash;
}
size_t mapping_hash(const std::map<std::string, std::string> &values) {
    size_t hash = 0;
    for (const auto &value : values) { hash = mix(hash, value.first); hash = mix(hash, value.second); }
    return hash;
}
std::vector<std::string> partition_names(const c::LogicalPlan::Attributes &columns) {
    std::vector<std::string> names;
    for (const auto &column : columns) names.push_back(column->name());
    return names;
}
bool same_attributes(const c::LogicalPlan::Attributes &left, const c::LogicalPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
const char *save_mode_name(sql::SaveMode mode) {
    switch (mode) {
    case sql::SaveMode::Append: return "Append";
    case sql::SaveMode::Overwrite: return "Overwrite";
    case sql::SaveMode::Ignore: return "Ignore";
    case sql::SaveMode::ErrorIfExists: return "ErrorIfExists";
    }
    return "Unsupported";
}
sql::internal::PartitionOverwriteMode overwrite_option(std::string value) {
    // The source enumeration has precisely these two ASCII identifiers. No
    // process locale or unknown-value fallback may change overwrite scope.
    for (auto &character : value) {
        if (character >= 'a' && character <= 'z') character = char(character - 'a' + 'A');
    }
    if (value == "STATIC") return sql::internal::PartitionOverwriteMode::STATIC;
    if (value == "DYNAMIC") return sql::internal::PartitionOverwriteMode::DYNAMIC;
    throw std::invalid_argument("Unknown partitionOverwriteMode: " + value);
}
InsertIntoHadoopFsRelationHost::Ptr require_host(InsertIntoHadoopFsRelationHost::Ptr host) {
    if (!host) throw UnsupportedQueryExecutionPath("actual file-relation insert Session/filesystem/catalog host unavailable");
    return host;
}
} // namespace

InsertIntoHadoopFsRelationCommand::GCArgs InsertIntoHadoopFsRelationCommand::prepare(
        PlanningOwnerAccess &access, std::string output_path, TablePartitionSpec static_partitions,
        bool if_not_exists, Attributes partition_columns, std::optional<c::BucketSpec> bucket,
        FileFormat::Ptr format, WriteOptions options, c::LogicalPlan::Ptr query, sql::SaveMode mode,
        std::optional<c::CatalogTable> table, CacheFileIndex::Ptr index,
        std::vector<std::string> output_names, InsertIntoHadoopFsRelationHost::Ptr host) {
    if (output_path.empty() || !format || !query)
        throw std::invalid_argument("file-relation insert requires actual output path, FileFormat and query");
    if (static_partitions.size() > size_t(std::numeric_limits<int32_t>::max()))
        throw std::length_error("file-relation insert static partition count exceeds source Int domain");
    StoredAttributes attributes;
    for (const auto &attribute : partition_columns) {
        if (!attribute) throw std::invalid_argument("file-relation insert has no actual partition attribute");
        attributes.push_back(access.member(attribute));
    }
    std::optional<c::QualifiedNative<c::BucketSpec>> stored_bucket;
    if (bucket) stored_bucket.emplace(c::qualify_native(std::move(*bucket)));
    std::optional<c::QualifiedNative<c::CatalogTable>> stored_table;
    if (table) stored_table.emplace(c::qualify_native(std::move(*table)));
    return {capture_origin(), prepare_children(access, {query}), Fields({std::move(output_path),
        std::move(static_partitions), if_not_exists, std::move(attributes), std::move(stored_bucket),
        access.member(format), std::move(options), mode, std::move(stored_table), access.member(index),
        std::move(output_names), access.member(host)})};
}
InsertIntoHadoopFsRelationCommand::Attributes InsertIntoHadoopFsRelationCommand::partition_columns() const {
    auto access = c::CurrentAccess::get();
    return c::FieldRead<StoredAttributes>::read(access, fields_.get<3>());
}
std::optional<c::BucketSpec> InsertIntoHadoopFsRelationCommand::bucket_spec() const {
    const auto &bucket = fields_.get<4>();
    return bucket ? std::optional<c::BucketSpec>(bucket->get()) : std::nullopt;
}
std::optional<c::CatalogTable> InsertIntoHadoopFsRelationCommand::catalog_table() const {
    const auto &table = fields_.get<8>();
    return table ? std::optional<c::CatalogTable>(table->get()) : std::nullopt;
}
bool InsertIntoHadoopFsRelationCommand::dynamic_partition_overwrite() const {
    std::lock_guard<std::recursive_mutex> lock(dynamic_overwrite_mutex_);
    if (!dynamic_partition_overwrite_) {
        const c::CaseInsensitiveStringMap parameters(options());
        const auto override_mode = parameters.get("partitionOverwriteMode");
        const auto configuration = sql::internal::SQLConf::get();
        if (!configuration) throw UnsupportedQueryExecutionPath("file-relation insert requires actual SQLConf");
        const auto overwrite_mode = override_mode ? overwrite_option(*override_mode) : configuration->partition_overwrite_mode();
        dynamic_partition_overwrite_ = overwrite_mode == sql::internal::PartitionOverwriteMode::DYNAMIC &&
            mode() == sql::SaveMode::Overwrite && static_partitions().size() < partition_columns().size();
    }
    return *dynamic_partition_overwrite_;
}
c::SortOrder::Ordering InsertIntoHadoopFsRelationCommand::required_ordering() const {
    if (static_partitions().size() > size_t(std::numeric_limits<int32_t>::max()))
        throw std::length_error("file-relation insert static partition count exceeds source Int domain");
    const auto adapter = host();
    return FileWriteUtils::get_sort_order(output_columns(), partition_columns(), bucket_spec(), options(),
        int32_t(static_partitions().size()), adapter ? adapter->bucket_expression_factory() : FileBucketExpressionFactory::Ptr{});
}
std::map<TablePartitionSpec, std::string> InsertIntoHadoopFsRelationCommand::custom_partition_locations(
        InsertFileSystem::Ptr filesystem, const c::CatalogTable &table, const std::string &qualified_output,
        const std::vector<InsertCatalogPartition> &partitions) const {
    const auto adapter = require_host(host());
    std::map<TablePartitionSpec, std::string> result;
    for (const auto &partition : partitions) {
        const auto fragment = adapter->partition_path_fragment(partition.spec, table.partition_column_names);
        const auto expected = filesystem->suffix(qualified_output, "/" + fragment);
        const auto catalog_location = filesystem->qualify(partition.location);
        if (expected != catalog_location) result.insert_or_assign(partition.spec, catalog_location);
    }
    return result;
}
void InsertIntoHadoopFsRelationCommand::delete_matching_partitions(InsertFileSystem::Ptr filesystem,
        const std::string &qualified_output, const std::map<TablePartitionSpec, std::string> &custom,
        FileCommitProtocol::Ptr committer) const {
    const auto adapter = require_host(host());
    std::string prefix;
    if (!static_partitions().empty()) {
        prefix = "/";
        bool first = true;
        for (const auto &column : partition_columns()) {
            const auto found = static_partitions().find(column->name());
            if (found == static_partitions().end()) continue;
            if (!first) prefix += '/';
            prefix += adapter->partition_path_component(column->name(), found->second);
            first = false;
        }
    }
    const auto static_path = filesystem->suffix(qualified_output, prefix);
    if (filesystem->exists(static_path) && !adapter->delete_with_job(committer, filesystem, static_path, true))
        throw std::runtime_error("Cannot clear output directory: " + static_path);
    // The source assertion happens after deleting the static prefix and before
    // each custom deletion; do not move it into an eager validation pass.
    for (const auto &partition : custom) {
        for (const auto &entry : static_partitions()) {
            const auto found = partition.first.find(entry.first);
            if (found == partition.first.end() || found->second != entry.second)
                throw std::logic_error("Custom partition location did not match static partitioning keys");
        }
        if (filesystem->exists(partition.second) && !adapter->delete_with_job(committer, filesystem, partition.second, true))
            throw std::runtime_error("Cannot clear partition directory: " + partition.second);
    }
}
CollectedPlanResult::Ptr InsertIntoHadoopFsRelationCommand::run(QueryExecutionSession::Ptr session,
        SparkPlan::Ptr physical_child) const {
    if (!session || !physical_child) throw std::invalid_argument("file-relation insert requires its actual Session and physical child");
    const auto adapter = require_host(host());
    const auto session_conf = session->sql_conf();
    const auto configuration = sql::internal::SQLConf::get();
    if (!session_conf || !configuration) throw UnsupportedQueryExecutionPath("file-relation insert requires actual SQLConf");
    if (!file_format()->allow_duplicated_column_names())
        adapter->check_column_name_duplication(output_column_names(), session_conf->case_sensitive_analysis());
    if (!configuration->allow_collations_in_map_keys()) adapter->check_no_collations_in_map_keys(query()->schema());

    const auto job = adapter->hadoop_conf_with_options(session, options());
    const auto filesystem = adapter->filesystem(output_path(), job);
    if (!filesystem) throw UnsupportedQueryExecutionPath("actual output filesystem unavailable");
    const auto qualified_output = filesystem->qualify(output_path());
    const auto table = catalog_table();
    const bool tracked = session_conf->manage_filesource_partitions() && table &&
        !table->partition_column_names.empty() && table->tracks_partitions_in_catalog;
    std::vector<InsertCatalogPartition> matching;
    std::vector<TablePartitionSpec> initially_matching;
    std::map<TablePartitionSpec, std::string> custom;
    if (tracked) {
        matching = adapter->list_partitions(session, *table, static_partitions());
        for (const auto &partition : matching) initially_matching.push_back(partition.spec);
        custom = custom_partition_locations(filesystem, *table, qualified_output, matching);
    }
    const auto job_id = adapter->new_job_id();
    const auto committer = adapter->instantiate_committer(session, session_conf->file_commit_protocol_class(),
        job_id, output_path(), dynamic_partition_overwrite());
    if (!committer) throw UnsupportedQueryExecutionPath("actual registered file commit protocol unavailable");

    // Necessary native boundary preflight: a synchronous owner may not delete
    // existing directories and only then discover that write completion needs
    // forbidden owner reentry or an already-finalizing second commit adapter.
    // Resolve the actual runtime/committer compatibility before any mutation.
    FileFormatWriterRuntime::Ptr runtime;
    const auto require_write_scope = [&] {
        adapter->require_compatible_driver_scope(session);
        if (!runtime) runtime = adapter->writer_runtime(session);
        if (!runtime) throw UnsupportedQueryExecutionPath("actual deferred-commit file writer runtime unavailable");
        runtime->require_synchronous_driver_scope(session);
    };
    bool insert = true;
    if (mode() != sql::SaveMode::Append) {
        const bool path_exists = filesystem->exists(qualified_output);
        switch (mode()) {
        case sql::SaveMode::ErrorIfExists:
            if (path_exists) throw c::AnalysisException("PATH_ALREADY_EXISTS", "", {{"outputPath", qualified_output}}, origin(),
                "Path already exists: " + qualified_output);
            break;
        case sql::SaveMode::Overwrite:
            if (path_exists) {
                if (if_partition_not_exists() && !matching.empty()) insert = false;
                else if (!dynamic_partition_overwrite()) {
                    require_write_scope();
                    delete_matching_partitions(filesystem, qualified_output, custom, committer);
                }
            }
            break;
        case sql::SaveMode::Ignore: insert = !path_exists; break;
        default: throw std::runtime_error("Unsupported save mode for file relation: " + std::string(save_mode_name(mode())));
        }
    }
    if (insert) {
        require_write_scope();
        const auto refresh_partitions = [&](const std::set<std::string> &paths) {
            std::set<TablePartitionSpec> updated;
            for (const auto &path : paths) updated.insert(adapter->parse_partition_path_fragment(path));
            if (!tracked) return;
            const std::set<TablePartitionSpec> initial(initially_matching.begin(), initially_matching.end());
            std::vector<TablePartitionSpec> added;
            for (const auto &partition : updated) if (!initial.count(partition)) added.push_back(partition);
            if (!added.empty()) adapter->add_partitions(session, table->identifier, added, true);
            if (mode() == sql::SaveMode::Overwrite && !dynamic_partition_overwrite()) {
                std::vector<TablePartitionSpec> deleted;
                for (const auto &partition : initial) if (!updated.count(partition)) deleted.push_back(partition);
                if (!deleted.empty()) adapter->drop_partitions(session, table->identifier, deleted, true, false, true);
            }
        };
        const auto committed_output = dynamic_partition_overwrite() ?
            filesystem->qualify(adapter->staging_directory(output_path(), job_id)) : qualified_output;
        auto access = c::CurrentAccess::get();
        const auto tracker = c::NodeFactory<BasicWriteJobStatsTrackerPlan>::make(access, metrics(session), runtime);
        const auto updated = FileFormatWriter::write(access, session, physical_child, file_format(), committer,
            FileFormatOutputSpec{committed_output, custom, output_columns()}, job, partition_columns(), bucket_spec(),
            {tracker}, options(), runtime, int32_t(static_partitions().size()));
        if (updated.empty() && !static_partitions().empty() && partition_columns().size() == static_partitions().size()) {
            refresh_partitions({adapter->partition_path_fragment(static_partitions(), partition_names(partition_columns()))});
        } else {
            refresh_partitions(updated);
        }
        if (const auto index = file_index()) index->refresh();
        const auto manager = session->cache_manager();
        if (!manager) throw UnsupportedQueryExecutionPath("actual shared cache manager unavailable after file write");
        // With an empty registry the source recache has no entries to visit.
        // No FileIndex/cache provider needs to be invented for that real miss.
        if (!manager->is_empty()) manager->recache_by_path(session, filesystem->qualified_cache_path(output_path()));
        if (table) adapter->update_table_stats(session, *table);
    }
    // Source skip emits only a diagnostic; there is no write or refresh on it.
    const auto empty = adapter->empty_command_result();
    if (!empty || empty->row_count() != 0 || !empty->types().empty())
        throw std::logic_error("file-relation insert requires an actual zero-row empty-schema native command result");
    return empty;
}
InsertIntoHadoopFsRelationCommand::Expressions InsertIntoHadoopFsRelationCommand::expression_arguments() const {
    const auto attributes = partition_columns(); return {attributes.begin(), attributes.end()};
}
c::LogicalPlan::Ptr InsertIntoHadoopFsRelationCommand::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("file-relation insert requires one logical query child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<InsertIntoHadoopFsRelationCommand>::make(access, output_path(), static_partitions(),
        if_partition_not_exists(), partition_columns(), bucket_spec(), file_format(), options(), children[0], mode(),
        catalog_table(), file_index(), output_column_names(), host());
}
c::LogicalPlan::Ptr InsertIntoHadoopFsRelationCommand::copy_with_expressions(Expressions expressions) const {
    auto access = c::CurrentAccess::get();
    Attributes attributes;
    for (const auto &expression : expressions) {
        const auto attribute = access.cast<const c::Attribute>(expression);
        if (!attribute) throw std::invalid_argument("file-relation insert partition expression is not an Attribute");
        attributes.push_back(attribute);
    }
    if (attributes.size() != partition_columns().size()) throw std::invalid_argument("file-relation insert partition expression arity");
    return c::NodeFactory<InsertIntoHadoopFsRelationCommand>::make(access, output_path(), static_partitions(),
        if_partition_not_exists(), attributes, bucket_spec(), file_format(), options(), query(), mode(),
        catalog_table(), file_index(), output_column_names(), host());
}
bool InsertIntoHadoopFsRelationCommand::same_parameters(const c::LogicalPlan &plan) const {
    const auto *other = dynamic_cast<const InsertIntoHadoopFsRelationCommand *>(&plan);
    return other && output_path() == other->output_path() && static_partitions() == other->static_partitions() &&
        if_partition_not_exists() == other->if_partition_not_exists() && same_attributes(partition_columns(), other->partition_columns()) &&
        bucket_spec() == other->bucket_spec() && file_format() == other->file_format() && options() == other->options() &&
        mode() == other->mode() && catalog_table() == other->catalog_table() && file_index() == other->file_index() &&
        output_column_names() == other->output_column_names() && host() == other->host();
}
size_t InsertIntoHadoopFsRelationCommand::parameter_hash() const {
    auto access = c::CurrentAccess::get();
    auto hash = mix(mapping_hash(static_partitions()), output_path());
    hash = mix(hash, if_partition_not_exists());
    for (const auto &attribute : partition_columns()) hash = mix(hash, attribute->hash_code());
    if (const auto bucket = bucket_spec()) {
        hash = mix(hash, bucket->num_buckets); hash = mix(hash, strings_hash(bucket->bucket_column_names));
        hash = mix(hash, strings_hash(bucket->sort_column_names));
    }
    hash = mix(hash, access.identity_hash(file_format()));
    hash = mix(hash, mapping_hash(options())); hash = mix(hash, int(mode()));
    if (const auto table = catalog_table()) hash = mix(hash, table->hash_code());
    if (const auto index = file_index()) hash = mix(hash, access.identity_hash(index));
    if (const auto adapter = host()) hash = mix(hash, access.identity_hash(adapter));
    return mix(hash, strings_hash(output_column_names()));
}
namespace {
// Compiler diagnostics for the twelve source Product fields. The native host
// is an execution binding, not a thirteenth source field or a provider callback.
std::string insert_sequence(const std::vector<std::string> &items, int32_t maximum) {
    const auto count = std::min(items.size(), c::diagnostic_field_count(maximum));
    std::string text = "[";
    for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += items[i]; }
    if (c::diagnostic_fields_truncated(items.size(), maximum)) {
        if (count) text += ", ";
        text += "... " + std::to_string(items.size() - count) + " more fields";
    }
    return text + ']';
}
WriteOptions insert_redacted_map(WriteOptions values) {
    const auto conf = sql::internal::SQLConf::get();
    const auto redact = [&](const std::string &key, const std::string &source_default, const std::string &native_pattern) {
        const auto configured = conf->get_conf_string(key, source_default).value_or(source_default);
        if (!configured.empty() && configured != source_default)
            throw c::UnsupportedMetadataOperation("custom Java SQLConf option redaction regex is not qualified");
        std::regex pattern; pattern.imbue(std::locale::classic());
        pattern.assign(configured.empty() ? "" : native_pattern, std::regex::ECMAScript | std::regex::icase);
        for (auto &entry : values)
            if (std::regex_search(entry.first, pattern) || std::regex_search(entry.second, pattern))
                entry.second = "*********(redacted)";
    };
    redact("spark.sql.redaction.options.regex", "(?i)url", "url");
    redact("spark.redaction.regex", "(?i)secret|password|token|access[.]?key", "secret|password|token|access[.]?key");
    return values;
}
std::string insert_map_display(const WriteOptions &values, int32_t maximum) {
    std::vector<std::string> items;
    for (const auto &entry : insert_redacted_map(values)) items.push_back(entry.first + '=' + entry.second);
    return insert_sequence(items, maximum);
}
std::string insert_attributes(const c::LogicalPlan::Attributes &attributes, bool json) {
    std::string text = "[";
    for (const auto &attribute : attributes) { if (text.size() > 1) text += ','; text += json ? attribute->to_json() : attribute->as_code(); }
    return text + ']';
}
std::string insert_bucket_code(const std::optional<c::BucketSpec> &bucket) {
    if (!bucket) return "None";
    using c::catalog_metadata_description::strings;
    return "Some(BucketSpec(" + std::to_string(bucket->num_buckets) + ',' + strings(bucket->bucket_column_names) + ',' + strings(bucket->sort_column_names) + "))";
}
std::string insert_strings_json(const std::vector<std::string> &values) {
    if (values.empty()) return "[]";
    return c::AnyTreeNode::quote_json(insert_sequence(values, sql::internal::SQLConf::get()->max_to_string_fields()));
}
std::string insert_bucket_json(const std::optional<c::BucketSpec> &bucket) {
    if (!bucket) return "null";
    return c::catalog_metadata_description::object({
        {"product-class", c::AnyTreeNode::quote_json("org.apache.spark.sql.catalyst.catalog.BucketSpec")},
        {"numBuckets", std::to_string(bucket->num_buckets)},
        {"bucketColumnNames", insert_strings_json(bucket->bucket_column_names)},
        {"sortColumnNames", insert_strings_json(bucket->sort_column_names)}});
}
bool insert_omit_serde() {
    auto value = duckdb::StringUtil::Lower(sql::internal::SQLConf::get()->get_conf_string(
        "spark.test.noSerdeInExplain", std::string("false")).value_or("false"));
    const std::string long_s = u8"\u017f";
    for (auto at = value.find(long_s); at != std::string::npos; at = value.find(long_s, at + 1)) value.replace(at, long_s.size(), "s");
    if (value == "true") return true;
    if (value == "false") return false;
    throw std::invalid_argument("invalid boolean spark.test.noSerdeInExplain");
}
}
std::string InsertIntoHadoopFsRelationCommand::arg_string(int32_t maximum) const {
    std::string result = output_path();
    const auto add = [&](const std::string &value) { result += ", " + value; };
    if (!static_partitions().empty()) add(insert_map_display(static_partitions(), maximum));
    add(if_partition_not_exists() ? "true" : "false");
    const auto columns = partition_columns();
    if (!columns.empty()) {
        std::vector<std::string> items;
        for (const auto &column : columns) items.push_back(column->simple_string(maximum));
        add(insert_sequence(items, maximum));
    }
    if (const auto bucket = bucket_spec()) {
        // Some(Product) uses the product's complete toString, not maxFields.
        const auto join_names = [](const std::vector<std::string> &names) {
            std::string text;
            for (const auto &name : names) { if (!text.empty()) text += ", "; text += name; }
            return text;
        };
        auto text = std::to_string(bucket->num_buckets) + " buckets, bucket columns: [" + join_names(bucket->bucket_column_names) + ']';
        if (!bucket->sort_column_names.empty()) text += ", sort columns: [" + join_names(bucket->sort_column_names) + ']';
        add(text);
    }
    add("FileFormat@" + std::to_string(c::CurrentAccess::get().identity_hash(file_format())));
    if (!options().empty()) add(insert_map_display(options(), maximum));
    // The ordinary query child is omitted from TreeNode.argString.
    add(save_mode_name(mode()));
    if (const auto table = catalog_table()) {
        add(table->identifier.to_string());
        if (table->storage.serde && !insert_omit_serde()) add(*table->storage.serde);
    }
    if (const auto index = file_index()) add("FileIndex@" + std::to_string(c::CurrentAccess::get().identity_hash(index)));
    const auto names = output_column_names();
    if (!names.empty()) add(insert_sequence(names, maximum));
    return result;
}
std::string InsertIntoHadoopFsRelationCommand::code_arguments() const {
    using c::catalog_metadata_description::properties;
    const auto table = catalog_table(); const auto index = file_index();
    return c::AnyTreeNode::quote_json(output_path()) + ',' + properties(static_partitions()) + ',' +
        (if_partition_not_exists() ? "true" : "false") + ',' + insert_attributes(partition_columns(), false) + ',' +
        insert_bucket_code(bucket_spec()) + ",FileFormat@" + std::to_string(c::CurrentAccess::get().identity_hash(file_format())) + ',' +
        properties(options()) + ',' + query()->as_code() + ',' + save_mode_name(mode()) + ',' +
        (table ? "Some(" + c::catalog_metadata_description::table(*table) + ')' : "None") + ',' +
        (index ? "Some(FileIndex@" + std::to_string(c::CurrentAccess::get().identity_hash(index)) + ')' : "None") + ',' +
        c::catalog_metadata_description::strings(output_column_names());
}
InsertIntoHadoopFsRelationCommand::JsonFields InsertIntoHadoopFsRelationCommand::json_fields() const {
    const auto table = catalog_table();
    // Hadoop Path, FileFormat, Java SaveMode and FileIndex are opaque in source
    // TreeNode.parseToJson. Maps are JNull; native children remain expanded.
    return {{"outputPath", "null"}, {"staticPartitions", "null"},
        {"ifPartitionNotExists", if_partition_not_exists() ? "true" : "false"},
        {"partitionColumns", insert_attributes(partition_columns(), true)}, {"bucketSpec", insert_bucket_json(bucket_spec())},
        {"fileFormat", "null"}, {"options", "null"}, {"query", query()->to_json()}, {"mode", "null"},
        {"catalogTable", table ? c::catalog_metadata_description::table(*table) : "null"}, {"fileIndex", "null"},
        {"outputColumnNames", insert_strings_json(output_column_names())}};
}
} // namespace lemo::execution::datasources
