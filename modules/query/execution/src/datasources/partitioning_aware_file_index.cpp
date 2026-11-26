// Spark 4.0.1 PartitioningAwareFileIndex.scala. Apache License 2.0.
#include "lemo/execution/datasources/partitioning_aware_file_index.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>
#include <cstring>
#include <set>
namespace lemo::execution::datasources {
namespace c = catalyst;
PartitioningAwareFileIndex::GCBase PartitioningAwareFileIndex::prepare_base(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session,const std::map<std::string,std::string> &parameters,
        std::optional<c::PlanSchema> schema,FileStatusCache::Ptr cache,FileIndexProvider::Ptr provider) {
    if (!session || !provider) throw std::invalid_argument("file index requires actual Session and filesystem/native provider");
    if (!cache) cache = FileStatusCache::noop(access); // source explicit default NoopCache
    StoredSchema stored;
    if (schema) stored.emplace(c::qualify_native(std::move(*schema)));
    auto filters = c::NodeFactory<PathFilters>::make(access,parameters,session->sql_conf()->session_local_time_zone(),provider->path_filter_provider());
    return GCBase({access.member(session),parameters,std::move(stored),access.member(cache),access.member(provider),access.member(filters)});
}
bool PartitioningAwareFileIndex::recursive_file_lookup() const { return c::CaseInsensitiveStringMap(parameters()).get_boolean("recursiveFileLookup",false); }
bool PartitioningAwareFileIndex::match_path_pattern(const FileStatusWithMetadata &file) const {
    return c::CurrentAccess::get().local(fields_.get<5>())->accept(file);
}
bool PartitioningAwareFileIndex::is_data_path(const std::string &name) {
    return !((!name.empty() && name[0] == '_' && name.find('=') == std::string::npos) || (!name.empty() && name[0] == '.'));
}
std::vector<QualifiedCachePath> PartitioningAwareFileIndex::root_paths(const QualifiedCachePath &resource) const {
    std::vector<QualifiedCachePath> result;
    for (const auto &path : static_cast<const FileIndex *>(this)->root_paths()) result.push_back(provider()->qualify_for_cache(path,resource));
    return result;
}
std::vector<FileStatusWithMetadata> PartitioningAwareFileIndex::all_files() const {
    std::vector<FileStatusWithMetadata> files;
    if (partition_schema().fields.empty() && !recursive_file_lookup()) {
        for (const auto &path : static_cast<const FileIndex *>(this)->root_paths()) {
            auto info = provider()->path_info(path,parameters());
            auto qualified = info.qualified_path;
            if (info.is_root && !info.is_absolute && (qualified.empty() || qualified.back() != '/')) qualified += '/';
            auto dir = leaf_dir_to_children_files().find(qualified);
            if (dir != leaf_dir_to_children_files().end()) files.insert(files.end(),dir->second.begin(),dir->second.end());
            else {
                auto file = std::find_if(leaf_files().begin(),leaf_files().end(),[&](const auto &file) { return file.path == qualified; });
                if (file != leaf_files().end()) files.push_back(*file);
            }
        }
    } else files = leaf_files();
    files.erase(std::remove_if(files.begin(),files.end(),[&](const auto &file) { return !match_path_pattern(file); }),files.end());
    return files;
}
std::vector<std::string> PartitioningAwareFileIndex::input_files() const {
    std::vector<std::string> result;
    // Actual filesystem provider supplies already URL-encoded qualified paths.
    for (const auto &file : all_files()) result.push_back(file.path);
    return result;
}
int64_t PartitioningAwareFileIndex::size_in_bytes() const {
    uint64_t sum = 0; for (const auto &file : all_files()) sum += static_cast<uint64_t>(file.length);
    int64_t result; std::memcpy(&result,&sum,sizeof(result)); return result;
}
std::vector<PartitionPath> PartitioningAwareFileIndex::prune_partitions(const Expressions &filters,const PartitionSpec &spec) const {
    auto access = c::CurrentAccess::get();
    std::set<std::string> names; for (const auto &field : spec.partition_columns.fields) names.insert(field.name);
    c::Expression::Ptr combined;
    for (const auto &filter : filters) {
        bool eligible = true; for (const auto &ref : filter->references().iterator()) if (!names.count(ref->name())) { eligible = false; break; }
        if (eligible) combined = combined ? c::NodeFactory<c::And>::make(access,combined,filter) : filter;
    }
    if (!combined) return spec.partitions;
    auto bound = combined->transform([&](const c::Expression::Ptr &expr)->std::optional<c::Expression::Ptr> {
        auto attr = access.cast<const c::AttributeReference>(expr); if (!attr) return {};
        auto found = std::find_if(spec.partition_columns.fields.begin(),spec.partition_columns.fields.end(),[&](const auto &field) { return field.name == attr->name(); });
        if (found == spec.partition_columns.fields.end()) throw std::logic_error("partition predicate references missing column");
        return c::NodeFactory<c::BoundReference>::make(access,static_cast<int32_t>(found-spec.partition_columns.fields.begin()),found->data_type,true,
            std::optional<c::TypeAnnotationsPtr>{found->type_annotations});
    });
    auto predicate = provider()->bind_partition_predicate(bound,spec.partition_columns);
    if (!predicate) throw std::logic_error("native partition metadata predicate provider unavailable");
    auto selected = predicate->matches(spec.partitions);
    if (selected.size() != spec.partitions.size()) throw std::logic_error("native partition predicate cardinality mismatch");
    std::vector<PartitionPath> result;
    for (size_t i = 0; i < selected.size(); ++i) if (selected[i]) result.push_back(spec.partitions[i]);
    return result;
}
std::vector<PartitionDirectory> PartitioningAwareFileIndex::list_files(const Expressions &partition_filters,const Expressions &data_filters) const {
    auto access = c::CurrentAccess::get();
    auto file_pruning = c::NodeFactory<FilePruningRunner>::make(access,data_filters,provider()->file_metadata_pruning_host());
    const auto spec = partition_spec();
    const auto non_empty_data = [&](const auto &file) { return is_data_path(provider()->path_info(file.path,parameters()).name) && file.length > 0; };
    std::vector<PartitionDirectory> result;
    if (spec.partition_columns.fields.empty()) {
        auto files = all_files(); files.erase(std::remove_if(files.begin(),files.end(),[&](const auto &file) { return !non_empty_data(file); }),files.end());
        result.push_back(file_pruning->prune(PartitionDirectory{{},std::move(files)}));
    } else {
        if (recursive_file_lookup()) throw std::invalid_argument("Datasource with partition do not allow recursive file loading.");
        for (const auto &partition : prune_partitions(partition_filters,spec)) {
            std::vector<FileStatusWithMetadata> files;
            auto found = leaf_dir_to_children_files().find(partition.path);
            if (found != leaf_dir_to_children_files().end()) for (const auto &file : found->second)
                if (match_path_pattern(file) && non_empty_data(file)) files.push_back(file);
            result.push_back(file_pruning->prune(PartitionDirectory{partition.values,std::move(files)}));
        }
    }
    return result;
}
std::vector<std::string> PartitioningAwareFileIndex::base_paths() const {
    c::CaseInsensitiveStringMap options(parameters());
    if (auto base = options.get("basePath")) {
        try { if (!provider()->stat(*base,parameters()).is_directory) throw std::invalid_argument("Option 'basePath' must be a directory"); }
        catch (const FileIndexMissingPath &) { throw std::invalid_argument("Option 'basePath' not found"); }
        auto qualified = provider()->path_info(*base,parameters()).qualified_path;
        for (const auto &root : static_cast<const FileIndex *>(this)->root_paths()) {
            auto path = provider()->path_info(root,parameters()).qualified_path;
            if (path.compare(0,qualified.size(),qualified) != 0) throw std::invalid_argument("Wrong basePath for root path: " + root);
        }
        return {qualified};
    }
    std::set<std::string> bases;
    for (const auto &root : static_cast<const FileIndex *>(this)->root_paths()) {
        auto info = provider()->path_info(root,parameters());
        const bool file = std::any_of(leaf_files().begin(),leaf_files().end(),[&](const auto &file) { return file.path == info.qualified_path; });
        if (file && !info.parent) throw std::logic_error("root data file has no filesystem parent");
        bases.insert(file ? *info.parent : info.qualified_path);
    }
    return {bases.begin(),bases.end()};
}
PartitionSpec PartitioningAwareFileIndex::infer_partitioning() const {
    if (recursive_file_lookup()) return {};
    std::vector<std::string> dirs;
    for (const auto &dir : leaf_dir_to_children_files()) {
        if (std::any_of(dir.second.begin(),dir.second.end(),[&](const auto &file) { return is_data_path(provider()->path_info(file.path,parameters()).name); })) dirs.push_back(dir.first);
    }
    auto conf = spark_session()->sql_conf(); c::CaseInsensitiveStringMap options(parameters());
    PartitionParseOptions parse;
    parse.type_inference = conf->partition_column_type_inference_enabled(); parse.case_sensitive = conf->case_sensitive_analysis();
    parse.validate_partition_columns = conf->validate_partition_columns();
    parse.ignore_invalid_partition_paths = options.get_boolean("ignoreInvalidPartitionPaths",conf->ignore_invalid_partition_paths());
    parse.time_zone_id = options.get("timeZone").value_or(conf->session_local_time_zone());
    if (fields_.get<2>()) parse.user_schema = fields_.get<2>()->get();
    return PartitioningUtils::parse_partitions(dirs,base_paths(),parse,provider());
}
}
