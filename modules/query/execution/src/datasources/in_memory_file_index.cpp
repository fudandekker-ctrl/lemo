// Spark 4.0.1 InMemoryFileIndex.scala. Apache License 2.0.
#include "lemo/execution/datasources/in_memory_file_index.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
#include <algorithm>
#include <set>
#include <unordered_set>
namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
void append_unique(std::vector<FileStatusWithMetadata> &result,const std::vector<FileStatusWithMetadata> &files,std::unordered_set<std::string> &seen) {
    for (const auto &file : files) if (seen.insert(file.path).second) result.push_back(file);
}
}
std::vector<FileStatusWithMetadata> InMemoryFileIndex::list_leaf_files(QueryExecutionSession::Ptr session,
        const std::vector<std::string> &paths,const std::map<std::string,std::string> &parameters,
        FileStatusCache::Ptr cache,FileIndexProvider::Ptr provider) {
    std::vector<FileStatusWithMetadata> output; std::vector<std::string> fetch; std::unordered_set<std::string> seen;
    for (const auto &path : paths) {
        auto cached = cache->get_leaf_files(path);
        if (cached) append_unique(output,*cached,seen); else fetch.push_back(path);
    }
    const auto conf = session->sql_conf();
    FileListingOptions options;
    options.ignore_missing_files = c::CaseInsensitiveStringMap(parameters).get_boolean("ignoreMissingFiles",
        ::lemo::internal::config::ConfigHelpers::to_boolean(conf->get_conf_string("spark.sql.files.ignoreMissingFiles",std::string("false")).value(),
            "spark.sql.files.ignoreMissingFiles"));
    options.ignore_locality = conf->ignore_data_locality();
    options.parallelism_threshold = conf->parallel_partition_discovery_threshold(); options.parallelism_max = conf->parallel_partition_discovery_parallelism();
    bool use_list_files = false;
    // Source only treats URI/scheme lookup failure here as an optimization
    // miss. Enumeration failures below propagate with their actual meaning.
    try {
        if (!fetch.empty()) {
            auto scheme = provider->path_info(fetch.front(),parameters).scheme;
            auto configured = duckdb::StringUtil::Split(conf->use_list_files_filesystem_list(),',');
            use_list_files = fetch.size() == 1 && std::any_of(configured.begin(),configured.end(),[&](std::string item) { duckdb::StringUtil::Trim(item); return item == scheme; });
        }
    } catch (const FileIndexMissingPath &) { use_list_files = false; }
    auto discovered = provider->list_leaf_files(fetch,parameters,
        use_list_files ? FileListingStrategy::ListFiles : FileListingStrategy::ParallelLeafFiles,options);
    std::set<std::string> returned;
    for (const auto &group : discovered) {
        if (std::find(fetch.begin(),fetch.end(),group.first) == fetch.end()) throw std::logic_error("filesystem listing returned an unrequested root");
        returned.insert(group.first);
        std::vector<FileStatusWithMetadata> owned;
        for (const auto &file : group.second) {
            if (file.is_directory) throw std::logic_error("leaf-file listing returned a directory");
            owned.push_back(c::NativeQualification<FileStatusWithMetadata>::prepare(file));
        }
        cache->put_leaf_files(group.first,owned); append_unique(output,owned,seen);
    }
    for (const auto &path : fetch) if (!returned.count(path)) throw std::logic_error("filesystem listing omitted root outcome");
    return output;
}
LeafFileSnapshot InMemoryFileIndex::snapshot(const std::vector<FileStatusWithMetadata> &files,
        const std::map<std::string,std::string> &options,FileIndexProvider::Ptr provider) {
    LeafFileSnapshot result; result.files = files;
    for (const auto &file : files) {
        auto path = provider->path_info(file.path,options);
        if (!path.parent) throw std::logic_error("leaf file has no filesystem parent");
        if (path.qualified_path != file.path) throw std::logic_error("leaf file path is not filesystem qualified");
        result.directories[*path.parent].push_back(file);
    }
    return result;
}
InMemoryFileIndex::GCArgs InMemoryFileIndex::prepare(PlanningOwnerAccess &access,QueryExecutionSession::Ptr session,
        std::vector<std::string> roots,std::map<std::string,std::string> parameters,std::optional<c::PlanSchema> schema,
        FileStatusCache::Ptr cache,std::optional<PartitionSpec> specified,std::optional<int64_t> metadata_time,FileIndexProvider::Ptr provider) {
    if (!cache) cache = FileStatusCache::noop(access);
    auto base = prepare_base(access,session,parameters,std::move(schema),cache,provider);
    roots.erase(std::remove_if(roots.begin(),roots.end(),[&](const auto &path) { return provider->ancestor_is_stream_metadata_directory(path,parameters); }),roots.end());
    auto files = list_leaf_files(session,roots,parameters,cache,provider);
    auto listed = snapshot(files,parameters,provider);
    StoredSpec stored;
    if (specified) stored.emplace(c::qualify_native(std::move(*specified)));
    return {std::move(base),Fields({std::move(roots),std::move(stored),metadata_time,c::qualify_native(std::move(listed)),{}})};
}
PartitionSpec InMemoryFileIndex::partition_spec() const {
    auto &cached = fields_.get<4>();
    if (!cached) cached.emplace(c::qualify_native(fields_.get<1>() ? fields_.get<1>()->get() : infer_partitioning()));
    return cached->get();
}
void InMemoryFileIndex::refresh() const {
    file_status_cache()->invalidate_all();
    auto files = list_leaf_files(spark_session(),root_paths(),parameters(),file_status_cache(),provider());
    auto listed = c::qualify_native(snapshot(files,parameters(),provider()));
    fields_.get<3>() = std::move(listed); fields_.get<4>().reset();
}
std::vector<FileStatusWithMetadata> InMemoryFileIndex::list_leaf_files(const std::vector<std::string> &paths) const {
    return list_leaf_files(spark_session(),paths,parameters(),file_status_cache(),provider());
}
bool InMemoryFileIndex::equals(const FileIndex &index) const {
    auto other = dynamic_cast<const InMemoryFileIndex *>(&index); if (!other) return false;
    auto left = root_paths(),right = other->root_paths();
    if (left.size() != right.size()) return false;
    std::sort(left.begin(),left.end()); std::sort(right.begin(),right.end()); return left == right;
}
size_t InMemoryFileIndex::hash_code() const {
    auto paths = root_paths(); std::set<std::string> unique(paths.begin(),paths.end());
    size_t result = 0; for (const auto &path : unique) result += std::hash<std::string>{}(path); return result;
}
}
