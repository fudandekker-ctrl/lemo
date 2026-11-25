// Native boundaries for the fixed Spark file-index metadata mechanisms.
#pragma once
#include "lemo/execution/datasources/partition_spec.hpp"
#include "lemo/execution/datasources/path_filters.hpp"
#include "lemo/execution/datasources/file_status_cache.hpp"
namespace lemo::execution::datasources {
class FileIndexMissingPath : public std::runtime_error { public: using std::runtime_error::runtime_error; };
struct FileSystemPath {
    std::string qualified_path,name,scheme;
    std::optional<std::string> parent;
    bool is_root = false,is_absolute = true;
};
enum class FileListingStrategy { ListFiles, ParallelLeafFiles };
struct FileListingOptions {
    bool ignore_missing_files = false,ignore_locality = false;
    int32_t parallelism_threshold = 32,parallelism_max = 10000;
};
class PartitionMetadataPredicate : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const PartitionMetadataPredicate>;
    // SQL NULL is false. Same order/cardinality; no file enumeration here.
    virtual std::vector<bool> matches(const std::vector<PartitionPath> &) const = 0;
protected:
    explicit PartitionMetadataPredicate(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class FileIndexProvider : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileIndexProvider>;
    virtual FileStatusCacheService::Ptr file_status_cache_service() const = 0;
    virtual FileSystemPath path_info(const std::string &,const std::map<std::string,std::string> &options) const = 0;
    virtual QualifiedCachePath qualify_for_cache(const std::string &,const QualifiedCachePath &resource) const = 0;
    virtual FileStatusWithMetadata stat(const std::string &,const std::map<std::string,std::string> &) const = 0;
    virtual bool ancestor_is_stream_metadata_directory(const std::string &,const std::map<std::string,std::string> &) const = 0;
    // These are actual filesystem/native listing operations. The provider must
    // preserve the supplied strategy/flags, source input-path filter and hidden
    // path exclusion. Missing parallel/synchronous driver support must reject;
    // it must not launch an invented scheduling action or block owner dispatch.
    virtual std::vector<std::pair<std::string,std::vector<FileStatusWithMetadata>>> list_leaf_files(
        const std::vector<std::string> &,const std::map<std::string,std::string> &,
        FileListingStrategy,const FileListingOptions &) const = 0;
    virtual PathFilterProvider::Ptr path_filter_provider() const = 0;
    virtual PartitionValueCodec::Ptr partition_value_codec() const = 0;
    virtual FileMetadataPruningHost::Ptr file_metadata_pruning_host() const = 0;
    virtual PartitionMetadataPredicate::Ptr bind_partition_predicate(catalyst::Expression::Ptr,
        const catalyst::PlanSchema &) const = 0;
protected:
    explicit FileIndexProvider(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
