// Spark 4.0.1 PartitioningAwareFileIndex.scala. Apache License 2.0.
#pragma once
#include "lemo/execution/datasources/file_index_provider.hpp"
namespace lemo::execution::datasources {
class PartitioningAwareFileIndex : public FileIndex {
protected:
    using StoredSchema = std::optional<catalyst::QualifiedNative<catalyst::PlanSchema>>;
    using BaseFields = catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>,
        std::map<std::string,std::string>,StoredSchema,cppgc::Member<const FileStatusCache>,
        cppgc::Member<const FileIndexProvider>,cppgc::Member<const PathFilters>>;
    using GCBase = BaseFields;
    static GCBase prepare_base(PlanningOwnerAccess &,QueryExecutionSession::Ptr,const std::map<std::string,std::string> &,
        std::optional<catalyst::PlanSchema>,FileStatusCache::Ptr,FileIndexProvider::Ptr);
    PartitioningAwareFileIndex(PlanningOwnerAccess &access,GCBase &&base) noexcept : FileIndex(access),fields_(std::move(base)) {}
    virtual const std::vector<FileStatusWithMetadata> &leaf_files() const = 0;
    virtual const std::map<std::string,std::vector<FileStatusWithMetadata>> &leaf_dir_to_children_files() const = 0;
    PartitionSpec infer_partitioning() const;
    std::vector<std::string> base_paths() const;
    bool recursive_file_lookup() const;
    bool match_path_pattern(const FileStatusWithMetadata &) const;
    static bool is_data_path(const std::string &name);
    QueryExecutionSession::Ptr spark_session() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::map<std::string,std::string> &parameters() const { return fields_.get<1>(); }
    FileStatusCache::Ptr file_status_cache() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    FileIndexProvider::Ptr provider() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
public:
    virtual PartitionSpec partition_spec() const = 0;
    catalyst::PlanSchema partition_schema() const override { return partition_spec().partition_columns; }
    std::vector<PartitionDirectory> list_files(const Expressions &,const Expressions &) const override;
    std::vector<std::string> input_files() const override;
    int64_t size_in_bytes() const override;
    std::vector<FileStatusWithMetadata> all_files() const;
    std::vector<QualifiedCachePath> root_paths(const QualifiedCachePath &) const override;
    void Trace(cppgc::Visitor *visitor) const override { FileIndex::Trace(visitor); fields_.Trace(visitor); }
private:
    std::vector<PartitionPath> prune_partitions(const Expressions &,const PartitionSpec &) const;
    BaseFields fields_;
};
}
