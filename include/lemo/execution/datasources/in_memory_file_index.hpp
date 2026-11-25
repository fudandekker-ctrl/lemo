// Spark 4.0.1 InMemoryFileIndex.scala. Apache License 2.0.
#pragma once
#include "lemo/execution/datasources/partitioning_aware_file_index.hpp"
namespace lemo::execution::datasources {
struct LeafFileSnapshot {
    std::vector<FileStatusWithMetadata> files;
    std::map<std::string,std::vector<FileStatusWithMetadata>> directories;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::LeafFileSnapshot> {
    using T = execution::datasources::LeafFileSnapshot;
    static T prepare(T value) {
        for (auto &file : value.files) file = NativeQualification<execution::datasources::FileStatusWithMetadata>::prepare(std::move(file));
        for (auto &dir : value.directories) for (auto &file : dir.second)
            file = NativeQualification<execution::datasources::FileStatusWithMetadata>::prepare(std::move(file));
        return value;
    }
    static void validate(const T &value) {
        for (const auto &file : value.files) NativeQualification<execution::datasources::FileStatusWithMetadata>::validate(file);
        for (const auto &dir : value.directories) for (const auto &file : dir.second)
            NativeQualification<execution::datasources::FileStatusWithMetadata>::validate(file);
    }
};
}
namespace lemo::execution::datasources {
class InMemoryFileIndex final : public PartitioningAwareFileIndex {
    using StoredSpec = std::optional<catalyst::QualifiedNative<PartitionSpec>>;
    using Fields = catalyst::PlanningFields<std::vector<std::string>,StoredSpec,std::optional<int64_t>,
        catalyst::QualifiedNative<LeafFileSnapshot>,StoredSpec>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<InMemoryFileIndex>;
    static GCArgs prepare(PlanningOwnerAccess &,QueryExecutionSession::Ptr,std::vector<std::string>,
        std::map<std::string,std::string>,std::optional<catalyst::PlanSchema>,FileStatusCache::Ptr,
        std::optional<PartitionSpec>,std::optional<int64_t>,FileIndexProvider::Ptr);
public:
    using Ptr = PlanningBorrow<const InMemoryFileIndex>;
    InMemoryFileIndex(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : PartitioningAwareFileIndex(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    using PartitioningAwareFileIndex::root_paths;
    std::vector<std::string> root_paths() const override { return fields_.get<0>(); }
    PartitionSpec partition_spec() const override;
    std::optional<int64_t> metadata_ops_time_ns() const override { return fields_.get<2>(); }
    void refresh() const override;
    bool equals(const FileIndex &) const override;
    size_t hash_code() const override;
    std::vector<FileStatusWithMetadata> list_leaf_files(const std::vector<std::string> &) const;
    void Trace(cppgc::Visitor *visitor) const override { PartitioningAwareFileIndex::Trace(visitor); fields_.Trace(visitor); }
protected:
    const std::vector<FileStatusWithMetadata> &leaf_files() const override { return fields_.get<3>().get().files; }
    const std::map<std::string,std::vector<FileStatusWithMetadata>> &leaf_dir_to_children_files() const override { return fields_.get<3>().get().directories; }
private:
    static std::vector<FileStatusWithMetadata> list_leaf_files(QueryExecutionSession::Ptr,const std::vector<std::string> &,
        const std::map<std::string,std::string> &,FileStatusCache::Ptr,FileIndexProvider::Ptr);
    static LeafFileSnapshot snapshot(const std::vector<FileStatusWithMetadata> &,const std::map<std::string,std::string> &,FileIndexProvider::Ptr);
    mutable Fields fields_;
};
}
