// Spark 4.0.1 CatalogFileIndex.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/in_memory_file_index.hpp"
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
namespace lemo::execution::datasources {
class CatalogFileIndex final : public FileIndex {
    using Fields = catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>,
        catalyst::QualifiedNative<catalyst::CatalogTable>,int64_t,cppgc::Member<const FileStatusCache>,cppgc::Member<const FileIndexProvider>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<CatalogFileIndex>;
    static GCArgs prepare(PlanningOwnerAccess &,QueryExecutionSession::Ptr,catalyst::CatalogTable,int64_t,FileIndexProvider::Ptr);
public:
    using Ptr = PlanningBorrow<const CatalogFileIndex>;
    CatalogFileIndex(PlanningOwnerAccess &access,GCArgs &&args) noexcept : FileIndex(access),fields_(std::move(args.fields)) {}
    const catalyst::CatalogTable &table() const { return fields_.get<1>().get(); }
    int64_t size_in_bytes() const override { return fields_.get<2>(); }
    catalyst::PlanSchema partition_schema() const override { return table().partition_schema(); }
    std::vector<std::string> root_paths() const override;
    std::vector<QualifiedCachePath> root_paths(const QualifiedCachePath &) const override;
    std::vector<PartitionDirectory> list_files(const Expressions &,const Expressions &) const override;
    InMemoryFileIndex::Ptr filter_partitions(const Expressions &) const;
    std::vector<std::string> input_files() const override { return filter_partitions({})->input_files(); }
    void refresh() const override;
    bool equals(const FileIndex &) const override;
    size_t hash_code() const override;
    void Trace(cppgc::Visitor *visitor) const override { FileIndex::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
    QueryExecutionSession::Ptr spark_session() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    FileStatusCache::Ptr file_status_cache() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    FileIndexProvider::Ptr provider() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
};
}
