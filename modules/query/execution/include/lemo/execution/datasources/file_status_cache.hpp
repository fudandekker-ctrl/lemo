// Spark 4.0.1 FileStatusCache.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/file_index.hpp"
namespace lemo::execution::datasources {
class FileStatusCacheStorage;
// Construction is sealed: the sole backing contains only owned file metadata,
// cache keys, counters and a native clock. No caller deleter/callback is held.
class NativeFileStatusCacheClient final {
public:
    NativeFileStatusCacheClient() noexcept = default; // explicit source NoopCache
    std::optional<std::vector<FileStatusWithMetadata>> get(const std::string &) const;
    void put(const std::string &,const std::vector<FileStatusWithMetadata> &) const;
    void invalidate_all() const;
private:
    friend class NativeFileStatusCacheService;
    NativeFileStatusCacheClient(std::shared_ptr<FileStatusCacheStorage>,uint64_t);
    std::shared_ptr<FileStatusCacheStorage> storage_;
    uint64_t client_ = 0;
};
class NativeFileStatusCacheService final {
public:
    static NativeFileStatusCacheService create(int64_t max_size_in_bytes,int64_t ttl_seconds);
    NativeFileStatusCacheClient create_for_new_client() const;
private:
    explicit NativeFileStatusCacheService(std::shared_ptr<FileStatusCacheStorage> storage) : storage_(std::move(storage)) {}
    std::shared_ptr<FileStatusCacheStorage> storage_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::NativeFileStatusCacheClient> {
    using T = execution::datasources::NativeFileStatusCacheClient;
    static T prepare(T value) { return value; }
    static void validate(const T &) {}
};
template<> struct NativeQualification<execution::datasources::NativeFileStatusCacheService> {
    using T = execution::datasources::NativeFileStatusCacheService;
    static T prepare(T value) { return value; }
    static void validate(const T &) {}
};
}
namespace lemo::execution::datasources {
class FileStatusCache;
// Application-owned service replaces the JVM singleton's lifetime. Providers
// for the same application supply the same service; clients have disjoint keys
// and share the original global quota/TTL. No process-global managed graph.
class FileStatusCacheService final : public PlanningHeapObject {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<FileStatusCacheService>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    using Ptr = PlanningBorrow<const FileStatusCacheService>;
    FileStatusCacheService(PlanningOwnerAccess &access,GCArgs &&) noexcept : PlanningHeapObject(access) {}
    NativeFileStatusCacheClient new_client(int64_t max_size_in_bytes,int64_t ttl_seconds) const;
private:
    mutable std::optional<catalyst::QualifiedNative<NativeFileStatusCacheService>> backing_;
};
class FileStatusCache final : public PlanningHeapObject {
    struct GCArgs { catalyst::QualifiedNative<NativeFileStatusCacheClient> client; };
    friend struct catalyst::NodeFactory<FileStatusCache>;
    static GCArgs prepare(PlanningOwnerAccess &,NativeFileStatusCacheClient);
public:
    using Ptr = PlanningBorrow<const FileStatusCache>;
    FileStatusCache(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),client_(std::move(args.client)) {}
    static Ptr get_or_create(PlanningOwnerAccess &,QueryExecutionSession::Ptr,FileStatusCacheService::Ptr);
    static Ptr noop(PlanningOwnerAccess &);
    std::optional<std::vector<FileStatusWithMetadata>> get_leaf_files(const std::string &path) const { return client_.get().get(path); }
    void put_leaf_files(const std::string &path,const std::vector<FileStatusWithMetadata> &files) const { client_.get().put(path,files); }
    void invalidate_all() const { client_.get().invalidate_all(); }
private:
    catalyst::QualifiedNative<NativeFileStatusCacheClient> client_;
};
}
