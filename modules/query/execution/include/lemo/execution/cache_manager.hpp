// Licensed under the Apache License, Version 2.0.
// Spark 4.0.1 CacheManager.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include "lemo/rdd/storage_level.hpp"
#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace lemo::catalyst { class EliminateResolvedHint; }
namespace lemo::execution::columnar { class InMemoryRelation; }
namespace lemo::execution {
// Produced by the actual filesystem provider after resolving URI, filesystem
// and working directory. The manager never guesses qualification from text.
struct QualifiedCachePath {
    std::string filesystem_identity;
    std::vector<std::string> components;
};
class CacheFileIndex : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CacheFileIndex>;
    // Match source root.makeQualified(resource filesystem URI/working dir),
    // not an independently guessed filesystem for each cache entry.
    virtual std::vector<QualifiedCachePath> root_paths(const QualifiedCachePath &resource) const = 0;
    virtual void refresh() const = 0;
protected:
    explicit CacheFileIndex(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Only source Session/metadata/filesystem boundaries live in this host. Cache
// keys, registration, invalidation and recompilation remain in CacheManager.
class CacheManagerHost : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CacheManagerHost>;
    using SessionPtr = QueryExecutionSession::Ptr;
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    using RelationPtr = PlanningBorrow<const columnar::InMemoryRelation>;
    using ColumnStats = std::pair<int64_t, catalyst::AttributeMap<catalyst::ColumnStat>>;
    virtual SessionPtr session_for_cache(SessionPtr, const std::vector<std::string> &disable_keys) const;
    virtual PlanningBorrow<const catalyst::EliminateResolvedHint> hint_extractor() const;
    virtual bool same_cache_result(LogicalPtr, LogicalPtr) const;
    virtual bool is_matched_table_or_view(LogicalPtr, const std::vector<std::string> &,
        const sql::internal::SQLConf &) const;
    virtual QualifiedCachePath qualify_path(SessionPtr, const std::string &) const;
    // Null means a source non-file relation. A file relation whose actual
    // metadata provider is missing must throw, not silently report no match.
    virtual CacheFileIndex::Ptr file_index(LogicalPtr) const;
    virtual ColumnStats compute_column_stats(SessionPtr, RelationPtr,
        const catalyst::LogicalPlan::Attributes &) const;
protected:
    explicit CacheManagerHost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class CachedData final : public PlanningHeapObject {
    struct GCArgs {
        cppgc::Member<const catalyst::LogicalPlan> plan;
        cppgc::Member<const columnar::InMemoryRelation> representation;
    };
    friend struct catalyst::NodeFactory<CachedData>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::LogicalPlan::Ptr,
        PlanningBorrow<const columnar::InMemoryRelation>);
public:
    using Ptr = PlanningBorrow<const CachedData>;
    CachedData(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), plan_(args.plan), representation_(args.representation) {}
    catalyst::LogicalPlan::Ptr plan() const;
    PlanningBorrow<const columnar::InMemoryRelation> cached_representation() const;
    void Trace(cppgc::Visitor *) const override;
private:
    cppgc::Member<const catalyst::LogicalPlan> plan_;
    cppgc::Member<const columnar::InMemoryRelation> representation_;
};
class CacheManager final : public PlanningHeapObject {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<CacheManager>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    using Ptr = PlanningBorrow<const CacheManager>;
    using SessionPtr = QueryExecutionSession::Ptr;
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    CacheManager(PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    bool is_empty() const;
    std::vector<CachedData::Ptr> cached_data() const;
    void clear_cache() const;
    void cache_query(SessionPtr, LogicalPtr unnormalized_plan,
        std::optional<std::string> table_name = {},
        storage::StorageLevel::Ptr = storage::StorageLevel::memory_and_disk()) const;
    // Dataset's precomputed analyzed/normalized pair, without importing a
    // frontend Dataset implementation or normalizing the plan a second time.
    void cache_query_normalized(SessionPtr, LogicalPtr unnormalized_plan, LogicalPtr normalized_plan,
        std::optional<std::string>, storage::StorageLevel::Ptr) const;
    CachedData::Ptr lookup_cached_data(SessionPtr, LogicalPtr) const;
    CachedData::Ptr lookup_normalized(LogicalPtr) const;
    LogicalPtr use_cached_data(LogicalPtr normalized_plan) const;
    void uncache_query(SessionPtr, LogicalPtr, bool cascade, bool blocking = false) const;
    void uncache_normalized(SessionPtr, LogicalPtr, bool cascade, bool blocking = false) const;
    void uncache_table_or_view(SessionPtr, const std::vector<std::string> &, bool cascade) const;
    void recache_by_plan(SessionPtr, const LogicalPtr &) const;
    void recache_by_path(SessionPtr, const std::string &) const;
    void recache_by_path(SessionPtr, const QualifiedCachePath &) const;
    static bool is_subdirectory(const QualifiedCachePath &parent, const QualifiedCachePath &child);
    void analyze_column_cache_query(SessionPtr, CachedData::Ptr,
        const catalyst::LogicalPlan::Attributes &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    using PlanCondition = std::function<bool(LogicalPtr)>;
    using CacheCondition = std::function<bool(CachedData::Ptr)>;
    static CacheManagerHost::Ptr require_host(SessionPtr);
    static SessionPtr session_with_configs_off(SessionPtr);
    void uncache_by_condition(SessionPtr, const PlanCondition &, bool cascade, bool blocking) const;
    void recache_by_condition(SessionPtr, const CacheCondition &) const;
    void remove_entries(const std::vector<CachedData::Ptr> &) const;
    // All access runs on the application's planning owner. Snapshot reads and
    // replacement preserve source immutable-sequence behavior under reentry;
    // no native callback or global registry retains planning views.
    mutable std::vector<cppgc::Member<const CachedData>> cached_data_;
};
} // namespace lemo::execution
