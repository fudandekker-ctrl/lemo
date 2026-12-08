// Licensed under the Apache License, Version 2.0.
// Spark 4.0.1 CacheManager.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/cache_manager.hpp"
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/catalyst/optimizer/eliminate_resolved_hint.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/ignore_cached_data.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>

namespace lemo::execution {
namespace c = catalyst;
namespace {
[[noreturn]] void unavailable(const char *capability) {
    throw UnsupportedQueryExecutionPath(std::string("CacheManager requires its actual ") + capability);
}
void require_plan(const c::LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("CacheManager requires an actual logical plan");
}
void require_session(const QueryExecutionSession::Ptr &session) {
    if (!session) throw std::invalid_argument("CacheManager requires its actual Session");
}
void require_path(const QualifiedCachePath &path) {
    if (path.filesystem_identity.empty())
        throw std::invalid_argument("cache path lacks its actual qualified filesystem identity");
    for (const auto &component : path.components)
        if (component.empty() || component == "." || component == ".." || component.find('/') != std::string::npos)
            throw std::invalid_argument("cache path is not a qualified filesystem component sequence");
}
} // namespace

CacheManagerHost::SessionPtr CacheManagerHost::session_for_cache(SessionPtr,
        const std::vector<std::string> &) const { unavailable("configuration-preserving Session clone"); }
PlanningBorrow<const c::EliminateResolvedHint> CacheManagerHost::hint_extractor() const {
    unavailable("resolved-hint extractor");
}
bool CacheManagerHost::same_cache_result(LogicalPtr a, LogicalPtr b) const { return a->same_result(*b); }
bool CacheManagerHost::is_matched_table_or_view(LogicalPtr, const std::vector<std::string> &,
        const sql::internal::SQLConf &) const { unavailable("table/view metadata matcher"); }
QualifiedCachePath CacheManagerHost::qualify_path(SessionPtr, const std::string &) const {
    unavailable("filesystem qualification provider");
}
CacheFileIndex::Ptr CacheManagerHost::file_index(LogicalPtr) const {
    unavailable("file-relation metadata provider");
}
CacheManagerHost::ColumnStats CacheManagerHost::compute_column_stats(SessionPtr, RelationPtr,
        const c::LogicalPlan::Attributes &) const { unavailable("column statistics computation"); }

CachedData::GCArgs CachedData::prepare(PlanningOwnerAccess &access, c::LogicalPlan::Ptr plan,
        PlanningBorrow<const columnar::InMemoryRelation> representation) {
    require_plan(plan);
    if (!representation) throw std::invalid_argument("CachedData requires its actual InMemoryRelation");
    return {access.member(plan), access.member(representation)};
}
c::LogicalPlan::Ptr CachedData::plan() const { return CurrentAccess::get().local(plan_); }
PlanningBorrow<const columnar::InMemoryRelation> CachedData::cached_representation() const {
    return CurrentAccess::get().local(representation_);
}
void CachedData::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor); visitor->Trace(plan_); visitor->Trace(representation_);
}
bool CacheManager::is_empty() const { return cached_data_.empty(); }
std::vector<CachedData::Ptr> CacheManager::cached_data() const {
    auto access = CurrentAccess::get();
    std::vector<CachedData::Ptr> result;
    result.reserve(cached_data_.size());
    for (const auto &entry : cached_data_) result.push_back(access.local(entry));
    return result;
}
void CacheManager::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor);
    for (const auto &entry : cached_data_) visitor->Trace(entry);
}
void CacheManager::clear_cache() const {
    // Source clearCache differs from uncache/recache: clear each builder first,
    // then replace the registry. A failure leaves the source entries registered.
    const auto entries = cached_data();
    for (const auto &entry : entries) entry->cached_representation()->cache_builder()->clear_cache();
    cached_data_.clear();
}
CacheManagerHost::Ptr CacheManager::require_host(SessionPtr session) {
    require_session(session);
    const auto host = session->cache_manager_host();
    if (!host) unavailable("Session cache-manager host");
    return host;
}
CacheManager::SessionPtr CacheManager::session_with_configs_off(SessionPtr session) {
    require_session(session);
    const auto conf = session->sql_conf();
    if (!conf) unavailable("SQLConf");
    const bool change_partitioning = conf->can_change_cached_plan_output_partitioning();
    const bool automatic_buckets = conf->auto_bucketed_scan_enabled();
    const bool final_shuffle = conf->adaptive_apply_final_stage_shuffle_optimizations();
    // Same source key list; getOrCloneSessionWithConfigsOff returns the original
    // Session when all requested switches are already off.
    std::vector<std::string> keys{"spark.sql.sources.bucketing.autoBucketedScan.enabled"};
    if (!change_partitioning) keys.emplace_back("spark.sql.adaptive.applyFinalStageShuffleOptimizations");
    if (!automatic_buckets && (change_partitioning || !final_shuffle)) return session;
    const auto adjusted = require_host(session)->session_for_cache(session, keys);
    if (!adjusted || !adjusted->sql_conf()) unavailable("Session clone and SQLConf");
    const auto adjusted_conf = adjusted->sql_conf();
    if (adjusted_conf->auto_bucketed_scan_enabled() ||
            (!change_partitioning && adjusted_conf->adaptive_apply_final_stage_shuffle_optimizations()))
        throw std::logic_error("cache Session did not disable its source configuration keys");
    if (conf->auto_bucketed_scan_enabled() != automatic_buckets ||
            conf->adaptive_apply_final_stage_shuffle_optimizations() != final_shuffle ||
            conf->can_change_cached_plan_output_partitioning() != change_partitioning)
        throw std::logic_error("cache Session clone changed the caller's SQLConf");
    if (adjusted->cache_manager() != session->cache_manager())
        throw std::logic_error("cache Session clone lost the shared CacheManager");
    return adjusted;
}
void CacheManager::cache_query(SessionPtr session, LogicalPtr plan,
        std::optional<std::string> table_name, storage::StorageLevel::Ptr level) const {
    require_session(session); require_plan(plan);
    const auto normalized = QueryExecution::normalize(*session, plan);
    cache_query_normalized(session, plan, normalized, std::move(table_name), std::move(level));
}
void CacheManager::cache_query_normalized(SessionPtr session, LogicalPtr unnormalized_plan,
        LogicalPtr normalized_plan, std::optional<std::string> table_name, storage::StorageLevel::Ptr level) const {
    require_session(session); require_plan(unnormalized_plan); require_plan(normalized_plan);
    if (!level) throw std::invalid_argument("cache registration requires its actual StorageLevel");
    if (level->equals(*storage::StorageLevel::none()) || lookup_normalized(normalized_plan)) return;
    auto access = CurrentAccess::get();
    const auto adjusted = session_with_configs_off(session);
    PlanningBorrow<const columnar::InMemoryRelation> relation;
    {
        auto active = adjusted->activate_query();
        if (!active) unavailable("active cache Session scope");
        // Only the key is normalized; using the original analyzed plan avoids
        // applying custom normalization twice while constructing the cache QE.
        const auto query = adjusted->execute_plan(unnormalized_plan, CommandExecutionMode::All);
        if (!query) throw std::logic_error("cache Session executePlan returned no QueryExecution");
        relation = columnar::InMemoryRelation::create(access, level, query, std::move(table_name));
    }
    // The factory/Session may reenter the manager. Recheck before prepending,
    // preserving source concurrent registration behavior on the owner thread.
    if (!lookup_normalized(normalized_plan)) {
        const auto entry = c::NodeFactory<CachedData>::make(access, normalized_plan, relation);
        cached_data_.insert(cached_data_.begin(), access.member(entry));
    }
}
CachedData::Ptr CacheManager::lookup_cached_data(SessionPtr session, LogicalPtr plan) const {
    require_session(session); require_plan(plan);
    return lookup_normalized(QueryExecution::normalize(*session, plan));
}
CachedData::Ptr CacheManager::lookup_normalized(LogicalPtr plan) const {
    require_plan(plan);
    const auto session = QueryExecutionSession::active_session();
    const auto host = session ? session->cache_manager_host() : CacheManagerHost::Ptr{};
    for (const auto &entry : cached_data())
        if (host ? host->same_cache_result(plan, entry->plan()) : plan->same_result(*entry->plan()))
            return entry;
    return {};
}
CacheManager::LogicalPtr CacheManager::use_cached_data(LogicalPtr plan) const {
    require_plan(plan);
    auto access = CurrentAccess::get();
    const auto replaced = plan->transform_down([&](const LogicalPtr &fragment) -> std::optional<LogicalPtr> {
        if (dynamic_cast<const c::IgnoreCachedData *>(&*fragment)) return fragment;
        const auto entry = lookup_normalized(fragment);
        if (!entry) return fragment;
        const auto session = QueryExecutionSession::active_session();
        const auto extractor = require_host(session)->hint_extractor();
        if (!extractor) unavailable("resolved-hint extractor");
        const auto hints = extractor->extract_hints_from_plan(fragment).second;
        LogicalPtr cached = entry->cached_representation()->with_output(fragment->output());
        for (auto hint = hints.rbegin(); hint != hints.rend(); ++hint)
            cached = c::NodeFactory<c::ResolvedHint>::make(access, cached, *hint);
        return cached;
    });
    return replaced->transform_all_expressions_with_pruning(
        [](const c::TreePatternBits &bits) { return bits.contains_pattern(c::TreePattern::PLAN_EXPRESSION); },
        c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
            const auto subquery = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(expression);
            if (!subquery) return {};
            return subquery->with_new_plan(use_cached_data(subquery->plan()));
        });
}
void CacheManager::remove_entries(const std::vector<CachedData::Ptr> &entries) const {
    auto access = CurrentAccess::get();
    cached_data_.erase(std::remove_if(cached_data_.begin(), cached_data_.end(), [&](const auto &member) {
        const auto entry = access.local(member);
        return std::find(entries.begin(), entries.end(), entry) != entries.end();
    }), cached_data_.end());
}
void CacheManager::uncache_query(SessionPtr session, LogicalPtr plan, bool cascade, bool blocking) const {
    require_session(session); require_plan(plan);
    uncache_normalized(session, QueryExecution::normalize(*session, plan), cascade, blocking);
}
void CacheManager::uncache_normalized(SessionPtr session, LogicalPtr plan, bool cascade, bool blocking) const {
    require_session(session); require_plan(plan);
    const auto host = session->cache_manager_host();
    uncache_by_condition(session, [&](LogicalPtr candidate) {
        return host ? host->same_cache_result(candidate, plan) : candidate->same_result(*plan);
    }, cascade, blocking);
}
void CacheManager::uncache_table_or_view(SessionPtr session, const std::vector<std::string> &name, bool cascade) const {
    require_session(session);
    uncache_by_condition(session, [&](LogicalPtr candidate) {
        const auto host = require_host(session);
        const auto conf = session->sql_conf();
        if (!conf) unavailable("SQLConf resolver");
        return host->is_matched_table_or_view(candidate, name, *conf);
    }, cascade, false);
}
void CacheManager::uncache_by_condition(SessionPtr session, const PlanCondition &matches,
        bool cascade, bool blocking) const {
    std::vector<CachedData::Ptr> removed;
    for (const auto &entry : cached_data())
        if (cascade ? entry->plan()->exists(matches) : matches(entry->plan())) removed.push_back(entry);
    remove_entries(removed);
    for (const auto &entry : removed) entry->cached_representation()->cache_builder()->clear_cache(blocking);
    if (!cascade) recache_by_condition(session, [&](CachedData::Ptr entry) {
        // This status query is only a recompilation guard, never a second
        // partition completion or selected-Attempt authority.
        const auto loaded = entry->cached_representation()->cache_builder()->is_cached_column_buffers_loaded();
        return entry->plan()->exists(matches) && !loaded;
    });
}
void CacheManager::recache_by_plan(SessionPtr session, const LogicalPtr &plan) const {
    require_session(session); require_plan(plan);
    const auto normalized = QueryExecution::normalize(*session, plan);
    const auto host = session->cache_manager_host();
    recache_by_condition(session, [&](CachedData::Ptr entry) {
        return entry->plan()->exists([&](const LogicalPtr &fragment) {
            return host ? host->same_cache_result(fragment, normalized) : fragment->same_result(*normalized);
        });
    });
}
void CacheManager::recache_by_condition(SessionPtr session, const CacheCondition &condition) const {
    std::vector<CachedData::Ptr> rebuilding;
    for (const auto &entry : cached_data()) if (condition(entry)) rebuilding.push_back(entry);
    // A failed rebuild leaves the selected source entries absent. Do not
    // reinstate stale representations or turn failure into a cache miss retry.
    remove_entries(rebuilding);
    auto access = CurrentAccess::get();
    for (const auto &entry : rebuilding) {
        const auto previous = entry->cached_representation()->cache_builder();
        previous->clear_cache();
        const auto adjusted = session_with_configs_off(session);
        PlanningBorrow<const columnar::InMemoryRelation> relation;
        {
            auto active = adjusted->activate_query();
            if (!active) unavailable("active cache Session scope");
            const auto query = adjusted->execute_plan(entry->plan(), CommandExecutionMode::All);
            if (!query) throw std::logic_error("cache Session executePlan returned no QueryExecution");
            relation = columnar::InMemoryRelation::create(access, previous, query);
        }
        if (!lookup_normalized(entry->plan())) {
            const auto replacement = c::NodeFactory<CachedData>::make(access, entry->plan(), relation);
            cached_data_.insert(cached_data_.begin(), access.member(replacement));
        }
    }
}
bool CacheManager::is_subdirectory(const QualifiedCachePath &parent, const QualifiedCachePath &child) {
    require_path(parent); require_path(child);
    return parent.filesystem_identity == child.filesystem_identity && parent.components.size() <= child.components.size() &&
        std::equal(parent.components.begin(), parent.components.end(), child.components.begin());
}
void CacheManager::recache_by_path(SessionPtr session, const std::string &path) const {
    recache_by_path(session, require_host(session)->qualify_path(session, path));
}
void CacheManager::recache_by_path(SessionPtr session, const QualifiedCachePath &path) const {
    require_path(path);
    const auto host = require_host(session);
    recache_by_condition(session, [&](CachedData::Ptr entry) {
        return entry->plan()->exists([&](const LogicalPtr &fragment) {
            const auto index = host->file_index(fragment);
            if (!index) return false;
            const auto roots = index->root_paths(path);
            if (!std::any_of(roots.begin(), roots.end(), [&](const auto &root) { return is_subdirectory(path, root); }))
                return false;
            index->refresh();
            return true;
        });
    });
}
void CacheManager::analyze_column_cache_query(SessionPtr session, CachedData::Ptr entry,
        const c::LogicalPlan::Attributes &columns) const {
    if (!entry) throw std::invalid_argument("cache column statistics require an actual CachedData");
    const auto relation = entry->cached_representation();
    const auto stats = require_host(session)->compute_column_stats(session, relation, columns);
    relation->update_stats(stats.first, stats.second);
}
} // namespace lemo::execution
