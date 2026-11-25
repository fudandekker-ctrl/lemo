#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include <algorithm>

namespace lemo::execution::adaptive {
namespace {
void require_canonical(PlanningOwnerAccess &access, SparkPlan::Ptr key) {
    if (!key || !key->is_canonicalized_plan())
        throw std::invalid_argument("AQE reuse requires an actual canonical physical plan");
    (void)access.member(key);
}
template<class T> PlanningBorrow<const T> find_cached(PlanningOwnerAccess &access,
        const std::vector<std::pair<cppgc::Member<const SparkPlan>, cppgc::Member<const T>>> &cache,
        SparkPlan::Ptr key) {
    for (const auto &entry : cache)
        if (access.local(entry.first)->fast_equals(*key)) return access.local(entry.second);
    return {};
}
template<class T> PlanningBorrow<const T> cache_first(PlanningOwnerAccess &access,
        std::vector<std::pair<cppgc::Member<const SparkPlan>, cppgc::Member<const T>>> &cache,
        SparkPlan::Ptr key, PlanningBorrow<const T> value) {
    require_canonical(access, key);
    if (!value) throw std::invalid_argument("AQE reuse requires an actual cached plan");
    const auto stored_key = access.member(key);
    const auto stored_value = access.member(value);
    if (auto existing = find_cached(access, cache, key)) return existing;
    cache.emplace_back(stored_key, stored_value);
    return value;
}
}
AdaptiveExecutionContext::GCArgs AdaptiveExecutionContext::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, PlanningBorrow<const QueryExecution> qe) {
    if (!session || !qe || qe->session() != session)
        throw std::invalid_argument("AQE context requires the actual query Session and QueryExecution");
    return {access.member(session), access.member(qe), {}, {}, {}};
}
QueryExecutionSession::Ptr AdaptiveExecutionContext::session() const {
    return catalyst::CurrentAccess::get().local(fields_.get<0>());
}
PlanningBorrow<const QueryExecution> AdaptiveExecutionContext::query_execution() const {
    return catalyst::CurrentAccess::get().local(fields_.get<1>());
}
PlanningBorrow<const BaseSubqueryExec> AdaptiveExecutionContext::find_subquery(SparkPlan::Ptr key) const {
    auto access = catalyst::CurrentAccess::get(); require_canonical(access, key);
    return find_cached(access, fields_.get<2>(), key);
}
PlanningBorrow<const BaseSubqueryExec> AdaptiveExecutionContext::cache_subquery(SparkPlan::Ptr key,
        PlanningBorrow<const BaseSubqueryExec> value) const {
    auto access = catalyst::CurrentAccess::get(); return cache_first(access, fields_.get<2>(), key, value);
}
PlanningBorrow<const ExchangeQueryStageExec> AdaptiveExecutionContext::find_stage(SparkPlan::Ptr key) const {
    auto access = catalyst::CurrentAccess::get(); require_canonical(access, key);
    return find_cached(access, fields_.get<3>(), key);
}
PlanningBorrow<const ExchangeQueryStageExec> AdaptiveExecutionContext::cache_stage(SparkPlan::Ptr key,
        PlanningBorrow<const ExchangeQueryStageExec> value) const {
    auto access = catalyst::CurrentAccess::get(); return cache_first(access, fields_.get<3>(), key, value);
}
bool AdaptiveExecutionContext::record_shuffle_id(int32_t id) const {
    (void)local_self<AdaptiveExecutionContext>();
    return fields_.get<4>().insert(id).second;
}
void AdaptiveExecutionContext::evict_stage(MaterializationOutcome::Ptr outcome) const {
    auto access = catalyst::CurrentAccess::get();
    if (!outcome) throw std::invalid_argument("AQE eviction requires an actual invalidated outcome");
    (void)access.member(outcome);
    auto &cache = fields_.get<3>();
    cache.erase(std::remove_if(cache.begin(), cache.end(), [&](const auto &entry) {
        return access.local(entry.second)->outcome() == outcome;
    }), cache.end());
}
bool AdaptiveExecutionContext::contains_shuffle_id(int32_t id) const {
    (void)local_self<AdaptiveExecutionContext>();
    return fields_.get<4>().count(id) != 0;
}
} // namespace lemo::execution::adaptive
