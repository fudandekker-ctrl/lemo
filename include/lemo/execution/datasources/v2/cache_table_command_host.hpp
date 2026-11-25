// Apache Spark 4.0.1 CacheTableExec.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/collected_plan_result.hpp"
#include "lemo/catalyst/table_identifier.hpp"
#include "lemo/catalyst/catalog/identifier.hpp"
#include "lemo/rdd/storage_level.hpp"
#include <map>
namespace lemo::execution::datasources::v2 {
// Source CreateViewCommand arguments that actually vary for CACHE TABLE AS.
// The host must create a LocalTempView with empty user columns/comment/collation/
// properties, allowExisting=false, replace=false and isAnalyzed=true. It must
// retain the actual query and referred temporary-function identities.
struct CacheTableTempView {
    catalyst::TableIdentifier name;
    catalyst::LogicalPlan::Ptr query;
    std::string original_text;
    std::vector<std::string> referred_temp_functions;
};
// Actual Session/catalog/action/native-result adapters only. Cache registration,
// query normalization, eager/lazy decisions and rollback remain in source owners.
// Implementations retain managed dependencies with Members and Trace; this role
// is never an untyped native callback or an alternate query/cache registry.
class CacheTableCommandHost : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const CacheTableCommandHost>;
    using SessionPtr = QueryExecutionSession::Ptr;
    using Options = std::map<std::string,std::string>;
    virtual storage::StorageLevel::Ptr default_cache_storage_level(SessionPtr) const = 0;
    // Actual Dataset.ofRows(query).count action, not a cache-statistics estimate
    // or a fabricated result. Preserve this QueryExecution's actual Session/LP.
    virtual int64_t count(SessionPtr, QueryExecution::Ptr) const = 0;
    virtual void create_local_temp_view(SessionPtr, const CacheTableTempView &) const = 0;
    virtual void drop_local_temp_view(SessionPtr, const catalyst::Identifier &) const = 0;
    // The existing native completed-result backend supplies source Seq.empty.
    virtual CollectedPlanResult::Ptr empty_result() const = 0;
    virtual void warn_invalid_options(const Options &) const = 0;
    virtual void log_cleanup_failure(std::exception_ptr) const noexcept = 0;
protected:
    explicit CacheTableCommandHost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
