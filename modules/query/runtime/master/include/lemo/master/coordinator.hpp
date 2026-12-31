#pragma once
#include "lemo/common/async_log.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/master/scheduling.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/write_execution.hpp"
#include <atomic>
#include <memory>
#include <vector>

namespace lemo {
namespace master_detail { class RemoteResultHandoff; }
class AdaptiveMaterializationObserver;
class DiskCacheGeneration;
class TaskSchedulerImpl;
class ValidatedAdaptivePlan;
class StageOutputTracker;
class TaskSchedulerQuery;
// One SQL's serial Job domain. Close through the last Coordinator before
// releasing preparation owners. Selection and Attempt allocation stay with
// the original tracker and scheduler; no output cache duplicates their facts.
class SqlExecutionDomain final {
public:
    SqlExecutionDomain();
    ~SqlExecutionDomain();
private:
    friend class NetworkCoordinator;
    void drain_preparation_reads() noexcept;
    std::string query_;
    uint64_t proposal_sequence_ = 0; // Shared by serial Jobs of this SQL execution.
    std::shared_ptr<StageOutputTracker> outputs_;
    std::shared_ptr<TaskSchedulerQuery> scheduler_;
    std::vector<std::shared_ptr<ExecutionLifecycle>> preparation_reads_;
    bool active_ = false, closed_ = false;
    SchedulingHooks closing_hooks_;
    std::filesystem::path diagnostics_directory_;
};
class NetworkCoordinator {
public:
    NetworkCoordinator(std::filesystem::path job, NetworkOptions options, SchedulingHooks scheduling,
        std::shared_ptr<TaskSchedulerImpl> scheduler, std::filesystem::path diagnostic_spool = {},
        AsyncLogFile history = {}, std::shared_ptr<SqlExecutionDomain> domain = {}, bool preparation_job = false);
    ~NetworkCoordinator();
    void attach_table_attempt_observer(TableAttemptObserver);
    // Query-local test seam. A true result aborts only an admitted graph before its first write.
    void attach_graph_install_abort_check(std::function<bool(const ValidatedAdaptivePlan &)>);
    // Query-local fixture seam after the current Stage materialization reaches its observer.
    using ObservedMaterialization = std::function<void(AdaptiveMaterializationObserver &,
        const std::shared_ptr<const Materialization> &)>;
    void attach_observed_materialization(ObservedMaterialization);
    void attach_lifecycle(std::shared_ptr<ExecutionLifecycle>);
    void finish_shared_execution() noexcept;
    PreparedExchangeOutputs execute_exchanges(QueryExecutionDefinition);
    // Execute the fixed cache-fill computation, using the same DAGScheduler
    // and OutputTracker as reads. No SQL result or Exchange is synthesized.
    // False means no publication by this action. An admitted action retires
    // its failed fill, preserving Worker release obligations for the owner.
    bool execute_cache_fill(std::shared_ptr<const ExecutionPlanSnapshot>, DiskCacheGeneration &,
        const std::vector<std::shared_ptr<const DiskCacheGeneration>> &inputs = {});
    DeliveredQueryResult execute_result(const ExecutionPlan &plan, QueryResultDelivery delivery);
    DeliveredQueryResult execute_result(const CompiledQuery &plan, QueryResultDelivery delivery);
    DeliveredQueryResult execute_result(QueryExecutionDefinition definition, QueryResultDelivery delivery);
    // Share an already validated query-owned definition; never re-admit a
    // different query or borrow mutable caller storage.
    DeliveredQueryResult execute_result(std::shared_ptr<const ExecutionPlanSnapshot> plan,
        std::shared_ptr<const AdaptivePhysicalPlan> adaptive, QueryResultDelivery delivery,
        ExecutionPreparationFactory preparation = {});
    std::filesystem::path execute(const CompiledQuery &plan);
    std::filesystem::path execute(const ExecutionPlan &plan);
    // Requires a table-output result stage. Preserves one
    // selected Attempt per task as durable local files; no row merge or table commit.
    // Success returns an owned in-memory selection after normal Worker cleanup;
    // transaction/Catalog owns durable registration and commit.
    std::vector<ResultManifest> execute_table(const ExecutionPlan &plan);
    std::vector<ResultManifest> execute_table(std::shared_ptr<const ExecutionPlanSnapshot> plan);
    std::vector<ResultManifest> execute_table(QueryExecutionDefinition);
    // Called by the execution owner after execute_table has returned or thrown.
    bool confirm_table_execution_drained() const;
    // May run concurrently with execute. True means cancellation is accepted
    // (including repeated cancellation); false means publication or failure already
    // won the terminal decision. Callers must preserve that execution outcome.
    // Accepted cancellation fences further submissions and final publication,
    // and waits for already admitted submission calls to exit.
    // Execution exit sends best-effort remote cancellation; unreachable workers
    // may continue running.
    // QueryService may still prevent native commit after a successful local
    // table handoff. This opt-in does not cancel/overwrite the handoff itself;
    // failed execution and normal query publication remain terminal.
    bool request_cancel(bool before_table_commit = false);
    struct Diagnostics {AsyncLogFile events;std::filesystem::path owned_directory;};
    std::shared_ptr<const Diagnostics> diagnostics() const;
    const std::string &query_id() const;
    bool adaptive_replanning_enabled() const;
    uint32_t adaptive_default_parallelism() const;
    ShuffleOutputState check_shuffle_output(const ShuffleBlockIdentity &) const;
    ShuffleMetadataPage shuffle_metadata(const ShuffleMetadataRequest &request) const;
    const std::vector<RemoteAttempt> &attempts() const;
private:
    friend class master_detail::RemoteResultHandoff;
    std::filesystem::path run(const ExecutionPlan &plan,
        std::shared_ptr<const ExecutionPlanSnapshot> snapshot = {});
    DeliveredQueryResult execute_result_impl(const ExecutionPlan &plan, QueryResultDelivery delivery,
        std::shared_ptr<const ExecutionPlanSnapshot> snapshot);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace lemo
