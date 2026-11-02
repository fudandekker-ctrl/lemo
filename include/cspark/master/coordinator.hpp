#pragma once
#include "cspark/master/scheduling.hpp"
#include "cspark/master/stage_outputs.hpp"
#include "cspark/plan/plan.hpp"
#include "cspark/master/compiled_query.hpp"
#include <atomic>
#include <memory>

namespace cspark {
class TaskSchedulerImpl;
struct RemoteResultFile {
    TaskIdentity identity;
    uint32_t output = 0;
    Endpoint owner;
    std::string incarnation, key;
    uint64_t bytes = 0;
    std::string sha256;
};
enum class QueryResultDelivery { LocalFile, RemotePartitions };
// Published query output. Remote references retain their Worker leases; local
// delivery owns the published file. Neither form authorizes table commit.
struct DeliveredQueryResult {
    std::filesystem::path artifact;
    std::vector<RemoteResultFile> remote_files;
};
class NetworkCoordinator {
public:
    NetworkCoordinator(std::filesystem::path job, NetworkOptions options, SchedulingHooks scheduling,
        std::shared_ptr<TaskSchedulerImpl> scheduler);
    ~NetworkCoordinator();
    DeliveredQueryResult execute_result(const ExecutionPlan &plan, QueryResultDelivery delivery);
    DeliveredQueryResult execute_result(const CompiledQuery &plan, QueryResultDelivery delivery);
    std::filesystem::path execute(const CompiledQuery &plan);
    std::filesystem::path execute(const ExecutionPlan &plan);
    // Publishes only a selected-file manifest; Worker leases retain payloads.
    // Consumer must renew/release those leases. No final payload is downloaded.
    std::vector<RemoteResultFile> execute_remote_partitioned(const ExecutionPlan &plan);
    std::vector<RemoteResultFile> execute_remote_partitioned(const CompiledQuery &plan);
    // Requires a table-output result stage. Preserves one
    // selected Attempt per task as durable local files; no row merge or table commit.
    // Success publishes table-output/selected.txt before normal Worker cleanup.
    std::vector<ResultManifest> execute_table(const ExecutionPlan &plan);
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
    const std::string &query_id() const;
    const std::vector<RemoteAttempt> &attempts() const;
private:
    std::filesystem::path run(const ExecutionPlan &plan);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace cspark
