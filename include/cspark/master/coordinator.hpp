#pragma once
#include "cspark/master/scheduling.hpp"
#include "cspark/master/stage_outputs.hpp"
#include "cspark/plan/plan.hpp"
#include <atomic>
#include <memory>

namespace cspark {
class TaskSchedulerImpl;
class OptimizerFeedbackPlan;
struct RemoteResultFile {
    TaskIdentity identity;
    uint32_t output = 0;
    Endpoint owner;
    std::string incarnation, key;
    uint64_t bytes = 0;
    std::string sha256;
};
using PrepareTablePublication = std::function<RemoteTableWrite(const TaskIdentity &)>;
// Return the Catalog-confirmed SHA-256 for the exact target and output byte count.
using ConfirmTablePublication = std::function<std::string(const RemoteTableWrite &, const OutputFile &)>;

// Restore a bounded selection marker and recheck every durable receipt. This
// does not verify Parquet rows/schema or commit a table; callers must do so.
std::vector<PublishedTableOutput> read_remote_table_outputs(
    const std::filesystem::path &directory, const Schema &expected_schema,
    const std::string &expected_query, const Endpoint &expected_catalog,
    const std::string &expected_request, ConfirmTablePublication confirm);

// Connector owns payloads and durable native receipts; scheduler owns selection.
struct NativeWriteCallbacks {
    std::function<std::string(const TaskIdentity &)> prepare;
    std::function<void(const TaskIdentity &, const std::string &, const ResultManifest &)> confirm;
};

class NetworkCoordinator {
public:
    NetworkCoordinator(std::filesystem::path job, NetworkOptions options, SchedulingHooks scheduling,
        std::shared_ptr<TaskSchedulerImpl> scheduler = {},
        std::shared_ptr<const OptimizerFeedbackPlan> feedback = {});
    ~NetworkCoordinator();
    std::filesystem::path execute(const ExecutionPlan &plan);
    // Publishes only a selected-file manifest; Worker leases retain payloads.
    // Consumer must renew/release those leases. No final payload is downloaded.
    std::vector<RemoteResultFile> execute_remote_partitioned(const ExecutionPlan &plan);
    // Requires a table-output result stage and identity result_sql. Preserves one
    // selected Attempt per task as durable local files; no row merge or table commit.
    // Success publishes table-output/selected.txt before normal Worker cleanup.
    std::vector<ResultManifest> execute_table(const ExecutionPlan &plan, NativeWriteCallbacks native = {});
    // Reserves a distinct URI per attempt through prepare; confirm checks its
    // durable receipt. Final data is not mirrored to the Coordinator.
    std::vector<PublishedTableOutput> execute_table_remote(const ExecutionPlan &plan,
        PrepareTablePublication prepare, ConfirmTablePublication confirm);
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
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace cspark
