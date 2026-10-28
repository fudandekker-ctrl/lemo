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

struct TablePublicationCallbacks {
    PrepareTablePublication prepare;
    ConfirmTablePublication confirm;
};
// Called with the original plan while holding the query lease, before recovery mutations.
using RestoreTablePublication = std::function<TablePublicationCallbacks(const ExecutionPlan &)>;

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
    NetworkCoordinator(std::filesystem::path job, std::vector<Endpoint> workers, NetworkOptions options = {}, SchedulingHooks scheduling = {},
        std::shared_ptr<TaskSchedulerImpl> scheduler = {},
        std::shared_ptr<const OptimizerFeedbackPlan> feedback = {});
    ~NetworkCoordinator();
    // Same-host continuation of an unfinished ordinary query; keeps identity,
    // retry budget and delivery mode. Partitioned modes return their local/remote manifest.
    static std::filesystem::path resume(const std::filesystem::path &job, const std::string &query,
                                        const std::vector<Endpoint> &workers);
    // Resume only a local table handoff; does not commit Catalog metadata.
    static std::vector<ResultManifest> resume_table(const std::filesystem::path &job, const std::string &query,
                                                   const std::vector<Endpoint> &workers);
    // Same-host remote handoff recovery. Rechecks original Catalog receipts; does not commit a table.
    static std::vector<PublishedTableOutput> resume_table_remote(const std::filesystem::path &job,
        const std::string &query, const std::vector<Endpoint> &workers, RestoreTablePublication restore);
    // Local inputs are streamed from the coordinator; object inputs are read directly by workers.
    // Empty map_sql uses the typed graph; custom SQL explicitly retains the old contract.
    std::filesystem::path aggregate(const std::vector<std::filesystem::path> &inputs,
                                   const std::string &map_sql = {}, uint32_t partitions = 2);
    // BIGINT user_id equi inner join; inputs carry BIGINT amount payloads.
    std::filesystem::path inner_join(const std::vector<std::filesystem::path> &left,
                                     const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);
    std::filesystem::path execute(const ExecutionPlan &plan);
    // Identity typed results published as immutable local partitions plus a
    // durable selection marker. Does not produce a downloadable merged Parquet.
    // Admission receives a conservative total of retained/download candidate
    // bytes before transferring payloads; its owner retains quota through cleanup.
    // Returns the just-published validated file list without a second payload
    // scan. Recovery still validates the durable marker and every payload.
    std::vector<std::filesystem::path> execute_partitioned(const ExecutionPlan &plan,
        std::function<void(uint64_t)> admit_bytes = {});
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
    // Accepted cancellation fences further submissions and final publication.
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
    explicit NetworkCoordinator(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

} // namespace cspark
