#pragma once

#include "cspark/plan/plan.hpp"

#include <chrono>
#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>

namespace cspark {

struct Endpoint {
    std::string host = "127.0.0.1";
    uint16_t port = 0;
    std::string str() const;
    static Endpoint parse(const std::string &value);
};

class NetworkError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class WorkerBusy : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
struct WorkerCapacity { uint32_t slots = 0, running = 0, queued = 0; };
struct WorkerInventory {
    std::string worker_id;
    std::string duckdb_version;
    uint32_t task_protocol = 1, remote_protocol = 5;
    std::string hash_semantics;
    uint32_t slots = 0;
    uint64_t threads = 0, memory_bytes = 0;
    std::vector<std::string> active_attempts;
};

// A registration is a membership generation, distinct from a process incarnation.
struct SchedulingWorker {
    Endpoint endpoint;
    std::string incarnation, registration;
    uint32_t slots = 0;
};
struct SchedulingHooks {
    std::function<std::vector<SchedulingWorker>()> discover;
    std::function<bool(const SchedulingWorker &, const TaskIdentity &)> reserve;
    std::function<void(const SchedulingWorker &, const TaskIdentity &)> release;
    std::function<bool(const SchedulingWorker &)> valid;
    std::function<bool(const SchedulingWorker &, const std::function<void()> &)> accept;
    std::function<void(const SchedulingWorker &, const std::string &, bool)> finish_query;
};

enum class InputOrigin { Unknown, CoordinatorSource, ExchangeOutput };
struct RemoteFile {
    Endpoint owner;
    std::string key;
    uint64_t bytes = 0;
    Endpoint fallback;
    std::string fallback_key;
    InputOrigin origin = InputOrigin::Unknown;
};

struct RemoteTableWrite {
    Endpoint catalog;
    std::string request_id;
    std::string uri;
};
using TablePublisher = std::function<void(const std::filesystem::path &, const RemoteTableWrite &, const std::atomic<bool> *)>;
using TableReleaseCheck = std::function<void(const std::filesystem::path &, const RemoteTableWrite &)>;
struct RemoteTask {
    TaskSpec spec;
    std::vector<RemoteFile> files;
    std::optional<RemoteTableWrite> publication;
    std::string registration = {};
};

std::string remote_task_key(const TaskIdentity &id);
std::string encode_remote_task(const RemoteTask &task);
RemoteTask decode_remote_task(const std::string &text);

// Reservation alone consumes an attempt ID, including a crash before request preparation.
struct AttemptCheckpoint {
    TaskIdentity identity;
    Endpoint worker;
    std::string incarnation;
    std::optional<RemoteTask> request;
    std::optional<ResultManifest> selected;
    std::string publication_sha256;
    std::vector<std::string> output_sha256;
    bool invalidated = false;
};
// Recognizes protocol .tmp files and strictly named immutable-publisher leftovers.
bool is_attempt_checkpoint_staging(const std::filesystem::path &path);
// Trusted, exclusively owned query directories. Both publications are immutable.
void reserve_attempt(const std::filesystem::path &directory, const TaskIdentity &identity,
                     const Endpoint &worker, const std::string &incarnation);
void save_attempt_request(const std::filesystem::path &directory, const RemoteTask &request);
// Records a checked remote result, not a guarantee that its data is still available.
void save_attempt_selection(const std::filesystem::path &directory, const ResultManifest &result,
                            const std::string &publication_sha256 = {},
                            const std::vector<std::string> &output_sha256 = {});
void invalidate_attempt_selection(const std::filesystem::path &directory, const TaskIdentity &identity);
std::vector<AttemptCheckpoint> load_attempt_checkpoints(const std::filesystem::path &directory,
                                                      const std::string &expected_query);

// A bounded-thread TCP RPC server. Files are exported by registered opaque keys,
// never by client-supplied filesystem paths. Worker mode adds an execution pool.
class NetworkServer {
public:
    NetworkServer(Endpoint bind, std::string advertise_host, std::filesystem::path root, bool worker,
                  std::function<std::string(const std::string &)> service = {}, TablePublisher publisher = {}, TableReleaseCheck release_check = {}, TableReleaseCheck reconcile = {});
    ~NetworkServer();
    NetworkServer(const NetworkServer &) = delete;
    NetworkServer &operator=(const NetworkServer &) = delete;
    Endpoint endpoint() const;
    std::string incarnation() const;
    std::string worker_id() const;
    void set_cluster_registration(const std::string &registration);
    void publish(const std::string &key, const std::filesystem::path &file);
    void start();
    void wait();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

struct RemoteStatus {
    std::string state;
    uint64_t executions = 0;
    std::string detail;
    std::optional<ResultManifest> result;
    std::optional<uint32_t> failed_input;
};

struct NetworkStats {
    uint64_t files_sent = 0;
    uint64_t bytes_sent = 0;
    uint64_t executions = 0;
};

// Cumulative completed-attempt wall times in nanoseconds, including failed attempts.
// Concurrent attempts add independently; totals are not query latency or CPU time.
struct WorkerTimings {
    uint64_t completed_attempts = 0, total_ns = 0, input_fetch_ns = 0, task_execute_ns = 0, publication_ns = 0;
    uint64_t source_fetch_ns = 0, exchange_fetch_ns = 0, unknown_fetch_ns = 0;
    uint64_t source_bytes = 0, exchange_bytes = 0, unknown_bytes = 0;
    uint64_t process_user_ns = 0, process_system_ns = 0;
    bool process_cpu_available = false;
};

class NetworkClient {
public:
    explicit NetworkClient(Endpoint endpoint, int timeout_ms = 500);
    std::string health();
    std::string service(const std::string &request);
    NetworkStats stats();
    WorkerTimings timings();
    // Empty if profiling was disabled; only successful live attempts are readable.
    std::string profile(const std::string &incarnation, const TaskIdentity &id);
    WorkerCapacity capacity(const std::string &incarnation);
    WorkerInventory inventory(const std::string &incarnation);
    void submit(const std::string &incarnation, const RemoteTask &task);
    bool cancel(const std::string &incarnation, const TaskIdentity &id);
    // Requires closed/drained query and a server-verified durable publication.
    void release_publication(const std::string &incarnation, const TaskIdentity &id);
    // New Worker holding the exclusive root lock may clean a prior locked session.
    void release_previous_publication(const std::string &incarnation,
        const std::string &previous_incarnation, const TaskIdentity &id);
    void reconcile_publication(const std::string &incarnation, const TaskIdentity &id);
    void reconcile_previous_publication(const std::string &incarnation,
        const std::string &previous_incarnation, const TaskIdentity &id);
    // Fence all future submissions for this query in this worker incarnation.
    // True means ephemeral attempts/files are reclaimed; publication recovery copies remain.
    // False means execution is still unwinding; repeat to confirm cleanup.
    bool close_query(const std::string &incarnation, const std::string &query_id);
    RemoteStatus status(const std::string &incarnation, const TaskIdentity &id);
    void download(const std::string &key, uint64_t bytes, const std::filesystem::path &destination);
private:
    Endpoint endpoint_;
    int timeout_ms_;
};

struct NetworkOptions {
    uint32_t max_attempts = 3;
    int rpc_timeout_ms = 500;
    int task_timeout_ms = 60000;
    int admission_timeout_ms = 60000;
    std::string advertise_host = "127.0.0.1";
};

struct RemoteAttempt {
    TaskIdentity identity;
    Endpoint worker;
    std::string state;
    std::string detail;
};

struct PublishedTableOutput {
    TaskIdentity identity;
    RemoteTableWrite target;
    uint64_t rows = 0, bytes = 0;
    std::string sha256;
    Endpoint worker;
    std::string incarnation;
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

class NetworkCoordinator {
public:
    NetworkCoordinator(std::filesystem::path job, std::vector<Endpoint> workers, NetworkOptions options = {}, SchedulingHooks scheduling = {});
    ~NetworkCoordinator();
    // Same-host continuation of an unfinished ordinary query; keeps its identity and retry budget.
    static std::filesystem::path resume(const std::filesystem::path &job, const std::string &query,
                                        const std::vector<Endpoint> &workers);
    // Resume only a local table handoff; does not commit Catalog metadata.
    static std::vector<ResultManifest> resume_table(const std::filesystem::path &job, const std::string &query,
                                                   const std::vector<Endpoint> &workers);
    // Same-host remote handoff recovery. Rechecks original Catalog receipts; does not commit a table.
    static std::vector<PublishedTableOutput> resume_table_remote(const std::filesystem::path &job,
        const std::string &query, const std::vector<Endpoint> &workers, RestoreTablePublication restore);
    // Legacy local inputs are streamed from the coordinator; object plan inputs are read directly by workers.
    std::filesystem::path aggregate(const std::vector<std::filesystem::path> &inputs,
                                   const std::string &map_sql = {}, uint32_t partitions = 2);
    // BIGINT user_id equi inner join; inputs carry BIGINT amount payloads.
    std::filesystem::path inner_join(const std::vector<std::filesystem::path> &left,
                                     const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);
    std::filesystem::path execute(const ExecutionPlan &plan);
    // Requires a WriteTable result stage and identity result_sql. Preserves one
    // selected Attempt per task as durable local files; no row merge or table commit.
    // Success publishes table-output/selected.txt before normal Worker cleanup.
    std::vector<ResultManifest> execute_table(const ExecutionPlan &plan);
    // Reserves a distinct URI per attempt through prepare; confirm checks its
    // durable receipt. Final data is not mirrored to the Coordinator.
    std::vector<PublishedTableOutput> execute_table_remote(const ExecutionPlan &plan,
        PrepareTablePublication prepare, ConfirmTablePublication confirm);
    // May run concurrently with execute. True means cancellation is accepted
    // (including repeated cancellation); false means execution already terminated.
    // Accepted cancellation fences further submissions and final publication.
    // Execution exit sends best-effort remote cancellation; unreachable workers
    // may continue running.
    bool request_cancel();
    const std::string &query_id() const;
    const std::vector<RemoteAttempt> &attempts() const;
private:
    struct Impl;
    explicit NetworkCoordinator(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

} // namespace cspark
