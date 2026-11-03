#pragma once
#include "cspark/protocol/task.hpp"
#include "cspark/common/log_context.hpp"
#include "cspark/protocol/worker_resources.hpp"
#include "cspark/transport/endpoint.hpp"
#include <optional>
#include <map>

namespace cspark {
struct WorkerCapacity { uint32_t slots = 0, running = 0, queued = 0; };
struct WorkerInventory {
    std::string worker_id;
    std::string duckdb_version;
    uint32_t task_protocol = 37, remote_protocol = 9;
    std::string hash_semantics;
    uint32_t slots = 0;
    uint64_t threads = 0, memory_bytes = 0;
    std::vector<std::string> active_attempts;
    uint64_t resource_revision = 0;
    bool resource_ready = true;
    WorkerResourceConfig resource_config;
    uint32_t result_lease_protocol = 0; // Missing in inventory v1/v2.
    uint32_t task_status_protocol = 0; // Missing in inventory v1/v2/v3.
    // Shared observation order with RemoteStatus and TaskStatusUpdate within
    // a Worker incarnation; zero is legacy.
    uint64_t snapshot_sequence = 0;
    uint32_t registration_protocol = 0;
    std::string installed_registration;
    bool registration_ready = false;
    uint32_t retiring_attempts = 0;
};


enum class InputOrigin { Unknown = 0, ExchangeOutput = 2 };
struct RemoteFile {
    Endpoint owner;
    std::string key;
    uint64_t bytes = 0;
    Endpoint fallback;
    std::string fallback_key;
    InputOrigin origin = InputOrigin::Unknown;
};

// A complete immutable consumption domain, derived from selected outputs.
// Input indices route bytes only; they are excluded from the version identity.
struct BroadcastBlock {
    uint32_t input = 0;
    TaskIdentity producer;
    std::string incarnation;
    uint32_t port = 0, partition = 0;
};
struct BroadcastObject {
    std::string id, version;
    uint32_t port = 0; // Consumer routing only, excluded from identity.
    Schema schema;
    std::vector<BroadcastBlock> blocks;
};

struct RemoteTask {
    TaskSpec spec;
    std::vector<RemoteFile> files;
    std::string registration = {};
    // Broadcast input index -> digest of the currently selected immutable block.
    std::map<uint32_t, std::string> broadcast_inputs = {};
    // Every selected Exchange block, independent of its read/cache strategy.
    std::map<uint32_t, std::string> input_sha256 = {};
    AttemptLogContext log_context = {}; // Excluded from canonical Remote text and replay checks.
    std::vector<BroadcastObject> broadcasts = {};
};

// Location-independent selected-content fingerprint. Keeps order/occurrences,
// producer Attempts/incarnations, layout coordinates, schema, size and digest.
std::string broadcast_version(const RemoteTask &task, const BroadcastObject &object);

std::string remote_task_key(const TaskIdentity &id);
std::string encode_remote_task(const RemoteTask &task);
RemoteTask decode_remote_task(const std::string &text);
// Owned, canonical local snapshot. Retains TaskSpec codec checks without
// quoting and parsing the entire TaskSpec again inside a Remote text envelope.
RemoteTask make_remote_task_snapshot(RemoteTask task);

struct RemoteStatus {
    std::string state;
    uint64_t executions = 0;
    std::string detail;
    std::optional<ResultManifest> result;
    std::optional<uint32_t> failed_input;
    // Same Worker observation order as inventory snapshots and status notices.
    uint64_t observation_sequence = 0;
};

// Advisory, acknowledged state notification. Full results/errors are fetched
// once after a terminal notice; this message never selects an Attempt.
struct TaskStatusUpdate {
    uint64_t sequence = 0;
    TaskIdentity identity;
    std::string state;
};
bool terminal_task_status(const std::string &state);
void validate_task_status_updates(const std::vector<TaskStatusUpdate> &updates);

// One Attempt observation. Readiness is independent of the task's terminal state;
// completed measurements keep the Worker's timestamps and disjoint phase totals.
struct WorkerAttemptTimings {
    bool ready = false;
    uint64_t started_ms = 0, finished_ms = 0;
    uint64_t total_ns = 0, input_fetch_ns = 0, task_execute_ns = 0, publication_ns = 0;
};

// Cumulative completed-attempt wall times in nanoseconds, including failed attempts.
// Concurrent attempts add independently; totals are not query latency or CPU time.
// Classified fetch counters sum per-input elapsed time (up to four parallel
// readers). Since timings v5 input_fetch_ns counts unhidden fetch/wait wall
// time; reads may overlap task_execute_ns. The outer phases remain disjoint.
struct WorkerTimings {
    uint64_t completed_attempts = 0, total_ns = 0, input_fetch_ns = 0, task_execute_ns = 0, publication_ns = 0;
    uint64_t source_fetch_ns = 0, exchange_fetch_ns = 0, unknown_fetch_ns = 0;
    uint64_t source_bytes = 0, exchange_bytes = 0, unknown_bytes = 0;
    uint64_t process_user_ns = 0, process_system_ns = 0;
    bool process_cpu_available = false;
};

} // namespace cspark
