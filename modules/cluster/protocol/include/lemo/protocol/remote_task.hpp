#pragma once
#include "lemo/protocol/task.hpp"
#include "lemo/common/log_context.hpp"
#include "lemo/protocol/worker_resources.hpp"
#include "lemo/transport/endpoint.hpp"
#include <optional>
#include <map>
#include <memory>
#include <utility>

namespace lemo {
struct WorkerCapacity { uint32_t slots = 0, running = 0, queued = 0; };
struct WorkerInventory {
    std::string worker_id;
    std::string duckdb_version;
    uint32_t task_protocol = current_task_protocol, remote_protocol = 10;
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
    uint32_t scan_preparation_protocol = 0; // Optional capability; zero is the original path.
    uint32_t task_result_protocol = 0;
    uint32_t task_definition_protocol = 0;
    uint32_t broadcast_metadata_protocol = 0;
    uint32_t result_archive_protocol = 0;
    std::string root_lock_identity = {}, previous_incarnation = {};
    std::string boot_sequence_id = {};
    uint64_t boot_generation = 0;
    std::string result_root_sha256 = {};
};

enum class InputOrigin { Unknown = 0, ExchangeOutput = 2 };
struct RemoteFile {
    Endpoint owner;
    std::string key;
    uint64_t bytes = 0;
    Endpoint fallback;
    std::string fallback_key;
    InputOrigin origin = InputOrigin::Unknown;
    std::vector<uint64_t> parquet_parts;
    ShuffleFormat format = ShuffleFormat::Parquet;
};

// Immutable selected-output snapshot plus a logical Exchange slice. Locations
// are resolved in bounded pages by the reader, never copied into every Task.
struct RemoteShuffleRead {
    uint32_t input = 0;
    Endpoint tracker;
    std::string snapshot;
    uint32_t stage = 0, port = 0, exchange = 0;
    uint32_t map_begin = 0, map_end = 0;
    uint32_t bucket_begin = 0, bucket_end = 0;
    bool broadcast = false;
};
struct ShuffleBlockIdentity {
    TaskIdentity producer;
    std::string incarnation;
    uint32_t port = 0, bucket = 0;
    std::string snapshot;
};
enum class ShuffleOutputState { Unknown = 0, Selected = 1, Revoked = 2 };
struct ShuffleOutputCheck {
    Endpoint tracker;
    ShuffleBlockIdentity block;
};
struct ShuffleBlockMetadata {
    ShuffleBlockIdentity identity;
    RemoteFile file;
    std::string sha256;
    bool empty = false;
};
struct ShuffleMetadataRequest {
    std::string query;
    RemoteShuffleRead read;
    uint64_t offset = 0;
    uint32_t count = 128;
};
struct ShuffleMetadataPage {
    std::string snapshot;
    uint64_t offset = 0, total = 0;
    std::vector<ShuffleBlockMetadata> blocks;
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
    StorageSchema schema;
    std::vector<BroadcastBlock> blocks;
    std::vector<BroadcastBlock> empty_blocks; // Selected zero-payload producers, identity/version only.
};

// Optional scan preparation consumes an immutable complete key domain. These
// are auxiliary references, never ordinary Task inputs or recovery authority.
struct ScanKeyBlock {
    TaskIdentity producer;
    std::string incarnation;
    uint32_t port = 0, partition = 0;
    RemoteFile file;
    std::string sha256;
    bool empty = false;
};
struct ScanKeyDomain {
    uint32_t target_port = 0, target_column = 0, key_column = 0;
    StorageSchema schema;
    std::vector<ScanKeyBlock> blocks;
};
std::string encode_scan_key_domains(const std::vector<ScanKeyDomain> &);
std::vector<ScanKeyDomain> decode_scan_key_domains(const std::string &);
void validate_scan_key_domains(const std::vector<ScanKeyDomain> &, const TaskSpec &);

class SharedBroadcastDescription;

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
    std::vector<ScanKeyDomain> scan_keys = {};
    std::shared_ptr<const SharedBroadcastDescription> broadcast_description = {};
    bool broadcast_metadata_eligible = false; // Master-local hint; never bypasses wire validation.
    std::vector<RemoteShuffleRead> shuffle_reads = {};
    // Optional failure-path qualification; no effect on successful reads.
    std::map<uint32_t, ShuffleOutputCheck> input_checks = {};
    // Sender-local lifetime only; excluded from wire/canonical comparison.
    std::shared_ptr<const void> shuffle_snapshot_hold = {};
    // Sender-local process placement hints from that same selected snapshot.
    // Sorted and unique by canonical Worker endpoint and incarnation.
    std::vector<std::pair<std::string,std::string>> preferred_shuffle_workers = {};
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

class CheckedRemoteTaskSnapshot;
// Read-only candidate: callers may inspect it before final validation, but
// cannot replace inputs/computation or change the logical Task identity.
class RemoteAttemptSnapshot {
public:
    const RemoteTask &task() const { return task_; }
    std::shared_ptr<const RemoteTask> finish() &&;
private:
    friend class CheckedRemoteTaskSnapshot;
    RemoteAttemptSnapshot(RemoteTask task, std::optional<size_t> bytes, uint32_t original_attempt)
        : task_(std::move(task)), text_bytes_(bytes), original_attempt_(original_attempt) {}
    RemoteTask task_;
    std::optional<size_t> text_bytes_;
    uint32_t original_attempt_;
};
// Evidence for this exact normalized value, not selection/dispatch authority.
class CheckedRemoteTaskSnapshot {
public:
    static CheckedRemoteTaskSnapshot prepare(RemoteTask task);
    const std::shared_ptr<const RemoteTask> &task() const;
    RemoteAttemptSnapshot bind_attempt(uint32_t attempt, std::string registration, AttemptLogContext context) const;
private:
    CheckedRemoteTaskSnapshot(RemoteTask task, std::optional<size_t> bytes)
        : task_(std::make_shared<const RemoteTask>(std::move(task))), text_bytes_(bytes) {}
    std::shared_ptr<const RemoteTask> task_;
    std::optional<size_t> text_bytes_;
};

enum class TaskFailureCategory { Execution = 1, Fetch = 2, Infrastructure = 3 };
enum class EngineErrorPhase { Prepare = 1, Pending = 2, Execute = 3, Fetch = 4 };
struct EngineDiagnostic {
    std::string engine, version;
    EngineErrorPhase phase = static_cast<EngineErrorPhase>(0);
    std::optional<uint32_t> code;
};
// Immutable failure facts. Retry/failure-budget policy belongs to master.
struct TaskFailure {
    TaskFailureCategory category = static_cast<TaskFailureCategory>(0);
    std::string message;
    std::optional<uint32_t> input;
    std::optional<EngineDiagnostic> engine;
    std::optional<ShuffleBlockIdentity> shuffle = {};
};
void validate_task_failure(const TaskFailure &failure);
const char *task_failure_category_name(TaskFailureCategory category);
const char *engine_error_phase_name(EngineErrorPhase phase);

struct RemoteStatus {
    std::string state;
    uint64_t executions = 0;
    std::optional<TaskFailure> failure;
    std::optional<ResultManifest> result;
    std::string cancellation_reason;
    // Same Worker observation order as inventory snapshots and status notices.
    uint64_t observation_sequence = 0;
    const std::string &detail() const { return failure ? failure->message : cancellation_reason; }
    std::optional<uint32_t> failed_input() const { return failure ? failure->input : std::nullopt; }
};
void validate_remote_status(const RemoteStatus &status);
struct TaskResultMetadata {
    std::optional<ResultManifest> result;
    std::vector<std::string> sha256;
    uint64_t observation_sequence = 0;
    bool use_legacy = false;
};
void validate_task_result_metadata(const TaskResultMetadata &,const TaskIdentity &);

// Advisory, acknowledged state notification. Full results/errors are fetched
// once after a terminal notice; this message never selects an Attempt.
struct TaskStatusUpdate {
    uint64_t sequence = 0;
    TaskIdentity identity;
    std::string state;
    std::string trace_parent = {}; // Optional RPC submission link; no execution authority.
};
bool terminal_task_status(const std::string &state);
void validate_task_status_updates(const std::vector<TaskStatusUpdate> &updates);

} // namespace lemo
