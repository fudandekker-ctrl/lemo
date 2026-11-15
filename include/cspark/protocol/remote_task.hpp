#pragma once
#include "cspark/protocol/task.hpp"
#include "cspark/common/log_context.hpp"
#include "cspark/protocol/worker_resources.hpp"
#include "cspark/transport/endpoint.hpp"
#include <optional>
#include <map>
#include <memory>

namespace cspark {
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
    Schema schema;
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
    Schema schema;
    std::vector<ScanKeyBlock> blocks;
};
std::string encode_scan_key_domains(const std::vector<ScanKeyDomain> &);
std::vector<ScanKeyDomain> decode_scan_key_domains(const std::string &);
void validate_scan_key_domains(const std::vector<ScanKeyDomain> &, const TaskSpec &);

namespace protobuf { struct SharedBroadcastWireAccess; }
struct RemoteTask;
// Master-local, checked immutable selected-input description. Never wire authority.
class SharedBroadcastDescription {
public:
    bool covers(uint32_t index) const;
    size_t bytes() const;
private:
    struct Impl;
    explicit SharedBroadcastDescription(std::shared_ptr<const Impl> impl) : impl_(std::move(impl)) {}
    std::shared_ptr<const Impl> impl_;
    friend struct protobuf::SharedBroadcastWireAccess;
    friend std::shared_ptr<const SharedBroadcastDescription> make_shared_broadcast_description(const RemoteTask &, std::shared_ptr<void>);
    friend void apply_shared_broadcast_description(RemoteTask &, const std::shared_ptr<const SharedBroadcastDescription> &);
};
std::shared_ptr<const SharedBroadcastDescription> make_shared_broadcast_description(const RemoteTask &, std::shared_ptr<void> lease = {});
void apply_shared_broadcast_description(RemoteTask &, const std::shared_ptr<const SharedBroadcastDescription> &);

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
    // Sender-local lifetime only; excluded from wire/canonical comparison.
    std::shared_ptr<const void> shuffle_snapshot_hold = {};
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

} // namespace cspark
