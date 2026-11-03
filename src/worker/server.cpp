#include "cspark/common/query_trace.h"
#include "cspark/common/async_log.hpp"
#include "cspark/common/log_record.hpp"
#include "cspark/protocol/log_context.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/worker.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "staging_cleanup.hpp"
#include "shuffle_inputs.hpp"
#include "cancellation_marks.hpp"
#include "resource_publication.hpp"
#include "../common/runtime_sessions.hpp"
#include "../common/runtime_log.hpp"
#include "cspark/result/cursor.hpp"
#include "../protocol/result_wire.hpp"
#include <array>
#include "../transport/grpc_detail.hpp"
#include "../protocol/worker_wire.hpp"

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
namespace {
FileFingerprint fingerprint_output_block(const MaterializedShuffleBlock &block,
    const std::function<void()> &check_cancelled) {
    return block.segmented ? fingerprint_local_segment(block.file,block.offset,block.bytes,check_cancelled) :
        fingerprint_local_file(block.file,check_cancelled);
}
// DuckDB 2.0 rebuilds the thread pool even when increasing its size.
// Wait outside the node/instance locks so status, heartbeat and cancellation
// remain available while an existing PROCESS_ALL task finishes.
bool resource_update_requires_drain(const WorkerResourceConfig &current,const WorkerResourceConfig &target) {
    return current.threads!=target.threads;
}
uint64_t shuffle_staging_limit() {
    const auto value = std::getenv("CSPARK_SHUFFLE_STAGING_BYTES");
    const auto limit = value ? integer(value, INT64_MAX) : 8ULL * 1024 * 1024 * 1024;
    require(limit > 0, "Shuffle staging budget must be positive");
    return limit;
}
MaterializedShuffleMode shuffle_storage_mode() {
    const auto value = std::getenv("CSPARK_SHUFFLE_STORAGE");
    return parse_materialized_shuffle_mode(value ? value : "direct");
}
PartitionWriteMode shuffle_write_mode() {
    const auto value = std::getenv("CSPARK_SHUFFLE_BUFFERING");
    const std::string mode = value ? value : "immediate";
    if (mode == "immediate") return PartitionWriteMode::Immediate;
    if (mode == "partitioned") return PartitionWriteMode::Buffered;
    throw std::invalid_argument("Shuffle buffering must be immediate or partitioned");
}
bool local_shuffle_reads_enabled() {
    const auto value=std::getenv("CSPARK_SHUFFLE_LOCAL_READ");
    return !value || integer(value,1)!=0;
}
uint64_t shuffle_memory_limit() {
    const auto value=std::getenv("CSPARK_SHUFFLE_MEMORY_BYTES");
    return value ? integer(value,INT64_MAX) : 256ULL*1024*1024;
}
uint64_t broadcast_cache_limit() {
    const auto value = std::getenv("CSPARK_BROADCAST_CACHE_BYTES");
    return value ? integer(value, INT64_MAX) : 256ULL * 1024 * 1024;
}
uint64_t elapsed_ns(std::chrono::steady_clock::time_point start) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start).count());
}
uint64_t wall_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
// Optional local diagnostics: preserve real phase intervals, including fetch and execution
// nesting, so parallel Worker elapsed time can be unioned rather than summed.
struct AttemptIntervals {
    struct Span { const char *phase; uint64_t begin, end; };
    bool enabled = cspark_query_trace_enabled();
    bool complete = true, include_attempt = true;
    fs::path path;
    TaskIdentity identity;
    std::vector<Span> spans;
    std::chrono::steady_clock::time_point origin = enabled ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    uint64_t epoch = !enabled ? 0 : static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
    uint64_t clock() const { return epoch + elapsed_ns(origin); }
    void record(const char *phase, uint64_t begin, uint64_t end) noexcept {
        if (!enabled) return;
        try { if(spans.size()<100000) spans.push_back({phase,begin,end}); else complete=false; } catch (...) { complete=false; }
    }
    ~AttemptIntervals() {
        if (!enabled) return;
        if(include_attempt)record("attempt",epoch,clock());
        try {
            fs::create_directories(path.parent_path());
            std::ofstream out(path);
            out << "CSPARK_WORKER_INTERVALS 2 " << complete << ' ' << std::quoted(identity.query_id)
                << ' ' << task_name(identity) << '\n';
            for (const auto &span : spans) out << span.phase << ' ' << span.begin << ' ' << span.end << '\n';
            out << "CSPARK_WORKER_END " << spans.size() << '\n';
        } catch (...) { /* Missing/incomplete diagnostics never change task authority. */ }
    }
};
struct PhaseTimer {
    uint64_t &counter;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    AttemptIntervals *intervals = nullptr;
    const char *name = nullptr;
    uint64_t begin = intervals && intervals->enabled ? intervals->clock() : 0;
    ~PhaseTimer() {
        counter += elapsed_ns(start);
        if (begin) intervals->record(name,begin,intervals->clock());
    }
};
struct AttemptMeasurement {
    WorkerTimings &destination;
    std::mutex &mutex;
    WorkerTimings &attempt;
    bool &ready;
    uint64_t &finished_ms;
    WorkerTimings value;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    ~AttemptMeasurement() {
        value.total_ns = elapsed_ns(start);
        std::lock_guard<std::mutex> lock(mutex);
        attempt=value;ready=true;finished_ms=wall_ms();
        ++destination.completed_attempts;
        destination.total_ns += value.total_ns;
        destination.input_fetch_ns += value.input_fetch_ns;
        destination.task_execute_ns += value.task_execute_ns;
        destination.publication_ns += value.publication_ns;
        destination.source_fetch_ns += value.source_fetch_ns;
        destination.exchange_fetch_ns += value.exchange_fetch_ns;
        destination.unknown_fetch_ns += value.unknown_fetch_ns;
        destination.source_bytes += value.source_bytes;
        destination.exchange_bytes += value.exchange_bytes;
        destination.unknown_bytes += value.unknown_bytes;
    }
};

Socket lock_worker_root(const fs::path &root) {
    fs::create_directories(root);
    Socket lock(::open((root / "worker.lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600));
    require(lock.fd >= 0 && ::flock(lock.fd, LOCK_EX | LOCK_NB) == 0, "Worker root is already in use or cannot be locked");
    return lock;
}

using FetchFailure = ShuffleFetchFailure;

}
struct WorkerServer::Impl : wire::Worker::CallbackService {
    enum class Operation { Submit, Status, Capacity, Cancel, CloseQuery, Timings, Inventory, AttemptTimings, OutputMetadata, Resources, ResultLease, BroadcastLifecycle };
    struct Request {
        std::string incarnation, lease_action, key, query, digest;
        TaskIdentity identity;
        std::optional<RemoteTask> task;
        std::optional<ResultManifest> manifest;
        std::optional<WorkerResourceConfig> config;
        uint64_t revision = 0;
        std::string request_id;
        uint32_t output = 0, lease_ms = 0;
    };
    struct Response {
        std::string state;
        WorkerCapacity capacity;
        WorkerInventory inventory;
        WorkerResourceStatus resources;
        WorkerTimings timings;
        wire::AttemptTimingsResponse attempt_timings;
        std::vector<std::string> hashes;
        RemoteStatus status;
    };

    WorkerInventory inventory_value() {
        std::lock_guard<std::mutex> lock(mutex);
        WorkerInventory value;
        require(next_observation_sequence != UINT64_MAX, "Worker inventory sequence exhausted");
        value.snapshot_sequence=++next_observation_sequence;
        value.worker_id=stable_worker_id; value.duckdb_version=DuckDBExecutor::version();
        value.task_protocol=41; value.remote_protocol=9; value.hash_semantics="duckdb_hash_2_0_0";
        value.slots=execution_slots; value.threads=resource_status.effective.threads;
        value.memory_bytes=resource_status.effective.memory_bytes;
        for (const auto &item:running_attempts) value.active_attempts.push_back(item.first);
        value.resource_revision=resource_status.revision; value.resource_ready=resources_ready();
        value.resource_config=resource_status.effective; value.result_lease_protocol=2; value.task_status_protocol=1;
        value.registration_protocol=cluster_managed ? 1 : 0;
        value.installed_registration=cluster_registration;
        for (const auto &item:receipts)
            if (cluster_managed && (item.second->registration_retired || item.second->registration!=cluster_registration)) ++value.retiring_attempts;
        value.registration_ready=!cluster_registration.empty() && !value.retiring_attempts && registration_cleanup_queries.empty();
        return value;
    }
    struct RunningAttempt {
        RemoteTask request;
        std::shared_ptr<DuckDBExecutor> executor;
        bool active = false;
    };
    // File/read ownership survives execution, including failed deletion retries.
    struct AttemptArtifacts {
        bool cleanup_pending = false, cleanup_reported = false;
        uint32_t metadata_readers = 0;
        std::shared_ptr<void> staging_lease;
        std::optional<ResultManifest> result;
        std::vector<MaterializedShuffleBlock> output_blocks;
    };
    // Query-scoped replay/status receipt. Execution and artifacts have independent
    // owners and are released without discarding the deduplication contract.
    struct AttemptReceipt {
        std::shared_ptr<const LogContext> log_context;
        TaskIdentity identity;
        std::string registration, canonical;
        std::shared_ptr<RunningAttempt> execution;
        std::shared_ptr<AttemptArtifacts> artifacts;
        bool cancelled = false, registration_retired = false, error_reported = false;
        bool is_active() const { return execution && execution->active; }
        std::string state = "queued";
        uint64_t executions = 0;
        std::string detail;
        std::optional<uint32_t> failed_input;
        WorkerTimings measurement;
        bool measurement_ready=false, trace_queued_exported=false;
        std::chrono::steady_clock::time_point trace_admitted{};
        uint64_t started_ms=0, finished_ms=0, resource_revision=1;
    };
    void trace_queued_cancelled(AttemptReceipt &entry) noexcept {
        if(!cspark_query_trace_enabled() || entry.trace_queued_exported ||
           entry.trace_admitted==std::chrono::steady_clock::time_point{})return;
        entry.trace_queued_exported=true;
        try {
            AttemptIntervals trace;trace.include_attempt=false;
            trace.identity=entry.identity;
            trace.path=session_root/"execution-traces"/(remote_task_key(trace.identity)+".intervals");
            const auto waited=std::chrono::duration_cast<std::chrono::nanoseconds>(trace.origin-entry.trace_admitted).count();
            const auto end=trace.clock();
            trace.record("queue",trace.epoch-waited,end);
            trace.record("queued_cancelled",end,end);
        }catch(...) {}
    }
    fs::path root;
    const MaterializedShuffleMode output_mode = shuffle_storage_mode();
    const PartitionWriteMode write_mode = shuffle_write_mode();
    Socket root_lock;
    NetworkServer transport;
    fs::path session_root;
    std::string session;
    std::string stable_worker_id, cluster_registration;
    struct PendingStatus { std::string registration; TaskStatusUpdate update; };
    std::map<std::string,PendingStatus> pending_status;
    uint64_t next_observation_sequence = 0;
    std::function<void()> task_status_callback;
    bool cluster_managed = false;
    uint64_t registration_sequence = 0, registration_request_sequence = 0;
    std::set<std::string> registration_cleanup_queries;
    uint32_t execution_slots = WorkerNode::execution_slots;
    WorkerResourceStatus resource_status;
    std::mutex resource_request_mutex;
    std::thread resource_thread;
    std::string master_observed_request;
    std::unique_ptr<WorkerNode> node;
    std::atomic<bool> stopping{false};
    std::mutex mutex, cleanup_mutex;
    AsyncLogFile error_events;
    struct RetainedResult {
        fs::path path;
        uint64_t bytes;
        // Whole-file leases retain an inode by hard link; extracted segments
        // own a standalone file. Charge every lease until deletion completes.
        uint64_t storage_bytes;
        std::string sha256;
        std::string manifest_sha256;
        std::string query;
        std::chrono::steady_clock::time_point deadline;
        bool retiring = false, cleanup_reported = false, publishing = true;
        std::string cursor_id, cursor_descriptor;
        std::shared_ptr<ResultCursor> cursor;
        std::shared_ptr<const LogContext> log_context;
    };
    std::map<std::string, RetainedResult> retained_results;
    uint64_t retained_bytes = 0;
    static constexpr uint64_t retained_limit = 8ULL*1024*1024*1024;
    std::condition_variable retained_changed;
    std::thread retained_reaper;
    bool release_retained(const std::string &key, std::unique_lock<std::mutex> &lock) {
        const auto found=retained_results.find(key);
        if(found==retained_results.end())return true;
        found->second.retiring=true;
        if(!transport.erase_artifacts(key))return false;
        worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
        if(!cleanup)return false;
        const auto path=found->second.path;
        auto cursor=found->second.cursor;
        if(cursor)cleanup.run([&] {cursor->close();return true;});
        const auto log_context=found->second.log_context;
        std::error_code error;cleanup.run([&]{return fs::remove(path,error);});
        if(error) {
            if(!found->second.cleanup_reported) {
                found->second.cleanup_reported=true;
                cleanup.run([&] {log_error(key,"result_cleanup_failed",path.string()+": "+error.message(),*log_context,"artifact_key");return true;});
            }
            return false;
        }
        if(found->second.cleanup_reported)
            cleanup.run([&] {log_error(key,"result_cleanup_completed",path.string(),*log_context,"artifact_key");return true;});
        retained_bytes-=found->second.storage_bytes;retained_results.erase(found);return true;
    }
    void reap_retained(std::unique_lock<std::mutex> &lock) {
        const auto now=std::chrono::steady_clock::now();
        std::vector<std::string> keys;
        for(const auto &entry:retained_results)
            if(entry.second.retiring || now>=entry.second.deadline)keys.push_back(entry.first);
        for(const auto &key:keys) {
            const auto found=retained_results.find(key);
            if(found!=retained_results.end() && (found->second.retiring ||
                std::chrono::steady_clock::now()>=found->second.deadline))release_retained(key,lock);
        }
    }
    ShuffleReadBudget read_budget{shuffle_staging_limit(), 4};
    const bool local_shuffle_reads=local_shuffle_reads_enabled();
    std::unique_ptr<BroadcastInputCache> broadcast_cache;
    std::shared_ptr<worker_detail::ShuffleInputStore> shuffle_inputs;
    std::condition_variable task_ready;
    std::deque<std::shared_ptr<AttemptReceipt>> queue;
    std::map<std::string, std::shared_ptr<AttemptReceipt>> receipts;
    // Only queued/running attempts count against execution admission. Completed
    // receipts and retained outputs never consume an execution slot.
    std::map<std::string, std::shared_ptr<RunningAttempt>> running_attempts;
    // Only queries whose task/cache cleanup is still pending stay resident.
    std::set<std::string> closing_queries;
    worker_detail::CancellationMarks closed_queries, cancelled_attempts;
    std::chrono::steady_clock::time_point next_mark_cleanup{};
    uint64_t total_executions = 0;
    WorkerTimings timing_totals;
    // Acquire under mutex; all source-file reads finish before destruction.
    struct MetadataRead {
        Impl *owner;std::shared_ptr<AttemptReceipt> entry;
        ~MetadataRead() {
            if(!entry)return;
            try {
                std::unique_lock<std::mutex> lock(owner->mutex);--entry->artifacts->metadata_readers;
                const auto &query=entry->identity.query_id;
                if(owner->closing_queries.count(query))owner->reap_query(query,lock);
            } catch (...) { /* Retain receipts/ownership for a close retry. */ }
        }
    };
    std::vector<std::thread> execution_threads;

    Impl(Endpoint bind, const std::string &advertise, fs::path directory)
        : root(fs::absolute(directory).lexically_normal()), root_lock(lock_worker_root(root)),
          transport(bind, advertise, root),
          session(transport.incarnation()) {
        {
            const auto identity = root / "worker.id";
            if (!fs::exists(identity)) {
                const auto temporary = root / ("worker-id-" + session + ".tmp");
                { std::ofstream out(temporary); out << token() << '\n'; require(bool(out), "cannot write Worker identity"); }
                publish_local_file(temporary, identity);
                fs::remove(temporary);
            }
            require(fs::is_regular_file(fs::symlink_status(identity)) && fs::file_size(identity) == 33,
                "invalid persistent Worker identity");
            std::ifstream in(identity); in >> stable_worker_id; in >> std::ws;
            require(in.eof() && stable_worker_id.size() == 32 &&
                stable_worker_id.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid persistent Worker identity");
        }
        reap_runtime_sessions(root,"session-"+session);
        shuffle_inputs=std::make_shared<worker_detail::ShuffleInputStore>(shuffle_memory_limit(),session);
        session_root = root / ("session-" + session);
        fs::create_directories(session_root / "tasks");
        capture_log([&]{fs::create_directories(root/"logs");});
        error_events=AsyncLogFile(root/"logs"/"worker.log",0,[](LogMessage message) {
            emit_log(std::cerr,message->record().relabel("ERROR","diagnostic_write_failed"));
        },8*1024*1024);
        fs::create_directory(session_root / "results");
        broadcast_cache = std::make_unique<BroadcastInputCache>(session_root / "broadcast", broadcast_cache_limit(), worker_context());
        const auto saved = root / "resources.state";
        if (fs::exists(saved)) {
            require(fs::is_regular_file(fs::symlink_status(saved)) && fs::file_size(saved)<=65536, "invalid saved resource state");
            std::ifstream in(saved); std::string wire((std::istreambuf_iterator<char>(in)), {});
            resource_status = decode_worker_resource_status(wire);
            if(resource_status.request_id.empty()) resource_status.effective=resource_status.target=WorkerNode::environment_configuration();
            if (resource_status.state=="applying" || resource_status.state=="draining") {
                resource_status.effective=resource_status.target;
                resource_status.revision=resource_status.target_revision;
                resource_status.state="applied"; resource_status.error.clear();
            }
        } else resource_status.effective=resource_status.target=WorkerNode::environment_configuration();
        node = std::make_unique<WorkerNode>(session_root, resource_status.effective);
        execution_slots=resource_status.effective.slots;
        resource_status.confirmed_revision=resource_status.revision;
        if (resource_status.state=="unavailable") resource_status.state="failed";
        save_resources();
        transport.add_service(this);
        transport.set_execution_counter([this]{std::lock_guard<std::mutex> lock(mutex);return total_executions;});
        transport.set_artifact_drained_handler([this](const std::string &key) {
            std::unique_lock<std::mutex> lock(mutex);
            const auto retained=retained_results.find(key);
            if(retained!=retained_results.end() && (retained->second.retiring ||
                std::chrono::steady_clock::now()>=retained->second.deadline)) release_retained(key,lock);
            std::string query;
            for (const auto &item : receipts) {
                const auto prefix = item.first + "-port-";
                if (key.compare(0, prefix.size(), prefix) != 0) continue;
                query = item.second->identity.query_id;
                break;
            }
            if (!query.empty() && closing_queries.count(query)) reap_query(query,lock);
        });
    }

    // Query closure and task cancellation cover bounded transport races. Pending
    // cleanup retains its own owner independently of the mark's expiration.
    bool query_closed(const std::string &query) const {
        return closing_queries.count(query) || closed_queries.contains(query);
    }

    bool resources_ready() const { return resource_status.state=="applied" || resource_status.state=="failed"; }
    void save_resources() { save_resources(resource_status); }
    void save_resources(const WorkerResourceStatus &status) {
        const auto wire=encode_worker_resource_status(status);
        const auto write=[&](const fs::path &file) {
            const auto temporary=fs::path(file.string()+".tmp");
            { std::ofstream out(temporary);out<<wire;out.close();require(bool(out),"cannot persist resources"); }
            Socket fd(::open(temporary.c_str(),O_RDONLY|O_CLOEXEC));
            require(fd.fd>=0 && ::fsync(fd.fd)==0,"cannot sync resources");fs::rename(temporary,file);
        };
        write(root/"resources.state");
        if(!status.request_id.empty())write(root/("resource-request-"+status.request_id+".state"));
        Socket directory(::open(root.c_str(),O_RDONLY|O_CLOEXEC));
        require(directory.fd>=0 && ::fsync(directory.fd)==0,"cannot sync resource directory");
    }
    void apply_resources(bool drain) {
        WorkerResourceConfig target, previous;
        uint64_t previous_revision=0;
        {
            std::unique_lock<std::mutex> lock(mutex);
            target=resource_status.target; previous=resource_status.effective;previous_revision=resource_status.revision;
            if (drain) task_ready.wait(lock,[&] {
                if(stopping)return true;
                if(cluster_managed && master_observed_request!=resource_status.request_id)return false;
                return running_attempts.empty();
            });
            if(stopping)return;
        }
        try {
            node->configure(target);
            std::lock_guard<std::mutex> lock(mutex);
            grow_threads(target.slots);
            auto applied=resource_status;
            applied.effective=target;applied.revision=applied.target_revision;
            applied.state="applied";
            if(!cluster_managed)applied.confirmed_revision=applied.revision;
            worker_detail::publish_resource_status(resource_status,std::move(applied),
                [this](const WorkerResourceStatus &candidate) { save_resources(candidate); });
            execution_slots=target.slots;
            task_ready.notify_all();
        } catch(const std::exception &error) {
            std::string message=error.what();bool restored=true;
            try { node->configure(previous); } catch(const std::exception &rollback) { restored=false;message+="; restoration failed: "+std::string(rollback.what()); }
            std::lock_guard<std::mutex> lock(mutex);
            resource_status.effective=previous;resource_status.revision=previous_revision;
            resource_status.confirmed_revision=std::min(resource_status.confirmed_revision,previous_revision);
            execution_slots=previous.slots;
            resource_status.state=restored?"failed":"unavailable";
            resource_status.error=message.substr(0,8192);
            try { save_resources(); } catch(const std::exception &e) { resource_status.state="unavailable";resource_status.error=e.what(); }
            task_ready.notify_all();
        }
    }

    // Caller holds mutex. Active threads own their directories until unwind ends.
    void status_changed(const AttemptReceipt &entry) {
        const auto &registration=entry.registration;
        if(entry.registration_retired || registration.empty() || (!cluster_registration.empty() && registration!=cluster_registration) ||
            closing_queries.count(entry.identity.query_id))return;
        require(next_observation_sequence<UINT64_MAX,"task status sequence exhausted");
        pending_status[remote_task_key(entry.identity)]={registration,
            {++next_observation_sequence,entry.identity,entry.state}};
        if(task_status_callback)task_status_callback();
    }
    LogContext worker_context() const {
        LogContext context;context.worker=transport.endpoint().str();context.worker_id=stable_worker_id;
        context.incarnation=session;return context;
    }
    LogContext attempt_context(const RemoteTask &request) const {
        auto context=worker_context();const auto identity=task_log_context(request.spec.identity,request.log_context);
        context.request_id=identity.request_id;context.query_id=identity.query_id;context.master_session=identity.master_session;
        context.stage_id=identity.stage_id;context.task_id=identity.task_id;context.attempt_id=identity.attempt_id;
        context.stage_round=identity.stage_round;context.registration=cluster_managed?request.registration:std::string{};return context;
    }
    void log_error(const std::string &key, const std::string &phase, const std::string &detail,
        const LogContext &context, const char *key_field = "attempt_key") noexcept {
        capture_log([&] {
            const auto *level = phase == "cleanup_completed" || phase == "result_cleanup_completed" ||
                phase == "cancelled" || (phase.size()>=10 && phase.compare(phase.size()-10,10,"_recovered")==0) ? "INFO" : "ERROR";
            LogRecord record("worker", "worker_server", level, "attempt_diagnostic");
            record.context(context).field(key_field, key).field("phase", phase).field("message", detail);
            error_events.append(std::move(record));
        });
    }

    // Called after the execution stack has unwound, or for a cancelled queue
    // item. File cleanup and replay receipts do not hold the computation alive.
    void release_execution(AttemptReceipt &entry) {
        running_attempts.erase(remote_task_key(entry.identity));
        entry.execution.reset();
    }
    bool remove_attempt_files(const std::string &key, const std::shared_ptr<AttemptReceipt> &entry,
        bool whole_task, worker_detail::CleanupClaim &cleanup) {
        if(entry->state!="succeeded" && !entry->error_reported) {
            entry->error_reported=true;
            const auto state=entry->state,detail=entry->detail;
            cleanup.run([&] {log_error(key,state,detail,*entry->log_context);return true;});
        }
        release_execution(*entry);
        if (!entry->artifacts) return true;
        if(whole_task) {
            entry->artifacts->result.reset();
            std::vector<MaterializedShuffleBlock>{}.swap(entry->artifacts->output_blocks);
        }
        const auto folder=session_root/"tasks"/key;
        const auto path=whole_task?folder:folder/"inputs";
        const auto error=cleanup.run([&] {return worker_detail::remove_private_files(path);});
        if(error) {
            entry->artifacts->cleanup_pending=true;
            if(!entry->artifacts->cleanup_reported) {
                entry->artifacts->cleanup_reported=true;
                cleanup.run([&] {log_error(key,"cleanup_failed",path.string()+": "+error.message(),*entry->log_context);return true;});
            }
            return false;
        }
        if(entry->artifacts->cleanup_reported)
            cleanup.run([&] {log_error(key,"cleanup_completed",path.string(),*entry->log_context);return true;});
        entry->artifacts->staging_lease.reset();
        entry->artifacts->cleanup_pending=false;entry->artifacts->cleanup_reported=false;
        if (whole_task) entry->artifacts.reset();
        return true;
    }
    void reap_attempts(std::unique_lock<std::mutex> &lock) {
        std::vector<std::string> keys;
        for(const auto &item:receipts)
            if(item.second->artifacts && !item.second->is_active() && item.second->artifacts->cleanup_pending)keys.push_back(item.first);
        worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
        if(!cleanup)return;
        for(const auto &key:keys) {
            const auto found=receipts.find(key);if(found==receipts.end())continue;
            const auto entry=found->second;
            if(entry->is_active() || (entry->artifacts && entry->artifacts->metadata_readers))continue;
            const bool whole=entry->state!="succeeded" || entry->cancelled || entry->registration_retired ||
                closing_queries.count(entry->identity.query_id);
            if(whole && !transport.erase_artifacts(key+"-port-"))continue;
            remove_attempt_files(key,entry,whole,cleanup);
        }
        cleanup.run([&] {return broadcast_cache->reap_failed();});
    }

    // Caller holds state; the cleanup claim keeps identities resident while I/O
    // runs unlocked. Registration reconciliation still fences new submissions.
    void reap_registration(std::unique_lock<std::mutex> &lock) {
        std::vector<std::string> keys;
        for(const auto &item:receipts)if(cluster_managed &&
            (item.second->registration_retired || item.second->registration!=cluster_registration) &&
            !item.second->is_active() && (!item.second->artifacts || !item.second->artifacts->metadata_readers) && transport.erase_artifacts(item.first+"-port-"))keys.push_back(item.first);
        worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
        if(!cleanup)return;
        for(const auto &key:keys) {
            auto it=receipts.find(key);if(it==receipts.end())continue;
            auto entry=it->second;
            if(entry->is_active() || (entry->artifacts && entry->artifacts->metadata_readers))continue;
            if(!remove_attempt_files(key,entry,true,cleanup))continue;
            pending_status.erase(key);receipts.erase(it);
        }
        const std::vector<std::string> queries(registration_cleanup_queries.begin(),registration_cleanup_queries.end());
        for(const auto &query:queries) {
            const bool held=std::any_of(receipts.begin(),receipts.end(),[&](const auto &item) {
                return item.second->identity.query_id==query;
            });
            if(!held && cleanup.run([&]{return broadcast_cache->release_query(query);}))registration_cleanup_queries.erase(query);
        }
    }

    bool reap_query(const std::string &query, std::unique_lock<std::mutex> &lock) {
        bool drained=true;
        std::vector<std::string> keys;
        for(const auto &item:receipts)if(item.second->identity.query_id==query) {
            if(item.second->is_active() || !transport.erase_artifacts(item.first+"-port-") || (item.second->artifacts && item.second->artifacts->metadata_readers))drained=false;
            else keys.push_back(item.first);
        }
        worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
        if(!cleanup)return false;
        for(const auto &key:keys) {
            auto it=receipts.find(key);if(it==receipts.end())continue;
            auto entry=it->second;
            if(entry->is_active() || (entry->artifacts && entry->artifacts->metadata_readers)) {drained=false;continue;}
            if(!remove_attempt_files(key,entry,true,cleanup)) {drained=false;continue;}
            pending_status.erase(key);receipts.erase(it);
        }
        const bool complete=drained && cleanup.run([&]{return broadcast_cache->release_query(query);});
        if(complete)closing_queries.erase(query);
        return complete;
    }

    Response handle(Operation command, const Request &call) {
        Response response;
        const auto reply = [&](uint8_t status, const std::string &text) {
            if (status == 2) throw NetworkError(text);
            if (status == 3) throw WorkerBusy(text);
            if (status) throw std::invalid_argument(text);
            response.state = text;
        };
        if (command == Operation::Timings) {
            std::lock_guard<std::mutex> lock(mutex);
            response.timings = timing_totals;
            struct rusage usage{}; require(::getrusage(RUSAGE_SELF,&usage)==0,"cannot read Worker process CPU counters");
            const auto cpu_ns=[](const timeval &value){return static_cast<uint64_t>(value.tv_sec)*1000000000ULL+static_cast<uint64_t>(value.tv_usec)*1000ULL;};
            response.timings.process_user_ns = cpu_ns(usage.ru_utime);
            response.timings.process_system_ns = cpu_ns(usage.ru_stime);
            response.timings.process_cpu_available = true;
            return response;
        }
        if (call.incarnation != session) throw RpcStatusError({grpc::StatusCode::FAILED_PRECONDITION,"worker incarnation changed"});
        const auto rest = call.identity.query_id.empty() ? std::string{} : remote_task_key(call.identity);
        if (command == Operation::ResultLease) {
            const auto &verb = call.lease_action;
            if(verb=="release_query") {
                const auto query=call.query;remote_task_key({query,0,0,0});
                std::unique_lock<std::mutex> lock(mutex);bool drained=true;
                for(auto it=retained_results.begin();it!=retained_results.end();) {
                    const auto current=it++;
                    if(current->second.query==query && !release_retained(current->first,lock))drained=false;
                }
                reply(0,drained?"released":"draining");return response;
            }
            if(verb=="release") {
                const auto key=call.key;require(valid_key(key),"invalid result lease key");
                std::unique_lock<std::mutex> lock(mutex);
                reply(0,release_retained(key,lock)?"released":"draining");return response;
            }
            const auto lease_ms=call.lease_ms;
            require(lease_ms<=3600000,"result lease too long");
            require(lease_ms>=100,"result lease too short");
            if(verb=="renew_query") {
                const auto query=call.query;remote_task_key({query,0,0,0});
                std::unique_lock<std::mutex> lock(mutex);
                const auto now=std::chrono::steady_clock::now();bool found=false;
                for(const auto &item:retained_results) if(item.second.query==query) {
                    require(!item.second.retiring && now<item.second.deadline,"query result lease expired");found=true;
                }
                require(found,"query result lease unavailable");
                for(auto &item:retained_results) if(item.second.query==query)
                    item.second.deadline=now+std::chrono::milliseconds(lease_ms);
                reply(0,"renewed");return response;
            }
            if(verb=="renew") {
                const auto key=call.key;require(valid_key(key),"invalid result lease key");
                std::unique_lock<std::mutex> lock(mutex);
                const auto found=retained_results.find(key);
                if(found==retained_results.end() || found->second.retiring || std::chrono::steady_clock::now()>=found->second.deadline) {
                    reply(2,"result lease expired or unavailable");return response;
                }
                found->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
                reply(0,"renewed");return response;
            }
            require(verb=="hold","invalid result lease action");
            const auto index=call.output;
            const auto &digest=call.digest;
            require(digest.size()==64 && digest.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid result digest");
            require(call.manifest.has_value(), "missing retained result manifest");
            const auto &manifest=*call.manifest;
            const auto wire=encode_result_manifest(manifest);
            const auto manifest_digest=fingerprint_bytes(wire).sha256;
            require(index<manifest.outputs.size() && !is_table_output(manifest),"invalid retained result output");
            const auto task=remote_task_key(manifest.identity);
            const auto key=task+"-result-"+std::to_string(index)+"-held";
            const auto &file=manifest.outputs[index];
            // The ordinary output is immutable after success. Hash outside the
            // Worker lock, then recheck the same entry before creating its link.
            std::shared_ptr<AttemptReceipt> entry;
            MetadataRead reading{this,{}};
            {
                std::unique_lock<std::mutex> lock(mutex);
                if(stopping) {reply(2,"Worker stopping");return response;}
                const auto held=retained_results.find(key);
                if(held!=retained_results.end()) {
                    require(held->second.bytes==file.bytes && held->second.sha256==digest &&
                        held->second.manifest_sha256==manifest_digest,"result lease identity conflict");
                    if((held->second.retiring || held->second.publishing) || std::chrono::steady_clock::now()>=held->second.deadline) {
                        reply(2,"result lease expired or retiring");return response;
                    }
                    held->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
                    reply(0,key);return response;
                }
                const auto found=receipts.find(task);
                if(found==receipts.end() || found->second->state!="succeeded" || found->second->cancelled || (!found->second->artifacts || !found->second->artifacts->result)) {
                    reply(2,"result attempt unavailable");return response;
                }
                require(encode_result_manifest(*found->second->artifacts->result)==wire,"result manifest identity conflict");
                entry=found->second;reading.entry=entry;++entry->artifacts->metadata_readers;
            }
            const auto block = entry->artifacts->output_blocks.at(index);
            const auto &source = block.file;
            FileFingerprint fingerprint{};
            try {
                fingerprint=fingerprint_output_block(block,[this,entry] {
                    std::unique_lock<std::mutex> lock(mutex);
                    if(stopping || entry->cancelled)throw Cancelled();
                });
            } catch(const std::bad_alloc &) {throw;}
            catch(const std::exception &error) {reply(2,error.what());return response;}
            if(fingerprint.bytes!=file.bytes || fingerprint.sha256!=digest) {reply(2,"retained result fingerprint differs");return response;}
            std::unique_lock<std::mutex> lock(mutex);
            const auto found=receipts.find(task);
            if(stopping || found==receipts.end() || found->second!=entry || entry->state!="succeeded" || entry->cancelled) {
                reply(2,"result attempt retired during retention");return response;
            }
            const auto held=retained_results.find(key);
            if(held!=retained_results.end()) {
                require(held->second.bytes==file.bytes && held->second.sha256==digest && held->second.manifest_sha256==manifest_digest,
                    "concurrent result lease identity conflict");
                if((held->second.retiring || held->second.publishing) || std::chrono::steady_clock::now()>=held->second.deadline) {
                    reply(2,"concurrent result lease expired or retiring");return response;
                }
                held->second.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms);
                reply(0,key);return response;
            }
            const auto storage_bytes = block.segmented ? file.bytes : fs::file_size(source);
            require(retained_results.size()<4096 && storage_bytes<=retained_limit-retained_bytes,"retained result capacity exhausted");
            const auto path=session_root/"results"/(key+".parquet");
            require(!fs::exists(fs::symlink_status(path)),"retained result path already exists");
            retained_results.emplace(key,RetainedResult{path,file.bytes,storage_bytes,digest,manifest_digest,manifest.identity.query_id,
                std::chrono::steady_clock::now()+std::chrono::milliseconds(lease_ms)});
            retained_results.at(key).log_context=entry->log_context;
            retained_bytes+=storage_bytes;
            bool linked=false;
            try {
                if(block.segmented) {
                    worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
                    require(bool(cleanup),"result publication cleanup busy; retry");
                    linked=true; // Own a partially written file on every failure path.
                    cleanup.run([&] {
                        std::ifstream input(source,std::ios::binary);input.seekg(block.offset);
                        std::ofstream output(path,std::ios::binary|std::ios::trunc);
                        require(bool(input) && bool(output),"cannot extract retained result segment");
                        std::array<char,65536> buffer;uint64_t remaining=block.bytes;
                        while(remaining) {
                            {std::lock_guard<std::mutex> guard(mutex);if(stopping || entry->cancelled)throw Cancelled();}
                            const auto count=static_cast<std::streamsize>(std::min<uint64_t>(remaining,buffer.size()));
                            input.read(buffer.data(),count);require(input.gcount()==count,"short retained segment");
                            output.write(buffer.data(),count);require(bool(output),"cannot write retained segment");remaining-=count;
                        }
                        output.close();require(bool(output),"cannot close retained segment");return true;
                    });
                    require(!retained_results.at(key).retiring && !entry->cancelled,"result retired during publication");
                } else {fs::create_hard_link(source,path);linked=true;}
                transport.publish(key,path,entry->log_context);retained_results.at(key).publishing=false;
            } catch (...) {
                if(linked)release_retained(key,lock);
                else {retained_results.erase(key);retained_bytes-=storage_bytes;}
                throw;
            }
            reply(0,key);return response;
        }
        if (command == Operation::Inventory) {
            response.inventory = inventory_value(); return response;
        }
        if (command == Operation::Resources) {
            if (!call.config) { std::lock_guard<std::mutex> lock(mutex);
                response.resources=resource_status; return response;
            }
            const auto expected=call.revision;
            auto id=call.request_id;
            require(valid_key(id) && id.size()<=80,"invalid resource request id");
            auto target=*call.config; validate_worker_resources(target);
            std::lock_guard<std::mutex> request_lock(resource_request_mutex);
            const auto receipt=root/("resource-request-"+id+".state");
            if(fs::exists(receipt)) {
                require(fs::is_regular_file(fs::symlink_status(receipt)) && fs::file_size(receipt)<=65536,"invalid resource receipt");
                std::ifstream in(receipt);std::string wire((std::istreambuf_iterator<char>(in)),{});
                const auto saved=decode_worker_resource_status(wire);
                require(saved.request_id==id && saved.target==target && expected<UINT64_MAX && saved.target_revision==expected+1,"resource request id conflict");
                response.resources=saved;return response;
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (resource_status.request_id==id) {
                    require(resource_status.target==target && resource_status.target_revision==expected+1,"resource request id conflict");
                    response.resources=resource_status; return response;
                }
                require(resources_ready(),"resource update already active or unavailable");
                require(expected==resource_status.revision && expected<UINT64_MAX,"stale resource revision");
            }
            if (resource_thread.joinable()) resource_thread.join();
            {
                std::lock_guard<std::mutex> lock(mutex);
                require(!stopping,"Worker stopping");
                const bool drain=resource_update_requires_drain(resource_status.effective,target);
                resource_status.target=target;resource_status.target_revision=expected+1;
                resource_status.request_id=id;resource_status.error.clear();master_observed_request.clear();
                resource_status.state=drain?"draining":"applying";
                try {
                    save_resources();
                    resource_thread=std::thread([this,drain] { apply_resources(drain); });
                } catch(const std::exception &error) {
                    resource_status.state="failed";resource_status.error=std::string(error.what()).substr(0,8192);
                    try { save_resources(); } catch(...) { resource_status.state="unavailable"; }
                    throw;
                }
                response.resources=resource_status;
            }
            return response;
        }
        if (command == Operation::Capacity) {
            std::lock_guard<std::mutex> lock(mutex);
            uint32_t running = 0;
            for (const auto &entry : running_attempts) running += entry.second->active;
            response.capacity={execution_slots,running,static_cast<uint32_t>(queue.size())};
            return response;
        }
        if(command==Operation::BroadcastLifecycle) {
            remote_task_key({call.query,0,0,0});
            require(call.key.size()==64 && call.digest.size()==64 &&
                call.key.find_first_not_of("0123456789abcdef")==std::string::npos &&
                call.digest.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid broadcast identity");
            require(call.lease_action=="unpersist" || call.lease_action=="destroy","invalid broadcast lifecycle action");
            std::unique_lock<std::mutex> lock(mutex);
            if(closed_queries.contains(call.query)) {
                reply(0,closing_queries.count(call.query)?"draining":"closed");return response;
            }
            // Serialize with query/registration cleanup without waiting or doing
            // file IO under Worker state. In particular, a completed query must
            // not gain a new retirement tombstone after its final cache release.
            worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
            if(!cleanup) {reply(0,"draining");return response;}
            // The caller owns the no-new-binding decision. This operation
            // affects only this Worker's copy of the exact immutable version.
            const bool done=cleanup.run([&] {
                return call.lease_action=="destroy" ? broadcast_cache->destroy(call.query,call.key,call.digest) :
                    broadcast_cache->unpersist(call.query,call.key,call.digest);
            });
            reply(0,done?"closed":"draining");return response;
        }
        if (command == Operation::CloseQuery) {
            const auto query = call.query;
            remote_task_key({query, 0, 0, 0});
            std::unique_lock<std::mutex> lock(mutex);
            closed_queries.remember(query);
            closing_queries.insert(query);
            for (auto &item : receipts) {
                auto &entry = *item.second;
                if (entry.identity.query_id != query) continue;
                entry.cancelled = true;

                if (entry.execution && entry.execution->executor) entry.execution->executor->request_stop();
                if (entry.state == "queued") {
                    entry.state = "cancelled";trace_queued_cancelled(entry);
                    entry.artifacts->cleanup_pending = true;
                    release_execution(entry);
                }
            }
            queue.erase(std::remove_if(queue.begin(), queue.end(), [&](const auto &entry) {
                return entry->identity.query_id == query;
            }), queue.end());
            task_ready.notify_all();
            reply(0, reap_query(query,lock) ? "closed" : "draining"); return response;
        }
        if (command == Operation::Submit) {
            require(call.task.has_value(), "missing task");
            auto request = *call.task;
            validate_task_spec(request.spec);
            require(request.broadcast_inputs.empty() || !request.broadcasts.empty(),
                "current Worker requires complete Broadcast object descriptors");
            require(request.spec.output_ports.size() == 1, "task execution requires one output port");
            auto canonical = encode_remote_task(request);
            const auto key = remote_task_key(request.spec.identity);
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (stopping) { reply(2, "Worker stopping"); return response; }
                if (cluster_managed && cluster_registration.empty()) { reply(3, "worker registration pending"); return response; }
                if (cluster_managed && (!registration_cleanup_queries.empty())) { reply(3, "worker registration reconciling"); return response; }
                if (cluster_managed && request.registration != cluster_registration) { reply(2, "cluster registration changed"); return response; }
                require(!query_closed(request.spec.identity.query_id), "query is closed");
                const auto existing = receipts.find(key);
                if (existing != receipts.end()) {
                    require(existing->second->canonical == canonical, "same attempt submitted with different payload");
                } else {
                    const bool pre_cancelled=cancelled_attempts.contains(key);
                    if (!pre_cancelled && (!resources_ready() || running_attempts.size() >= execution_slots)) { reply(3, "worker execution capacity busy"); return response; }
                    auto entry = std::make_shared<AttemptReceipt>();
                    if (cspark_query_trace_enabled()) entry->trace_admitted=std::chrono::steady_clock::now();
                    entry->resource_revision=resource_status.revision;
                    entry->log_context=std::make_shared<const LogContext>(attempt_context(request));
                    entry->identity = request.spec.identity;
                    entry->registration = request.registration;
                    entry->execution = std::make_shared<RunningAttempt>();
                    entry->execution->request = std::move(request);
                    entry->artifacts = std::make_shared<AttemptArtifacts>();
                    entry->canonical = std::move(canonical);
                    if(pre_cancelled) {
                        entry->state="cancelled";entry->cancelled=true;entry->artifacts->cleanup_pending=true;
                        trace_queued_cancelled(*entry);
                        release_execution(*entry);
                    }
                    receipts.emplace(key,entry);
                    try {
                        if (!pre_cancelled) {
                            running_attempts.emplace(key,entry->execution);
                            queue.push_back(entry);
                        }
                    } catch (...) {
                        running_attempts.erase(key); receipts.erase(key);
                        throw;
                    }
                    if(pre_cancelled)cancelled_attempts.forget(key);
                    status_changed(*entry);
                    task_ready.notify_one();retained_changed.notify_all();
                }
            }
            reply(0, "accepted");
            return response;
        }
        if (command == Operation::Cancel) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = receipts.find(rest);
            if (found == receipts.end()) {
                cancelled_attempts.remember(rest);reply(0,"accepted");return response;
            }
            auto &entry = *found->second;
            if (entry.cancelled) { reply(0, "accepted"); return response; }
            if (entry.state != "queued" && entry.state != "running") { reply(0, "terminal"); return response; }
            entry.cancelled = true;

            if (entry.execution && entry.execution->executor) entry.execution->executor->request_stop();
            if (entry.state == "queued") {
                queue.erase(std::remove(queue.begin(), queue.end(), found->second), queue.end());
                entry.state = "cancelled";entry.artifacts->cleanup_pending=true;
                trace_queued_cancelled(entry);
                release_execution(entry);
                status_changed(entry);
                retained_changed.notify_all();
                task_ready.notify_all();
            }
            reply(0, "accepted"); return response;
        }
        if(command==Operation::AttemptTimings) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found=receipts.find(rest);require(found!=receipts.end(),"unknown timing attempt");
            const auto &entry=*found->second;const auto &t=entry.measurement;
            auto &out=response.attempt_timings;
            out.set_ready(entry.measurement_ready); out.set_started_ms(entry.started_ms); out.set_finished_ms(entry.finished_ms);
            out.set_total_ns(t.total_ns); out.set_input_fetch_ns(t.input_fetch_ns); out.set_task_execute_ns(t.task_execute_ns); out.set_publication_ns(t.publication_ns);
            return response;
        }
        if (command == Operation::OutputMetadata) {
            try {
                require(call.manifest.has_value(), "missing expected output");
                const auto &expected = *call.manifest;
                std::shared_ptr<AttemptReceipt> entry;
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto found = receipts.find(remote_task_key(expected.identity));
                    require(!stopping && found != receipts.end() && !found->second->cancelled && found->second->state == "succeeded" && found->second->artifacts && found->second->artifacts->result &&
                        encode_result_manifest(*found->second->artifacts->result) == encode_result_manifest(expected), "output attempt unavailable");
                    entry = found->second;++entry->artifacts->metadata_readers;
                }
                MetadataRead reading{this,entry};
                const auto check=[&] {
                    std::lock_guard<std::mutex> lock(mutex);if(stopping || entry->cancelled)throw Cancelled();
                };
                for (size_t i = 0; i < expected.outputs.size(); ++i) {
                    const auto &file = expected.outputs[i];
                    const auto &block = entry->artifacts->output_blocks.at(i);
                    check();
                    require(std::filesystem::is_regular_file(std::filesystem::symlink_status(block.file)) &&
                        std::filesystem::file_size(block.file) >= block.offset+block.bytes &&
                        (block.segmented || std::filesystem::file_size(block.file) == file.bytes), "output size changed");
                    require(block.bytes == file.bytes && block.sha256.size() == 64, "missing published output fingerprint");
                    response.hashes.push_back(block.sha256);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto found = receipts.find(remote_task_key(expected.identity));
                    require(!stopping && found != receipts.end() && found->second == entry && entry->state == "succeeded" &&
                        !entry->cancelled, "output attempt retired");
                }

            } catch (const std::exception &error) {
                reply(2, error.what());
            }
            return response;
        }
        if (command == Operation::Status) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = receipts.find(rest);
            if (found == receipts.end()) throw RpcStatusError({grpc::StatusCode::NOT_FOUND,"unknown task attempt"});
            const auto &entry = *found->second;
            require(next_observation_sequence<UINT64_MAX,"Worker observation sequence exhausted");
            response.status = {entry.state, entry.executions, entry.detail, entry.artifacts ? entry.artifacts->result : std::optional<ResultManifest>{}, entry.failed_input,
                ++next_observation_sequence};
            return response;
        }
        throw std::runtime_error("unknown RPC command");
    }

    grpc::ServerUnaryReactor *ReadResult(grpc::CallbackServerContext *context,
        const wire::ReadResultRequest *request,wire::FetchBatchResponse *response) override {
        return transport.dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"result request too large");
            require(request->incarnation()==session,"Worker incarnation changed");
            require(valid_key(request->key()) && valid_key(request->cursor_id()),"invalid result cursor identity");
            auto descriptor=protobuf::from_wire(request->descriptor_());
            require(descriptor.token==request->key(),"result token differs");
            std::shared_ptr<ResultCursor> cursor;
            fs::path path;uint64_t bytes=0;std::string digest;
            const auto canonical=request->descriptor_().SerializeAsString();
            {
                std::lock_guard<std::mutex> lock(mutex);
                const auto found=retained_results.find(request->key());
                if(stopping || found==retained_results.end() || found->second.retiring || found->second.publishing ||
                    std::chrono::steady_clock::now()>=found->second.deadline)
                    throw RpcStatusError({grpc::StatusCode::NOT_FOUND,"result lease unavailable"});
                auto &held=found->second;cursor=held.cursor;
                if(!cursor) {
                    require(request->sequence()==0 && held.cursor_id.empty(),"result cursor already closed or sequence gap");
                    path=held.path;bytes=held.bytes;digest=held.sha256;
                } else require(held.cursor_id==request->cursor_id() && held.cursor_descriptor==canonical,"result cursor identity conflict");
            }
            if(!cursor) {
                // Instance reconfiguration may wait for active work. Never wait
                // on its mutex while owning Worker admission/cancellation state.
                auto candidate=node->open_result(path.string(),descriptor,bytes,digest);
                std::lock_guard<std::mutex> lock(mutex);
                const auto found=retained_results.find(request->key());
                if(stopping || found==retained_results.end() || found->second.retiring || found->second.publishing ||
                    std::chrono::steady_clock::now()>=found->second.deadline)
                    throw RpcStatusError({grpc::StatusCode::NOT_FOUND,"result lease unavailable"});
                auto &held=found->second;
                if(!held.cursor) {
                    require(held.cursor_id.empty(),"result cursor already closed");
                    size_t readers=0;for(const auto &item:retained_results)if(item.second.cursor)++readers;
                    if(readers>=64) {
                        response->set_sequence(request->sequence());response->mutable_error()->set_sqlstate("54000");
                        response->mutable_error()->set_message("Worker result reader capacity exhausted");return;
                    }
                    held.cursor_id=request->cursor_id();held.cursor_descriptor=canonical;held.cursor=std::move(candidate);
                }
                require(held.cursor_id==request->cursor_id() && held.cursor_descriptor==canonical,"result cursor identity conflict");
                cursor=held.cursor;
            }
            response->set_sequence(request->sequence());
            try {*response->mutable_batch()=*cursor->fetch_batch_shared(request->sequence());}
            catch(const ResultFetchError &e) {response->mutable_error()->set_sqlstate(e.sqlstate);response->mutable_error()->set_message(e.what());}
            catch(const Cancelled &e) {response->mutable_error()->set_sqlstate("57014");response->mutable_error()->set_message(e.what());}
        },false);
    }
    grpc::ServerUnaryReactor *CloseResult(grpc::CallbackServerContext *context,
        const wire::CloseWorkerResultRequest *request,wire::Ack *response) override {
        return transport.dispatch(context,[this,request,response] {
            require(request->incarnation()==session && valid_key(request->key()) && valid_key(request->cursor_id()),"invalid result close identity");
            std::shared_ptr<ResultCursor> cursor;
            {
                std::lock_guard<std::mutex> lock(mutex);
                auto found=retained_results.find(request->key());
                if(found!=retained_results.end()) {
                    auto &held=found->second;
                    if(held.cursor_id.empty())held.cursor_id=request->cursor_id();
                    require(held.cursor_id==request->cursor_id(),"result cursor identity conflict");cursor=held.cursor;
                }
            }
            if(cursor)cursor->close();
            {
                std::lock_guard<std::mutex> lock(mutex);auto found=retained_results.find(request->key());
                if(found!=retained_results.end() && found->second.cursor==cursor)found->second.cursor.reset();
            }
            response->set_state("closed");
        },true);
    }

    grpc::ServerUnaryReactor *SubmitTask(grpc::CallbackServerContext *context,
        const wire::SubmitTaskRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.task=protobuf::from_wire(request->task());
            for(size_t i=0;i<call.task->files.size();++i)
                require(call.task->files[i].origin!=InputOrigin::ExchangeOutput || call.task->input_sha256.count(static_cast<uint32_t>(i)),"selected Exchange input lacks digest");
            const auto value=handle(Operation::Submit,call);
            response->set_state(value.state);
        }, false);
    }
    grpc::ServerUnaryReactor *TaskStatus(grpc::CallbackServerContext *context,
        const wire::TaskRequest *request, wire::RemoteStatus *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.identity=protobuf::from_wire(request->identity());
            const auto value=handle(Operation::Status,call);
            *response=protobuf::to_wire(value.status);
        }, false);
    }
    grpc::ServerUnaryReactor *CancelTask(grpc::CallbackServerContext *context,
        const wire::TaskRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.identity=protobuf::from_wire(request->identity());
            const auto value=handle(Operation::Cancel,call);
            response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *BroadcastLifecycle(grpc::CallbackServerContext *context,
        const wire::BroadcastLifecycleRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;call.incarnation=request->incarnation();call.query=request->query_id();
            call.key=request->id();call.digest=request->version();call.lease_action=request->destroy()?"destroy":"unpersist";
            const auto value=handle(Operation::BroadcastLifecycle,call);response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,
        const wire::QueryRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.query=request->query_id();
            const auto value=handle(Operation::CloseQuery,call);
            response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *Capacity(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerCapacity *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();

            const auto value=handle(Operation::Capacity,call);
            *response=protobuf::to_wire(value.capacity);
        }, false);
    }
    grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerInventory *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();

            const auto value=handle(Operation::Inventory,call);
            *response=protobuf::to_wire(value.inventory);
        }, true);
    }
    grpc::ServerUnaryReactor *Resources(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerResourceStatus *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();

            const auto value=handle(Operation::Resources,call);
            *response=protobuf::to_wire(value.resources);
        }, true);
    }
    grpc::ServerUnaryReactor *ConfigureResources(grpc::CallbackServerContext *context,
        const wire::ConfigureResourcesRequest *request, wire::WorkerResourceStatus *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.revision=request->expected_revision(); call.request_id=request->request_id(); call.config=protobuf::from_wire(request->config());
            const auto value=handle(Operation::Resources,call);
            *response=protobuf::to_wire(value.resources);
        }, false);
    }
    grpc::ServerUnaryReactor *Timings(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::WorkerTimings *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;


            const auto value=handle(Operation::Timings,call);
            *response=protobuf::to_wire(value.timings);
        }, false);
    }
    grpc::ServerUnaryReactor *AttemptTimings(grpc::CallbackServerContext *context,
        const wire::TaskRequest *request, wire::AttemptTimingsResponse *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.identity=protobuf::from_wire(request->identity());
            const auto value=handle(Operation::AttemptTimings,call);
            *response=value.attempt_timings;
        }, false);
    }
    grpc::ServerUnaryReactor *OutputMetadata(grpc::CallbackServerContext *context,
        const wire::OutputMetadataRequest *request, wire::OutputMetadataResponse *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.manifest=protobuf::from_wire(request->result());
            const auto value=handle(Operation::OutputMetadata,call);
            for (const auto &hash:value.hashes)response->add_sha256(hash);
        }, false);
    }
    grpc::ServerUnaryReactor *RetainResult(grpc::CallbackServerContext *context,
        const wire::RetainResultRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="hold"; call.manifest=protobuf::from_wire(request->result()); call.output=request->output(); call.digest=request->sha256(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *RenewResult(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="renew"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *ReleaseResult(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="release"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *RenewResults(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="renew_query"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        }, true);
    }
    grpc::ServerUnaryReactor *ReleaseResults(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="release_query"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        }, true);
    }

    void execute(const std::shared_ptr<AttemptReceipt> &entry) {
        AttemptIntervals intervals;
        if (intervals.enabled) try {
            intervals.identity = entry->identity;
            intervals.path = session_root / "execution-traces" / (remote_task_key(intervals.identity) + ".intervals");
            if (entry->trace_admitted != std::chrono::steady_clock::time_point{}) {
                const auto waited=std::chrono::duration_cast<std::chrono::nanoseconds>(intervals.origin-entry->trace_admitted).count();
                intervals.record("queue",intervals.epoch-waited,intervals.epoch);
            }
        }catch(...) {intervals.enabled=false;}
        AttemptMeasurement measurement{timing_totals,mutex,entry->measurement,entry->measurement_ready,entry->finished_ms,{}};
        auto check_cancel = [this,entry] {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled || stopping) throw Cancelled();
        };
        check_cancel();
        const auto key = remote_task_key(entry->identity);
        const auto folder = session_root / "tasks" / key;
        fs::create_directories(folder / "inputs");
        auto spec = entry->execution->request.spec;
        spec.output_directory = folder / "output";
        std::set<uint32_t> cached_inputs;
        std::vector<BroadcastInputLease> broadcast_leases;
        auto runtime_inputs=std::make_shared<worker_detail::ShuffleTaskInputs>(shuffle_inputs);
        std::map<uint32_t,std::shared_ptr<worker_detail::ShuffleInputBlock>> memory_inputs;
        const std::weak_ptr<worker_detail::ShuffleTaskInputs> weak_inputs=runtime_inputs;
        const auto check_input=[weak_inputs] {
            const auto inputs=weak_inputs.lock();if(!inputs)throw Cancelled();inputs->check_stopped();
        };
        for(size_t i=0;i<entry->execution->request.files.size();++i) {
            check_cancel();
            const auto index=static_cast<uint32_t>(i);const auto &input=spec.inputs[i];
            const auto &source=entry->execution->request.files[i];
            if(!input.uri.empty() || input.empty || source.origin!=InputOrigin::ExchangeOutput ||
                entry->execution->request.broadcast_inputs.count(index))continue;
            const auto digest=entry->execution->request.input_sha256.find(index);
            require(digest!=entry->execution->request.input_sha256.end(),"selected Shuffle input lacks digest");
            if(local_shuffle_reads && source.owner.str()==transport.endpoint().str()) {
                const auto began=std::chrono::steady_clock::now();
                try {
                    auto local=transport.acquire_local_artifact(source.key,source.bytes);
                    if(local) {
                        auto block=std::make_shared<worker_detail::ShuffleInputBlock>();block->bytes=local->bytes;
                        block->local=std::move(*local);block->check_cancelled=check_input;
                        block->read_failed=[weak_inputs,index](const std::string &message) {
                            if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                        };
                        const auto actual=fingerprint_local_segment(block->local.file,block->local.offset,block->bytes,check_cancel);
                        if(actual.bytes!=source.bytes || actual.sha256!=digest->second)
                            throw FetchFailure(index,"local Shuffle input digest differs from selected output");
                        runtime_inputs->add(index,block);cached_inputs.insert(index);
                        measurement.value.exchange_fetch_ns+=elapsed_ns(began);measurement.value.exchange_bytes+=source.bytes;
                        continue;
                    }
                } catch(const Cancelled &) {throw;}
                catch(const std::bad_alloc &) {throw;}
                catch(const std::exception &error) {
                    check_cancel();if(source.fallback_key.empty())throw FetchFailure(index,error.what());
                }
                // Preserve the same selected block's fallback contract on a miss.
            } else if(source.owner.str()!=transport.endpoint().str()) {
                auto block=shuffle_inputs->allocate(source.bytes);if(!block)continue;
                block->check_cancelled=check_input;
                block->read_failed=[weak_inputs,index](const std::string &message) {
                    if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                };
                runtime_inputs->add(index,block);
                memory_inputs.emplace(index,std::move(block));cached_inputs.insert(index);
            }
        }

        {
            PhaseTimer phase{measurement.value.input_fetch_ns, std::chrono::steady_clock::now(), &intervals, "fetch"};
            for(const auto &object:entry->execution->request.broadcasts) {
                const auto began=std::chrono::steady_clock::now();
                auto lease=broadcast_cache->acquire(entry->execution->request,object,read_budget,shuffle_inputs,check_cancel,*entry->log_context);
                if(!lease)continue;
                measurement.value.exchange_fetch_ns+=elapsed_ns(began);
                for(size_t i=0;i<object.blocks.size();++i) {
                    const auto index=object.blocks[i].input;auto &block=lease->blocks[i];
                    if(block.memory) {
                        // Per-task routing/cancellation must never mutate the
                        // shared payload's callbacks or buffer ownership.
                        auto input=std::make_shared<worker_detail::ShuffleInputBlock>();
                        input->bytes=block.memory->bytes;input->memory=block.memory->memory;
                        input->memory_lease=block.hold;input->check_cancelled=check_input;
                        input->read_failed=[weak_inputs,index](const std::string &message) {
                            if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                        };
                        runtime_inputs->add(index,std::move(input));
                    } else spec.inputs[index].path=block.path;
                    measurement.value.exchange_bytes+=entry->execution->request.files[index].bytes;
                    cached_inputs.insert(index);broadcast_leases.push_back(std::move(block));
                }
            }

        }
        uint64_t staging_bytes = 0;
        for (size_t i = 0; i < entry->execution->request.files.size(); ++i) {
            if (!entry->execution->request.spec.inputs[i].uri.empty() || entry->execution->request.spec.inputs[i].empty || cached_inputs.count(static_cast<uint32_t>(i))) continue;
            require(entry->execution->request.files[i].bytes <= UINT64_MAX - staging_bytes, "Shuffle input size overflow");
            staging_bytes += entry->execution->request.files[i].bytes;
        }
        entry->artifacts->staging_lease = read_budget.reserve_staging(staging_bytes, check_cancel);
        struct InputCleanup {
            fs::path path;
            std::shared_ptr<void> &lease;
            const LogContext &context;
            ~InputCleanup() {
                // Failed deletion still consumes disk. Retain the lease in the
                // deduplication entry until a later cleanup removes its files.
                worker_detail::remove_staged_files(path, lease, context);
            }
        } input_cleanup{folder / "inputs", entry->artifacts->staging_lease,*entry->log_context};
        require(fs::space(folder).available >= staging_bytes, "insufficient free disk for task inputs");
        std::vector<ShuffleReadRequest> reads;
        for (size_t i = 0; i < entry->execution->request.files.size(); ++i) {
            check_cancel();
            if (!spec.inputs[i].uri.empty() || spec.inputs[i].empty) continue;
            const auto digest = entry->execution->request.input_sha256.find(static_cast<uint32_t>(i));
            const auto memory=memory_inputs.find(static_cast<uint32_t>(i));
            if(memory!=memory_inputs.end()) {
                reads.push_back({static_cast<uint32_t>(i),entry->execution->request.files[i],{},digest->second,memory->second});continue;
            }
            if(cached_inputs.count(static_cast<uint32_t>(i)))continue;
            spec.inputs[i].path = folder / "inputs" / (std::to_string(i) + ".parquet");
            reads.push_back({static_cast<uint32_t>(i), entry->execution->request.files[i], spec.inputs[i].path,
                digest == entry->execution->request.input_sha256.end() ? std::string{} : digest->second});
        }
        std::mutex measurements;
        const auto finished = [&](uint32_t i, uint64_t elapsed, bool succeeded) {
            std::lock_guard<std::mutex> lock(measurements);
            const auto &file = entry->execution->request.files[i];
            auto &fetch_ns = file.origin == InputOrigin::ExchangeOutput ? measurement.value.exchange_fetch_ns : measurement.value.unknown_fetch_ns;
            auto &fetch_bytes = file.origin == InputOrigin::ExchangeOutput ? measurement.value.exchange_bytes : measurement.value.unknown_bytes;
            fetch_ns += elapsed;
            if (succeeded) fetch_bytes += file.bytes;
        };
        {
            PhaseTimer phase{measurement.value.input_fetch_ns, std::chrono::steady_clock::now(), &intervals, "fetch"};
            ShuffleReader{}.fetch_many(reads, read_budget, check_cancel, finished);
        }
        auto executor = node->open_task();
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
            entry->execution->executor = executor;
        }
        // Resource observations are advisory; their failure cannot fail a Task.
        try {
            const auto task_resources = executor->resources();
            std::ofstream resource_record(folder / "resources.txt");
            resource_record << "resource_revision " << entry->resource_revision << "\nthreads " << task_resources.threads << "\nmemory_bytes "
                            << task_resources.memory_bytes << "\n";
            if (task_resources.max_temp_bytes)
                resource_record << "max_temp_bytes " << *task_resources.max_temp_bytes << "\n";
            resource_record.close();
            if(!resource_record)log_error(key,"resource_diagnostics","cannot record task resource settings",*entry->log_context);
        } catch(const std::exception &e) {log_error(key,"resource_diagnostics",e.what(),*entry->log_context);}
        catch(...) {log_error(key,"resource_diagnostics","resource observation unavailable",*entry->log_context);}
        std::vector<std::string> written_hashes;
        {
            PhaseTimer phase{measurement.value.task_execute_ns, std::chrono::steady_clock::now(), &intervals, "execute"};
            node->execute(spec, *executor, write_mode, &written_hashes, runtime_inputs,*entry->log_context);
        }
        auto result = accept_result(spec);
        std::vector<MaterializedShuffleBlock> blocks;
        {
            PhaseTimer phase{measurement.value.publication_ns, std::chrono::steady_clock::now(), &intervals, "publication"};
            blocks = materialize_shuffle_outputs(spec,result,check_cancel,output_mode,nullptr,written_hashes,*entry->log_context);
        }
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
            std::vector<ArtifactPublication> artifacts;
            artifacts.reserve(result.outputs.size());
            for (size_t i = 0; i < result.outputs.size(); ++i) {
                auto &file = result.outputs[i];
                const auto object = key + output_suffix(file.port, file.partition);
                artifacts.push_back({object, blocks[i].file, blocks[i].offset,
                    blocks[i].segmented ? std::optional<uint64_t>(blocks[i].bytes) : std::nullopt,entry->log_context});
                file.path = fs::path("/objects") / object;
            }
            transport.publish_segments(artifacts);
            entry->artifacts->output_blocks = std::move(blocks);
            entry->artifacts->result = std::move(result);
            entry->state = "succeeded";
        }
    }

    void start() {
        retained_reaper=std::thread([this] {
            std::map<std::pair<std::string,std::string>,std::string> maintenance_errors;
            std::unique_lock<std::mutex> lock(mutex);
            while(!stopping) {
                retained_changed.wait_for(lock,std::chrono::milliseconds(100));
                if(!stopping) {
                    const auto maintain=[&](const char *phase,const std::string &scope,auto action) {
                        std::string error;
                        try {action();}
                        catch(const std::exception &e) {error=e.what();}
                        catch(...) {error="unknown cleanup error";}
                        if(error.empty() && maintenance_errors.empty())return;
                        capture_log([&] {
                            const auto key=std::make_pair(std::string(phase),scope);
                            const auto previous=maintenance_errors.find(key);
                            if(error.empty()) {
                                if(previous==maintenance_errors.end())return;
                                maintenance_errors.erase(previous);
                            } else {
                                if(previous!=maintenance_errors.end() && previous->second==error)return;
                                maintenance_errors[key]=error;
                            }
                            auto context=worker_context();
                            if(std::string(phase)=="query_cleanup")context.query_id=scope;
                            // Snapshot/enqueue only; never release the role lock for sink I/O.
                            log_error(scope,error.empty()?std::string(phase)+"_recovered":phase,error,context,"scope");
                        });
                    };
                    const auto now=std::chrono::steady_clock::now();
                    if(now>=next_mark_cleanup) {
                        closed_queries.reap(now);cancelled_attempts.reap(now);
                        next_mark_cleanup=now+std::chrono::seconds(10);
                        lock.unlock();reap_runtime_sessions(root,"session-"+session);lock.lock();
                    }
                    maintain("registration_cleanup","registration",[&] {reap_registration(lock);});
                    maintain("attempt_cleanup","attempts",[&] {reap_attempts(lock);});
                    const std::vector<std::string> closing(closing_queries.begin(),closing_queries.end());
                    for(const auto &query:closing)
                        maintain("query_cleanup",query,[&] {reap_query(query,lock);});
                    maintain("result_cleanup","results",[&] {reap_retained(lock);});
                    for(auto it=maintenance_errors.begin();it!=maintenance_errors.end();) {
                        if(it->first.first=="query_cleanup" && !closing_queries.count(it->first.second))it=maintenance_errors.erase(it);
                        else ++it;
                    }
                }
            }
        });
        grow_threads(execution_slots);
        transport.start();
    }
    void grow_threads(uint32_t count) {
        for (uint32_t i = execution_threads.size(); i < count; ++i) execution_threads.emplace_back([this,i] {
            while (true) {
                std::shared_ptr<AttemptReceipt> entry;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    task_ready.wait(lock, [&] { return stopping || (i < execution_slots && !queue.empty()); });
                    if (stopping) return;
                    entry = queue.front(); queue.pop_front();
                    entry->started_ms=wall_ms();entry->state = "running"; entry->execution->active = true; ++entry->executions; ++total_executions;
                    status_changed(*entry);
                }
                try { execute(entry); }
                catch (const FetchFailure &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "fetch_failed";
                    entry->failed_input = error.input; entry->detail = error.what();
                } catch (const NetworkError &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "lost"; entry->detail = error.what();
                } catch (const std::exception &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "failed"; entry->detail = error.what();
                }
                // Execution and I/O have unwound. Maintenance owns deletion;
                // failed deletion retains the artifact owner's staging quota for retry.
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    if(entry->state!="succeeded" && !entry->error_reported) {
                        entry->error_reported=true;
                        const auto key=remote_task_key(entry->identity);
                        const auto state=entry->state,detail=entry->detail;
                        lock.unlock();log_error(key,state,detail,*entry->log_context);lock.lock();
                    }
                    entry->execution->executor.reset();
                    entry->artifacts->cleanup_pending = true;
                    release_execution(*entry);
                    status_changed(*entry);
                    task_ready.notify_all();
                    retained_changed.notify_all();
                }
            }
        });
    }
    ~Impl() {
        std::vector<std::shared_ptr<ResultCursor>> result_readers;
        {
            // Serialize the predicate update with condition-variable waiters so
            // notification cannot fall between their check and wait registration.
            std::lock_guard<std::mutex> lock(mutex);
            stopping.store(true);
            for(const auto &item:retained_results)if(item.second.cursor)result_readers.push_back(item.second.cursor);
            for (auto &item : receipts) {
                auto &entry = *item.second;
                if (entry.is_active() || entry.state == "queued") {
                    entry.cancelled = true;
                    if (entry.execution && entry.execution->executor) entry.execution->executor->request_stop();
                    if(entry.state=="queued") {
                        entry.state="cancelled";entry.artifacts->cleanup_pending=true;
                        trace_queued_cancelled(entry);
                        release_execution(entry);
                    }
                }
            }
            queue.clear();
        }
        transport.stop();
        for(auto &cursor:result_readers)try {cursor->close();}catch(...) {}
        retained_changed.notify_all();
        if(retained_reaper.joinable())retained_reaper.join();
        task_ready.notify_all();
        transport.join();
        if (resource_thread.joinable()) resource_thread.join();
        for (auto &thread : execution_threads) if (thread.joinable()) thread.join();
        // No execution or transport reader remains. Make one final cleanup
        // attempt; failures stay in diagnostics and are not claimed reclaimed.
        try {std::unique_lock<std::mutex> lock(mutex);reap_attempts(lock);}
        catch(const std::exception &e) {log_error("shutdown","cleanup_failed",e.what(),worker_context(),"scope");}
        catch(...) {log_error("shutdown","cleanup_failed","unknown cleanup error",worker_context(),"scope");}
    }
};
WorkerServer::WorkerServer(Endpoint bind, std::string host, fs::path root)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root))) {}
WorkerServer::~WorkerServer() = default;
Endpoint WorkerServer::endpoint() const { return impl_->transport.endpoint(); }
std::string WorkerServer::incarnation() const { return impl_->session; }
std::string WorkerServer::worker_id() const { return impl_->stable_worker_id; }
WorkerInventory WorkerServer::inventory_value() const { return impl_->inventory_value(); }
uint64_t WorkerServer::begin_cluster_registration() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    require(impl_->registration_request_sequence<UINT64_MAX,"registration sequence exhausted");
    return ++impl_->registration_request_sequence;
}
void WorkerServer::set_cluster_registration(const std::string &registration, uint64_t request_sequence) {
    require(registration.empty() || valid_key(registration), "invalid cluster registration");
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (request_sequence) {
        require(request_sequence==impl_->registration_request_sequence && request_sequence>=impl_->registration_sequence,"stale local registration reply");
        if (request_sequence==impl_->registration_sequence)
            require(registration==impl_->cluster_registration,"conflicting local registration reply");
        impl_->registration_sequence=request_sequence;
    }
    impl_->cluster_managed = true;
    if(registration.empty()) { impl_->resource_status.confirmed_revision=0;impl_->master_observed_request.clear(); }
    if (registration==impl_->cluster_registration) return;
    impl_->cluster_registration = registration;
    for (auto &item:impl_->receipts) {
        auto &entry=*item.second;
        if (entry.registration==registration) continue;
        impl_->registration_cleanup_queries.insert(entry.identity.query_id);
        entry.registration_retired=true;entry.cancelled=true;
        if (entry.execution && entry.execution->executor) entry.execution->executor->request_stop();
        if (entry.state=="queued") {
            entry.state="cancelled";impl_->trace_queued_cancelled(entry);
            entry.artifacts->cleanup_pending=true;
            impl_->release_execution(entry);
        }
    }
    impl_->queue.erase(std::remove_if(impl_->queue.begin(),impl_->queue.end(),
        [&](const auto &entry){return entry->registration!=registration;}),impl_->queue.end());
    for(auto it=impl_->pending_status.begin();it!=impl_->pending_status.end();)
        if(it->second.registration!=registration)it=impl_->pending_status.erase(it);else ++it;
    // Slow deletion/retry belongs to the existing bounded maintenance owner.
    impl_->retained_changed.notify_one();impl_->task_ready.notify_all();
}
void WorkerServer::set_task_status_callback(std::function<void()> callback) {
    std::lock_guard<std::mutex> lock(impl_->mutex);impl_->task_status_callback=std::move(callback);
    if(impl_->task_status_callback && !impl_->pending_status.empty())impl_->task_status_callback();
}
std::vector<TaskStatusUpdate> WorkerServer::task_status_updates(const std::string &registration,size_t maximum) {
    require(maximum>0 && maximum<=64,"invalid task status batch size");
    std::lock_guard<std::mutex> lock(impl_->mutex);std::vector<TaskStatusUpdate> updates;
    if(registration!=impl_->cluster_registration)return updates;
    for(const auto &entry:impl_->pending_status)if(entry.second.registration==registration) {
        updates.push_back(entry.second.update);if(updates.size()==maximum)break;
    }
    return updates;
}
void WorkerServer::acknowledge_task_status(const std::string &registration,const std::vector<TaskStatusUpdate> &updates) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if(registration!=impl_->cluster_registration)return;
    for(const auto &update:updates) {
        auto found=impl_->pending_status.find(remote_task_key(update.identity));
        if(found!=impl_->pending_status.end() && found->second.registration==registration &&
            found->second.update.sequence==update.sequence)impl_->pending_status.erase(found);
    }
}
uint64_t WorkerServer::resource_revision() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->resource_status.revision;
}
std::string WorkerServer::resource_update_id() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->resources_ready() ? std::string{} : impl_->resource_status.request_id;
}
void WorkerServer::confirm_resource_revision(uint64_t revision,const std::string &registration,const std::string &update_id) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if(registration==impl_->cluster_registration && revision<=impl_->resource_status.revision) {
        impl_->resource_status.confirmed_revision=std::max(revision,impl_->resource_status.confirmed_revision);
        if(!update_id.empty() && update_id==impl_->resource_status.request_id)impl_->master_observed_request=update_id;
        impl_->task_ready.notify_all();
    }
}
void WorkerServer::publish(const std::string &key, const fs::path &file) { impl_->transport.publish(key, file); }
void WorkerServer::start() { impl_->start(); }
void WorkerServer::wait() { impl_->transport.wait(); }
} // namespace cspark
