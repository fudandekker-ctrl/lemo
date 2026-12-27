#include "lemo/rdd/task_context.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/storage/s3_result.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/query_trace.h"
#include <algorithm>
#include <deque>
#include <fstream>
#include <map>
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "shuffle_metadata_cache.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/storage/s3_write.hpp"
#include "lemo/storage/hdfs.hpp"
#include "staging_cleanup.hpp"
#include "shuffle_inputs.hpp"
#include "task_runtime.hpp"
#include "table_write.hpp"
#include "scan_preparation.hpp"
#include "artifact_lifecycle.hpp"
#include "disk_cache_control.hpp"
#include "task_result_metadata.hpp"
#include "task_definition_cache.hpp"
#include "resource_configuration.hpp"
#include "memory_admission.hpp"
#include "result_store.hpp"
#include "lemo/common/runtime_sessions.hpp"
#include "lemo/common/durable_metadata.hpp"
#include <sys/stat.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif
#include "lemo/result/cursor.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "lemo/protocol/worker_wire.hpp"

namespace lemo {
namespace fs = std::filesystem;
using namespace transport_detail;
namespace {
worker_detail::ResultStore::Storage result_storage(const std::string &root, const std::string &session, std::function<std::shared_ptr<DuckDBExecutor>()> open_writer) {
    if(root.empty())return {};
    const auto environment=[](const char *name) {const auto value=lemo::get_environment(name);return std::string(value?value:"");};
    const bool s3=root.rfind("s3://",0)==0;
    if(s3) {
        require(!environment("AWS_ACCESS_KEY_ID").empty() && !environment("AWS_SECRET_ACCESS_KEY").empty(),
            "cluster S3 results require an explicit credential pair");
        require(environment("LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED")!="false","cluster S3 results require conditional deletion");
    }
    if(s3 && !environment("LEMO_STORAGE_S3_ENDPOINT").empty())
        require(environment("LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED")=="true","cluster results require qualified conditional S3 deletion");
    const auto hdfs=s3?std::shared_ptr<WebHdfsReader>{}:std::make_shared<WebHdfsReader>(
        environment("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),environment("LEMO_STORAGE_HDFS_AUTHORITY"),environment("LEMO_STORAGE_HDFS_USER"));
    if(hdfs)require(root.substr(7,root.find('/',7)-7)==environment("LEMO_STORAGE_HDFS_AUTHORITY"),
        "result root differs from configured HDFS namespace");
    return {
        [root,session](const std::string &key) {return root+"/"+session+"/"+key+".parquet";},
        [s3,hdfs,open_writer](const fs::path &path,const std::string &uri,const FileFingerprint &receipt,const std::atomic<bool> &stop,bool &dispatched) {
            if(s3) {
                S3FileReceipt result;
                try {auto writer=open_writer();result=publish_s3_result(*writer,path,uri,receipt,stop,dispatched);}
                catch(const S3ObjectExists &) {dispatched=false;throw;}
                require(result.bytes==receipt.bytes && result.sha256==receipt.sha256,"remote result receipt differs");
            } else hdfs->create_result(uri,path,&stop,&dispatched);
        },
        [s3,hdfs](const std::string &uri,const FileFingerprint &receipt,bool confirmed) {
            if(!s3) {
                if(!confirmed && hdfs->fingerprint_result(uri,receipt.bytes,[] {}).sha256!=receipt.sha256)return false;
                hdfs->delete_result(uri);return true;
            }
            // An absent object after an unknown PUT does not fence a late write.
            if(!confirmed && !verify_s3_receipt(uri,receipt,fingerprint_bytes(uri).sha256))return false;
            (void)remove_s3_receipt(uri,receipt);return true;
        }};
}
uint64_t shuffle_staging_limit() {
    const auto value = lemo::get_environment("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES");
    const auto limit = value ? integer(value, INT64_MAX) : 8ULL * 1024 * 1024 * 1024;
    require(limit > 0, "Shuffle staging budget must be positive");
    return limit;
}
MaterializedShuffleMode shuffle_storage_mode() {
    for (const auto *name : {"LEMO_SHUFFLE_BUFFERING", "LEMO_WORKER_SHUFFLE_BUFFERING_MODE"}) {
        if (lemo::get_environment(name))
            throw std::invalid_argument(std::string("retired environment setting ") + name + "; remove it");
    }
    const auto value = lemo::get_environment("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
    return parse_materialized_shuffle_mode(value ? value : "direct");
}
bool local_shuffle_reads_enabled() {
    const auto value=lemo::get_environment("LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED");
    return !value || integer(value,1)!=0;
}
uint64_t shuffle_memory_limit() {
    const auto value=lemo::get_environment("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES");
    return value ? integer(value,INT64_MAX) : 256ULL*1024*1024;
}
uint64_t broadcast_cache_limit() {
    const auto value = lemo::get_environment("LEMO_WORKER_BROADCAST_CACHE_BYTES");
    return value ? integer(value, INT64_MAX) : 256ULL * 1024 * 1024;
}
Socket lock_worker_root(const fs::path &root) {
    fs::create_directories(root);
    Socket lock(::open((root / "worker.lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600));
    require(lock.fd >= 0 && ::flock(lock.fd, LOCK_EX | LOCK_NB) == 0, "Worker root is already in use or cannot be locked");
    return lock;
}

// The boot discriminator and both inode identities prevent a copied root or
// a replaced lock file from making a claim for the prior lock holder.
std::string worker_root_lock_identity(const fs::path &root, int lock_fd, const std::string &worker_id) {
    std::string boot;
#if defined(__APPLE__)
    char uuid[128] = {};
    size_t size = sizeof(uuid);
    if (::sysctlbyname("kern.bootsessionuuid",uuid,&size,nullptr,0) != 0 || size >= sizeof(uuid)) return {};
    boot = uuid;
#elif defined(__linux__)
    std::ifstream("/proc/sys/kernel/random/boot_id") >> boot;
#endif
    struct stat directory {}, lock {};
    if (boot.empty() || ::stat(root.c_str(),&directory) || ::fstat(lock_fd,&lock)) return {};
    std::ostringstream identity;
    identity << boot << ' ' << directory.st_dev << ' ' << directory.st_ino << ' '
             << lock.st_dev << ' ' << lock.st_ino << ' ' << worker_id;
    return fingerprint_bytes(identity.str()).sha256;
}
struct WorkerBootRecord {
    std::string previous_incarnation, sequence_id;
    uint64_t generation;
};

WorkerBootRecord persist_worker_incarnation(const fs::path &root, const std::string &lock_identity,
    const std::string &session) {
    const auto path = root / "worker-incarnation";
    WorkerBootRecord record{{}, session, 1};
    if (fs::exists(fs::symlink_status(path))) {
        std::istringstream in(durable_metadata::read(path));
        std::string saved_identity, saved_session;
        require(bool(in >> saved_identity >> saved_session) &&
            saved_session.size() == 32 && saved_session.find_first_not_of("0123456789abcdef") == saved_session.npos,
            "invalid Worker incarnation journal");
        std::string sequence_id;
        uint64_t generation = 0;
        in >> std::ws;
        if (!in.eof()) {
            std::string number;
            require(bool(in >> sequence_id >> number) && sequence_id.size() == 32 &&
                sequence_id.find_first_not_of("0123456789abcdef") == sequence_id.npos,
                "invalid Worker boot sequence");
            generation = wire_text::integer(number, UINT64_MAX);
            require(generation != 0, "invalid Worker boot generation");
        }
        wire_text::finish(in);
        if (saved_identity == lock_identity && saved_session != session) {
            record.previous_incarnation = std::move(saved_session);
            if (generation) {
                require(generation != UINT64_MAX, "Worker boot generation exhausted");
                record.sequence_id = std::move(sequence_id);
                record.generation = generation + 1;
            }
        }
    }
    durable_metadata::write(path, lock_identity + ' ' + session + ' ' + record.sequence_id + ' ' +
        std::to_string(record.generation) + '\n');
    return record;
}

using FetchFailure = ShuffleFetchFailure;
class SharedFetchFailure : public ShuffleFetchFailure {
public:
    SharedFetchFailure(uint32_t input,ShuffleBlockIdentity block,const std::string &message)
        : ShuffleFetchFailure(input,message),block(std::move(block)) {}
    ShuffleBlockIdentity block;
};

}
struct WorkerServer::Impl : wire::Worker::CallbackService {
    const std::string result_root = query_result_storage_root();
    const std::string result_root_sha256 = result_root.empty() ? "" : fingerprint_bytes(result_root).sha256;
    enum class Operation { Submit, Status, Capacity, Cancel, CloseQuery, Inventory, OutputMetadata, FetchResult, Resources, ResultLease, BroadcastLifecycle };
    struct Request {
        std::string incarnation, lease_action, key, query, digest;
        TaskIdentity identity;
        std::optional<RemoteTask> task;
        std::shared_ptr<const protobuf::CheckedBroadcastMetadata> replay_metadata;
        std::shared_ptr<const protobuf::CheckedTaskDefinition> replay_definition;
        std::optional<ResultManifest> manifest;
        std::optional<WorkerResourceConfig> config;
        uint64_t revision = 0;
        std::string request_id;
        uint32_t output = 0, lease_ms = 0;
        std::function<void()> check_cancelled;
    };
    struct Response {
        std::string state;
        WorkerCapacity capacity;
        WorkerInventory inventory;
        WorkerResourceStatus resources;
        std::vector<std::string> hashes;
        RemoteStatus status;
        std::optional<wire::TaskResultMetadata> result_metadata;
    };

    WorkerInventory inventory_value() {
        std::lock_guard<std::mutex> lock(mutex);
        WorkerInventory value;
        require(next_observation_sequence != UINT64_MAX, "Worker inventory sequence exhausted");
        value.snapshot_sequence=++next_observation_sequence;
        value.worker_id=stable_worker_id; value.duckdb_version=DuckDBExecutor::version();
        value.root_lock_identity=root_lock_identity;
        value.previous_incarnation=boot_record.previous_incarnation;
        value.boot_sequence_id=boot_record.sequence_id;
        value.boot_generation=boot_record.generation;
        value.task_protocol=current_task_protocol; value.remote_protocol=15; value.scan_preparation_protocol=1; value.hash_semantics="duckdb_hash_2_0_0";
        value.slots=resources->slots_locked(); value.threads=resources->status_locked().effective.threads;
        value.memory_bytes=resources->status_locked().effective.memory_bytes;
        for (const auto &item:attempts.active_locked()) value.active_attempts.push_back(item.first);
        value.resource_revision=resources->status_locked().revision; value.resource_ready=resources->ready_locked();
        value.result_root_sha256 = result_root_sha256;
        value.resource_config=resources->status_locked().effective; value.result_lease_protocol=2;value.result_archive_protocol=1; value.task_status_protocol=1; value.task_result_protocol=1;value.task_definition_protocol=1;value.broadcast_metadata_protocol=1;
        value.registration_protocol=cluster_managed ? 1 : 0;
        value.installed_registration=cluster_registration;
        for (const auto &item:attempts.receipts_locked())
            if (cluster_managed && (item.second->registration_retired() || item.second->registration!=cluster_registration)) ++value.retiring_attempts;
        value.registration_ready=!cluster_registration.empty() && !value.retiring_attempts && registration_cleanup_queries.empty();
        return value;
    }
    using AttemptReceipt=worker_detail::AttemptReceipt;

    fs::path root;
    const MaterializedShuffleMode output_mode = shuffle_storage_mode();
    Socket root_lock;
    NetworkServer transport;
    UploadRegistrar upload_registrar;
    fs::path session_root;
    std::string session;
    std::string stable_worker_id, cluster_registration;
    std::string root_lock_identity;
    WorkerBootRecord boot_record{};
    struct PendingStatus { std::string registration; TaskStatusUpdate update; };
    std::map<std::string,PendingStatus> pending_status;
    using DefinitionCache=worker_detail::TaskMetadataCache<protobuf::CheckedTaskDefinition>;
    DefinitionCache definitions;
    worker_detail::TaskMetadataCache<std::string> replay_fragments{"LEMO_WORKER_REPLAY_CACHE_BYTES","LEMO_WORKER_REPLAY_CACHE_PER_QUERY_BYTES"};
    uint64_t next_observation_sequence = 0;
    std::function<void(const TaskStatusUpdate &)> task_status_callback;
    bool cluster_managed = false;
    uint64_t registration_sequence = 0, registration_request_sequence = 0;
    uint64_t cache_registration_epoch = 1;
    std::set<std::string> registration_cleanup_queries;
    std::unique_ptr<WorkerNode> node;
    std::atomic<bool> stopping{false};
    std::mutex mutex, cleanup_mutex;
    AsyncLogFile error_events;
    std::unique_ptr<worker_detail::ResultStore> results;
    std::condition_variable retained_changed;
    std::thread retained_reaper;
    const uint64_t input_staging_bytes = shuffle_staging_limit();
    ShuffleReadBudget read_budget{input_staging_bytes, 4};
    const bool local_shuffle_reads=local_shuffle_reads_enabled();
    std::unique_ptr<BroadcastInputCache> broadcast_cache;
    worker_detail::TaskMetadataCache<protobuf::CheckedBroadcastMetadata> broadcast_metadata{"LEMO_WORKER_BROADCAST_METADATA_CACHE_BYTES","LEMO_WORKER_BROADCAST_METADATA_CACHE_PER_QUERY_BYTES"};
    worker_detail::ShuffleMetadataCache shuffle_metadata_cache;
    std::shared_ptr<worker_detail::ShuffleInputStore> shuffle_inputs;
    std::condition_variable task_ready;
    std::unique_ptr<worker_detail::ResourceConfiguration> resources;
    worker_detail::TaskRuntime attempts;
    std::unique_ptr<worker_detail::ArtifactLifecycle> artifacts;
    std::unique_ptr<worker_detail::DiskCacheControl> disk_cache;
    std::chrono::steady_clock::time_point next_mark_cleanup{};
    struct PinnedResultSource final : worker_detail::ResultSource {
        Impl *owner;
        std::shared_ptr<AttemptReceipt> entry;
        std::unique_ptr<worker_detail::ArtifactLifecycle::MetadataRead> reading;
        PinnedResultSource(Impl *host,std::shared_ptr<AttemptReceipt> source,uint32_t index)
            : owner(host),entry(std::move(source)) {
            block=owner->artifacts->output_block_locked(entry->artifacts,index);
            log_context=entry->log_context;
            reading=owner->artifacts->read_metadata_locked(entry->artifacts,entry->identity.query_id);
        }
        void check_cancelled() const override {
            std::lock_guard<std::mutex> lock(owner->mutex);
            if(owner->stopping || entry->cancelled())throw Cancelled();
        }
        bool valid_locked() const override {
            const auto &host=*owner;
            const auto found=host.attempts.receipts_locked().find(remote_task_key(entry->identity));
            return !host.stopping && found!=host.attempts.receipts_locked().end() && found->second==entry &&
                entry->state()=="succeeded" && !entry->cancelled();
        }
    };
    // Called under the shared state lock. The returned pin leaves that lock
    // before destruction, including hash failure, duplicate hold and cancellation.
    std::unique_ptr<worker_detail::ResultSource> pin_result_source(const ResultManifest &manifest,uint32_t index) {
        const auto found=attempts.receipts_locked().find(remote_task_key(manifest.identity));
        if(found==attempts.receipts_locked().end() || found->second->state()!="succeeded" || found->second->cancelled() ||
            !found->second->artifacts || !found->second->artifacts->result_locked())
            throw NetworkError("result attempt unavailable");
        require(encode_result_manifest(*found->second->artifacts->result_locked())==encode_result_manifest(manifest),
            "result manifest identity conflict");
        auto source=std::make_unique<PinnedResultSource>(this,found->second,index);
        return source;
    }
    std::vector<std::thread> execution_threads;
    worker_detail::MemoryAdmission memory_admission{worker_detail::MemoryAdmission::environment_limit()};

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
        try {
            auto identity = worker_root_lock_identity(root,root_lock.fd,stable_worker_id);
            if (!identity.empty()) {
                boot_record = persist_worker_incarnation(root,identity,session);
                root_lock_identity = std::move(identity);
            }
        } catch (const std::exception &error) {
            capture_log([&] { log_stderr("worker","runtime","WARN","root_restart_proof_unavailable",error.what()); });
        }
        reap_runtime_sessions(root,"session-"+session);
        const auto input_memory = shuffle_memory_limit();
        shuffle_inputs=std::make_shared<worker_detail::ShuffleInputStore>(input_memory,session);
        session_root = root / ("session-" + session);
        fs::create_directories(session_root / "tasks");
        capture_log([&]{fs::create_directories(root/"logs");});
        error_events=AsyncLogFile(root/"logs"/"worker.log",0,[](LogMessage message) {
            emit_log(std::cerr,message->record().relabel("ERROR","diagnostic_write_failed"));
        },8*1024*1024);
        fs::create_directory(session_root / "results");
        const auto cache_bytes = lemo::get_environment("LEMO_WORKER_DISK_CACHE_BYTES");
        disk_cache = std::make_unique<worker_detail::DiskCacheControl>(session_root / "disk-cache",
            transport,cache_bytes ? integer(cache_bytes, INT64_MAX) : 1024ULL * 1024 * 1024);
        const auto broadcast_disk = broadcast_cache_limit();
        broadcast_cache = std::make_unique<BroadcastInputCache>(session_root / "broadcast", broadcast_disk, worker_context());
        if (lemo_query_trace_enabled()) capture_log([&] {
            LogRecord record("worker", "shuffle_io", "DEBUG", "shuffle_policy");
            record.context(worker_context())
                .field("worker_shuffle_storage_mode", output_mode == MaterializedShuffleMode::Direct ? "direct" : "consolidated")
                .field("worker_shuffle_local_read_enabled", local_shuffle_reads)
                .field("worker_shuffle_input_memory_bytes", input_memory)
                .field("worker_shuffle_input_staging_bytes", input_staging_bytes)
                .field("worker_broadcast_cache_bytes", broadcast_disk);
            emit_log(std::clog, std::move(record));
        });
        resources=std::make_unique<worker_detail::ResourceConfiguration>(root,mutex,task_ready,stopping,
            worker_detail::ResourceConfiguration::Hooks{
                [this] {return cluster_managed;},
                [this] {return attempts.active_locked().empty();},
                [this](const WorkerResourceConfig &config) {node->configure(config);},
                [this](uint32_t slots) {grow_threads(slots);}},
            [] {return WorkerNode::environment_configuration();});
        node=std::make_unique<WorkerNode>(session_root,resources->status_locked().effective);
        if (lemo_query_trace_enabled()) capture_log([&] {
            const auto &status = resources->status_locked();
            const auto &config = status.effective;
            LogRecord record("worker", "resources", "DEBUG", "worker_resource_policy");
            record.context(worker_context())
                .field("resource_revision", status.revision)
                .field("worker_resource_mode", config.mode)
                .field("worker_slots", config.slots)
                .field("worker_engine_threads", config.threads)
                .field("worker_engine_memory_bytes", config.memory_bytes)
                .field("worker_engine_process_partial_enabled", config.process_partial)
                .field("worker_engine_max_temp_bytes_configured", config.max_temp_bytes.has_value())
                .field("worker_process_memory_bytes", memory_admission.limit());
            if (config.max_temp_bytes) record.field("worker_engine_max_temp_bytes", *config.max_temp_bytes);
            emit_log(std::clog, std::move(record));
        });
        resources->initialize();
        artifacts=std::make_unique<worker_detail::ArtifactLifecycle>(session_root/"tasks",mutex,transport,
            [this](const std::string &key,const std::string &phase,const std::string &detail,const LogContext &context) {
                log_error(key,phase,detail,context);
            },
            [this](const std::string &query,std::unique_lock<std::mutex> &lock) {
                if(attempts.closing_queries_locked().count(query))retained_changed.notify_all();
            });
        results=std::make_unique<worker_detail::ResultStore>(session_root/"results",mutex,cleanup_mutex,stopping,transport,
            [this](const std::string &path,const ResultDescriptor &descriptor,uint64_t bytes,const std::string &digest) {
                return node->open_result(path,descriptor,bytes,digest);
            },
            [this](const std::string &key,const std::string &phase,const std::string &detail,const LogContext &context) {
                log_error(key,phase,detail,context,"artifact_key");
            },result_storage(result_root,session,[this] {return node->open_task();}));
        results->restore_archives(root/"retained-results",stable_worker_id,result_root);
        transport.add_service(this);
        transport.set_execution_counter([this]{std::lock_guard<std::mutex> lock(mutex);return attempts.total_executions_locked();});
        transport.set_artifact_drained_handler([this](const std::string &key) {
            std::unique_lock<std::mutex> lock(mutex);
            results->artifact_drained_locked(key,lock);
            if (attempts.closing_output_locked(key)) retained_changed.notify_all();
        });
    }

    // Query closure and task cancellation cover bounded transport races. Pending
    // cleanup retains its own owner independently of the mark's expiration.
    // Caller holds mutex. Active threads own their directories until unwind ends.
    void status_changed(const AttemptReceipt &entry) {
        const auto &registration=entry.registration;
        if(entry.registration_retired() || registration.empty() || (!cluster_registration.empty() && registration!=cluster_registration) ||
            attempts.closing_queries_locked().count(entry.identity.query_id))return;
        require(next_observation_sequence<UINT64_MAX,"task status sequence exhausted");
        pending_status[remote_task_key(entry.identity)]={registration,
            {++next_observation_sequence,entry.identity,entry.state(),entry.trace_parent}};
        if(task_status_callback)task_status_callback(pending_status.at(remote_task_key(entry.identity)).update);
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
    struct AttemptSummary {
        const char *last_phase = "input_preparation";
        uint64_t input_bindings = 0, output_rows = 0, output_bytes = 0, output_entries = 0;
        std::optional<uint64_t> duration_ns;
        bool output_known = false;
    };
    void log_error(const std::string &key, const std::string &phase, const std::string &detail,
        const LogContext &context, const char *key_field = "attempt_key",
        const std::optional<TaskFailure> &failure = {}, const AttemptSummary *summary = nullptr) noexcept {
        capture_log([&] {
            const auto *level = phase == "cleanup_completed" || phase == "result_cleanup_completed" ||
                phase == "cancelled" || phase == "succeeded" ||
                (phase.size()>=10 && phase.compare(phase.size()-10,10,"_recovered")==0) ? "INFO" : "ERROR";
            LogRecord record("worker", "worker_server", level, "attempt_diagnostic");
            record.context(context).field(key_field, key).field("phase", phase).field("message", detail);
            if(summary) {
                record.field("state",phase).field("last_phase",summary->last_phase);
                if(summary->duration_ns)record.field("duration_ns",*summary->duration_ns)
                    .field("input_bindings",summary->input_bindings);
                if(summary->output_known && phase=="succeeded")
                    record.field("output_rows",summary->output_rows).field("output_bytes",summary->output_bytes)
                        .field("output_entries",summary->output_entries);
            }
            if(failure) {
                record.field("failure_category",task_failure_category_name(failure->category));
                if(failure->input)record.field("failed_input",uint64_t(*failure->input));
                if(failure->engine) {
                    const auto &engine=*failure->engine;
                    record.field("engine",engine.engine).field("engine_version",engine.version)
                        .field("engine_phase",engine_error_phase_name(engine.phase));
                    if(engine.code)record.field("engine_error_code",uint64_t(*engine.code));
                }
            }
            error_events.append(std::move(record));
        });
    }

    // Called after the execution stack has unwound, or for a cancelled queue
    // item. File cleanup and replay receipts do not hold the computation alive.
    bool remove_attempt_files(const std::string &key, const std::shared_ptr<AttemptReceipt> &entry,
        bool whole_task, worker_detail::CleanupClaim &cleanup) {
        // Queued cancellation and execution exit release the slot in TaskRuntime.
        if (entry->execution) return false;
        if(entry->state()!="succeeded" && !entry->error_reported) {
            entry->error_reported=true;
            AttemptSummary summary;
            summary.last_phase = "queued";
            log_error(key,entry->state(),entry->detail(),*entry->log_context,"attempt_key",entry->failure,&summary);
        }
        return artifacts->remove_locked(key,entry->artifacts,whole_task,cleanup,*entry->log_context);
    }

    void reap_attempts(std::unique_lock<std::mutex> &lock) {
        std::vector<std::string> keys;
        for(const auto &item:attempts.receipts_locked())
            if(item.second->artifacts && !item.second->is_active() && item.second->artifacts->cleanup_pending_locked())keys.push_back(item.first);
        worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
        if(!cleanup)return;
        for(const auto &key:keys) {
            const auto found=attempts.receipts_locked().find(key);if(found==attempts.receipts_locked().end())continue;
            const auto entry=found->second;
            if(entry->is_active() || (entry->artifacts && entry->artifacts->has_readers_locked()))continue;
            const bool whole=entry->state()!="succeeded" || entry->cancelled() || entry->registration_retired() ||
                attempts.closing_queries_locked().count(entry->identity.query_id);
            if(whole && !artifacts->revoke_locked(key))continue;
            remove_attempt_files(key,entry,whole,cleanup);
        }
        if(broadcast_cache)cleanup.run([&] {return broadcast_cache->reap_failed();});
    }

    // The transport was revoked when selecting keys. Recheck ownership after
    // any unlocked deletion and drop the last receipt outside Worker state.
    bool forget_revoked_attempt(const std::string &key, worker_detail::CleanupClaim &cleanup) {
        const auto found = attempts.receipts_locked().find(key);
        if (found == attempts.receipts_locked().end()) return true;
        auto entry = found->second;
        if (entry->is_active() || (entry->artifacts && entry->artifacts->has_readers_locked())) return false;
        if (!remove_attempt_files(key, entry, true, cleanup)) return false;
        pending_status.erase(key);
        auto retired = attempts.forget_cleaned_locked(key);
        entry.reset();
        cleanup.run([&] { retired.reset(); return true; });
        return true;
    }

    // The cleanup claim serializes Broadcast destroy while registration
    // reconciliation fences new admissions. A successful release stays valid
    // for this pass only. A held lease or failed deletion still needs a retry.
    void reap_registration(std::unique_lock<std::mutex> &lock) {
        if (registration_cleanup_queries.empty()) return;
        worker_detail::CleanupClaim cleanup(lock, cleanup_mutex);
        if (!cleanup) return;
        const auto release_cache = [&](const std::string &query) {
            return cleanup.run([&] { return broadcast_cache->release_query(query); });
        };
        std::map<std::string, bool> cache_drained;
        for (const auto &query : registration_cleanup_queries) cache_drained.emplace(query, false);
        for (auto &[query, drained] : cache_drained) {
            if (!attempts.has_active_query_locked(query)) drained = release_cache(query);
        }
        std::vector<std::string> keys;
        for(const auto &item:attempts.receipts_locked())if(cluster_managed &&
            (item.second->registration_retired() || item.second->registration!=cluster_registration) &&
            !item.second->is_active() && (!item.second->artifacts || !item.second->artifacts->has_readers_locked()) && artifacts->revoke_locked(item.first))keys.push_back(item.first);
        for (const auto &key : keys) forget_revoked_attempt(key, cleanup);
        for (const auto &item : attempts.receipts_locked()) cache_drained.erase(item.second->identity.query_id);
        for (const auto &[query, drained] : cache_drained) {
            if (drained || release_cache(query)) registration_cleanup_queries.erase(query);
        }
    }

    bool reap_query(const std::string &query, std::unique_lock<std::mutex> &lock) {
        worker_detail::CleanupClaim cleanup(lock,cleanup_mutex);
        if(!cleanup)return false;
        const bool active = attempts.has_active_query_locked(query);
        // Retire cache ownership before erasing producer files. Consumer-held
        // leases still prevent deletion until their native readers exit.
        const bool cache_drained=!active && cleanup.run([&]{return broadcast_cache->release_query(query);});
        bool drained=true;
        std::vector<std::string> keys;
        attempts.for_each_query_receipt_locked(worker_detail::QueryLookup(query),
            [&](const std::string &key, const AttemptReceipt &entry) {
                if (entry.is_active() || !artifacts->revoke_locked(key) ||
                    (entry.artifacts && entry.artifacts->has_readers_locked())) drained = false;
                else keys.push_back(key);
            });
        for (const auto &key : keys)
            if (!forget_revoked_attempt(key, cleanup)) drained = false;
        const bool complete=drained && cache_drained && node->remote_results_drained(query);
        if(complete)attempts.query_cleaned_locked(query);
        return complete;
    }

    TaskReplayProof::Bytes share_replay_bytes(const std::string &registration,const std::string &query,
        const std::string &raw,bool quoted) {
        worker_detail::TaskMetadataCache<std::string>::Key key{registration,"canonical",query,
            fingerprint_bytes(raw).sha256,quoted?1u:0u};
        auto found=replay_fragments.find(key);
        // A digest is only an index. Even a colliding key must match all bytes;
        // otherwise the caller keeps the original complete-string path.
        if(found)return replay_matches(*found.base,raw,quoted)?found.base:nullptr;
        size_t size=raw.size();if(quoted)for(char ch:raw)size+=(ch=='"' || ch=='\\');
        auto loading=replay_fragments.begin(key,size+256);
        if(!loading)return {};
        auto bytes=std::make_shared<const std::string>(replay_bytes(raw,quoted));
        std::lock_guard<std::mutex> lock(mutex);
        if(stopping || attempts.query_closed_locked(query) ||
            (cluster_managed && (registration.empty() || registration!=cluster_registration || !registration_cleanup_queries.empty())))return {};
        return loading->publish(std::move(bytes)).base;
    }

    struct SubmissionTiming {
        using Clock = std::chrono::steady_clock;
        Clock::time_point previous;
        uint64_t validation_ns = 0, replay_ns = 0, admission_ns = 0;

        uint64_t lap() {
            const auto now = Clock::now();
            const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now - previous).count();
            previous = now;
            return static_cast<uint64_t>(ns);
        }
    };

    Response handle(Operation command, const Request &call, SubmissionTiming *timing = nullptr) {
        Response response;
        const auto reply = [&](uint8_t status, const std::string &text) {
            if (status == 2) throw NetworkError(text);
            if (status == 3) throw WorkerBusy(text);
            if (status) throw std::invalid_argument(text);
            response.state = text;
        };

        if (call.incarnation != session) throw RpcStatusError({grpc::StatusCode::FAILED_PRECONDITION,"worker incarnation changed"});
        const auto rest = call.identity.query_id.empty() ? std::string{} : remote_task_key(call.identity);
        if (command == Operation::ResultLease) {
            const auto &verb=call.lease_action;
            if(verb=="release_query")reply(0,results->release_query(call.query)?"released":"draining");
            else if(verb=="release")reply(0,results->release(call.key)?"released":"draining");
            else if(verb=="renew_query") {results->renew_query(call.query,call.lease_ms);reply(0,"renewed");}
            else if(verb=="renew") {results->renew(call.key,call.lease_ms);reply(0,"renewed");}
            else {
                require(call.lease_ms<=3600000,"result lease too long");
                require(call.lease_ms>=100,"result lease too short");
                require(verb=="hold","invalid result lease action");
                require(call.digest.size()==64 && call.digest.find_first_not_of("0123456789abcdef")==std::string::npos,
                    "invalid result digest");
                require(call.manifest.has_value(),"missing retained result manifest");
                reply(0,results->hold(*call.manifest,call.output,call.digest,call.lease_ms,
                    [this](const ResultManifest &manifest,uint32_t index) {return pin_result_source(manifest,index);}));
            }
            return response;
        }
        if (command == Operation::Inventory) {
            response.inventory = inventory_value(); return response;
        }
        if (command == Operation::Resources) {
            response.resources=call.config ? resources->update(call.revision,call.request_id,*call.config) : resources->snapshot();
            return response;
        }
        if (command == Operation::Capacity) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto running=attempts.running_locked();
            response.capacity={resources->slots_locked(),running,static_cast<uint32_t>(attempts.queued_locked())};
            return response;
        }
        if(command==Operation::BroadcastLifecycle) {
            remote_task_key({call.query,0,0,0});
            require(call.key.size()==64 && call.digest.size()==64 &&
                call.key.find_first_not_of("0123456789abcdef")==std::string::npos &&
                call.digest.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid broadcast identity");
            require(call.lease_action=="unpersist" || call.lease_action=="destroy","invalid broadcast lifecycle action");
            std::unique_lock<std::mutex> lock(mutex);
            if(attempts.query_marked_closed_locked(call.query)) {
                reply(0,attempts.closing_queries_locked().count(call.query)?"draining":"closed");return response;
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
            const worker_detail::QueryLookup query(call.query);
            std::unique_lock<std::mutex> lock(mutex);
            const bool closed=attempts.close_query_locked(query);

            results->cancel_publications_locked(query);
            task_ready.notify_all();
            retained_changed.notify_all();
            // The existing reaper owns physical cleanup. A lifecycle RPC must
            // not delete files or wait for readers/quotas to drain.
            lock.unlock();definitions.clear({},query.id);broadcast_metadata.clear({},query.id);replay_fragments.clear({},query.id);
            reply(0, closed ? "closed" : "draining"); return response;
        }
        if (command == Operation::Submit) {
            require(call.task.has_value(), "missing task");
            auto request = *call.task;
            // Share only this owned request's checked computation through
            // binding validation, canonical replay encoding and execution.
            const auto *fragment=task_native_fragment(request.spec);
            if(fragment && !request.spec.computation_base &&
                native_task_fragment_wire_size(*fragment).bytes<=16ULL*1024*1024) {
                auto base=make_task_computation_base(*fragment);
                request.spec.native_fragment.reset();
                request.spec.computation_base=std::move(base);
            }
            validate_task_spec(request.spec);
            worker_detail::use_native_table_writer(request.spec);
            require(request.broadcast_inputs.empty() || !request.broadcasts.empty(),
                "current Worker requires complete Broadcast object descriptors");
            require(!request.spec.output_ports.empty() && request.spec.output_ports.size()<=128, "task output port limit");
            if (timing) timing->validation_ns = timing->lap();
            TaskReplayShare sharing;
            if(replay_fragments.enabled())sharing=[&](const auto &bytes,bool quoted) {
                return share_replay_bytes(request.registration,request.spec.identity.query_id,bytes,quoted);
            };
            TaskReplayBody prepared;
            if(sharing && call.replay_metadata)prepared=[metadata=call.replay_metadata](const auto &task,
                size_t index,bool empty_counts,const auto &build) {
                return metadata->replay_body(task,index,empty_counts,build);
            };
            TaskReplayComputation computation;
            if(sharing && call.replay_definition)computation=[definition=call.replay_definition](const auto &task,const auto &build) {
                return definition->replay_computation(task,build);
            };
            auto canonical = make_task_replay(request,sharing,prepared,computation);
            if (timing) timing->replay_ns = timing->lap();
            const auto resident=worker_detail::MemoryAdmission::rss();
            {
                std::lock_guard<std::mutex> lock(mutex);
                const bool memory_ready=memory_admission.allow(resident,
                    resources->status_locked().effective.memory_bytes/8);
                // Notification only; migration runs outside this lock.
                if(!memory_ready)node->request_output_spill();
                const auto accepted=attempts.admit_locked(std::move(request),canonical,
                    {bool(stopping),cluster_managed,!registration_cleanup_queries.empty(),
                        resources->ready_locked() && memory_ready,
                        cluster_registration,resources->slots_locked(),resources->status_locked().revision},
                    [this](AttemptReceipt &entry,const RemoteTask &task) {
                        entry.trace_parent=current_rpc_trace_parent();
                        entry.log_context=std::make_shared<const LogContext>(attempt_context(task));
                    });
                if(accepted.inserted) {
                    status_changed(*accepted.entry);
                    task_ready.notify_one();retained_changed.notify_all();
                }
            }
            if (timing) timing->admission_ns = timing->lap();
            reply(0, "accepted");
            return response;
        }
        if (command == Operation::Cancel) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto cancelled=attempts.cancel_locked(rest);
            if(cancelled.queued) {
                status_changed(*attempts.receipts_locked().at(rest));
                retained_changed.notify_all();task_ready.notify_all();
            }
            reply(0,cancelled.state);return response;
        }

        if (command == Operation::OutputMetadata || command == Operation::FetchResult) {
            try {
                const bool combined=command==Operation::FetchResult;
                require(combined || call.manifest.has_value(),"missing expected output");
                const auto key=combined?rest:remote_task_key(call.manifest->identity);
                std::shared_ptr<AttemptReceipt> entry;
                worker_detail::ArtifactLifecycle::Record artifact;
                std::unique_ptr<worker_detail::ArtifactLifecycle::MetadataRead> reading;
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto found=attempts.receipts_locked().find(key);
                    require(!stopping && found!=attempts.receipts_locked().end() && !found->second->cancelled() &&
                        !found->second->registration_retired() && found->second->state()=="succeeded" &&
                        found->second->artifacts && found->second->artifacts->result_locked(),"output attempt unavailable");
                    entry=found->second;artifact=entry->artifacts;
                    const auto &expected=*artifact->result_locked();
                    if(!combined)require(encode_result_manifest(expected)==encode_result_manifest(*call.manifest),"output attempt unavailable");
                    reading=artifacts->read_metadata_locked(artifact,entry->identity.query_id);
                }
                const auto &expected=reading->manifest();
                const auto check=[&] {
                    if(call.check_cancelled)call.check_cancelled();
                    std::lock_guard<std::mutex> lock(mutex);
                    if(stopping || entry->cancelled() || entry->registration_retired())throw Cancelled();
                };
                check();
                // Conservative envelope bound; no new indirect-result store.
                // Even when separate legacy replies fit, their combination may not.
                if(combined) {
                    response.result_metadata=worker_detail::task_result_header(expected);
                    if(response.result_metadata->use_legacy())return response;
                }
                response.hashes=artifacts->output_hashes(*reading,expected,check);
                check();
                if(combined)for(const auto &digest:response.hashes)response.result_metadata->add_sha256(digest);
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto found=attempts.receipts_locked().find(key);
                    require(!stopping && found!=attempts.receipts_locked().end() && found->second==entry &&
                        entry->artifacts==artifact && entry->state()=="succeeded" && !entry->cancelled() &&
                        !entry->registration_retired(),"output attempt retired");
                    if(combined) {
                        require(next_observation_sequence<UINT64_MAX,"Worker observation sequence exhausted");
                        response.result_metadata->set_observation_sequence(++next_observation_sequence);
                    }
                }
            } catch(const std::exception &error){reply(2,error.what());}
            return response;
        }
        if (command == Operation::Status) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = attempts.receipts_locked().find(rest);
            if (found == attempts.receipts_locked().end()) throw RpcStatusError({grpc::StatusCode::NOT_FOUND,"unknown task attempt"});
            const auto &entry = *found->second;
            require(next_observation_sequence<UINT64_MAX,"Worker observation sequence exhausted");
            response.status = {entry.state(), entry.executions(), entry.failure, entry.artifacts ? entry.artifacts->result_locked() : std::optional<ResultManifest>{}, entry.cancellation_reason,
                ++next_observation_sequence};
            return response;
        }
        throw std::runtime_error("unknown RPC command");
    }

    grpc::ServerUnaryReactor *ArchiveResult(grpc::CallbackServerContext *context,
        const wire::ArchiveResultRequest *request,wire::ArchiveResultReply *response) override {
        return transport.dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024 && request->incarnation()==session,"invalid archive identity/incarnation");
            *response->mutable_record()=results->archive(request->key(),request->expires_at_ms(),request->discard());
            retained_changed.notify_all();
        },RpcDispatch::Lifecycle);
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
            try {
                cursor=results->reader(request->key(),request->cursor_id(),descriptor,
                    request->descriptor_().SerializeAsString(),request->sequence());
            } catch(const worker_detail::ResultLeaseUnavailable &error) {
                throw RpcStatusError({grpc::StatusCode::NOT_FOUND,error.what()});
            }
            if(!cursor) {
                response->set_sequence(request->sequence());response->mutable_error()->set_sqlstate("54000");
                response->mutable_error()->set_message("Worker result reader capacity exhausted");return;
            }
            response->set_sequence(request->sequence());
            try {*response->mutable_batch()=*cursor->fetch_batch_shared(request->sequence());}
            catch(const ResultFetchError &e) {response->mutable_error()->set_sqlstate(e.sqlstate);response->mutable_error()->set_message(e.what());}
            catch(const Cancelled &e) {response->mutable_error()->set_sqlstate("57014");response->mutable_error()->set_message(e.what());}
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CloseResult(grpc::CallbackServerContext *context,
        const wire::CloseWorkerResultRequest *request,wire::Ack *response) override {
        return transport.dispatch(context,[this,request,response] {
            require(request->incarnation()==session && valid_key(request->key()) && valid_key(request->cursor_id()),"invalid result close identity");
            results->close_reader(request->key(),request->cursor_id());
            response->set_state("closed");
        },RpcDispatch::Lifecycle);
    }

    grpc::ServerUnaryReactor *SubmitDefinitionTask(grpc::CallbackServerContext *context,
        const wire::DefinitionTaskRequest *request,wire::DefinitionTaskResponse *response) override {
        const auto received = SubmissionTiming::Clock::now();
        return transport.dispatch(context,[this,request,response,received] {
            const bool trace = lemo_query_trace_enabled();
            SubmissionTiming timing{received};
            const auto queue_ns = trace ? timing.lap() : 0;
            require(request->ByteSizeLong()<=transport_detail::metadata_limit,"definition request too large");
            require(valid_key(request->owner()) && request->definition_id().size()==64 &&
                request->definition_id().find_first_not_of("0123456789abcdef")==std::string::npos,"invalid definition identity");
            require(!request->binding().spec().has_native_fragment(),"ambiguous definition binding");
            const auto identity=protobuf::from_wire(request->binding().spec().identity());
            const auto registration=request->binding().registration();
            const auto fence=[&] {
                if(request->incarnation()!=session)throw RpcStatusError({grpc::StatusCode::FAILED_PRECONDITION,"worker incarnation changed"});
                if(stopping)throw NetworkError("Worker stopping");
                if(!cluster_managed || cluster_registration.empty())throw WorkerBusy("worker registration pending");
                if(registration_cleanup_queries.size())throw WorkerBusy("worker registration reconciling");
                if(registration!=cluster_registration)throw NetworkError("cluster registration changed");
                require(!attempts.query_closed_locked(identity.query_id),"query is closed");
            };
            {std::lock_guard<std::mutex> lock(mutex);fence();}
            require(request->metadata_id().empty() || (request->metadata_id().size()==64 &&
                request->metadata_id().find_first_not_of("0123456789abcdef")==std::string::npos),"invalid metadata identity");
            require(!request->has_metadata() || !request->metadata_id().empty(),"metadata without identity");
            if(request->has_metadata())require(protobuf::broadcast_metadata_id(request->metadata())==request->metadata_id(),"metadata fingerprint differs");
            DefinitionCache::Key key{registration, request->owner(), identity.query_id,
                request->definition_id(), identity.stage_id};
            const auto envelope_ns = trace ? timing.lap() : 0;
            auto lease=definitions.find(key);
            const bool hit = bool(lease.base);
            const auto lookup_ns = trace ? timing.lap() : 0;
            uint64_t fingerprint_ns = 0;
            std::unique_ptr<DefinitionCache::Loading> loading;
            std::shared_ptr<const TaskComputationBase> computation;
            if(request->has_definition()) {
                require(protobuf::definition_id(request->definition())==request->definition_id(),"definition fingerprint differs");
                if (trace) fingerprint_ns = timing.lap();
                if(lease.base)require(lease.base->matches(request->definition()),"definition identity content conflict");
                else {
                    const auto charge=request->definition().ByteSizeLong()*128+65536;
                    loading=definitions.begin(key,charge);
                    if(loading) {
                        lease.base=protobuf::make_checked_task_definition(request->definition(),identity,registration);
                        computation=lease.base->computation();
                        if(lease.base->bytes()>charge) {loading.reset();lease.base.reset();}
                    } else computation=protobuf::definition_from_wire(request->definition());
                }
            } else if(!lease.base) {
                response->set_missing(true);response->set_definition_id(request->definition_id());response->set_metadata_id(request->metadata_id());return;
            }
            if(lease.base)computation=std::shared_ptr<const TaskComputationBase>(lease.base,lease.base->computation().get());
            const auto definition_ns = trace ? timing.lap() : 0;
            using MetadataCache=worker_detail::TaskMetadataCache<protobuf::CheckedBroadcastMetadata>;
            MetadataCache::Key metadata_key{registration,request->owner(),identity.query_id,request->metadata_id(),identity.stage_id};
            MetadataCache::Lease metadata_lease;
            std::unique_ptr<MetadataCache::Loading> metadata_loading;
            RemoteTask task;
            if(!request->metadata_id().empty()) {
                metadata_lease=broadcast_metadata.find(metadata_key);
                if(request->has_metadata()) {
                    if(metadata_lease.base) {
                        require(metadata_lease.base->matches(request->metadata()),"metadata identity content conflict");
                    } else {
                        const auto charge=request->metadata().ByteSizeLong()*128+65536;
                        metadata_loading=broadcast_metadata.begin(metadata_key,charge);
                        if(metadata_loading) {
                            metadata_lease.base=protobuf::make_checked_broadcast_metadata(
                                request->metadata(),request->binding(),computation);
                            // Retain the original conservative charge and limits;
                            // an unexpectedly larger native representation cannot
                            // narrow the complete request's legal domain.
                            if(metadata_lease.base->bytes()>charge)metadata_loading.reset();
                        }
                    }
                }else if(!metadata_lease.base) {
                    response->set_missing(true);response->set_definition_id(request->definition_id());response->set_metadata_id(request->metadata_id());return;
                }
                if(metadata_lease.base) {
                    task=protobuf::checked_broadcast_binding_from_wire(request->binding(),computation,*metadata_lease.base);
                } else {
                    // A concurrent loader or quota refusal never makes a
                    // control RPC wait. Inline requests keep the complete path.
                    auto binding=request->binding();
                    protobuf::restore_broadcast_metadata(binding,request->metadata());
                    task=make_remote_task_snapshot(protobuf::definition_binding_from_wire(binding,computation));
                }
            } else task=protobuf::definition_binding_from_wire(request->binding(),computation);
            for(size_t i=0;i<task.files.size();++i)
                require(task.files[i].origin!=InputOrigin::ExchangeOutput || task.input_sha256.count(static_cast<uint32_t>(i)),"selected Exchange input lacks digest");
            const auto binding_ns = trace ? timing.lap() : 0;
            // Only a fully checked immutable native description may be published.
            {std::lock_guard<std::mutex> lock(mutex);fence();
                if(metadata_loading) {auto published=metadata_loading->publish(metadata_lease.base);if(published)metadata_lease=std::move(published);}
                if(loading) {
                    auto published=loading->publish(lease.base);
                    if(published){lease=std::move(published);
                        task.spec.computation_base=std::shared_ptr<const TaskComputationBase>(lease.base,lease.base->computation().get());}
                    else task.spec.computation_base=lease.base->computation();
                }
            }
            Request call;call.incarnation=request->incarnation();call.task=std::move(task);
            call.replay_metadata=metadata_lease.base;call.replay_definition=lease.base;
            const auto publish_ns = trace ? timing.lap() : 0;
            handle(Operation::Submit, call, trace ? &timing : nullptr);
            response->set_definition_id(request->definition_id());response->set_resident(bool(definitions.find(key).base));
            response->set_metadata_id(request->metadata_id());response->set_metadata_resident(bool(broadcast_metadata.find(metadata_key).base));
            if (trace) capture_log([&] {
                const auto response_ns = timing.lap();
                LogRecord record("worker", "admission", "DEBUG", "submit_definition_timing");
                record.context(attempt_context(*call.task)).field("submission_trace", current_rpc_trace_parent())
                    .field("inline", request->has_definition()).field("cache_hit", hit)
                    .field("request_bytes", request->ByteSizeLong()).field("queue_ns", queue_ns)
                    .field("envelope_ns", envelope_ns).field("lookup_ns", lookup_ns)
                    .field("fingerprint_ns", fingerprint_ns).field("definition_ns", definition_ns)
                    .field("binding_ns", binding_ns).field("publish_ns", publish_ns)
                    .field("validation_ns", timing.validation_ns).field("replay_ns", timing.replay_ns)
                    .field("admission_ns", timing.admission_ns).field("response_ns", response_ns);
                emit_log(std::cout, std::move(record));
            });
            if(!request->metadata_id().empty() && trace)capture_log([&] {
                LogRecord record("worker","admission","DEBUG","broadcast_metadata_submission");
                record.context(attempt_context(*call.task)).field("metadata_id",request->metadata_id())
                    .field("inline",request->has_metadata()).field("resident",response->metadata_resident());
                emit_log(std::clog,std::move(record));
            });
        },RpcDispatch::Control);
    }

    grpc::ServerUnaryReactor *SubmitTask(grpc::CallbackServerContext *context,
        const wire::SubmitTaskRequest *request, wire::Ack *response) override {
        const auto received=std::chrono::steady_clock::now();
        return transport.dispatch(context, [this,request,response,received] {
            const auto started=std::chrono::steady_clock::now();
            Request call;
            call.incarnation=request->incarnation();
            call.task=protobuf::from_wire(request->task());
            for(size_t i=0;i<call.task->files.size();++i)
                require(call.task->files[i].origin!=InputOrigin::ExchangeOutput || call.task->input_sha256.count(static_cast<uint32_t>(i)),"selected Exchange input lacks digest");
            const auto decoded=std::chrono::steady_clock::now();
            const auto value=handle(Operation::Submit,call);
            const auto handled=std::chrono::steady_clock::now();
            if(lemo_query_trace_enabled())capture_log([&] {
                const auto ns=[](auto end,auto begin) {return static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(end-begin).count());};
                LogRecord record("worker","admission","DEBUG","submit_task_timing");
                record.context(attempt_context(*call.task)).field("submission_trace",current_rpc_trace_parent())
                    .field("queue_ns",ns(started,received)).field("decode_ns",ns(decoded,started))
                    .field("handle_ns",ns(handled,decoded)).field("request_bytes",request->ByteSizeLong());
                emit_log(std::cout,std::move(record));
            });
            response->set_state(value.state);
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *TaskStatus(grpc::CallbackServerContext *context,
        const wire::TaskRequest *request, wire::RemoteStatus *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.identity=protobuf::from_wire(request->identity());
            const auto value=handle(Operation::Status,call);
            *response=protobuf::to_wire(value.status);
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CancelTask(grpc::CallbackServerContext *context,
        const wire::TaskRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.identity=protobuf::from_wire(request->identity());
            const auto value=handle(Operation::Cancel,call);
            response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    std::optional<std::pair<std::string,uint64_t>> cache_registration() {
        std::lock_guard<std::mutex> lock(mutex);
        if (stopping || (cluster_managed && cluster_registration.empty())) return {};
        return std::make_pair(cluster_registration,cache_registration_epoch);
    }
    grpc::ServerUnaryReactor *ControlCache(grpc::CallbackServerContext *context,
        const wire::CacheControlRequest *request, wire::CacheControlReply *response) override {
        return transport.dispatch(context,[this,request,response] {
            require(request->ByteSizeLong() <= 4096 && request->incarnation()==session,
                "invalid cache request or Worker incarnation");
            CacheControlRequest call{};
            switch (request->action()) {
            case wire::CacheControlRequest::REGISTER: call.action=CacheControlAction::Register;break;
            case wire::CacheControlRequest::PUBLISH: call.action=CacheControlAction::Publish;break;
            case wire::CacheControlRequest::INVALIDATE: call.action=CacheControlAction::Invalidate;break;
            case wire::CacheControlRequest::RELEASE: call.action=CacheControlAction::Release;break;
            default: throw std::invalid_argument("invalid cache action");
            }
            call.registration=request->registration();
            call.cache_id=request->cache_id();
            call.registration_epoch=request->registration_epoch();
            call.partition_version=request->partition_version();
            call.partition=request->partition();
            call.partition_count=request->partition_count();
            call.bytes=request->bytes();
            if (request->has_attempt()) call.attempt=protobuf::from_wire(request->attempt());
            call.output_port=request->output_port();
            call.output_partition=request->output_partition();
            call.sha256=request->sha256();
            call.terminal_rejection=request->terminal_rejection();
            if (call.action==CacheControlAction::Publish || call.action==CacheControlAction::Invalidate)
                (void)remote_task_key(call.attempt);
            const auto current=[&] {
                return !stopping && cluster_registration==call.registration && cache_registration_epoch==call.registration_epoch &&
                    (!cluster_managed || !call.registration.empty());
            };
            const auto find_attempt=[&]() -> std::shared_ptr<AttemptReceipt> {
                const auto found=attempts.receipts_locked().find(remote_task_key(call.attempt));
                if (!current() || found==attempts.receipts_locked().end() || found->second->state()!="succeeded" ||
                    found->second->cancelled() || found->second->registration_retired() ||
                    found->second->registration!=call.registration) return {};
                return found->second;
            };
            const auto reply=disk_cache->apply(call,[this] {return cache_registration();},
                [&]() -> std::unique_ptr<worker_detail::ArtifactLifecycle::CacheSource> {
                    std::lock_guard<std::mutex> lock(mutex);
                    const auto attempt=find_attempt();
                    if (!attempt) return {};
                    return artifacts->pin_cache_source_locked(attempt->artifacts,call.attempt,call.output_port,
                        call.output_partition,{call.bytes,call.sha256});
                },[&](const ArtifactPublication &artifact) {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (!find_attempt()) return false;
                    transport.publish_segments({artifact});
                    return true;
                });
            response->set_state(reply.state);
            response->set_artifact_key(reply.artifact_key);
            response->set_registration_epoch(reply.registration_epoch);
        },request->action()==wire::CacheControlRequest::PUBLISH ? RpcDispatch::Control : RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *BroadcastLifecycle(grpc::CallbackServerContext *context,
        const wire::BroadcastLifecycleRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;call.incarnation=request->incarnation();call.query=request->query_id();
            call.key=request->id();call.digest=request->version();call.lease_action=request->destroy()?"destroy":"unpersist";
            const auto value=handle(Operation::BroadcastLifecycle,call);response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,
        const wire::QueryRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.query=request->query_id();
            const auto value=handle(Operation::CloseQuery,call);
            response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *Capacity(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerCapacity *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();

            const auto value=handle(Operation::Capacity,call);
            *response=protobuf::to_wire(value.capacity);
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerInventory *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();

            const auto value=handle(Operation::Inventory,call);
            *response=protobuf::to_wire(value.inventory);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *Resources(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerResourceStatus *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();

            const auto value=handle(Operation::Resources,call);
            *response=protobuf::to_wire(value.resources);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *ConfigureResources(grpc::CallbackServerContext *context,
        const wire::ConfigureResourcesRequest *request, wire::WorkerResourceStatus *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.revision=request->expected_revision(); call.request_id=request->request_id(); call.config=protobuf::from_wire(request->config());
            const auto value=handle(Operation::Resources,call);
            *response=protobuf::to_wire(value.resources);
        },RpcDispatch::Control);
    }

    grpc::ServerUnaryReactor *FetchTaskResult(grpc::CallbackServerContext *context,
        const wire::TaskRequest *request,wire::TaskResultMetadata *response) override {
        return transport.dispatch(context,[this,context,request,response] {
            Request call;call.incarnation=request->incarnation();call.identity=protobuf::from_wire(request->identity());
            call.check_cancelled=[context]{if(context->IsCancelled())throw Cancelled();};
            auto value=handle(Operation::FetchResult,call);
            response->Swap(&*value.result_metadata);
            require(response->ByteSizeLong()<=transport_detail::metadata_limit,"task result metadata exceeds message limit");
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *OutputMetadata(grpc::CallbackServerContext *context,
        const wire::OutputMetadataRequest *request, wire::OutputMetadataResponse *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.manifest=protobuf::from_wire(request->result());
            const auto value=handle(Operation::OutputMetadata,call);
            for (const auto &hash:value.hashes)response->add_sha256(hash);
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *RetainResult(grpc::CallbackServerContext *context,
        const wire::RetainResultRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="hold"; call.manifest=protobuf::from_wire(request->result()); call.output=request->output(); call.digest=request->sha256(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *RenewResult(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="renew"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *ReleaseResult(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="release"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *RenewResults(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="renew_query"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *ReleaseResults(grpc::CallbackServerContext *context,
        const wire::ResultLeaseRequest *request, wire::Ack *response) override {
        return transport.dispatch(context, [this,request,response] {
            Request call;
            call.incarnation=request->incarnation();
            call.lease_action="release_query"; call.key=request->key(); call.query=request->query_id(); call.lease_ms=request->lease_ms();
            const auto value=handle(Operation::ResultLease,call);
            response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }

    void execute(const std::shared_ptr<AttemptReceipt> &entry, AttemptSummary &summary, TaskExecutionErrors &context_errors) {
        RpcTraceContext trace_context(entry->trace_parent);
        const auto check_cancel = CancellationContext([this,entry] {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled() || stopping) throw Cancelled();
        }).with(entry->cancellation_token());
        const auto key = remote_task_key(entry->identity);
        // The native Context observes the canonical Attempt; it owns no
        // scheduling, cancellation, metrics or publication authority.
        const auto token = entry->cancellation_token();
        auto context = std::make_shared<TaskContextImpl>(
            NativeExecutionIdentity{entry->identity.query_id, entry->identity.stage_id,
                entry->identity.task_id, entry->identity.attempt_id},
            NativeCancellationView{[token] { return token.cancelled(); },
                [token] { if (token.cancelled()) throw Cancelled(); }});
        TaskContextScope context_scope(context);
        TaskSpec publication_spec;
        ResultManifest publication_result;
        std::vector<MaterializedShuffleBlock> publication_blocks;
        // Artifact cleanup belongs to execution exit, after service publication;
        // body/listener completion only finishes computation and selected inputs.
        std::unique_ptr<worker_detail::ArtifactLifecycle::InputCleanup> input_cleanup;
        context->run_task_with_listeners([&] {
            check_cancel();
            const auto folder = session_root / "tasks" / key;
            fs::create_directories(folder);
            auto spec = entry->execution->request.spec;
            spec.output_directory = folder / "output";
            std::set<uint32_t> cached_inputs;
            std::vector<BroadcastInputLease> broadcast_leases;
            auto runtime_inputs=std::make_shared<worker_detail::ShuffleTaskInputs>(shuffle_inputs);
            std::vector<ShuffleReadRequest> memory_reads, reads;
            const std::weak_ptr<worker_detail::ShuffleTaskInputs> weak_inputs=runtime_inputs;
            const auto check_input=[weak_inputs] {
                const auto inputs=weak_inputs.lock();if(!inputs)throw Cancelled();inputs->check_stopped();
            };
            using SharedRoute = std::pair<uint32_t,ShuffleBlockIdentity>;
            auto shared_routes = std::make_shared<std::map<uint32_t,SharedRoute>>();
            std::deque<ShuffleReadRequest> remote_shared;
            std::map<uint32_t,std::vector<uint64_t>> parquet_parts;
            uint64_t physical_input=spec.inputs.size(),resolved_blocks=0;
            for (const auto &read : entry->execution->request.shuffle_reads) {
                std::vector<uint32_t> collection;
                std::vector<ShuffleBlockMetadata> blocks;
                const uint64_t total=uint64_t(read.map_end-read.map_begin)*(read.bucket_end-read.bucket_begin);
                require(total<=1000000-resolved_blocks,"shared Shuffle logical block budget exceeded");
                resolved_blocks+=total;
                for (uint64_t offset=0;offset<total;) {
                    check_cancel();
                    const auto page=shuffle_metadata_cache.get({spec.identity.query_id,read,offset,128},check_cancel);
                    for (const auto &block : page->blocks) {
                        if (block.empty) {require(block.sha256==empty_sha256(),"invalid shared empty-block proof");continue;}
                        blocks.push_back(block);
                    }
                    offset+=page->blocks.size();
                }
                // Reuse the existing atomic Broadcast object cache at the receiver.
                // This is a runtime payload view, never a TaskSpec or wire expansion.
                RemoteTask cache_request;cache_request.spec.identity=spec.identity;
                BroadcastObject object;object.id=fingerprint_bytes(read.snapshot+" "+std::to_string(read.map_begin)+" "+
                    std::to_string(read.map_end)+" "+std::to_string(read.bucket_begin)+" "+std::to_string(read.bucket_end)).sha256;
                if(read.broadcast)for(size_t i=0;i<blocks.size();++i) {
                    const auto &block=blocks[i];cache_request.files.push_back(block.file);cache_request.input_sha256.emplace(i,block.sha256);
                    cache_request.input_checks.emplace(i,ShuffleOutputCheck{read.tracker,block.identity});
                    object.blocks.push_back({static_cast<uint32_t>(i),block.identity.producer,block.identity.incarnation,block.identity.port,block.identity.bucket});
                }
                std::optional<BroadcastObjectLease> cached;
                if(read.broadcast && !blocks.empty()) {
                    object.version=broadcast_version(cache_request,object);
                    try {cached=broadcast_cache->acquire(cache_request,object,read_budget,shuffle_inputs,check_cancel,*entry->log_context,
                        [this](const auto &request,const auto &check) {return local_shuffle_reads?borrow_local_shuffle_input(transport,request,check,shuffle_inputs):nullptr;});}
                    catch(const ShuffleFetchFailure &error) {throw SharedFetchFailure(read.input,blocks.at(error.input).identity,error.what());}
                }
                for(size_t ordinal=0;ordinal<blocks.size();++ordinal) {
                    check_cancel();const auto &block=blocks[ordinal];
                    require(physical_input<UINT32_MAX,"shared physical input identity exhausted");
                    const auto index=static_cast<uint32_t>(physical_input++);
                    shared_routes->emplace(index,SharedRoute{read.input,block.identity});collection.push_back(index);
                    if (block.file.format == ShuffleFormat::DuckDB) {
                        require(block.file.parquet_parts.empty(), "native Shuffle cannot have Parquet parts");
                        runtime_inputs->native_files.insert(index);
                    }
                    if (!block.file.parquet_parts.empty()) parquet_parts.emplace(index,block.file.parquet_parts);
                    ShuffleReadRequest request{index,block.file,folder/"inputs"/(std::to_string(index)+".parquet"),block.sha256};
                    request.output_check = ShuffleOutputCheck{read.tracker,block.identity};
                    std::shared_ptr<worker_detail::ShuffleInputBlock> borrowed;
                    if(cached) {
                        auto &lease=cached->blocks.at(ordinal);const auto backing=lease.local?lease.local:lease.memory;
                        borrowed=backing?std::make_shared<worker_detail::ShuffleInputBlock>(*backing):std::make_shared<worker_detail::ShuffleInputBlock>();
                        if(!backing){borrowed->bytes=block.file.bytes;borrowed->local.file=lease.path;borrowed->local.bytes=block.file.bytes;}
                        borrowed->memory_lease=lease.hold;broadcast_leases.push_back(lease);
                    } else if (local_shuffle_reads) {
                        try {
                            borrowed = borrow_local_shuffle_input(transport, request, check_cancel, shuffle_inputs);
                        } catch (const ShuffleFetchFailure &error) {
                            throw SharedFetchFailure(read.input, block.identity, error.what());
                        }
                    }
                    if(borrowed) {
                        borrowed->check_cancelled=check_input;
                        borrowed->read_failed=[weak_inputs,route=SharedRoute{read.input,block.identity}](const std::string &message) {
                            if(auto inputs=weak_inputs.lock())inputs->record_failure(route.first,message,route.second);
                        };
                        runtime_inputs->add(index,borrowed);
                    } else if (!read.broadcast && block.file.bytes && block.file.owner.str() != transport.endpoint().str()) {
                        remote_shared.push_back(std::move(request));
                    } else reads.push_back(std::move(request));
                }
                runtime_inputs->collection(read.input,std::move(collection));
            }
            // Task-private physical identity includes fallback and digest. Logical
            // ports, ranges and multiplicity remain in the original TaskSpec.
            using PhysicalKey=std::tuple<std::string,std::string,uint64_t,std::string,std::string,std::string>;
            std::map<PhysicalKey,uint32_t> physical_inputs;
            std::map<uint32_t,uint32_t> aliases;
            for(uint32_t i=0;i<entry->execution->request.files.size();++i) {
                const auto &input=spec.inputs[i];const auto &source=entry->execution->request.files[i];
                if(input.empty || !input.uri.empty() || source.origin!=InputOrigin::ExchangeOutput ||
                    entry->execution->request.broadcast_inputs.count(i))continue;
                const auto digest=entry->execution->request.input_sha256.at(i);
                PhysicalKey key{source.owner.str(),source.key,source.bytes,source.fallback.str(),source.fallback_key,digest};
                const auto inserted=physical_inputs.emplace(std::move(key),i);
                if(!inserted.second){aliases.emplace(i,inserted.first->second);cached_inputs.insert(i);}
            }
            for(size_t i=0;i<entry->execution->request.files.size();++i) {
                check_cancel();
                const auto index=static_cast<uint32_t>(i);if(aliases.count(index))continue;const auto &input=spec.inputs[i];
                const auto &source=entry->execution->request.files[i];
                if(!input.uri.empty() || input.empty || source.origin!=InputOrigin::ExchangeOutput ||
                    entry->execution->request.broadcast_inputs.count(index))continue;
                const auto digest=entry->execution->request.input_sha256.find(index);
                require(digest!=entry->execution->request.input_sha256.end(),"selected Shuffle input lacks digest");
                if(local_shuffle_reads && source.owner.str()==transport.endpoint().str()) {
                    auto block=borrow_local_shuffle_input(transport,{index,source,{},digest->second},check_cancel, shuffle_inputs);
                    if(block) {
                        block->check_cancelled=check_input;
                        block->read_failed=[weak_inputs,index](const std::string &message) {
                            if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                        };
                        runtime_inputs->add(index,block);cached_inputs.insert(index);continue;
                    }
                } else if(source.owner.str()!=transport.endpoint().str()) {
                    auto block=shuffle_inputs->allocate(source.bytes);if(!block)continue;
                    block->check_cancelled=check_input;
                    block->read_failed=[weak_inputs,index](const std::string &message) {
                        if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                    };
                    runtime_inputs->add(index,block);
                    memory_reads.push_back({index, source, {}, digest->second, std::move(block)});
                    cached_inputs.insert(index);
                }
            }

            // These buffers already own their Worker memory reservation. Their
            // fetches can overlap object preparation without acquiring disk quota.
            for (auto &read : memory_reads)
                if (const auto found = entry->execution->request.input_checks.find(read.input); found != entry->execution->request.input_checks.end())
                    read.output_check = found->second;
            // Keep existing concrete input reservations. A shared physical index
            // is outside request.files, so retain its resolved source and check.
            while (!remote_shared.empty()) {
                check_cancel();
                auto request = std::move(remote_shared.front());
                remote_shared.pop_front();
                auto block = shuffle_inputs->allocate(request.source.bytes);
                if (!block) {
                    reads.push_back(std::move(request));
                    continue;
                }
                const auto index = request.input;
                block->check_cancelled = check_input;
                block->read_failed = [weak_inputs, route = shared_routes->at(index)](const std::string &message) {
                    if (auto inputs = weak_inputs.lock()) inputs->record_failure(route.first, message, route.second);
                };
                runtime_inputs->add(index, block);
                request.destination.clear();
                request.memory = std::move(block);
                memory_reads.push_back(std::move(request));
            }
            std::vector<uint32_t> memory_inputs;
            memory_inputs.reserve(memory_reads.size());
            for (const auto &read : memory_reads) memory_inputs.push_back(read.input);
            auto memory_prefetch=std::make_shared<ShufflePrefetch>(std::move(memory_reads),read_budget,check_cancel);
            for (const auto index : memory_inputs) {
                runtime_inputs->block(index)->await_ready = [weak = std::weak_ptr<ShufflePrefetch>(memory_prefetch), index] {
                    auto fetch = weak.lock();
                    if (!fetch) throw Cancelled();
                    fetch->wait(index);
                };
            }
            {
                auto objects=broadcast_cache->acquire_many(entry->execution->request,read_budget,shuffle_inputs,check_cancel,*entry->log_context,
                    [this](const auto &request,const auto &check) {
                        return local_shuffle_reads?borrow_local_shuffle_input(transport,request,check, shuffle_inputs):nullptr;
                    });
                for(size_t object_index=0;object_index<objects.size();++object_index) {
                    const auto &object=entry->execution->request.broadcasts[object_index];auto &lease=objects[object_index];
                    if(!lease)continue;
                    for(size_t i=0;i<object.blocks.size();++i) {
                        const auto index=object.blocks[i].input;auto &block=lease->blocks[i];
                        if(block.memory || block.local) {
                            const auto &backing=block.local?block.local:block.memory;
                            // Per-task routing/cancellation must never mutate the
                            // shared payload's callbacks or buffer ownership.
                            auto input=std::make_shared<worker_detail::ShuffleInputBlock>();
                            input->physical_identity=backing->physical_identity;
                            input->bytes=backing->bytes;input->memory=backing->memory;input->local=backing->local;
                            input->read_at=backing->read_at;
                            input->snapshot=backing->snapshot;
                            input->memory_lease=block.hold;input->check_cancelled=check_input;
                            input->read_failed=[weak_inputs,index](const std::string &message) {
                                if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                            };
                            runtime_inputs->add(index,std::move(input));
                        } else {
                            auto input=std::make_shared<worker_detail::ShuffleInputBlock>();
                            input->physical_identity=block.physical_identity;
                            input->bytes=entry->execution->request.files.at(index).bytes;
                            input->local.file=block.path;input->local.bytes=input->bytes;input->local.hold=block.hold;
                            input->check_cancelled=check_input;
                            input->read_failed=[weak_inputs,index](const std::string &message) {
                                if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                            };
                            runtime_inputs->add(index,std::move(input));
                        }
                        cached_inputs.insert(index);broadcast_leases.push_back(std::move(block));
                    }
                }

            }
            // Only physical downloads need private staging. Keep zero-byte
            // requests in the list so the disk window still rejects them.
            uint64_t staging_bytes=0,largest_block=0;
            for (const auto &read : reads) {
                require(read.source.bytes <= UINT64_MAX - staging_bytes, "shared Shuffle byte count overflow");
                staging_bytes += read.source.bytes;
                largest_block = std::max(largest_block, read.source.bytes);
            }
            for (size_t i = 0; i < entry->execution->request.files.size(); ++i) {
                check_cancel();
                if (!spec.inputs[i].uri.empty() || spec.inputs[i].empty || cached_inputs.count(static_cast<uint32_t>(i))) continue;
                const auto &source=entry->execution->request.files[i];
                require(source.bytes <= UINT64_MAX - staging_bytes, "Shuffle input size overflow");
                staging_bytes += source.bytes;
                largest_block=std::max(largest_block,source.bytes);
                const auto digest = entry->execution->request.input_sha256.find(static_cast<uint32_t>(i));
                spec.inputs[i].path = folder / "inputs" / (std::to_string(i) + ".parquet");
                reads.push_back({static_cast<uint32_t>(i), source, spec.inputs[i].path,
                    digest == entry->execution->request.input_sha256.end() ? std::string{} : digest->second});
            }
            check_cancel();
            if (!reads.empty()) {
                fs::create_directory(folder / "inputs");
                auto staging=read_budget.reserve_task_staging(staging_bytes,largest_block,fs::space(folder).available,
                    check_cancel,*entry->log_context);
                staging_bytes=staging.bytes;
                input_cleanup=artifacts->stage_inputs(key,entry->artifacts,std::move(staging),entry->log_context);
                require(fs::space(folder).available >= staging_bytes, "insufficient free disk for task inputs");
            }
            for (auto &read : reads)
                if (!read.output_check)
                    if (const auto found = entry->execution->request.input_checks.find(read.input); found != entry->execution->request.input_checks.end())
                        read.output_check = found->second;
            // Register every selected disk block before binding. Native logical
            // handles may reopen/seek; physical reads pin a verified cache entry.
            // The window drains before private files and their quota are reclaimed.
            std::map<uint32_t,std::shared_ptr<worker_detail::ShuffleInputBlock>> pending_inputs;
            for(const auto &read:reads)if(!read.memory) {
                auto block=std::make_shared<worker_detail::ShuffleInputBlock>();block->bytes=read.source.bytes;
                block->local.file=read.destination;block->check_cancelled=check_input;
                block->read_failed=[weak_inputs,shared_routes,index=read.input](const std::string &message) {
                    if(auto inputs=weak_inputs.lock()) {
                        const auto route=shared_routes->find(index);
                        if(route==shared_routes->end())inputs->record_failure(index,message);
                        else inputs->record_failure(route->second.first,message,route->second.second);
                    }
                };
                runtime_inputs->add(read.input,block);pending_inputs.emplace(read.input,std::move(block));
            }
            auto window=std::make_shared<worker_detail::ShuffleReadWindow>(std::move(reads),read_budget,staging_bytes,check_cancel);
            for(const auto &input:pending_inputs) {
                const auto weak=std::weak_ptr<worker_detail::ShuffleReadWindow>(window);const auto index=input.first;
                input.second->await_ready=[weak,index] {
                    auto read=weak.lock();if(!read)throw Cancelled();
                    // The window can report a different prefetched input's
                    // failure. finish_inputs routes that original identity.
                    read->wait(index);
                };
                input.second->read_at=[weak,index](void *buffer,int64_t bytes,uint64_t offset) {
                    auto read=weak.lock();if(!read)throw Cancelled();read->read(index,buffer,bytes,offset);
                };
            }
            for(const auto &alias:aliases) {
                const auto index=alias.first,physical=alias.second;
                const auto backing=runtime_inputs->block(physical);
                auto input=std::make_shared<worker_detail::ShuffleInputBlock>(*backing);
                input->await_ready=[backing,index,physical,weak_inputs] {
                    try {if(backing->await_ready)backing->await_ready();}
                    catch(const ShuffleFetchFailure &error){
                        if(error.input!=physical)throw;
                        if(auto inputs=weak_inputs.lock())inputs->record_failure(index,error.what());
                        throw ShuffleFetchFailure(index,error.what());
                    }
                };
                if(backing->read_at)input->read_at=[backing,index,physical](void *buffer,int64_t bytes,uint64_t offset) {
                    try {backing->read_at(buffer,bytes,offset);}
                    catch(const ShuffleFetchFailure &error){if(error.input!=physical)throw;throw ShuffleFetchFailure(index,error.what());}
                };
                input->read_failed=[weak_inputs,index](const std::string &message) {
                    if(auto inputs=weak_inputs.lock())inputs->record_failure(index,message);
                };
                runtime_inputs->add(index,input);
            }
            for (uint32_t index=0; index<entry->execution->request.files.size(); ++index) {
                if (entry->execution->request.files[index].format == ShuffleFormat::DuckDB) runtime_inputs->native_files.insert(index);
                const auto &parts=entry->execution->request.files[index].parquet_parts;
                if (!parts.empty()) parquet_parts.emplace(index,parts);
            }
            for (const auto &input : parquet_parts)
                runtime_inputs->register_parquet_parts(input.first,input.second);
            if (lemo_query_trace_enabled()) for (const auto &input : *shared_routes) {
                const auto index = input.first;
                const auto &block = input.second.second;
                const auto trace_input = [&](const std::string &path) {
                    capture_log([&] {
                        LogRecord record("worker", "shuffle_inputs", "DEBUG", "shuffle_block_link");
                        record.context(task_log_context(spec.identity)).field("input_path", path)
                            .field("producer_stage", block.producer.stage_id)
                            .field("map_task", block.producer.task_id)
                            .field("map_attempt", block.producer.attempt_id)
                            .field("bucket", block.bucket);
                        emit_log(std::cout, std::move(record));
                    });
                };
                if (const auto *parts = runtime_inputs->parquet_parts(index)) {
                    for (const auto &part : *parts) trace_input(part.first);
                } else trace_input(runtime_inputs->location(index));
            }
            const auto finish_inputs = [&] {
                try {memory_prefetch->finish();window->finish();}
                catch (const ShuffleFetchFailure &error) {
                    const auto route=shared_routes->find(error.input);
                    if(route!=shared_routes->end())throw SharedFetchFailure(route->second.first,route->second.second,error.what());
                    throw;
                }
            };
            auto executor = node->open_task();
            {
                std::lock_guard<std::mutex> lock(mutex);
                attempts.attach_executor_locked(*entry,executor);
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
            std::vector<MaterializedShuffleBlock> written_blocks;
            if(!entry->execution->request.scan_keys.empty())
                worker_detail::prepare_optional_scan_inputs(entry->execution->request,*broadcast_cache,read_budget,
                    runtime_inputs,check_cancel,*entry->log_context,
                    [this](const auto &request,const auto &check) {
                        return local_shuffle_reads?borrow_local_shuffle_input(transport,request,check, shuffle_inputs):nullptr;
                    });
            {
                summary.last_phase = "fragment_execution";
                try {
                    node->execute(spec, *executor, PartitionWriteMode::Immediate, &written_hashes, runtime_inputs,*entry->log_context,
                        output_mode==MaterializedShuffleMode::Consolidated,&written_blocks,
                        [&](const ResultManifest &manifest, const std::string &path, uint64_t file_id) {
                            require(bool(upload_registrar),"managed upload registrar is unavailable");
                            std::ostringstream identity;
                            identity<<std::quoted(transport.endpoint().str())<<' '<<std::quoted(session)<<' '
                                    <<std::quoted(entry->registration);
                            upload_registrar(*spec.table_output,identity.str(),manifest,path,file_id);
                        });
                } catch(...) {
                    // A selected-block fetch failure keeps its recovery identity,
                    // even if native binding reported a secondary file error.
                    const auto execution_error=std::current_exception();
                    check_cancel();
                    try {finish_inputs();}
                    catch(const ShuffleFetchFailure &) {
                        if(const auto failure=runtime_inputs->failure()) {
                            if(const auto block=runtime_inputs->shuffle_failure())throw SharedFetchFailure(failure->first,*block,failure->second);
                            throw ShuffleFetchFailure(failure->first,failure->second);
                        }
                        throw;
                    }
                    if (const auto failure=runtime_inputs->failure()) if(const auto block=runtime_inputs->shuffle_failure())
                        throw SharedFetchFailure(failure->first,*block,failure->second);
                    std::rethrow_exception(execution_error);
                }
                summary.last_phase = "input_drain";
                finish_inputs();
            }
            summary.last_phase = "candidate_publication";
            auto result=read_result_manifest(spec.output_directory/"manifest.txt");
            auto blocks = materialize_shuffle_outputs(spec, result, check_cancel, output_mode,
                written_hashes, std::move(written_blocks));
            summary.output_known = true;
            summary.output_entries = result.outputs.size();
            for (const auto &file : result.outputs) {
                if (file.rows > UINT64_MAX - summary.output_rows || file.bytes > UINT64_MAX - summary.output_bytes) {
                    summary.output_known = false;
                    break;
                }
                summary.output_rows += file.rows;
                summary.output_bytes += file.bytes;
            }
            publication_spec = std::move(spec);
            publication_result = std::move(result);
            publication_blocks = std::move(blocks);
        }, context_errors);
        if (publication_result.metrics.size() < context->completed_native_metric_count())
            throw std::logic_error("native metric candidates changed after result preparation");
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled()) throw Cancelled();
            artifacts->publish_locked(key,entry->artifacts,publication_spec,std::move(publication_result),
                std::move(publication_blocks),entry->log_context);
            attempts.succeed_locked(*entry);
        }
    }

    void start() {
        retained_reaper=std::thread([this] {
            std::map<std::pair<std::string,std::string>,std::string> maintenance_errors;
            auto memory_trace_due = std::chrono::steady_clock::now();
            std::unique_lock<std::mutex> lock(mutex);
            while(!stopping) {
                retained_changed.wait_for(lock,std::chrono::milliseconds(100));
                if(!stopping) {
                    lock.unlock();
                    const auto resident=worker_detail::MemoryAdmission::rss();
                    node->reclaim_output_memory();
                    try { disk_cache->maintain([this] {return cache_registration();}); }
                    catch (const std::exception &error) {
                        capture_log([&] { log_stderr("worker","disk_cache","WARN","cache_cleanup_failed",error.what()); });
                    }
                    // Diagnostic accounting only: no reservations, SQL or admission changes.
                    const auto trace_now = std::chrono::steady_clock::now();
                    if (lemo_query_trace_enabled() && trace_now >= memory_trace_due) {
                        memory_trace_due = trace_now + std::chrono::seconds(5);
                        try {
                            const auto trace_path = session_root / "memory-accounting.jsonl";
                            if (fs::exists(session_root / "memory-accounting.enabled") &&
                                (!fs::exists(trace_path) || fs::file_size(trace_path) < 1024 * 1024)) {
                            const auto usage = node->memory_usage();
                            const auto epoch = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::system_clock::now().time_since_epoch()).count();
                            std::ofstream trace(session_root / "memory-accounting.jsonl", std::ios::app);
                            trace << "{\"timestamp_ms\":" << epoch
                                  << ",\"rss\":" << resident.value_or(0)
                                  << ",\"rss_available\":" << (resident ? "true" : "false")
                                  << ",\"duckdb_budget_used\":" << usage.first
                                  << ",\"shuffle_output_resident\":" << usage.second
                                  << ",\"shuffle_input_resident\":" << shuffle_inputs->used()
                                  << ",\"admission_limit\":" << memory_admission.limit() << "}\n";
                            }
                        } catch (...) { /* Best-effort observations cannot fail maintenance. */ }
                    }
                    lock.lock();
                    const bool memory_ready=memory_admission.allow(resident);
                    if(!memory_ready) {
                        lock.unlock();node->request_output_spill();lock.lock();
                    }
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
                        attempts.reap_marks_locked(now);
                        next_mark_cleanup=now+std::chrono::seconds(10);
                        lock.unlock();reap_runtime_sessions(root,"session-"+session);lock.lock();
                    }
                    maintain("registration_cleanup","registration",[&] {reap_registration(lock);});
                    maintain("attempt_cleanup","attempts",[&] {reap_attempts(lock);});
                    const std::vector<std::string> closing(attempts.closing_queries_locked().begin(),attempts.closing_queries_locked().end());
                    for(const auto &query:closing)
                        maintain("query_cleanup",query,[&] {reap_query(query,lock);});
                    maintain("hdfs_candidate_cleanup","results",[&] {
                        lock.unlock();
                        try {node->reap_remote_results();}
                        catch(...) {lock.lock();throw;}
                        lock.lock();
                    });
                    maintain("result_cleanup","results",[&] {results->reap_locked(lock);});
                    for(auto it=maintenance_errors.begin();it!=maintenance_errors.end();) {
                        if(it->first.first=="query_cleanup" && !attempts.closing_queries_locked().count(it->first.second))it=maintenance_errors.erase(it);
                        else ++it;
                    }
                }
            }
        });
        grow_threads(resources->slots_locked());
        transport.start();
    }
    void grow_threads(uint32_t count) {
        for (uint32_t i = execution_threads.size(); i < count; ++i) execution_threads.emplace_back([this,i] {
            while (true) {
                std::shared_ptr<AttemptReceipt> entry;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    task_ready.wait(lock, [&] { return stopping || (i < resources->slots_locked() && attempts.has_queued_locked()); });
                    if (stopping) return;
                    entry=attempts.start_next_locked();
                    status_changed(*entry);
                }
                const auto started = std::chrono::steady_clock::now();
                AttemptSummary summary;
                TaskExecutionErrors context_errors;
                summary.input_bindings = entry->execution->request.spec.inputs.size();
                try { execute(entry,summary,context_errors); }
                catch (const SharedFetchFailure &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    TaskFailure failure{TaskFailureCategory::Fetch,error.what(),error.input,{}};
                    failure.shuffle=error.block;attempts.fail_locked(*entry,std::move(failure));
                } catch (const FetchFailure &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    attempts.fail_locked(*entry,{TaskFailureCategory::Fetch,error.what(),error.input,{}});
                } catch (const NetworkError &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    attempts.fail_locked(*entry,{TaskFailureCategory::Infrastructure,error.what(),{}, {}});
                } catch (const DuckDBQueryError &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    EngineErrorPhase phase=static_cast<EngineErrorPhase>(0);
                    switch(error.phase()) {
                    case DuckDBQueryPhase::Prepare: phase=EngineErrorPhase::Prepare;break;
                    case DuckDBQueryPhase::Pending: phase=EngineErrorPhase::Pending;break;
                    case DuckDBQueryPhase::Execute: phase=EngineErrorPhase::Execute;break;
                    case DuckDBQueryPhase::Fetch: phase=EngineErrorPhase::Fetch;break;
                    }
                    EngineDiagnostic diagnostic{"duckdb",DuckDBExecutor::version(),phase,{}};
                    if(error.type())diagnostic.code=static_cast<uint32_t>(*error.type());
                    attempts.fail_locked(*entry,{TaskFailureCategory::Execution,error.what(),{},std::move(diagnostic)});
                } catch (const std::exception &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    attempts.fail_locked(*entry,{TaskFailureCategory::Execution,error.what(),{}, {}});
                }
                // The Context/TLS scope has exited. Keep its owned exception
                // attachments through final local diagnostics, after the
                // original classifiers have decided the Attempt outcome.
                if (context_errors.primary) capture_log([&] {
                    log_error(remote_task_key(entry->identity), "task_context_listeners",
                        format_task_execution_errors(context_errors), *entry->log_context);
                });
                // Execution and I/O have unwound. Maintenance owns deletion;
                // failed deletion retains the artifact owner's staging quota for retry.
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    if(!entry->error_reported) {
                        entry->error_reported=true;
                        summary.duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now()-started).count();
                        capture_log([&] {
                            log_error(remote_task_key(entry->identity),entry->state(),entry->detail(),
                                *entry->log_context,"attempt_key",entry->failure,&summary);
                        });
                    }
                    attempts.execution_exited_locked(*entry);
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
            results->stop_locked();
            node->stop_remote_results();
            result_readers=results->readers_locked();
            attempts.shutdown_locked();
        }
        transport.stop();
        for(auto &cursor:result_readers)try {cursor->close();}catch(...) {}
        retained_changed.notify_all();
        if(retained_reaper.joinable())retained_reaper.join();
        task_ready.notify_all();
        transport.join();
        resources->join();
        for (auto &thread : execution_threads) if (thread.joinable()) thread.join();
        // Resident local inputs can still own transport reader leases. Release
        // them while artifact_drained can still access results and receipts;
        // implicit member destruction would destroy attempts before the cache.
        // No task or request can acquire another cache entry after these joins.
        broadcast_cache.reset();
        disk_cache.reset();
        // Cache destruction also joins its loaders and drains resident leases.
        // Make one final cleanup attempt; failures stay in diagnostics and are
        // not claimed reclaimed.
        try {
            std::unique_lock<std::mutex> lock(mutex);results->reap_locked(lock);reap_attempts(lock);
            lock.unlock();node->reap_remote_results();lock.lock();results->reap_locked(lock);
            if(node->remote_results_pending())throw std::runtime_error("remote HDFS candidates remain owned at shutdown; inspect private result prefix");
        }
        catch(const std::exception &e) {log_error("shutdown","cleanup_failed",e.what(),worker_context(),"scope");}
        catch(...) {log_error("shutdown","cleanup_failed","unknown cleanup error",worker_context(),"scope");}
    }
};
WorkerServer::WorkerServer(Endpoint bind, std::string host, fs::path root)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root))) {}
void WorkerServer::set_upload_registrar(UploadRegistrar registrar) {
    impl_->upload_registrar=std::move(registrar);
}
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
    std::unique_lock<std::mutex> lock(impl_->mutex);
    if (request_sequence) {
        require(request_sequence==impl_->registration_request_sequence && request_sequence>=impl_->registration_sequence,"stale local registration reply");
        if (request_sequence==impl_->registration_sequence)
            require(registration==impl_->cluster_registration,"conflicting local registration reply");
        impl_->registration_sequence=request_sequence;
    }
    impl_->cluster_managed = true;
    if(registration.empty())impl_->resources->registration_cleared_locked();
    if (registration==impl_->cluster_registration) return;
    require(impl_->cache_registration_epoch<UINT64_MAX,"cache registration epoch exhausted");
    impl_->cluster_registration = registration;
    ++impl_->cache_registration_epoch;
    // Same Worker state fence as exposure. Files and quota remain owned by
    // the cache control reaper until existing transport senders drain.
    impl_->transport.erase_artifacts("disk-cache-");

    impl_->attempts.retire_registration_locked(registration,[&](const std::string &query) {
        impl_->registration_cleanup_queries.insert(query);
    });
    for(auto it=impl_->pending_status.begin();it!=impl_->pending_status.end();)
        if(it->second.registration!=registration)it=impl_->pending_status.erase(it);else ++it;
    // Slow deletion/retry belongs to the existing bounded maintenance owner.
    impl_->retained_changed.notify_one();impl_->task_ready.notify_all();
    lock.unlock();impl_->definitions.clear(registration);impl_->broadcast_metadata.clear(registration);impl_->replay_fragments.clear(registration);
}
WorkerServer::TaskStatusCallback WorkerServer::set_task_status_callback(TaskStatusCallback callback) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    auto previous=std::move(impl_->task_status_callback);impl_->task_status_callback=std::move(callback);
    if(impl_->task_status_callback && !impl_->pending_status.empty())impl_->task_status_callback(impl_->pending_status.begin()->second.update);
    return previous;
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
    std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->resources->status_locked().revision;
}
std::string WorkerServer::resource_update_id() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->resources->ready_locked() ? std::string{} : impl_->resources->status_locked().request_id;
}
void WorkerServer::confirm_resource_revision(uint64_t revision,const std::string &registration,const std::string &update_id) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if(registration==impl_->cluster_registration)impl_->resources->confirm_locked(revision,update_id);
}
void WorkerServer::publish(const std::string &key, const fs::path &file) { impl_->transport.publish(key, file); }
void WorkerServer::start() { impl_->start(); }
void WorkerServer::wait() { impl_->transport.wait(); }
} // namespace lemo#include <iomanip>
