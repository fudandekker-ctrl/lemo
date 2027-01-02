#include "query_registry.hpp"
#include "projection_tickets.hpp"
#include "lemo/common/temporary_cleanup.hpp"
#include "result_retention.hpp"
#include "remote_result_handoff.hpp"
#include "lemo/protocol/result_journal.hpp"
#include "lemo/common/query_partitions.h"
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/transport/rpc_trace.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/plan/query_wire.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/result/cursor.hpp"
#include "lemo/common/runtime_sessions.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/protocol/query_status.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/protocol/read_context.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/master/fifo_queue.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/async_work.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/protocol/cluster_identity.hpp"
#include <condition_variable>
#include <tuple>
#include <variant>
#include <mutex>
#include <deque>
#include <set>
#include <fstream>
#include <iostream>
#include <algorithm>
#include <thread>
#include <chrono>
#include <cstdlib>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace lemo {
using namespace cluster_protocol;
namespace fs = std::filesystem;
namespace {
const char *comparison_key_name(ComparisonKeyPolicy policy) {
    switch (policy) {
    case ComparisonKeyPolicy::NativeCollation: return "native_collation";
    case ComparisonKeyPolicy::RtrimSpace: return "rtrim_space";
    }
    throw std::invalid_argument("unknown comparison key policy");
}

void describe_comparison_policy(std::string &description, const ComparisonPolicy &policy) {
    description += "comparison_policy plain_varchar equality=";
    description += comparison_key_name(policy.equality);
    description += " ordering=";
    description += comparison_key_name(policy.ordering);
    description += " hash=";
    description += comparison_key_name(policy.hash);
    description += " default_null_order=";
    switch (policy.null_order) {
    case NullOrderPolicy::FromPlan: description += "from_plan\n"; break;
    case NullOrderPolicy::Low: description += "low\n"; break;
    case NullOrderPolicy::High: description += "high\n"; break;
    }
}
} // namespace

struct ClusterQueryService::Impl : wire::Cluster::CallbackService {
    struct Request {
        std::string id, principal, cursor, operation;
        uint32_t partitions=0;
        bool pg_receipt=false, maintenance=false;
        uint32_t retain_ms = 0;
        std::optional<NativeQuery> plan;
        std::shared_ptr<const VerifiedProjection> projection;
        std::optional<SourceBinding> target;
        std::vector<int64_t> overwrite_partitions;
        std::optional<StatementPlan::DeleteEquality> cow_delete;
        bool cow_update=false;
        std::vector<std::string> rewrite_files;
        std::vector<std::string> import_files;
        bool preserve_import_file=false;
        std::optional<int64_t> rewrite_partition;
        std::optional<NativeQuery> overwrite_scope;
        std::vector<std::string> names;
        ResultLimits limits;
        uint64_t sequence=0;
    };
    struct Response {
        std::string state, id;
        wire::ReadContextResponse context;
        wire::QueryStatus status;
        wire::QueryArtifact artifact;
        wire::ResultDescriptor descriptor;
        wire::FetchBatchResponse fetch;
        wire::WriteResult write;
        wire::SourcesResponse sources;
        wire::ObservationsResponse observations;
        wire::DiagnosticResponse diagnostics;
    };
    struct FetchResult {
        std::shared_ptr<const wire::ResultBatch> batch;
        std::optional<ResultFetchError> error;
        std::exception_ptr failure;
    };
    using FetchReply = std::function<void(const FetchResult &)>;
    struct FetchOperation {
        std::shared_future<std::shared_ptr<const FetchResult>> reply;
        std::vector<FetchReply> waiters; // Protected by the query-service mutex.
    };
    std::atomic<size_t> fetch_rpc_count{0};
    static Response pending(uint64_t sequence) {
        Response response;response.fetch.set_sequence(sequence);response.fetch.set_pending(true);return response;
    }
    static Response fetched(const FetchResult &value,uint64_t sequence) {
        if(value.failure)std::rethrow_exception(value.failure);
        Response response;response.fetch.set_sequence(sequence);
        if(value.error) {
            response.fetch.mutable_error()->set_sqlstate(value.error->sqlstate);
            response.fetch.mutable_error()->set_message(value.error->what());
        } else *response.fetch.mutable_batch()=*value.batch;
        return response;
    }

    static uint64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    }
    enum class QueryPhase { Admission, Planning, Execution, Publication, Result };
    struct ResultRenewal {
        Endpoint owner;
        std::string incarnation;
        std::string renewal_error;
    };
    struct PlanDescription {
        explicit PlanDescription(std::shared_ptr<const ExecutionPlanSnapshot> plan) : plan_(std::move(plan)) {}
        std::string text() const {
            std::call_once(render_once_, [&] {
                description_ = describe_plan(*plan_,32768);
                plan_.reset();
            });
            return description_;
        }
        mutable std::once_flag render_once_;
        mutable std::shared_ptr<const ExecutionPlanSnapshot> plan_;
        mutable std::string description_;
    };
    std::string compaction_mode;
    bool compaction_enabled = false;
    std::function<uint64_t()> compaction_pid;
    std::function<std::optional<uint64_t>()> compaction_pending_tables;
    // Owned by the query across consecutive cursors. Only the active cursor
    // touches this under its own mutex, never during registry-locked I/O.
    struct PendingReaderClose {
        size_t partition = 0;
        std::string id;
    };
    struct Query {
        std::string id, state="queued", detail, key, sha256;
        std::string trace_parent=current_rpc_trace_parent();
        std::optional<NativeQuery> plan;
        std::shared_ptr<const VerifiedProjection> projection;
        std::optional<SourceBinding> insert_target;
        std::vector<int64_t> overwrite_partitions;
        std::optional<StatementPlan::DeleteEquality> cow_delete;
        bool cow_update=false, maintenance=false;
        std::shared_ptr<MaintenanceRead> internal_read;
        std::vector<std::string> rewrite_files;
        std::vector<std::string> import_files;
        bool preserve_import_file=false;
        std::optional<int64_t> rewrite_partition;
        std::optional<NativeQuery> overwrite_scope;
        std::optional<lemo::WriteResult> write_result;
        std::string sqlstate="XX000";
        bool partitioned_result=false;
        uint64_t archive_expiry=0;
        bool archive_committed=false, consumer_detached=false;
        bool result_eof_reported=false;
        std::vector<RemoteResultFile> remote_files;
        bool sealed_empty_result = false;
        std::vector<ResultRenewal> result_renewals;
        std::set<std::pair<std::chrono::steady_clock::time_point,size_t>> renewal_due;
        std::map<size_t,std::shared_future<std::string>> renewing;
        std::string principal, operation;
        bool pg_receipt=false;
        QueryPhase phase=QueryPhase::Admission;
        LogicalSchema result_schema;
        fs::path result_path;
        std::string cursor_id;
        std::set<std::string> closed_cursors;
        std::shared_ptr<PendingReaderClose> pending_close;
        std::shared_ptr<ResultCursor> cursor;
        uint64_t fetching_sequence=0;
        std::shared_ptr<FetchOperation> fetching;
        uint32_t partitions=LEMO_QUERY_PARTITIONS_DEFAULT;
        uint64_t bytes=0, ticket=UINT64_MAX;
        uint64_t created_ms=now_ms(), started_ms=0, finished_ms=0;
        std::shared_ptr<const PlanDescription> execution_plan;
        std::string execution_id, logged_state, last_fetch_error, last_cleanup_error;
        bool cursor_close_reported=false, cursor_closing=false;
        // Accepted execution cancellation and consumer expiry are independent.
        bool cancel_accepted=false, expired=false;
        // Notification follows the accepted decision above; it never decides
        // whether cancellation may cross the publication boundary.
        CancellationSource planning_cancel;
        bool release_requested=false, releasing=false;
        bool cleanup_pending=false, cleanup_reported=false;
        unsigned cancellation_checks=0;
        std::chrono::steady_clock::time_point deadline;
        std::chrono::steady_clock::time_point retained_until{};
        std::shared_ptr<NetworkCoordinator> execution;
        std::shared_ptr<const NetworkCoordinator::Diagnostics> diagnostics;
        bool publication_in_progress() const {
            return state=="running" && phase==QueryPhase::Publication;
        }
        const char *phase_name() const {
            switch (phase) {
            case QueryPhase::Admission: return "admission";
            case QueryPhase::Planning: return "planning";
            case QueryPhase::Execution: return "execution";
            case QueryPhase::Publication: return "publication";
            case QueryPhase::Result: return "result";
            }
            throw std::logic_error("unknown query phase");
        }
    };
    fs::path root;
    ClusterPlanResolver plan_resolver;
    ClusterJobPlanResolver job_plan_resolver;
    ClusterProjectionResolver projections;
    ProjectionTickets projection_tickets;
    ClusterReadContextResolver read_context;
    ClusterWriteResolver write_resolver;
    ClusterNativeDescribeResolver native_describe;
    ClusterSchemaResolver schema_resolver;
    ClusterWriteReceiptResolver write_receipt;
    std::vector<ClusterCatalogSource> catalog_sources;
    NetworkOptions options;
    const std::string result_storage_root;
    ClusterRegistry registry;
    fs::path service_root,log_root;
    RoleRootLease root_lease;
    RuntimeSession runtime_session;
    uint64_t result_retention_ms=28800000;
    std::chrono::steady_clock::time_point next_session_cleanup{};
    std::shared_ptr<DuckDBInstance> result_instance;
    QueryConsumptionOptions consumption;
    std::thread sweeper;

    const std::string query_namespace=token();
    uint64_t next_query_id=0; // guarded by mutex; never reused in this service
    AsyncLogFile scheduling_events, query_history;
    const std::string master_session=query_namespace;
    FifoTaskQueue scheduling_queue;
    std::mutex mutex;
    std::mutex failure_diagnostics_mutex; // advisory archive only; never the scheduler lock
    std::condition_variable wake;
    bool stopping=false;
    master_detail::QueryRegistry<Query> queries;
    std::deque<std::shared_ptr<Query>> queue;
    struct RetainedObservation {
        wire::QueryObservation observation;
        std::shared_ptr<const PlanDescription> plan;
    };
    std::deque<RetainedObservation> observations;
    std::shared_ptr<TaskSchedulerImpl> task_scheduler = std::make_shared<TaskSchedulerImpl>();
    std::unique_ptr<AsyncWorkPool> fetch_pool;
    std::unique_ptr<AsyncWorkPool> renewal_pool, cleanup_pool, metadata_planning_pool;
    CancellationSource metadata_planning_stop;
    // A shared event/timer driver completes deferred observations; no wait
    // occupies a control worker or creates a per-RPC thread.
    struct WaitSignal {
        std::mutex mutex;std::condition_variable wake;bool notified=false;
        void notify(){std::lock_guard<std::mutex> guard(mutex);notified=true;wake.notify_one();}
    };
    std::shared_ptr<WaitSignal> wait_signal=std::make_shared<WaitSignal>();
    struct QueryWait : grpc::ServerUnaryReactor {
        grpc::CallbackServerContext *context;
        wire::QueryStatus *response;
        std::string id;
        std::chrono::steady_clock::time_point until;
        std::shared_ptr<WaitSignal> signal;
        QueryWait(grpc::CallbackServerContext *ctx,wire::QueryStatus *out,std::string query,
            std::shared_ptr<WaitSignal> wake):context(ctx),response(out),id(std::move(query)),signal(std::move(wake)) {}
        void OnCancel() override {signal->notify();}
        void OnDone() override {delete this;}
    };
    std::vector<QueryWait *> query_waits; // guarded by the query registry mutex
    std::thread wait_driver;
    struct QueryCaller { std::thread thread; std::shared_ptr<std::atomic<bool>> done; };
    std::vector<QueryCaller> callers;
    std::thread dispatcher;
    std::atomic<bool> restored{false};
    std::unique_ptr<NetworkServer> server;
    int lock_fd=-1;
    Impl(Endpoint bind,std::string advertise,fs::path directory,NetworkOptions config,int lease,ClusterPlanResolver resolve,QueryConsumptionOptions consume,ClusterReadContextResolver read,std::vector<ClusterCatalogSource> sources,ClusterWriteResolver write,ClusterNativeDescribeResolver describe,ClusterSchemaResolver schema,ClusterWriteReceiptResolver receipt,ClusterJobPlanResolver jobs,ClusterProjectionResolver projection_resolver)
        : root(fs::absolute(directory)),plan_resolver(std::move(resolve)),job_plan_resolver(std::move(jobs)),projections(std::move(projection_resolver)),read_context(std::move(read)),write_resolver(std::move(write)),native_describe(std::move(describe)),schema_resolver(std::move(schema)),write_receipt(std::move(receipt)),catalog_sources(std::move(sources)),options(std::move(config)),result_storage_root(consume.journal ? consume.journal->storage : std::string{}),registry(lease,options.rpc_timeout_ms,{},
            consume.journal ? consume.journal->inventory_digest(result_storage_root) :
            std::string{}),consumption(consume),
          scheduling_queue([this](LogRecord event) {
              return scheduling_events.append(std::move(event));
          }, master_session) {
        require(consumption.lease_ms>=100 && consumption.lease_ms<=3600000 && consumption.sweep_ms>=10 && consumption.sweep_ms<=consumption.lease_ms,"invalid consumption lease");
        require(consumption.result_renew_ms>0 && consumption.result_renew_ms<=600000,"invalid result renewal cadence");
        require(bool(plan_resolver),"missing plan resolver");
        require(!projections.key || (projections.accepts && projections.compile), "incomplete projection resolver");
        root_lease.acquire(root);
        const auto lock_dir = role_tmp(root);
        lock_fd=::open((lock_dir/"coordinator.lock").c_str(),O_CREAT|O_RDWR|O_NOFOLLOW|O_CLOEXEC,0600);
        require(lock_fd>=0,"cannot open Coordinator lock");
        if (::flock(lock_fd,LOCK_EX|LOCK_NB)!=0) { ::close(lock_fd); lock_fd=-1; throw std::runtime_error("Coordinator root already in use"); }
        try {
            service_root=root;log_root=root/"logs";
            if(const auto value=lemo::get_environment("LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS")) {
                size_t used=0;result_retention_ms=std::stoull(value,&used);
                require(used==std::string(value).size() && result_retention_ms>=100 && result_retention_ms<=7ULL*24*3600000,
                    "LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS must be 100..604800000");
            }
            root = runtime_session.open(service_root, master_session);
            next_session_cleanup = std::chrono::steady_clock::now() + temporary_cleanup_interval;
            role_directory(service_root, "logs");
            // Query execution belongs to this boot; logs have separate retention.
            fetch_pool=std::make_unique<AsyncWorkPool>(4,64);
            renewal_pool=std::make_unique<AsyncWorkPool>(4,64);
            cleanup_pool=std::make_unique<AsyncWorkPool>(2,64);
            metadata_planning_pool=std::make_unique<AsyncWorkPool>(2,64);
            fs::create_directory(root/".query-logs");
            scheduling_events=AsyncLogFile(log_root/"scheduling.log",0,{},8*1024*1024);
            query_history=AsyncLogFile(log_root/"query-history.log",0,{},32*1024*1024);
            ServerOptions rpc_options{32768,1024,12};
            rpc_options.heartbeat_threads=1;
            server=std::make_unique<NetworkServer>(bind,advertise,root/"rpc",rpc_options);
            server->add_service(this);
            server->start([this] {
                if (consumption.journal) {
                    std::string unused;
                    consumption.journal->restore(server->endpoint().str(), master_session, unused, root, {});
                    std::lock_guard<std::mutex> guard(mutex);
                    restore_result_history();
                }
                callers.reserve(queries.execution_limit);
                dispatcher=std::thread([this] { dispatch(); });
                sweeper=std::thread([this]{sweep();});
                wait_driver=std::thread([this]{complete_query_waits();});
                restored.store(true);
            });
        } catch (...) { shutdown(); runtime_session.close(); ::close(lock_fd); lock_fd=-1; throw; }
    }
    void shutdown() {
        archive_stop.cancel();
        {
            std::unique_lock<std::mutex> guard(mutex); stopping=true;
            guard.unlock();
            metadata_planning_stop.cancel();
            guard.lock();
            std::vector<std::shared_ptr<Query>> active;
            for (const auto &q : queries.active()) active.push_back(q.second);
            for (auto &q:active) cancel_execution(*q, guard);
        }
        wake.notify_all();
        wait_signal->notify();
        if(wait_driver.joinable())wait_driver.join();
        if (dispatcher.joinable()) dispatcher.join();
        for (auto &caller:callers) if (caller.thread.joinable()) caller.thread.join();
        callers.clear();
        if(sweeper.joinable())sweeper.join();
        metadata_planning_pool.reset(); // Drain deferred replies before destroying the RPC service.
        renewal_pool.reset();
        cleanup_pool.reset();
        std::vector<std::shared_ptr<ResultCursor>> cursors;
        {
            std::lock_guard<std::mutex> guard(mutex);
            for (auto group : queries.monitored()) for (const auto &item : *group) {
                if (!item.second->cursor) continue;
                item.second->cursor_closing = true;
                cursors.push_back(item.second->cursor);
            }
        }
        for (auto &cursor : cursors) cursor->close();
        {
            std::lock_guard<std::mutex> guard(mutex);
            for (auto group : queries.monitored()) for (const auto &item : *group) {
                auto &q = *item.second;
                if (q.cursor && !q.cursor_close_reported) {
                    q.cursor_close_reported = true;
                    query_event(q, "result_cursor_closed");
                }
            }
        }
        fetch_pool.reset(); // Join active/queued fetches before callbacks lose this owner.
        // RPC callbacks still dispatch through this member during gRPC shutdown.
        // Keep it stable until both gRPC and the dispatch pools have drained.
        if (server) {
            server->stop();
            server->join();
            server.reset();
        }
        // A later boot may reclaim this session once the root lock is released.
        // Complete accepted diagnostic retirement before that namespace can vanish.
        try {drain_logging();}catch(...) {note_log_capture_failure();}
    }
    ~Impl() { shutdown(); runtime_session.close(); if (lock_fd>=0) ::close(lock_fd); }
    // The Coordinator may wait for an in-flight submit fence. Never retain the
    // service registry mutex across that wait, or one slow Worker blocks all RPCs.
    bool cancel_execution(Query &q, std::unique_lock<std::mutex> &guard) {
        if (q.publication_in_progress() || (q.state!="queued" && q.state!="running")) return false;
        // A write's physical table handoff can finish before native publication.
        // Until publishing is accepted here, cancellation may still prevent commit.
        if (q.execution) {
            auto retained=queries.active().at(q.id);
            auto execution=q.execution;
            ++q.cancellation_checks;
            guard.unlock();
            bool accepted=false;
            try { accepted=execution->request_cancel(q.insert_target.has_value()); }
            catch (...) { guard.lock(); --q.cancellation_checks; wake.notify_all(); throw; }
            guard.lock(); --q.cancellation_checks; wake.notify_all();
            // A completed preparation Job is not publication of the user's
            // query. Cancellation still owns the subsequent planning/main Job.
            if ((!accepted && q.phase != QueryPhase::Planning) || q.publication_in_progress()) return false;
        }
        if(!q.cancel_accepted)query_event(q,"query_cancel_requested");
        q.cancel_accepted=true;
        q.planning_cancel.cancel();
        scheduling_queue.close(q.ticket);
        if (q.state=="queued") {
            queue.erase(std::remove(queue.begin(),queue.end(),queries.active().at(q.id)),queue.end());
            q.state="cancelled";finish_execution(q);
        }
        return true;
    }
    void renew(Query &q) {
        if(q.archive_committed) {
            // Cleanup admission and renewal share the same mutex. Once queued,
            // a cleanup cannot acknowledge a renewed lease and then close it.
            if(q.cleanup_pending || q.cursor_closing || q.releasing)
                throw WorkerBusy("result consumer cleanup in progress; retry");
            require( (now_ms()<q.archive_expiry ||
                (!q.consumer_detached && q.cursor && !q.cursor->closed() && std::chrono::steady_clock::now()<q.deadline)),
                "result retention expired or cleanup in progress");
            queries.attach(q);
            q.expired=false;q.release_requested=false;q.consumer_detached=false;
        } else {
            require(!q.expired,"query consumption lease expired");
            require(!q.release_requested,"query result release requested");
        }
        q.deadline=std::max(q.retained_until, std::chrono::steady_clock::now()+std::chrono::milliseconds(consumption.lease_ms));
    }
    static std::map<std::pair<std::string,std::string>,Endpoint> result_owners(const Query &q) {
        std::map<std::pair<std::string,std::string>,Endpoint> owners;
        for(const auto &file:q.remote_files)owners.emplace(std::make_pair(file.owner.str(),file.incarnation),file.owner);
        return owners;
    }
    void store_result_history(const Query &q,bool committed) {
        wire::StoredQueryResult record;record.set_version(1);record.set_query_id(q.id);record.set_principal(q.principal);
        *record.mutable_result_descriptor()=protobuf::to_wire(ResultDescriptor{q.key,q.result_schema,{}});
        record.set_created_ms(q.created_ms);record.set_finished_ms(q.finished_ms);record.set_expires_at_ms(q.archive_expiry);
        record.set_bytes(q.bytes);record.set_sha256(q.sha256);record.set_committed(committed);record.set_storage_root(result_storage_root);record.set_sealed_empty(q.sealed_empty_result);
        for(const auto &file:q.remote_files) {
            auto *out=record.add_files();*out->mutable_identity()=protobuf::to_wire(file.identity);out->set_output(file.output);
            *out->mutable_owner()=protobuf::to_wire(file.owner);out->set_incarnation(file.incarnation);out->set_key(file.key);
            out->set_bytes(file.bytes);out->set_sha256(file.sha256);out->set_worker_id(file.archive_worker);
        }
        consumption.journal->save(q.id, record);
    }
    void restore_result_history() {
        const auto directory = root / "result-history";
        fs::create_directories(directory);
        durable_metadata::sync_directory(root);
        for(const auto &file:fs::directory_iterator(directory)) {
            if(file.path().extension()!=".pb")continue;
            wire::StoredQueryResult record;
            require(record.ParseFromString(durable_metadata::read(file.path())) && record.version()==1 &&
                record.storage_root()==result_storage_root && consumption.journal,
                "invalid result history or storage configuration changed");
            identity(record.query_id());require(file.path().filename()==record.query_id()+".pb" &&
                record.expires_at_ms() && (record.sealed_empty() ? record.files_size()==0 : record.files_size()>0) && record.files_size()<=10000,
                "invalid result history identity or partition count");
            auto q=std::make_shared<Query>();q->id=record.query_id();q->principal=record.principal();
            auto descriptor=protobuf::from_wire(record.result_descriptor());q->key=descriptor.token;q->result_schema=std::move(descriptor.schema);
            q->created_ms=record.created_ms();q->finished_ms=record.finished_ms();q->bytes=record.bytes();q->sha256=record.sha256();
            q->sealed_empty_result=record.sealed_empty();
            if (q->sealed_empty_result) {
                const auto expected=fingerprint_bytes("LEMO_EMPTY_RESULT 1\n"+describe_schema(q->result_schema));
                require(q->bytes==expected.bytes && q->sha256==expected.sha256,"invalid sealed empty result fingerprint");
            }
            q->archive_expiry=record.expires_at_ms();q->archive_committed=record.committed();q->partitioned_result=true;
            q->consumer_detached=true;q->phase=QueryPhase::Result;q->state=q->archive_committed?"succeeded":"failed";
            if(!q->archive_committed)q->detail="result publication interrupted before durable completion";
            for(const auto &entry:record.files()) {
                require(wire_text::valid_key(entry.key()),"invalid archived result key");identity(entry.worker_id());
                auto task=protobuf::from_wire(entry.identity());
                require(entry.sha256().size()==64,"invalid archived result fingerprint");
                q->remote_files.push_back({std::move(task),entry.output(),protobuf::from_wire(entry.owner()),
                    entry.incarnation(),entry.key(),entry.bytes(),entry.sha256(),entry.worker_id()});
            }
            q->deadline=std::chrono::steady_clock::now();queries.restore(q);
        }
    }
    // Stable ownership is verified against installed membership after restart;
    // an old endpoint is never treated as proof that the same Worker returned.
    RemoteResultFile current_result_owner(RemoteResultFile file) {
        if(file.archive_worker.empty())return file;
        const auto members=registry.members();
        const auto owner=std::find_if(members.begin(),members.end(),[&](const auto &item) {
            return item.worker_id==file.archive_worker &&
                item.worker.endpoint.str()==file.owner.str() && item.state=="alive" && item.inventory.result_archive_protocol==1;
        });
        require(owner!=members.end(),"archived result Worker is not registered/ready");
        file.owner=owner->worker.endpoint;file.incarnation=owner->worker.incarnation;return file;
    }
    CancellationSource archive_stop;
    void archive_result(Query &snapshot) {
        std::map<std::pair<std::string,std::string>,std::string> owners;
        for(auto &file:snapshot.remote_files) {
            const auto key=std::make_pair(file.owner.str(),file.incarnation);
            auto found=owners.find(key);
            if(found==owners.end()) {
                const auto inventory=NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms)).inventory(file.incarnation);
                require(inventory.result_archive_protocol==1,"Worker lacks durable result retention capability");
                require(file.archive_worker.empty() || file.archive_worker==inventory.worker_id,"result owner identity changed before archive");
                found=owners.emplace(key,inventory.worker_id).first;
            }
            file.archive_worker=found->second;
        }
        store_result_history(snapshot,false); // Recovery also owns partial handoffs.
        for(const auto &file:snapshot.remote_files) {
            std::shared_ptr<const wire::ArchivedResultRecord> receipt;
            try {
                receipt=NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms))
                    .archive_result(file.incarnation,file.key,snapshot.archive_expiry,false,
                        CancellationContext{}.with(archive_stop.token()));
            } catch(const Cancelled &) {
                // Stopping the wait cannot assert rollback of a possibly
                // durable Worker record; keep Publication's unknown outcome.
                throw NetworkError("result archive interrupted during publication");
            }
            require(receipt->key()==file.key && receipt->worker_id()==file.archive_worker && receipt->bytes()==file.bytes &&
                receipt->sha256()==file.sha256 && receipt->expires_at_ms()==snapshot.archive_expiry,
                "durable result receipt differs");
        }
        // A rename may succeed before directory fsync reports failure. Once
        // commit is attempted, never enter the pending-discard path in this
        // process: restart resolves the persisted marker without deleted files.
        snapshot.archive_committed=true;store_result_history(snapshot,true);
    }
    // Observation never renews consumption leases or retains result artifacts.
    static std::string diagnostic(const fs::path &path, size_t limit) {
        std::ifstream input(path, std::ios::binary);
        if (!input) return {};
        input.seekg(0,std::ios::end); const auto size=input.tellg();
        if (size<0) return {};
        const auto bytes=std::min<size_t>(static_cast<size_t>(size),limit);
        input.seekg(size-static_cast<std::streamoff>(bytes));
        std::string value(bytes,'\0'); input.read(value.data(),bytes);value.resize(input.gcount());return value;
    }
    static wire::QueryObservation observation_snapshot(const Query &q) {
        wire::QueryObservation out;out.set_id(q.id);out.set_state(q.state);out.set_phase(q.phase_name());
        out.set_created_ms(q.created_ms);out.set_started_ms(q.started_ms);out.set_finished_ms(q.finished_ms);
        out.set_detail(q.detail);
        if (!q.rewrite_files.empty() && q.insert_target) {
            auto *compaction = out.mutable_compaction();
            compaction->set_automatic(q.maintenance);
            compaction->set_source(q.insert_target->source_name);
            compaction->set_operation_id(q.operation);
            compaction->set_input_files(q.rewrite_files.size());
        }
        return out;
    }
    void read_observation(wire::QueryObservation &out,
        const std::shared_ptr<const NetworkCoordinator::Diagnostics> &logs={}) {
        out.set_events(logs?logs->events.tail(32768):diagnostic(root/out.id()/"events.log",32768));
        out.set_stage_statistics(diagnostic(root/out.id()/"stage-statistics.txt",8192));
    }
    wire::QueryObservation observation(const Query &q) {
        auto out=observation_snapshot(q);read_observation(out,q.diagnostics);return out;
    }
    LogContext query_context(const Query &query) const {
        LogContext context;context.request_id=query.id;context.query_id=query.execution_id;context.cursor_id=query.cursor_id;context.master_session=master_session;context.operation_id=query.operation;return context;
    }
    // Called at authoritative transitions under the registry mutex, never by
    // polling RPCs. This bounded diagnostic state dies with its Query.
    void query_event(const Query &q,const char *event, int remote_read_timeout_ms = 0,
                     const char *read_path = nullptr) noexcept {
        capture_log([&] {
            LogRecord record("master","query_service",q.state=="failed"?"ERROR":"INFO",event);
            record.context(query_context(q)).field("state",q.state).field("phase",q.phase_name())
                .field("message",q.detail);
            if (read_path) record.field("read_path", read_path);
            if (remote_read_timeout_ms > 0) record.field("remote_result_read_timeout_ms", remote_read_timeout_ms);
            if(q.cleanup_reported && std::string(event)=="query_released")record.field("cleanup_recovered",uint64_t(1));
            if(q.state=="failed")record.field("sqlstate",q.sqlstate);
            if(q.state=="cancelled")record.field("sqlstate","57014");
            record.field("created_ms",q.created_ms);
            if(!q.trace_parent.empty())record.field("trace_parent",q.trace_parent);
            if(q.started_ms)record.field("started_ms",q.started_ms);
            if(q.finished_ms)record.field("finished_ms",q.finished_ms);
            const auto message=log_message(std::move(record));
            emit_log(std::clog,message);
            query_history.append(message);
        });
    }
    void query_state(Query &q, const char *read_path = nullptr) noexcept {
        capture_log([&] {
            const auto key=q.state+"/"+q.phase_name();
            if(q.logged_state==key)return;
            q.logged_state=key;query_event(q,"query_state",0,read_path);
        });
    }
    void fetch_event(Query &q,const FetchResult &result,uint64_t sequence) noexcept {
        const bool first_eof = result.batch && result.batch->end() && !q.result_eof_reported;
        if (first_eof) q.result_eof_reported=true;
        capture_log([&] {
            if(!result.error) {
                q.last_fetch_error.clear();
                if (first_eof) {
                    LogRecord record("master","query_service","INFO","result_eof");
                    query_history.append(record.context(query_context(q)).field("sequence",sequence));
                }
                return;
            }
            const auto key=std::to_string(sequence)+"/"+result.error->sqlstate+"/"+result.error->what();
            if(q.last_fetch_error==key)return;
            q.last_fetch_error=key;
            LogRecord record("master","query_service","ERROR","result_fetch_failed");
            record.context(query_context(q)).field("sequence",sequence).field("sqlstate",result.error->sqlstate)
                .field("message",result.error->what());
            const auto message=log_message(std::move(record));
            emit_log(std::clog,message);
            query_history.append(message);
        });
    }
    void retain_failure_diagnostics(const Query &q) noexcept {
        if(q.state!="failed")return;
        try {
            std::lock_guard<std::mutex> archive_guard(failure_diagnostics_mutex);
            const auto archive=log_root/"failures",temporary=archive/("."+q.id+".tmp"),target=archive/q.id;
            fs::create_directories(archive);
            // A retry cannot replace a previously completed failure record.
            if(fs::exists(target))return;
            fs::create_directories(temporary);
            const auto write=[&](const fs::path &name,const std::string &text) {
                std::ofstream out(temporary/name,std::ios::binary);out<<text;out.close();
                require(bool(out),"cannot retain failure diagnostics");
            };
            const auto events=q.diagnostics?q.diagnostics->events.tail(32768):diagnostic(root/q.id/"events.log",32768);
            if(!events.empty())write("events-tail.log",events);
            std::ostringstream record;
            record<<"LEMO_QUERY_FAILURE 1\nadvisory 1\nquery "<<std::quoted(q.id)
                <<"\nmaster_session "<<std::quoted(master_session)
                <<"\nexecution_query "<<std::quoted(q.execution_id)
                <<"\nstate "<<std::quoted(q.state)<<"\nsqlstate "<<std::quoted(q.sqlstate)
                <<"\nphase "<<std::quoted(q.phase_name())<<"\ncreated_ms "<<q.created_ms<<"\nstarted_ms "<<q.started_ms
                <<"\nfinished_ms "<<q.finished_ms<<"\nerror "<<std::quoted(q.detail.substr(0,4096))
                <<"\nevents_tail_bytes "<<events.size()<<'\n';
            write("failure.txt",record.str());
            std::vector<std::pair<fs::file_time_type,fs::path>> records;
            for(const auto &entry:fs::directory_iterator(archive))if(entry.is_directory() && entry.path().filename().string().front()!='.')
                records.emplace_back(fs::last_write_time(entry.path()),entry.path());
            std::sort(records.begin(),records.end());
            for(size_t i=0;i+15<records.size();++i)fs::remove_all(records[i].second);
            fs::rename(temporary,target);
        } catch(...) {
            try {std::error_code ignored;fs::remove_all(log_root/"failures"/("."+q.id+".tmp"),ignored);}catch(...) {}
            // Diagnostics never prevent result release or change the original error.
            try {log_stderr("master", "query_service", "WARN", "failure_diagnostics_unavailable", "query failure diagnostics unavailable", {}, query_context(q));}catch(...) {}
        }
    }
    void report_cleanup_error(Query &q, const std::string &detail, std::unique_lock<std::mutex> &) {
        capture_log([&] {
            if(q.cleanup_reported && q.last_cleanup_error==detail)return;
            q.last_cleanup_error=detail;q.cleanup_reported=true;
            log_stderr("master", "query_service", "WARN", "query_cleanup_failed", detail, {}, query_context(q));
        });
    }
    void retire_query_files(const Query &snapshot) {
        fs::remove_all(root/snapshot.id);
        try {
            if (snapshot.diagnostics && !snapshot.diagnostics->owned_directory.empty())
                retire_log_files({snapshot.diagnostics->events}, snapshot.diagnostics->owned_directory);
        } catch (...) { note_log_capture_failure(); }
    }
    std::shared_ptr<master_detail::RemoteResultHandoff> remote_read_handoff(const std::string &request) const {
        // Use one lifecycle RPC budget for the whole failed publication. A
        // stalled owner must not multiply shutdown latency by partition count.
        using Clock = std::chrono::steady_clock;
        return std::make_shared<master_detail::RemoteResultHandoff>(
            [timeout = std::max(3000, options.rpc_timeout_ms), deadline = Clock::time_point{}]
            (const RemoteResultFile &file) mutable {
                const auto now = Clock::now();
                if (deadline == Clock::time_point{}) deadline = now + std::chrono::milliseconds(timeout);
                const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
                if (left <= 0) throw NetworkError("result cleanup deadline elapsed");
                return NetworkClient(file.owner, static_cast<int>(left)).release_result(file.incarnation, file.key);
            },
            [request](const RemoteResultFile &file, const char *reason) {
                capture_log([&] {
                    LogContext context;
                    context.request_id = request;
                    context.query_id = file.identity.query_id;
                    context.worker = file.owner.str();
                    context.incarnation = file.incarnation;
                    log_stderr("master", "query_service", "WARN", "remote_result_release_unconfirmed",
                        reason, {{"result_key", file.key}}, context);
                });
            });
    }
    void release(std::shared_ptr<Query> retained, std::unique_lock<std::mutex> &guard) {
        auto &q=*retained;
        require(!q.releasing,"query cleanup already in progress");
        if(q.archive_expiry) {
            const auto snapshot=q;q.releasing=true;guard.unlock();
            try {
                if(snapshot.archive_committed && now_ms()<snapshot.archive_expiry) {
                    // Detach the consumer, retaining the immutable files and quota.
                    if(snapshot.cursor)snapshot.cursor->close();
                    guard.lock();
                    if(q.cursor && !q.cursor_close_reported)query_event(q,"result_cursor_closed");
                    if(!q.consumer_detached)query_event(q,"result_consumer_detached");
                    if (q.cursor) q.closed_cursors.insert(q.cursor_id);
                    q.cursor.reset();q.fetching.reset();q.cursor_id.clear();q.cursor_closing=false;
                    queries.detach(q);
                    q.consumer_detached=true;q.release_requested=false;q.expired=false;q.releasing=false;return;
                }
                bool drained=true;
                for(auto file:snapshot.remote_files) {
                    file=current_result_owner(std::move(file));
                    NetworkClient client(file.owner,std::max(3000,options.rpc_timeout_ms));
                    if(!snapshot.archive_committed && !file.archive_worker.empty())client.archive_result(file.incarnation,file.key,snapshot.archive_expiry,true);
                    if(!client.release_result(file.incarnation,file.key))drained=false;
                }
                require(drained,"retained result deletion still draining; retry cleanup");
                consumption.journal->erase("q-" + snapshot.id);
                durable_metadata::erase(root / "result-history" / (snapshot.id + ".pb"));
                retire_query_files(snapshot);
            } catch (...) {
                if (!guard.owns_lock()) guard.lock();
                q.releasing = false;
                throw;
            }
            guard.lock();query_event(q,"query_released");queries.erase(q);return;
        }
        // A failed/retried release cannot reopen files that may already have
        // been partially removed.
        q.release_requested=true;wait_signal->notify();
        queue.erase(std::remove(queue.begin(),queue.end(),retained),queue.end());scheduling_queue.close(q.ticket);
        if(!q.finished_ms)q.finished_ms=now_ms();
        const auto snapshot=q;
        q.releasing=true;
        guard.unlock();
        wire::QueryObservation observed;
        try {
            // Diagnostics are advisory and cannot prevent payload cleanup.
            try {observed=observation(snapshot);} catch (...) {}
            retain_failure_diagnostics(snapshot);
            // Retain existing per-attempt evidence before ordinary release.
            // This sink is diagnostic only and never participates in recovery.

            // Local cleanup does not claim remote disk reclamation. Unconfirmed
            // releases keep Worker quota until its independent lease expires.
            for(const auto &owner:result_owners(snapshot)) {
                try {NetworkClient(owner.second,std::max(3000,options.rpc_timeout_ms))
                    .release_results(owner.first.second,snapshot.remote_files.front().identity.query_id);}
                catch(const std::exception &error) {
                    capture_log([&] {auto context=query_context(snapshot);context.worker=owner.second.str();context.incarnation=owner.first.second;
                        log_stderr("master","query_service","WARN","remote_result_release_unconfirmed",error.what(),{},context);});
                }
                catch (...) {query_event(snapshot,"remote_result_release_unconfirmed");}
            }
            retire_query_files(snapshot);
        } catch(const std::exception &e) {
            guard.lock();q.releasing=false;
            report_cleanup_error(q,e.what(),guard);
            throw;
        } catch (...) {
            guard.lock();q.releasing=false;
            report_cleanup_error(q,"unknown cleanup error",guard);
            throw;
        }
        guard.lock();
        try {
            observations.push_back({std::move(observed),snapshot.execution_plan});
            if(observations.size()>16)observations.pop_front();
        } catch (...) {}
        query_event(q,"query_released");
        queries.erase(q);
    }
    void cleanup_expired(const std::shared_ptr<Query> &q) {
        try {
            std::unique_lock<std::mutex> guard(mutex);
            auto found=queries.find(q->id);
            if(found==q && !q->releasing) {
                cancel_execution(*q,guard);
                // Closing waits for any current file reader, outside the registry lock.
                auto cursor=q->cursor;q->cursor_closing=true;
                guard.unlock();
                if(cursor)cursor->close();
                guard.lock();
                if(cursor && !q->cursor_close_reported){q->cursor_close_reported=true;query_event(*q,"result_cursor_closed");}
                found=queries.find(q->id);
                if(found==q && !q->execution &&
                    q->state!="running" && !q->releasing) release(found,guard);
            }
            q->cleanup_pending=false;
        } catch(const std::exception &e) {
            std::unique_lock<std::mutex> guard(mutex);
            q->cleanup_pending=false;
            report_cleanup_error(*q,e.what(),guard);
        } catch(...) {
            std::unique_lock<std::mutex> guard(mutex);
            q->cleanup_pending=false;
            report_cleanup_error(*q,"unknown cleanup error",guard);
        }
    }
    void sweep() {
        for(;;) {
            std::unique_lock<std::mutex> guard(mutex);
            wake.wait_for(guard,std::chrono::milliseconds(consumption.sweep_ms),[this]{return stopping;});
            if(stopping)return;
            const auto now=std::chrono::steady_clock::now();
            if(now>=next_session_cleanup) {
                next_session_cleanup = now + temporary_cleanup_interval;
                guard.unlock();runtime_session.sweep();guard.lock();
                if(stopping)return;
            }
            queries.wake_expired(now_ms());
            for (auto group : queries.monitored()) for (const auto &item : *group) {
                auto &q=*item.second;
                if(q.archive_expiry) {
                    for(auto it=q.renewing.begin();it!=q.renewing.end();) {
                        if(it->second.wait_for(std::chrono::milliseconds(0))==std::future_status::ready) {
                            const auto error=it->second.get();
                            if(!error.empty())q.detail=("retained result renewal: "+error).substr(0,4096);
                            it=q.renewing.erase(it);
                        } else ++it;
                    }
                    if(q.archive_committed && !q.consumer_detached && now<q.deadline && q.renewing.empty() &&
                        (q.renewal_due.empty() || q.renewal_due.begin()->first<=now)) {
                        const auto files=q.remote_files;const auto lease=consumption.lease_ms;
                        auto work=renewal_pool->submit([this,files,lease] {
                            try {
                                for(auto file:files) {
                                    file=current_result_owner(std::move(file));
                                    NetworkClient(file.owner,std::max(3000,options.rpc_timeout_ms)).renew_result(file.incarnation,file.key,lease);
                                }
                                return std::string{};
                            } catch(const std::exception &e){return std::string(e.what());}
                        });
                        if(work) {
                            q.renewing.emplace(0,work->share());q.renewal_due.clear();
                            q.renewal_due.emplace(now+std::chrono::milliseconds(std::max(10,consumption.lease_ms/3)),0);
                        }
                    }
                    if(q.cleanup_pending || q.releasing)continue;
                    const bool due=!q.archive_committed ||
                        (q.consumer_detached ? now_ms()>=q.archive_expiry : now>=q.deadline);
                    if(due && !q.execution && q.state!="running") {
                        auto work=cleanup_pool->submit([this,retained=item.second]{cleanup_expired(retained);});
                        if(work)q.cleanup_pending=true;
                    }
                    continue;
                }
                // Only in-flight receipts are inspected. The due index avoids
                // scanning every remote partition owner on every sweep.
                for(auto it=q.renewing.begin();it!=q.renewing.end();) {
                    if(it->second.wait_for(std::chrono::milliseconds(0))==std::future_status::ready) {
                        const auto error=it->second.get();
                        auto &owner=q.result_renewals.at(it->first);
                        capture_log([&] {
                            if(owner.renewal_error==error)return;
                            owner.renewal_error=error;
                            auto context=query_context(q);context.worker=owner.owner.str();context.incarnation=owner.incarnation;
                            log_stderr("master","query_service",error.empty()?"INFO":"WARN",
                                error.empty()?"result_lease_recovered":"result_lease_renewal_failed",error,{},context);
                        });
                        const auto next=now+std::chrono::milliseconds(error.empty()?consumption.result_renew_ms:
                            std::min(consumption.result_renew_ms,60000));
                        q.renewal_due.emplace(next,it->first);it=q.renewing.erase(it);
                        if(!error.empty())q.detail=("result lease renewal: "+error).substr(0,4096);
                    } else ++it;
                }
                // A query cannot fill the whole queue in one scan. Due owners
                // remain ordered for subsequent scans when admission is full.
                for(unsigned admitted=0;admitted<4 && !q.renewal_due.empty() && q.renewal_due.begin()->first<=now &&
                    !q.expired && !q.release_requested && now<q.deadline;++admitted) {
                    const auto index=q.renewal_due.begin()->second;
                    const auto &renewal=q.result_renewals.at(index);
                    const auto owner=renewal.owner;
                    const auto incarnation=renewal.incarnation,query=q.remote_files.front().identity.query_id;
                    const auto timeout=std::max(3000,options.rpc_timeout_ms);
                    auto work=renewal_pool->submit([owner,incarnation,query,timeout] {
                        try {NetworkClient(owner,timeout).renew_results(incarnation,query,3600000);return std::string{};}
                        catch(const std::exception &e) {return std::string(e.what());}
                    });
                    if(!work)break;
                    q.renewing.emplace(index,work->share());q.renewal_due.erase(q.renewal_due.begin());
                }
                // An in-process maintenance scheduler owns the query until it
                // finishes. Its polling interval is independent of client leases.
                if(q.maintenance && (q.state == "queued" || q.state == "running"))continue;
                if(q.publication_in_progress() || (!q.release_requested && !q.expired && now<q.deadline))continue;
                if(now>=q.deadline && !q.expired){q.expired=true;query_event(q,"query_expired");}
                if(q.cleanup_pending || q.releasing || (q.cancel_accepted && (q.execution || q.state=="running")))continue;
                auto work=cleanup_pool->submit([this,retained=item.second] {cleanup_expired(retained);});
                if(work)q.cleanup_pending=true;
            }
        }
    }
    static std::shared_ptr<const FetchResult> fetch_response(const std::shared_ptr<ResultCursor> &cursor,uint64_t sequence) {
        try {return std::make_shared<const FetchResult>(FetchResult{cursor->fetch_batch_shared(sequence),{}});}
        catch(const ResultFetchError &e) {return std::make_shared<const FetchResult>(FetchResult{{},e});}
        catch(const Cancelled &e) {return std::make_shared<const FetchResult>(FetchResult{{},ResultFetchError("57014",e.what())});}
    }
    // Internal maintenance may appear in diagnostics but has no client
    // consumer. Reject its ID before any lease renewal or wait admission.
    auto consumer_query(const std::string &id) {
        const auto found = queries.find(id);
        return found && found->internal_read ? nullptr : found;
    }

    // Both RPC submissions and internal maintenance reads enter the same
    // bounded FIFO. Roll back the ticket and registration on allocation failure.
    void enqueue(const std::shared_ptr<Query> &q) {
        renew(*q);
        queries.admit(q, queue.size());
        try {
            q->ticket = scheduling_queue.admit(q->id);
            queue.push_back(q);
        } catch (...) {
            if (q->ticket != UINT64_MAX) scheduling_queue.close(q->ticket);
            queries.erase(*q);
            throw;
        }
        query_state(*q);
        wake.notify_all();
    }

    Response handle(const std::string &command,const Request &call, FetchReply fetch_reply = {}, const PlanningCheck &check = {}) {
        Response response;
        if(command=="read_context") {
            require(bool(read_context),"read context unavailable");
            const auto &principal=call.principal;require(!principal.empty() && principal.size()<=256,"invalid frontend principal");
            const auto &names=call.names;require(!names.empty() && names.size()<=129,"invalid read context source count");
            std::set<std::string> distinct;
            for(const auto &name:names)require(!name.empty() && name.size()<=256 && distinct.insert(name).second,"invalid/duplicate source");
            if(check)check();
            auto bindings=read_context(names,principal,check);require(bindings.size()==names.size(),"read context source count");
            if(check)check();
            for(size_t i=0;i<names.size();++i){require(bindings[i].source_name==names[i],"read context source mismatch");
                *response.context.add_bindings()=protobuf::to_wire(bindings[i]);}
            return response;
        }
        if (command=="submit_plan" || command=="submit_write_plan" || command=="submit_cursor_plan") {
            const bool writing=command=="submit_write_plan";
            const bool partitioned = command == "submit_cursor_plan" || (!writing && bool(consumption.journal));
            require(!writing || bool(write_resolver),"write submission unavailable");
            require(bool(plan_resolver),"plan submission unavailable");
            if(writing)identity(call.operation);
            const auto partitions=call.partitions; require(valid_query_partitions(partitions),query_partitions_error);
            auto principal = call.principal;
            require(!principal.empty() && principal.size() <= 256, "invalid frontend principal");
            require(bool(call.plan) != bool(call.projection), "expected exactly one query plan");
            std::optional<NativeQuery> plan;
            std::optional<SourceBinding> target;
            if (call.projection) {
                require(command == "submit_cursor_plan" && projections.key, "unexpected projection submission");
            } else {
                plan=call.plan;validate_native_query(*plan);
                require(protobuf::to_wire(*plan).ByteSizeLong()<=512*1024,"query plan too large");
                // Preserve owned-value validation and size limits without retaining replay payloads.
                if(writing){require(call.target.has_value(),"missing INSERT target");target=call.target;
                    (void)encode_statement(StatementPlan{*plan,target,call.overwrite_partitions,call.cow_delete,call.cow_update,call.rewrite_files,call.rewrite_partition,call.overwrite_scope,call.import_files,call.preserve_import_file});}
                else (void)encode_native_query(*plan);
            }
            std::lock_guard<std::mutex> guard(mutex); require(!stopping,"Coordinator stopping");
            require(queries.can_admit(queue.size()),"query registry full");
            require(next_query_id<UINT64_MAX,"query identity exhausted");
            const auto id="q-"+query_namespace+"-"+std::to_string(++next_query_id);
            auto q=std::make_shared<Query>();q->id=id;q->partitions=partitions;
            q->partitioned_result=partitioned;q->plan=std::move(plan);q->projection=call.projection;q->insert_target=std::move(target);
            q->overwrite_partitions=call.overwrite_partitions;q->cow_delete=call.cow_delete;q->cow_update=call.cow_update;q->rewrite_files=call.rewrite_files;
            q->rewrite_partition=call.rewrite_partition;
            q->overwrite_scope=call.overwrite_scope;
            q->import_files=call.import_files;
            q->preserve_import_file=call.preserve_import_file;
            q->maintenance=call.maintenance;
            q->principal=std::move(principal);q->operation=call.operation;q->pg_receipt=call.pg_receipt;
            enqueue(q);response.id=id;
            response.state="accepted";return response;
        }
        if(command=="write_result") {
            const auto id=call.id;identity(id);
            std::lock_guard<std::mutex> guard(mutex);auto found=consumer_query(id);
            require(bool(found),"unknown write query");renew(*found);
            require(found->state=="succeeded" && found->write_result,"write not committed");
            response.write=protobuf::to_wire(*found->write_result);return response;
        }
        if(command=="sources") {
            for(const auto &s:catalog_sources){auto *item=response.sources.add_sources();item->set_source(s.source);item->set_endpoint(s.endpoint);item->set_table(s.table);}
            return response;
        }
        if(command=="observe") {
            int live_count=0;
            std::vector<std::shared_ptr<const PlanDescription>> descriptions;
            std::vector<std::shared_ptr<const NetworkCoordinator::Diagnostics>> log_snapshots;
            {
                std::lock_guard<std::mutex> guard(mutex);
                if (!compaction_mode.empty()) {
                    auto *monitor = response.observations.mutable_compaction();
                    monitor->set_mode(compaction_mode);
                    monitor->set_enabled(compaction_enabled);
                    if (const auto pid = compaction_pid ? compaction_pid() : 0) monitor->set_selector_pid(pid);
                    if (compaction_pending_tables) {
                        if (const auto count = compaction_pending_tables()) monitor->set_pending_tables(*count);
                    }
                    for (const auto &entry : queries.active()) {
                        const auto &query = *entry.second;
                        if (query.rewrite_files.empty()) continue;
                        if (query.state == "queued") monitor->set_queued(monitor->queued() + 1);
                        if (query.state == "running") monitor->set_running(monitor->running() + 1);
                    }
                }
                std::vector<const Query *> live;
                for (auto group : queries.all())
                    for (const auto &entry : *group) live.push_back(entry.second.get());
                const auto limit = std::min<size_t>(16, live.size());
                std::partial_sort(live.begin(), live.begin() + limit, live.end(), [](const Query *a, const Query *b) {
                    const auto priority = [](const Query &q) {
                        return !q.rewrite_files.empty() && (q.state == "queued" || q.state == "running");
                    };
                    if (priority(*a) != priority(*b)) return priority(*a);
                    return a->created_ms > b->created_ms;
                });
                live.resize(limit);
                response.observations.set_observed_at_ms(now_ms());
                for(const auto *q:live) {
                    *response.observations.add_queries()=observation_snapshot(*q);
                    descriptions.push_back(q->execution_plan);log_snapshots.push_back(q->diagnostics);
                }
                live_count=response.observations.queries_size();
                for(auto it=observations.rbegin();it!=observations.rend();++it) {
                    *response.observations.add_queries()=it->observation;
                    descriptions.push_back(it->plan);
                }
            }
            if (response.observations.has_compaction()) {
                const auto [reserved,limit] = registry.maintenance_slots(options.automatic_rewrite_percent);
                auto *monitor = response.observations.mutable_compaction();
                monitor->set_reserved_slots(reserved);
                monitor->set_slot_limit(limit);
            }
            // Advisory files may disappear during release. They never retain a
            // Query or hold up admission/cancellation under the registry lock.
            for(size_t i=0;i<descriptions.size();++i) {
                if(descriptions[i])response.observations.mutable_queries(i)->set_execution_plan(descriptions[i]->text());
                if(i<static_cast<size_t>(live_count))read_observation(*response.observations.mutable_queries(i),log_snapshots[i]);
            }
            return response;
        }
        if (command=="diagnostics") {
            std::ostringstream out;
            out << scheduling_queue.describe() << '\n' << registry.describe()<<"\nLEMO_LOGGING 1 "<<logging_status_json()
                << '\n' << task_scheduler->diagnostics();
            std::lock_guard<std::mutex> guard(mutex);

            size_t detached = 0;
            for (auto group : queries.all()) detached += std::count_if(group->begin(), group->end(), [](const auto &item) {
                const auto &q = *item.second;
                return q.archive_committed && q.consumer_detached && !q.cleanup_pending &&
                       !q.releasing && !q.cursor_closing && q.state == "succeeded";
            });
            out << "\nLEMO_DETACHED_RESULTS 1 " << detached;
            out << "\nLEMO_QUERIES 1 " << queries.size();
            for (auto group : queries.all()) for (const auto &item : *group) out << '\n' << std::quoted(item.first) << ' ' << item.second->state
                << ' ' << std::quoted(item.second->detail);
            response.diagnostics.set_text(out.str());return response;
        }
        if(command=="open_result" || command=="fetch_batch" || command=="close_result") {
            const auto id=call.id;identity(id);const auto cursor_id=call.cursor;identity(cursor_id);
            const auto limits=call.limits;const auto sequence=call.sequence;
            if(command=="open_result")limits.validate();
            std::shared_ptr<ResultCursor> cursor;
            {
                std::lock_guard<std::mutex> guard(mutex);
                require(!stopping,"Coordinator stopping");
                auto found=consumer_query(id);require(bool(found),"unknown query");auto &q=*found;
                if (command=="close_result" && q.closed_cursors.count(cursor_id)) {
                    response.state="closed";
                    return response;
                }
                if (command=="open_result") {
                    require(!q.closed_cursors.count(cursor_id) && q.closed_cursors.size()<4096,
                            "result cursor closed or history full");
                    require(!q.cursor || q.cursor->closed() || q.cursor_id==cursor_id, "result cursor conflict/closed");
                } else {
                    require(q.cursor && q.cursor_id==cursor_id,"unknown result cursor");
                }
                if(command!="close_result" || !q.archive_committed)renew(q);
                if(command=="open_result") {
                    require(q.state=="succeeded" && !q.result_schema.empty(),"typed result not ready");
                    if(q.cursor && q.cursor->closed() && !q.cursor_closing && !q.fetching && q.cursor_id != cursor_id) {
                        q.cursor.reset();q.cursor_id.clear();q.cursor_closing=false;
                    }
                    if(!q.cursor) {
                        int remote_read_timeout_ms = 0;
                        if(q.sealed_empty_result) {
                            q.cursor=std::make_shared<ResultCursor>(ResultDescriptor{q.key,q.result_schema,limits},
                                [columns=uint32_t(q.result_schema.size())](uint64_t sequence,const CancellationContext &cancelled) {
                                    cancelled();
                                    auto batch=std::make_shared<wire::ResultBatch>();
                                    batch->set_sequence(sequence);batch->set_columns(columns);batch->set_end(true);
                                    return std::shared_ptr<const wire::ResultBatch>(std::move(batch));
                                }, []{});
                        } else if(!q.remote_files.empty()) {
                            struct RemoteCursor {
                                std::vector<RemoteResultFile> files;
                                ResultDescriptor descriptor;
                                std::string id;
                                size_t index=0;
                                uint64_t sequence=0;
                                std::function<RemoteResultFile(RemoteResultFile)> resolve;
                                bool owner_resolved=false;
                                std::shared_ptr<PendingReaderClose> pending;
                                void drain_reader() {
                                    if (pending->id.empty()) return;
                                    const auto &file=files.at(pending->partition);
                                    for (unsigned attempt=0;;++attempt) {
                                        try {
                                            NetworkClient(file.owner,3000).close_result(file.incarnation,file.key,pending->id);
                                            pending->id.clear();
                                            return;
                                        } catch (const WorkerBusy &) { if (attempt==2) throw; }
                                          catch (const NetworkError &) { if (attempt==2) throw; }
                                        std::this_thread::sleep_for(std::chrono::milliseconds(20u << attempt));
                                    }
                                }
                                void close() noexcept {
                                    try { drain_reader(); }
                                    catch (...) {} // Next reader must drain this ID first. Release/expiry also retires it.
                                }
                                std::shared_ptr<const wire::ResultBatch> fetch(uint64_t outer,const CancellationContext &cancelled) {
                                    require(index<files.size(),"remote result exhausted");
                                    for(;;) {
                                        if(!owner_resolved) {
                                            if (!pending->id.empty()) {
                                                files.at(pending->partition)=resolve(files.at(pending->partition));
                                                drain_reader();
                                            }
                                            files[index]=resolve(files[index]);owner_resolved=true;
                                            pending->partition=index;
                                            pending->id=id;
                                        }
                                        const auto &file=files[index];auto local=descriptor;local.token=file.key;
                                        auto batch=NetworkClient(file.owner,master_detail::remote_result_rpc_timeout_ms).read_result(file.incarnation,file.key,id,sequence,local,cancelled);
                                        batch->set_sequence(outer);
                                        if(batch->end()) {drain_reader();++index;sequence=0;owner_resolved=false;batch->set_end(index==files.size());}
                                        else {require(sequence<UINT64_MAX,"remote result sequence exhausted");++sequence;}
                                        if(batch->end() || batch->rows_size() || batch->row_size())return std::shared_ptr<const wire::ResultBatch>(std::move(batch));
                                    }
                                }
                            };
                            auto remote=std::make_shared<RemoteCursor>();remote->files=q.remote_files;
                            if (!q.pending_close) q.pending_close=std::make_shared<PendingReaderClose>();
                            remote->pending=q.pending_close;
                            remote->descriptor={q.key,q.result_schema,limits};remote->id=cursor_id;
                            remote_read_timeout_ms = master_detail::remote_result_rpc_timeout_ms;
                            remote->resolve=[this](RemoteResultFile file){return current_result_owner(std::move(file));};
                            q.cursor=std::make_shared<ResultCursor>(remote->descriptor,
                                [remote](uint64_t sequence,const CancellationContext &cancelled){return remote->fetch(sequence,cancelled);},[remote]{remote->close();});
                        } else {
                            require(!q.partitioned_result,"remote result selection missing");
                            if(!result_instance)result_instance=std::make_shared<DuckDBInstance>((root/"result-spill").string(),ExecutorResources{1,64000000,{}});
                            const auto path = q.result_path.empty() ? root/q.id/"result.parquet" : q.result_path;
                            // Check the original local receipt on the fetch pool, outside the query lock.
                            auto acquire = [path, bytes=q.bytes, sha=q.sha256](size_t, const std::function<void()> &check) {
                                const auto actual = fingerprint_local_file(path, check);
                                require(actual.bytes == bytes && actual.sha256 == sha, "local result fingerprint differs");
                                return path.string();
                            };
                            q.cursor=std::make_shared<ResultCursor>(result_instance,std::vector<std::string>{path.string()},
                                ResultDescriptor{q.key,q.result_schema,limits},std::move(acquire));
                        }
                        q.cursor_id=cursor_id;
                        q.cursor_close_reported=false;q.result_eof_reported=false;q.last_fetch_error.clear();
                        query_event(q,"result_cursor_opened",remote_read_timeout_ms);
                    }
                    require(q.cursor_id==cursor_id && !q.cursor_closing && !q.cursor->closed() &&
                        q.cursor->descriptor().limits.rows==limits.rows && q.cursor->descriptor().limits.bytes==limits.bytes,"result cursor conflict/closed");
                }
                require(q.cursor && q.cursor_id==cursor_id,"unknown result cursor");cursor=q.cursor;
                if(command=="close_result") {
                    if (call.retain_ms) {
                        require(call.retain_ms <= 7u*24*3600000 && q.result_eof_reported,
                                "result retention requires completed consumption and a valid deadline");
                        if (!q.archive_committed && !q.cursor_closing && !cursor->closed()) {
                            q.retained_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(call.retain_ms);
                            q.deadline = std::max(q.deadline, q.retained_until);
                        }
                    }
                    q.cursor_closing=true;
                }
                if(command=="fetch_batch") {
                    const auto deliver=[&](const FetchResult &result) {
                        if(fetch_reply) {fetch_reply(result);return pending(sequence);}
                        return fetched(result,sequence);
                    };
                    if(q.cursor_closing || cursor->closed())return deliver(FetchResult{{},ResultFetchError("57014","cursor closed")});
                    auto operation=q.fetching;
                    if(operation) {
                        require(q.fetching_sequence==sequence,"another result sequence is pending");
                        if(operation->reply.wait_for(std::chrono::milliseconds(0))==std::future_status::ready) {
                            q.fetching.reset();const auto result=operation->reply.get();fetch_event(q,*result,sequence);return deliver(*result);
                        }
                    } else {
                        operation=std::make_shared<FetchOperation>();
                        auto retained=found;
                        auto work=fetch_pool->submit([cursor,sequence,trace=current_rpc_trace_parent()] {
                            RpcTraceContext trace_context(trace);
                            try {return fetch_response(cursor,sequence);}
                            catch(...) {return std::make_shared<const FetchResult>(FetchResult{{},{},std::current_exception()});}
                        },[this,retained,operation,sequence,cursor] {
                            std::vector<FetchReply> waiters;
                            std::shared_ptr<const FetchResult> result;
                            {
                                std::lock_guard<std::mutex> guard(mutex);
                                result=operation->reply.get();waiters.swap(operation->waiters);
                                if(!waiters.empty() && retained->fetching==operation)retained->fetching.reset();
                                if(retained->cursor_closing || retained->cursor!=cursor || cursor->closed())
                                    result=std::make_shared<const FetchResult>(FetchResult{{},ResultFetchError("57014","cursor closed")});
                                if(retained->cursor==cursor)fetch_event(*retained,*result,sequence);
                                // Publication and the close fence share this mutex;
                                // no Worker I/O or wait occurs while it is held.
                                for(auto &reply:waiters)reply(*result);
                            }
                        });
                        if(!work) {
                            if(fetch_reply)throw WorkerBusy("result fetch queue full or stopping");
                            return pending(sequence);
                        }
                        operation->reply=work->share();q.fetching_sequence=sequence;q.fetching=operation;
                    }
                    if(fetch_reply)operation->waiters.push_back(std::move(fetch_reply));
                    return pending(sequence);
                }
            }
            if(command=="open_result"){response.descriptor=protobuf::to_wire(cursor->descriptor());return response;}
            cursor->close();
            {std::lock_guard<std::mutex> lock(mutex);const auto found=consumer_query(id);
                if(found && found->cursor==cursor) {
                    found->closed_cursors.insert(cursor_id);
                    found->fetching.reset();found->cursor_closing=false;
                    if(!found->cursor_close_reported) {
                        found->cursor_close_reported=true;
                        query_event(*found,"result_cursor_closed");
                    }
                }
            }
            response.state="closed";return response;
        }
        require(command=="status" || command=="query_status" || command=="cancel" || command=="release","unknown command");
        const auto id=call.id; identity(id);
        std::unique_lock<std::mutex> guard(mutex,std::defer_lock);
        if(command=="query_status") {
            // Contention is a retryable transport condition, never a Query
            // terminal state or a successful consumer renewal.
            if(!guard.try_lock())throw WorkerBusy("query status registry busy; retry the same query");
        } else guard.lock();
        const auto found=consumer_query(id);
        require(bool(found),"unknown query (released or expired)"); auto &q=*found;
        if(command=="status" || command=="query_status")renew(q);
        if (command=="release") {
            require(q.state=="succeeded" || q.state=="failed" || q.state=="cancelled", "query is not terminal");
            require(!q.execution,"query cleanup still in progress");
            require(!q.cursor || q.cursor->closed(),"query result cursor still open");
            release(found,guard);
            {response.state="released";return response;}
        }
        if (command=="cancel") {response.state=cancel_execution(q,guard)?"accepted":"terminal";return response;}
        if(command=="query_status"){response.status=status_value(q);return response;}
        response.artifact.set_state(q.state);response.artifact.set_detail(q.detail);response.artifact.set_key(q.key);
        response.artifact.set_bytes(q.bytes);response.artifact.set_sha256(q.sha256);
        response.artifact.set_sealed_empty(q.sealed_empty_result);
        if(q.sealed_empty_result)*response.artifact.mutable_empty_result()=protobuf::to_wire(ResultDescriptor{q.key,q.result_schema,{}});
        return response;
    }
    grpc::ServerUnaryReactor *submit_read(grpc::CallbackServerContext *context,
            const wire::SubmitPlanRequest *request, wire::QuerySubmission *response, bool cursor) {
        return server->dispatch(context, [this, context, request, response, cursor] {
            require(request->ByteSizeLong() <= 1024 * 1024, "cluster request too large");
            Request call;
            call.partitions = request->partitions();
            call.principal = request->principal();
            if (request->has_projection()) {
                require(cursor && projections.key && request->submission_version() == 2 && !request->has_plan(),
                    "unsupported DuckDB projection submission");
                call.projection = projection_tickets.consume(*projections.key, request->projection(),
                    call.principal, call.partitions, false);
                if (context->IsCancelled()) throw Cancelled();
            } else {
                require(request->submission_version() == 1 && request->has_plan(), "unsupported query submission version");
                call.plan = protobuf::from_wire(request->plan());
            }
            const auto value = handle(cursor ? "submit_cursor_plan" : "submit_plan", call);
            response->set_query_id(value.id);
        }, RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *SubmitPlan(grpc::CallbackServerContext *context,
        const wire::SubmitPlanRequest *request, wire::QuerySubmission *response) override {
        return submit_read(context, request, response, false);
    }
    grpc::ServerUnaryReactor *SubmitCursorPlan(grpc::CallbackServerContext *context,
        const wire::SubmitPlanRequest *request, wire::QuerySubmission *response) override {
        return submit_read(context, request, response, true);
    }
    grpc::ServerUnaryReactor *SubmitWritePlan(grpc::CallbackServerContext *context,
        const wire::SubmitWritePlanRequest *request, wire::QuerySubmission *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            require((request->submission_version()==1 && request->overwrite_partitions().empty()) ||
                    (request->submission_version()==2 && !request->overwrite_partitions().empty()) ||
                    request->submission_version()==3 || request->submission_version()==4 || request->submission_version()==5 || request->submission_version()==6 || request->submission_version()==7 || request->submission_version()==8 || request->submission_version()==9 || request->submission_version()==10,
                    "unsupported write submission version");
            Request call;
            const bool importing = request->submission_version() == 9 || request->submission_version() == 10;
            require((request->submission_version()==10)==request->preserve_import_file(),"invalid preserved import envelope");
            call.preserve_import_file=request->preserve_import_file();
            require(!importing || (wire_text::valid_key(request->operation_id()) &&
                request->operation_id().size() <= 80), "invalid import operation identity");
            require(importing == !request->import_files().empty() && request->import_files_size() <= 10000,
                "invalid import envelope");
            call.import_files.assign(request->import_files().begin(), request->import_files().end());
            const bool typed_overwrite = request->submission_version() == 8;
            require(typed_overwrite == request->has_overwrite_scope(), "invalid typed overwrite envelope");
            if (typed_overwrite) {
                require(request->overwrite_partitions().empty(), "typed overwrite cannot combine legacy keys");
                call.overwrite_scope = protobuf::from_wire(request->overwrite_scope());
            }
            call.cow_update = request->submission_version() == 5;
            const bool partition_rewrite = request->submission_version()==7;
            require(partition_rewrite == request->has_rewrite_partition(), "invalid rewrite partition envelope");
            if (partition_rewrite) call.rewrite_partition = request->rewrite_partition();
            require((request->submission_version()==6 || partition_rewrite) == !request->rewrite_files().empty() &&
                request->rewrite_files_size() <= 32, "invalid rewrite envelope");
            call.rewrite_files.assign(request->rewrite_files().begin(),request->rewrite_files().end());
            const bool deleting = request->submission_version() == 4 || call.cow_update;
            require(deleting == request->has_cow_delete() && (deleting || typed_overwrite || !request->pg_receipt()), "invalid DELETE envelope");
            if (deleting) call.cow_delete = StatementPlan::DeleteEquality{request->cow_delete().field_id(),request->cow_delete().value()};
            call.pg_receipt = request->submission_version() == 3 || request->pg_receipt();
            call.overwrite_partitions.assign(request->overwrite_partitions().begin(),request->overwrite_partitions().end());
            call.operation=request->operation_id();call.partitions=request->partitions();call.principal=request->principal();call.plan=protobuf::from_wire(request->query());call.target=protobuf::from_wire(request->target());
            const auto value=handle("submit_write_plan",call);response->set_query_id(value.id);
        },RpcDispatch::Control);
    }
    template<class Reply,class Action>
    static void metadata_reply(Reply *response,Action action) {
        const auto fail=[&](const std::string &state,const std::string &message) {
            response->Clear();response->mutable_error()->set_sqlstate(state);
            response->mutable_error()->set_message(message.substr(0,4096));
        };
        try {action();}
        catch(const ClusterQueryError &e){fail(e.sqlstate,e.what());}
        catch(const ResultFetchError &e){fail(e.sqlstate,e.what());}
        catch(const std::invalid_argument &e){fail("0A000",e.what());}
        catch(const std::bad_alloc &){fail("53200","metadata allocation failed");}
        catch(const std::exception &e){fail("XX000",e.what());}
    }
    struct MetadataPlanningCall final : grpc::ServerUnaryReactor {
        CancellationSource cancellation;
        void OnCancel() override { cancellation.cancel(); }
        void OnDone() override { delete this; }
    };
    template<bool structured_errors = true, class Reply, class Action>
    grpc::ServerUnaryReactor *dispatch_metadata_planning(grpc::CallbackServerContext *context,
            Reply *response, Action action) {
        auto *reactor = new MetadataPlanningCall;
        grpc::Status status;
        try {
            // Admission and shutdown share the registry fence, without waiting
            // for it on a gRPC callback thread.
            std::unique_lock<std::mutex> guard(mutex, std::try_to_lock);
            if (!guard.owns_lock()) throw WorkerBusy("metadata planning registry busy; retry");
            if (stopping) throw NetworkError("query service stopping");
            auto check = CancellationContext([context] {
                if (context->IsCancelled()) throw Cancelled();
            }).with(reactor->cancellation.token())
                .with(metadata_planning_stop.token());
            auto work = metadata_planning_pool->submit([response, reactor, action=std::move(action), check,
                    trace=transport_detail::server_rpc_trace_parent(context)] {
                RpcTraceContext trace_context(trace);
                grpc::Status status;
                try {
                    const auto execute=[&] {check();action(check);check();};
                    if constexpr(structured_errors) {
                        metadata_reply(response, [&] {
                            try {execute();}
                            catch (const Cancelled &error) {throw ClusterQueryError("57014",error.what());}
                        });
                    } else {
                        // ReadContext has no error payload. Preserve its existing
                        // transport error mapping, discarding any cancelled result.
                        try {execute();}
                        catch(const Cancelled &error) {status={grpc::StatusCode::CANCELLED,error.what()};}
                        catch(const RpcStatusError &error) {status=error.status;}
                        catch(const WorkerBusy &error) {status={grpc::StatusCode::RESOURCE_EXHAUSTED,error.what()};}
                        catch(const NetworkError &error) {status={grpc::StatusCode::UNAVAILABLE,error.what()};}
                        catch(const std::exception &error) {status={grpc::StatusCode::INVALID_ARGUMENT,error.what()};}
                        if(!status.ok())response->Clear();
                    }
                } catch (...) { response->Clear();status={grpc::StatusCode::INTERNAL,"unknown metadata planning failure"}; }
                reactor->Finish(status);
            });
            if (!work) throw WorkerBusy("metadata planning queue full; retry");
            return reactor;
        } catch (const WorkerBusy &error) { status={grpc::StatusCode::RESOURCE_EXHAUSTED,error.what()}; }
        catch (const NetworkError &error) { status={grpc::StatusCode::UNAVAILABLE,error.what()}; }
        catch (const std::exception &error) { status={grpc::StatusCode::INTERNAL,error.what()}; }
        catch (...) { status={grpc::StatusCode::INTERNAL,"unknown metadata planning admission failure"}; }
        reactor->Finish(status);
        return reactor;
    }
    // Metadata-only calls never create a Query, admission ticket or Worker task.
    grpc::ServerUnaryReactor *DescribeNative(grpc::CallbackServerContext *context,
        const wire::NativeDescribeRequest *request,wire::NativeDescribeResponse *response) override {
        return dispatch_metadata_planning(context,response,[this,request,response](const PlanningCheck &check) {
            require(bool(native_describe),"native description unavailable");
            require(!request->principal().empty() && request->principal().size()<=256,"invalid frontend principal");
            require(request->analysis().size()<=512*1024,"native analysis request too large");
            auto analysis=decode_native_analysis(request->analysis());
            {std::lock_guard<std::mutex> guard(mutex);if(stopping)throw Cancelled();}
            auto result=encode_native_analysis_result(native_describe(analysis,request->principal(),check));
            require(result.size()<=512*1024,"native analysis response too large");
            response->set_result(std::move(result));
        });
    }
    grpc::ServerUnaryReactor *CheckShuffleOutput(grpc::CallbackServerContext *context,
        const wire::ShuffleBlockIdentity *request,wire::ShuffleOutputStatus *response) override {
        return server->dispatch(context,[this,request,response] {
            std::shared_ptr<NetworkCoordinator> execution;
            {
                std::lock_guard<std::mutex> guard(mutex);
                require(!stopping,"Coordinator stopping");
                for (const auto &entry : queries.active()) if (entry.second->execution &&
                    entry.second->execution->query_id() == request->producer().query_id()) {
                    execution = entry.second->execution; break;
                }
            }
            require(bool(execution),"unknown/retired Shuffle query");
            response->set_state(static_cast<uint32_t>(execution->check_shuffle_output(protobuf::from_wire(*request))));
        });
    }
    grpc::ServerUnaryReactor *ShuffleMetadata(grpc::CallbackServerContext *context,
        const wire::ShuffleMetadataRequest *request,wire::ShuffleMetadataPage *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->count() && request->count() <= 128,"invalid Shuffle metadata page size");
            std::shared_ptr<NetworkCoordinator> execution;
            {
                std::lock_guard<std::mutex> guard(mutex);
                require(!stopping,"Coordinator stopping");
                for (const auto &entry : queries.active()) if (entry.second->execution &&
                    entry.second->execution->query_id() == request->query()) {
                    execution = entry.second->execution; break;
                }
            }
            require(bool(execution),"unknown/retired Shuffle query");
            ShuffleMetadataRequest call{request->query(),protobuf::from_wire(request->read()),request->offset(),request->count()};
            const auto page = execution->shuffle_metadata(call);
            response->set_snapshot(page.snapshot); response->set_offset(page.offset); response->set_total(page.total);
            for (const auto &block : page.blocks) *response->add_blocks() = protobuf::to_wire(block);
        });
    }
    grpc::ServerUnaryReactor *ExplainPlan(grpc::CallbackServerContext *context,
        const wire::PlanExplanationRequest *request,wire::PlanExplanationResponse *response) override {
        return dispatch_metadata_planning(context,response,[this,request,response](const PlanningCheck &check) {
            require(bool(plan_resolver),"plan explanation unavailable");
            require(!request->principal().empty() && request->principal().size()<=256,"invalid frontend principal");
            require(valid_query_partitions(request->partitions()),query_partitions_error);
            require(request->plan().size()<=512*1024,"plan explanation request too large");
            std::optional<NativeQuery> plan;
            std::shared_ptr<const VerifiedProjection> projection;
            if (request->has_projection()) {
                require(projections.key && request->plan().empty() && request->ByteSizeLong() <= 1024 * 1024,
                    "invalid DuckDB projection explanation");
                check();
                projection = projection_tickets.consume(*projections.key, request->projection(),
                    request->principal(), request->partitions(), true);
            } else {
                plan = decode_native_query(request->plan());
            }
            {std::lock_guard<std::mutex> guard(mutex);if(stopping)throw Cancelled();}
            std::string description = "planning_path native\nfallback disabled (explicit path selection)\n"
                "worker_capabilities not_checked (validated before dispatch)\n";
            try {
                auto compiled = projection ?
                    projections.compile(*projection, request->partitions(), request->principal(), check) :
                    plan_resolver(plan.value(), request->partitions(), request->principal(), check);
                if(compiled.lifecycle)compiled.lifecycle->finish(false);
                const auto inspected=make_plan_snapshot_from_validation(std::move(static_cast<ExecutionPlan &>(compiled)),"explain",compiled.validation);
                const auto policy = projection ? resolve_dialect_policy(SqlDialect::Default) : plan->resolve_policy();
                if (projection) description += "input duckdb_projection_v" +
                    std::to_string(projection_wire::version) + "\n";
                const auto marker = policy.profile.marker;
                description += "udf_policy dialect=";
                description += marker.empty() ? "default" : marker;
                switch (policy.source) {
                case DivisionSource::Session: description += " source=session"; break;
                case DivisionSource::Dialect: description += " source=dialect"; break;
                case DivisionSource::SparkAnsi: description += " source=spark.sql.ansi.enabled"; break;
                }
                switch (policy.division) {
                case DivisionPolicy::Native: description += " division=native\n"; break;
                case DivisionPolicy::Null: description += " division=null\n"; break;
                case DivisionPolicy::Error: description += " division=error\n"; break;
                }
                describe_comparison_policy(description, policy.profile.comparison);
                if (compiled.native_job && compiled.native_job->fragment) description += "read_path fragment\n";
                description += compiled.udf_bindings;
                description += describe_plan(*inspected);
            } catch (const RangeSamplingRequired &pending) {
                description += "range_boundaries pending execution-time sampling\n";
                description += pending.physical_plan;
            } catch (const SubqueryPreparationRequired &pending) {
                description += "subquery_result pending execution-time preparation\n";
                description += pending.physical_plan;
            }
            require(description.size()<=512*1024 && description.find('\0')==std::string::npos,"plan explanation size/NUL");
            response->set_description(description);
        });
    }
    grpc::ServerUnaryReactor *LookupWriteReceipt(grpc::CallbackServerContext *context,
        const wire::WriteReceiptRequest *request, wire::WriteReceiptResponse *response) override {
        return dispatch_metadata_planning(context,response,[this,request,response](const PlanningCheck &check) {
            require(request->ByteSizeLong() <= 1024, "write receipt request too large");
            if (!write_receipt) throw ClusterQueryError("0A000", "write receipt lookup unavailable");
            identity(request->operation());
            require(!request->principal().empty() && request->principal().size() <= 256,
                "invalid frontend principal");
            const auto result = write_receipt(request->operation(), request->principal(),check);
            require(result.size() <= 64 * 1024 && response->ParseFromString(result),
                "invalid write receipt response");
        });
    }
    grpc::ServerUnaryReactor *SchemaControl(grpc::CallbackServerContext *context,const wire::SchemaControlRequest *request,wire::SchemaControlResponse *response) override {
        return server->dispatch(context,[this,request,response]{metadata_reply(response,[&]{
            if(!schema_resolver)throw ClusterQueryError("0A000","Schema control unavailable");
            require(request->ByteSizeLong()<=1024*1024,"Schema control request too large");
            auto result=schema_resolver(request->SerializeAsString());require(result.size()<=1024*1024 && response->ParseFromString(result),"invalid Schema control response");
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ReadContext(grpc::CallbackServerContext *context,
        const wire::ReadContextRequest *request, wire::ReadContextResponse *response) override {
        return dispatch_metadata_planning<false>(context,response,[this,request,response](const PlanningCheck &check) {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.principal=request->principal();call.names={request->sources().begin(),request->sources().end()};
            const auto value=handle("read_context",call,{},check);*response=value.context;
            if (projections.key && request->has_projection() &&
                    valid_query_partitions(request->projection().partitions()) &&
                    projections.accepts(request->projection().partitions())) {
                check();
                projection_tickets.offer(*projections.key, *request, *response);
            }
        });
    }
    static bool terminal(const Query &q) {
        return q.state=="succeeded" || q.state=="failed" || q.state=="cancelled";
    }
    static wire::QueryStatus status_value(const Query &q) {
        return protobuf::to_wire(lemo::QueryStatus{q.id,q.state,q.phase_name(),
            q.state=="cancelled"?"57014":q.state=="failed"?q.sqlstate:"",q.detail});
    }
    void complete_query_waits() {
        for(;;) {
            auto next=std::chrono::steady_clock::time_point::max();
            bool stop=false;
            std::vector<std::pair<QueryWait *,grpc::Status>> completed;
            {
                std::lock_guard<std::mutex> guard(mutex);
                stop=stopping;
                const auto now=std::chrono::steady_clock::now();
                for(auto it=query_waits.begin();it!=query_waits.end();) {
                    auto *wait=*it;grpc::Status status;bool ready=true;
                    const auto found=consumer_query(wait->id);
                    if(wait->context->IsCancelled())status={grpc::StatusCode::CANCELLED,"query wait cancelled"};
                    else if(stop)status={grpc::StatusCode::UNAVAILABLE,"query service stopping"};
                    else if(!found || found->expired || found->release_requested)
                        status={grpc::StatusCode::INVALID_ARGUMENT,"query released or consumption lease expired"};
                    else if(terminal(*found) || now>=wait->until)*wait->response=status_value(*found);
                    else {ready=false;next=std::min(next,wait->until);}
                    if(ready){completed.emplace_back(wait,status);it=query_waits.erase(it);}else ++it;
                }
            }
            // Reactor callbacks and message delivery never run under the query lock.
            for(auto &reply:completed)reply.first->Finish(std::move(reply.second));
            if(stop)return;
            std::unique_lock<std::mutex> guard(wait_signal->mutex);
            wait_signal->wake.wait_until(guard,next,[this]{return wait_signal->notified;});
            wait_signal->notified=false;
        }
    }
    grpc::ServerUnaryReactor *WaitQuery(grpc::CallbackServerContext *context,
        const wire::WaitQueryRequest *request,wire::QueryStatus *response) override {
        auto *reactor=new QueryWait(context,response,request->request_id(),wait_signal);
        if (!restored.load()) {
            reactor->Finish({grpc::StatusCode::UNAVAILABLE, "restoring result journals"});
            return reactor;
        }
        grpc::Status status;
        try {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            identity(request->request_id());
            require(request->wait_ms()>0 && request->wait_ms()<=1000,"query wait must be 1..1000ms");
            std::unique_lock<std::mutex> guard(mutex,std::try_to_lock);
            if(!guard.owns_lock())throw WorkerBusy("query wait registry busy; retry the same query");
            if(context->IsCancelled())status={grpc::StatusCode::CANCELLED,"query wait cancelled"};
            else if(stopping)status={grpc::StatusCode::UNAVAILABLE,"query service stopping"};
            else {
                const auto found=consumer_query(request->request_id());
                require(bool(found),"unknown query (released or expired)");
                auto &q=*found;
                const auto peers=std::count_if(query_waits.begin(),query_waits.end(),[&](const auto *wait){return wait->id==q.id;});
                if(query_waits.size()>=128 || peers>=4)throw WorkerBusy("query wait admission full; retry the same query");
                renew(q); // Only successful admission renews; an outstanding wait is not a keepalive.
                if(terminal(q))*response=status_value(q);
                else {
                    reactor->until=std::chrono::steady_clock::now()+std::chrono::milliseconds(
                        std::min<uint32_t>(request->wait_ms(),consumption.lease_ms/3));
                    query_waits.push_back(reactor);wait_signal->notify();return reactor;
                }
            }
        } catch(const WorkerBusy &error) {status={grpc::StatusCode::RESOURCE_EXHAUSTED,error.what()};}
        catch(const std::exception &error) {status={grpc::StatusCode::INVALID_ARGUMENT,error.what()};}
        catch(...) {status={grpc::StatusCode::INTERNAL,"unknown query wait failure"};}
        reactor->Finish(status);return reactor;
    }
    grpc::ServerUnaryReactor *QueryStatus(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::QueryStatus *response) override {
        // Like Health, this reaction must never wait for role work. The handler
        // only try-locks the registry and copies bounded status metadata. In
        // particular it must not queue behind cancellation or scheduler notices
        // in the lifecycle pool: those can wait for an execution fence.
        auto *reactor=context->DefaultReactor();
        if (!restored.load()) {
            reactor->Finish({grpc::StatusCode::UNAVAILABLE, "restoring result journals"});
            return reactor;
        }
        grpc::Status status;
        if(context->IsCancelled())status={grpc::StatusCode::CANCELLED,"status request cancelled"};
        else try {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("query_status",call);*response=value.status;
        } catch(const WorkerBusy &error) {
            status={grpc::StatusCode::RESOURCE_EXHAUSTED,error.what()};
        } catch(const std::exception &error) {
            status={grpc::StatusCode::INVALID_ARGUMENT,error.what()};
        } catch(...) {
            status={grpc::StatusCode::INTERNAL,"unknown status handler failure"};
        }
        reactor->Finish(status);return reactor;
    }
    grpc::ServerUnaryReactor *QueryArtifact(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::QueryArtifact *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("status",call);*response=value.artifact;
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *CancelQuery(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("cancel",call);response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *ReleaseQuery(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::Ack *response) override {
        auto *reactor=context->DefaultReactor();
        if (!restored.load()) {
            reactor->Finish({grpc::StatusCode::UNAVAILABLE, "restoring result journals"});
            return reactor;
        }
        grpc::Status status;
        try {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            identity(request->request_id());
            // Admission is short and never waits for the registry. Shutdown
            // publishes stopping under this mutex before draining cleanup_pool.
            std::unique_lock<std::mutex> guard(mutex,std::try_to_lock);
            if(!guard.owns_lock())throw WorkerBusy("query release registry busy; retry the same query");
            if(stopping)throw NetworkError("query service stopping");
            auto work=cleanup_pool->submit([this,context,request,response,reactor,
                    trace=transport_detail::server_rpc_trace_parent(context)] {
                RpcTraceContext trace_context(trace);
                grpc::Status status;
                try {
                    // Like transport dispatch, a cancelled queued request has
                    // not accepted release. An in-progress cleanup still owns
                    // its original completion and failure handling.
                    if(context->IsCancelled())status={grpc::StatusCode::CANCELLED,"release cancelled before dispatch"};
                    else {
                        Request call;call.id=request->request_id();
                        const auto value=handle("release",call);response->set_state(value.state);
                    }
                } catch(const RpcStatusError &error) {status=error.status;}
                catch(const WorkerBusy &error) {status={grpc::StatusCode::RESOURCE_EXHAUSTED,error.what()};}
                catch(const NetworkError &error) {status={grpc::StatusCode::UNAVAILABLE,error.what()};}
                catch(const std::exception &error) {status={grpc::StatusCode::INVALID_ARGUMENT,error.what()};}
                catch(...) {status={grpc::StatusCode::INTERNAL,"unknown query release failure"};}
                reactor->Finish(status);
            });
            if(!work)throw WorkerBusy("query release cleanup queue full; retry the same query");
            return reactor;
        } catch(const WorkerBusy &error) {status={grpc::StatusCode::RESOURCE_EXHAUSTED,error.what()};}
        catch(const NetworkError &error) {status={grpc::StatusCode::UNAVAILABLE,error.what()};}
        catch(const std::exception &error) {status={grpc::StatusCode::INVALID_ARGUMENT,error.what()};}
        catch(...) {status={grpc::StatusCode::INTERNAL,"unknown query release admission failure"};}
        reactor->Finish(status);return reactor;
    }
    grpc::ServerUnaryReactor *WriteResult(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::WriteResult *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("write_result",call);*response=value.write;
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *OpenResult(grpc::CallbackServerContext *context,
        const wire::OpenResultRequest *request, wire::ResultDescriptor *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();call.cursor=request->cursor_id();call.limits={request->limits().rows(),request->limits().bytes()};
            const auto value=handle("open_result",call);*response=value.descriptor;
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *FetchBatch(grpc::CallbackServerContext *context,
        const wire::FetchBatchRequest *request, wire::FetchBatchResponse *response) override {
        auto *reactor=context->DefaultReactor();
        if (!restored.load()) {
            reactor->Finish({grpc::StatusCode::UNAVAILABLE, "restoring result journals"});
            return reactor;
        }
        // Admission covers the entire deferred reply, independently of control
        // RPC threads. Reads stay on the existing bounded fetch pool.
        if(fetch_rpc_count.fetch_add(1)>=64) {
            --fetch_rpc_count;reactor->Finish({grpc::StatusCode::RESOURCE_EXHAUSTED,"too many pending result fetches"});return reactor;
        }
        auto finish=[this,context,reactor,response](const FetchResult &result,uint64_t sequence) {
            grpc::Status status;
            try {
                if(context->IsCancelled())status={grpc::StatusCode::CANCELLED,"result fetch cancelled"};
                else *response=fetched(result,sequence).fetch;
            } catch(const NetworkError &e) {status={grpc::StatusCode::UNAVAILABLE,e.what()};}
            catch(const std::exception &e) {status={grpc::StatusCode::INVALID_ARGUMENT,e.what()};}
            catch(...) {status={grpc::StatusCode::INTERNAL,"unknown fetch failure"};}
            --fetch_rpc_count;reactor->Finish(status);
        };
        try {
            RpcTraceContext trace_context(transport_detail::server_rpc_trace_parent(context));
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();call.cursor=request->cursor_id();call.sequence=request->sequence();
            const auto value=handle("fetch_batch",call,[finish,sequence=call.sequence](const FetchResult &result) {finish(result,sequence);});
            if(!value.fetch.has_pending()) {
                *response=value.fetch;--fetch_rpc_count;reactor->Finish(grpc::Status::OK);
            }
        } catch(const WorkerBusy &e) {--fetch_rpc_count;reactor->Finish({grpc::StatusCode::RESOURCE_EXHAUSTED,e.what()});}
        catch(const std::exception &e) {--fetch_rpc_count;reactor->Finish({grpc::StatusCode::INVALID_ARGUMENT,e.what()});}
        return reactor;
    }

    grpc::ServerUnaryReactor *CloseResult(grpc::CallbackServerContext *context,
        const wire::CloseResultRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();call.cursor=request->cursor_id();
            call.retain_ms=request->retain_ms();
            const auto value=handle("close_result",call);response->set_state(value.state);
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *Diagnostics(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::DiagnosticResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;
            const auto value=handle("diagnostics",call);*response=value.diagnostics;
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *Sources(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::SourcesResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;
            const auto value=handle("sources",call);*response=value.sources;
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *Observe(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::ObservationsResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;
            const auto value=handle("observe",call);*response=value.observations;
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *RegisterWorker(grpc::CallbackServerContext *context,
        const wire::WorkerRegistrationRequest *request, wire::WorkerRegistrationResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");response->set_registration(registry.register_worker(request->worker_id(),request->incarnation(),protobuf::from_wire(request->endpoint())));response->set_lease_ms(registry.lease_ms());
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *Heartbeat(grpc::CallbackServerContext *context,
        const wire::HeartbeatRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");registry.heartbeat(request->worker_id(),request->incarnation(),request->registration());response->set_state("accepted");
        },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *HeartbeatReport(grpc::CallbackServerContext *context,
        const wire::HeartbeatReportRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");response->set_state(registry.heartbeat_report(request->worker_id(),request->incarnation(),request->registration(),protobuf::from_wire(request->inventory()))?"accepted":"reregister");
        },RpcDispatch::Heartbeat);
    }
    grpc::ServerUnaryReactor *DrainWorker(grpc::CallbackServerContext *context,
        const wire::DrainWorkerRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");identity(request->worker_id());registry.drain(request->worker_id(),request->enabled());response->set_state("accepted");
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *TaskStatusUpdates(grpc::CallbackServerContext *context,
        const wire::TaskStatusUpdatesRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");require(request->updates_size()<=64,"too many status updates");std::vector<TaskStatusUpdate> updates;
            for(const auto &update:request->updates())updates.push_back(protobuf::from_wire(update));
            validate_task_status_updates(updates);
            for (const auto &update:updates) rpc_task_trace_link(update.trace_parent,update.identity.query_id,update.identity.stage_id,update.identity.task_id,update.identity.attempt_id,update.state);
            const auto worker=registry.task_status_sender(request->worker_id(),request->incarnation(),request->registration());
            task_scheduler->status_updates(worker,updates);response->set_state("accepted");
        },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *ProjectFrontend(grpc::CallbackServerContext *context,
            const wire::FrontendProjection *request, wire::FrontendProjection *response) override {
        return server->dispatch(context, [this, request, response] {
            require(consumption.journal && consumption.journal->project_frontend,
                    "frontend recovery requires a managed cluster Catalog");
            *response = consumption.journal->project_frontend(*request);
        });
    }
    grpc::ServerUnaryReactor *ResultCatalog(grpc::CallbackServerContext *context, const wire::Empty *,
            wire::ResultCatalogLocation *response) override {
        return server->dispatch(context, [this, response] {
            response->set_root_sha256(fingerprint_bytes(result_storage_root).sha256);
            if (consumption.journal) response->set_endpoint(consumption.journal->catalog);
        });
    }
    grpc::ServerUnaryReactor *Members(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::MembersResponse *response) override {
        // Deployment probes membership before restoring the PG projection.
        if (!restored.load()) {
            auto *reactor = context->DefaultReactor();
            reactor->Finish({grpc::StatusCode::UNAVAILABLE, "restoring result journals"});
            return reactor;
        }
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");for(const auto &member:registry.members()) {
                auto *m=response->add_members();m->set_worker_id(member.worker_id);m->set_incarnation(member.worker.incarnation);
                m->set_registration(member.worker.registration);*m->mutable_endpoint()=protobuf::to_wire(member.worker.endpoint);
                m->set_state(member.state);m->set_slots(member.worker.slots);m->set_threads(member.inventory.threads);
                m->set_memory_bytes(member.inventory.memory_bytes);m->set_reserved(member.reserved);m->set_occupied(member.occupied);
            }
        },RpcDispatch::Control);
    }
    // Observation only: callers cancelled before dispatch never enter execute_query.

    // Caller holds the query registry mutex after deciding the execution outcome.
    void finish_execution(Query &q) {
        q.finished_ms=now_ms();
        query_state(q);
        scheduling_queue.close(q.ticket);
        q.execution.reset();
        q.plan.reset();
        q.projection.reset();
        queries.finish(q.id);
        wait_signal->notify();
    }
    void dispatch() {
        // These are query callers (planning, waiting for scheduler events, final
        // result/table handoff), not independent task scheduling threads. Bound
        // their number separately from Worker slots and reap completed callers.
        while (true) {
            std::unique_lock<std::mutex> guard(mutex);
            wake.wait(guard,[this] {
                return stopping || (!queue.empty() && queries.can_dispatch(callers.size())) ||
                    std::any_of(callers.begin(),callers.end(),[](const auto &caller) {return caller.done->load();});
            });
            for (auto it=callers.begin();it!=callers.end();) {
                if (it->done->load()) {
                    auto finished=std::move(*it);it=callers.erase(it);
                    guard.unlock();finished.thread.join();guard.lock();
                }
                else ++it;
            }
            if(stopping)return;
            if(queue.empty() || !queries.can_dispatch(callers.size()))continue;
            auto q=queue.front();queue.pop_front();
            if(q->cancel_accepted)continue;
            try {
                auto done=std::make_shared<std::atomic<bool>>(false);
                callers.push_back({std::thread([this,q,done] {
                    execute_query(q);
                    // Publish under the predicate mutex so completion cannot
                    // fall between the dispatcher's check and its wait.
                    {std::lock_guard<std::mutex> guard(mutex);done->store(true);}
                    wake.notify_all();
                }),done});
            } catch(const std::exception &e) {
                q->state="failed";q->detail=e.what();finish_execution(*q);
            }
        }
    }
    void execute_query(const std::shared_ptr<Query> &q) {
        RpcTraceContext trace_context(q->trace_parent);
        auto diagnostic_context=capture_compilation_log_context([&] {return query_context(*q);});
        CompilationDiagnosticScope diagnostic_scope(diagnostic_context);
        {
            std::lock_guard<std::mutex> guard(mutex);
            if(q->cancel_accepted)return;
            q->state="running";q->phase=QueryPhase::Planning;q->started_ms=now_ms();query_state(*q);
        }
        std::optional<PreparedClusterWrite> writing;
        std::shared_ptr<NetworkCoordinator> execution;
        bool write_prepared = false, table_execution_started = false, publication_started = false;
        try {
            const PlanningCheck check_cancelled = CancellationContext([this,q] {
                std::lock_guard<std::mutex> guard(mutex);
                if (q->cancel_accepted || stopping) throw Cancelled();
            }).with(q->planning_cancel.token());
            check_cancelled();
            struct PreparationJobs final : PlanningJobExecutor {
                Impl &service;
                std::shared_ptr<Query> query;
                PlanningCheck check_cancelled;
                struct OwnedJob {
                    fs::path directory;
                    std::shared_ptr<NetworkCoordinator> execution;
                    bool shared_native = false;
                    explicit OwnedJob(fs::path path) : directory(std::move(path)) {}
                    ~OwnedJob() {
                        // A failed constructor rolls back only what it created.
                        // In particular, never remove a pre-existing directory.
                        if (!execution) return;
                        try {
                            const auto diagnostics = execution->diagnostics();
                            execution.reset(); // Fence callbacks before retiring files.
                            try {
                                if (diagnostics && !diagnostics->owned_directory.empty())
                                    retire_log_files({diagnostics->events}, diagnostics->owned_directory);
                            } catch (...) { note_log_capture_failure(); }
                            auto error = lemo::temporary_cleanup().remove(directory);
                            if (error) capture_log([&] {
                                log_stderr("master", "query_service", "WARN", "planning_job_cleanup_failed",
                                    error.message(), {{"directory", directory.string()}});
                            });
                        } catch (...) { note_log_capture_failure(); }
                    }
                };
                std::vector<std::unique_ptr<OwnedJob>> owned_jobs;
                std::shared_ptr<SqlExecutionDomain> domain;
                uint64_t next = 0;
                PreparationJobs(Impl &owner, std::shared_ptr<Query> source, PlanningCheck check)
                    : service(owner), query(std::move(source)), check_cancelled(std::move(check)) {}
                ~PreparationJobs() override {
                    // Includes a compiler exception between two Jobs. Do this
                    // before releasing any local materialization directories.
                    for(auto it=owned_jobs.rbegin();it!=owned_jobs.rend();++it)
                        if((*it)->execution && (*it)->shared_native) {(*it)->execution->finish_shared_execution();break;}
                }
                enum class Action { Result, Exchanges, Cache };
                using Receipt = std::variant<DeliveredQueryResult, PreparedExchangeOutputs, bool>;
                PreparedExchangeOutputs run_exchanges(CompiledQuery compiled, const std::vector<uint32_t> &targets) override {
                    require(compiled.native_job && !targets.empty(), "Exchange preparation requires a native Job and targets");
                    require(compiled.native_job->action == NativeJobCompilation::Action::ExchangePreparation &&
                        compiled.native_job->preparation_stages == targets &&
                        !compiled.native_job->make_result_observer && !compiled.result_action_factory && !compiled.adaptive,
                        "Exchange preparation requires its bound targets without Result attachments");
                    return std::get<PreparedExchangeOutputs>(run_preparation(std::move(compiled), Action::Exchanges));
                }
                DeliveredQueryResult run_job(CompiledQuery compiled) override {
                    require(!compiled.native_job || compiled.native_job->action != NativeJobCompilation::Action::ExchangePreparation,
                        "Exchange preparation requires its explicit action entry");
                    return std::get<DeliveredQueryResult>(run_preparation(std::move(compiled), Action::Result));
                }
                bool run_cache_fill(CompiledQuery compiled, DiskCacheGeneration &cache) override {
                    return std::get<bool>(run_preparation(std::move(compiled), Action::Cache, &cache));
                }
                Receipt run_preparation(CompiledQuery compiled, Action action, DiskCacheGeneration *cache = nullptr) {
                    try {
                        return run_preparation_attempt(std::move(compiled), action, cache);
                    } catch (const CachePartitionUnavailable &) {
                        // The failed attempt drained its coordinator. Earlier
                        // prepared outputs belong to the old SQL domain.
                        if (domain) {
                            for (auto it = owned_jobs.rbegin(); it != owned_jobs.rend(); ++it) {
                                if ((*it)->execution && (*it)->shared_native) {
                                    (*it)->execution->finish_shared_execution();
                                    break;
                                }
                            }
                            domain.reset();
                        }
                        throw;
                    }
                }
                Receipt run_preparation_attempt(CompiledQuery compiled, Action action, DiskCacheGeneration *cache) {
                    struct ReadGuard {
                        std::shared_ptr<ExecutionLifecycle> lifecycle;
                        ~ReadGuard() {if(lifecycle)try {lifecycle->finish(false);}catch(...) {}}
                    } read_guard{compiled.lifecycle};
                    check_cancelled();
                    require(bool(compiled.validation),"preparation Job requires a validated definition");
                    const bool exchanges = action == Action::Exchanges;
                    const bool cache_fill = action == Action::Cache;
                    if (cache_fill) {
                        require(cache && compiled.cache_preparation &&
                            compiled.cache_preparation->matches(compiled.validation,compiled.result_stage) &&
                            compiled.native_job &&
                            compiled.native_job->action == NativeJobCompilation::Action::Result &&
                            compiled.native_job->definition == compiled.validation &&
                            execution_plan_matches_validation(compiled, compiled.validation),
                            "cache preparation requires its validated native Result compilation");
                    }
                    bool preparation_action = exchanges;
                    for (const auto &stage : compiled.stages) {
                        require(!stage.table_output,"preparation Job cannot acquire table-write responsibilities");
                        if(stage.id==compiled.result_stage && !exchanges) {
                            const bool range=stage.native_fragment && is_native_range_sample(*stage.native_fragment);
                            const bool subquery=compiled.subquery_preparation &&
                                compiled.subquery_preparation->matches(compiled.validation,compiled.result_stage);
                            require(stage.exchanges.empty() && stage.native_fragment && (range || subquery || cache_fill),
                                "preparation Job requires a checked native Result action");
                            preparation_action=true;
                        }
                        // Plan validation proves producer/Exchange membership in
                        // this Job. No materialization from another execution is
                        // imported, and the existing Coordinator owns all stages.
                    }
                    require(preparation_action,"preparation Job has no checked result action");
                    auto hooks = service.scheduling_queue.scheduling(query->ticket, service.registry.scheduling());
                    hooks.trace_parent = query->trace_parent;
                    auto options = service.options;
                    options.shuffle_metadata_endpoint = service.server->endpoint();
                    const auto directory = service.root / (query->id + "-prepare-" + std::to_string(next++));
                    // Reserve the owning record before allocation, binding,
                    // cancellation or execution can fail. Completed local
                    // results remain available until planning has consumed them.
                    owned_jobs.push_back(std::make_unique<OwnedJob>(directory));
                    auto &owned = *owned_jobs.back();
                    const bool shared_native = compiled.native_job && !cache_fill;
                    if (shared_native && !domain) domain = std::make_shared<SqlExecutionDomain>();
                    owned.shared_native = shared_native;
                    owned.execution = std::make_shared<NetworkCoordinator>(directory, options, std::move(hooks),
                        service.task_scheduler, service.root / ".query-logs", service.query_history,
                        shared_native ? domain : nullptr, true);
                    const auto execution = owned.execution;
                    execution->attach_lifecycle(read_guard.lifecycle);
                    auto definition = std::move(compiled).bind_execution(execution->query_id());
                    {
                        std::lock_guard<std::mutex> guard(service.mutex);
                        if (query->cancel_accepted || service.stopping) throw Cancelled();
                        require(!query->execution && query->phase == QueryPhase::Planning,
                            "overlapping preparation execution");
                        query->execution = execution;
                        query->diagnostics = execution->diagnostics();
                        query->execution_id = execution->query_id();
                        service.query_event(*query, "planning_job_started");
                    }
                    struct Uninstall {
                        Impl &service;
                        std::shared_ptr<Query> query;
                        std::shared_ptr<NetworkCoordinator> execution;
                        ~Uninstall() {
                            std::lock_guard<std::mutex> guard(service.mutex);
                            if (query->execution == execution) query->execution.reset();
                        }
                    } uninstall{service, query, execution};
                    if (exchanges) {
                        auto receipt = execution->execute_exchanges(std::move(definition));
                        check_cancelled();
                        if(read_guard.lifecycle)read_guard.lifecycle->finish(true);
                        return receipt;
                    }
                    if (cache_fill) {
                        const bool ready = execution->execute_cache_fill(std::move(definition.plan), *cache,
                            definition.cache_generations);
                        try {
                            check_cancelled();
                            if (read_guard.lifecycle) read_guard.lifecycle->finish(ready);
                        } catch (...) {
                            // The parent may reject a completed Job before
                            // handing its receipt to the planning owner.
                            if (ready) {
                                try { (void)cache->release(); } catch (...) {}
                            }
                            throw;
                        }
                        return ready;
                    }
                    auto factory = std::move(definition.result_action_factory);
                    auto result = [&] {
                        if (!factory) return execution->execute_result(std::move(definition), QueryResultDelivery::LocalFile);
                        auto action = factory->create();
                        require(bool(action), "preparation Result action factory returned null");
                        return action->execute(*execution, std::move(definition), QueryResultDelivery::LocalFile);
                    }();
                    check_cancelled();
                    if(read_guard.lifecycle)read_guard.lifecycle->finish(true);
                    return result;
                }
            } preparation_jobs(*this, q, check_cancelled);
            auto compiled=[&] {
                StartupTrace timing("master","query.compile");
                if(q->insert_target){writing=write_resolver({q->plan.value(),q->insert_target,q->overwrite_partitions,q->cow_delete,q->cow_update,q->rewrite_files,q->rewrite_partition,q->overwrite_scope,q->import_files,q->preserve_import_file},q->partitions,q->principal,q->operation,q->pg_receipt,check_cancelled,preparation_jobs);require(bool(writing->publish),"missing write publication callback");}
                if (writing) return CompiledQuery(std::move(writing->plan));
                if (q->internal_read) return q->internal_read->compile(check_cancelled);
                if (q->projection)
                    return projections.compile(*q->projection, q->partitions, q->principal, check_cancelled);
                if (job_plan_resolver) return job_plan_resolver(q->plan.value(),q->partitions,q->principal,check_cancelled,preparation_jobs);
                return plan_resolver(q->plan.value(),q->partitions,q->principal,check_cancelled);
            }();
            auto published = std::move(compiled.read_published);
            const auto observe_success = [&]() noexcept {
                if (published) try { published(); } catch (...) { note_log_capture_failure(); }
            };
            auto cache_fallback = std::move(compiled.cache_read_fallback);
            struct LifecycleGuard {
                std::shared_ptr<ExecutionLifecycle> lifecycle;
                ~LifecycleGuard() {if(lifecycle)try {lifecycle->finish(false);}catch(...) {}}
            } lifecycle_guard{compiled.lifecycle};
            require(compiled.cache_generations.empty() || (cache_fallback && !writing),
                "a cache read requires an uncached fallback");
            {
                std::lock_guard<std::mutex> guard(mutex);
                if(q->cancel_accepted || stopping){q->state="cancelled";finish_execution(*q);return;}
            }

            const auto maintenance_percent = q->maintenance
                ? std::optional<uint32_t>(options.automatic_rewrite_percent) : std::nullopt;
            const auto make_execution = [&](const fs::path &directory, std::shared_ptr<SqlExecutionDomain> domain) {
                StartupTrace timing("master","query.coordinator_create");
                auto hooks=scheduling_queue.scheduling(q->ticket,registry.scheduling(maintenance_percent));
                if (q->maintenance) hooks.priority = UINT64_MAX;
                hooks.trace_parent=q->trace_parent;
                auto execution_options = options; execution_options.shuffle_metadata_endpoint = server->endpoint();
                return std::make_shared<NetworkCoordinator>(directory,execution_options,std::move(hooks),task_scheduler,
                    root/".query-logs",query_history,std::move(domain));
            };
            execution = make_execution(root/q->id,compiled.native_job ? preparation_jobs.domain : nullptr);

            execution->attach_lifecycle(q->internal_read ? q->internal_read->lifecycle : lifecycle_guard.lifecycle);
            if (writing) execution->attach_table_attempt_observer(writing->table_attempt);
            if (writing && writing->prepare) {
                writing->prepare(execution->query_id());
                write_prepared = true;
            }
            check_cancelled();
            auto definition = [&] {
                StartupTrace timing("master", "query.snapshot");
                return std::move(compiled).bind_execution(execution->query_id());
            }();
            const auto &plan = definition.plan->plan();

            auto description=[&] { StartupTrace timing("master","query.description_capture");
                return std::make_shared<const PlanDescription>(definition.plan); }();

            bool cancel_after_install=false;
            {
                std::lock_guard<std::mutex> guard(mutex);
                q->execution=execution;q->diagnostics=execution->diagnostics();q->execution_id=execution->query_id();q->phase=QueryPhase::Execution;q->execution_plan=std::move(description);
                // Record the installed Job, not an eligibility prediction.
                const bool fragment = definition.native_job && definition.native_job->fragment;
                query_state(*q, writing || q->internal_read ? nullptr : (fragment ? "fragment" : "standard"));
                cancel_after_install=q->cancel_accepted || stopping;
            }
            if(cancel_after_install)execution->request_cancel();
            if(writing) {
                table_execution_started = true;
                auto selected=execution->execute_table(std::move(definition));
                if(lifecycle_guard.lifecycle)lifecycle_guard.lifecycle->finish(true);

                {
                    std::unique_lock<std::mutex> guard(mutex);
                    wake.wait(guard,[&] { return q->cancellation_checks==0; });
                    if(q->cancel_accepted || stopping)throw Cancelled();
                    publication_started = true;
                    q->phase=QueryPhase::Publication;query_state(*q);
                }
                // No Query mutex held across the native transaction RPC. Once
                // publication begins, cancel/lease/shutdown cannot claim rollback.
                auto result=writing->publish(selected,execution->query_id());
                const bool empty_managed_append = writing->table_attempt && !q->cow_update &&
                    q->rewrite_files.empty() &&
                    std::all_of(selected.begin(), selected.end(), [](const auto &manifest) {
                        return !manifest.outputs.empty() &&
                            std::all_of(manifest.outputs.begin(), manifest.outputs.end(),
                                [](const auto &file) { return file.rows == 0; });
                    });
                require(result.operation==q->operation && result.table_id==q->insert_target->snapshot->table_id &&
                        (result.revision>q->insert_target->snapshot->catalog_revision ||
                         ((!q->overwrite_partitions.empty() || q->overwrite_scope || q->cow_delete ||
                           empty_managed_append) && result.rows==0 &&
                          result.revision==q->insert_target->snapshot->catalog_revision &&
                          result.metadata==q->insert_target->snapshot->metadata_uri)),"write confirmation mismatch");
                encode_write_result(result);
                std::lock_guard<std::mutex> guard(mutex);
                q->write_result=std::move(result);q->state="succeeded";q->phase=QueryPhase::Result;
                finish_execution(*q);
                return;
            }
            LogicalSchema result_schema;
            {
                const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
                require(stage!=plan.stages.end(),"missing result stage");
                const auto output = stage_output_schema(*stage, plan.result_port);
                validate_table_storage_schema(output);
                result_schema = logical_scalar_schema(output);
            }

            const auto delivery = q->partitioned_result ? QueryResultDelivery::RemotePartitions : QueryResultDelivery::LocalFile;
            // Owned by the service execution thread, outside all registry
            // lock scopes. Unwinding releases only published, unadopted keys.
            const auto handoff = q->partitioned_result && !q->internal_read ? remote_read_handoff(q->id) : nullptr;
            const auto attempted_definition = definition.plan;
            const auto execute_read = [&](QueryExecutionDefinition definition) {
                if (handoff) handoff->attach(*execution);
                // Destruction order measures the existing action and factory release.
                std::optional<StartupTrace> release;
                auto result_factory = std::move(definition.result_action_factory);
                if (!result_factory) return execution->execute_result(std::move(definition), delivery);
                auto action = result_factory->create();
                require(bool(action), "Result action factory returned null");
                auto value = action->execute(*execution, std::move(definition), delivery);
                release.emplace("master", "result.release_action");
                return value;
            };
            auto delivered = [&] {
                try { return execute_read(std::move(definition)); }
                catch (const CachePartitionUnavailable &missing) {
                    if (!cache_fallback || (handoff && handoff->published())) throw;
                    const auto &stages = attempted_definition->plan().stages;
                    const bool bound = std::any_of(stages.begin(),stages.end(),[&](const auto &stage) {
                        return std::any_of(stage.tasks.begin(),stage.tasks.end(),[&](const auto &task) {
                            return std::any_of(task.inputs.begin(),task.inputs.end(),[&](const auto &input) {
                                return input.cache && input.cache->generation==missing.generation &&
                                    input.cache->partition==missing.partition;
                            });
                        });
                    });
                    if (!bound) throw;
                }
                {
                    std::unique_lock<std::mutex> guard(mutex);
                    wake.wait(guard,[&] { return q->cancellation_checks==0; });
                    if (q->cancel_accepted || stopping) throw Cancelled();
                    q->execution.reset();
                    q->phase=QueryPhase::Planning;
                    query_event(*q,"cache_read_fallback");
                }
                const auto previous_diagnostics = execution->diagnostics();
                execution.reset();
                if (previous_diagnostics && !previous_diagnostics->owned_directory.empty()) {
                    try { retire_log_files({previous_diagnostics->events},previous_diagnostics->owned_directory); }
                    catch (...) { note_log_capture_failure(); }
                }
                LifecycleGuard previous_read{std::move(lifecycle_guard.lifecycle)};
                check_cancelled();
                PreparationJobs fallback_jobs(*this,q,check_cancelled);
                fallback_jobs.next = preparation_jobs.next;
                auto fallback = cache_fallback->compile(check_cancelled,fallback_jobs);
                LifecycleGuard replacement_read{std::move(fallback.lifecycle)};
                require(!previous_read.lifecycle || (fallback.snapshots.empty() && !replacement_read.lifecycle) ||
                        (replacement_read.lifecycle && replacement_read.lifecycle != previous_read.lifecycle),
                    "cache fallback requires an independent fixed read lifecycle");
                lifecycle_guard.lifecycle = std::move(replacement_read.lifecycle);
                const auto versions = [](const std::vector<SourceSnapshot> &sources) {
                    std::set<std::tuple<std::string,int64_t,std::string,int64_t>> result;
                    for (const auto &source : sources)
                        result.emplace(source.table_id,source.catalog_revision,source.metadata_uri,source.snapshot_id);
                    return result;
                };
                const auto fixed_versions = versions(cache_fallback->fixed_snapshots());
                const auto used_versions = versions(fallback.snapshots);
                require(std::includes(fixed_versions.begin(),fixed_versions.end(),used_versions.begin(),used_versions.end()),
                    "cache fallback changed the fixed source snapshots");
                require(fallback.cache_generations.empty() && !fallback.cache_read_fallback,
                    "cache fallback acquired another cache action");
                for (const auto &stage : fallback.stages) {
                    require(!stage.table_output,"cache fallback cannot perform a table write");
                    for (const auto &task : stage.tasks)
                        for (const auto &input : task.inputs)
                            require(!input.cache,"cache fallback still reads cached partitions");
                }
                const auto stage = std::find_if(fallback.stages.begin(),fallback.stages.end(),
                    [&](const auto &value) { return value.id==fallback.result_stage; });
                require(stage!=fallback.stages.end() && logical_scalar_schema(stage_output_schema(*stage,fallback.result_port))==result_schema,
                    "cache fallback changed the result schema");
                if (previous_read.lifecycle) {
                    previous_read.lifecycle->finish(false);
                    previous_read.lifecycle.reset();
                }
                check_cancelled();
                execution = make_execution(root/q->id/"cache-fallback",fallback.native_job ? fallback_jobs.domain : nullptr);
                execution->attach_lifecycle(lifecycle_guard.lifecycle);
                auto replacement = std::move(fallback).bind_execution(execution->query_id());
                {
                    std::lock_guard<std::mutex> guard(mutex);
                    if (q->cancel_accepted || stopping) throw Cancelled();
                    q->execution=execution;
                    q->diagnostics=execution->diagnostics();
                    q->execution_id=execution->query_id();
                    q->execution_plan=std::make_shared<const PlanDescription>(replacement.plan);
                    q->phase=QueryPhase::Execution;
                    query_state(*q);
                }
                return execute_read(std::move(replacement));
            }();

            if (handoff) handoff->verify(execution->query_id(), delivered);
            if (lifecycle_guard.lifecycle) {
                StartupTrace finish("master", "result.finish_read");
                lifecycle_guard.lifecycle->finish(true);
            }
            if (q->internal_read) {
                check_cancelled();
                require(!delivered.sealed_empty && !delivered.artifact.empty(), "empty maintenance result");
                q->internal_read->consume(delivered.artifact);
                std::lock_guard<std::mutex> guard(mutex);
                q->state = "succeeded";
                finish_execution(*q);
                return;
            }
            StartupTrace publish_timing("master", "result.publish");
            auto remote_files = std::move(delivered.remote_files);
            { std::lock_guard<std::mutex> guard(mutex); q->sealed_empty_result=delivered.sealed_empty; }
            auto result = std::move(delivered.artifact);
            {std::lock_guard<std::mutex> guard(mutex);q->phase=QueryPhase::Result;}
            std::map<std::pair<std::string,std::string>,Endpoint> owners;
            for(const auto &file:remote_files)owners.emplace(std::make_pair(file.owner.str(),file.incarnation),file.owner);
            std::vector<ResultRenewal> renewals;
            std::set<std::pair<std::chrono::steady_clock::time_point,size_t>> renewal_due;
            const auto renew_at=std::chrono::steady_clock::now()+std::chrono::milliseconds(consumption.result_renew_ms);
            for(const auto &owner:owners) {
                renewal_due.emplace(renew_at,renewals.size());renewals.push_back({owner.second,owner.first.second});
            }
            if(q->partitioned_result && consumption.journal) {
                Query snapshot;
                {
                    std::lock_guard<std::mutex> guard(mutex);
                    if(q->cancel_accepted || stopping)throw Cancelled();
                    handoff->adopt(q->execution_id, q->remote_files);
                    q->phase=QueryPhase::Publication;q->result_schema=result_schema;
                    q->key="result-"+token();q->bytes=delivered.bytes;q->sha256=delivered.sha256;
                    q->archive_expiry=now_ms()+result_retention_ms;q->finished_ms=now_ms();snapshot=*q;
                }
                try {archive_result(snapshot);}
                catch(...) {
                    std::lock_guard<std::mutex> guard(mutex);q->remote_files=std::move(snapshot.remote_files);q->archive_committed=snapshot.archive_committed;throw;
                }
                std::unique_lock<std::mutex> guard(mutex);
                q->remote_files=std::move(snapshot.remote_files);q->archive_committed=true;
                q->state="succeeded";q->phase=QueryPhase::Result;finish_execution(*q);
                guard.unlock();
                observe_success();
                return;
            }
            auto result_key="result-"+token();
            std::unique_lock<std::mutex> guard(mutex);
            // execute() returned only after successful publication. Consumer
            // expiry/shutdown may discard the result, never cancel that fact.
            if (handoff) handoff->adopt(q->execution_id, q->remote_files);
            else q->remote_files=std::move(remote_files);
            q->result_path=std::move(result);
            q->result_renewals=std::move(renewals);
            q->renewal_due=std::move(renewal_due);
            // The token binds each subsequent cursor to this publication.
            q->key=std::move(result_key);q->bytes=delivered.bytes;q->sha256=std::move(delivered.sha256);
            q->result_schema=std::move(result_schema);q->state="succeeded";
            finish_execution(*q);
            guard.unlock();
            observe_success();
        } catch (const std::exception &e) {
            if (write_prepared && !publication_started && writing->abort_unpublished) {
                try {
                    if (table_execution_started && !execution->confirm_table_execution_drained())
                        throw std::runtime_error("Worker query exit is unconfirmed");
                    writing->abort_unpublished(execution->query_id());
                } catch (const std::exception &cleanup_error) {
                    capture_log([&] { log_stderr("master", "query", "WARN", "write_abort_pending",
                        cleanup_error.what(), {{"operation", q->operation}}); });
                }
            }
            std::lock_guard<std::mutex> guard(mutex);
            // Preparation, binding or cancellation can fail after construction
            // but before installing the main or fallback execution. Its spool
            // already belongs to the query and must reach final retirement.
            if (execution && !q->execution) {
                q->diagnostics = execution->diagnostics();
                q->execution_id = execution->query_id();
            }
            if(auto typed=dynamic_cast<const ClusterQueryError *>(&e))q->sqlstate=typed->sqlstate;
            else if(dynamic_cast<const WorkerCapabilityError *>(&e))q->sqlstate="0A000";
            else if(q->phase==QueryPhase::Planning && dynamic_cast<const std::invalid_argument *>(&e))q->sqlstate="0A000";
            else if(q->publication_in_progress())q->sqlstate="08007";
            q->state=(q->cancel_accepted || dynamic_cast<const Cancelled *>(&e)) ? "cancelled" : "failed";
            q->detail=std::string(e.what()).substr(0,4096);
            finish_execution(*q);
        }
    }
};
ClusterQueryService::ClusterQueryService(Endpoint bind,std::string advertise,fs::path root,NetworkOptions options,int lease_ms,ClusterPlanResolver plan_resolver,QueryConsumptionOptions consumption,ClusterReadContextResolver read_context,std::vector<ClusterCatalogSource> catalog_sources,ClusterWriteResolver write_resolver,ClusterNativeDescribeResolver native_describe,ClusterSchemaResolver schema_resolver,ClusterWriteReceiptResolver write_receipt,ClusterJobPlanResolver job_plan_resolver,ClusterProjectionResolver projections)
    : impl_(std::make_unique<Impl>(bind,std::move(advertise),std::move(root),std::move(options),lease_ms,std::move(plan_resolver),consumption,std::move(read_context),std::move(catalog_sources),std::move(write_resolver),std::move(native_describe),std::move(schema_resolver),std::move(write_receipt),std::move(job_plan_resolver),std::move(projections))) {}
ClusterQueryService::~ClusterQueryService()=default;
Endpoint ClusterQueryService::endpoint() const { return impl_->server->endpoint(); }
void ClusterQueryService::configure_compaction_monitor(std::string mode, bool enabled,
                                                       std::function<uint64_t()> selector_pid,
                                                       std::function<std::optional<uint64_t>()> pending_tables) {
    std::lock_guard<std::mutex> guard(impl_->mutex);
    impl_->compaction_mode = std::move(mode);
    impl_->compaction_enabled = enabled;
    impl_->compaction_pid = std::move(selector_pid);
    impl_->compaction_pending_tables = std::move(pending_tables);
}
bool ClusterQueryService::maintenance_available() {
    return impl_->registry.maintenance_available(impl_->options.automatic_rewrite_percent);
}
void ClusterQueryService::run_maintenance_read(MaintenanceRead read, const CancellationContext &cancel) {
    require(read.lifecycle && read.compile && read.consume, "incomplete maintenance read");
    cancel();
    auto q = std::make_shared<Impl::Query>();
    q->internal_read = std::make_shared<MaintenanceRead>(std::move(read));
    q->maintenance = true;
    q->principal = "maintenance";
    std::unique_lock<std::mutex> guard(impl_->mutex);
    require(!impl_->stopping && impl_->queries.can_admit(impl_->queue.size()),
            "maintenance query admission unavailable");
    require(impl_->next_query_id < UINT64_MAX, "query identity exhausted");
    q->id = "q-" + impl_->query_namespace + "-" + std::to_string(++impl_->next_query_id);
    impl_->enqueue(q);
    // Signal cancellation through the ordinary dispatcher and wait for its
    // terminal transition before the catalog owner can finish the pin.
    std::exception_ptr stopped;
    while (q->state == "queued" || q->state == "running") {
        impl_->wake.wait_for(guard, std::chrono::milliseconds(50));
        if (!stopped) {
            guard.unlock();
            try { cancel(); } catch (...) { stopped = std::current_exception(); }
            guard.lock();
        }
        if (stopped && !q->cancel_accepted) {
            // A transient failure to signal an active coordinator does not
            // establish drain. Keep the owner and retry until terminal.
            try { impl_->cancel_execution(*q, guard); }
            catch (const std::exception &) { impl_->query_event(*q, "maintenance_cancel_retry"); }
        }
    }
    const auto found = impl_->queries.find(q->id);
    if (found && !q->releasing) impl_->release(found, guard);
    if (stopped) std::rethrow_exception(stopped);
    if (q->state != "succeeded") throw std::runtime_error("maintenance read failed: " + q->detail);
}
bool ClusterQueryService::maintenance_query_running(const std::string &query) {
    std::unique_lock<std::mutex> guard(impl_->mutex);
    const auto found = impl_->queries.find(query);
    if (!found) return false;
    auto &state = *found;
    if (state.state == "queued" || state.state == "running" || state.execution) {
        impl_->renew(state);
        return true;
    }
    impl_->release(found,guard);
    return false;
}
std::string ClusterQueryService::submit_maintenance_rewrite(const std::string &operation,
    const std::string &principal, const StatementPlan &plan) {
    require(!plan.rewrite_files.empty(),"maintenance submission requires rewrite files");
    Impl::Request request;
    request.operation = operation;
    request.principal = principal;
    request.partitions = 1;
    request.maintenance = true;
    request.plan = plan.query;
    request.target = plan.insert_target;
    request.rewrite_partition = plan.rewrite_partition;
    request.rewrite_files = plan.rewrite_files;
    return impl_->handle("submit_write_plan",request).id;
}
void ClusterQueryService::watch_query_drain(const SchedulingWorker &worker,const std::string &query,std::function<void()> closed) {
    impl_->registry.watch_query_drain(worker,query,std::move(closed));
}
} // namespace lemo
