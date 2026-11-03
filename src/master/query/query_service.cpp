#include "cspark/common/log_record.hpp"
#include "cspark/common/planning_trace.hpp"
#include "cspark/transport/server.hpp"
#include "../../protocol/worker_wire.hpp"
#include "../../plan/query_wire.hpp"
#include "../../protocol/result_wire.hpp"
#include "../../transport/grpc_detail.hpp"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/result/cursor.hpp"
#include "../../common/runtime_sessions.hpp"
#include "../../common/runtime_log.hpp"
#include "cspark/protocol/query_status.hpp"
#include "cspark/common/cancellation.hpp"
#include "cspark/protocol/read_context.hpp"
#include "cspark/common/wire_text.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/async_work.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/worker/client.hpp"
#include "../../protocol/cluster_detail.hpp"
#include <condition_variable>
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

namespace cspark {
using namespace cluster_protocol;
namespace fs = std::filesystem;
struct ClusterQueryService::Impl : wire::Cluster::CallbackService {
    struct Request {
        std::string id, principal, cursor, operation;
        uint32_t partitions=0;
        std::optional<NativeQuery> plan;
        std::optional<SourceBinding> target;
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
    };
    static Response pending(uint64_t sequence) {
        Response response;response.fetch.set_sequence(sequence);response.fetch.set_pending(true);return response;
    }
    static Response fetched(const FetchResult &value,uint64_t sequence) {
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
        explicit PlanDescription(const ExecutionPlanSnapshot &plan) : description(describe_plan(plan).substr(0,32768)) {}
        std::string text() const { return description; }
        const std::string description;
    };
    struct Query {
        std::string id, state="queued", detail, key, sha256;
        NativeQuery plan;
        std::optional<SourceBinding> insert_target;
        std::optional<cspark::WriteResult> write_result;
        std::string sqlstate="XX000";
        bool partitioned_result=false;
        std::vector<RemoteResultFile> remote_files;
        std::vector<ResultRenewal> result_renewals;
        std::set<std::pair<std::chrono::steady_clock::time_point,size_t>> renewal_due;
        std::map<size_t,std::shared_future<std::string>> renewing;
        std::string principal, operation;
        QueryPhase phase=QueryPhase::Admission;
        Schema result_schema;
        std::string cursor_id;
        std::shared_ptr<ResultCursor> cursor;
        uint64_t fetching_sequence=0;
        std::shared_future<std::shared_ptr<const FetchResult>> fetching;
        uint32_t partitions=2;
        uint64_t bytes=0, ticket=UINT64_MAX;
        uint64_t created_ms=now_ms(), started_ms=0, finished_ms=0;
        std::array<char,65> trace_execution_id{};
        std::chrono::steady_clock::time_point trace_created = cspark_query_trace_enabled() ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        std::shared_ptr<const PlanDescription> execution_plan;
        std::string execution_id, logged_state, last_fetch_error, last_cleanup_error;
        bool cursor_close_reported=false;
        // Accepted execution cancellation and consumer expiry are independent.
        bool cancel_accepted=false, expired=false;
        bool release_requested=false, releasing=false;
        bool cleanup_pending=false, cleanup_reported=false;
        unsigned cancellation_checks=0;
        std::chrono::steady_clock::time_point deadline;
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
    ClusterReadContextResolver read_context;
    ClusterWriteResolver write_resolver;
    ClusterNativeDescribeResolver native_describe;
    std::vector<ClusterCatalogSource> catalog_sources;
    NetworkOptions options;
    ClusterRegistry registry;
    fs::path service_root,log_root;
    std::chrono::steady_clock::time_point next_session_cleanup{};
    std::shared_ptr<DuckDBInstance> result_instance;
    QueryConsumptionOptions consumption;
    std::thread sweeper;

    const std::string query_namespace=token();
    uint64_t next_query_id=0; // guarded by mutex; never reused in this service
    AsyncLogFile scheduling_events;
    const std::string master_session=query_namespace;
    FifoTaskQueue scheduling_queue;
    std::mutex mutex;
    std::mutex failure_diagnostics_mutex; // advisory archive only; never the scheduler lock
    std::condition_variable wake;
    bool stopping=false;
    std::map<std::string,std::shared_ptr<Query>> queries;
    std::deque<std::shared_ptr<Query>> queue;
    struct RetainedObservation {
        wire::QueryObservation observation;
        std::shared_ptr<const PlanDescription> plan;
    };
    std::deque<RetainedObservation> observations;
    std::shared_ptr<TaskSchedulerImpl> task_scheduler = std::make_shared<TaskSchedulerImpl>();
    std::unique_ptr<AsyncWorkPool> fetch_pool;
    std::unique_ptr<AsyncWorkPool> renewal_pool, cleanup_pool;
    struct QueryCaller { std::thread thread; std::shared_ptr<std::atomic<bool>> done; };
    std::vector<QueryCaller> callers;
    std::thread dispatcher;
    std::unique_ptr<NetworkServer> server;
    int lock_fd=-1;
    Impl(Endpoint bind,std::string advertise,fs::path directory,NetworkOptions config,int lease,ClusterPlanResolver resolve,QueryConsumptionOptions consume,ClusterReadContextResolver read,std::vector<ClusterCatalogSource> sources,ClusterWriteResolver write,ClusterNativeDescribeResolver describe)
        : root(fs::absolute(directory)),plan_resolver(std::move(resolve)),read_context(std::move(read)),write_resolver(std::move(write)),native_describe(std::move(describe)),catalog_sources(std::move(sources)),options(std::move(config)),registry(lease,options.rpc_timeout_ms),consumption(consume),
          scheduling_queue([this](LogRecord event) {
              return scheduling_events.append(std::move(event));
          }, master_session) {
        require(consumption.lease_ms>=100 && consumption.lease_ms<=3600000 && consumption.sweep_ms>=10 && consumption.sweep_ms<=consumption.lease_ms,"invalid consumption lease");
        require(consumption.result_renew_ms>0 && consumption.result_renew_ms<=600000,"invalid result renewal cadence");
        require(bool(plan_resolver),"missing plan resolver");
        fs::create_directories(root);
        lock_fd=::open((root/"coordinator.lock").c_str(),O_CREAT|O_RDWR,0600);
        require(lock_fd>=0,"cannot open Coordinator lock");
        if (::flock(lock_fd,LOCK_EX|LOCK_NB)!=0) { ::close(lock_fd); lock_fd=-1; throw std::runtime_error("Coordinator root already in use"); }
        try {
            service_root=root;log_root=root/"logs";
            reap_runtime_sessions(service_root,{});
            try {fs::create_directories(log_root);}catch(...) {}
            // Query execution belongs to this boot; logs have separate retention.
            root/= "session-"+master_session; fs::create_directories(root);
            fetch_pool=std::make_unique<AsyncWorkPool>(4,64);
            renewal_pool=std::make_unique<AsyncWorkPool>(4,64);
            cleanup_pool=std::make_unique<AsyncWorkPool>(2,64);
            fs::create_directory(root/".query-logs");
            scheduling_events=AsyncLogFile(log_root/"scheduling.log",0,{},8*1024*1024);
            server=std::make_unique<NetworkServer>(bind,advertise,root/"rpc",
                ServerOptions{32768,1024,12});
            server->add_service(this);
            callers.reserve(64);
            dispatcher=std::thread([this] { dispatch(); });
            sweeper=std::thread([this]{sweep();});
            server->start();
        } catch (...) { shutdown(); ::close(lock_fd); lock_fd=-1; throw; }
    }
    void shutdown() {
        {
            std::unique_lock<std::mutex> guard(mutex); stopping=true;
            std::vector<std::shared_ptr<Query>> active;
            for (auto &q:queries) active.push_back(q.second);
            for (auto &q:active) cancel_execution(*q, guard);
        }
        wake.notify_all();
        if (dispatcher.joinable()) dispatcher.join();
        for (auto &caller:callers) if (caller.thread.joinable()) caller.thread.join();
        callers.clear();
        if(sweeper.joinable())sweeper.join();
        renewal_pool.reset();
        cleanup_pool.reset();
        std::vector<std::shared_ptr<ResultCursor>> cursors;
        {std::lock_guard<std::mutex> guard(mutex);for(auto &item:queries)if(item.second->cursor)cursors.push_back(item.second->cursor);}
        for(auto &cursor:cursors)cursor->close();
        {std::lock_guard<std::mutex> guard(mutex);for(auto &item:queries) {
            auto &q=*item.second;
            if(q.cursor && !q.cursor_close_reported){q.cursor_close_reported=true;query_event(q,"result_cursor_closed");}
        }}
        fetch_pool.reset(); // Join active/queued fetches before callbacks lose this owner.
        server.reset();
        // A later boot may reclaim this session once the root lock is released.
        // Complete accepted diagnostic retirement before that namespace can vanish.
        try {drain_logging();}catch(...) {note_log_capture_failure();}
    }
    ~Impl() { shutdown(); if (lock_fd>=0) ::close(lock_fd); }
    // The Coordinator may wait for an in-flight submit fence. Never retain the
    // service registry mutex across that wait, or one slow Worker blocks all RPCs.
    bool cancel_execution(Query &q, std::unique_lock<std::mutex> &guard) {
        if (q.publication_in_progress() || (q.state!="queued" && q.state!="running")) return false;
        // A write's physical table handoff can finish before native publication.
        // Until publishing is accepted here, cancellation may still prevent commit.
        if (q.execution) {
            auto retained=queries.at(q.id);
            auto execution=q.execution;
            ++q.cancellation_checks;
            guard.unlock();
            bool accepted=false;
            try { accepted=execution->request_cancel(q.insert_target.has_value()); }
            catch (...) { guard.lock(); --q.cancellation_checks; wake.notify_all(); throw; }
            guard.lock(); --q.cancellation_checks; wake.notify_all();
            if (!accepted || q.publication_in_progress()) return false;
        }
        if(!q.cancel_accepted)query_event(q,"query_cancel_requested");
        q.cancel_accepted=true;
        scheduling_queue.close(q.ticket);
        if (q.state=="queued") {
            queue.erase(std::remove(queue.begin(),queue.end(),queries.at(q.id)),queue.end());
            q.state="cancelled";trace_unstarted(q);query_state(q);
        }
        return true;
    }
    void renew(Query &q) {
        require(!q.expired,"query consumption lease expired");
        require(!q.release_requested,"query result release requested");
        q.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(consumption.lease_ms);
    }
    static std::map<std::pair<std::string,std::string>,Endpoint> result_owners(const Query &q) {
        std::map<std::pair<std::string,std::string>,Endpoint> owners;
        for(const auto &file:q.remote_files)owners.emplace(std::make_pair(file.owner.str(),file.incarnation),file.owner);
        return owners;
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
        return out;
    }
    void read_observation(wire::QueryObservation &out,
        const std::shared_ptr<const NetworkCoordinator::Diagnostics> &logs={}) {
        out.set_events(logs?logs->events.tail(32768):diagnostic(root/out.id()/"events.log",32768));
        out.set_coordinator_timings(diagnostic(root/out.id()/"coordinator-timings.json",8192));
        out.set_stage_statistics(diagnostic(root/out.id()/"stage-statistics.txt",8192));
        out.set_task_timings(logs?logs->task_timings.tail(32768):diagnostic(root/out.id()/"task-timings.log",32768));
    }
    wire::QueryObservation observation(const Query &q) {
        auto out=observation_snapshot(q);read_observation(out,q.diagnostics);return out;
    }
    LogContext query_context(const Query &query) const {
        LogContext context;context.request_id=query.id;context.query_id=query.execution_id;context.cursor_id=query.cursor_id;context.master_session=master_session;context.operation_id=query.operation;return context;
    }
    // Called at authoritative transitions under the registry mutex, never by
    // polling RPCs. This bounded diagnostic state dies with its Query.
    void query_event(const Query &q,const char *event) noexcept {
        capture_log([&] {
            LogRecord record("master","query_service",q.state=="failed"?"ERROR":"INFO",event);
            record.context(query_context(q)).field("state",q.state).field("phase",q.phase_name())
                .field("message",q.detail);
            if(q.cleanup_reported && std::string(event)=="query_released")record.field("cleanup_recovered",uint64_t(1));
            if(q.state=="failed")record.field("sqlstate",q.sqlstate);
            if(q.state=="cancelled")record.field("sqlstate","57014");
            emit_log(std::clog,std::move(record));
        });
    }
    void query_state(Query &q) noexcept {
        capture_log([&] {
            const auto key=q.state+"/"+q.phase_name();
            if(q.logged_state==key)return;
            q.logged_state=key;query_event(q,"query_state");
        });
    }
    void fetch_event(Query &q,const FetchResult &result,uint64_t sequence) noexcept {
        capture_log([&] {
            if(!result.error){q.last_fetch_error.clear();return;}
            const auto key=std::to_string(sequence)+"/"+result.error->sqlstate+"/"+result.error->what();
            if(q.last_fetch_error==key)return;
            q.last_fetch_error=key;
            LogRecord record("master","query_service","ERROR","result_fetch_failed");
            record.context(query_context(q)).field("sequence",sequence).field("sqlstate",result.error->sqlstate)
                .field("message",result.error->what());emit_log(std::clog,std::move(record));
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
            std::string aqe_status="missing";
            auto aqe=root/q.id/"aqe-diagnostics.json";
            if(const auto *sink=cspark_query_trace_directory())if(*sink)aqe=fs::path(sink)/q.id/"aqe-diagnostics.json";
            std::error_code error;
            if(fs::exists(aqe,error)) {
                const auto bytes=fs::file_size(aqe,error);
                if(error)aqe_status="unavailable";
                else if(bytes>256*1024)aqe_status="oversized";
                else {
                    const auto text=diagnostic(aqe,256*1024);
                    if(text.empty() || text.size()!=bytes)aqe_status="unavailable";
                    else {write("aqe-diagnostics.json",text);aqe_status="retained";}
                }
            } else if(error)aqe_status="unavailable";
            const auto events=q.diagnostics?q.diagnostics->events.tail(32768):diagnostic(root/q.id/"events.log",32768);
            if(!events.empty())write("events-tail.log",events);
            std::ostringstream record;
            record<<"CSPARK_QUERY_FAILURE 1\nadvisory 1\nquery "<<std::quoted(q.id)
                <<"\nmaster_session "<<std::quoted(master_session)
                <<"\nexecution_query "<<std::quoted(q.execution_id)
                <<"\nstate "<<std::quoted(q.state)<<"\nsqlstate "<<std::quoted(q.sqlstate)
                <<"\nphase "<<std::quoted(q.phase_name())<<"\ncreated_ms "<<q.created_ms<<"\nstarted_ms "<<q.started_ms
                <<"\nfinished_ms "<<q.finished_ms<<"\nerror "<<std::quoted(q.detail.substr(0,4096))
                <<"\naqe_snapshot "<<aqe_status<<"\nevents_tail_bytes "<<events.size()<<'\n';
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
    void release(std::map<std::string,std::shared_ptr<Query>>::iterator found, std::unique_lock<std::mutex> &guard) {
        auto retained=found->second;auto &q=*retained;
        require(!q.releasing,"query cleanup already in progress");
        // A failed/retried release cannot reopen files that may already have
        // been partially removed, or accept new raw downloads after retirement.
        q.release_requested=true;
        if(!q.key.empty())require(server->erase_artifacts(q.key),"query result downloads still draining; retry release");
        queue.erase(std::remove(queue.begin(),queue.end(),found->second),queue.end());scheduling_queue.close(q.ticket);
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
            if (const auto sink=cspark_query_trace_directory(); cspark_query_trace_enabled() && sink && *sink) {
                try {
                    const auto target=fs::path(sink)/snapshot.id;
                    fs::create_directories(target);
                    {
                        std::ofstream life(target/".query-lifecycle.json.tmp");
                        life<<"{\"version\":1,\"execution_id\":\""<<snapshot.trace_execution_id.data()<<"\",\"outcome\":\""<<snapshot.state
                            <<"\",\"created_ms\":"<<snapshot.created_ms<<",\"started_ms\":"<<snapshot.started_ms
                            <<",\"finished_ms\":"<<snapshot.finished_ms<<"}\n";
                        life.close();if(life)fs::rename(target/".query-lifecycle.json.tmp",target/"query-lifecycle.json");
                    }
                    for (const auto *name : {"stage-statistics.txt"}) {
                        if (fs::exists(root/snapshot.id/name))
                            fs::copy_file(root/snapshot.id/name,target/name,fs::copy_options::overwrite_existing);
                    }
                } catch (...) {} // A diagnostic failure cannot stop release.
            }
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
            fs::remove_all(root/snapshot.id);
            if(snapshot.diagnostics && !snapshot.diagnostics->owned_directory.empty()) {
                fs::path archive;
                if(const auto *sink=(cspark_query_trace_enabled()?cspark_query_trace_directory():nullptr);sink && *sink)archive=fs::path(sink)/snapshot.id;
                retire_log_files({snapshot.diagnostics->events,snapshot.diagnostics->task_timings,
                    snapshot.diagnostics->trace_events,snapshot.diagnostics->trace_timings},
                    snapshot.diagnostics->owned_directory,std::move(archive));
            }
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
        queries.erase(found);
    }
    void cleanup_expired(const std::shared_ptr<Query> &q) {
        try {
            std::unique_lock<std::mutex> guard(mutex);
            auto found=queries.find(q->id);
            if(found!=queries.end() && found->second==q && !q->releasing) {
                cancel_execution(*q,guard);
                // Closing waits for any current file reader, outside the registry lock.
                auto cursor=q->cursor;
                guard.unlock();
                if(cursor)cursor->close();
                guard.lock();
                if(cursor && !q->cursor_close_reported){q->cursor_close_reported=true;query_event(*q,"result_cursor_closed");}
                found=queries.find(q->id);
                if(found!=queries.end() && found->second==q && !q->execution &&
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
                next_session_cleanup=now+std::chrono::seconds(10);
                guard.unlock();reap_runtime_sessions(service_root,root.filename().string());guard.lock();
                if(stopping)return;
            }
            for(auto &item:queries) {
                auto &q=*item.second;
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
    Response handle(const std::string &command,const Request &call) {
        Response response;
        if(command=="read_context") {
            require(bool(read_context),"read context unavailable");
            const auto &principal=call.principal;require(!principal.empty() && principal.size()<=256,"invalid frontend principal");
            const auto &names=call.names;require(!names.empty() && names.size()<=129,"invalid read context source count");
            std::set<std::string> distinct;
            for(const auto &name:names)require(!name.empty() && name.size()<=256 && distinct.insert(name).second,"invalid/duplicate source");
            auto bindings=read_context(names,principal);require(bindings.size()==names.size(),"read context source count");
            for(size_t i=0;i<names.size();++i){require(bindings[i].source_name==names[i],"read context source mismatch");
                *response.context.add_bindings()=protobuf::to_wire(bindings[i]);}
            return response;
        }
        if (command=="submit_plan" || command=="submit_write_plan" || command=="submit_cursor_plan") {
            const bool writing=command=="submit_write_plan";
            const bool partitioned=command=="submit_cursor_plan";
            require(!writing || bool(write_resolver),"write submission unavailable");
            require(bool(plan_resolver),"plan submission unavailable");
            if(writing)identity(call.operation);
            const auto partitions=call.partitions; require(partitions>0 && partitions<=10000,"invalid partitions");
            std::string principal;
            std::optional<NativeQuery> plan; std::optional<SourceBinding> target;
            {
                principal=call.principal;require(!principal.empty() && principal.size()<=256,"invalid frontend principal");
                require(call.plan.has_value(),"missing query plan");plan=call.plan;validate_native_query(*plan);
                require(protobuf::to_wire(*plan).ByteSizeLong()<=512*1024,"query plan too large");
                // Preserve owned-value validation and size limits without retaining replay payloads.
                if(writing){require(call.target.has_value(),"missing INSERT target");target=call.target;
                    (void)encode_statement(StatementPlan{*plan,target});}
                else (void)encode_native_query(*plan);
            }
            std::lock_guard<std::mutex> guard(mutex); require(!stopping,"Coordinator stopping");
            require(queue.size()<64 && queries.size()<1024,"query registry full");
            require(next_query_id<UINT64_MAX,"query identity exhausted");
            const auto id="q-"+query_namespace+"-"+std::to_string(++next_query_id);
            auto q=std::make_shared<Query>();q->id=id;q->partitions=partitions;
            q->partitioned_result=partitioned;q->plan=std::move(*plan);q->insert_target=std::move(target);
            q->principal=std::move(principal);q->operation=call.operation;
            renew(*q);q->ticket=scheduling_queue.admit(id);queue.push_back(q);
            query_state(*q);queries.emplace(id,q);wake.notify_all();response.id=id;
            response.state="accepted";return response;
        }
        if(command=="write_result") {
            const auto id=call.id;identity(id);
            std::lock_guard<std::mutex> guard(mutex);auto found=queries.find(id);
            require(found!=queries.end(),"unknown write query");renew(*found->second);
            require(found->second->state=="succeeded" && found->second->write_result,"write not committed");
            response.write=protobuf::to_wire(*found->second->write_result);return response;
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
                std::vector<const Query *> live;for(const auto &entry:queries)live.push_back(entry.second.get());
                std::sort(live.begin(),live.end(),[](auto a,auto b){return a->created_ms>b->created_ms;});
                if(live.size()>16)live.resize(16);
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
            out << scheduling_queue.describe() << '\n' << registry.describe()<<"\nCSPARK_LOGGING 1 "<<logging_status_json();
            std::lock_guard<std::mutex> guard(mutex);

            out << "\nCSPARK_QUERIES 1 " << queries.size();
            for (const auto &item : queries) out << '\n' << std::quoted(item.first) << ' ' << item.second->state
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
                auto found=queries.find(id);require(found!=queries.end(),"unknown query");auto &q=*found->second;
                renew(q);
                if(command=="open_result") {
                    require(q.state=="succeeded" && !q.result_schema.empty(),"typed result not ready");
                    if(!q.cursor) {
                        if(!q.remote_files.empty()) {
                            struct RemoteCursor {
                                std::vector<RemoteResultFile> files;
                                ResultDescriptor descriptor;
                                std::string id;
                                size_t index=0;
                                uint64_t sequence=0;
                                int timeout=0;
                                void close() {
                                    if(index<files.size())try {
                                        const auto &file=files[index];
                                        NetworkClient(file.owner,timeout).close_result(file.incarnation,file.key,id);
                                    } catch(...) {} // Result lease remains the fallback owner.
                                }
                                std::shared_ptr<const wire::ResultBatch> fetch(uint64_t outer) {
                                    require(index<files.size(),"remote result exhausted");
                                    for(;;) {
                                        const auto &file=files[index];auto local=descriptor;local.token=file.key;
                                        auto batch=NetworkClient(file.owner,timeout).read_result(file.incarnation,file.key,id,sequence,local);
                                        auto response=std::make_shared<wire::ResultBatch>(*batch);response->set_sequence(outer);
                                        if(batch->end()) {close();++index;sequence=0;response->set_end(index==files.size());}
                                        else {require(sequence<UINT64_MAX,"remote result sequence exhausted");++sequence;}
                                        if(response->end() || response->rows_size())return response;
                                    }
                                }
                            };
                            auto remote=std::make_shared<RemoteCursor>();remote->files=q.remote_files;
                            remote->descriptor={q.key,q.result_schema,limits};remote->id=cursor_id;
                            remote->timeout=std::max(3000,options.rpc_timeout_ms);
                            q.cursor=std::make_shared<ResultCursor>(remote->descriptor,
                                [remote](uint64_t sequence){return remote->fetch(sequence);},[remote]{remote->close();});
                        } else {
                            require(!q.partitioned_result,"remote result selection missing");
                            if(!result_instance)result_instance=std::make_shared<DuckDBInstance>((root/"result-spill").string(),ExecutorResources{1,64000000,{}});
                            q.cursor=std::make_shared<ResultCursor>(result_instance,(root/q.id/"result.parquet").string(),ResultDescriptor{q.key,q.result_schema,limits});
                        }
                        q.cursor_id=cursor_id;query_event(q,"result_cursor_opened");
                    }
                    require(q.cursor_id==cursor_id && !q.cursor->closed() &&
                        q.cursor->descriptor().limits.rows==limits.rows && q.cursor->descriptor().limits.bytes==limits.bytes,"result cursor conflict/closed");
                }
                require(q.cursor && q.cursor_id==cursor_id,"unknown result cursor");cursor=q.cursor;
                if(command=="fetch_batch") {
                    if(cursor->closed())return fetched(FetchResult{{},ResultFetchError("57014","cursor closed")},sequence);
                    if(q.fetching.valid()) {
                        require(q.fetching_sequence==sequence,"another result sequence is pending");
                        if(q.fetching.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready)
                            return pending(sequence);
                        auto ready=q.fetching;q.fetching={};const auto result=ready.get();fetch_event(q,*result,sequence);return fetched(*result,sequence);
                    }
                    auto work=fetch_pool->submit([cursor,sequence] {return fetch_response(cursor,sequence);});
                    if(work) {
                        q.fetching_sequence=sequence;q.fetching=work->share();
                        if(q.fetching.wait_for(std::chrono::milliseconds(0))==std::future_status::ready) {
                            auto ready=q.fetching;q.fetching={};const auto result=ready.get();fetch_event(q,*result,sequence);return fetched(*result,sequence);
                        }
                    }
                    return pending(sequence);
                }
            }
            if(command=="open_result"){response.descriptor=protobuf::to_wire(cursor->descriptor());return response;}
            cursor->close();
            {std::lock_guard<std::mutex> lock(mutex);const auto found=queries.find(id);
                if(found!=queries.end() && found->second->cursor==cursor && !found->second->cursor_close_reported) {
                    found->second->cursor_close_reported=true;query_event(*found->second,"result_cursor_closed");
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
        const auto found=queries.find(id);
        require(found!=queries.end(),"unknown query (released or expired)"); auto &q=*found->second;
        if(command=="status" || command=="query_status")renew(q);
        if (command=="release") {
            require(q.state=="succeeded" || q.state=="failed" || q.state=="cancelled", "query is not terminal");
            require(!q.execution,"query cleanup still in progress");
            require(!q.cursor || q.cursor->closed(),"query result cursor still open");
            release(found,guard);
            {response.state="released";return response;}
        }
        if (command=="cancel") {response.state=cancel_execution(q,guard)?"accepted":"terminal";return response;}
        if(command=="query_status"){response.status=protobuf::to_wire(cspark::QueryStatus{q.id,q.state,q.phase_name(),
            q.state=="cancelled"?"57014":q.state=="failed"?q.sqlstate:"",q.detail});return response;}
        response.artifact.set_state(q.state);response.artifact.set_detail(q.detail);response.artifact.set_key(q.key);
        response.artifact.set_bytes(q.bytes);response.artifact.set_sha256(q.sha256);return response;
    }
    grpc::ServerUnaryReactor *SubmitPlan(grpc::CallbackServerContext *context,
        const wire::SubmitPlanRequest *request, wire::QuerySubmission *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            require(request->submission_version()==1,"unsupported query submission version");
            Request call;call.partitions=request->partitions();call.principal=request->principal();call.plan=protobuf::from_wire(request->plan());
            const auto value=handle("submit_plan",call);response->set_query_id(value.id);
        },false);
    }
    grpc::ServerUnaryReactor *SubmitCursorPlan(grpc::CallbackServerContext *context,
        const wire::SubmitPlanRequest *request, wire::QuerySubmission *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            require(request->submission_version()==1,"unsupported query submission version");
            Request call;call.partitions=request->partitions();call.principal=request->principal();call.plan=protobuf::from_wire(request->plan());
            const auto value=handle("submit_cursor_plan",call);response->set_query_id(value.id);
        },false);
    }
    grpc::ServerUnaryReactor *SubmitWritePlan(grpc::CallbackServerContext *context,
        const wire::SubmitWritePlanRequest *request, wire::QuerySubmission *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            require(request->submission_version()==1,"unsupported query submission version");
            Request call;call.operation=request->operation_id();call.partitions=request->partitions();call.principal=request->principal();call.plan=protobuf::from_wire(request->query());call.target=protobuf::from_wire(request->target());
            const auto value=handle("submit_write_plan",call);response->set_query_id(value.id);
        },false);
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
    // Metadata-only calls never create a Query, admission ticket or Worker task.
    grpc::ServerUnaryReactor *DescribeNative(grpc::CallbackServerContext *context,
        const wire::NativeDescribeRequest *request,wire::NativeDescribeResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            metadata_reply(response,[&] {
                require(bool(native_describe),"native description unavailable");
                require(!request->principal().empty() && request->principal().size()<=256,"invalid frontend principal");
                require(request->analysis().size()<=512*1024,"native analysis request too large");
                auto analysis=decode_native_analysis(request->analysis());
                {std::lock_guard<std::mutex> guard(mutex);require(!stopping,"Coordinator stopping");}
                auto result=encode_native_analysis_result(native_describe(analysis,request->principal()));
                require(result.size()<=512*1024,"native analysis response too large");
                response->set_result(std::move(result));
            });
        },false);
    }
    grpc::ServerUnaryReactor *ExplainPlan(grpc::CallbackServerContext *context,
        const wire::PlanExplanationRequest *request,wire::PlanExplanationResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            metadata_reply(response,[&] {
                require(bool(plan_resolver),"plan explanation unavailable");
                require(!request->principal().empty() && request->principal().size()<=256,"invalid frontend principal");
                require(request->partitions()>0 && request->partitions()<=10000,"invalid partitions");
                require(request->plan().size()<=512*1024,"plan explanation request too large");
                const auto plan=decode_native_query(request->plan());
                {std::lock_guard<std::mutex> guard(mutex);require(!stopping,"Coordinator stopping");}
                const auto compiled=plan_resolver(plan,request->partitions(),request->principal());
                const auto description=std::string("planning_path native")+
                    "\nfallback disabled (explicit path selection)\nworker_capabilities not_checked (validated before dispatch)\n"+describe_plan(compiled);
                require(description.size()<=512*1024 && description.find('\0')==std::string::npos,"plan explanation size/NUL");
                response->set_description(description);
            });
        },false);
    }
    grpc::ServerUnaryReactor *ReadContext(grpc::CallbackServerContext *context,
        const wire::ReadContextRequest *request, wire::ReadContextResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.principal=request->principal();call.names={request->sources().begin(),request->sources().end()};
            const auto value=handle("read_context",call);*response=value.context;
        },false);
    }
    grpc::ServerUnaryReactor *QueryStatus(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::QueryStatus *response) override {
        // Like Health, this reaction must never wait for role work. The handler
        // only try-locks the registry and copies bounded status metadata. In
        // particular it must not queue behind cancellation or scheduler notices
        // in the lifecycle pool: those can wait for an execution fence.
        auto *reactor=context->DefaultReactor();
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
        },true);
    }
    grpc::ServerUnaryReactor *CancelQuery(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("cancel",call);response->set_state(value.state);
        },true);
    }
    grpc::ServerUnaryReactor *ReleaseQuery(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("release",call);response->set_state(value.state);
        },true);
    }
    grpc::ServerUnaryReactor *WriteResult(grpc::CallbackServerContext *context,
        const wire::QueryId *request, wire::WriteResult *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();
            const auto value=handle("write_result",call);*response=value.write;
        },false);
    }
    grpc::ServerUnaryReactor *OpenResult(grpc::CallbackServerContext *context,
        const wire::OpenResultRequest *request, wire::ResultDescriptor *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();call.cursor=request->cursor_id();call.limits={request->limits().rows(),request->limits().bytes()};
            const auto value=handle("open_result",call);*response=value.descriptor;
        },false);
    }
    grpc::ServerUnaryReactor *FetchBatch(grpc::CallbackServerContext *context,
        const wire::FetchBatchRequest *request, wire::FetchBatchResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();call.cursor=request->cursor_id();call.sequence=request->sequence();
            const auto value=handle("fetch_batch",call);*response=value.fetch;
        },false);
    }
    grpc::ServerUnaryReactor *CloseResult(grpc::CallbackServerContext *context,
        const wire::CloseResultRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;call.id=request->request_id();call.cursor=request->cursor_id();
            const auto value=handle("close_result",call);response->set_state(value.state);
        },true);
    }
    grpc::ServerUnaryReactor *Diagnostics(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::DiagnosticResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;
            const auto value=handle("diagnostics",call);*response=value.diagnostics;
        },false);
    }
    grpc::ServerUnaryReactor *Sources(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::SourcesResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;
            const auto value=handle("sources",call);*response=value.sources;
        },false);
    }
    grpc::ServerUnaryReactor *Observe(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::ObservationsResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");
            Request call;
            const auto value=handle("observe",call);*response=value.observations;
        },false);
    }
    grpc::ServerUnaryReactor *RegisterWorker(grpc::CallbackServerContext *context,
        const wire::WorkerRegistrationRequest *request, wire::WorkerRegistrationResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");response->set_registration(registry.register_worker(request->worker_id(),request->incarnation(),protobuf::from_wire(request->endpoint())));response->set_lease_ms(registry.lease_ms());
        },false);
    }
    grpc::ServerUnaryReactor *Heartbeat(grpc::CallbackServerContext *context,
        const wire::HeartbeatRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");registry.heartbeat(request->worker_id(),request->incarnation(),request->registration());response->set_state("accepted");
        },false);
    }
    grpc::ServerUnaryReactor *HeartbeatReport(grpc::CallbackServerContext *context,
        const wire::HeartbeatReportRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");response->set_state(registry.heartbeat_report(request->worker_id(),request->incarnation(),request->registration(),protobuf::from_wire(request->inventory()))?"accepted":"reregister");
        },true);
    }
    grpc::ServerUnaryReactor *DrainWorker(grpc::CallbackServerContext *context,
        const wire::DrainWorkerRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");identity(request->worker_id());registry.drain(request->worker_id(),request->enabled());response->set_state("accepted");
        },true);
    }
    grpc::ServerUnaryReactor *TaskStatusUpdates(grpc::CallbackServerContext *context,
        const wire::TaskStatusUpdatesRequest *request, wire::Ack *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");require(request->updates_size()<=64,"too many status updates");std::vector<TaskStatusUpdate> updates;
            for(const auto &update:request->updates())updates.push_back(protobuf::from_wire(update));
            validate_task_status_updates(updates);
            const auto worker=registry.task_status_sender(request->worker_id(),request->incarnation(),request->registration());
            task_scheduler->status_updates(worker,updates);response->set_state("accepted");
        },true);
    }
    grpc::ServerUnaryReactor *Members(grpc::CallbackServerContext *context,
        const wire::Empty *request, wire::MembersResponse *response) override {
        return server->dispatch(context,[this,request,response] {
            require(request->ByteSizeLong()<=1024*1024,"cluster request too large");for(const auto &member:registry.members()) {
                auto *m=response->add_members();m->set_worker_id(member.worker_id);m->set_incarnation(member.worker.incarnation);
                m->set_registration(member.worker.registration);*m->mutable_endpoint()=protobuf::to_wire(member.worker.endpoint);
                m->set_state(member.state);m->set_slots(member.worker.slots);m->set_threads(member.inventory.threads);
                m->set_memory_bytes(member.inventory.memory_bytes);m->set_reserved(member.reserved);m->set_occupied(member.occupied);
            }
        },false);
    }
    // Observation only: callers cancelled before dispatch never enter execute_query.
    void trace_unstarted(const Query &q) noexcept {
        if(!cspark_query_trace_enabled())return;
        try {
            const auto target=fs::path(cspark_query_trace_directory())/q.id;fs::create_directories(target);
            WallIntervals intervals;intervals.record("admission_queue",q.trace_created);
            std::ofstream out(target/".query-service-timings.json.tmp");
            out<<"{\"version\":2,\"execution_id\":\"\",\"outcome\":\""<<q.state<<"\",\"execution_entered\":false,\"timeline\":";
            intervals.write_json(out);out<<"}\n";out.close();
            if(out)fs::rename(target/".query-service-timings.json.tmp",target/"query-service-timings.json");
        }catch(...) {}
    }
    // Caller holds the query registry mutex after deciding the execution outcome.
    void finish_execution(Query &q) {
        query_state(q);
        q.finished_ms=now_ms();
        scheduling_queue.close(q.ticket);
        q.execution.reset();
    }
    void dispatch() {
        // These are query callers (planning, waiting for scheduler events, final
        // result/table handoff), not independent task scheduling threads. Bound
        // their number separately from Worker slots and reap completed callers.
        while (true) {
            std::unique_lock<std::mutex> guard(mutex);
            wake.wait_for(guard,std::chrono::milliseconds(10));
            for (auto it=callers.begin();it!=callers.end();) {
                if (it->done->load()) {
                    auto finished=std::move(*it);it=callers.erase(it);
                    guard.unlock();finished.thread.join();guard.lock();
                }
                else ++it;
            }
            if(stopping)return;
            if(queue.empty() || callers.size()>=64)continue;
            auto q=queue.front();queue.pop_front();
            if(q->cancel_accepted)continue;
            auto done=std::make_shared<std::atomic<bool>>(false);
            try {
                callers.push_back({std::thread([this,q,done] {
                    execute_query(q);
                    done->store(true); wake.notify_all();
                }),done});
            } catch(const std::exception &e) {
                q->state="failed";q->detail=e.what();finish_execution(*q);trace_unstarted(*q);
            }
        }
    }
    void execute_query(const std::shared_ptr<Query> &q) {
        WallIntervals intervals;
        const auto service_started=intervals.enabled()?std::chrono::steady_clock::now():std::chrono::steady_clock::time_point{};
        const char *active_phase=nullptr;
        auto phase_started=service_started;
        int64_t planning_ns=0,initialization_ns=0;
        auto trace_guard=trace_finally([&]() noexcept {
            if(!intervals.enabled())return;
            if(active_phase){
                intervals.record(active_phase,phase_started);
                if(std::strcmp(active_phase,"planning")==0)planning_ns=intervals.duration_ns("planning");
                if(std::strcmp(active_phase,"initialization")==0)initialization_ns=intervals.duration_ns("initialization");
            }
            intervals.record("service",service_started);
            try {
                const auto sink=cspark_query_trace_directory();if(!sink || !*sink)return;
                std::string outcome,execution_id;{std::lock_guard<std::mutex> guard(mutex);outcome=q->state;execution_id=q->trace_execution_id.data();}
                const auto target=fs::path(sink)/q->id;fs::create_directories(target);
                std::ofstream out(target/".query-service-timings.json.tmp");
                out<<"{\"version\":2,\"execution_id\":\""<<execution_id<<"\",\"outcome\":\""<<outcome<<"\",\"planning_ns\":"<<planning_ns
                   <<",\"initialization_ns\":"<<initialization_ns<<",\"timeline\":";
                intervals.write_json(out);out<<"}\n";out.close();
                if(out)fs::rename(target/".query-service-timings.json.tmp",target/"query-service-timings.json");
            } catch(...) {}
        });
        if(intervals.enabled()) intervals.record("admission_queue",q->trace_created);
        {
            std::lock_guard<std::mutex> guard(mutex);
            if(q->cancel_accepted)return;
            q->state="running";q->phase=QueryPhase::Planning;q->started_ms=now_ms();query_state(*q);
        }
        try {
            const auto planning_started=std::chrono::steady_clock::now();
            active_phase="planning";phase_started=planning_started;
            const auto elapsed_ns=[](auto start) {return std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now()-start).count();};
            std::optional<PreparedClusterWrite> writing;
            auto compiled=[&] {
                PlanningTraceContext trace_context(intervals);
                if(q->insert_target){writing=write_resolver({q->plan,q->insert_target},q->partitions,q->principal,q->operation);require(bool(writing->publish),"missing write publication callback");}
                return writing?CompiledQuery(std::move(writing->plan)):plan_resolver(q->plan,q->partitions,q->principal);
            }();
            {
                std::lock_guard<std::mutex> guard(mutex);
                if(q->cancel_accepted || stopping){q->state="cancelled";finish_execution(*q);return;}
            }
            planning_ns=elapsed_ns(planning_started);
            intervals.record("planning",planning_started);active_phase=nullptr;
            const auto initialization_started=std::chrono::steady_clock::now();
            active_phase="initialization";phase_started=initialization_started;
            auto execution=std::make_shared<NetworkCoordinator>(root/q->id,options,scheduling_queue.scheduling(q->ticket,registry.scheduling()),task_scheduler,root/".query-logs");
            initialization_ns=elapsed_ns(initialization_started);
            intervals.record("initialization",initialization_started);active_phase=nullptr;
            const auto snapshot_started=std::chrono::steady_clock::now();
            active_phase="plan_snapshot";phase_started=snapshot_started;
            auto definition=make_plan_snapshot(std::move(static_cast<ExecutionPlan &>(compiled)),execution->query_id());
            const auto &plan=definition->plan();
            intervals.record("plan_snapshot",snapshot_started);active_phase=nullptr;
            const auto description_started=std::chrono::steady_clock::now();
            active_phase="plan_description";phase_started=description_started;
            auto description=std::make_shared<const PlanDescription>(*definition);
            intervals.record("plan_description",description_started);active_phase=nullptr;
            bool cancel_after_install=false;
            {
                std::lock_guard<std::mutex> guard(mutex);
                q->execution=execution;q->diagnostics=execution->diagnostics();q->execution_id=execution->query_id();if(intervals.enabled())std::strncpy(q->trace_execution_id.data(),execution->query_id().c_str(),q->trace_execution_id.size()-1);q->phase=QueryPhase::Execution;q->execution_plan=std::move(description);query_state(*q);
                cancel_after_install=q->cancel_accepted || stopping;
            }
            if(cancel_after_install)execution->request_cancel();
            if(writing) {
                active_phase="execution";phase_started=std::chrono::steady_clock::now();
                auto selected=execution->execute_table(definition);
                intervals.record("execution",phase_started);
                active_phase="result_publication";phase_started=std::chrono::steady_clock::now();
                {
                    std::unique_lock<std::mutex> guard(mutex);
                    wake.wait(guard,[&] { return q->cancellation_checks==0; });
                    if(q->cancel_accepted || stopping)throw Cancelled();
                    q->phase=QueryPhase::Publication;query_state(*q);
                }
                // No Query mutex held across the native transaction RPC. Once
                // publication begins, cancel/lease/shutdown cannot claim rollback.
                auto result=writing->publish(selected,execution->query_id());
                require(result.operation==q->operation && result.table_id==q->insert_target->snapshot->table_id &&
                        result.revision>q->insert_target->snapshot->catalog_revision,"write confirmation mismatch");
                encode_write_result(result);
                std::lock_guard<std::mutex> guard(mutex);
                q->write_result=std::move(result);q->state="succeeded";q->phase=QueryPhase::Result;
                finish_execution(*q);
                return;
            }
            Schema result_schema;
            {
                const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
                require(stage!=plan.stages.end(),"missing result stage");
                result_schema=stage_output_schema(*stage,plan.result_port);validate_schema(result_schema);
            }
            const auto execution_started=std::chrono::steady_clock::now();
            active_phase="execution";phase_started=execution_started;
            auto delivered = execution->execute_result(definition, compiled.adaptive, q->partitioned_result ?
                QueryResultDelivery::RemotePartitions : QueryResultDelivery::LocalFile);
            intervals.record("execution",execution_started);active_phase=nullptr;
            active_phase="result_publication";phase_started=std::chrono::steady_clock::now();
            auto remote_files = std::move(delivered.remote_files);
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
            auto result_key="result-"+token();
            if(!q->partitioned_result)server->publish(result_key,result,std::make_shared<const LogContext>(query_context(*q)));
            std::lock_guard<std::mutex> guard(mutex);
            // execute() returned only after successful publication. Consumer
            // expiry/shutdown may discard the result, never cancel that fact.
            q->remote_files=std::move(remote_files);
            q->result_renewals=std::move(renewals);
            q->renewal_due=std::move(renewal_due);
            // Even an expired consumer keeps the publication identity so its
            // ordinary release can revoke the artifact before deleting files.
            q->key=std::move(result_key);q->bytes=delivered.bytes;q->sha256=std::move(delivered.sha256);
            q->result_schema=std::move(result_schema);q->state="succeeded";
            finish_execution(*q);
        } catch (const std::exception &e) {
            std::lock_guard<std::mutex> guard(mutex);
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
ClusterQueryService::ClusterQueryService(Endpoint bind,std::string advertise,fs::path root,NetworkOptions options,int lease_ms,ClusterPlanResolver plan_resolver,QueryConsumptionOptions consumption,ClusterReadContextResolver read_context,std::vector<ClusterCatalogSource> catalog_sources,ClusterWriteResolver write_resolver,ClusterNativeDescribeResolver native_describe)
    : impl_(std::make_unique<Impl>(bind,std::move(advertise),std::move(root),std::move(options),lease_ms,std::move(plan_resolver),consumption,std::move(read_context),std::move(catalog_sources),std::move(write_resolver),std::move(native_describe))) {}
ClusterQueryService::~ClusterQueryService()=default;
Endpoint ClusterQueryService::endpoint() const { return impl_->server->endpoint(); }
} // namespace cspark
