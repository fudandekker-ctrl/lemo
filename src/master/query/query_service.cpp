#include "cspark/transport/server.hpp"
#include "cspark/common/wall_intervals.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/master/planning_error.hpp"
#include "cspark/master/result_cursor.hpp"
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
struct ClusterQueryService::Impl {
    static uint64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    }
    struct Query {
        std::string id, sql, state="queued", detail, key, sha256;
        std::optional<BoundPlan> bound_plan, insert_target;
        std::optional<WriteResult> write_result;
        std::string sqlstate="XX000";
        bool publishing=false, partitioned_result=false;
        std::vector<RemoteResultFile> remote_files;
        std::chrono::steady_clock::time_point remote_renew_at;
        std::string plan_wire, principal, phase="admission";
        Schema result_schema;
        std::string cursor_id;
        std::shared_ptr<ResultCursor> cursor;
        uint32_t fetch_version=0;
        uint64_t fetching_sequence=0;
        std::shared_future<std::shared_ptr<const std::string>> fetching;
        uint32_t partitions=2;
        uint64_t bytes=0, ticket=UINT64_MAX;
        uint64_t result_reserved=0;
        uint64_t created_ms=now_ms(), started_ms=0, finished_ms=0;
        std::string execution_plan;
        // Accepted execution cancellation and consumer expiry are independent.
        bool cancel_accepted=false, expired=false;
        bool release_requested=false, releasing=false;
        unsigned cancellation_checks=0;
        std::chrono::steady_clock::time_point deadline;
        std::shared_ptr<NetworkCoordinator> execution;
    };
    fs::path root;
    ClusterCompiler compiler;
    ClusterPlanResolver plan_resolver;
    ClusterReadContextResolver read_context;
    ClusterWriteResolver write_resolver;
    ClusterNativeDescribeResolver native_describe;
    std::vector<ClusterCatalogSource> catalog_sources;
    NetworkOptions options;
    ClusterRegistry registry;
    std::shared_ptr<DuckDBInstance> result_instance;
    QueryConsumptionOptions consumption;
    uint64_t result_reserved=0; // guarded by mutex, returned only after deletion
    std::thread sweeper;
    std::ofstream scheduling_events;
    FifoTaskQueue scheduling_queue;
    std::mutex mutex;
    std::mutex failure_diagnostics_mutex; // advisory archive only; never the scheduler lock
    std::condition_variable wake;
    bool stopping=false;
    std::map<std::string,std::shared_ptr<Query>> queries;
    std::deque<std::shared_ptr<Query>> queue;
    std::deque<std::pair<std::string,std::string>> observations;
    std::shared_ptr<TaskSchedulerImpl> task_scheduler = std::make_shared<TaskSchedulerImpl>();
    std::unique_ptr<AsyncWorkPool> fetch_pool;
    struct QueryCaller { std::thread thread; std::shared_ptr<std::atomic<bool>> done; };
    std::vector<QueryCaller> callers;
    std::thread dispatcher;
    std::unique_ptr<NetworkServer> server;
    int lock_fd=-1;
    Impl(Endpoint bind,std::string advertise,fs::path directory,ClusterCompiler compile,NetworkOptions config,int lease,ClusterPlanResolver resolve,QueryConsumptionOptions consume,ClusterReadContextResolver read,std::vector<ClusterCatalogSource> sources,ClusterWriteResolver write,ClusterNativeDescribeResolver describe)
        : root(fs::absolute(directory)),compiler(std::move(compile)),plan_resolver(std::move(resolve)),read_context(std::move(read)),write_resolver(std::move(write)),native_describe(std::move(describe)),catalog_sources(std::move(sources)),options(std::move(config)),registry(lease,options.rpc_timeout_ms),consumption(consume),
          scheduling_queue([this](const std::string &event) {
              scheduling_events << event << std::endl;
              require(bool(scheduling_events),"cannot write scheduling diagnostics");
          }) {
        require(consumption.lease_ms>=100 && consumption.lease_ms<=3600000 && consumption.sweep_ms>=10 && consumption.sweep_ms<=consumption.lease_ms,"invalid consumption lease");
        require(bool(compiler) || bool(plan_resolver),"missing compiler/plan resolver");
        fs::create_directories(root);
        lock_fd=::open((root/"coordinator.lock").c_str(),O_CREAT|O_RDWR,0600);
        require(lock_fd>=0,"cannot open Coordinator lock");
        if (::flock(lock_fd,LOCK_EX|LOCK_NB)!=0) { ::close(lock_fd); lock_fd=-1; throw std::runtime_error("Coordinator root already in use"); }
        try {
            // A new service boot has a separate namespace. Earlier jobs remain available for manual recovery.
            root/= "session-"+token(); fs::create_directories(root);
            fs::create_directory(root/".released-ids");
            fs::create_directory(root/".cancelled-ids");
            result_instance=std::make_shared<DuckDBInstance>((root/"result-spill").string(),ExecutorResources{1,64000000,{}});
            fetch_pool=std::make_unique<AsyncWorkPool>(4,64);
            scheduling_events.open(root/"scheduling.log"); require(bool(scheduling_events),"cannot open scheduling diagnostics");
            server=std::make_unique<NetworkServer>(bind,advertise,root/"rpc",
                [this](const std::string &request) { return handle(request); }, ServerOptions{32768,1024,12});
            options.advertise_host=advertise;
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
        std::vector<std::shared_ptr<ResultCursor>> cursors;
        {std::lock_guard<std::mutex> guard(mutex);for(auto &item:queries)if(item.second->cursor)cursors.push_back(item.second->cursor);}
        for(auto &cursor:cursors)cursor->close();
        fetch_pool.reset(); // Join active/queued fetches before callbacks lose this owner.
        server.reset();
    }
    ~Impl() { shutdown(); if (lock_fd>=0) ::close(lock_fd); }
    // The Coordinator may wait for an in-flight submit fence. Never retain the
    // service registry mutex across that wait, or one slow Worker blocks all RPCs.
    bool cancel_execution(Query &q, std::unique_lock<std::mutex> &guard) {
        if (q.publishing || (q.state!="queued" && q.state!="running")) return false;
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
            if (!accepted || q.publishing) return false;
        }
        q.cancel_accepted=true;
        scheduling_queue.close(q.ticket);
        if (q.state=="queued") {
            queue.erase(std::remove(queue.begin(),queue.end(),queries.at(q.id)),queue.end());
            q.state="cancelled";
        }
        return true;
    }
    void renew(Query &q) {
        require(!q.expired,"query consumption lease expired");
        require(!q.release_requested,"query result release requested");
        if(q.bound_plan)q.deadline=std::chrono::steady_clock::now()+std::chrono::milliseconds(consumption.lease_ms);
    }
    static std::map<std::pair<std::string,std::string>,Endpoint> result_owners(const Query &q) {
        std::map<std::pair<std::string,std::string>,Endpoint> owners;
        for(const auto &file:q.remote_files)owners.emplace(std::make_pair(file.owner.str(),file.incarnation),file.owner);
        return owners;
    }
    void drop_remote_cache(const std::shared_ptr<Query> &q) {
        // The cursor has dropped its stream before this callback. Only one
        // downloaded partition is owned by this query at a time.
        fs::remove_all(root/q->id/"result-fetch");
        std::lock_guard<std::mutex> guard(mutex);
        result_reserved-=q->result_reserved;q->result_reserved=0;
    }
    std::string acquire_remote_file(const std::shared_ptr<Query> &q,size_t index,const std::function<void()> &check) {
        RemoteResultFile file;
        {
            std::lock_guard<std::mutex> guard(mutex);
            require(!stopping && !q->expired && !q->release_requested && index<q->remote_files.size(),"remote consumer unavailable");
            require(q->result_reserved==0,"previous result partition cleanup incomplete");
            file=q->remote_files[index];
            if(file.bytes>consumption.result_staging_bytes-result_reserved)
                throw ResultFetchError("54000","result partition staging capacity exhausted");
            result_reserved+=file.bytes;q->result_reserved=file.bytes;
        }
        const auto directory=root/q->id/"result-fetch";
        const auto path=directory/(std::to_string(index)+".parquet");
        try {
            check();fs::create_directories(directory);
            require(fs::space(directory).available>=file.bytes,"insufficient result partition filesystem space");
            NetworkClient client(file.owner,std::max(3000,options.rpc_timeout_ms));
            try {client.renew_result(file.incarnation,file.key,3600000);}
            catch(const std::bad_alloc &) {throw;}
            catch(const std::exception &e) {throw ResultFetchError("08006",std::string("result lease unavailable: ")+e.what());}
            check();
            client.download(file.key,file.bytes,path,check);
            const auto actual=fingerprint_local_file(path,check);
            require(actual.bytes==file.bytes && actual.sha256==file.sha256,"remote result partition changed");
            check();return path.string();
        } catch (...) {
            try {drop_remote_cache(q);} catch (...) {} // Failed deletion still owns quota.
            throw;
        }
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
    std::string observation(const Query &q) {
        std::ostringstream out;
        out << std::quoted(q.id) << ' ' << std::quoted(q.state) << ' ' << std::quoted(q.phase)
            << ' ' << q.created_ms << ' ' << q.started_ms << ' ' << q.finished_ms
            << ' ' << std::quoted(q.detail) << ' ' << std::quoted(q.execution_plan.substr(0,32768))
            << ' ' << std::quoted(diagnostic(root/q.id/"events.log",32768))
            << ' ' << std::quoted(diagnostic(root/q.id/"coordinator-timings.json",8192))
            << ' ' << std::quoted(diagnostic(root/q.id/"stage-statistics.txt",8192))
            << ' ' << std::quoted(diagnostic(root/q.id/"task-timings.log",32768));
        return out.str();
    }
    void retain_failure_diagnostics(const Query &q) noexcept {
        if(q.state!="failed")return;
        try {
            std::lock_guard<std::mutex> archive_guard(failure_diagnostics_mutex);
            const auto archive=root/".failure-diagnostics",temporary=archive/("."+q.id+".tmp"),target=archive/q.id;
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
            if(const auto *sink=std::getenv("CSPARK_AQE_DIAGNOSTICS_DIR"))if(*sink)aqe=fs::path(sink)/q.id/"aqe-diagnostics.json";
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
            const auto events=diagnostic(root/q.id/"events.log",32768);
            if(!events.empty())write("events-tail.log",events);
            std::ostringstream record;
            record<<"CSPARK_QUERY_FAILURE 1\nadvisory 1\nquery "<<std::quoted(q.id)
                <<"\nstate "<<std::quoted(q.state)<<"\nsqlstate "<<std::quoted(q.sqlstate)
                <<"\nphase "<<std::quoted(q.phase)<<"\ncreated_ms "<<q.created_ms<<"\nstarted_ms "<<q.started_ms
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
            try {std::error_code ignored;fs::remove_all(root/".failure-diagnostics"/("."+q.id+".tmp"),ignored);}catch(...) {}
            // Diagnostics never prevent result release or change the original error.
            try {std::cerr<<"query failure diagnostics unavailable query="<<q.id<<'\n';}catch(...) {}
        }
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
        std::string observed;
        try {
            {std::ofstream marker(root/".released-ids"/snapshot.id);marker<<snapshot.id<<'\n';
                marker.close();require(bool(marker),"cannot mark released query");}
            // Diagnostics are advisory and cannot prevent payload cleanup.
            try {observed=observation(snapshot);} catch (...) {}
            retain_failure_diagnostics(snapshot);
            // Retain existing per-attempt evidence before ordinary release.
            // This sink is diagnostic only and never participates in recovery.
            if (const auto sink=std::getenv("CSPARK_AQE_TELEMETRY_DIR"); sink && *sink) {
                try {
                    const auto target=fs::path(sink)/snapshot.id;
                    fs::create_directories(target);
                    for (const auto *name : {"task-timings.log", "events.log", "coordinator-timings.json", "coordinator-intervals.json", "control-intervals.json", "stage-statistics.txt", "optimizer-feedback.txt", "execution.plan"}) {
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
                catch (...) {}
            }
            fs::remove_all(root/snapshot.id);
        } catch (...) {
            guard.lock();q.releasing=false;throw;
        }
        guard.lock();
        try {
            observations.emplace_back(q.id,std::move(observed));
            if(observations.size()>16)observations.pop_front();
        } catch (...) {}
        result_reserved-=q.result_reserved;q.result_reserved=0;
        queries.erase(found);
    }
    void sweep() {
        for(;;) {
            std::vector<std::shared_ptr<Query>> expired,refresh;
            {
                std::unique_lock<std::mutex> guard(mutex);
                wake.wait_for(guard,std::chrono::milliseconds(consumption.sweep_ms),[this]{return stopping;});
                if(stopping)return;
                const auto now=std::chrono::steady_clock::now();
                for(auto &item:queries) {
                    auto &q=*item.second;
                    if(!q.expired && !q.release_requested && now<q.deadline && !q.remote_files.empty() && now>=q.remote_renew_at) {
                        refresh.push_back(item.second);q.remote_renew_at=now+std::chrono::minutes(1);
                    }
                    if(!q.bound_plan || q.publishing || (!q.expired && now<q.deadline))continue;
                    q.expired=true;
                    expired.push_back(item.second);
                }
                for (auto &q:expired) cancel_execution(*q, guard);
            }
            for(const auto &q:refresh) {
                try {
                    for(const auto &owner:result_owners(*q))NetworkClient(owner.second,std::max(3000,options.rpc_timeout_ms))
                        .renew_results(owner.first.second,q->remote_files.front().identity.query_id,3600000);
                    std::lock_guard<std::mutex> guard(mutex);q->remote_renew_at=std::chrono::steady_clock::now()+std::chrono::minutes(10);
                } catch(const std::exception &e) {
                    std::lock_guard<std::mutex> guard(mutex);q->detail=(std::string("result lease renewal: ")+e.what()).substr(0,4096);
                }
            }
            for(const auto &q:expired) {
                // The cursor can be pulling a chunk. Interrupt outside the Query
                // registry lock, wait for it to drop its file reference, then erase.
                if(q->cursor)q->cursor->close();
                std::unique_lock<std::mutex> guard(mutex);
                const auto found=queries.find(q->id);
                if(found!=queries.end() && found->second==q && !q->execution && q->state!="running") {
                    if(q->releasing)continue;
                    try {release(found,guard);}catch(const std::exception &e){q->detail=std::string("result cleanup: ")+e.what();}
                }
            }
        }
    }
    static std::shared_ptr<const std::string> fetch_response(const std::shared_ptr<ResultCursor> &cursor,uint64_t sequence) {
        try {return cursor->fetch_shared(sequence);}
        catch(const ResultFetchError &e) {return std::make_shared<const std::string>(encode_result_error(e));}
        catch(const Cancelled &e) {return std::make_shared<const std::string>(encode_result_error(ResultFetchError("57014",e.what())));}
    }
    std::string handle(const std::string &request) {
        std::string response;
        Reader in(request); const auto command=in.word();
        if(command=="describe_native") {
            // Binding metadata only: no admission ticket, execution directory,
            // Stage, Worker reservation or query identity belongs to this path.
            try {
                require(in.number(1)==1 && bool(native_describe),"native description unavailable/version mismatch");
                const auto principal=in.text(256);require(!principal.empty(),"empty frontend principal");
                const auto analysis=decode_native_analysis(in.text(512*1024));in.end();
                {std::lock_guard<std::mutex> guard(mutex);require(!stopping,"Coordinator stopping");}
                return encode_native_analysis_result(native_describe(analysis,principal));
            } catch(const ClusterQueryError &e) {
                return encode_result_error(ResultFetchError(e.sqlstate,std::string(e.what()).substr(0,4096)));
            } catch(const std::invalid_argument &e) {
                return encode_result_error(ResultFetchError("0A000",std::string(e.what()).substr(0,4096)));
            } catch(const std::bad_alloc &) {
                return encode_result_error(ResultFetchError("53200","native description allocation failed"));
            } catch(const std::exception &e) {
                return encode_result_error(ResultFetchError("XX000",std::string(e.what()).substr(0,4096)));
            }
        }
        if(command=="explain_plan") {
            // Planning is read-only: no Query identity, admission ticket, cursor,
            // Worker reservation or execution directory is created here.
            try {
                require(in.number(1)==1 && bool(plan_resolver),"plan explanation unavailable/version mismatch");
                const auto partitions=in.number(10000);require(partitions>0,"zero partitions");
                const auto principal=in.text(256);require(!principal.empty(),"empty frontend principal");
                const auto plan=decode_bound_plan(in.text(512*1024));in.end();
                {std::lock_guard<std::mutex> guard(mutex);require(!stopping,"Coordinator stopping");}
                const auto compiled=plan_resolver(plan,partitions,principal);
                const auto description=std::string("planning_path ")+(plan.native_query?"native":"legacy")+
                    "\nfallback disabled (explicit path selection)\n"
                    "worker_capabilities not_checked (validated before dispatch)\n"+describe_plan(compiled.plan);
                require(description.size()<=512*1024 && description.find('\0')==std::string::npos,"plan explanation size/NUL");
                return description;
            } catch(const ClusterQueryError &e) {
                return encode_result_error(ResultFetchError(e.sqlstate,std::string(e.what()).substr(0,4096)));
            } catch(const std::invalid_argument &e) {
                return encode_result_error(ResultFetchError("0A000",std::string(e.what()).substr(0,4096)));
            } catch(const std::bad_alloc &) {
                return encode_result_error(ResultFetchError("53200","plan explanation allocation failed"));
            } catch(const std::exception &e) {
                return encode_result_error(ResultFetchError("XX000",std::string(e.what()).substr(0,4096)));
            }
        }
        if(command=="task_status_updates") {
            const auto id=in.text(80),incarnation=in.text(80),registration=in.text(80),wire=in.text(65536);in.end();
            const auto updates=decode_task_status_updates(wire);
            const auto worker=registry.task_status_sender(id,incarnation,registration);
            task_scheduler->status_updates(worker,updates);return "accepted";
        }
        if (handle_membership_request(registry,request,response)) return response;
        if(command=="read_context") {
            require(in.number(1)==1 && bool(read_context),"read context unavailable/version mismatch");
            const auto principal=in.text(256);require(!principal.empty(),"empty frontend principal");
            const auto count=in.number(129);require(count>0,"empty read context");std::vector<std::string> names;
            for(uint32_t i=0;i<count;++i){auto name=in.text(256);require(!name.empty() && std::find(names.begin(),names.end(),name)==names.end(),"invalid/duplicate source");names.push_back(name);}
            in.end();auto bindings=read_context(names,principal);require(bindings.size()==names.size(),"read context source count");
            std::vector<std::string> encoded;
            for(size_t i=0;i<names.size();++i){require(bindings[i].source_name==names[i] && !bindings[i].relational,"read context source mismatch");encoded.push_back(encode_bound_plan(bindings[i]));}
            return encode_read_context(encoded);
        }
        if (command=="submit" || command=="submit_plan" || command=="submit_write_plan" || command=="submit_cursor_plan") {
            const bool writing=command=="submit_write_plan";
            const bool partitioned=command=="submit_cursor_plan";
            const bool typed=command!="submit";
            require(!writing || bool(write_resolver),"write submission unavailable");
            if (typed) require(in.number(1)==1 && bool(plan_resolver),"plan submission unavailable/version mismatch");
            else require(bool(compiler),"SQL submission unavailable");
            const auto id=in.text(80); identity(id);
            const auto partitions=in.number(10000); require(partitions>0,"zero partitions");
            std::string sql,wire,principal;
            std::optional<BoundPlan> plan,target;
            if (typed) {
                principal=in.text(256);require(!principal.empty(),"empty frontend principal");
                if(writing){auto statement=decode_statement(in.text(512*1024));require(bool(statement.insert_target),"missing INSERT target");
                    wire=encode_statement(statement);plan=std::move(statement.query);target=std::move(statement.insert_target);}
                else {plan=decode_bound_plan(in.text(512*1024));wire=encode_bound_plan(*plan);}
            } else { sql=in.text();require(!sql.empty(),"empty SQL"); }
            in.end();
            std::lock_guard<std::mutex> guard(mutex); require(!stopping,"Coordinator stopping");
            const auto found=queries.find(id);
            if (found!=queries.end()) {
                auto &q=*found->second;
                require(bool(q.bound_plan)==typed && bool(q.insert_target)==writing && q.partitioned_result==partitioned && q.sql==sql && q.plan_wire==wire && q.principal==principal &&
                    q.partitions==partitions,"request ID reused with different query");
                renew(q);
            } else {
                require(!fs::exists(root/".released-ids"/id),"query ID was released");
                require(!fs::exists(root/id),"request ID conflicts with an existing service path");
                require(queue.size()<64 && queries.size()<1024,"query registry full");
                auto q=std::make_shared<Query>(); q->id=id;q->sql=std::move(sql);q->partitions=partitions;
                q->partitioned_result=partitioned;q->bound_plan=std::move(plan);q->insert_target=std::move(target);q->plan_wire=std::move(wire);q->principal=std::move(principal);
                renew(*q);
                if(fs::exists(root/".cancelled-ids"/id)) {q->cancel_accepted=true;q->state="cancelled";}
                else {q->ticket=scheduling_queue.admit(id);queue.push_back(q);}
                queries.emplace(id,q);wake.notify_all();
            }
            return "accepted";
        }
        if(command=="write_result") {
            require(in.number(1)==1,"write result version");const auto id=in.text(80);identity(id);in.end();
            std::lock_guard<std::mutex> guard(mutex);auto found=queries.find(id);
            require(found!=queries.end(),"unknown write query");renew(*found->second);
            require(found->second->state=="succeeded" && found->second->write_result,"write not committed");
            return encode_write_result(*found->second->write_result);
        }
        if(command=="sources") {
            in.end();std::ostringstream out;out << "CSPARK_SOURCES 1 " << catalog_sources.size();
            for(const auto &s:catalog_sources)out << '\n' << std::quoted(s.source) << ' ' << std::quoted(s.endpoint) << ' ' << std::quoted(s.table);
            return out.str();
        }
        if(command=="observe") {
            in.end();std::lock_guard<std::mutex> guard(mutex);
            std::vector<const Query *> live;for(const auto &entry:queries)live.push_back(entry.second.get());
            std::sort(live.begin(),live.end(),[](auto a,auto b){return a->created_ms>b->created_ms;});
            if(live.size()>16)live.resize(16);
            std::ostringstream out;out << "CSPARK_OBSERVATIONS 2 " << now_ms() << ' ' << live.size()+observations.size();
            for(const auto *q:live)out << '\n' << observation(*q);
            for(auto it=observations.rbegin();it!=observations.rend();++it)out << '\n' << it->second;
            return out.str();
        }
        if (command=="diagnostics") {
            in.end();
            std::ostringstream out;
            out << scheduling_queue.describe() << '\n' << registry.describe();
            std::lock_guard<std::mutex> guard(mutex);
            out << "\nCSPARK_RESULT_STAGING 1 " << consumption.result_staging_bytes << ' ' << result_reserved;
            out << "\nCSPARK_QUERIES 1 " << queries.size();
            for (const auto &item : queries) out << '\n' << std::quoted(item.first) << ' ' << item.second->state
                << ' ' << std::quoted(item.second->detail);
            return out.str();
        }
        if(command=="open_result" || command=="fetch_batch" || command=="close_result") {
            const auto version=in.number(command=="fetch_batch"?2:1);
            require(version>=1,"result version");const auto id=in.text(80);identity(id);
            const auto cursor_id=in.text(80);identity(cursor_id);
            ResultLimits limits;uint64_t sequence=0;
            if(command=="open_result") {limits.rows=in.number(1024);limits.bytes=in.number(1024*1024);limits.validate();}
            else if(command=="fetch_batch")sequence=wire_text::integer(in.word(),UINT64_MAX);
            in.end();std::shared_ptr<ResultCursor> cursor;
            {
                std::lock_guard<std::mutex> guard(mutex);
                require(!stopping,"Coordinator stopping");
                auto found=queries.find(id);require(found!=queries.end(),"unknown query");auto &q=*found->second;
                renew(q);
                if(command=="open_result") {
                    require(q.state=="succeeded" && !q.result_schema.empty(),"typed result not ready");
                    if(!q.cursor) {
                        if(!q.remote_files.empty()) {
                            std::weak_ptr<Query> weak=found->second;
                            q.cursor=std::make_shared<ResultCursor>(result_instance,std::vector<std::string>(q.remote_files.size()),
                                ResultDescriptor{q.key,q.result_schema,limits},
                                [this,weak](size_t index,const std::function<void()> &check) {
                                    auto query=weak.lock();require(bool(query),"result consumer released");
                                    return acquire_remote_file(query,index,check);
                                },[this,weak](size_t) {if(auto query=weak.lock())drop_remote_cache(query);});
                        } else {
                            require(!q.partitioned_result,"remote result selection missing");
                            q.cursor=std::make_shared<ResultCursor>(result_instance,(root/q.id/"result.parquet").string(),ResultDescriptor{q.key,q.result_schema,limits});
                        }
                        q.cursor_id=cursor_id;
                    }
                    require(q.cursor_id==cursor_id && !q.cursor->closed() &&
                        q.cursor->descriptor().limits.rows==limits.rows && q.cursor->descriptor().limits.bytes==limits.bytes,"result cursor conflict/closed");
                }
                require(q.cursor && q.cursor_id==cursor_id,"unknown result cursor");cursor=q.cursor;
                if(command=="fetch_batch") {
                    if(!q.fetch_version)q.fetch_version=static_cast<uint32_t>(version);
                    require(q.fetch_version==version,"result fetch version changed for cursor");
                    if(version==2) {
                        if(cursor->closed())return encode_result_error(ResultFetchError("57014","cursor closed"));
                        if(q.fetching.valid()) {
                            require(q.fetching_sequence==sequence,"another result sequence is pending");
                            if(q.fetching.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready)
                                return encode_result_pending(sequence);
                            auto ready=q.fetching;q.fetching={};return *ready.get();
                        }
                        auto work=fetch_pool->submit([cursor,sequence] {return fetch_response(cursor,sequence);});
                        if(work) {
                            q.fetching_sequence=sequence;q.fetching=work->share();
                            if(q.fetching.wait_for(std::chrono::milliseconds(0))==std::future_status::ready) {
                                auto ready=q.fetching;q.fetching={};return *ready.get();
                            }
                        }
                        return encode_result_pending(sequence);
                    }
                }
            }
            if(command=="open_result")return encode_result_descriptor(cursor->descriptor());
            if(command=="fetch_batch") {
                return *fetch_response(cursor,sequence);
            }
            cursor->close();return "closed";
        }
        require(command=="status" || command=="query_status" || command=="cancel" || command=="release","unknown command");
        const auto id=in.text(80); identity(id); in.end();
        std::unique_lock<std::mutex> guard(mutex);
        const auto found=queries.find(id);
        if(command=="cancel" && found==queries.end()) {
            if(fs::exists(root/".released-ids"/id))return "terminal";
            std::ofstream marker(root/".cancelled-ids"/id);marker<<id<<'\n';require(bool(marker),"cannot mark cancelled request");return "accepted";
        }
        if (command=="release" && found==queries.end() && fs::exists(root/".released-ids"/id)) return "released";
        require(found!=queries.end(),"unknown query"); auto &q=*found->second;
        if(command=="status" || command=="query_status")renew(q);
        if (command=="release") {
            require(q.state=="succeeded" || q.state=="failed" || q.state=="cancelled", "query is not terminal");
            require(!q.execution,"query cleanup still in progress");
            require(!q.cursor || q.cursor->closed(),"query result cursor still open");
            release(found,guard);
            return "released";
        }
        if (command=="cancel") return cancel_execution(q, guard) ? "accepted" : "terminal";
        if(command=="query_status")return encode_query_status({q.id,q.state,q.phase,
            q.state=="cancelled"?"57014":q.state=="failed"?q.sqlstate:"",q.detail});
        std::ostringstream out;
        out << "CSPARK_QUERY 1 " << q.state << ' ' << std::quoted(q.detail) << ' ' << std::quoted(q.key) << ' ' << q.bytes << ' ' << std::quoted(q.sha256);
        return out.str();
    }
    void dispatch() {
        // These are query callers (planning, waiting for scheduler events, final
        // result/table handoff), not independent task scheduling threads. Bound
        // their number separately from Worker slots and reap completed callers.
        while (true) {
            std::unique_lock<std::mutex> guard(mutex);
            wake.wait_for(guard,std::chrono::milliseconds(10));
            for (auto it=callers.begin();it!=callers.end();) {
                if (it->done->load()) { it->thread.join(); it=callers.erase(it); }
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
                q->state="failed";q->detail=e.what();q->finished_ms=now_ms();scheduling_queue.close(q->ticket);
            }
        }
    }
    void execute_query(const std::shared_ptr<Query> &q) {
        WallIntervals intervals;
        {
            std::lock_guard<std::mutex> guard(mutex);
            if(q->cancel_accepted)return;
            q->state="running";q->phase="planning";q->started_ms=now_ms();
        }
        try {
            const auto planning_started=std::chrono::steady_clock::now();
            const auto elapsed_ns=[](auto start) {return std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now()-start).count();};
            std::optional<PreparedClusterWrite> writing;
            if(q->insert_target){writing=write_resolver({*q->bound_plan,q->insert_target},q->partitions,q->principal,q->id);require(bool(writing->publish),"missing write publication callback");}
            const auto compiled=writing?CompiledQuery(writing->plan):q->bound_plan ? plan_resolver(*q->bound_plan,q->partitions,q->principal) : compiler(q->sql,q->partitions);
            const auto &plan=compiled.plan;
            const auto planning_ns=elapsed_ns(planning_started);
            intervals.record("planning",planning_started);
            const auto initialization_started=std::chrono::steady_clock::now();
            auto execution=std::make_shared<NetworkCoordinator>(root/q->id,std::vector<Endpoint>{},options,scheduling_queue.scheduling(q->ticket,registry.scheduling()),task_scheduler,compiled.feedback);
            const auto initialization_ns=elapsed_ns(initialization_started);
            intervals.record("initialization",initialization_started);
            {
                std::lock_guard<std::mutex> guard(mutex);
                q->execution=execution;q->phase="execution";q->execution_plan=describe_plan(plan);
                if (q->cancel_accepted || stopping) execution->request_cancel();
            }
            if(writing) {
                auto selected=execution->execute_table(plan);
                {
                    std::unique_lock<std::mutex> guard(mutex);
                    wake.wait(guard,[&] { return q->cancellation_checks==0; });
                    if(q->cancel_accepted || stopping)throw Cancelled();
                    q->publishing=true;q->phase="publication";
                }
                // No Query mutex held across the native transaction RPC. Once
                // publishing is set, cancel/lease/shutdown cannot claim rollback.
                auto result=writing->publish(selected,execution->query_id());
                require(result.operation==q->id && result.table_id==q->insert_target->snapshot->table_id &&
                        result.revision>q->insert_target->snapshot->catalog_revision,"write confirmation mismatch");
                encode_write_result(result);
                std::lock_guard<std::mutex> guard(mutex);
                q->write_result=std::move(result);q->state="succeeded";q->phase="result";q->publishing=false;
                q->finished_ms=now_ms();scheduling_queue.close(q->ticket);q->execution.reset();
                return;
            }
            Schema result_schema;
            if(q->bound_plan) {
                const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
                require(stage!=plan.stages.end(),"missing result stage");
                result_schema=stage_output_schema(*stage,plan.result_port);validate_schema(result_schema);
                require(plan.result_sql=="SELECT * FROM input","typed result projection must be in plan");
            }
            std::vector<RemoteResultFile> remote_files;
            fs::path result;
            if(q->partitioned_result) {
                remote_files=execution->execute_remote_partitioned(plan);
                result=root/q->id/"result-remote.txt";
            } else result=execution->execute(plan);
            if (const auto sink=std::getenv("CSPARK_AQE_TELEMETRY_DIR"); sink && *sink) {
                try {
                    const auto target=fs::path(sink)/q->id;
                    fs::create_directories(target);
                    std::ofstream out(target/"query-service-timings.json");
                    out << "{\"version\":1,\"planning_ns\":" << planning_ns
                        << ",\"initialization_ns\":" << initialization_ns << ",\"timeline\":";
                    intervals.write_json(out);out << "}\n";
                } catch (...) {}
            }
            std::lock_guard<std::mutex> guard(mutex);
            // execute() returned only after successful publication. Consumer
            // expiry/shutdown may discard the result, never cancel that fact.
            q->phase="result";
            q->remote_files=std::move(remote_files);
            q->remote_renew_at=std::chrono::steady_clock::now()+std::chrono::minutes(10);
            if (!q->expired && !stopping) {
                const auto fingerprint=fingerprint_local_file(result);
                q->key="result-"+token(); q->bytes=fingerprint.bytes; q->sha256=fingerprint.sha256;
                if(!q->partitioned_result)server->publish(q->key,result);
            }
            q->result_schema=std::move(result_schema);q->state="succeeded";
            q->finished_ms=now_ms();
            scheduling_queue.close(q->ticket);
            q->execution.reset();
        } catch (const std::exception &e) {
            std::lock_guard<std::mutex> guard(mutex);
            q->finished_ms=now_ms();
            if(auto typed=dynamic_cast<const ClusterQueryError *>(&e))q->sqlstate=typed->sqlstate;
            else if(dynamic_cast<const WorkerCapabilityError *>(&e))q->sqlstate="0A000";
            else if(dynamic_cast<const PlanningCapabilityError *>(&e))q->sqlstate="0A000";
            else if(q->phase=="planning" && dynamic_cast<const std::invalid_argument *>(&e))q->sqlstate="0A000";
            else if(q->publishing)q->sqlstate="08007";
            q->publishing=false;
            q->state=(q->cancel_accepted || dynamic_cast<const Cancelled *>(&e)) ? "cancelled" : "failed";
            q->detail=std::string(e.what()).substr(0,4096);
            scheduling_queue.close(q->ticket);q->execution.reset();
        }
    }
};
ClusterQueryService::ClusterQueryService(Endpoint bind,std::string advertise,fs::path root,ClusterCompiler compiler,NetworkOptions options,int lease_ms,ClusterPlanResolver plan_resolver,QueryConsumptionOptions consumption,ClusterReadContextResolver read_context,std::vector<ClusterCatalogSource> catalog_sources,ClusterWriteResolver write_resolver,ClusterNativeDescribeResolver native_describe)
    : impl_(std::make_unique<Impl>(bind,std::move(advertise),std::move(root),std::move(compiler),std::move(options),lease_ms,std::move(plan_resolver),consumption,std::move(read_context),std::move(catalog_sources),std::move(write_resolver),std::move(native_describe))) {}
ClusterQueryService::~ClusterQueryService()=default;
Endpoint ClusterQueryService::endpoint() const { return impl_->server->endpoint(); }
} // namespace cspark
