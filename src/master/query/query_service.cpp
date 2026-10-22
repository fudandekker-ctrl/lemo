#include "cspark/transport/server.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/master/result_cursor.hpp"
#include "cspark/common/wire_text.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "../../protocol/cluster_detail.hpp"
#include <condition_variable>
#include <deque>
#include <fstream>
#include <algorithm>
#include <thread>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace cspark {
using namespace cluster_protocol;
namespace fs = std::filesystem;
struct ClusterQueryService::Impl {
    struct Query {
        std::string id, sql, state="queued", detail, key, sha256;
        std::optional<BoundPlan> bound_plan;
        std::string plan_wire, principal;
        Schema result_schema;
        std::string cursor_id;
        std::shared_ptr<ResultCursor> cursor;
        uint32_t partitions=2;
        uint64_t bytes=0, ticket=0;
        bool cancelled=false;
        std::shared_ptr<NetworkCoordinator> execution;
    };
    fs::path root;
    ClusterCompiler compiler;
    ClusterPlanResolver plan_resolver;
    NetworkOptions options;
    ClusterRegistry registry;
    std::shared_ptr<DuckDBInstance> result_instance;
    std::ofstream scheduling_events;
    FifoTaskQueue scheduling_queue;
    std::mutex mutex;
    std::condition_variable wake;
    bool stopping=false;
    std::map<std::string,std::shared_ptr<Query>> queries;
    std::deque<std::shared_ptr<Query>> queue;
    std::vector<std::thread> threads;
    std::unique_ptr<NetworkServer> server;
    int lock_fd=-1;
    Impl(Endpoint bind,std::string advertise,fs::path directory,ClusterCompiler compile,NetworkOptions config,int lease,ClusterPlanResolver resolve)
        : root(fs::absolute(directory)),compiler(std::move(compile)),plan_resolver(std::move(resolve)),options(std::move(config)),registry(lease,options.rpc_timeout_ms),
          scheduling_queue([this](const std::string &event) {
              scheduling_events << event << std::endl;
              require(bool(scheduling_events),"cannot write scheduling diagnostics");
          }) {
        require(bool(compiler) || bool(plan_resolver),"missing compiler/plan resolver");
        fs::create_directories(root);
        lock_fd=::open((root/"coordinator.lock").c_str(),O_CREAT|O_RDWR,0600);
        require(lock_fd>=0,"cannot open Coordinator lock");
        if (::flock(lock_fd,LOCK_EX|LOCK_NB)!=0) { ::close(lock_fd); lock_fd=-1; throw std::runtime_error("Coordinator root already in use"); }
        try {
            // A new service boot has a separate namespace. Earlier jobs remain available for manual recovery.
            root/= "session-"+token(); fs::create_directories(root);
            fs::create_directory(root/".released-ids");
            result_instance=std::make_shared<DuckDBInstance>((root/"result-spill").string(),ExecutorResources{1,64000000,{}});
            scheduling_events.open(root/"scheduling.log"); require(bool(scheduling_events),"cannot open scheduling diagnostics");
            server=std::make_unique<NetworkServer>(bind,advertise,root/"rpc",
                [this](const std::string &request) { return handle(request); });
            options.advertise_host=advertise;
            for (int i=0;i<2;++i) threads.emplace_back([this] { run(); });
            server->start();
        } catch (...) { shutdown(); ::close(lock_fd); lock_fd=-1; throw; }
    }
    void shutdown() {
        {
            std::lock_guard<std::mutex> guard(mutex); stopping=true;
            for (auto &q:queries) { q.second->cancelled=true; scheduling_queue.close(q.second->ticket); if (q.second->execution) q.second->execution->request_cancel(); }
        }
        wake.notify_all();
        for (auto &t:threads) if (t.joinable()) t.join();
        server.reset();
    }
    ~Impl() { shutdown(); if (lock_fd>=0) ::close(lock_fd); }
    std::string handle(const std::string &request) {
        std::string response;
        if (handle_membership_request(registry,request,response)) return response;
        Reader in(request); const auto command=in.word();
        if (command=="submit" || command=="submit_plan") {
            const bool typed=command=="submit_plan";
            if (typed) require(in.number(1)==1 && bool(plan_resolver),"plan submission unavailable/version mismatch");
            else require(bool(compiler),"SQL submission unavailable");
            const auto id=in.text(80); identity(id);
            const auto partitions=in.number(10000); require(partitions>0,"zero partitions");
            std::string sql,wire,principal;
            std::optional<BoundPlan> plan;
            if (typed) {
                principal=in.text(256);require(!principal.empty(),"empty frontend principal");
                plan=decode_bound_plan(in.text(512*1024));wire=encode_bound_plan(*plan);
            } else { sql=in.text();require(!sql.empty(),"empty SQL"); }
            in.end();
            std::lock_guard<std::mutex> guard(mutex); require(!stopping,"Coordinator stopping");
            const auto found=queries.find(id);
            if (found!=queries.end()) {
                const auto &q=*found->second;
                require(bool(q.bound_plan)==typed && q.sql==sql && q.plan_wire==wire && q.principal==principal &&
                    q.partitions==partitions,"request ID reused with different query");
            } else {
                require(!fs::exists(root/".released-ids"/id),"query ID was released");
                require(!fs::exists(root/id),"request ID conflicts with an existing service path");
                require(queue.size()<64 && queries.size()<1024,"query registry full");
                auto q=std::make_shared<Query>(); q->id=id;q->sql=std::move(sql);q->partitions=partitions;
                q->bound_plan=std::move(plan);q->plan_wire=std::move(wire);q->principal=std::move(principal);
                q->ticket=scheduling_queue.admit(id); queries.emplace(id,q); queue.push_back(q); wake.notify_one();
            }
            return "accepted";
        }
        if (command=="diagnostics") {
            in.end();
            std::ostringstream out;
            out << scheduling_queue.describe() << '\n' << registry.describe();
            std::lock_guard<std::mutex> guard(mutex);
            out << "\nCSPARK_QUERIES 1 " << queries.size();
            for (const auto &item : queries) out << '\n' << std::quoted(item.first) << ' ' << item.second->state
                << ' ' << std::quoted(item.second->detail);
            return out.str();
        }
        if(command=="open_result" || command=="fetch_batch" || command=="close_result") {
            require(in.number(1)==1,"result version");const auto id=in.text(80);identity(id);
            const auto cursor_id=in.text(80);identity(cursor_id);
            ResultLimits limits;uint64_t sequence=0;
            if(command=="open_result") {limits.rows=in.number(1024);limits.bytes=in.number(1024*1024);limits.validate();}
            else if(command=="fetch_batch")sequence=wire_text::integer(in.word(),UINT64_MAX);
            in.end();std::shared_ptr<ResultCursor> cursor;
            {
                std::lock_guard<std::mutex> guard(mutex);
                auto found=queries.find(id);require(found!=queries.end(),"unknown query");auto &q=*found->second;
                if(command=="open_result") {
                    require(q.state=="succeeded" && !q.result_schema.empty(),"typed result not ready");
                    if(!q.cursor) {
                        q.cursor=std::make_shared<ResultCursor>(result_instance,(root/q.id/"result.parquet").string(),
                            ResultDescriptor{q.key,q.result_schema,limits});q.cursor_id=cursor_id;
                    }
                    require(q.cursor_id==cursor_id && !q.cursor->closed() &&
                        q.cursor->descriptor().limits.rows==limits.rows && q.cursor->descriptor().limits.bytes==limits.bytes,"result cursor conflict/closed");
                }
                require(q.cursor && q.cursor_id==cursor_id,"unknown result cursor");cursor=q.cursor;
            }
            if(command=="open_result")return encode_result_descriptor(cursor->descriptor());
            if(command=="fetch_batch")return cursor->fetch(sequence);
            cursor->close();return "closed";
        }
        require(command=="status" || command=="cancel" || command=="release","unknown command");
        const auto id=in.text(80); identity(id); in.end();
        std::lock_guard<std::mutex> guard(mutex);
        const auto found=queries.find(id);
        if (command=="release" && found==queries.end() && fs::exists(root/".released-ids"/id)) return "released";
        require(found!=queries.end(),"unknown query"); auto &q=*found->second;
        if (command=="release") {
            require(q.state=="succeeded" || q.state=="failed" || q.state=="cancelled", "query is not terminal");
            require(!q.execution,"query cleanup still in progress");
            require(!q.cursor || q.cursor->closed(),"query result cursor still open");
            // Remove only the master-owned result and query directory. Shared
            // source files and Worker state are never deleted through this API.
            if (!q.key.empty()) server->erase_artifacts(q.key);
            queue.erase(std::remove(queue.begin(),queue.end(),found->second),queue.end());
            scheduling_queue.close(q.ticket);
            { std::ofstream marker(root/".released-ids"/q.id); marker << q.id << '\n'; require(bool(marker),"cannot mark released query"); }
            fs::remove_all(root/q.id);
            queries.erase(found);
            return "released";
        }
        if (command=="cancel") {
            if (q.state=="queued" || q.state=="running") {
                q.cancelled=true;
                scheduling_queue.close(q.ticket);
                if (q.execution) q.execution->request_cancel();
                if (q.state=="queued") {
                    queue.erase(std::remove(queue.begin(),queue.end(),found->second),queue.end());
                    q.state="cancelled";
                }
                return "accepted";
            }
            return "terminal";
        }
        std::ostringstream out;
        out << "CSPARK_QUERY 1 " << q.state << ' ' << std::quoted(q.detail) << ' ' << std::quoted(q.key) << ' ' << q.bytes << ' ' << std::quoted(q.sha256);
        return out.str();
    }
    void run() {
        while (true) {
            std::shared_ptr<Query> q;
            {
                std::unique_lock<std::mutex> guard(mutex);
                wake.wait(guard,[this] { return stopping || !queue.empty(); });
                if (stopping) return;
                q=queue.front(); queue.pop_front();
                if (q->cancelled) continue;
                q->state="running";
            }
            try {
                const auto plan=q->bound_plan ? plan_resolver(*q->bound_plan,q->partitions,q->principal) : compiler(q->sql,q->partitions);
                auto execution=std::make_shared<NetworkCoordinator>(root/q->id,std::vector<Endpoint>{},options,scheduling_queue.scheduling(q->ticket,registry.scheduling()));
                {
                    std::lock_guard<std::mutex> guard(mutex);
                    q->execution=execution;
                    if (q->cancelled || stopping) execution->request_cancel();
                }
                Schema result_schema;
                if(q->bound_plan) {
                    const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
                    require(stage!=plan.stages.end(),"missing result stage");
                    result_schema=stage_output_schema(*stage,plan.result_port);validate_schema(result_schema);
                    require(plan.result_sql=="SELECT * FROM input","typed result projection must be in plan");
                }
                const auto result=execution->execute(plan);
                std::lock_guard<std::mutex> guard(mutex);
                if (q->cancelled || stopping) q->state="cancelled";
                else {
                    const auto fingerprint=fingerprint_local_file(result);
                    q->key="result-"+token(); q->bytes=fingerprint.bytes; q->sha256=fingerprint.sha256;
                    server->publish(q->key,result);q->result_schema=std::move(result_schema); q->state="succeeded";
                }
                scheduling_queue.close(q->ticket);
                q->execution.reset();
            } catch (const std::exception &e) {
                std::lock_guard<std::mutex> guard(mutex);
                q->state=q->cancelled ? "cancelled" : "failed"; q->detail=std::string(e.what()).substr(0,4096); scheduling_queue.close(q->ticket); q->execution.reset();
            }
        }
    }
};
ClusterQueryService::ClusterQueryService(Endpoint bind,std::string advertise,fs::path root,ClusterCompiler compiler,NetworkOptions options,int lease_ms,ClusterPlanResolver plan_resolver)
    : impl_(std::make_unique<Impl>(bind,std::move(advertise),std::move(root),std::move(compiler),std::move(options),lease_ms,std::move(plan_resolver))) {}
ClusterQueryService::~ClusterQueryService()=default;
Endpoint ClusterQueryService::endpoint() const { return impl_->server->endpoint(); }
} // namespace cspark
