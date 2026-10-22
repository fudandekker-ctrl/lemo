#include "cspark/transport/server.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "../../protocol/cluster_detail.hpp"
#include <condition_variable>
#include <deque>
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
        uint32_t partitions=2;
        uint64_t bytes=0;
        bool cancelled=false;
        std::shared_ptr<NetworkCoordinator> execution;
    };
    fs::path root;
    ClusterCompiler compiler;
    NetworkOptions options;
    ClusterRegistry registry;
    std::mutex mutex;
    std::condition_variable wake;
    bool stopping=false;
    std::map<std::string,std::shared_ptr<Query>> queries;
    std::deque<std::shared_ptr<Query>> queue;
    std::vector<std::thread> threads;
    std::unique_ptr<NetworkServer> server;
    int lock_fd=-1;
    Impl(Endpoint bind,std::string advertise,fs::path directory,ClusterCompiler compile,NetworkOptions config,int lease)
        : root(fs::absolute(directory)),compiler(std::move(compile)),options(std::move(config)),registry(lease,options.rpc_timeout_ms) {
        require(bool(compiler),"missing compiler");
        fs::create_directories(root);
        lock_fd=::open((root/"coordinator.lock").c_str(),O_CREAT|O_RDWR,0600);
        require(lock_fd>=0,"cannot open Coordinator lock");
        if (::flock(lock_fd,LOCK_EX|LOCK_NB)!=0) { ::close(lock_fd); lock_fd=-1; throw std::runtime_error("Coordinator root already in use"); }
        try {
            // A new service boot has a separate namespace. Earlier jobs remain available for manual recovery.
            root/= "session-"+token(); fs::create_directories(root);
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
            for (auto &q:queries) { q.second->cancelled=true; if (q.second->execution) q.second->execution->request_cancel(); }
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
        if (command=="submit") {
            const auto id=in.text(80); identity(id);
            const auto partitions=in.number(10000); require(partitions>0,"zero partitions");
            const auto sql=in.text(); require(!sql.empty(),"empty SQL"); in.end();
            std::lock_guard<std::mutex> guard(mutex); require(!stopping,"Coordinator stopping");
            const auto found=queries.find(id);
            if (found!=queries.end()) {
                require(found->second->sql==sql && found->second->partitions==partitions,"request ID reused with different query");
            } else {
                require(queue.size()<64 && queries.size()<1024,"query registry full");
                auto q=std::make_shared<Query>(); q->id=id; q->sql=sql; q->partitions=partitions;
                queries.emplace(id,q); queue.push_back(q); wake.notify_one();
            }
            return "accepted";
        }
        require(command=="status" || command=="cancel","unknown command");
        const auto id=in.text(80); identity(id); in.end();
        std::lock_guard<std::mutex> guard(mutex);
        const auto found=queries.find(id); require(found!=queries.end(),"unknown query"); auto &q=*found->second;
        if (command=="cancel") {
            if (q.state=="queued" || q.state=="running") {
                q.cancelled=true;
                if (q.execution) q.execution->request_cancel();
                if (q.state=="queued") q.state="cancelled";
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
                const auto plan=compiler(q->sql,q->partitions);
                auto execution=std::make_shared<NetworkCoordinator>(root/q->id,std::vector<Endpoint>{},options,registry.scheduling());
                {
                    std::lock_guard<std::mutex> guard(mutex);
                    q->execution=execution;
                    if (q->cancelled || stopping) execution->request_cancel();
                }
                const auto result=execution->execute(plan);
                std::lock_guard<std::mutex> guard(mutex);
                if (q->cancelled || stopping) q->state="cancelled";
                else {
                    const auto fingerprint=fingerprint_local_file(result);
                    q->key="result-"+token(); q->bytes=fingerprint.bytes; q->sha256=fingerprint.sha256;
                    server->publish(q->key,result); q->state="succeeded";
                }
                q->execution.reset();
            } catch (const std::exception &e) {
                std::lock_guard<std::mutex> guard(mutex);
                q->state=q->cancelled ? "cancelled" : "failed"; q->detail=std::string(e.what()).substr(0,4096); q->execution.reset();
            }
        }
    }
};
ClusterQueryService::ClusterQueryService(Endpoint bind,std::string advertise,fs::path root,ClusterCompiler compiler,NetworkOptions options,int lease_ms)
    : impl_(std::make_unique<Impl>(bind,std::move(advertise),std::move(root),std::move(compiler),std::move(options),lease_ms)) {}
ClusterQueryService::~ClusterQueryService()=default;
Endpoint ClusterQueryService::endpoint() const { return impl_->server->endpoint(); }
} // namespace cspark
