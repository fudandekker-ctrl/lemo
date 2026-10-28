#include "cspark/transport/client.hpp"
#include "detail.hpp"

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
namespace transport_detail {
namespace {
struct IdleConnection { std::string endpoint; int fd; std::chrono::steady_clock::time_point since; };
struct RpcPool {
    std::mutex mutex;
    std::vector<IdleConnection> idle;
    ~RpcPool() { for(const auto &entry:idle)close(entry.fd); }
};
RpcPool &rpc_pool() {static RpcPool pool;return pool;}
bool idle_alive(int fd) {
    char byte;ssize_t result;
    do {result=recv(fd,&byte,1,MSG_PEEK|MSG_DONTWAIT);}while(result<0 && errno==EINTR);
    return result<0 && (errno==EAGAIN || errno==EWOULDBLOCK);
}
}
RpcConnection acquire_rpc_connection(const Endpoint &endpoint,int timeout_ms) {
    auto &pool=rpc_pool();const auto key=endpoint.str();
    while(true) {
        int fd=-1;
        {
            std::lock_guard<std::mutex> lock(pool.mutex);
            const auto now=std::chrono::steady_clock::now();
            for(auto it=pool.idle.begin();it!=pool.idle.end();) {
                if(now-it->since>=std::chrono::seconds(2)){close(it->fd);it=pool.idle.erase(it);}
                else ++it;
            }
            const auto found=std::find_if(pool.idle.begin(),pool.idle.end(),[&](const auto &e){return e.endpoint==key;});
            if(found!=pool.idle.end()){fd=found->fd;pool.idle.erase(found);}
        }
        if(fd<0)break;
        Socket socket(fd);
        if(idle_alive(fd)){configure(fd,timeout_ms);return {std::move(socket),true};}
    }
    auto socket=connect_to(endpoint,timeout_ms);
    // Read-only capability probe. Old servers return their ordinary health
    // token and close; no user request has been sent and none is replayed.
    request(socket.fd,health_command,reuse_probe);
    const auto response=read_header(socket.fd);const auto capability=body(socket.fd,response.second);
    if(response.first==0 && capability==reuse_probe)return {std::move(socket),true};
    return {connect_to(endpoint,timeout_ms),false};
}
void release_rpc_connection(const Endpoint &endpoint,RpcConnection &connection) noexcept {
    if(!connection.reusable)return;
    try {
        auto &pool=rpc_pool();const auto key=endpoint.str();std::lock_guard<std::mutex> lock(pool.mutex);
        const auto count=std::count_if(pool.idle.begin(),pool.idle.end(),[&](const auto &e){return e.endpoint==key;});
        if(pool.idle.size()>=32 || count>=6)return;
        pool.idle.push_back({key,connection.socket.fd,std::chrono::steady_clock::now()});connection.socket.fd=-1;
    }catch(...) {/* A cache allocation failure cannot change a completed RPC. */}
}
std::string rpc(const Endpoint &endpoint,int timeout_ms,uint8_t command,const std::string &value) {
    auto connection=acquire_rpc_connection(endpoint,timeout_ms);
    request(connection.socket.fd,command,value);
    const auto response=read_header(connection.socket.fd);auto text=body(connection.socket.fd,response.second);
    if(response.first<=3)release_rpc_connection(endpoint,connection);
    // Never retry after sending a user request: an absent reply is unknown,
    // even for submit/cancel/publication. Existing owners resolve that state.
    if(response.first==2)throw NetworkError(text);
    if(response.first==3)throw WorkerBusy(text);
    require(response.first==0,text);return text;
}
} // namespace transport_detail
RpcClient::RpcClient(Endpoint endpoint, int timeout_ms) : endpoint_(std::move(endpoint)), timeout_ms_(timeout_ms) {
    require(timeout_ms > 0, "timeout must be positive");
}
std::string RpcClient::health() { return rpc(endpoint_, timeout_ms_, health_command, ""); }
std::string RpcClient::service(const std::string &value) { return rpc(endpoint_, timeout_ms_, service_command, value); }
NetworkStats RpcClient::stats() {
    std::istringstream in(rpc(endpoint_, timeout_ms_, stats_command, ""));
    std::string files, bytes, executions;
    require(bool(in >> files >> bytes >> executions), "bad stats response");
    NetworkStats stats{integer(files, UINT64_MAX), integer(bytes, UINT64_MAX), integer(executions, UINT64_MAX)};
    finish(in);
    return stats;
}
void RpcClient::download(const std::string &key, uint64_t bytes, const fs::path &destination,
    const std::function<void()> &check_cancelled) {
    if (check_cancelled) check_cancelled();
    require(valid_key(key), "invalid artifact key");
    auto connection=acquire_rpc_connection(endpoint_,timeout_ms_);
    auto &socket=connection.socket;
    request(socket.fd, file_command, key);
    const auto response = read_header(socket.fd);
    if (response.first != 0) throw NetworkError(body(socket.fd, response.second));
    require(response.second == bytes, "artifact size mismatch");
    const fs::path temporary = destination.string() + ".download";
    require(!fs::exists(destination), "download destination exists");
    std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
    require(bool(out), "cannot create download destination");
    try {
        char buffer[65536];
        uint64_t remaining = bytes;
        while (remaining) {
            if (check_cancelled) check_cancelled();
            const auto size = static_cast<size_t>(std::min<uint64_t>(remaining, sizeof(buffer)));
            receive(socket.fd, buffer, size);
            out.write(buffer, size);
            require(bool(out), "cannot write download");
            remaining -= size;
        }
        if (check_cancelled) check_cancelled();
        out.close();
        require(bool(out), "cannot finish download");
        fs::rename(temporary, destination);
        release_rpc_connection(endpoint_,connection);
    } catch (...) {
        out.close();
        fs::remove(temporary);
        throw;
    }
}

} // namespace cspark
