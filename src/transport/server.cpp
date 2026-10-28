#include "cspark/transport/server.hpp"
#include "detail.hpp"

namespace cspark {
namespace fs = std::filesystem;
using namespace transport_detail;
struct NetworkServer::Impl {
    Endpoint address;
    fs::path root;
    std::string session = token();
    std::function<std::string(const std::string &)> service;
    RpcHandler handler;
    std::function<uint64_t()> execution_count;
    Socket listener, stop_reader, stop_writer;
    std::atomic<bool> stopping{false};
    std::atomic<uint64_t> files_sent{0}, bytes_sent{0};
    std::mutex mutex;
    std::condition_variable rpc_ready;
    struct Connection { int fd; bool reusable = false; std::chrono::steady_clock::time_point idle_since{}; };
    std::deque<Connection> connections;
    std::vector<Connection> idle;
    size_t reusable_connections = 0; // Reserved at negotiation; at most 32, including active ones.
    struct Artifact { fs::path file; size_t readers = 0; bool retiring = false; };
    std::map<std::string, Artifact> objects;
    std::function<void(const std::string &)> artifact_drained;
    void release_reader(const std::string &key) noexcept {
        try {
            bool drained = false;
            {
                std::lock_guard<std::mutex> lock(mutex);
                auto found = objects.find(key);
                if (found == objects.end() || !found->second.readers) return;
                drained = !--found->second.readers && found->second.retiring;
            }
            if (drained && artifact_drained) artifact_drained(key);
        } catch (...) { /* Keep the revoked registration for an explicit cleanup retry. */ }
    }
    struct ArtifactRead {
        Impl *owner;
        std::string key;
        bool active = false;
        ~ArtifactRead() { if (active) owner->release_reader(key); }
    };
    std::thread accept_thread;
    std::vector<std::thread> rpc_threads;
    Impl(Endpoint bind, const std::string &advertise, fs::path directory,
         std::function<std::string(const std::string &)> service_handler)
        : root(fs::absolute(directory).lexically_normal()), service(std::move(service_handler)) {
        idle.reserve(32);
        fs::create_directories(root);
        fs::create_directories(root / ("session-" + session) / "tasks");
        int stop_pair[2];
        require(::socketpair(AF_UNIX, SOCK_STREAM, 0, stop_pair) == 0, "cannot create server stop signal");
        stop_reader.fd = stop_pair[0]; stop_writer.fd = stop_pair[1];
        require(fcntl(stop_reader.fd, F_SETFD, FD_CLOEXEC) == 0 &&
                fcntl(stop_writer.fd, F_SETFD, FD_CLOEXEC) == 0, "cannot protect server stop descriptors");
        require(fcntl(stop_reader.fd,F_SETFL,O_NONBLOCK)==0 && fcntl(stop_writer.fd,F_SETFL,O_NONBLOCK)==0,"cannot configure server wake signal");
#ifdef SO_NOSIGPIPE
        int no_signal=1;setsockopt(stop_writer.fd,SOL_SOCKET,SO_NOSIGPIPE,&no_signal,sizeof(no_signal));
#endif
        listener.fd = ::socket(AF_INET, SOCK_STREAM, 0);
        require(listener.fd >= 0, "cannot create listening socket");
        fcntl(listener.fd, F_SETFD, FD_CLOEXEC);
        int yes = 1;
        setsockopt(listener.fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_port = htons(bind.port);
        require(inet_pton(AF_INET, bind.host.c_str(), &local.sin_addr) == 1, "bind host must be IPv4");
        require(::bind(listener.fd, reinterpret_cast<sockaddr *>(&local), sizeof(local)) == 0, "cannot bind socket");
        require(listen(listener.fd, 32) == 0, "cannot listen");
        const int listener_flags = fcntl(listener.fd, F_GETFL, 0);
        require(listener_flags >= 0 && fcntl(listener.fd, F_SETFL, listener_flags | O_NONBLOCK) == 0,
                "cannot make listener nonblocking");
        socklen_t length = sizeof(local);
        getsockname(listener.fd, reinterpret_cast<sockaddr *>(&local), &length);
        address = {advertise, ntohs(local.sin_port)};
        Endpoint::parse(address.str());
    }
    void reply(int fd, uint8_t status, const std::string &message) {
        header(fd, status, message.size());
        send_all(fd, message.data(), message.size());
    }
    void handle(int fd,bool &reusable,bool &request_complete,bool &file_response_started) {
        const auto packet = read_header(fd);
        const auto payload = body(fd, packet.second);
        request_complete=true;
        if(packet.first==health_command) {
            if(payload==reuse_probe) {
                {std::lock_guard<std::mutex> lock(mutex);if(!reusable && reusable_connections<32){++reusable_connections;reusable=true;}}
                if(reusable){reply(fd,0,reuse_probe);return;}
            }
            reply(fd,0,session);return;
        }
        if (packet.first == process_command) {
            require(payload.empty(), "process info requires empty payload");
            reply(fd, 0, "CSPARK_PROCESS 1 " + std::to_string(getpid()) + " " + session);
            return;
        }
        if (packet.first == service_command) {
            require(bool(service), "service endpoint unavailable");
            reply(fd, 0, service(payload)); return;
        }
        if (packet.first == stats_command) {
            const auto executions = execution_count ? execution_count() : 0;
            reply(fd, 0, std::to_string(files_sent.load()) + " " + std::to_string(bytes_sent.load()) + " " + std::to_string(executions));
            return;
        }
        if (packet.first == file_command) {
            ArtifactRead lease{this, payload};
            fs::path file;
            {
                std::lock_guard<std::mutex> lock(mutex);
                auto found = objects.find(payload);
                require(found != objects.end() && !found->second.retiring, "unknown or retired artifact");
                file = found->second.file;
                ++found->second.readers;
                lease.active = true;
            }
            std::ifstream source(file, std::ios::binary);
            require(bool(source), "artifact unavailable");
            auto remaining = fs::file_size(file);
            const auto total = remaining;
            file_response_started=true;
            header(fd, 0, remaining);
            char buffer[65536];
            while (remaining) {
                auto size = static_cast<std::streamsize>(std::min<uint64_t>(remaining, sizeof(buffer)));
                source.read(buffer, size);
                if (source.gcount() != size) throw NetworkError("artifact changed during download");
                send_all(fd, buffer, static_cast<size_t>(size));
                remaining -= static_cast<uint64_t>(size);
            }
            files_sent.fetch_add(1); bytes_sent.fetch_add(total);
            return;
        }
        require(bool(handler), "artifact depot does not execute tasks");
        const auto response = handler(packet.first, payload);
        reply(fd, response.status, response.body);
    }
    void start() {
        for (int i = 0; i < 6; ++i) rpc_threads.emplace_back([this] {
            while (true) {
                Connection connection;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    rpc_ready.wait(lock,[&]{return stopping || !connections.empty();});
                    if(stopping && connections.empty())return;
                    connection=connections.front();connections.pop_front();
                }
                Socket socket(connection.fd);configure(socket.fd,3000);
                bool complete=false,file_response=false,replied=false;
                try {handle(socket.fd,connection.reusable,complete,file_response);replied=true;}
                catch(const NetworkError &) {} // Partial streams are discarded, never reused.
                catch(const std::exception &error) {
                    if(!file_response)try{reply(socket.fd,1,error.what());replied=complete;}catch(...){}
                }
                std::lock_guard<std::mutex> lock(mutex);
                if(connection.reusable) {
                    if(replied && !stopping) {
                        connection.idle_since=std::chrono::steady_clock::now();idle.push_back(connection);socket.fd=-1;
                        char wake=1;
#ifdef MSG_NOSIGNAL
                        (void)send(stop_writer.fd,&wake,1,MSG_DONTWAIT|MSG_NOSIGNAL);
#else
                        (void)send(stop_writer.fd,&wake,1,MSG_DONTWAIT);
#endif
                    }else --reusable_connections;
                }
            }
        });
        accept_thread=std::thread([this] {
            std::vector<pollfd> events;events.reserve(34);
            while(!stopping) {
                events.clear();events.push_back({listener.fd,POLLIN,0});events.push_back({stop_reader.fd,POLLIN,0});
                {std::lock_guard<std::mutex> lock(mutex);for(const auto &c:idle)events.push_back({c.fd,POLLIN,0});}
                const auto ready=poll(events.data(),events.size(),100);
                if(stopping)break;
                if(ready<0 && errno==EINTR)continue;
                if(ready<0)continue;
                if(events[1].revents){char buffer[128];while(recv(stop_reader.fd,buffer,sizeof(buffer),MSG_DONTWAIT)>0){}}
                {
                    std::lock_guard<std::mutex> lock(mutex);const auto now=std::chrono::steady_clock::now();
                    for(auto it=idle.begin();it!=idle.end();) {
                        const auto event=std::find_if(events.begin()+2,events.end(),[&](const auto &e){return e.fd==it->fd;});
                        if(now-it->idle_since>=std::chrono::seconds(30)) {close(it->fd);--reusable_connections;it=idle.erase(it);}
                        else if(event!=events.end() && event->revents && connections.size()<32) {
                            connections.push_back(*it);it=idle.erase(it);rpc_ready.notify_one();
                        }else ++it;
                    }
                }
                if(!(events[0].revents&POLLIN))continue;
                const int fd=accept(listener.fd,nullptr,nullptr);if(fd<0)continue;
                const int flags=fcntl(fd,F_GETFL,0);
                if(flags<0 || fcntl(fd,F_SETFL,flags&~O_NONBLOCK)<0 || fcntl(fd,F_SETFD,FD_CLOEXEC)<0){close(fd);continue;}
                std::lock_guard<std::mutex> lock(mutex);
                if(stopping || connections.size()>=32)close(fd);
                else {connections.push_back({fd});rpc_ready.notify_one();}
            }
        });
        const auto temporary = root / "endpoint.tmp";
        { std::ofstream out(temporary); out << address.str() << ' ' << session << '\n'; }
        fs::rename(temporary, root / "endpoint");
    }
    void stop() {
        { std::lock_guard<std::mutex> lock(mutex); stopping.store(true); }
        ::shutdown(stop_writer.fd, SHUT_WR);
        rpc_ready.notify_all();
    }
    void join() {
        if (accept_thread.joinable()) accept_thread.join();
        for (auto &thread : rpc_threads) if (thread.joinable()) thread.join();
    }
    ~Impl() {
        stop(); join();
        for(const auto &c:connections)close(c.fd);
        for(const auto &c:idle)close(c.fd);
    }
};
NetworkServer::NetworkServer(Endpoint bind, std::string host, fs::path root,
                           std::function<std::string(const std::string &)> service)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root), std::move(service))) {}
NetworkServer::~NetworkServer() = default;
Endpoint NetworkServer::endpoint() const { return impl_->address; }
std::string NetworkServer::incarnation() const { return impl_->session; }
void NetworkServer::set_rpc_handler(RpcHandler handler, std::function<uint64_t()> executions) {
    impl_->handler = std::move(handler); impl_->execution_count = std::move(executions);
}
void NetworkServer::publish(const std::string &key, const fs::path &file) {
    require(valid_key(key) && fs::is_regular_file(file), "invalid published file");
    std::lock_guard<std::mutex> lock(impl_->mutex);
    require(impl_->objects.emplace(key, Impl::Artifact{file}).second, "artifact key already registered");
}
bool NetworkServer::erase_artifacts(const std::string &prefix) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    bool drained = true;
    for (auto it = impl_->objects.begin(); it != impl_->objects.end();) {
        if (it->first.compare(0, prefix.size(), prefix) == 0) {
            it->second.retiring = true;
            if (it->second.readers) { drained = false; ++it; }
            else it = impl_->objects.erase(it);
        }
        else ++it;
    }
    return drained;
}
void NetworkServer::set_artifact_drained_handler(std::function<void(const std::string &)> handler) {
    impl_->artifact_drained = std::move(handler);
}
void NetworkServer::start() { impl_->start(); }
void NetworkServer::stop() { impl_->stop(); }
void NetworkServer::join() { impl_->join(); }
void NetworkServer::wait() { if (impl_->accept_thread.joinable()) impl_->accept_thread.join(); }
} // namespace cspark
