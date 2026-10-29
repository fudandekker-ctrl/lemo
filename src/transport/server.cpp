#include "cspark/transport/server.hpp"
#include "detail.hpp"
#include <chrono>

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
    std::deque<int> connections;
    using Clock = std::chrono::steady_clock;
    std::map<int, Clock::time_point> idle;
    std::set<int> owned, negotiated;
    std::atomic<uint64_t> accepted{0}, requests{0};
    ServerOptions options;
    void wake_poll() {
        const char byte = 1;
#ifdef MSG_NOSIGNAL
        (void)::send(stop_writer.fd, &byte, 1, MSG_DONTWAIT | MSG_NOSIGNAL);
#else
        (void)::send(stop_writer.fd, &byte, 1, MSG_DONTWAIT);
#endif
    }
    void close_owned(int fd) { negotiated.erase(fd); owned.erase(fd); close(fd); }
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
         std::function<std::string(const std::string &)> service_handler, ServerOptions config)
        : root(fs::absolute(directory).lexically_normal()), service(std::move(service_handler)), options(config) {
        require(options.connection_limit>0 && options.connection_limit<=131072 && options.pending_limit>0 &&
            options.pending_limit<=options.connection_limit && options.rpc_threads>0 && options.rpc_threads<=128 &&
            options.backlog>0,"invalid RPC server limits");
        fs::create_directories(root);
        fs::create_directories(root / ("session-" + session) / "tasks");
        int stop_pair[2];
        require(::socketpair(AF_UNIX, SOCK_STREAM, 0, stop_pair) == 0, "cannot create server stop signal");
        stop_reader.fd = stop_pair[0]; stop_writer.fd = stop_pair[1];
        require(fcntl(stop_reader.fd, F_SETFD, FD_CLOEXEC) == 0 &&
                fcntl(stop_writer.fd, F_SETFD, FD_CLOEXEC) == 0, "cannot protect server stop descriptors");
        require(fcntl(stop_reader.fd, F_SETFL, O_NONBLOCK) == 0 &&
                fcntl(stop_writer.fd, F_SETFL, O_NONBLOCK) == 0, "cannot make server wakeup nonblocking");
#ifdef SO_NOSIGPIPE
        int no_signal = 1;
        setsockopt(stop_writer.fd, SOL_SOCKET, SO_NOSIGPIPE, &no_signal, sizeof(no_signal));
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
        require(listen(listener.fd, options.backlog) == 0, "cannot listen");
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
    bool handle(int fd, bool &file_response_started) {
        const auto packet = read_header(fd);
        const auto payload = body(fd, packet.second);
        if (packet.first == health_command && payload == reuse_probe) {
            { std::lock_guard<std::mutex> lock(mutex); negotiated.insert(fd); }
            reply(fd, 0, reuse_probe); return true;
        }
        requests.fetch_add(1);
        if (packet.first == health_command) { reply(fd, 0, session); return true; }
        if (packet.first == process_command) {
            require(payload.empty(), "process info requires empty payload");
            reply(fd, 0, "CSPARK_PROCESS 1 " + std::to_string(getpid()) + " " + session);
            return true;
        }
        if (packet.first == service_command) {
            require(bool(service), "service endpoint unavailable");
            reply(fd, 0, service(payload)); return true;
        }
        if (packet.first == stats_command) {
            const auto executions = execution_count ? execution_count() : 0;
            reply(fd, 0, std::to_string(files_sent.load()) + " " + std::to_string(bytes_sent.load()) + " " + std::to_string(executions));
            return true;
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
            file_response_started = true;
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
            std::lock_guard<std::mutex> lock(mutex);
            return negotiated.count(fd) != 0;
        }
        require(bool(handler), "artifact depot does not execute tasks");
        const auto response = handler(packet.first, payload);
        reply(fd, response.status, response.body);
        return true;
    }
    void start() {
        for (unsigned i = 0; i < options.rpc_threads; ++i) rpc_threads.emplace_back([this] {
            while (true) {
                int fd;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    rpc_ready.wait(lock, [&] { return stopping || !connections.empty(); });
                    if (stopping && connections.empty()) return;
                    fd = connections.front(); connections.pop_front();
                }
                Socket socket(fd);
                configure(fd, 3000);
                bool reusable = false, file_response_started = false;
                try { reusable = handle(fd, file_response_started); }
                catch (const WorkerBusy &error) { if (!file_response_started) try { reply(fd, 3, error.what()); } catch (...) {} }
                catch (const NetworkError &) {} // Broken streams cannot carry another error frame.
                catch (const std::exception &error) { if (!file_response_started) try { reply(fd, 1, error.what()); } catch (...) {} }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (reusable && !stopping) {
                        idle.emplace(fd, Clock::now()); socket.fd = -1;
                        wake_poll();
                    } else { negotiated.erase(fd); owned.erase(fd); }
                }
            }
        });
        accept_thread = std::thread([this] {
            while (!stopping) {
                std::vector<pollfd> events{{listener.fd, POLLIN, 0}, {stop_reader.fd, POLLIN, 0}};
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    for (auto it = idle.begin(); it != idle.end();) {
                        if (Clock::now() - it->second >= std::chrono::seconds(30)) {
                            close_owned(it->first); it = idle.erase(it);
                        } else { events.push_back({it->first, POLLIN, 0}); ++it; }
                    }
                }
                if (poll(events.data(), events.size(), 100) <= 0) continue;
                if (stopping) break;
                if (events[1].revents) { char bytes[128]; while (recv(stop_reader.fd, bytes, sizeof(bytes), 0) > 0) {} }
                for (size_t i = 2; i < events.size(); ++i) if (events[i].revents) {
                    const auto fd = events[i].fd;
                    std::lock_guard<std::mutex> lock(mutex);
                    auto found = idle.find(fd);
                    if (found == idle.end()) continue;
                    char byte;
                    const auto count = recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
                    if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) continue;
                    idle.erase(found);
                    if (count <= 0 || stopping || connections.size() >= options.pending_limit) close_owned(fd);
                    else { connections.push_back(fd); rpc_ready.notify_one(); }
                }
                if (!(events[0].revents & POLLIN)) continue;
                for (unsigned batch=0;batch<64;++batch) {
                    const int fd = accept(listener.fd, nullptr, nullptr);
                    if (fd < 0) break;
                    const int flags = fcntl(fd, F_GETFL, 0);
                    if (flags < 0 || fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) < 0 ||
                        fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) { close(fd); continue; }
                    std::lock_guard<std::mutex> lock(mutex);
                    if (stopping || owned.size() >= options.connection_limit) close(fd);
                    else { owned.insert(fd); idle.emplace(fd, Clock::now()); accepted.fetch_add(1); }
                }
            }
        });
        const auto temporary = root / "endpoint.tmp";
        { std::ofstream out(temporary); out << address.str() << ' ' << session << '\n'; }
        fs::rename(temporary, root / "endpoint");
    }
    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex);
            stopping.store(true);
            for (auto fd : owned) ::shutdown(fd, SHUT_RDWR);
            for (const auto &entry : idle) close_owned(entry.first);
            idle.clear();
        }
        wake_poll(); rpc_ready.notify_all();
    }
    void join() {
        if (accept_thread.joinable()) accept_thread.join();
        for (auto &thread : rpc_threads) if (thread.joinable()) thread.join();
    }
    ~Impl() {
        stop(); join();
        for (int fd : connections) close(fd);
    }
};
NetworkServer::NetworkServer(Endpoint bind, std::string host, fs::path root,
                           std::function<std::string(const std::string &)> service, ServerOptions options)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root), std::move(service), options)) {}
NetworkServer::~NetworkServer() = default;
Endpoint NetworkServer::endpoint() const { return impl_->address; }
std::string NetworkServer::incarnation() const { return impl_->session; }
ConnectionStats NetworkServer::connection_stats() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return {impl_->accepted.load(), impl_->requests.load(), impl_->owned.size(), impl_->idle.size()};
}
void NetworkServer::set_rpc_handler(RpcHandler handler, std::function<uint64_t()> executions) {
    impl_->handler = std::move(handler); impl_->execution_count = std::move(executions);
}
void NetworkServer::publish(const std::string &key, const fs::path &file) {
    publish_batch({{key, file}});
}
void NetworkServer::publish_batch(const std::vector<std::pair<std::string, fs::path>> &files) {
    require(!files.empty(), "empty publication batch");
    // Allocate and validate before activation. Transferring these map nodes
    // under the reader lock needs no allocation and exposes the complete set.
    std::map<std::string, Impl::Artifact> staged;
    for (const auto &file : files) {
        require(valid_key(file.first) && fs::is_regular_file(file.second), "invalid published file");
        require(staged.emplace(file.first, Impl::Artifact{file.second}).second, "duplicate artifact key in batch");
    }
    std::lock_guard<std::mutex> lock(impl_->mutex);
    for (const auto &file : staged)
        require(!impl_->objects.count(file.first), "artifact key already registered");
    impl_->objects.merge(staged);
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
