#include "detail.hpp"
#include <chrono>
#include <memory>
#include <new>
#include <pthread.h>
#include <shared_mutex>

namespace cspark::transport_detail {
namespace {
using Clock = std::chrono::steady_clock;
constexpr size_t channels_per_peer = 4, peers_limit = 32;
constexpr auto client_idle = std::chrono::seconds(15);
struct Channel {
    Socket socket;
    bool busy = false, persistent = false;
    Clock::time_point used = Clock::now();
};
class RpcPool {
public:
    std::mutex mutex;
    std::condition_variable ready;
    std::map<std::string, std::vector<std::shared_ptr<Channel>>> peers;

    std::shared_ptr<Channel> acquire(const Endpoint &endpoint, int timeout_ms) {
        const auto key = endpoint.str();
        const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
        std::unique_lock<std::mutex> lock(mutex);
        while (true) {
            for (auto it = peers.begin(); it != peers.end();) {
                auto &channels = it->second;
                channels.erase(std::remove_if(channels.begin(), channels.end(), [](const auto &channel) {
                    return !channel->busy && Clock::now() - channel->used >= client_idle;
                }), channels.end());
                if (channels.empty()) it = peers.erase(it); else ++it;
            }
            auto found = peers.find(key);
            if (found == peers.end() && peers.size() >= peers_limit) {
                auto victim = peers.end();
                for (auto it = peers.begin(); it != peers.end(); ++it) {
                    if (std::any_of(it->second.begin(), it->second.end(), [](const auto &c) { return c->busy; })) continue;
                    if (victim == peers.end() || it->second.front()->used < victim->second.front()->used) victim = it;
                }
                if (victim != peers.end()) peers.erase(victim);
            }
            if (found != peers.end() || peers.size() < peers_limit) {
                auto &channels = peers[key];
                for (auto &channel : channels) if (!channel->busy) { channel->busy = true; return channel; }
                if (channels.size() < channels_per_peer) {
                    auto channel = std::make_shared<Channel>(); channel->busy = true;
                    channels.push_back(channel); return channel;
                }
            }
            if (ready.wait_until(lock, deadline) == std::cv_status::timeout)
                throw WorkerBusy("RPC connection pool acquisition timed out before request send");
        }
    }
    void release(const std::shared_ptr<Channel> &channel, bool reusable) noexcept {
        std::lock_guard<std::mutex> lock(mutex);
        if (!reusable && channel->socket.fd >= 0) { close(channel->socket.fd); channel->socket.fd = -1; }
        channel->used = Clock::now(); channel->busy = false; ready.notify_all();
    }
};
// A process owns its pool, including when this library is loaded by PG. The
// child closes inherited channel descriptors and creates fresh locks/state.
std::mutex owner_mutex;
std::shared_mutex fork_gate;
RpcPool *instance = nullptr;
bool fork_hooks = false;
void before_fork() { fork_gate.lock(); owner_mutex.lock(); if (instance) instance->mutex.lock(); }
void after_fork_parent() { if (instance) instance->mutex.unlock(); owner_mutex.unlock(); fork_gate.unlock(); }
void after_fork_child() {
    if (instance) {
        for (const auto &peer : instance->peers) for (const auto &channel : peer.second)
            if (channel->socket.fd >= 0) close(channel->socket.fd);
        // Do not destroy inherited locks/condition variables with vanished
        // waiters. Only this child's descriptor copies and state are retired.
        instance = nullptr;
    }
    // A pthread rwlock can retain the parent's writer TID after fork. Unlocking
    // that inherited lock is not a child-process reset on Linux.
    ::new (static_cast<void *>(&owner_mutex)) std::mutex();
    ::new (static_cast<void *>(&fork_gate)) std::shared_mutex();
}
RpcPool &pool() {
    std::lock_guard<std::mutex> lock(owner_mutex);
    if (!fork_hooks) {
        require(pthread_atfork(before_fork, after_fork_parent, after_fork_child) == 0, "cannot protect RPC pool across fork");
        fork_hooks = true;
    }
    if (!instance) instance = new RpcPool;
    return *instance;
}
struct PoolCleanup { ~PoolCleanup() { delete instance; instance = nullptr; } } cleanup;
struct Lease {
    RpcPool &owner;
    std::shared_ptr<Channel> channel;
    bool reusable = false;
    ~Lease() { owner.release(channel, reusable); }
};
bool active(int fd) {
    pollfd event{fd, POLLIN, 0};
    int status;
    do { status = poll(&event, 1, 0); } while (status < 0 && errno == EINTR);
    // An idle channel must contain no unread response bytes. EOF/errors can be
    // replaced before sending; after sending there is never an implicit replay.
    return status == 0;
}
} // namespace

std::string rpc(const Endpoint &endpoint, int timeout_ms, uint8_t command, const std::string &value) {
    require(value.size() <= metadata_limit, "metadata too large");
    auto &owner = pool();
    Lease lease{owner, owner.acquire(endpoint, timeout_ms)};
    auto &socket = lease.channel->socket;
    if (socket.fd >= 0 && !active(socket.fd)) {
        std::lock_guard<std::mutex> lock(owner.mutex); close(socket.fd); socket.fd = -1;
    }
    if (socket.fd < 0) {
        // Fork cannot snapshot an untracked socket between connect and install;
        // unrelated peers still establish their connections concurrently.
        std::shared_lock<std::shared_mutex> fork_guard(fork_gate);
        auto connected = connect_to(endpoint, timeout_ms);
        // Read-only negotiation precedes every fresh stream. An old peer closes
        // after health; reconnect before sending the business request, not after.
        request(connected.fd, health_command, reuse_probe);
        const auto capability = read_header(connected.fd);
        const auto text = body(connected.fd, capability.second);
        const bool persistent = capability.first == 0 && text == reuse_probe;
        if (!persistent) {
            auto legacy = connect_to(endpoint, timeout_ms);
            std::swap(connected.fd, legacy.fd);
        }
        std::lock_guard<std::mutex> lock(owner.mutex);
        lease.channel->persistent = persistent;
        socket.fd = connected.fd; connected.fd = -1;
    }
    configure(socket.fd, timeout_ms);
    request(socket.fd, command, value);
    const auto response = read_header(socket.fd);
    const auto text = body(socket.fd, response.second);
    if (response.first == 2) throw NetworkError(text);
    if (response.first == 3) throw WorkerBusy(text);
    require(response.first == 0, text);
    lease.reusable = lease.channel->persistent;
    return text;
}
} // namespace cspark::transport_detail
