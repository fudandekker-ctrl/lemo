#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/rpc_trace.hpp"
#include "lemo/transport/detail/grpc.hpp"
#include "lemo/transport/client.hpp"
#include <array>
#include <list>
#include <unordered_map>

namespace lemo::transport_detail {
namespace {
struct Admission {
    std::mutex mutex;
    std::map<std::pair<std::string, RpcClass>, size_t> peers;
    size_t control = 0, lifecycle = 0, waiting = 0;
    std::condition_variable changed;
};
std::shared_ptr<Admission> admission_state() {
    static auto state = std::make_shared<Admission>();
    return state;
}
struct Permit {
    std::shared_ptr<Admission> state = admission_state();
    std::pair<std::string, RpcClass> key;
    bool held = false;
    ~Permit() {
        if (!held) return;
        auto &state = *this->state;
        bool wake=false;
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            auto found = state.peers.find(key);
            if (!--found->second) state.peers.erase(found);
            --(key.second == RpcClass::Control ? state.control : state.lifecycle);
            wake=state.waiting!=0;
        }
        if(wake)state.changed.notify_all();
    }
};
size_t configured_capacity() {
    const auto *text = lemo::get_environment("LEMO_RPC_CHANNEL_CACHE_CAPACITY");
    if (!text) return 128;
    size_t value = 0;
    const auto end = text + std::strlen(text);
    const auto parsed = std::from_chars(text, end, value);
    if (parsed.ec != std::errc{} || parsed.ptr != end || !value || value > 131072)
        throw std::invalid_argument("LEMO_RPC_CHANNEL_CACHE_CAPACITY must be 1..131072");
    return value;
}
const std::array<const char *, 3> domains{{"/control", "/lifecycle", "/data"}};
struct Entry {
    std::shared_ptr<ChannelSlot> slot;
    std::list<std::string>::iterator position;
    bool retained;
};
struct ChannelCache {
    std::mutex mutex;
    size_t capacity = configured_capacity();
    std::unordered_map<std::string, size_t> peers;
    std::unordered_map<std::string, Entry> entries;
    // Keep one list node per entry, moving it allocation-free on owner release.
    std::list<std::string> idle, owned;
    std::shared_ptr<ChannelSlot> evict_one() {
        auto found = entries.find(idle.front());
        auto retired = std::move(found->second.slot);
        entries.erase(found); idle.pop_front();
        return retired;
    }
};
std::shared_ptr<ChannelCache> channel_cache() {
    static auto state = std::make_shared<ChannelCache>();
    return state;
}
struct PeerOwner {
    std::shared_ptr<ChannelCache> state;
    std::string peer;
    std::array<std::string, 3> keys;
    bool installed = false;
    ~PeerOwner() {
        if (!installed) return;
        // At most three entries become unowned here. Do not allocate or destroy
        // gRPC channels while holding the cache's global metadata lock.
        std::array<std::shared_ptr<ChannelSlot>, 3> retired;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            auto found = state->peers.find(peer);
            if (--found->second) return;
            state->peers.erase(found);
            for (const auto &key : keys) {
                auto entry = state->entries.find(key);
                if (entry == state->entries.end()) continue;
                auto &value = entry->second;
                state->idle.splice(state->idle.end(), state->owned, value.position);
                value.retained = false;
            }
            for (size_t i = 0; state->idle.size() > state->capacity; ++i)
                retired[i] = state->evict_one();
        }
    }
};
}
std::shared_ptr<void> admit_rpc(const Endpoint &endpoint, RpcClass kind) {
    auto permit = std::make_shared<Permit>();
    permit->key = {endpoint.str(), kind};
    auto &state = *permit->state;
    std::lock_guard<std::mutex> lock(state.mutex);
    auto &total = kind == RpcClass::Control ? state.control : state.lifecycle;
    const auto found = state.peers.find(permit->key);
    const auto active = found == state.peers.end() ? 0 : found->second;
    if (total >= 4096 || active >= (kind == RpcClass::Control ? 128u : 32u))
        throw WorkerBusy("local RPC admission full before request send");
    ++state.peers[permit->key]; ++total; permit->held = true;
    return permit;
}
std::shared_ptr<void> admit_rpc_until(const Endpoint &endpoint,RpcClass kind,
    std::chrono::steady_clock::time_point until,const CancellationContext &cancelled) {
    auto permit=std::make_shared<Permit>();permit->key={endpoint.str(),kind};
    auto &state=*permit->state;std::atomic<bool> interrupted{false};
    auto subscription=cancelled.subscribe([&] {
        {std::lock_guard<std::mutex> guard(state.mutex);interrupted.store(true);}
        state.changed.notify_all();
    });
    const auto available=[&] {
        const auto found=state.peers.find(permit->key);
        return (kind==RpcClass::Control?state.control:state.lifecycle)<4096 &&
            (found==state.peers.end() || found->second<(kind==RpcClass::Control?128u:32u));
    };
    std::unique_lock<std::mutex> lock(state.mutex);++state.waiting;
    try {
        for(;;) {
            // External cancellation callbacks never run under admission state.
            lock.unlock();cancelled();lock.lock();
            if(std::chrono::steady_clock::now()>=until)throw NetworkError("local RPC admission deadline expired before send");
            if(available()) {
                ++state.peers[permit->key];++(kind==RpcClass::Control?state.control:state.lifecycle);
                permit->held=true;--state.waiting;return permit;
            }
            state.changed.wait_until(lock,until,[&] {return interrupted.load() || available();});
        }
    }catch(...) {if(!lock.owns_lock())lock.lock();--state.waiting;throw;}
}
void check_rpc_status(const grpc::Status &status) { check_status(status, true); }
std::shared_ptr<ChannelSlot> channel_slot_for(const Endpoint &endpoint, bool data, bool lifecycle) {
    const auto state = channel_cache();
    const auto peer = endpoint.str();
    const auto key = peer + (data ? domains[2] : lifecycle ? domains[1] : domains[0]);
    std::shared_ptr<ChannelSlot> slot, retired;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        auto found = state->entries.find(key);
        if (found != state->entries.end()) {
            slot = found->second.slot;
            if (!found->second.retained)
                state->idle.splice(state->idle.end(), state->idle, found->second.position);
        } else {
            slot = std::make_shared<ChannelSlot>(peer);
            const bool retained = state->peers.count(peer);
            auto &list = retained ? state->owned : state->idle;
            auto position = list.insert(list.end(), key);
            try { state->entries.emplace(key, Entry{slot, position, retained}); }
            catch (...) { list.erase(position); throw; }
            if (state->idle.size() > state->capacity) retired = state->evict_one();
        }
    }
    return slot;
}
std::shared_ptr<grpc::Channel> channel_for(const Endpoint &endpoint, bool data, bool lifecycle) {
    return channel_slot_for(endpoint, data, lifecycle)->channel();
}
std::shared_ptr<grpc::Channel> ChannelSlot::channel() {
    std::lock_guard<std::mutex> lock(mutex_);
    return channel_locked();
}
std::shared_ptr<grpc::Channel> ChannelSlot::channel_locked() {
    // Spark TransportClientFactory serializes creation per peer/pool slot,
    // never across all peers. gRPC reconnects through this persistent handle.
    if (channel_) return channel_;
    grpc::ChannelArguments arguments;
    arguments.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    arguments.SetInt(GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH, static_cast<int>(metadata_limit + 1024));
    arguments.SetInt(GRPC_ARG_MAX_SEND_MESSAGE_LENGTH, static_cast<int>(metadata_limit + 1024));
    arguments.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
    arguments.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
    arguments.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 100);
    arguments.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
    channel_ = traced_channel(peer_, grpc::InsecureChannelCredentials(), arguments);
    return channel_;
}
std::shared_ptr<wire::Transport::Stub> stub_for(const Endpoint &endpoint, bool data) {
    return channel_slot_for(endpoint, data)->stub<wire::Transport::Stub>();
}
void unary(const Endpoint &endpoint, int timeout_ms,
    const std::function<grpc::Status(ChannelSlot &, grpc::ClientContext &)> &call, RpcClass kind,
    const CancellationContext &cancelled,bool wait_admission) {
    const auto until=std::chrono::steady_clock::now()+std::chrono::milliseconds(timeout_ms);
    cancelled();
    grpc::ClientContext context;
    context.set_wait_for_ready(true);
    deadline(context, timeout_ms);
    auto cancellation=cancelled.subscribe([&context] {context.TryCancel();});
    auto permit = wait_admission?admit_rpc_until(endpoint,kind,until,cancelled):admit_rpc(endpoint, kind);
    cancelled();
    if(wait_admission && std::chrono::steady_clock::now()>=until)throw NetworkError("RPC deadline expired before send");
    const auto status=call(*channel_slot_for(endpoint, false, kind == RpcClass::Lifecycle), context);
    cancelled();
    check_status(status, true);
}
} // namespace lemo::transport_detail

namespace lemo {
void configure_rpc_channel_cache(size_t capacity) {
    if (!capacity || capacity > 131072) throw std::invalid_argument("RPC channel cache capacity must be 1..131072");
    const auto state = transport_detail::channel_cache();
    std::vector<std::shared_ptr<transport_detail::ChannelSlot>> retired;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->idle.size() > capacity) retired.reserve(state->idle.size() - capacity);
        state->capacity = capacity;
        while (state->idle.size() > capacity) retired.push_back(state->evict_one());
    }
}
size_t rpc_channel_cache_capacity() {
    const auto state = transport_detail::channel_cache();
    std::lock_guard<std::mutex> lock(state->mutex);
    return state->capacity;
}
std::shared_ptr<void> retain_rpc_peer(const Endpoint &endpoint) {
    auto owner = std::make_shared<transport_detail::PeerOwner>();
    owner->state = transport_detail::channel_cache(); owner->peer = endpoint.str();
    for (size_t i = 0; i < owner->keys.size(); ++i) owner->keys[i] = owner->peer + transport_detail::domains[i];
    {
        std::lock_guard<std::mutex> lock(owner->state->mutex);
        ++owner->state->peers[owner->peer]; owner->installed = true;
        for (const auto &key : owner->keys) {
            auto found = owner->state->entries.find(key);
            if (found == owner->state->entries.end() || found->second.retained) continue;
            owner->state->owned.splice(owner->state->owned.end(), owner->state->idle, found->second.position);
            found->second.retained = true;
        }
    }
    return owner;
}
} // namespace lemo
