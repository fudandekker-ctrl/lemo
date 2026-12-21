#include "gtest_runner.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
#include <array>
#include <future>
#include <iostream>
#include <thread>
#include <vector>

using namespace lemo;
namespace {
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
void churn() {
    for (unsigned i = 0; i < 8; ++i)
        (void)transport_detail::channel_for({"unowned-" + std::to_string(i), 1});
}
}

static int run_contract() {
    try {
        const auto capacity = rpc_channel_cache_capacity();
        struct Restore { size_t capacity; ~Restore() { configure_rpc_channel_cache(capacity); } } restore{capacity};
        configure_rpc_channel_cache(2);
        const Endpoint endpoint{"owned-peer", 1};
        // Promote existing channels; independent owners share the same pool.
        auto control = transport_detail::channel_for(endpoint);
        std::weak_ptr<grpc::Channel> weak = control;
        auto first = retain_rpc_peer(endpoint), second = retain_rpc_peer(endpoint);
        control.reset(); churn();
        check(weak.lock() == transport_detail::channel_for(endpoint), "retention did not promote existing channel");
        first.reset(); churn();
        check(weak.lock() == transport_detail::channel_for(endpoint), "one owner released a sibling's channel");
        auto data = transport_detail::channel_for(endpoint, true);
        auto lifecycle = transport_detail::channel_for(endpoint, false, true);
        check(data != lifecycle && data != weak.lock() && lifecycle != weak.lock(), "RPC domains shared a channel");
        std::weak_ptr<grpc::Channel> data_weak = data, lifecycle_weak = lifecycle;
        // A caller's in-flight reference survives cache retirement.
        auto inflight = weak.lock(); second.reset(); churn();
        check(weak.lock() == inflight, "retirement invalidated in-flight reference");
        data.reset(); lifecycle.reset(); inflight.reset();
        check(weak.expired() && data_weak.expired() && lifecycle_weak.expired(), "last owner leaked retired pool");

        // Membership-sized working set, independent of the tiny idle budget.
        std::vector<std::shared_ptr<void>> owners;
        std::vector<std::weak_ptr<grpc::Channel>> channels;
        for (unsigned i = 0; i < 1000; ++i) {
            const Endpoint peer{"retained-" + std::to_string(i), 1};
            owners.push_back(retain_rpc_peer(peer));
            channels.push_back(transport_detail::channel_for(peer));
        }
        for (unsigned i = 0; i < 1000; ++i)
            check(channels[i].lock() == transport_detail::channel_for({"retained-" + std::to_string(i), 1}),
                "working set larger than idle cache recreated retained channel");
        configure_rpc_channel_cache(1);
        for (const auto &channel : channels) check(!channel.expired(), "idle resize evicted retained peer");

        const Endpoint shared{"concurrent-peer", 1};
        auto lease = retain_rpc_peer(shared);
        std::promise<void> start; auto ready = start.get_future().share();
        std::array<std::shared_ptr<grpc::Channel>, 16> replies;
        std::array<std::shared_ptr<wire::Transport::Stub>, 16> stubs;
        std::vector<std::thread> threads;
        for (size_t i = 0; i < replies.size(); ++i)
            threads.emplace_back([&, i] {
                ready.wait();
                stubs[i] = transport_detail::channel_slot_for(shared)->stub<wire::Transport::Stub>();
                replies[i] = transport_detail::channel_for(shared);
            });
        start.set_value(); for (auto &thread : threads) thread.join();
        for (const auto &reply : replies) check(reply == replies.front(), "concurrent lookup created duplicate retained channels");
        for (const auto &stub : stubs) check(stub && stub == stubs.front(), "concurrent lookup duplicated a generated stub");
        std::weak_ptr<wire::Transport::Stub> saved = stubs.front();
        stubs.fill(nullptr);
        churn();
        check(saved.lock() == transport_detail::channel_slot_for(shared)->stub<wire::Transport::Stub>(),
            "retained channel lost its generated stub");
        lease.reset();
        churn();
        check(saved.expired(), "eviction retained a stub through a caller's raw channel handle");
        owners.clear(); churn();
        for (const auto &channel : channels) check(channel.expired(), "released working set escaped idle bound");
        std::cout << "PASS transport channel ownership: promotion, shared owners, domains, 1000 peers, concurrent reuse, release and in-flight reference\n";
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(TransportChannelCache, ChannelOwnershipAndConcurrentReuse) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
