#include "gtest_runner.hpp"
#include "../../../../cluster/worker/src/archive_retry.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/detail/runtime.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/worker/client.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <future>

namespace {
using namespace lemo;
using namespace std::chrono_literals;
using Registry = worker_detail::ArchiveRetryRegistry;
using Clock = std::chrono::steady_clock;

void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}

struct ArchivePeer final : wire::Worker::Service {
    Endpoint endpoint;
    std::unique_ptr<grpc::Server> server;
    std::atomic<unsigned> calls{0};
    unsigned busy = 0;
    bool network_failure = false;
    std::mutex mutex;
    std::vector<std::chrono::steady_clock::time_point> times;
    std::string request_bytes;
    ArchivePeer() {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this);
        server = builder.BuildAndStart();
        check(bool(server), "archive peer startup");
        endpoint = {"127.0.0.1", static_cast<uint16_t>(port)};
    }
    ~ArchivePeer() {
        server->Shutdown();
        server->Wait();
    }
    grpc::Status ArchiveResult(grpc::ServerContext *, const wire::ArchiveResultRequest *request,
                               wire::ArchiveResultReply *reply) override {
        const auto number = ++calls;
        {
            std::lock_guard<std::mutex> lock(mutex);
            times.push_back(std::chrono::steady_clock::now());
            const auto bytes = request->SerializeAsString();
            if (request_bytes.empty()) request_bytes = bytes;
            if (request_bytes != bytes) return {grpc::StatusCode::INVALID_ARGUMENT, "retry changed request"};
        }
        if (network_failure) return {grpc::StatusCode::UNAVAILABLE, "unknown publication result"};
        if (number <= busy) return {grpc::StatusCode::RESOURCE_EXHAUSTED, "archive claim busy before persistence"};
        reply->mutable_record()->set_key(request->key());
        return grpc::Status::OK;
    }
};
TEST(ArchiveRetry, JitterStaysWithinBoundedBackoff) {
    for (unsigned failure = 0; failure < 12; ++failure) {
        const auto bound = std::min<uint64_t>(250, 20ULL << std::min(failure, 4u));
        for (auto sample : {0ULL, 10ULL, 1000ULL}) {
            const auto delay = Registry::delay(failure, sample).count();
            check(delay >= static_cast<int64_t>(bound / 2) && delay <= static_cast<int64_t>(bound),
                  "archive jitter outside bounded backoff");
        }
    }
}

TEST(ArchiveRetry, BusyRetriesIdenticalRequest) {
    ArchivePeer peer;
    peer.busy = 3;
    auto record = NetworkClient(peer.endpoint, 3000).archive_result("inc", "held", 1234);
    check(peer.calls == 4 && record->key() == "held", "archive Busy did not retry exact request to success");
    std::lock_guard<std::mutex> lock(peer.mutex);
    for (size_t i = 1; i < peer.times.size(); ++i)
        check(peer.times[i] - peer.times[i - 1] >= 8ms, "archive Busy still retries near 1ms");
}

TEST(ArchiveRetry, BusyExhaustsAttemptBudget) {
    ArchivePeer peer;
    peer.busy = 100;
    bool refused = false;
    try {
        NetworkClient(peer.endpoint, 5000).archive_result("budget", "held", 1234);
    } catch (const WorkerBusy &) {
        refused = true;
    }
    check(refused && peer.calls == Registry::attempts, "archive retry count is unbounded");
}

TEST(ArchiveRetry, UnknownPersistenceIsNeverRetried) {
    ArchivePeer peer;
    peer.network_failure = true;
    bool failed = false;
    try {
        NetworkClient(peer.endpoint, 1000).archive_result("unknown", "held", 1234);
    } catch (const NetworkError &) {
        failed = true;
    }
    check(failed && peer.calls == 1, "archive retried uncertain persistence/network failure");
}

class ArchiveAdmission : public testing::Test {
protected:
    ArchivePeer peer;
    std::vector<std::shared_ptr<void>> permits;

    void SetUp() override {
        for (unsigned i = 0; i < 128; ++i)
            permits.push_back(transport_detail::admit_rpc(peer.endpoint, transport_detail::RpcClass::Control));
    }
};

TEST_F(ArchiveAdmission, PermitReleaseSendsOnce) {
    auto call = std::async(std::launch::async, [&] {
        return NetworkClient(peer.endpoint, 2000).archive_result("local", "held", 1234);
    });
    EXPECT_EQ(call.wait_for(30ms), std::future_status::timeout);
    EXPECT_EQ(peer.calls.load(), 0u);
    permits.pop_back();
    auto record = call.get();
    ASSERT_NE(record, nullptr);
    EXPECT_EQ(record->key(), "held");
    EXPECT_EQ(peer.calls.load(), 1u);
}

TEST_F(ArchiveAdmission, CancellationSkipsSend) {
    CancellationSource stop;
    std::promise<void> started;
    auto cancelled = std::async(std::launch::async, [&] {
        started.set_value();
        NetworkClient(peer.endpoint, 2000)
            .archive_result("cancel", "held", 1234, false, CancellationContext{}.with(stop.token()));
    });
    started.get_future().wait();
    EXPECT_EQ(cancelled.wait_for(30ms), std::future_status::timeout);
    stop.cancel();
    EXPECT_THROW(cancelled.get(), Cancelled);
    EXPECT_EQ(peer.calls.load(), 0u);
}

TEST_F(ArchiveAdmission, DeadlineSkipsSend) {
    EXPECT_THROW(NetworkClient(peer.endpoint, 20).archive_result("deadline", "held", 1234), NetworkError);
    EXPECT_EQ(peer.calls.load(), 0u);
}

class ArchiveProbe : public testing::TestWithParam<bool> {};
TEST_P(ArchiveProbe, ExitReleasesWaiters) {
    const bool busy_exit = GetParam();
    Registry registry;
    const Endpoint endpoint{"127.0.0.1", 23457};
    auto first = registry.acquire(endpoint, "probe-exit"), second = registry.acquire(endpoint, "probe-exit");
    {
        auto initial = first.enter(Clock::now() + 2s, {});
        initial.busy();
    }
    CancellationSource stop;
    std::future<bool> waiter;
    bool waited = false;
    {
        auto probe = first.enter(Clock::now() + 2s, {});
        waiter = std::async(std::launch::async, [&] {
            try {
                auto next = second.enter(Clock::now() + 2s, CancellationContext{}.with(stop.token()));
                next.success();
                return true;
            } catch (const Cancelled &) {
                return false;
            }
        });
        waited = waiter.wait_for(30ms) == std::future_status::timeout;
        if (busy_exit) probe.busy(); // Otherwise simulate an uncertain RPC failure.
    }
    const bool advanced = waiter.wait_for(1s) == std::future_status::ready;
    if (!advanced) stop.cancel();
    const bool completed = waiter.get();
    check(waited && advanced && completed, "probe Busy/error exit stranded shared waiters until deadline");
}
INSTANTIATE_TEST_SUITE_P(ArchiveRetry, ArchiveProbe, testing::Bool(),
                         [](const auto &info) { return info.param ? "Busy" : "Uncertain"; });

TEST(ArchiveRetry, SharedGateAllowsOneProbePerIncarnation) {
    Registry registry;
    const Endpoint endpoint{"127.0.0.1", 23456};
    auto first = registry.acquire(endpoint, "inc"), second = registry.acquire(endpoint, "inc");
    {
        auto turn = first.enter(Clock::now() + 1s, {});
        turn.busy();
    }
    std::promise<void> entered, resume;
    auto gate = resume.get_future().share();
    auto probe = std::async(std::launch::async, [&] {
        auto turn = second.enter(Clock::now() + 1s, {});
        entered.set_value();
        check(gate.wait_for(5s) == std::future_status::ready, "test release deadline expired");
        turn.success();
    });
    const bool entered_ok = entered.get_future().wait_for(2s) == std::future_status::ready;
    bool refused = false;
    try {
        auto turn = first.enter(Clock::now() + 20ms, {});
    } catch (const WorkerBusy &) {
        refused = true;
    }
    auto replacement = registry.acquire(endpoint, "new-inc");
    auto independent = replacement.enter(Clock::now() + 100ms, {});
    independent.success();
    resume.set_value();
    probe.get();
    check(entered_ok && refused, "shared Busy gate allowed concurrent probes");
    auto healthy = first.enter(Clock::now() + 100ms, {});
    healthy.success();
}
} // namespace
