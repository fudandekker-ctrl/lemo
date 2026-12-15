#include "gtest_runner.hpp"
#include "../src/work_pool.hpp"
#include "lemo/transport/endpoint.hpp"
#include "lemo/transport/rpc_trace.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/transport/client.hpp"
#include <future>
#include <atomic>
#include <cstdlib>
namespace {
// This owner is created before the process-local admission state, so normal
// exit releases it after that state's static owner has been destroyed.
std::shared_ptr<void> exit_permit;
TEST(FoundationRpcAdmissionDeathTest, PermitReleaseAfterProcessOwnerDestruction) {
    ::testing::GTEST_FLAG(death_test_style) = "threadsafe";
    ASSERT_EXIT({
        exit_permit = lemo::transport_detail::admit_rpc(
            {"shutdown-fixture", 1}, lemo::transport_detail::RpcClass::Control);
        std::exit(0);
    }, ::testing::ExitedWithCode(0), "");
}
TEST(FoundationWorkPool, PendingBudgetFinalizerPriorityAndDestructorDrain) {
    std::promise<void> entered, release; auto gate = release.get_future().share();
    std::vector<int> order;
    // The release guard precedes pool destruction on every assertion exit.
    auto pool = std::make_unique<lemo::transport_detail::WorkPool>(1, 1);
    struct Release { std::promise<void> &promise; ~Release() { try { promise.set_value(); } catch (...) {} } } guard{release};
    ASSERT_TRUE(pool->submit([&] { entered.set_value(); gate.wait(); order.push_back(1); }));
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
    ASSERT_TRUE(pool->submit([&] { order.push_back(3); }));
    EXPECT_FALSE(pool->submit([&] { order.push_back(99); }));
    pool->finalize([&] { order.push_back(2); });
    release.set_value(); pool.reset();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3}));
}
TEST(FoundationWorkPool, PartialLaunchFailureJoinsAlreadyStartedWorkers) {
    unsigned launched = 0; std::atomic<unsigned> active{0};
    EXPECT_THROW((lemo::transport_detail::WorkPool(3, 1, [&](auto action) {
        if (++launched == 2) throw std::runtime_error("launch failure");
        return std::thread([&, action = std::move(action)] { ++active; action(); --active; });
    })), std::runtime_error);
    EXPECT_EQ(launched, 2u);
    EXPECT_EQ(active, 0u);
    lemo::transport_detail::WorkPool pool(1); std::atomic<unsigned> ran{0};
    ASSERT_TRUE(pool.submit([&] { ++ran; })); pool.wait_idle();
    EXPECT_EQ(ran, 1u);
}
TEST(FoundationRpcAdmission, SeparateDomainsCapacityReleaseDeadlineAndCancellation) {
    using namespace lemo::transport_detail;
    const lemo::Endpoint endpoint{"foundation-unit", 1};
    std::vector<std::shared_ptr<void>> control, lifecycle;
    for (unsigned i = 0; i < 128; ++i) control.push_back(admit_rpc(endpoint, RpcClass::Control));
    for (unsigned i = 0; i < 32; ++i) lifecycle.push_back(admit_rpc(endpoint, RpcClass::Lifecycle));
    EXPECT_THROW(admit_rpc(endpoint, RpcClass::Control), lemo::WorkerBusy);
    EXPECT_THROW(admit_rpc(endpoint, RpcClass::Lifecycle), lemo::WorkerBusy);
    EXPECT_THROW(admit_rpc_until(endpoint, RpcClass::Control, std::chrono::steady_clock::now(), {}), lemo::NetworkError);
    lemo::CancellationSource source; source.cancel();
    EXPECT_THROW(admit_rpc_until(endpoint, RpcClass::Control, std::chrono::steady_clock::now() + std::chrono::seconds(1),
        lemo::CancellationContext{}.with(source.token())), lemo::Cancelled);
    control.pop_back();
    EXPECT_NO_THROW(control.push_back(admit_rpc(endpoint, RpcClass::Control)));
    EXPECT_THROW(admit_rpc(endpoint, RpcClass::Lifecycle), lemo::WorkerBusy);
    lifecycle.clear(); control.clear();
    EXPECT_NO_THROW(admit_rpc(endpoint, RpcClass::Control));
}
TEST(FoundationRpcStatus, PreservesTypedApplicationStatusAndInfrastructureClassification) {
    using lemo::transport_detail::check_rpc_status;
    EXPECT_NO_THROW(check_rpc_status(grpc::Status::OK));
    EXPECT_THROW(check_rpc_status({grpc::StatusCode::RESOURCE_EXHAUSTED, "busy"}), lemo::WorkerBusy);
    EXPECT_THROW(check_rpc_status({grpc::StatusCode::UNAVAILABLE, "offline"}), lemo::NetworkError);
    try { check_rpc_status({grpc::StatusCode::INVALID_ARGUMENT, "bad field"}); FAIL(); }
    catch (const lemo::RpcStatusError &error) {
        EXPECT_EQ(error.status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
        EXPECT_EQ(error.status.error_message(), "bad field");
    }
}
TEST(FoundationEndpoint, FixedIpv4DnsAndPortRefusals) {
    EXPECT_EQ(lemo::Endpoint::parse("worker.example:65535").str(), "worker.example:65535");
    EXPECT_EQ(lemo::Endpoint::parse("127.0.0.1:0001").port, 1);
    for (const auto &value : {std::string("host"), std::string(":1"), std::string("host:0"), std::string("host:65536"),
         std::string("host:-1"), std::string("host:1x"), std::string("bad/host:1"), std::string("[::1]:1"), std::string("bad\0host:1", 10)}) {
        SCOPED_TRACE(value);
        EXPECT_THROW(lemo::Endpoint::parse(value), std::runtime_error);
    }
    EXPECT_EQ(lemo::Endpoint::parse("host:1").str(), "host:1");
}
TEST(FoundationRpcTrace, DisabledGenerationAndChildKeepsTraceIdentity) {
    const int previous = lemo_query_trace_exchange(0);
    struct Restore { int value; ~Restore() { lemo_query_trace_exchange(value); } } restore{previous};
    EXPECT_TRUE(lemo::new_rpc_trace_parent({}).empty());
    lemo_query_trace_exchange(1);
    const std::string parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
    const auto child = lemo::new_rpc_trace_parent(parent);
    EXPECT_TRUE(lemo::valid_rpc_trace_parent(child));
    EXPECT_EQ(child.substr(3, 32), parent.substr(3, 32));
    EXPECT_TRUE(lemo::valid_rpc_trace_parent(lemo::new_rpc_trace_parent("invalid")));
    EXPECT_TRUE(lemo::transport_detail::server_rpc_trace_parent(nullptr).empty());
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
