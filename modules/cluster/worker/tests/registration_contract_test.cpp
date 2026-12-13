#include "gtest_runner.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/worker/registration.hpp"
#include <condition_variable>
#include <unistd.h>

namespace lemo {
struct RegistrationRpcFixture {
    inline static std::mutex mutex;
    inline static std::condition_variable changed;
    inline static unsigned joins = 0, reports = 0;
    inline static bool reject_heartbeat = false;
    explicit RegistrationRpcFixture(Endpoint, int) {}
    template<class Response, class Request, class Start>
    std::future<Response> call_lifecycle_async(Request request, Start, std::function<void()> completed = {}) {
        std::promise<Response> promise; auto result = promise.get_future(); Response response;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if constexpr (std::is_same_v<Request, wire::WorkerRegistrationRequest>) {
                ++joins;
    EXPECT_FALSE(request.worker_id().empty());
    EXPECT_FALSE(request.incarnation().empty());
                response.set_registration("registration-" + std::to_string(joins)); response.set_lease_ms(500);
            } else if constexpr (std::is_same_v<Request, wire::HeartbeatReportRequest>) {
                ++reports;
    EXPECT_EQ(request.registration(), "registration-" + std::to_string(joins));
                EXPECT_EQ(request.inventory().installed_registration(), request.registration());
                if (reject_heartbeat) promise.set_exception(std::make_exception_ptr(NetworkError("heartbeat rejected")));
                else response.set_state("accepted");
            } else response.set_state("accepted");
            if constexpr (std::is_same_v<Request, wire::HeartbeatReportRequest>) {
                if (!reject_heartbeat) promise.set_value(std::move(response));
            } else promise.set_value(std::move(response));
        }
        changed.notify_all(); if (completed) completed(); return result;
    }
};
}
#define ClusterClient RegistrationRpcFixture
#include "../src/registration.cpp"
#undef ClusterClient

namespace {
namespace fs = std::filesystem;
class RegistrationLoop : public testing::Test {
protected:
    fs::path root; std::optional<std::string> previous;
    void SetUp() override {
        if (const auto *v = getenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES")) previous = v;
        setenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES", "1", 1);
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        std::lock_guard<std::mutex> lock(lemo::RegistrationRpcFixture::mutex);
        lemo::RegistrationRpcFixture::joins = lemo::RegistrationRpcFixture::reports = 0;
        lemo::RegistrationRpcFixture::reject_heartbeat = false;
    }
    void TearDown() override {
        if (previous) setenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES", previous->c_str(), 1); else unsetenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES");
        if (!HasFailure()) fs::remove_all(root);
    }
    static bool wait(const std::function<bool()> &condition) {
        std::unique_lock<std::mutex> lock(lemo::RegistrationRpcFixture::mutex);
        return lemo::RegistrationRpcFixture::changed.wait_for(lock, std::chrono::seconds(3), condition);
    }
};
TEST_F(RegistrationLoop, RegistersInstallsAndReportsWithoutReverseRpc) {
    lemo::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
    { lemo::WorkerRegistration registration({"127.0.0.1", 12345}, server, 50);
      ASSERT_TRUE(wait([] { return lemo::RegistrationRpcFixture::reports >= 1; }));
      EXPECT_EQ(server.inventory_value().installed_registration, "registration-1");
      EXPECT_TRUE(server.inventory_value().registration_ready); }
    EXPECT_EQ(server.inventory_value().installed_registration, "registration-1");
}
TEST_F(RegistrationLoop, HeartbeatFailureRetiresGenerationAndReconnectsAfterLease) {
    { std::lock_guard<std::mutex> lock(lemo::RegistrationRpcFixture::mutex); lemo::RegistrationRpcFixture::reject_heartbeat = true; }
    lemo::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
    lemo::WorkerRegistration registration({"127.0.0.1", 12345}, server, 50);
    ASSERT_TRUE(wait([] { return lemo::RegistrationRpcFixture::joins >= 2; }));
    { std::lock_guard<std::mutex> lock(lemo::RegistrationRpcFixture::mutex);
    EXPECT_GE(lemo::RegistrationRpcFixture::reports, 1u); }
}
TEST_F(RegistrationLoop, InvalidIntervalAndFailureThresholdRefuseBeforeRegistration) {
    lemo::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
    EXPECT_THROW((lemo::WorkerRegistration({"127.0.0.1", 12345}, server, 49)), std::invalid_argument);
    EXPECT_THROW((lemo::WorkerRegistration({"127.0.0.1", 12345}, server, 60001)), std::invalid_argument);
    setenv("LEMO_WORKER_HEARTBEAT_MAX_FAILURES", "0", 1);
    EXPECT_THROW((lemo::WorkerRegistration({"127.0.0.1", 12345}, server, 50)), std::invalid_argument);
    EXPECT_EQ(lemo::RegistrationRpcFixture::joins, 0u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
