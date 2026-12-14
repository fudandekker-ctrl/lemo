#include "gtest_runner.hpp"
#include "../src/pg_gateway_runtime.hpp"
#include <poll.h>

namespace {
using namespace lemo::pg_detail;

struct ReleasePromise {
    std::promise<void> &promise;
    bool released = false;
    void signal() {
        if (!released) { promise.set_value(); released = true; }
    }
    ~ReleasePromise() { signal(); }
};

bool readable(int fd) {
    pollfd event{fd, POLLIN, 0};
    return ::poll(&event, 1, 0) == 1 && (event.revents & POLLIN);
}

TEST(PgGatewayEvents, NotificationIsLevelTriggeredAndResetDrainsAllBytes) {
    RpcCompletion completion;
    EXPECT_FALSE(readable(completion.descriptors[0]));
    completion.reset();
    completion.notify();
    EXPECT_TRUE(readable(completion.descriptors[0]));
    EXPECT_TRUE(readable(completion.descriptors[0]));
    for (int i = 0; i < 100000; ++i) completion.notify();
    EXPECT_TRUE(readable(completion.descriptors[0]));
    completion.reset();
    EXPECT_FALSE(readable(completion.descriptors[0]));
    completion.notify();
    EXPECT_TRUE(readable(completion.descriptors[0]));
}

TEST(PgGatewayEvents, PipeOwnershipFlagsAndDestruction) {
    int read_fd = -1, write_fd = -1;
    {
        RpcCompletion completion;
        read_fd = completion.descriptors[0];
        write_fd = completion.descriptors[1];
        for (int fd : {read_fd, write_fd}) {
            const int status_flags = ::fcntl(fd, F_GETFL, 0);
            ASSERT_NE(status_flags, -1);
            EXPECT_TRUE(status_flags & O_NONBLOCK);
            const int descriptor_flags = ::fcntl(fd, F_GETFD, 0);
            ASSERT_NE(descriptor_flags, -1);
            EXPECT_TRUE(descriptor_flags & FD_CLOEXEC);
        }
    }
    errno = 0;
    EXPECT_EQ(::fcntl(read_fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
    errno = 0;
    EXPECT_EQ(::fcntl(write_fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
}

TEST(PgGatewayEvents, HelperInheritsBlockedSignalsAndCreatorIsRestored) {
    sigset_t before{}, during{}, after{};
    ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &before), 0);
    std::promise<int> inherited;
    auto observed = inherited.get_future();
    {
        HelperSignalMask mask;
        ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &during), 0);
        EXPECT_EQ(sigismember(&during, SIGUSR1), 1);
        std::thread helper([&] {
            sigset_t current{};
            const int status = pthread_sigmask(SIG_SETMASK, nullptr, &current);
            inherited.set_value(status ? -1 : sigismember(&current, SIGUSR1));
        });
        helper.join();
    }
    EXPECT_EQ(observed.get(), 1);
    ASSERT_EQ(pthread_sigmask(SIG_SETMASK, nullptr, &after), 0);
    for (int signal = 1; signal < NSIG; ++signal)
        EXPECT_EQ(sigismember(&after, signal), sigismember(&before, signal));
}

TEST(PgGatewayRpc, PendingThenSuccessAndRepeatedPollKeepsOwnedResponse) {
    std::promise<void> entered, release;
    auto ready = entered.get_future();
    auto gate = release.get_future().share();
    RpcHandle rpc("127.0.0.1:1", [&](lemo::ClusterClient &) {
        entered.set_value();
        gate.wait();
        return std::string("owned response");
    });
    ReleasePromise release_guard{release};
    ASSERT_EQ(ready.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    const char *response = "unchanged";
    LemoPgError error{};
    EXPECT_EQ(rpc.poll(&error, &response), 0);
    EXPECT_STREQ(response, "unchanged");
    EXPECT_FALSE(readable(rpc.completion->descriptors[0]));
    release_guard.signal();
    rpc.worker.wait();
    EXPECT_TRUE(readable(rpc.completion->descriptors[0]));
    ASSERT_EQ(rpc.poll(&error, &response), 1);
    EXPECT_STREQ(response, "owned response");
    const auto *borrowed = response;
    EXPECT_EQ(rpc.poll(nullptr, &response), 1);
    EXPECT_EQ(response, borrowed);
    rpc.completion->reset();
    EXPECT_EQ(rpc.poll(nullptr, nullptr), 1); // The pipe is only a hint.
}

TEST(PgGatewayRpc, FailurePublishesOnceAndRepeatedPollPreservesSqlstate) {
    RpcHandle rpc("127.0.0.1:1", [](lemo::ClusterClient &) -> std::string {
        throw GatewayError("42501", "permission denied by request");
    });
    rpc.worker.wait();
    EXPECT_TRUE(readable(rpc.completion->descriptors[0]));
    LemoPgError error{};
    const char *response = "unchanged";
    EXPECT_EQ(rpc.poll(&error, &response), -1);
    EXPECT_STREQ(error.sqlstate, "42501");
    EXPECT_STREQ(error.message, "permission denied by request");
    EXPECT_STREQ(response, "unchanged");
    error = {};
    EXPECT_EQ(rpc.poll(&error, nullptr), -1);
    EXPECT_STREQ(error.sqlstate, "42501");
    EXPECT_EQ(rpc.poll(nullptr, nullptr), -1);
}

TEST(PgGatewayRpc, MetadataValidationDistinguishesExplainAndAnalysis) {
    for (const auto &payload : {std::string("not an explanation"), std::string("planning_path x\0hidden", 22),
                                std::string(512 * 1024 + 1, 'x')}) {
        RpcHandle rpc("127.0.0.1:1", [payload](lemo::ClusterClient &) { return payload; }, true);
        rpc.worker.wait();
        LemoPgError error{};
        EXPECT_EQ(rpc.poll(&error, nullptr), -1);
        EXPECT_STREQ(error.sqlstate, "0A000");
        EXPECT_STREQ(error.message, "invalid metadata response");
    }
    RpcHandle explain("127.0.0.1:1", [](lemo::ClusterClient &) { return std::string("planning_path native"); }, true);
    explain.worker.wait();
    EXPECT_EQ(explain.poll(nullptr, nullptr), 1);
    const auto analysis_wire = lemo::encode_native_analysis_result({});
    RpcHandle analysis("127.0.0.1:1", [analysis_wire](lemo::ClusterClient &) { return analysis_wire; }, false, true);
    analysis.worker.wait();
    EXPECT_EQ(analysis.poll(nullptr, nullptr), 1);
}
TEST(PgGatewayRpc, DestructionJoinsHelperBeforeReleasingCompletionPipe) {
    std::promise<void> entered,release,destroying,returned;
    auto entered_future=entered.get_future();auto release_gate=release.get_future().share();
    auto destroying_future=destroying.get_future();auto returned_future=returned.get_future();
    std::atomic<bool> callback_exited{false};
    auto rpc=std::make_unique<RpcHandle>("127.0.0.1:1",[&](lemo::ClusterClient &) {
        entered.set_value();release_gate.wait();callback_exited=true;return std::string("finished");
    });
    std::future<void> destroyer;
    ReleasePromise release_guard{release};
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(2)),std::future_status::ready);
    std::weak_ptr<RpcCompletion> completion=rpc->completion;
    const int fd=rpc->completion->descriptors[0];
    destroyer=std::async(std::launch::async,[&] {
        destroying.set_value();rpc.reset();returned.set_value();
    });
    ASSERT_EQ(destroying_future.wait_for(std::chrono::seconds(2)),std::future_status::ready);
    EXPECT_EQ(returned_future.wait_for(std::chrono::milliseconds(0)),std::future_status::timeout);
    EXPECT_FALSE(completion.expired());
    EXPECT_NE(::fcntl(fd,F_GETFD),-1);
    release_guard.signal();destroyer.get();
    EXPECT_TRUE(callback_exited.load());EXPECT_TRUE(completion.expired());
    errno=0;EXPECT_EQ(::fcntl(fd,F_GETFD),-1);EXPECT_EQ(errno,EBADF);
}

TEST(PgGatewayRpc, AbiExceptionMappingAndBoundedErrorStorage) {
    struct Case {std::function<void()> fail;const char *sqlstate;};
    const std::vector<Case> cases{
        {[]{throw GatewayError("42501","permission");},"42501"},
        {[]{throw lemo::ResultFetchError("22000","fetch");},"22000"},
        {[]{throw std::bad_alloc();},"53200"},
        {[]{throw lemo::NetworkError("transport");},"08006"},
        {[]{throw lemo::WorkerBusy("busy");},"53300"},
        {[]{throw std::invalid_argument("argument");},"0A000"},
        {[]{throw std::runtime_error("internal");},"XX000"},
        {[]{throw 7;},"XX000"}};
    for(const auto &item:cases) {
        LemoPgError error{};
        EXPECT_EQ(guard(&error,[&]()->void *{item.fail();return nullptr;}),nullptr);
        EXPECT_STREQ(error.sqlstate,item.sqlstate);
        EXPECT_EQ(error.sqlstate[5],'\0');
        EXPECT_EQ(guard(nullptr,[&]()->void *{item.fail();return nullptr;}),nullptr);
    }
    const std::string message(5000,'x');LemoPgError error{};
    EXPECT_EQ(guard(&error,[&]()->void *{throw GatewayError("22023",message);}),nullptr);
    EXPECT_EQ(std::strlen(error.message),4096u);EXPECT_EQ(error.message[4096],'\0');
    int value=1;EXPECT_EQ(guard(&error,[&]()->void *{return &value;}),&value);
}

} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
