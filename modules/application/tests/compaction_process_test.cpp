#include "gtest_runner.hpp"
#include "../src/compaction_process.hpp"
#include <future>
#include <thread>
#include <chrono>

namespace {
namespace cp = lemo::compaction_process;
std::string executable;
struct Pair {
    int fds[2];
    Pair() { if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds)) throw std::runtime_error("socketpair");
        cp::configure_socket(fds[0]); cp::configure_socket(fds[1]);
        const timeval timeout{3, 0};
        for (const auto fd : fds) { setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)); } }
    ~Pair() { close(fds[0]); close(fds[1]); }
};
lemo::MetadataRewritePreview preview() {
    lemo::MetadataRewritePreview value;
    value.base.table = {"cat", "ns", "orders"}; value.base.table_id = "table-id";
    value.base.metadata = "metadata/v1"; value.base.revision = 7;
    value.base.schema = {{42, "id", {lemo::LogicalTypeId::BigInt}, false}};
    value.files = {{"data/a", 32, 4}, {"data/b", 64, 8}};
    return value;
}
struct Selector {
    unsigned calls = 0;
    std::optional<lemo::MetadataRewriteSelector::Candidate> select() {
        if (++calls == 1) return {{"orders", preview()}};
        if (calls == 2) throw std::runtime_error(std::string(5000, 'x'));
        return {};
    }
};
int worker(const std::string &mode) {
    if (mode == "serve") { Selector selector; cp::serve(selector); return 0; }
    cp::configure_socket(STDIN_FILENO);
    const auto request = cp::receive_frame(STDIN_FILENO);
    if (request != std::optional<std::string>{"select"}) return 9;
    if (mode == "eof") return 0;
    cp::send_frame(STDIN_FILENO, mode == "exit" ? "empty" : "unknown \"value\"");
    return 0;
}
std::unique_ptr<cp::Child> child(const std::string &mode, const std::string &program = {}) {
    std::vector<std::string> args{program.empty() ? executable : program, "master", mode};
    std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data());
    return std::make_unique<cp::Child>(static_cast<int>(argv.size()), argv.data());
}
TEST(ApplicationCompactionFrames, EmptyBinaryAndCleanEofRemainDistinct) {
    Pair pair; cp::send_frame(pair.fds[0], "");
    EXPECT_EQ(cp::receive_frame(pair.fds[1]), std::optional<std::string>{""});
    cp::send_frame(pair.fds[0], std::string("a\0b", 3));
    EXPECT_EQ(cp::receive_frame(pair.fds[1]), std::optional<std::string>{std::string("a\0b", 3)});
    shutdown(pair.fds[0], SHUT_WR); EXPECT_FALSE(cp::receive_frame(pair.fds[1]));
    EXPECT_TRUE(fcntl(pair.fds[0], F_GETFD) & FD_CLOEXEC);
}
TEST(ApplicationCompactionFrames, LimitIsInclusiveAndRejectedSendDoesNotWriteHeader) {
    Pair pair;
    EXPECT_THROW(cp::send_frame(pair.fds[0], std::string(cp::frame_limit + 1, 'x')), std::runtime_error);
    auto sending = std::async(std::launch::async, [&] { cp::send_frame(pair.fds[0], std::string(cp::frame_limit, 'z')); });
    const auto received = cp::receive_frame(pair.fds[1]); sending.get();
    ASSERT_TRUE(received); EXPECT_EQ(received->size(), cp::frame_limit);
    EXPECT_EQ(*received, std::string(cp::frame_limit, 'z'));
}
TEST(ApplicationCompactionFrames, OversizedAndPartialFramesAreRefused) {
    { Pair pair; uint32_t size = cp::frame_limit + 1;
      cp::transfer(pair.fds[0], reinterpret_cast<char *>(&size), sizeof(size), true);
      EXPECT_THROW(cp::receive_frame(pair.fds[1]), std::runtime_error); }
    { Pair pair; uint32_t size = 4;
      cp::transfer(pair.fds[0], reinterpret_cast<char *>(&size), 2, true); shutdown(pair.fds[0], SHUT_WR);
      EXPECT_THROW(cp::receive_frame(pair.fds[1]), std::runtime_error); }
    { Pair pair; uint32_t size = 4;
      cp::transfer(pair.fds[0], reinterpret_cast<char *>(&size), sizeof(size), true);
      cp::send_frame(pair.fds[0], ""); // Four bytes satisfy this frame, then EOF belongs to the next read.
      EXPECT_TRUE(cp::receive_frame(pair.fds[1])); }
    { Pair pair; uint32_t size = 4;
      cp::transfer(pair.fds[0], reinterpret_cast<char *>(&size), sizeof(size), true); shutdown(pair.fds[0], SHUT_WR);
      EXPECT_THROW(cp::receive_frame(pair.fds[1]), std::runtime_error); }
}
TEST(ApplicationCompactionChild, RealSupervisorUsesOneProcessAcrossPreviewErrorAndEmpty) {
    auto process = child("serve"); EXPECT_EQ(process->observed_pid(), 0u);
    const auto candidate = process->select(); const auto pid = process->observed_pid();
    ASSERT_TRUE(candidate); ASSERT_GT(pid, 0u);
    EXPECT_EQ(candidate->first, "orders"); EXPECT_EQ(candidate->second.base.table_id, "table-id");
    EXPECT_EQ(candidate->second.base.revision, 7); ASSERT_EQ(candidate->second.files.size(), 2u);
    EXPECT_EQ(candidate->second.files[0].path, "data/a"); EXPECT_EQ(candidate->second.files[1].rows, 8u);
    try { process->select(); FAIL() << "selector failure was accepted"; }
    catch (const std::runtime_error &error) { EXPECT_EQ(std::string(error.what()), std::string(4096, 'x')); }
    EXPECT_EQ(process->observed_pid(), pid); EXPECT_FALSE(process->select());
    process.reset(); errno = 0; EXPECT_EQ(waitpid(static_cast<pid_t>(pid), nullptr, WNOHANG), -1); EXPECT_EQ(errno, ECHILD);
}
TEST(ApplicationCompactionChild, TransportEofAndLaunchFailureClearObservedIdentity) {
    auto process = child("eof"); EXPECT_THROW(process->select(), std::runtime_error);
    EXPECT_EQ(process->observed_pid(), 0u);
    auto missing = child("serve", "/no-such-lemo-application-test-binary");
    EXPECT_THROW(missing->select(), std::runtime_error);
    EXPECT_EQ(missing->observed_pid(), 0u);
    auto healthy = child("serve"); EXPECT_TRUE(healthy->select());
}
TEST(ApplicationCompactionChild, MalformedReplyIsRejectedAndExitedChildCanBeReaped) {
    auto malformed = child("malformed"); EXPECT_THROW(malformed->select(), std::runtime_error);
    auto process = child("exit"); EXPECT_FALSE(process->select());
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (process->observed_pid() && std::chrono::steady_clock::now() < deadline) {
        process->reap_exited(); std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(process->observed_pid(), 0u);
}
}
int main(int argc, char **argv) {
    if (argc == 3 && std::string(argv[1]) == "compaction") return worker(argv[2]);
    executable = argv[0]; lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS();
}
