#include "gtest_runner.hpp"
#include "lemo/common/cancelled.hpp"
#include "../src/output_fingerprint.hpp"
#include <filesystem>
#include <future>
#include <unistd.h>
namespace {
namespace d = duckdb;
namespace fs = std::filesystem;
using namespace lemo;
using namespace lemo::executor_detail;
class OutputFingerprint : public testing::Test {
protected:
    fs::path root;
    std::shared_ptr<OutputFingerprintRegistry> registry = std::make_shared<OutputFingerprintRegistry>();
    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-output-receipt-XXXXXX").string();
        const auto created = mkdtemp(pattern.data());
        ASSERT_NE(created, nullptr);
        root = created;
    }
    void TearDown() override {
        if (!HasFailure()) { std::error_code error; fs::remove_all(root, error); }
    }
    static d::FileOpenFlags flags() {
        return d::FileFlags::FILE_FLAGS_WRITE | d::FileFlags::FILE_FLAGS_FILE_CREATE_NEW;
    }
};
TEST_F(OutputFingerprint, ClosePublishesKnownDigestAndRetiresRouting) {
    OutputFingerprintFileSystem filesystem(registry);
    const auto path = root / "block";
    {
        OutputFingerprintRegistration registration(registry, {path}, [] {});
        EXPECT_TRUE(filesystem.CanHandleFile(path.string()));
        auto handle = filesystem.OpenFile(path.string(), flags());
        EXPECT_THROW(registration.receipt(path), std::runtime_error);
        char payload[] = "abc";
        filesystem.Write(*handle, payload, 3, 0);
        EXPECT_EQ(filesystem.SeekPosition(*handle), 3u);
        EXPECT_EQ(filesystem.GetFileSize(*handle), 3);
        EXPECT_THROW(filesystem.OpenFile(path.string(), flags()), std::runtime_error);
        handle->Close(); handle->Close();
        const auto receipt = registration.receipt(path);
        EXPECT_EQ(receipt.bytes, 3u);
        EXPECT_EQ(receipt.sha256, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }
    EXPECT_FALSE(filesystem.CanHandleFile(path.string()));
    EXPECT_TRUE(filesystem.FileExists(path.string()));
}
TEST_F(OutputFingerprint, RejectedDuplicateRegistrationLeavesExistingStateUntouched) {
    const auto path = root / "a", other = root / "b";
    OutputFingerprintRegistration first(registry, {path}, [] {});
    const auto identity = registry->states.at(path.string());
    EXPECT_THROW((OutputFingerprintRegistration(registry, {other,path}, [] {})), std::runtime_error);
    EXPECT_EQ(registry->states.size(), 1u);
    EXPECT_EQ(registry->states.at(path.string()), identity);
    EXPECT_THROW((OutputFingerprintRegistration(registry, {other,other}, [] {})), std::invalid_argument);
    EXPECT_EQ(registry->states.size(), 1u);
}
TEST_F(OutputFingerprint, OverlappingWriteAbortsAndNeverPublishesReceipt) {
    const auto path = root / "block";
    OutputFingerprintRegistration registration(registry, {path}, [] {});
    OutputFingerprintFileSystem filesystem(registry);
    auto handle = filesystem.OpenFile(path.string(), flags());
    char payload[] = "abc";
    filesystem.Write(*handle, payload, 3, 0);
    EXPECT_THROW(filesystem.Write(*handle, payload, 1, 0), std::runtime_error);
    handle->Close();
    EXPECT_THROW(registration.receipt(path), std::runtime_error);
    EXPECT_TRUE(registry->states.at(path.string())->aborted);
}
TEST_F(OutputFingerprint, OutOfOrderWaitRespondsToCancellationWithoutEarlierWrite) {
    const auto path = root / "block";
    std::atomic<bool> stop{false};
    std::promise<void> checking;
    std::atomic<bool> announced{false};
    auto entered = checking.get_future();
    OutputFingerprintRegistration registration(registry, {path}, [&] {
        if (!announced.exchange(true)) checking.set_value();
        if (stop.load()) throw Cancelled();
    });
    OutputFingerprintFileSystem filesystem(registry);
    auto handle = filesystem.OpenFile(path.string(), flags());
    auto pending = std::async(std::launch::async, [&] {
        char payload = 'x';
        try { filesystem.Write(*handle, &payload, 1, 3); }
        catch (const Cancelled &) { return true; }
        return false;
    });
    EXPECT_EQ(entered.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    stop.store(true);
    const auto ready = pending.wait_for(std::chrono::seconds(2));
    if (ready != std::future_status::ready) registration.abort();
    EXPECT_EQ(ready, std::future_status::ready);
    EXPECT_TRUE(pending.get());
    handle->Close();
    EXPECT_THROW(registration.receipt(path), std::runtime_error);
}
} // namespace
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
