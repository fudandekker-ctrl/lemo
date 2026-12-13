#include "gtest_runner.hpp"
#include "lemo/worker/block_store.hpp"
#include "../src/disk_cache_partitions.hpp"
#include "../src/memory_admission.hpp"
#include "../src/staging_cleanup.hpp"
#include <fstream>
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
class ClusterFiles : public testing::Test {
protected:
    fs::path root;
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
    }
    void TearDown() override { if (!HasFailure()) fs::remove_all(root); }
    static void write(const fs::path &p, const std::string &s) { std::ofstream out(p, std::ios::binary); out << s;
    ASSERT_TRUE(out.good()); }
    static std::string read(const lemo::ManagedBuffer &b) { std::string s(b.size(), '\0'); b.read(0, s.data(), s.size()); return s; }
};
TEST_F(ClusterFiles, MemoryPagesAndBackgroundSpillPreserveBinaryRanges) {
    lemo::ShuffleBlockStore store(root / "store", 4 * 65536, 300000);
    std::string payload(150000, '\0'); for (size_t i = 0; i < payload.size(); ++i) payload[i] = char(i % 251);
    auto sink = store.create("binary"); sink->append(payload.data(), 65000); sink->append(payload.data() + 65000, payload.size() - 65000);
    auto block = sink->seal();
    ASSERT_EQ(block->size(), payload.size());
    EXPECT_EQ(read(*block), payload);
    std::string range(1000, '\0'); block->read(65000, range.data(), range.size());
    EXPECT_EQ(range, payload.substr(65000, 1000));
    store.request_spill(); store.wait_idle();
    EXPECT_EQ(store.memory_used(), 0u);
    EXPECT_EQ(store.disk_used(), payload.size());
    EXPECT_EQ(read(*block), payload); block.reset();
    EXPECT_EQ(store.disk_used(), 0u);
}
TEST_F(ClusterFiles, FailedAppendPoisonsSinkAndReturnsQuotaOnDestruction) {
    lemo::ShuffleBlockStore store(root / "store", 0, 3);
    auto sink = store.create("budget"); sink->append("abc", 3);
    EXPECT_EQ(store.disk_used(), 3u);
    EXPECT_THROW(sink->append("d", 1), std::runtime_error);
    EXPECT_THROW(sink->seal(), std::logic_error);
    sink.reset();
    EXPECT_EQ(store.disk_used(), 0u);
    auto next = store.create("next"); next->append("xyz", 3); auto block = next->seal();
    EXPECT_EQ(read(*block), "xyz");
}
TEST_F(ClusterFiles, EmptySealedAndReadBoundsHaveNoSideEffects) {
    lemo::ShuffleBlockStore store(root / "store", 65536, 10); auto sink = store.create("empty"); auto block = sink->seal();
    EXPECT_EQ(block->size(), 0u);
    EXPECT_NO_THROW(block->read(0, nullptr, 0));
    EXPECT_THROW(block->read(1, nullptr, 0), std::out_of_range);
    EXPECT_THROW(sink->seal(), std::logic_error);
    EXPECT_THROW(sink->append("x", 1), std::invalid_argument);
    EXPECT_EQ(store.memory_used(), 0u);
    EXPECT_EQ(store.disk_used(), 0u);
    auto other = store.create("null");
    EXPECT_THROW(other->append(nullptr, 1), std::invalid_argument);
    EXPECT_THROW(other->seal(), std::logic_error);
}
TEST_F(ClusterFiles, DiskChecksumRejectsSameLengthMutation) {
    lemo::ShuffleBlockStore store(root / "store", 0, 100); auto sink = store.create("disk"); sink->append("abcdef", 6);
    auto block = sink->seal(); fs::path path;
    for (const auto &p : fs::directory_iterator(root / "store")) if (p.is_regular_file()) path = p.path();
    ASSERT_FALSE(path.empty()); write(path, "abcXef"); char out = '?';
    EXPECT_THROW(block->read(3, &out, 1), std::runtime_error);
    EXPECT_EQ(out, '?');
    EXPECT_EQ(store.disk_used(), 6u);
    block.reset();
    EXPECT_EQ(store.disk_used(), 0u);
}
TEST_F(ClusterFiles, ImmutableReadHandleOutlivesStoreAndScopedSinkCannotRestartIt) {
    std::shared_ptr<const lemo::ManagedBuffer> block; std::shared_ptr<lemo::BlockSinkFactory> scoped;
    { lemo::ShuffleBlockStore store(root / "store", 0, 100); scoped = store.scoped(root / "attempt");
      auto sink = scoped->create("output"); sink->append("abc", 3); block = sink->seal(); }
    EXPECT_EQ(read(*block), "abc"); auto late = scoped->create("late");
    EXPECT_THROW(late->append("x", 1), std::runtime_error);
    block.reset();
    EXPECT_TRUE(fs::is_empty(root / "attempt"));
}
TEST_F(ClusterFiles, DiskCacheRejectsWrongDigestThenReusesTicket) {
    using lemo::worker_detail::DiskCachePartitions;
    DiskCachePartitions cache(root / "cache", 1, 3); const lemo::TaskIdentity task{"query", 1, 2, 3};
    auto ticket = cache.ticket(0, task);
    ASSERT_TRUE(ticket);
    const lemo::FileFingerprint expected{3, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"};
    lemo::MemoryManagedBuffer wrong("abd"), good("abc");
    EXPECT_THROW(cache.publish_selected(*ticket, task, wrong, expected), std::runtime_error);
    EXPECT_FALSE(cache.read(0));
    EXPECT_EQ(cache.charged_bytes(), 0u);
    EXPECT_TRUE(cache.publish_selected(*ticket, task, good, expected)); auto reader = cache.read(0);
    ASSERT_TRUE(reader);
    EXPECT_EQ(lemo::fingerprint_local_file(reader->path()).sha256, expected.sha256);
    EXPECT_FALSE(cache.retire());
    EXPECT_FALSE(cache.read(0));
    EXPECT_EQ(cache.charged_bytes(), 3u);
    reader.reset();
    EXPECT_TRUE(cache.retire());
    EXPECT_EQ(cache.charged_bytes(), 0u);
}
TEST_F(ClusterFiles, DiskCacheOldReaderCannotInvalidateReplacement) {
    using lemo::worker_detail::DiskCachePartitions;
    DiskCachePartitions cache(root / "cache", 1, 6); lemo::TaskIdentity first{"query", 1, 2, 3}, next{"query", 1, 2, 4};
    lemo::MemoryManagedBuffer bytes("abc"); const auto expected = lemo::fingerprint_bytes("abc");
    auto ticket = cache.ticket(0, first);
    ASSERT_TRUE(ticket);
    ASSERT_TRUE(cache.publish_selected(*ticket, first, bytes, expected));
    auto old = cache.read(0);
    ASSERT_TRUE(old);
    ASSERT_TRUE(cache.invalidate(*ticket, first));
    auto replacement = cache.ticket(0, next);
    ASSERT_TRUE(replacement);
    ASSERT_TRUE(cache.publish_selected(*replacement, next, bytes, expected));
    EXPECT_FALSE(cache.invalidate(*old));
    EXPECT_FALSE(cache.publish_selected(*ticket, first, bytes, expected));
    EXPECT_EQ(cache.charged_bytes(), 6u); old.reset();
    EXPECT_EQ(cache.charged_bytes(), 3u);
    EXPECT_TRUE(cache.read(0));
}
TEST_F(ClusterFiles, StagingDeletionFailureRetainsLeaseUntilWholeTaskRetry) {
    auto lifetime = std::make_shared<int>(7); std::weak_ptr<int> observed = lifetime; std::shared_ptr<void> lease = lifetime; lifetime.reset();
    fs::create_symlink("loop", root / "loop");
    EXPECT_FALSE(lemo::worker_detail::remove_staged_files(root / "loop" / "inputs", lease));
    EXPECT_FALSE(observed.expired());
    EXPECT_TRUE(lemo::worker_detail::remove_staged_files(root / "loop", lease));
    EXPECT_TRUE(observed.expired());
    EXPECT_TRUE(lemo::worker_detail::remove_staged_files(root / "loop", lease));
}
TEST(MemoryAdmission, WatermarksAndProspectiveHeadroom) {
    lemo::worker_detail::MemoryAdmission gate(1000);
    EXPECT_TRUE(gate.allow(899, 1));
    EXPECT_FALSE(gate.allow(899, 2));
    EXPECT_TRUE(gate.allow(899, 1));
    EXPECT_FALSE(gate.allow(900));
    EXPECT_FALSE(gate.allow(801));
    EXPECT_TRUE(gate.allow(800));
    EXPECT_FALSE(gate.allow({}));
    EXPECT_FALSE(gate.allow(801));
    EXPECT_TRUE(gate.allow(800, 100));
    lemo::worker_detail::MemoryAdmission unlimited(0);
    EXPECT_TRUE(unlimited.allow({}, UINT64_MAX));
}
TEST_F(ClusterFiles, CgroupUsesTightestAncestorAndIgnoresUnlimited) {
    fs::create_directories(root / "mount" / "team" / "leaf");
    write(root / "membership", "0::/team/leaf\n");
    write(root / "mountinfo", "1 0 0:1 / " + (root / "mount").string() + " rw - cgroup2 cgroup rw\n");
    write(root / "mount" / "memory.max", "1000"); write(root / "mount" / "team" / "memory.max", "700");
    write(root / "mount" / "team" / "leaf" / "memory.max", "max");
    EXPECT_EQ(lemo::worker_detail::MemoryAdmission::cgroup_limit(root / "membership", root / "mountinfo"), 700u);
    write(root / "mount" / "team" / "leaf" / "memory.max", "500");
    EXPECT_EQ(lemo::worker_detail::MemoryAdmission::cgroup_limit(root / "membership", root / "mountinfo"), 500u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
