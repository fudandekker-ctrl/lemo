#include "gtest_runner.hpp"
#include "../src/shuffle_input_filesystem.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include <cstring>

namespace {
using namespace lemo::worker_detail;
TEST(ShuffleInputRoutes, ArrayAliasesRetainQuotaAndRoutesAreWeak) {
    auto store = std::make_shared<ShuffleInputStore>(6, "worker");
    auto block = store->allocate(6);
    ASSERT_TRUE(block); std::memcpy(block->memory.get(), "abcdef", 6);
    const auto path = store->register_block(block);
    EXPECT_EQ(store->find(path), block);
    EXPECT_FALSE(store->allocate(1));
    auto array = block->memory; std::weak_ptr<char[]> weak = array; block.reset();
    EXPECT_FALSE(store->find(path));
    EXPECT_EQ(store->used(), 6u); array.reset();
    EXPECT_EQ(store->used(), 0u);
    EXPECT_TRUE(weak.expired());
    EXPECT_TRUE(store->allocate(6));
}
TEST(ShuffleInputRoutes, TaskDestructionRevokesOnlyItsRoutes) {
    auto store = std::make_shared<ShuffleInputStore>(10, "worker"); auto block = store->allocate(6);
    ASSERT_TRUE(block);
    std::string path;
    { ShuffleTaskInputs task(store); task.add(7, block); path = task.location(7);
    EXPECT_TRUE(store->find(path));
      EXPECT_THROW(task.add(7, block), std::invalid_argument);
    EXPECT_EQ(task.location(7), path);
      EXPECT_EQ(task.block(7), block); }
    EXPECT_FALSE(store->find(path));
    EXPECT_EQ(store->used(), 6u); block.reset();
    EXPECT_EQ(store->used(), 0u);
}
TEST(ShuffleInputRoutes, MultipartOffsetsRetainExactBackingAndExpireTogether) {
    auto store = std::make_shared<ShuffleInputStore>(24, "worker"); auto block = store->allocate(24);
    ASSERT_TRUE(block);
    std::memcpy(block->memory.get(), "0123456789abcdefghijklmn", 24); std::vector<std::string> paths;
    { ShuffleTaskInputs task(store); task.add(0, block); task.register_parquet_parts(0, {12, 12});
      auto *parts = task.parquet_parts(0);
    ASSERT_NE(parts, nullptr);
    ASSERT_EQ(parts->size(), 2u);
      EXPECT_EQ(parts->at(0).second->payload_offset, 0u);
    EXPECT_EQ(parts->at(1).second->payload_offset, 12u);
      EXPECT_NE(parts->at(0).second->physical_identity, parts->at(1).second->physical_identity);
      auto fs = shuffle_input_file_system(store);
      for (size_t i = 0; i < parts->size(); ++i) {
          const auto &part = parts->at(i); paths.push_back(part.first);
          auto file = fs->OpenFile(part.first, duckdb::FileFlags::FILE_FLAGS_READ);
    ASSERT_TRUE(file);
          std::string text(12, '\0'); fs->Read(*file, text.data(), 12, 0);
    EXPECT_EQ(text, i == 0 ? "0123456789ab" : "cdefghijklmn");
      }
      EXPECT_THROW(task.register_parquet_parts(0, {12, 12}), std::invalid_argument); }
    for (const auto &path : paths) EXPECT_FALSE(store->find(path));
}
TEST(ShuffleInputRoutes, FileSystemReadOnlySeekBoundsAndOpenHandleLifetime) {
    auto store = std::make_shared<ShuffleInputStore>(6, "worker"); auto block = store->allocate(6);
    ASSERT_TRUE(block);
    std::memcpy(block->memory.get(), "abcdef", 6); const auto path = store->register_block(block); auto fs = shuffle_input_file_system(store);
    EXPECT_TRUE(fs->CanHandleFile(path));
    EXPECT_FALSE(fs->CanHandleFile("lemo-shuffle://other/1.parquet"));
    EXPECT_THROW(fs->OpenFile(path, duckdb::FileFlags::FILE_FLAGS_WRITE), std::invalid_argument);
    auto file = fs->OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
    ASSERT_TRUE(file);
    EXPECT_EQ(fs->GetFileSize(*file), 6); fs->Seek(*file, 4); char data[4] = {};
    EXPECT_EQ(fs->Read(*file, data, 4), 2);
    EXPECT_EQ(std::string(data, 2), "ef");
    EXPECT_EQ(fs->SeekPosition(*file), 6u);
    EXPECT_EQ(fs->Read(*file, data, 1), 0);
    EXPECT_THROW(fs->Seek(*file, 7), std::runtime_error);
    EXPECT_EQ(fs->SeekPosition(*file), 6u);
    EXPECT_THROW(fs->Read(*file, data, 2, 5), std::runtime_error);
    store->erase(path); block.reset();
    EXPECT_FALSE(fs->FileExists(path));
    EXPECT_TRUE(fs->Glob(path, nullptr).empty());
    EXPECT_EQ(store->used(), 6u); fs->Read(*file, data, 3, 0);
    EXPECT_EQ(std::string(data, 3), "abc");
    file.reset();
    EXPECT_EQ(store->used(), 0u);
}
TEST(ShuffleInputRoutes, CancellationIsNotMisreportedAsInputCorruption) {
    auto store = std::make_shared<ShuffleInputStore>(6, "worker"); auto block = store->allocate(6);
    ASSERT_TRUE(block);
    bool stopped = false; unsigned failures = 0;
    block->check_cancelled = [&] { if (stopped) throw lemo::Cancelled(); };
    block->read_failed = [&](const auto &) { ++failures; }; const auto path = store->register_block(block);
    auto fs = shuffle_input_file_system(store); auto file = fs->OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
    ASSERT_TRUE(file);
    stopped = true; char data;
    EXPECT_THROW(fs->Read(*file, &data, 1, 0), lemo::Cancelled);
    EXPECT_EQ(failures, 0u);
    EXPECT_THROW(fs->OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ), lemo::Cancelled);
    stopped = false;
    EXPECT_THROW(fs->Read(*file, &data, 1, 6), std::runtime_error);
    EXPECT_EQ(failures, 1u);
}
TEST(ShuffleInputRoutes, FirstFailureRetainsIdentityAndBoundedDiagnostic) {
    auto store = std::make_shared<ShuffleInputStore>(0, "worker");
    EXPECT_FALSE(store->allocate(1));
    ShuffleTaskInputs task(store); lemo::ShuffleBlockIdentity identity; identity.snapshot = std::string(64, 'a');
    task.record_failure(7, std::string(5000, 'x'), identity); task.record_failure(8, "later");
    ASSERT_TRUE(task.failure());
    EXPECT_EQ(task.failure()->first, 7u);
    EXPECT_EQ(task.failure()->second, std::string(4096, 'x'));
    ASSERT_TRUE(task.shuffle_failure());
    EXPECT_EQ(task.shuffle_failure()->snapshot, identity.snapshot);
    task.request_stop();
    EXPECT_THROW(task.check_stopped(), lemo::Cancelled);
}
TEST(ShuffleInputRoutes, ForeignFetchFailureDoesNotCorruptCurrentHandleIdentity) {
    auto store = std::make_shared<ShuffleInputStore>(0, "worker");
    auto block = std::make_shared<ShuffleInputBlock>();
    block->bytes = 1;
    unsigned failures = 0;
    block->read_failed = [&](const auto &) { ++failures; };
    block->read_at = [](void *, int64_t, uint64_t) {
        throw lemo::ShuffleFetchFailure(7, "another prefetched input failed");
    };
    const auto path = store->register_block(block);
    auto fs = shuffle_input_file_system(store);
    auto file = fs->OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
    ASSERT_TRUE(file);
    char data = '?';
    try { fs->Read(*file, &data, 1, 0); FAIL() << "expected fetch failure"; }
    catch (const lemo::ShuffleFetchFailure &error) { EXPECT_EQ(error.input, 7u); }
    EXPECT_EQ(failures, 0u);
    EXPECT_EQ(data, '?');
    // Ordinary local handle failures still report the current input.
    EXPECT_THROW(fs->Read(*file, &data, 1, 1), std::runtime_error);
    EXPECT_EQ(failures, 1u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
