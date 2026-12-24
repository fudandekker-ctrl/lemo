#include "gtest_runner.hpp"
#include "../src/scan_preparation.hpp"
#include "../src/shuffle_input_filesystem.hpp"
#include <cstring>
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
class ScanPreparationUnit : public testing::Test {
protected:
    fs::path root; lemo::RemoteTask request;
    std::shared_ptr<lemo::worker_detail::ShuffleTaskInputs> runtime;
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        const lemo::StorageSchema schema{{1, "key", {lemo::StorageTypeId::Integer}, false}};
        request.spec.identity = {"query", 2, 0, 0}; lemo::NativeTaskFragment fragment;
        fragment.sources = {{7, "fixed-source", schema}}; request.spec.native_fragment = fragment;
        lemo::ScanKeyDomain domain; domain.target_port = 7; domain.schema = schema;
        lemo::ScanKeyBlock block; block.producer = {"query", 1, 0, 0}; block.incarnation = "inc"; block.empty = true;
        block.sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"; domain.blocks = {block}; request.scan_keys = {domain};
        runtime = std::make_shared<lemo::worker_detail::ShuffleTaskInputs>(std::make_shared<lemo::worker_detail::ShuffleInputStore>(10, "worker"));
    }
    void TearDown() override { runtime.reset(); if (!HasFailure()) fs::remove_all(root); }
};
TEST_F(ScanPreparationUnit, EmptyProofInstallsExplicitEmptyDomainWithoutFetch) {
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10);
    lemo::worker_detail::prepare_optional_scan_inputs(request, cache, budget, runtime, {}, {});
    ASSERT_EQ(runtime->scan_keys.size(), 1u); const auto &prepared = runtime->scan_keys[0];
    EXPECT_EQ(prepared.target_port, 7u);
    EXPECT_EQ(prepared.target_column, 0u);
    EXPECT_TRUE(prepared.empty);
    EXPECT_TRUE(prepared.locations.empty());
    EXPECT_EQ(prepared.schema, request.scan_keys[0].schema);
}
TEST_F(ScanPreparationUnit, OptionalResolverFailureSkipsDomainAndCancellationPropagates) {
    auto &block = request.scan_keys[0].blocks[0]; block.empty = false;
    block.file = {{"127.0.0.1", 12345}, "block", 3, {}, {}, lemo::InputOrigin::ExchangeOutput};
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10); unsigned lookups = 0;
    lemo::LocalShuffleInputResolver failure = [&](const auto &, const auto &) -> std::shared_ptr<lemo::worker_detail::ShuffleInputBlock> { ++lookups; throw std::runtime_error("optional source unavailable"); };
    EXPECT_NO_THROW(lemo::worker_detail::prepare_optional_scan_inputs(request, cache, budget, runtime, {}, {}, failure));
    EXPECT_TRUE(runtime->scan_keys.empty());
    EXPECT_EQ(lookups, 1u);
    lemo::LocalShuffleInputResolver cancelled = [](const auto &, const auto &) -> std::shared_ptr<lemo::worker_detail::ShuffleInputBlock> { throw lemo::Cancelled(); };
    EXPECT_THROW(lemo::worker_detail::prepare_optional_scan_inputs(request, cache, budget, runtime, {}, {}, cancelled), lemo::Cancelled);
    EXPECT_TRUE(runtime->scan_keys.empty());
}
TEST_F(ScanPreparationUnit, InvalidTargetRejectedBeforeOptionalFailureFallback) {
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10);
    request.scan_keys[0].target_port = 99;
    EXPECT_THROW(lemo::worker_detail::prepare_optional_scan_inputs(request, cache, budget, runtime, {}, {}), std::runtime_error);
    EXPECT_TRUE(runtime->scan_keys.empty());
}
TEST_F(ScanPreparationUnit, NonEmptyLocalProofHandsOffBytesRouteAndLease) {
    auto &proof = request.scan_keys[0].blocks[0]; proof.empty = false;
    proof.file = {{"127.0.0.1", 12345}, "block", 3, {}, {}, lemo::InputOrigin::ExchangeOutput};
    proof.sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    auto store = runtime->store; auto backing = store->allocate(3);
    ASSERT_TRUE(backing); std::memcpy(backing->memory.get(), "abc", 3);
    const auto identity = backing->physical_identity;
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10); unsigned lookups = 0;
    lemo::LocalShuffleInputResolver local = [&](const auto &input, const auto &check) {
        check(); ++lookups;
    EXPECT_EQ(input.source.key, "block");
    EXPECT_EQ(input.expected_sha256, proof.sha256); return backing;
    };
    lemo::worker_detail::prepare_optional_scan_inputs(request, cache, budget, runtime, {}, {}, local);
    ASSERT_EQ(runtime->scan_keys.size(), 1u); const auto &prepared = runtime->scan_keys[0];
    EXPECT_FALSE(prepared.empty);
    EXPECT_EQ(prepared.target_port, 7u);
    ASSERT_EQ(prepared.locations.size(), 1u);
    EXPECT_EQ(lookups, 1u);
    const auto route = prepared.locations[0]; auto block = store->find(route);
    ASSERT_TRUE(block);
    EXPECT_EQ(block->physical_identity, identity);
    EXPECT_EQ(block->memory, backing->memory);
    EXPECT_TRUE(block->memory_lease);
    auto filesystem = lemo::worker_detail::shuffle_input_file_system(store);
    auto file = filesystem->OpenFile(route, duckdb::FileFlags::FILE_FLAGS_READ); char text[3]; filesystem->Read(*file, text, 3, 0);
    EXPECT_EQ(std::string(text, 3), "abc"); backing.reset(); block.reset(); file.reset();
    EXPECT_EQ(store->used(), 3u); runtime.reset();
    EXPECT_FALSE(store->find(route));
    EXPECT_TRUE(cache.release_query("query"));
    EXPECT_EQ(store->used(), 0u);
}

}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
