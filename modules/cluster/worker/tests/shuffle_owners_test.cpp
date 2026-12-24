#include "gtest_runner.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "../src/shuffle_inputs.hpp"
#include <future>
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
TEST(ShuffleBudgetUnit, ExactStagingCapacityAndCancellationPreserveHeldCharge) {
    lemo::ShuffleReadBudget budget(10, 2, 1);
    EXPECT_THROW(budget.reserve_staging(11, {}), std::runtime_error);
    auto held = budget.reserve_staging(10, {});
    ASSERT_TRUE(held);
    lemo::CancellationSource stop; stop.cancel();
    EXPECT_THROW(budget.reserve_staging(1, lemo::CancellationContext{}.with(stop.token())), lemo::Cancelled);
    held.reset();
    EXPECT_TRUE(budget.reserve_staging(10, {}));
}
TEST(ShuffleBudgetUnit, CompleteResidencyAndBoundedWindowRespectDiskCapacity) {
    lemo::ShuffleReadBudget budget(10, 2, 1);
    auto complete = budget.reserve_task_staging(10, 4, 10, {});
    EXPECT_EQ(complete.bytes, 10u);
    ASSERT_TRUE(complete.hold);
    complete.hold.reset();
    EXPECT_THROW(budget.reserve_task_staging(20, 4, 9, {}), lemo::worker_detail::ShuffleStagingError);
    auto window = budget.reserve_task_staging(20, 4, 10, {});
    EXPECT_EQ(window.bytes, 10u);
    ASSERT_TRUE(window.hold);
    lemo::CancellationSource stop; stop.cancel();
    EXPECT_THROW(budget.reserve_staging(1, lemo::CancellationContext{}.with(stop.token())), lemo::Cancelled);
}
TEST(ShuffleBudgetUnit, PerOwnerWaitDoesNotConsumeOtherOwnersPermitAndCancels) {
    lemo::ShuffleReadBudget budget(10, 2, 1); lemo::Endpoint a{"127.0.0.1", 1}, b{"127.0.0.1", 2};
    auto first = budget.reserve_read(a, {}); lemo::CancellationSource stop;
    std::promise<void> checked; std::atomic<bool> seen{false};
    auto pending = std::async(std::launch::async, [&] {
        return budget.reserve_read(a, lemo::CancellationContext([&] { if (!seen.exchange(true)) checked.set_value(); }).with(stop.token()));
    });
    struct Cancel { lemo::CancellationSource &s; ~Cancel() { s.cancel(); } } cleanup{stop};
    const bool waiting = checked.get_future().wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    if (!waiting) { stop.cancel(); first.reset(); }
    EXPECT_TRUE(waiting);
    auto second = budget.reserve_read(b, {});
    EXPECT_TRUE(second); stop.cancel();
    EXPECT_THROW(pending.get(), lemo::Cancelled);
    first.reset();
    EXPECT_TRUE(budget.reserve_read(a, {}));
}
class BroadcastOwnerUnit : public testing::Test {
protected:
    fs::path root;
    lemo::RemoteTask task; lemo::BroadcastObject object;
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        task.spec.identity = {"query", 2, 1, 0}; task.files = {{{"127.0.0.1", 12345}, "block", 3, {}, {}, lemo::InputOrigin::ExchangeOutput}};
        task.input_sha256[0] = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        object.id = "object"; object.schema = {{1, "x", {lemo::StorageTypeId::Integer}, false}};
        object.blocks = {{0, {"query", 1, 0, 0}, "inc", 0, 0}}; object.version = lemo::broadcast_version(task, object);
    }
    void TearDown() override { if (!HasFailure()) fs::remove_all(root); }
};
TEST_F(BroadcastOwnerUnit, LocalResolverBypassesDownloadAndRetainsPinThroughUnpersist) {
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10);
    auto store = std::make_shared<lemo::worker_detail::ShuffleInputStore>(3, "worker"); auto block = store->allocate(3);
    ASSERT_TRUE(block);
    unsigned lookups = 0; const auto local = [&](const lemo::ShuffleReadRequest &request, const lemo::CancellationContext &check) {
        check(); ++lookups;
    EXPECT_EQ(request.expected_sha256, task.input_sha256.at(0));
    EXPECT_EQ(request.source.key, "block"); return block;
    };
    auto first = cache.acquire(task, object, budget, store, {}, {}, local);
    ASSERT_TRUE(first);
    ASSERT_EQ(first->blocks.size(), 1u);
    EXPECT_EQ(first->blocks[0].local, block);
    EXPECT_FALSE(first->blocks[0].downloaded);
    auto replay = cache.acquire(task, object, budget, store, {}, {}, local);
    ASSERT_TRUE(replay);
    EXPECT_EQ(lookups, 1u);
    EXPECT_FALSE(cache.unpersist("query", object.id, object.version)); first.reset(); replay.reset();
    EXPECT_TRUE(cache.unpersist("query", object.id, object.version));
    EXPECT_TRUE(cache.acquire(task, object, budget, store, {}, {}, local));
    EXPECT_EQ(lookups, 2u);
}
TEST_F(BroadcastOwnerUnit, DestroyFencesExactVersionAndQueryIsolation) {
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10);
    auto store = std::make_shared<lemo::worker_detail::ShuffleInputStore>(3, "worker"); auto block = store->allocate(3);
    ASSERT_TRUE(block);
    const auto local = [&](const auto &, const auto &) { return block; };
    auto held = cache.acquire(task, object, budget, store, {}, {}, local);
    ASSERT_TRUE(held);
    EXPECT_FALSE(cache.destroy("query", object.id, object.version));
    EXPECT_THROW(cache.acquire(task, object, budget, store, {}, {}, local), std::runtime_error); held.reset();
    EXPECT_TRUE(cache.destroy("query", object.id, object.version));
    task.spec.identity.query_id = "other"; object.blocks[0].producer.query_id = "other"; object.version = lemo::broadcast_version(task, object);
    EXPECT_TRUE(cache.acquire(task, object, budget, store, {}, {}, local));
}
TEST_F(BroadcastOwnerUnit, QueryReleaseDrainsOnlyItsOwnObjectsAndRetirementMarks) {
    lemo::BroadcastInputCache cache(root / "cache", 10);
    lemo::ShuffleReadBudget budget(10);
    auto store = std::make_shared<lemo::worker_detail::ShuffleInputStore>(3, "worker");
    auto block = store->allocate(3);
    ASSERT_TRUE(block);
    unsigned lookups = 0;
    const auto local = [&](const auto &, const auto &) { ++lookups; return block; };
    const auto acquire = [&](const std::string &query, const std::string &id) {
        task.spec.identity.query_id = query;
        object.blocks[0].producer.query_id = query;
        object.id = id;
        object.version = lemo::broadcast_version(task, object);
        return cache.acquire(task, object, budget, store, {}, {}, local);
    };
    ASSERT_TRUE(acquire("query1", "live"));
    ASSERT_TRUE(acquire("query1", "old"));
    ASSERT_TRUE(cache.destroy("query1", object.id, object.version));
    ASSERT_TRUE(acquire("query", "idle"));
    auto held = acquire("query", "old");
    ASSERT_TRUE(held);
    ASSERT_FALSE(cache.destroy("query", object.id, object.version));
    EXPECT_FALSE(cache.release_query("query"));
    EXPECT_THROW(acquire("query", "old"), std::runtime_error);
    held.reset();
    EXPECT_TRUE(cache.release_query("query"));
    EXPECT_TRUE(acquire("query1", "live"));
    EXPECT_THROW(acquire("query1", "old"), std::runtime_error);
    EXPECT_EQ(lookups, 4u);
    EXPECT_TRUE(acquire("query", "old"));
    EXPECT_TRUE(acquire("query", "idle"));
    EXPECT_EQ(lookups, 6u);
}
TEST_F(BroadcastOwnerUnit, InvalidVersionAndCancelledPreparationNeverCallResolver) {
    lemo::BroadcastInputCache cache(root / "cache", 10); lemo::ShuffleReadBudget budget(10);
    unsigned lookups = 0; const auto local = [&](const auto &, const auto &) { ++lookups; return std::shared_ptr<lemo::worker_detail::ShuffleInputBlock>{}; };
    auto invalid = object; invalid.version = std::string(64, '0');
    EXPECT_THROW(cache.acquire(task, invalid, budget, {}, {}, {}, local), std::invalid_argument);
    lemo::CancellationSource stop; stop.cancel();
    EXPECT_THROW(cache.acquire(task, object, budget, {}, lemo::CancellationContext{}.with(stop.token()), {}, local), lemo::Cancelled);
    EXPECT_EQ(lookups, 0u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
