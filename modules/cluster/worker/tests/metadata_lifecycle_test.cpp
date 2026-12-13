#include "gtest_runner.hpp"
#include "../src/task_definition_cache.hpp"
#include "../src/archive_retry.hpp"
#include "../src/cancellation_marks.hpp"
#include "../../protocol/src/task_replay.hpp"
#include <cstdlib>
#include <optional>

namespace {
using Cache = lemo::worker_detail::TaskMetadataCache<std::string>;
class MetadataCache : public testing::Test {
protected:
    std::optional<std::string> old_total, old_query;
    void SetUp() override {
        if (const auto *v = getenv("LEMO_TEST_CACHE_TOTAL")) old_total = v;
        if (const auto *v = getenv("LEMO_TEST_CACHE_QUERY")) old_query = v;
        setenv("LEMO_TEST_CACHE_TOTAL", "12", 1);
        setenv("LEMO_TEST_CACHE_QUERY", "8", 1);
    }
    void TearDown() override {
        if (old_total) setenv("LEMO_TEST_CACHE_TOTAL", old_total->c_str(), 1);
        else unsetenv("LEMO_TEST_CACHE_TOTAL");
        if (old_query) setenv("LEMO_TEST_CACHE_QUERY", old_query->c_str(), 1);
        else unsetenv("LEMO_TEST_CACHE_QUERY");
    }
    static Cache::Key key(std::string query = "q", std::string body = "a", std::string reg = "r") {
        return {reg, "inc", query, body, 1};
    }
    static Cache cache() { return Cache("LEMO_TEST_CACHE_TOTAL", "LEMO_TEST_CACHE_QUERY"); }
};
TEST_F(MetadataCache, PendingDuplicateAndAbandonReleaseAdmission) {
    auto c = cache(); auto pending = c.begin(key(), 8);
    ASSERT_TRUE(pending);
    EXPECT_FALSE(c.find(key()));
    EXPECT_FALSE(c.begin(key(), 1));
    EXPECT_FALSE(c.begin(key("q", "b"), 1));
    pending.reset();
    EXPECT_TRUE(c.begin(key(), 8));
}
TEST_F(MetadataCache, PublishedAliasRetainsChargeAfterQueryClear) {
    auto c = cache(); auto pending = c.begin(key(), 8);
    ASSERT_TRUE(pending);
    auto value = std::make_shared<const std::string>("immutable");
    auto lease = pending->publish(value); pending.reset();
    ASSERT_TRUE(lease);
    EXPECT_EQ(lease.base, value);
    EXPECT_EQ(c.find(key()).base, value);
    c.clear("r", "q");
    EXPECT_FALSE(c.find(key()));
    EXPECT_EQ(*lease.base, "immutable");
    EXPECT_FALSE(c.begin(key("q", "b"), 1));
    lease = {};
    EXPECT_TRUE(c.begin(key("q", "b"), 8));
}
TEST_F(MetadataCache, ClearedLoaderCannotPublishOverReplacement) {
    auto c = cache(); auto old = c.begin(key(), 4);
    ASSERT_TRUE(old);
    c.clear("r", "q"); auto next = c.begin(key(), 4);
    ASSERT_TRUE(next);
    EXPECT_FALSE(old->publish(std::make_shared<const std::string>("old")));
    old.reset(); auto live = next->publish(std::make_shared<const std::string>("new")); next.reset();
    ASSERT_TRUE(live);
    EXPECT_EQ(*c.find(key()).base, "new");
}
TEST_F(MetadataCache, QueryAndGlobalLimitsAreIndependent) {
    auto c = cache(); auto a = c.begin(key(), 8);
    ASSERT_TRUE(a);
    EXPECT_FALSE(c.begin(key("q", "b"), 1));
    auto b = c.begin(key("other"), 4);
    ASSERT_TRUE(b);
    EXPECT_FALSE(c.begin(key("third"), 1));
    b.reset();
    EXPECT_TRUE(c.begin(key("other"), 4));
    EXPECT_FALSE(c.begin(key("large"), 9));
    EXPECT_FALSE(c.begin(key("zero"), 0));
}
TEST_F(MetadataCache, FourConcurrentLoadsAndRegistrationFence) {
    auto c = cache(); std::vector<std::unique_ptr<Cache::Loading>> loads;
    for (int i = 0; i < 4; ++i) { loads.push_back(c.begin(key(std::to_string(i)), 1));
    ASSERT_TRUE(loads.back()); }
    EXPECT_FALSE(c.begin(key("fifth"), 1)); loads.pop_back();
    EXPECT_TRUE(c.begin(key("fifth"), 1));
    loads.clear();
    auto old = c.begin(key("q", "a", "old"), 1);
    ASSERT_TRUE(old);
    auto stale = old->publish(std::make_shared<const std::string>("old")); old.reset();
    auto current = c.begin(key(), 1);
    ASSERT_TRUE(current);
    auto live = current->publish(std::make_shared<const std::string>("current")); current.reset();
    c.clear("r");
    EXPECT_FALSE(c.find(key("q", "a", "old")));
    ASSERT_TRUE(c.find(key()));
    EXPECT_EQ(*stale.base, "old");
}
TEST_F(MetadataCache, IdleEvictionNeedsCreditReleasedBeforeRetry) {
    auto c = cache(); auto loading = c.begin(key(), 8);
    ASSERT_TRUE(loading);
    auto lease = loading->publish(std::make_shared<const std::string>("idle")); loading.reset(); lease = {};
    EXPECT_FALSE(c.begin(key("q", "b"), 8));
    EXPECT_FALSE(c.find(key()));
    EXPECT_TRUE(c.begin(key("q", "b"), 8));
}
TEST_F(MetadataCache, LeaseSurvivesCacheOwnerDestruction) {
    Cache::Lease lease;
    { auto c = cache(); auto loading = c.begin(key(), 1);
    ASSERT_TRUE(loading);
      lease = loading->publish(std::make_shared<const std::string>("owned")); }
    ASSERT_TRUE(lease);
    EXPECT_EQ(*lease.base, "owned"); lease = {};
}
TEST_F(MetadataCache, DisabledAndMalformedBudgets) {
    setenv("LEMO_TEST_CACHE_TOTAL", "0", 1); auto c = cache();
    EXPECT_FALSE(c.enabled());
    EXPECT_FALSE(c.begin(key(), 1));
    for (const auto *text : {"-1", "12x", "17179869185", "18446744073709551616"}) {
        SCOPED_TRACE(text); setenv("LEMO_TEST_CACHE_TOTAL", text, 1);
        EXPECT_THROW(cache(), std::invalid_argument);
    }
}
TEST(ReplayProof, PieceBoundariesPreserveBinaryEquality) {
    using lemo::TaskReplayProof;
    auto part = [](std::string s) { return std::make_shared<const std::string>(std::move(s)); };
    const std::string bytes("a\0\"\\b", 5);
    TaskReplayProof split(std::vector<TaskReplayProof::Bytes>{nullptr, part(""), part(bytes.substr(0, 2)), part(bytes.substr(2))});
    EXPECT_EQ(split.size(), 5u);
    EXPECT_EQ(split.flatten(), bytes);
    EXPECT_TRUE(split == TaskReplayProof(bytes));
    EXPECT_FALSE(split == TaskReplayProof(std::string("a\0\"\\c", 5)));
    EXPECT_TRUE(TaskReplayProof{} == TaskReplayProof(""));
}
TEST(ReplayProof, QuotedEscapingHasFixedExpectedBytes) {
    const std::string raw = "a\"b\\c";
    EXPECT_EQ(lemo::replay_bytes(raw, true), "a\\\"b\\\\c");
    EXPECT_EQ(lemo::replay_bytes(raw, false), raw);
    EXPECT_TRUE(lemo::replay_matches("a\\\"b\\\\c", raw, true));
    EXPECT_FALSE(lemo::replay_matches(raw, raw, true));
    EXPECT_FALSE(lemo::replay_matches("a\\\"b\\\\cX", raw, true));
}
using Retry = lemo::worker_detail::ArchiveRetryRegistry;
TEST(ArchiveRetry, BackoffBoundsAndSaturation) {
    EXPECT_EQ(Retry::attempts, 12u);
    for (unsigned failures : {0u, 1u, 2u, 3u, 4u, 100u}) {
        SCOPED_TRACE(failures);
        const uint64_t bound = failures == 0 ? 20 : failures == 1 ? 40 : failures == 2 ? 80 : failures == 3 ? 160 : 250;
        EXPECT_EQ(Retry::delay(failures, 0).count(), bound / 2);
        EXPECT_EQ(Retry::delay(failures, bound - bound / 2).count(), bound);
        EXPECT_EQ(Retry::delay(failures, bound - bound / 2 + 1).count(), bound / 2);
    }
}
TEST(ArchiveRetry, CallerLimitIsSharedPerExactPeerAndReleased) {
    Retry registry; lemo::Endpoint peer{"127.0.0.1", 12345};
    std::vector<std::unique_ptr<Retry::Lease>> callers;
    // Lease is deliberately non-movable. Construct directly from acquire's prvalue.
    for (unsigned i = 0; i < 128; ++i) callers.emplace_back(new Retry::Lease(registry.acquire(peer, "inc")));
    EXPECT_THROW(registry.acquire(peer, "inc"), lemo::WorkerBusy);
    EXPECT_NO_THROW(registry.acquire(peer, "other-inc"));
    EXPECT_NO_THROW(registry.acquire({"127.0.0.1", 12346}, "inc"));
    callers.pop_back();
    EXPECT_NO_THROW(registry.acquire(peer, "inc"));
}
TEST(ArchiveRetry, ExpiredAdmissionAndCancellationDoNotPoisonPeer) {
    Retry registry; auto lease = registry.acquire({"127.0.0.1", 12345}, "inc");
    using Clock = std::chrono::steady_clock;
    EXPECT_THROW(lease.enter(Clock::now(), {}), lemo::WorkerBusy);
    lemo::CancellationSource stop; stop.cancel();
    EXPECT_THROW(lease.enter(Clock::now() + std::chrono::seconds(1), lemo::CancellationContext{}.with(stop.token())), lemo::Cancelled);
    auto turn = lease.enter(Clock::now() + std::chrono::seconds(1), {}); turn.success();
}
TEST(ArchiveRetry, BusyProbeSuccessRestoresAdmission) {
    Retry registry; auto lease = registry.acquire({"127.0.0.1", 12345}, "inc");
    using Clock = std::chrono::steady_clock;
    auto busy = lease.enter(Clock::now() + std::chrono::seconds(1), {}); busy.busy();
    auto probe = lease.enter(Clock::now() + std::chrono::seconds(1), {}); probe.success();
    EXPECT_NO_THROW(lease.enter(Clock::now() + std::chrono::seconds(1), {}).success());
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
