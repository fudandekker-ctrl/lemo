#include "gtest_runner.hpp"
#include "../src/replication_cost.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include <type_traits>
namespace lemo { class OutputTracker; class MaterializationState; class AdaptivePlanState; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::OutputTracker>::value && !Complete<lemo::MaterializationState>::value &&
    !Complete<lemo::AdaptivePlanState>::value, "candidate API cannot expose live owners");
static int run_contract_scenario() {
    auto volatile select = &lemo::select_adaptive_plan;
    auto volatile physical = &lemo::replan_physical_stage;
    auto volatile coalesce = &lemo::coalesce_shuffle_reads;
    auto volatile boundaries = &lemo::coalesce_shuffle_reads_to_boundaries;
    auto volatile replay = &lemo::replay_source_shuffle_read_boundaries;
    // Original native sizing contracts: empty inputs and minimum-size neighbors.
    const bool sizing = lemo::coalesce_shuffle_boundaries({}, 100, 0).empty() &&
        lemo::coalesce_shuffle_boundaries({64,1,64},64,2) == std::vector<uint32_t>({0,1,3}) &&
        lemo::coalesce_group_parallelism({0,0},4) == std::vector<uint32_t>({4,4}) &&
        lemo::coalesce_shuffle_targets({100},64,1,2) == std::vector<uint64_t>({50});
    return select && physical && coalesce && boundaries && replay && sizing ? 0 : 1;
}

TEST(ModuleContracts, native_adaptive_api) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

namespace {
using lemo::adaptive_detail::replication_cost;
using lemo::adaptive_detail::split_replication_cost;

TEST(ReplicationBudget, BroadcastChargesEveryProbeIncludingTheFirst) {
    const auto budget = lemo::AdaptiveOptimizationOptions{}.replication_bytes;
    ASSERT_EQ(budget, 256ULL << 20);
    const auto cost = replication_cost(0, 1ULL << 20, 256);
    EXPECT_EQ(cost.bytes, budget);
    EXPECT_TRUE(cost.fits(budget));
    EXPECT_FALSE(cost.fits(budget - 1));
    EXPECT_FALSE(replication_cost(0, 1ULL << 20, 257).fits(budget));
}

TEST(ReplicationBudget, SplitCountsOppositeGroupsAndAccumulatesAcrossBuckets) {
    // 2 x 3 pairs reread the 7-byte side twice and the 11-byte side once.
    const auto first = split_replication_cost(0, 7, 11, 2, 3);
    ASSERT_EQ(first.bytes, 25u);
    const auto next = split_replication_cost(*first.bytes, 5, 13, 1, 3);
    EXPECT_EQ(next.bytes, 35u);
    EXPECT_TRUE(next.fits(35));
    EXPECT_FALSE(next.fits(34));
    EXPECT_TRUE(split_replication_cost(0, 5, 13, 1, 3).fits(34));
}

TEST(ReplicationBudget, ZeroBudgetAllowsOnlyZeroExtraBytes) {
    EXPECT_TRUE(split_replication_cost(0, 11, 15, 1, 1).fits(0));
    EXPECT_TRUE(split_replication_cost(0, 0, 15, 1, 3).fits(0));
    EXPECT_FALSE(split_replication_cost(0, 1, 15, 1, 3).fits(0));
    EXPECT_TRUE(replication_cost(0, 0, 3).fits(0));
}

TEST(ReplicationBudget, OverflowDeclinesWithoutThrowingOrReportingWrappedCost) {
    EXPECT_TRUE(split_replication_cost(1, UINT64_MAX - 2, 1, 2, 2).fits(UINT64_MAX));
    for (const auto &cost : {replication_cost(0, UINT64_MAX, 2),
                             split_replication_cost(0, UINT64_MAX, 1, 2, 2),
                             split_replication_cost(1, UINT64_MAX, 0, 1, 2)}) {
        EXPECT_FALSE(cost.bytes.has_value());
        EXPECT_FALSE(cost.fits(UINT64_MAX));
    }
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
