#include "gtest_runner.hpp"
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

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
