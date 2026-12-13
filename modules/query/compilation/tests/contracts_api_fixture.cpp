#include "gtest_runner.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/compilation/adaptive_observer.hpp"
#include "lemo/compilation/adaptive_options.hpp"
#include <type_traits>
namespace lemo { class AdaptivePlanState; class MaterializationState; class OutputTracker; class ValidatedAdaptivePlan; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::Materialization>::value && !Complete<lemo::MaterializationState>::value &&
    !Complete<lemo::AdaptivePlanState>::value && !Complete<lemo::OutputTracker>::value &&
    !Complete<lemo::ValidatedAdaptivePlan>::value, "shared contracts cannot issue runtime evidence or expose caches");
static_assert(std::is_copy_constructible_v<lemo::AdaptivePlanRevision> &&
    std::is_copy_constructible_v<lemo::SourceAdaptiveRevision>, "revision contracts remain copyable values");
static int run_contract_scenario() {
    auto volatile check = &lemo::validate_adaptive_shuffle_read_policy;
    lemo::AdaptiveOptimizationOptions options;
    lemo::set_adaptive_rule(options, "coalesce", false);
    return check && !options.coalesce ? 0 : 1;
}

TEST(ModuleContracts, compilation_contracts_api) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
