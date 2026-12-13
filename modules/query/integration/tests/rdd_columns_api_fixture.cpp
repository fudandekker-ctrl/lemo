#include "gtest_runner.hpp"
#include "../src/rdd_graph/column_binding.hpp"
#include "../src/rdd_graph/column_facts.hpp"
#include <type_traits>
namespace lemo { struct NativeJobShuffleCapture; struct NativeJobBroadcastCapture; class NetworkCoordinator; }
namespace lemo::native_rdd_execution_detail { struct InputAnalysis; struct ComputationDescription; class ReadDomainBinder; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeJobShuffleCapture>::value && !Complete<lemo::NativeJobBroadcastCapture>::value &&
    !Complete<lemo::NetworkCoordinator>::value &&
    !Complete<lemo::native_rdd_execution_detail::InputAnalysis>::value &&
    !Complete<lemo::native_rdd_execution_detail::ComputationDescription>::value &&
    !Complete<lemo::native_rdd_execution_detail::ReadDomainBinder>::value,
    "column semantics cannot import graph records or execution attachments");
static int run_contract_scenario() {
    using namespace lemo::native_rdd_execution_detail;
    auto volatile collect = &collect_column_facts;
    auto volatile project = &projected_references;
    if (!collect || !project) return 1;
    ColumnFacts facts;
    ColumnSemantics semantics(facts);
    p::PhysicalColumn source{p::ValueId(7), "source", duckdb::LogicalType::BIGINT, false, p::ValueRole::Business, {}};
    auto exact = source; exact.value = p::ValueId(0); exact.name = "output";
    if (!semantics.inherit(exact, &source, false) || exact.value != source.value || exact.name != source.name) return 2;
    auto grouping = source; grouping.value = p::ValueId(0); grouping.name = "grouping"; grouping.nullable = true;
    if (semantics.inherit(grouping, &source, false) || grouping.value != p::ValueId(0)) return 3;
    if (!semantics.inherit(grouping, &source, true) || grouping.value != source.value ||
            !grouping.nullable || grouping.name != "grouping") return 4;
    auto fresh = source; fresh.value = p::ValueId(0);
    if (semantics.inherit(fresh, nullptr, false) || fresh.value != p::ValueId(0)) return 5;
    auto different = source; different.value = p::ValueId(0); different.nullable = true;
    if (semantics.inherit(different, &source, false) || different.value != p::ValueId(0)) return 6;
    return 0;
}

TEST(ModuleContracts, rdd_columns_api) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
