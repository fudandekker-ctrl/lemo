#include "lemo/compilation/physical.hpp"
#include <type_traits>
namespace lemo {
class AdaptivePlanState;
class MaterializationState;
class NetworkCoordinator;
class OutputTracker;
struct CompiledQuery;
}
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::AdaptivePlanState>::value && !Complete<lemo::MaterializationState>::value &&
    !Complete<lemo::NetworkCoordinator>::value && !Complete<lemo::OutputTracker>::value &&
    !Complete<lemo::CompiledQuery>::value, "static compiler API must not expose runtime owners");
static_assert(!Complete<lemo::AdaptiveMaterializationObserver>::value,
    "compiler templates retain an opaque observer factory, not the runtime observer interface");
int main() {
    // Taking every stage entry address requires real compiler symbols at link
    // time without creating a query, calling an encoder or dispatching a Task.
    auto volatile prepare = &lemo::physical::prepare_physical_plan;
    auto volatile partitions = &lemo::physical::lower_physical_partitions;
    auto volatile stages = &lemo::physical::lower_physical_stages;
    auto volatile regions = &lemo::physical::compilation::lower_execution_regions;
    auto volatile adaptive = &lemo::prepare_adaptive_physical_plan;
    auto volatile output = &lemo::plan_table_output;
    lemo::AdaptivePhysicalPlan retained_template;
    return prepare && partitions && stages && regions && adaptive && output &&
        !retained_template.materialization_observer ? 0 : 1;
}
