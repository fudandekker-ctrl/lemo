#include "lemo/cli/metadata_execution.hpp"
#include <type_traits>
namespace lemo { class NetworkCoordinator; class ClusterQueryService; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativePlanningRuntime>::value && !Complete<lemo::NetworkCoordinator>::value &&
    !Complete<lemo::ClusterQueryService>::value, "write API keeps runtime/planner implementations private");
int main() {
    auto volatile recover = &lemo::recover_metadata_output;
    auto volatile prepare = &lemo::prepare_managed_iceberg_target;
    auto volatile handoff = &lemo::make_cluster_metadata_write;
    return recover && prepare && handoff ? 0 : 1;
}
