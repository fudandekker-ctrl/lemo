#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include <type_traits>
namespace lemo { class NativePlanningRuntime; class NetworkCoordinator; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativePlanningRuntime>::value && !Complete<lemo::NetworkCoordinator>::value,
    "read adapters cannot expose full planner or Coordinator");
int main() {
    auto volatile resolve = &lemo::FixedSourceResolver::operator();
    auto volatile projection = &lemo::projection_pruning;
    auto volatile domains = &lemo::scan_partition_domains;
    auto volatile create = &lemo::MetadataReadManager::create;
    auto volatile stop = &lemo::MetadataReadManager::stop;
    return resolve && projection && domains && create && stop ? 0 : 1;
}
