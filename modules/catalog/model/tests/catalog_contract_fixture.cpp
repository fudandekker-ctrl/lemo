#include "lemo/catalog/catalog_model.hpp"
#include <type_traits>
namespace lemo { class CatalogClient; class CatalogStore; class CatalogRpcService; class NetworkServer; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::CatalogClient>::value && !Complete<lemo::CatalogStore>::value &&
    !Complete<lemo::CatalogRpcService>::value && !Complete<lemo::NetworkServer>::value,
    "legacy catalog values must not expose store or RPC roles");
static_assert(std::is_copy_constructible_v<lemo::CatalogSnapshot> &&
    std::is_base_of_v<lemo::CatalogConflict, lemo::CatalogRevisionConflict>,
    "catalog snapshots and conflict identity remain unchanged");
int main() { return sizeof(lemo::CatalogCommit) > 0 ? 0 : 1; }
