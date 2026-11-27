#include "lemo/catalog/catalog_client.hpp"
#include <type_traits>
namespace lemo { class CatalogStore; class CatalogRpcService; class NetworkServer; class NetworkClient; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::CatalogStore>::value && !Complete<lemo::CatalogRpcService>::value &&
    !Complete<lemo::NetworkServer>::value && !Complete<lemo::NetworkClient>::value,
    "catalog client must hide its transport and server implementation");
int main() {
    auto volatile commit = &lemo::CatalogClient::commit;
    auto volatile load = &lemo::CatalogClient::load;
    lemo::CatalogClient client({"127.0.0.1", 1}); // Construction performs no RPC.
    return commit && load ? 0 : 1;
}
