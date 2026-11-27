#include "lemo/catalog/metadata_model.hpp"
#include <sstream>
#include <type_traits>
namespace lemo { class MetadataClient; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::MetadataClient>::value, "Metadata values must not expose the RPC client");
int main() {
    const auto table = lemo::resolve_metadata_table("sales.orders");
    std::stringstream encoded;
    lemo::metadata_table(encoded, table);
    const auto restored = lemo::metadata_table(encoded);
    return restored.catalog != "local" || restored.ns != "sales" || restored.name != "orders";
}
