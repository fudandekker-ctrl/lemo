#include "lemo/cli/native_source_aqe_observer.hpp"
#include <type_traits>
namespace lemo { class NetworkCoordinator; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NetworkCoordinator>::value, "source observer API cannot expose Master runtime");
int main() {
    auto volatile factory = &lemo::make_native_source_shuffle_query_stage_observer;
    auto volatile create = &lemo::NativeSourceShuffleStageRegistry::create;
    auto volatile attach = &lemo::NativeSourceShuffleStageRegistry::attach;
    auto volatile abort = &lemo::NativeSourceShuffleStageRegistry::abort_before_observer;
    return factory && create && attach && abort ? 0 : 1;
}
