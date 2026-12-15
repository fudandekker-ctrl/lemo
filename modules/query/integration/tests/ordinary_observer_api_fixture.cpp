#include "lemo/cli/native_aqe_observer.hpp"
#include <type_traits>
namespace lemo { class NativeSourceShuffleStageRegistry; class NetworkCoordinator; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeSourceShuffleStageRegistry>::value && !Complete<lemo::NetworkCoordinator>::value,
    "ordinary observer API cannot expose source registry or Master runtime");
int main() {
    using Factory = lemo::NativeMaterializationObserverFactory (*)(std::vector<lemo::NativeShuffleQueryStageBinding>,
        lemo::execution::PlanningDispatcher, const lemo::PlanningRequestContext *);
    auto volatile factory = static_cast<Factory>(&lemo::make_native_shuffle_query_stage_observer);
    return factory ? 0 : 1;
}
