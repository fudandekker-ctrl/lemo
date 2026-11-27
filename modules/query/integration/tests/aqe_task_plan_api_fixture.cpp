#include "lemo/cli/native_aqe_task_plan.hpp"
#include <type_traits>
namespace lemo { class NativeSourceShuffleStageRegistry; class NetworkCoordinator; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeSourceShuffleStageRegistry>::value && !Complete<lemo::NetworkCoordinator>::value,
    "Task normalization cannot expose observer or runtime owners");
int main() {
    auto volatile normalize = &lemo::native_adaptive_task_plan;
    return normalize ? 0 : 1;
}
