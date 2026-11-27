#include "../src/rdd_graph/records.hpp"
#include <type_traits>
namespace lemo { class NetworkCoordinator; class NativeJobExecution; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NetworkCoordinator>::value && !Complete<lemo::NativeJobExecution>::value,
    "compile-local collaborators cannot import runtime owners");
int main() {
    auto volatile entry = &lemo::native_rdd_execution_detail::ReadDomainBinder::attach_exchange;
    auto volatile proof_reader = &lemo::NativeResultPlanBinding::matches;
    return entry && proof_reader ? 0 : 1;
}
