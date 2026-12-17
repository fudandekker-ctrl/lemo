#include "../src/rdd_graph/read_domains.hpp"
#include <type_traits>
namespace lemo { class NetworkCoordinator; class NativeJobExecution; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NetworkCoordinator>::value && !Complete<lemo::NativeJobExecution>::value,
    "compile-local collaborators cannot import runtime owners");
namespace lemo::native_rdd_execution_detail { struct ColumnFacts; }
static_assert(!Complete<lemo::native_rdd_execution_detail::InputAnalysis>::value &&
    !Complete<lemo::native_rdd_execution_detail::ComputationDescription>::value &&
    !Complete<lemo::native_rdd_execution_detail::ColumnFacts>::value,
    "read-domain operations borrow private records through forward declarations");
int main() {
    auto volatile entry = &lemo::native_rdd_execution_detail::ReadDomainBinder::bind_shuffle_read;
    return entry ? 0 : 1;
}
