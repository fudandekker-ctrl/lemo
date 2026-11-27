#include "../src/rdd_graph/input_analysis.hpp"
#include <type_traits>
namespace lemo { class NetworkCoordinator; class NativeJobExecution; class NativeAggregateStateBinding; struct NativeJobShuffleCapture; struct NativeJobBroadcastCapture; }
namespace lemo::native_rdd_execution_detail { struct ComputationDescription; struct Encoding; struct ColumnFacts; class ColumnSemantics; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NetworkCoordinator>::value && !Complete<lemo::NativeJobExecution>::value,
    "compile-local collaborators cannot import runtime owners");
static_assert(!Complete<lemo::NativeBatchPlanningRDD>::value &&
    !Complete<lemo::NativeAggregateStateBinding>::value &&
    !Complete<lemo::NativeJobShuffleCapture>::value && !Complete<lemo::NativeJobBroadcastCapture>::value &&
    !Complete<lemo::native_rdd_execution_detail::ComputationDescription>::value &&
    !Complete<lemo::native_rdd_execution_detail::Encoding>::value &&
    !Complete<lemo::native_rdd_execution_detail::ColumnFacts>::value &&
    !Complete<lemo::native_rdd_execution_detail::ColumnSemantics>::value,
    "input facts cannot import computation/column/attachment records");
int main() {
    auto volatile entry = &lemo::native_rdd_execution_detail::analyze_inputs;
    return entry ? 0 : 1;
}
