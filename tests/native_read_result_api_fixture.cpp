#include "lemo/cli/native_read_result.hpp"
#include <type_traits>
#include <utility>

namespace lemo { class NativeResultPlanBinding; struct NativeRDDExecution; }
namespace lemo::native_rdd_execution_detail { struct InputAnalysis; struct ComputationDescription; class ReadDomainBinder; struct ColumnFacts; class ColumnSemantics; }
namespace lemo::execution { class SparkPlan; class PlanningRDD; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
template<class T, class = void> struct HasPlanBinding : std::false_type {};
template<class T> struct HasPlanBinding<T, std::void_t<decltype(std::declval<T>().result_plan)>> : std::true_type {};
static_assert(!Complete<lemo::native_rdd_execution_detail::InputAnalysis>::value &&
    !Complete<lemo::native_rdd_execution_detail::ComputationDescription>::value &&
    !Complete<lemo::native_rdd_execution_detail::ReadDomainBinder>::value &&
    !Complete<lemo::native_rdd_execution_detail::ColumnFacts>::value &&
    !Complete<lemo::native_rdd_execution_detail::ColumnSemantics>::value,
    "public results cannot expose private graph compilation records");
static_assert(!Complete<lemo::NativeResultPlanBinding>::value, "result header must not expose lowering proofs");
static_assert(!Complete<lemo::NativeRDDExecution>::value, "result header must not expose lowering products");
static_assert(!Complete<lemo::execution::SparkPlan>::value, "result header must not expose physical planning trees");
static_assert(!Complete<lemo::execution::PlanningRDD>::value, "result header must not expose planning RDDs");
static_assert(!HasPlanBinding<lemo::NativeReadCompilationResult>::value, "public results must not carry plan binding APIs");
static_assert(std::is_copy_constructible_v<lemo::NativeReadCompilationResult> &&
    std::is_move_constructible_v<lemo::NativeReadCompilationResult>, "compilation result remains a copyable value");
int main() { return sizeof(lemo::NativeReadCompilationResult) > 0 ? 0 : 1; }
