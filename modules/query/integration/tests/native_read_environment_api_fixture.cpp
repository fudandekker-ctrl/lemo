#include "lemo/cli/native_read_application.hpp"
#include <type_traits>
namespace lemo {
class NativeSparkContext;
class NativeReadSession;
struct NativeReadPlanningRoots;
struct NativeReadPlanningConfiguration;
struct NativeReadSessionOptions;
class NativeResultPlanBinding;
}
namespace lemo::execution { class PlanningHeapHost; class SparkPlan; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativePlanningRuntime>::value && !Complete<lemo::NativeReadPlanningApplication>::value &&
    !Complete<lemo::NativeSparkContext>::value && !Complete<lemo::NativeReadSession>::value &&
    !Complete<lemo::NativeReadPlanningRoots>::value && !Complete<lemo::NativeReadPlanningConfiguration>::value &&
    !Complete<lemo::NativeReadSessionOptions>::value && !Complete<lemo::NativeResultPlanBinding>::value &&
    !Complete<lemo::execution::PlanningHeapHost>::value && !Complete<lemo::execution::SparkPlan>::value,
    "product creation must not expose planning/session/owner implementations");
static_assert(std::is_same_v<decltype(&lemo::make_native_read_application),
    std::shared_ptr<lemo::NativeReadPlanningApplication> (*)(const std::shared_ptr<lemo::NativePlanningRuntime> &)>,
    "the runtime and returned application stay opaque at product creation");
int main() {
    auto volatile create = &lemo::make_native_read_application;
    std::shared_ptr<lemo::NativeReadPlanningApplication> empty;
    return create && !empty ? 0 : 1;
}
