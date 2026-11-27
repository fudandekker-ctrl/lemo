#include "lemo/cli/native_read_application.hpp"
#include "lemo/cli/native_read_planning.hpp"
namespace lemo {
std::shared_ptr<NativeReadPlanningApplication> make_native_read_application(
        const std::shared_ptr<NativePlanningRuntime> &runtime) {
    auto context = NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    return std::make_shared<NativeReadPlanningApplication>(runtime, context);
}
} // namespace lemo
