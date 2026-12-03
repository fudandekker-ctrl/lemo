#pragma once
#include <memory>
namespace lemo {
class NativePlanningRuntime;
class NativeReadPlanningApplication;
// Product-owned runtime/context, with a separate planning heap per compilation.
// No Session configuration, planning graph or collaborator roots cross this API.
std::shared_ptr<NativeReadPlanningApplication> make_native_read_application(
    const std::shared_ptr<NativePlanningRuntime> &runtime);
} // namespace lemo
