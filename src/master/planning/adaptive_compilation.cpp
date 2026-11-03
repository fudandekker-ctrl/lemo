#include "cspark/master/adaptive_compilation.hpp"
#include "cspark/common/planning_trace.hpp"

namespace cspark {
std::shared_ptr<const AdaptivePhysicalPlan> prepare_adaptive_physical_plan(
    std::shared_ptr<const physical::PreparedPhysicalPlan> prepared,
    const physical::LoweringResult &lowered,
    const std::map<physical::NodeId, physical::FragmentRequest> &requests,
    AdaptiveCompilationCallbacks callbacks) {
    auto context = std::make_shared<AdaptivePhysicalPlan>();
    context->prepared = std::move(prepared);
    context->select_broadcast = std::move(callbacks.select_broadcast);
    std::map<physical::NodeId, physical::NativeFragmentFactory> encoders;
    for (const auto &stage : lowered.execution.stages) {
        if (!stage.native_fragment || !stage.native_variants.empty()) continue;
        auto capability = callbacks.inspect(*stage.native_fragment);
        if (!capability) continue;
        const physical::FragmentRequest *request = nullptr;
        for (const auto &trace : lowered.traces) {
            if (trace.stage != stage.id || !requests.count(trace.node) ||
                (capability->computation && trace.computation != *capability->computation)) continue;
            const auto &candidate = requests.at(trace.node);
            if (candidate.kind == physical::PhysicalNodeKind::HashPartitionedJoin) {
                if (request) { request = nullptr; break; }
                request = &candidate;
            }
        }
        if (!request) continue;
        context->regions.emplace(stage.id, AdaptivePhysicalRegion{
            *request, *stage.native_fragment, capability->keys, capability->ordinary_join});
        if (capability->computation)
            encoders.emplace(request->node.id, std::move(capability->encode));
    }
    context->encode = [fallback = std::move(callbacks.encode), encoders = std::move(encoders)](
        const physical::FragmentRequest &request) {
        const auto found = encoders.find(request.node.id);
        return found == encoders.end() ? fallback(request) : found->second(request);
    };
    for (auto it = context->regions.begin(); it != context->regions.end();) {
        PlanningTraceScope check_trace("planning.aqe_template_check");
        const auto encoded = context->encode(it->second.request);
        if (!same_native_task_fragment(encoded.fragment, it->second.original))
            it = context->regions.erase(it);
        else ++it;
    }
    return context;
}
} // namespace cspark
