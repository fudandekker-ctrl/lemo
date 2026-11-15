#include <algorithm>
#include "cspark/master/adaptive_compilation.hpp"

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
        const auto checked = checked_stage_computation(stage,0);
        const auto &region = checked->region();
        const auto &leaf = region ? region->nodes.front().fragment : *stage.native_fragment;
        if (leaf.format_version == 53 && leaf.partition_pairs && leaf.partitioning.broadcast) {
            const auto roles = *leaf.partitioning.broadcast;
            std::array<uint32_t,2> ports{roles.probe_port, roles.build_port};
            bool eligible = !region || (region->nodes.front().inputs.size() == 2 &&
                region->outputs.size() <= 1);
            if (region && eligible) {
                for (auto &port : ports) {
                    const auto &bindings = region->nodes.front().inputs;
                    const auto found = std::find_if(bindings.begin(), bindings.end(),
                        [&](const auto &input) { return input.port == port; });
                    if (found == bindings.end() || !found->external || found->node || found->read_group) {
                        eligible = false;
                        break;
                    }
                    port = found->external;
                }
                for (size_t i = 1; i < region->nodes.size(); ++i) {
                    const auto &node = region->nodes[i];
                    eligible &= node.fragment.partitioning.scope == NativePartitionScope::RowLocal &&
                        node.inputs.size() == 1 && node.inputs.front().node == i &&
                        !node.inputs.front().external;
                }
            }
            if (eligible)
                context->regions.emplace(stage.id, AdaptivePhysicalRegion{
                    {}, *stage.native_fragment, {}, false, ports});
            continue;
        }
        auto capability = callbacks.inspect(checked);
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
        if (it->second.cartesian_ports) { ++it; continue; }
        const auto encoded = context->encode(*it->second.request);
        if (!same_native_task_fragment(encoded.fragment, it->second.original))
            it = context->regions.erase(it);
        else ++it;
    }
    return context;
}
} // namespace cspark
