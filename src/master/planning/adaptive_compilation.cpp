#include <algorithm>
#include "cspark/master/adaptive_compilation.hpp"
#include <stdexcept>

namespace cspark {
void validate_adaptive_shuffle_read_policy(const ExecutionPlan &plan,
        const AdaptiveShuffleReadPolicy &policy) {
    const auto require = [](bool value, const char *message) {
        if (!value) throw std::invalid_argument(std::string("adaptive read policy: ") + message);
    };
    require(policy.advisory_bytes > 0 && policy.minimum_bytes > 0,
        "query size configuration is incomplete");
    require(bool(policy.definition), "original execution definition evidence is unavailable");
    require(execution_plan_matches_validation(plan, policy.definition),
        "original execution definition differs from compile permissions");
    std::set<uint32_t> found;
    for (const auto &stage : plan.stages) {
        const auto permitted = policy.groups.find(stage.id);
        if (permitted == policy.groups.end()) {
            require(stage.shuffle_reads.empty(), "Stage has an undeclared adaptive read domain");
            continue;
        }
        require(!permitted->second.empty() && found.insert(stage.id).second &&
            permitted->second == stage.shuffle_reads,
            "Stage read domain differs from compile permissions");
        // The matching mandatory definition proof has already checked these
        // exact groups against their computation and complete input domains.
        for (const auto &read : permitted->second) {
            // First consumer is an ordinary one-input final aggregate. The
            // compiler additionally proves its actual Exchange origin; this
            // generic owner verifies only the resulting frozen read contract.
            require(read.id > 0 && read.revision == 0 && read.inputs.size() == 1 &&
                read.buckets > 1 && read.tasks.size() == read.buckets &&
                read.boundaries.size() == read.tasks.size() + 1,
                "unsupported original adaptive read domain");
            for (size_t i = 0; i < read.boundaries.size(); ++i)
                require(read.boundaries[i] == i, "original adaptive read domain is already coalesced");
        }
    }
    require(found.size() == policy.groups.size(), "compile permissions name an unknown Stage");
}
std::shared_ptr<const AdaptivePhysicalPlan> prepare_adaptive_physical_plan(
    const physical::LoweringResult &lowered,
    const std::map<physical::NodeId, physical::FragmentRequest> &requests,
    AdaptiveCompilationCallbacks callbacks) {
    auto context = std::make_shared<AdaptivePhysicalPlan>();
    context->select_equi_join = std::move(callbacks.select_equi_join);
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
