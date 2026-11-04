#include "cspark/master/adaptive_compilation.hpp"
#include <stdexcept>

void adaptive_compilation_contract() {
    using namespace cspark;
    namespace p = cspark::physical;
    auto check = [](bool ok, const char *message) {
        if (!ok) throw std::runtime_error(message);
    };
    // This fixture tests provenance admission with owned values. Native byte
    // validity and actual re-encoding are exercised by the pipeline/AQE tests.
    p::LoweringResult lowered;
    PlanStage stage;
    stage.id = 7;
    stage.native_fragment = NativeTaskFragment{};
    stage.native_fragment->engine_version="v2.0.0";
    stage.native_fragment->build_id=native_fragment_build_id;
    stage.native_fragment->payload = "original";
    stage.native_fragment->output_schema={{1,"v",{},true}};
    lowered.execution.stages.push_back(stage);
    p::FragmentRequest request;
    request.node.id = p::NodeId(3);
    request.kind = p::PhysicalNodeKind::HashPartitionedJoin;
    std::map<p::NodeId, p::FragmentRequest> requests{{request.node.id, request}};
    p::PhysicalStageTrace trace;
    trace.stage = 7; trace.node = request.node.id; trace.computation = 11;
    lowered.traces.push_back(trace);
    size_t encodes = 0;
    bool changed = false;
    AdaptiveCompilationCallbacks callbacks;
    callbacks.encode = [](const auto &) -> p::EncodedPhysicalFragment {
        throw std::runtime_error("eligible region used fallback encoder");
    };
    callbacks.inspect = [&](const std::shared_ptr<const TaskComputationBase> &checked) {
        const auto &original=checked->fragment();
        p::AdaptiveFragmentTemplate capability;
        capability.computation = 11;
        capability.keys = {{2, 0}, {5, 0}};
        capability.ordinary_join = true;
        capability.encode = [&, original](const auto &) {
            ++encodes;
            auto encoded = original;
            if (changed) encoded.payload = "changed";
            return p::EncodedPhysicalFragment{encoded, {}};
        };
        return std::optional<p::AdaptiveFragmentTemplate>(std::move(capability));
    };
    auto compile = [&] {
        return prepare_adaptive_physical_plan({}, lowered, requests, callbacks);
    };
    const auto accepted = compile();
    check(accepted->regions.size() == 1 && encodes == 1,
          "matching provenance did not admit checked native capability");
    check(accepted->regions.at(7).keys == std::vector<NativeHashKey>({{2, 0}, {5, 0}}),
          "master changed bridge-owned external key bindings");
    check(accepted->regions.at(7).ordinary_join, "master lost skew eligibility");
    lowered.traces[0].computation = 12;
    check(compile()->regions.empty() && encodes == 1,
          "unrelated computation admitted or encoded a template");
    lowered.traces[0].computation = 11;
    lowered.traces.push_back(trace);
    check(compile()->regions.empty() && encodes == 1,
          "ambiguous lowering provenance admitted a template");
    lowered.traces.pop_back();
    changed = true;
    check(compile()->regions.empty(), "changed re-encoding admitted a template");
    changed = false;
    lowered.execution.stages[0].native_variants.push_back(*stage.native_fragment);
    check(compile()->regions.empty(), "stage with existing variants admitted a template");
}
