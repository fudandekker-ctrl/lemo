#include "lemo/compilation/adaptive_compilation.hpp"
#include <stdexcept>

namespace {
void adaptive_shuffle_read_policy_contract() {
    using namespace lemo;
    const auto check = [](bool value, const char *message) {
        if (!value) throw std::runtime_error(message);
    };
    const auto rejects = [](const auto &action) {
        try { action(); } catch (const std::invalid_argument &) { return; }
        throw std::runtime_error("adaptive read policy admitted a mismatched permission");
    };
    const StorageSchema schema{{1,"v",{StorageTypeId::BigInt},true}};
    NativeTaskFragment fragment;
    fragment.format_version = 2;
    fragment.engine_version = "v2.0.0";
    fragment.build_id = native_fragment_build_id;
    fragment.payload = "opaque metadata-only policy fixture; never executed";
    fragment.sources = {{1,"policy-input",schema}};
    fragment.output_schema = schema;
    fragment.partitioning.scope = NativePartitionScope::RowLocal;
    PlanStage source; source.id = 3; source.native_fragment = fragment;
    source.exchanges = {{11,0,ExchangeKind::Hash,2,1}};
    PlanTask map; map.id = 7;
    map.inputs = {{"file:///policy-source.parquet",{}}};
    map.input_ports = {{1,{0},PartitionReadKind::Source,0}};
    map.output_ports = {{0,OutputLayout::Hash,2,0,1}};
    source.tasks = {map};
    PlanStage sink; sink.id = 9; sink.native_fragment = fragment;
    for (uint32_t bucket = 0; bucket < 2; ++bucket) {
        PlanTask reduce; reduce.id = bucket;
        PlanInput input; input.producer = ProducerPartition{3,7,bucket,0};
        input.shuffle = SharedShuffleRead{0,1,bucket+1};
        reduce.inputs = {input};
        reduce.input_ports = {{1,{0},PartitionReadKind::Shuffle,11}};
        reduce.output_ports = {{0,OutputLayout::Single,1,0,0}};
        sink.tasks.push_back(std::move(reduce));
    }
    ExecutionPlan plan;
    plan.partition_count = 2; plan.stages = {source,sink}; plan.result_stage = 9;
    plan.stages.back().shuffle_reads = analyze_physical_shuffle_reads(plan,plan.stages.back()).groups;
    check(plan.stages.back().shuffle_reads.size() == 1, "policy fixture lost its actual Hash read group");
    AdaptiveShuffleReadPolicy policy;
    policy.enabled = true; policy.coalesce = true; policy.parallelism_first = true;
    policy.advisory_bytes = 64ULL*1024*1024; policy.minimum_bytes = 1024*1024;
    policy.groups.emplace(9,plan.stages.back().shuffle_reads);
    PlanValidationReuse reuse;
    validate_plan_reusing(plan,{},policy.definition,reuse);
    check(execution_plan_matches_validation(plan,policy.definition) &&
        execution_plan_matches_validation(ExecutionPlan(plan),policy.definition),
        "original definition evidence did not match an independent owned copy");
    validate_adaptive_shuffle_read_policy(plan,policy);
    auto off = policy; off.enabled = false; off.coalesce = false;
    validate_adaptive_shuffle_read_policy(plan,off);
    auto minimum = policy; minimum.minimum_bytes = minimum.advisory_bytes + 1;
    validate_adaptive_shuffle_read_policy(plan,minimum);
    auto changed = plan; changed.strategy_reason = "foreign header";
    check(!execution_plan_matches_validation(changed,policy.definition), "definition evidence ignored a header change");
    changed = plan; changed.stages.front().tasks.front().inputs.front().uri = "file:///foreign-source.parquet";
    check(!execution_plan_matches_validation(changed,policy.definition), "definition evidence ignored a source change");
    rejects([&] { validate_adaptive_shuffle_read_policy(changed,policy); });
    changed = plan; changed.stages.back().native_fragment->payload += " changed";
    check(!execution_plan_matches_validation(changed,policy.definition), "definition evidence ignored changed computation bytes");
    changed = plan; changed.stages.back().tasks.front().inputs.front().shuffle->map_end = 2;
    check(!execution_plan_matches_validation(changed,policy.definition), "definition evidence ignored a shared read change");
    changed = plan; changed.stages.pop_back();
    check(!execution_plan_matches_validation(changed,policy.definition), "definition evidence ignored a missing Stage");
    changed = plan; changed.stages.push_back(changed.stages.front()); changed.stages.back().id = 23;
    check(!execution_plan_matches_validation(changed,policy.definition), "definition evidence ignored an extra Stage");
    changed = plan; changed.stages.back() = changed.stages.front();
    check(!execution_plan_matches_validation(changed,policy.definition), "duplicate Stage IDs matched independent original Stages");
    check(!execution_plan_matches_validation(plan,{}), "missing evidence matched an execution definition");
    auto bad = off; bad.groups.at(9).front().inputs.front().exchange = 77;
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    bad = off; bad.groups.clear();
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    bad = off; bad.groups.emplace(100,policy.groups.at(9));
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    bad = off; bad.groups.at(9).front().boundaries[1] = 2;
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    bad = off; bad.definition.reset();
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    bad = off; bad.advisory_bytes = 0;
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    const auto rejects_source_domain = [&](const AdaptiveShuffleReadPolicy &candidate, const char *message) {
        try { validate_adaptive_shuffle_read_policy(plan,candidate); }
        catch (const std::invalid_argument &error) {
            check(std::string(error.what()).find(message) != std::string::npos,
                "source-only permission rejected for an unrelated reason");
            return;
        }
        throw std::runtime_error("invalid source-only read permission accepted");
    };
    bad = off; bad.source_groups.emplace(9,policy.groups.at(9));
    rejects_source_domain(bad,"invalid source-only read domain");
    bad = off; bad.source_groups = bad.groups; bad.groups.clear();
    rejects_source_domain(bad,"unsupported original adaptive read domain");
    bad = off; bad.minimum_bytes = 0;
    rejects([&] { validate_adaptive_shuffle_read_policy(plan,bad); });
    // Absence of a declared read group remains a valid conservative plan,
    // even when the independent analyzer can derive a candidate read domain.
    auto conservative = plan; conservative.stages.back().shuffle_reads.clear();
    auto static_policy = off; static_policy.groups.clear();
    validate_plan_reusing(conservative,{},static_policy.definition,reuse);
    validate_adaptive_shuffle_read_policy(conservative,static_policy);
}
}

void adaptive_compilation_contract() {
    adaptive_shuffle_read_policy_contract();
    using namespace lemo;
    namespace p = lemo::physical;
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
        return prepare_adaptive_physical_plan(lowered, requests, callbacks);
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

    // Checked format53 metadata, without executing opaque computation bytes.
    auto cartesian = *stage.native_fragment;
    cartesian.format_version = 53;
    cartesian.partition_pairs = true;
    cartesian.sources = {{2,"probe",cartesian.output_schema},{5,"build",cartesian.output_schema}};
    cartesian.partitioning.scope = NativePartitionScope::PartitionedNestedLoopJoin;
    cartesian.partitioning.broadcast = NativeBroadcastJoin{5,2};
    p::LoweringResult pairs;
    PlanStage pair_stage; pair_stage.id = 19; pair_stage.native_fragment = cartesian;
    pairs.execution.stages.push_back(pair_stage);
    AdaptiveCompilationCallbacks no_binding;
    no_binding.inspect = [](const auto &) -> std::optional<p::AdaptiveFragmentTemplate> {
        throw std::runtime_error("Cartesian admission must not request a Hash template");
    };
    no_binding.encode = [](const auto &) -> p::EncodedPhysicalFragment {
        throw std::runtime_error("Cartesian admission must not re-encode a Hash template");
    };
    auto pair_context = prepare_adaptive_physical_plan(pairs,{},no_binding);
    check(pair_context->regions.size()==1 && pair_context->regions.at(19).cartesian_ports &&
        *pair_context->regions.at(19).cartesian_ports==std::array<uint32_t,2>{2,5},
        "Cartesian admission lost probe/build port order or required unrelated lowering trace");
    check(!pair_context->regions.at(19).request && !pair_context->regions.at(19).ordinary_join &&
        same_native_task_fragment(pair_context->regions.at(19).original,cartesian),
        "Cartesian admission manufactured Hash provenance or changed native metadata");
    NativeTaskRegion region;
    NativeExecutionRegionNode head;
    head.identity = 11; head.fragment = cartesian;
    head.inputs = {{2,0,11},{5,0,13}};
    region.nodes.push_back(head);
    auto tail_fragment = *stage.native_fragment;
    tail_fragment.format_version = 2;
    tail_fragment.sources = {{1,"tail",cartesian.output_schema}};
    tail_fragment.partitioning.scope = NativePartitionScope::RowLocal;
    NativeExecutionRegionNode tail;
    tail.identity = 12; tail.fragment = tail_fragment; tail.inputs = {{1,1,0}};
    region.nodes.push_back(tail); region.outputs = {{0,2}};
    const std::vector<NativeTaskSource> external{{11,"probe",cartesian.output_schema},
        {13,"build",cartesian.output_schema}};
    const auto region_context = [&](const NativeTaskRegion &graph) {
        auto checked = make_native_region_base(graph,external);
        p::LoweringResult lowered_region;
        PlanStage region_stage; region_stage.id = 23; region_stage.native_fragment = checked->fragment();
        region_stage.checked_computations = {checked};
        lowered_region.execution.stages.push_back(std::move(region_stage));
        return prepare_adaptive_physical_plan(lowered_region,{},no_binding);
    };
    auto mapped = region_context(region);
    check(mapped->regions.size()==1 && mapped->regions.at(23).cartesian_ports &&
        *mapped->regions.at(23).cartesian_ports==std::array<uint32_t,2>{11,13},
        "Cartesian region did not remap probe/build roles to external ports");
    auto global_tail = region;
    global_tail.nodes.back().fragment.partitioning.scope = NativePartitionScope::Single;
    check(region_context(global_tail)->regions.empty(),
        "non-row-local continuation received Cartesian split permission");
    auto multiple_outputs = region;
    multiple_outputs.nodes.front().shared = true;
    multiple_outputs.outputs.push_back({1,1});
    check(region_context(multiple_outputs)->regions.empty(),
        "multi-output Cartesian region received isolated split permission");
    pairs.execution.stages.front().native_variants.push_back(cartesian);
    check(prepare_adaptive_physical_plan(pairs,{},no_binding)->regions.empty(),
        "Cartesian with pre-existing variants bypassed capability exclusion");
}
