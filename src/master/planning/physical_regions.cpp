#include "physical_compilation.hpp"
#include "cspark/common/planning_trace.hpp"
#include <algorithm>
#include <tuple>

namespace cspark::physical::compilation {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw InvalidPhysicalPlan("Execution regions: " + message);
}
void validate_computation_graph(const PhysicalComputationPlan &plan) {
    std::map<uint32_t, const PhysicalComputation *> records;
    std::map<uint32_t, std::set<uint32_t>> partitions, parents, children;
    for (const auto &record : plan.computations) {
        require(record.id && records.emplace(record.id, &record).second, "duplicate/zero computation identity");
        require(!record.partitions.empty(), "computation has no partitions");
        for (const auto &part : record.partitions)
            require(partitions[record.id].insert(part.id).second, "duplicate computation partition");
    }
    require(records.count(plan.execution.result_stage), "missing result computation");
    for (const auto &record : plan.computations) for (const auto &part : record.partitions) {
        std::set<uint32_t> ports, covered;
        for (const auto &port : part.input_ports) {
            require(ports.insert(port.port).second && !port.inputs.empty(), "duplicate/empty computation input port");
            for (auto index : port.inputs) {
                require(index < part.inputs.size() && covered.insert(index).second, "invalid/repeated computation input slot");
                const auto &input = part.inputs[index];
                require(unsigned(bool(input.producer)) + unsigned(!input.uri.empty()) + unsigned(input.empty) == 1,
                    "computation input must select exactly one source");
                if (!input.producer) continue;
                const auto &ref = *input.producer;
                require(records.count(ref.stage_id) && partitions.at(ref.stage_id).count(ref.task_id),
                    "missing producer computation or partition");
                parents[record.id].insert(ref.stage_id);
                children[ref.stage_id].insert(record.id);
            }
        }
        require(covered.size() == part.inputs.size(), "unbound computation input");
    }
    std::vector<uint32_t> ready;
    for (const auto &record : records) if (parents[record.first].empty()) ready.push_back(record.first);
    size_t visited = 0;
    while (!ready.empty()) {
        auto id = ready.back(); ready.pop_back(); ++visited;
        for (auto child : children[id]) if (parents[child].erase(id) && parents[child].empty()) ready.push_back(child);
    }
    require(visited == records.size(), "cyclic computation graph");
}

}
ExecutionRegionPlan plan_execution_regions(PhysicalComputationPlan result,
                                          const PreparedPhysicalPlan &prepared) {
    require(result.identity == prepared.plan().identity() && result.session == prepared.plan().session(),
        "computation plan belongs to another physical compilation");
    validate_computation_graph(result);
    const auto &original = result;
    std::map<uint32_t, const PhysicalComputation *> records;
    std::map<uint32_t, std::set<uint32_t>> consumers;
    std::set<uint32_t> materialized;
    for (const auto &stage : original.computations) {
        records.emplace(stage.id, &stage);
        for (const auto &task : stage.partitions) for (const auto &input : task.inputs)
            if (input.producer) consumers[input.producer->stage_id].insert(stage.id);
    }
    for (const auto &trace : result.traces) {
        const auto kind = prepared.plan().node(trace.node).kind();
        if (kind == PhysicalNodeKind::SharedBoundary) materialized.insert(trace.stage);
    }
    // An explicit output is a boundary. Multiple uses retain one evaluation;
    // this pass never duplicates a shared computation to eliminate a boundary.
    std::map<uint32_t, uint32_t> successor;
    for (const auto &parent : original.computations) {
        if (parent.id == original.execution.result_stage || !parent.exchanges.empty() || parent.table_output ||
            materialized.count(parent.id) || consumers[parent.id].size() != 1) continue;
        const auto child_id = *consumers[parent.id].begin();
        const auto &child = *records.at(child_id);
        std::map<uint32_t, size_t> used;
        bool narrow = true;
        for (const auto &task : child.partitions) for (const auto &port : task.input_ports) {
            for (auto index : port.inputs) {
                const auto &ref = task.inputs.at(index).producer;
                if (!ref || ref->stage_id != parent.id) continue;
                narrow &= port.kind == PartitionReadKind::Narrow && !port.exchange && port.inputs.size() == 1 &&
                    ref->port == 0 && ref->partition == 0;
                ++used[ref->task_id];
            }
        }
        if (!narrow || used.size() != parent.partitions.size()) continue;
        if (!std::all_of(parent.partitions.begin(), parent.partitions.end(), [&](const auto &task) {
                return used[task.id] == 1;
            })) continue;
        successor.emplace(parent.id, child_id);
    }
    const auto owner = [&](uint32_t id) {
        std::set<uint32_t> visited;
        while (successor.count(id)) {
            require(visited.insert(id).second, "cyclic execution region"); id = successor.at(id);
        }
        return id;
    };
    std::map<uint32_t, std::set<uint32_t>> groups;
    for (const auto &stage : original.computations) groups[owner(stage.id)].insert(stage.id);
    ExecutionRegionPlan selected(std::move(result));
    for (const auto &entry : records) selected.owners_.emplace(entry.first, owner(entry.first));
    selected.groups_ = std::move(groups);
    return selected;
}
CompiledExecutionPlan compile_execution_regions(ExecutionRegionPlan selected, const NativeFragmentFactory &factory) {
    auto computations = std::move(selected.computations_);
    LoweringResult result;
    result.identity = computations.identity;
    result.session = computations.session;
    result.result = std::move(computations.result);
    auto &header = computations.execution;
    result.execution = {std::move(header.snapshots), std::move(header.strategy_reason),
        header.partition_count, header.partition_rule, {}, header.result_stage, header.result_port};
    result.outputs = std::move(computations.outputs);
    result.inline_outputs = std::move(computations.inline_outputs);
    result.traces = std::move(computations.traces);
    result.reused_exchanges = std::move(computations.reused_exchanges);
    result.pruned_nodes = std::move(computations.pruned_nodes);
    struct CompiledComputation : PhysicalComputation {
        NativeTaskFragment fragment;
    };
    std::vector<CompiledComputation> compiled;
    compiled.reserve(computations.computations.size());
    for (auto &computation : computations.computations) {
        auto encoded = compile_fragment(computation.request, factory);
        std::map<uint32_t, uint32_t> native_ports;
        for (const auto &port : encoded.ports) native_ports.emplace(port.physical_port, port.native_port);
        for (auto &partition : computation.partitions)
            for (auto &port : partition.input_ports) port.port = native_ports.at(port.port);
        for (auto &trace : result.traces)
            if (trace.stage == computation.id && !trace.ports.empty()) trace.ports = encoded.ports;
        compiled.push_back({std::move(computation), std::move(encoded.fragment)});
    }
    const auto &original = result.execution;
    const auto &groups = selected.groups();
    const auto owner = [&](uint32_t id) { return selected.owner(id); };
    std::map<uint32_t, const CompiledComputation *> records;
    for (const auto &computation : compiled) records.emplace(computation.id, &computation);
    ExecutionPlan execution = copy_plan_header(original);
    std::vector<CompiledRegion> regions;
    size_t internal_count = 0;
    for (auto &root : compiled) {
        const auto group = groups.find(root.id); if (group == groups.end()) continue;
        CompiledRegion stage;
        bool has_fragment = false;
        stage.id = root.id; stage.exchanges = root.exchanges; stage.table_output = root.table_output;
        if (group->second.size() == 1) {
            stage.fragment = std::move(root.fragment);
            for (auto &partition : root.partitions) {
                CompiledPartition task;
                task.id = partition.id;
                task.inputs = std::move(partition.inputs);
                task.input_ports = std::move(partition.input_ports);
                task.output_ports = std::move(partition.output_ports);
                task.partition_id = partition.partition_id;
                stage.partitions.push_back(std::move(task));
            }
            regions.push_back(std::move(stage));
            continue;
        }
        std::map<std::string, uint32_t> variants;
        // Compiled computation records remain immutable throughout Task expansion. Task bindings never form computation identity.
        struct NodeReference {
            uint32_t identity, variant;
            const NativeTaskFragment *fragment;
            std::vector<NativeExecutionRegionInput> inputs;
        };
        using InputKey = std::tuple<uint32_t,uint32_t,uint32_t,bool,uint32_t>;
        using NodeKey = std::tuple<uint32_t,uint32_t,std::vector<InputKey>>;
        using CompositionKey = std::vector<NodeKey>;
        std::map<CompositionKey,uint32_t> compositions;
        for (const auto &root_task : root.partitions) {
            CompiledPartition task;
            task.id = root_task.id; task.output_ports = root_task.output_ports;
            task.partition_id = root_task.partition_id;
            std::vector<NodeReference> nodes;
            std::vector<const NativeTaskSource *> source_references;
            std::set<std::pair<uint32_t,uint32_t>> visited;
            uint32_t logical_partition = root_task.partition_id.value_or(root_task.id);
            const auto collect = [&](const auto &self, uint32_t id, const ComputationPartition &part) -> uint32_t {
                require(visited.emplace(id,part.id).second, "execution region repeats an evaluation");
                const auto &record = *records.at(id);
                NodeReference node{id,0,&record.fragment,{}};
                for (const auto &port : part.input_ports) {
                    NativeExecutionRegionInput binding; binding.port = port.port; binding.read_group = port.read_group;
                    const auto &first = part.inputs.at(port.inputs.front()).producer;
                    if (first && group->second.count(first->stage_id)) {
                        require(port.kind == PartitionReadKind::Narrow && port.inputs.size() == 1,
                            "execution region crosses a materialized dependency");
                        const auto &parent = *records.at(first->stage_id);
                        const auto found = std::find_if(parent.partitions.begin(), parent.partitions.end(),
                            [&](const auto &value) { return value.id == first->task_id; });
                        require(found != parent.partitions.end(), "execution region parent task missing");
                        logical_partition = found->partition_id.value_or(found->id);
                        binding.node = self(self, parent.id, *found);
                    } else {
                        binding.external = static_cast<uint32_t>(source_references.size() + 1);
                        const auto source = std::find_if(node.fragment->sources.begin(), node.fragment->sources.end(),
                            [&](const auto &value) { return value.port == port.port; });
                        require(source != node.fragment->sources.end(), "execution region source missing");
                        source_references.push_back(&*source);
                        auto input = port; input.port = binding.external; input.inputs.clear();
                        for (auto index : port.inputs) {
                            input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                            task.inputs.push_back(part.inputs.at(index));
                        }
                        task.input_ports.push_back(std::move(input));
                    }
                    node.inputs.push_back(binding);
                }
                nodes.push_back(std::move(node)); return static_cast<uint32_t>(nodes.size());
            };
            collect(collect, root.id, root_task);
            if (logical_partition != root_task.id || root_task.partition_id) task.partition_id = logical_partition;
            else task.partition_id.reset();
            CompositionKey key;
            for (const auto &node : nodes) {
                std::vector<InputKey> inputs;
                for (const auto &input : node.inputs) inputs.emplace_back(input.port,input.node,
                    input.external,bool(input.read_group),input.read_group.value_or(0));
                key.emplace_back(node.identity,node.variant,std::move(inputs));
            }
            auto composition = compositions.find(key);
            if (composition == compositions.end()) {
                PlanningTraceScope region_trace("planning.region_materialize");
                NativeTaskRegion region;
                for (auto &node : nodes) region.nodes.push_back(
                    {node.identity,*node.fragment,std::move(node.inputs)});
                std::vector<NativeTaskSource> sources;
                for (const auto *source : source_references) {
                    auto external = *source; external.port = static_cast<uint32_t>(sources.size()+1);
                    sources.push_back(std::move(external));
                }
                auto fragment = make_native_region(std::move(region),std::move(sources));
                const auto encoded = encode_native_task_fragment(fragment);
                auto variant = variants.find(encoded);
                if (variant == variants.end()) {
                    const uint32_t index = has_fragment ? static_cast<uint32_t>(stage.variants.size()+1) : 0;
                    variant = variants.emplace(encoded,index).first;
                    if (!has_fragment) { stage.fragment = std::move(fragment); has_fragment = true; }
                    else stage.variants.push_back(std::move(fragment));
                }
                composition = compositions.emplace(std::move(key),variant->second).first;
            }
            task.native_variant = composition->second; stage.partitions.push_back(std::move(task));
        }
        internal_count += group->second.size() - 1;
        regions.push_back(std::move(stage));
    }
    for (auto output = result.outputs.begin(); output != result.outputs.end();) {
        const auto selected = owner(output->second.stage);
        if (selected != output->second.stage) {
            NodeId endpoint;
            for (const auto &trace : result.traces) if (trace.stage == selected) endpoint = trace.node;
            result.inline_outputs[output->first] = endpoint; output = result.outputs.erase(output);
        } else ++output;
    }
    for (auto &trace : result.traces) {
        trace.computation = trace.stage;
        const auto selected = owner(trace.stage);
        if (groups.at(selected).size() > 1) trace.ports.clear();
        trace.stage = selected;
    }
    execution.strategy_reason += " / execution-regions internal=" + std::to_string(internal_count);
    result.execution = std::move(execution);
    return CompiledExecutionPlan(std::move(result), std::move(regions));
}

LoweringResult expand_execution_tasks(CompiledExecutionPlan compiled) {
    auto result = std::move(compiled.metadata_);
    require(result.execution.stages.empty(), "native compiler produced schedulable Stages");
    for (auto &region : compiled.regions_) {
        PlanStage stage;
        stage.id = region.id;
        stage.exchanges = std::move(region.exchanges);
        stage.table_output = std::move(region.table_output);
        stage.native_fragment = std::move(region.fragment);
        stage.native_variants = std::move(region.variants);
        for (auto &partition : region.partitions) {
            PlanTask task;
            task.id = partition.id;
            task.inputs = std::move(partition.inputs);
            task.input_ports = std::move(partition.input_ports);
            task.output_ports = std::move(partition.output_ports);
            task.partition_id = partition.partition_id;
            task.native_variant = partition.native_variant;
            stage.tasks.push_back(std::move(task));
        }
        result.execution.stages.push_back(std::move(stage));
    }
    return result;
}

} // namespace cspark::physical::compilation
