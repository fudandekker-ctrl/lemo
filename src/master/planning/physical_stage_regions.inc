// Compile-time computation records are grouped by dependency boundaries before
// the returned ExecutionPlan is scheduled. Constituent fragments form a checked
// native tree; no internal computation acquires a runtime output identity.
void assemble_execution_regions(LoweringResult &result, const PreparedPhysicalPlan &prepared) {
    const auto &original = result.execution;
    std::map<uint32_t, const PlanStage *> records;
    std::map<uint32_t, std::set<uint32_t>> consumers;
    std::set<uint32_t> materialized;
    for (const auto &stage : original.stages) {
        records.emplace(stage.id, &stage);
        for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
            if (input.producer) consumers[input.producer->stage_id].insert(stage.id);
    }
    for (const auto &trace : result.traces) {
        const auto kind = prepared.plan().node(trace.node).kind();
        if (kind == PhysicalNodeKind::SharedBoundary) materialized.insert(trace.stage);
    }
    // Follow narrow dependencies to a common Task owner. A producer is fused
    // only when every occurrence maps its partition to the SAME final Task.
    // Real Exchanges and fanout to different Tasks retain one published output.
    std::map<uint32_t,uint32_t> successor;
    std::map<uint32_t,std::map<uint32_t,uint32_t>> task_owners;
    std::set<uint32_t> resolving;
    const auto resolve = [&](const auto &self, uint32_t id) -> uint32_t {
        if (task_owners.count(id)) return successor.count(id) ? successor.at(id) : id;
        require(resolving.insert(id).second, "cyclic execution region");
        const auto &parent = *records.at(id);
        uint32_t sink = 0;
        std::map<uint32_t,uint32_t> assignments;
        bool narrow = id != original.result_stage && parent.exchanges.empty() && !parent.table_output &&
            !consumers[id].empty();
        if (narrow) for (auto child_id : consumers[id]) {
            const auto child_sink = self(self, child_id);
            if (sink && sink != child_sink) { narrow = false; break; }
            sink = child_sink;
            const auto &child = *records.at(child_id);
            std::set<uint32_t> covered;
            for (const auto &task : child.tasks) for (const auto &port : task.input_ports)
                for (auto index : port.inputs) {
                    const auto &ref = task.inputs.at(index).producer;
                    if (!ref || ref->stage_id != id) continue;
                    narrow &= port.kind == PartitionReadKind::Narrow && !port.exchange && port.inputs.size() == 1 &&
                        ref->port == 0 && ref->partition == 0;
                    covered.insert(ref->task_id);
                    const auto target = task_owners.at(child_id).at(task.id);
                    const auto found = assignments.emplace(ref->task_id,target);
                    narrow &= found.second || found.first->second == target;
                }
            narrow &= covered.size() == parent.tasks.size();
            for (const auto &task : parent.tasks) narrow &= covered.count(task.id) != 0;
        }
        std::set<uint32_t> targets;
        for (const auto &entry : assignments) narrow &= targets.insert(entry.second).second;
        if (narrow) { successor.emplace(id,sink); task_owners.emplace(id,std::move(assignments)); }
        else {
            auto &owners = task_owners[id];
            for (const auto &task : parent.tasks) owners.emplace(task.id,task.id);
        }
        resolving.erase(id);
        return narrow ? sink : id;
    };
    for (const auto &stage : original.stages) resolve(resolve,stage.id);
    const auto owner = [&](uint32_t id) { return successor.count(id) ? successor.at(id) : id; };
    std::map<uint32_t, std::set<uint32_t>> groups;
    for (const auto &stage : original.stages) groups[owner(stage.id)].insert(stage.id);
    ExecutionPlan execution = copy_plan_header(original);
    size_t internal_count = 0;
    for (const auto &root : original.stages) {
        const auto group = groups.find(root.id); if (group == groups.end()) continue;
        if (group->second.size() == 1) { execution.stages.push_back(root); continue; }
        PlanStage stage;
        stage.id = root.id; stage.exchanges = root.exchanges; stage.table_output = root.table_output;
        std::map<std::string, uint32_t> variants;
        // References are valid throughout this function: original is immutable
        // until the final move. Task bindings never form computation identity.
        struct NodeReference {
            uint32_t identity, variant;
            bool shared;
            const NativeTaskFragment *fragment;
            std::vector<NativeExecutionRegionInput> inputs;
        };
        using InputKey = std::tuple<uint32_t,uint32_t,uint32_t,bool,uint32_t>;
        using NodeKey = std::tuple<uint32_t,uint32_t,bool,std::vector<InputKey>>;
        using CompositionKey = std::vector<NodeKey>;
        std::map<CompositionKey,uint32_t> compositions;
        for (const auto &root_task : root.tasks) {
            PlanTask task;
            task.id = root_task.id; task.output_ports = root_task.output_ports;
            task.partition_id = root_task.partition_id;
            std::vector<NodeReference> nodes;
            std::vector<const NativeTaskSource *> source_references;
            std::map<std::pair<uint32_t,uint32_t>,uint32_t> visited;
            uint32_t logical_partition = root_task.partition_id.value_or(root_task.id);
            const auto collect = [&](const auto &self, uint32_t id, const PlanTask &part) -> uint32_t {
                const auto previous = visited.find({id,part.id});
                if (previous != visited.end()) {
                    nodes.at(previous->second-1).shared = true;
                    return previous->second;
                }
                const auto &record = *records.at(id);
                NodeReference node{id,part.native_variant,id != root.id && materialized.count(id) != 0,
                    &plan_native_fragment(record,part),{}};
                for (const auto &port : part.input_ports) {
                    NativeExecutionRegionInput binding; binding.port = port.port; binding.read_group = port.read_group;
                    const auto &first = part.inputs.at(port.inputs.front()).producer;
                    if (first && group->second.count(first->stage_id)) {
                        require(port.kind == PartitionReadKind::Narrow && port.inputs.size() == 1,
                            "execution region crosses a materialized dependency");
                        const auto &parent = *records.at(first->stage_id);
                        const auto found = std::find_if(parent.tasks.begin(), parent.tasks.end(),
                            [&](const auto &value) { return value.id == first->task_id; });
                        require(found != parent.tasks.end(), "execution region parent task missing");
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
                nodes.push_back(std::move(node));
                const auto index = static_cast<uint32_t>(nodes.size());
                visited.emplace(std::make_pair(id,part.id),index); return index;
            };
            collect(collect, root.id, root_task);
            if (logical_partition != root_task.id || root_task.partition_id) task.partition_id = logical_partition;
            else task.partition_id.reset();
            CompositionKey key;
            for (const auto &node : nodes) {
                std::vector<InputKey> inputs;
                for (const auto &input : node.inputs) inputs.emplace_back(input.port,input.node,
                    input.external,bool(input.read_group),input.read_group.value_or(0));
                key.emplace_back(node.identity,node.variant,node.shared,std::move(inputs));
            }
            auto composition = compositions.find(key);
            if (composition == compositions.end()) {
                NativeTaskRegion region;
                for (auto &node : nodes) region.nodes.push_back(
                    {node.identity,*node.fragment,std::move(node.inputs),node.shared});
                std::vector<NativeTaskSource> sources;
                for (const auto *source : source_references) {
                    auto external = *source; external.port = static_cast<uint32_t>(sources.size()+1);
                    sources.push_back(std::move(external));
                }
                auto fragment = make_native_region(std::move(region),std::move(sources));
                const auto encoded = encode_native_task_fragment(fragment);
                auto variant = variants.find(encoded);
                if (variant == variants.end()) {
                    const uint32_t index = stage.native_fragment ? static_cast<uint32_t>(stage.native_variants.size()+1) : 0;
                    variant = variants.emplace(encoded,index).first;
                    if (!stage.native_fragment) stage.native_fragment = std::move(fragment);
                    else stage.native_variants.push_back(std::move(fragment));
                }
                composition = compositions.emplace(std::move(key),variant->second).first;
            }
            task.native_variant = composition->second; stage.tasks.push_back(std::move(task));
        }
        internal_count += group->second.size() - 1;
        execution.stages.push_back(std::move(stage));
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
}
