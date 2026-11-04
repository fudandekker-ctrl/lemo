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
        if (kind == PhysicalNodeKind::Offset || kind == PhysicalNodeKind::SharedBoundary) materialized.insert(trace.stage);
    }
    // An explicit output is a boundary. Multiple uses retain one evaluation;
    // this pass never duplicates a shared computation to eliminate a boundary.
    std::map<uint32_t, uint32_t> successor;
    for (const auto &parent : original.stages) {
        if (parent.id == original.result_stage || !parent.exchanges.empty() || parent.table_output ||
            materialized.count(parent.id) || consumers[parent.id].size() != 1) continue;
        const auto child_id = *consumers[parent.id].begin();
        const auto &child = *records.at(child_id);
        if(materialized.count(child_id))continue;
        std::map<uint32_t, size_t> used;
        bool narrow = true;
        for (const auto &task : child.tasks) for (const auto &port : task.input_ports) {
            for (auto index : port.inputs) {
                const auto &ref = task.inputs.at(index).producer;
                if (!ref || ref->stage_id != parent.id) continue;
                narrow &= port.kind == PartitionReadKind::Narrow && !port.exchange && port.inputs.size() == 1 &&
                    ref->port == 0 && ref->partition == 0;
                ++used[ref->task_id];
            }
        }
        if (!narrow || used.size() != parent.tasks.size()) continue;
        if (!std::all_of(parent.tasks.begin(), parent.tasks.end(), [&](const auto &task) {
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
            const NativeTaskFragment *fragment;
            std::vector<NativeExecutionRegionInput> inputs;
        };
        using InputKey = std::tuple<uint32_t,uint32_t,uint32_t,bool,uint32_t>;
        using NodeKey = std::tuple<uint32_t,uint32_t,std::vector<InputKey>>;
        using CompositionKey = std::vector<NodeKey>;
        std::map<CompositionKey,uint32_t> compositions;
        for (const auto &root_task : root.tasks) {
            PlanTask task;
            task.id = root_task.id; task.output_ports = root_task.output_ports;
            task.partition_id = root_task.partition_id;
            std::vector<NodeReference> nodes;
            std::vector<const NativeTaskSource *> source_references;
            std::set<std::pair<uint32_t,uint32_t>> visited;
            uint32_t logical_partition = root_task.partition_id.value_or(root_task.id);
            const auto collect = [&](const auto &self, uint32_t id, const PlanTask &part) -> uint32_t {
                require(visited.emplace(id,part.id).second, "execution region repeats an evaluation");
                const auto &record = *records.at(id);
                NodeReference node{id,part.native_variant,&plan_native_fragment(record,part),{}};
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
