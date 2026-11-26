// Fold shared narrow producers into the actual Shuffle writers. All outputs of
// one source partition commit/retry as one Task; never clone its evaluation.
void assemble_multi_output_regions(LoweringResult &result, std::vector<CompiledRegion> &regions) {
    for (;;) {
        const auto &original=regions;
        std::map<uint32_t,const CompiledRegion *> stages;
        std::map<uint32_t,std::set<uint32_t>> consumers;
        for (const auto &stage : original) {
            stages.emplace(stage.id,&stage);
            for (const auto &task : stage.partitions) for (const auto &input : task.inputs)
                if(input.producer)consumers[input.producer->stage_id].insert(stage.id);
        }
        const auto offset_boundary = [](const CompiledRegion &stage) {
            // A Range action owns one complete writer output and its layout.
            // It cannot become a leaf of a multi-output region envelope.
            if (stage.range_map) return true;
            if (stage.fragment.rank || stage.fragment.offset || (stage.fragment.range && !stage.fragment.range->output_keys.empty())) return true;
            for (const auto &variant : stage.variants) if (variant.rank || variant.offset || (variant.range && !variant.range->output_keys.empty())) return true;
            return false;
        };
        const auto compatible = [&](const CompiledRegion &parent,const CompiledRegion &child) {
            if (offset_boundary(parent) || offset_boundary(child) || child.id==result.execution.result_stage || child.table_output ||
                parent.partitions.size()!=child.partitions.size()) return false;
            for (const auto &task : child.partitions) {
                const auto part=std::find_if(parent.partitions.begin(),parent.partitions.end(),[&](const auto &p){return p.id==task.id;});
                if (part==parent.partitions.end()) return false;
                bool used=false;
                for (const auto &port : task.input_ports) for (auto index : port.inputs) {
                    const auto &ref=task.inputs.at(index).producer;
                    if (!ref || ref->stage_id!=parent.id) continue;
                    if(port.kind!=PartitionReadKind::Narrow || port.exchange || port.inputs.size()!=1 ||
                        ref->task_id!=task.id || ref->partition) return false;
                    used=true;
                }
                if(!used)return false;
            }
            return true;
        };
        const auto acyclic = [&](const std::set<uint32_t> &group) {
            const auto owner=*group.begin();
            const auto canonical=[&](uint32_t id){return group.count(id)?owner:id;};
            std::map<uint32_t,std::set<uint32_t>> edges;
            std::map<uint32_t,size_t> degrees;
            for (const auto &stage : original) degrees.emplace(canonical(stage.id),0);
            for (const auto &stage : original) for (const auto &task : stage.partitions)
                for (const auto &port : task.input_ports) for (auto index : port.inputs) {
                    const auto &ref=task.inputs.at(index).producer;if(!ref)continue;
                    const auto from=canonical(ref->stage_id),to=canonical(stage.id);
                    if(from==to) { if(port.exchange || port.kind!=PartitionReadKind::Narrow)return false; continue; }
                    if(edges[from].insert(to).second)++degrees.at(to);
                }
            std::vector<uint32_t> ready;
            for(const auto &entry : degrees)if(!entry.second)ready.push_back(entry.first);
            size_t visited=0;
            while(!ready.empty()) {const auto id=ready.back();ready.pop_back();++visited;
                for(auto child : edges[id])if(!--degrees.at(child))ready.push_back(child);}
            return visited==degrees.size();
        };
        std::set<uint32_t> group;
        uint32_t owner=0;
        for (const auto &parent : original) {
            if(parent.id==result.execution.result_stage || parent.table_output || !parent.exchanges.empty() ||
                consumers[parent.id].size()<2)continue;
            std::set<uint32_t> proposed{parent.id};
            for(auto child : consumers[parent.id])if(compatible(parent,*stages.at(child)))proposed.insert(child);
            if(proposed.size()==1)continue;
            if(!acyclic(proposed)) {
                proposed={parent.id};
                for(auto child : consumers[parent.id])if(compatible(parent,*stages.at(child))) {
                    auto candidate=proposed;candidate.insert(child);
                    if(acyclic(candidate))proposed=std::move(candidate);
                }
            }
            if(proposed.size()==1)continue;
            group=std::move(proposed);
            for(auto id : group)if(id!=parent.id){owner=id;break;}
            break;
        }
        if(group.empty())break;
        using Output=std::pair<uint32_t,uint32_t>;
        std::set<Output> required;
        for(const auto &stage : original) {
            if(group.count(stage.id)) {
                for(const auto &exchange : stage.exchanges)required.emplace(stage.id,exchange.port);
                continue;
            }
            for(const auto &task : stage.partitions)for(const auto &input : task.inputs)
                if(input.producer && group.count(input.producer->stage_id))
                    required.emplace(input.producer->stage_id,input.producer->port);
        }
        require(!required.empty() && required.size()<=128,"multi-output region output limit");
        std::map<Output,uint32_t> output_ports;
        for(const auto &out : required)output_ports.emplace(out,output_ports.size());
        CompiledRegion combined;combined.id=owner;bool has_fragment=false;
        for(auto id : group)for(auto exchange : stages.at(id)->exchanges) {
            exchange.port=output_ports.at({id,exchange.port});combined.exchanges.push_back(std::move(exchange));
        }
        std::map<std::vector<uint32_t>,uint32_t> variants;
        for(const auto &seed : stages.at(owner)->partitions) {
            // Select immutable computation identity before copying its payload.
            // Task-specific input bindings are still rebuilt below on cache hits.
            std::vector<uint32_t> key;
            std::set<Output> selected_outputs;
            const auto select_variant = [&](const auto &self,uint32_t id) -> void {
                if(selected_outputs.count({id,0}))return;
                const auto &stage=*stages.at(id);
                const auto part=std::find_if(stage.partitions.begin(),stage.partitions.end(),
                    [&](const auto &p){return p.id==seed.id;});
                require(part!=stage.partitions.end(),"multi-output partition mapping changed");
                for(const auto &input : part->inputs)
                    if(input.producer && group.count(input.producer->stage_id))self(self,input.producer->stage_id);
                key.push_back(part->native_variant);
                const auto *definition=stage.definitions.empty()?nullptr:stage.definitions.at(part->native_variant).get();
                if(definition)
                    for(const auto &out : definition->outputs)selected_outputs.emplace(id,out.port);
                else selected_outputs.emplace(id,0);
            };
            for(auto id : group)select_variant(select_variant,id);
            auto variant=variants.find(key);
            const bool build_region=variant==variants.end();
            uint32_t node_count=0;
            CompiledPartition task;task.id=seed.id;task.partition_id=seed.partition_id;
            RegionDefinition region;
            std::vector<NativeTaskSource> sources;
            std::map<Output,uint32_t> computed;
            const auto collect = [&](const auto &self,uint32_t id) -> void {
                if(computed.count({id,0}))return;
                const auto &stage=*stages.at(id);
                const auto found=std::find_if(stage.partitions.begin(),stage.partitions.end(),[&](const auto &p){return p.id==seed.id;});
                require(found!=stage.partitions.end(),"multi-output partition mapping changed");
                const auto &part=*found;
                for(const auto &input : part.inputs)if(input.producer && group.count(input.producer->stage_id))self(self,input.producer->stage_id);
                const auto &fragment=(part.native_variant?stage.variants.at(part.native_variant-1):stage.fragment);
                const auto *local=stage.definitions.empty()?nullptr:stage.definitions.at(part.native_variant).get();
                std::map<uint32_t,NativeExecutionRegionInput> bindings;
                for(const auto &port : part.input_ports) {
                    NativeExecutionRegionInput binding;binding.read_group=port.read_group;
                    const auto &first=part.inputs.at(port.inputs.front()).producer;
                    if(first && group.count(first->stage_id)) binding.node=computed.at({first->stage_id,first->port});
                    else {
                        binding.external=sources.size()+1;
                        const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &s){return s.port==port.port;});
                        require(source!=fragment.sources.end(),"multi-output source missing");
                        auto definition=*source;definition.port=binding.external;sources.push_back(std::move(definition));
                        auto input=port;input.port=binding.external;input.inputs.clear();
                        for(auto index : port.inputs){input.inputs.push_back(task.inputs.size());task.inputs.push_back(part.inputs.at(index));}
                        task.input_ports.push_back(std::move(input));
                        task.input_origins.emplace(binding.external,part.input_origins.at(port.port));
                    }
                    bindings.emplace(port.port,binding);
                }
                const uint32_t base=node_count;
                node_count+=local?local->nodes.size():1;
                const auto append_node=[&](RegionNodeDefinition node) {
                    if(!local) for(const auto &port : part.input_ports) {
                        auto binding=bindings.at(port.port);binding.port=port.port;node.inputs.push_back(binding);
                    }
                    else for(auto &input : node.inputs) {
                        if(input.node)input.node+=base;
                        else if(!input.nodes.empty()) { for(auto &parent:input.nodes)parent+=base; }
                        else {const auto port=input.port;input=bindings.at(input.external);input.port=port;}
                    }
                    region.nodes.push_back(std::move(node));
                };
                if(build_region) {
                    if(local)for(const auto &node : local->nodes)append_node(node);
                    else append_node({id,stage.checked_computations.at(part.native_variant),{}});
                }
                if(!local)computed.emplace(Output{id,0},node_count);
                else for(const auto &out : local->outputs)computed.emplace(Output{id,out.port},base+out.node);
            };
            for(auto id : group)collect(collect,id);
            for(const auto &out : required) {
                const auto output_node=computed.at(out);
                if(build_region)region.outputs.push_back({output_ports.at(out),output_node});
                const auto &stage=*stages.at(out.first);
                const auto part=std::find_if(stage.partitions.begin(),stage.partitions.end(),[&](const auto &p){return p.id==seed.id;});
                const auto layout=std::find_if(part->output_ports.begin(),part->output_ports.end(),[&](const auto &p){return p.port==out.second;});
                require(layout!=part->output_ports.end(),"multi-output layout missing");
                auto output=*layout;output.port=output_ports.at(out);task.output_ports.push_back(std::move(output));
            }
            if(build_region) {
                std::vector<size_t> uses(region.nodes.size());
                for(const auto &node : region.nodes)for(const auto &input : node.inputs) {
                    if(input.node)++uses.at(input.node-1);
                    for(auto parent:input.nodes)++uses.at(parent-1);
                }
                for(const auto &out : region.outputs)++uses.at(out.node-1);
                for(size_t n=0;n<uses.size();++n)if(uses[n]>1)region.nodes[n].shared=true;

                const uint32_t index=has_fragment?combined.variants.size()+1:0;
                auto fragment=region_header(region,std::move(sources));
                combined.definitions.push_back(std::make_shared<const RegionDefinition>(std::move(region)));
                if(!has_fragment){combined.fragment=std::move(fragment);has_fragment=true;}
                else combined.variants.push_back(std::move(fragment));
                variant=variants.emplace(std::move(key),index).first;
            }
            task.native_variant=variant->second;combined.partitions.push_back(std::move(task));
        }
        std::vector<CompiledRegion> execution;
        for(const auto &stage : original) {
            if(group.count(stage.id))continue;
            auto copy=stage;
            for(auto &task : copy.partitions)for(auto &input : task.inputs)if(input.producer && group.count(input.producer->stage_id)) {
                auto &ref=*input.producer;ref.port=output_ports.at({ref.stage_id,ref.port});ref.stage_id=owner;
            }
            execution.push_back(std::move(copy));
        }
        execution.push_back(std::move(combined));
        for(auto output=result.outputs.begin();output!=result.outputs.end();) {
            auto &value=output->second;
            if(!group.count(value.stage)){++output;continue;}
            const auto found=output_ports.find({value.stage,value.port});
            if(found==output_ports.end()) {result.inline_outputs[output->first]=output->first.node;output=result.outputs.erase(output);continue;}
            value.stage=owner;value.port=found->second;
            for(auto &partition : value.partitions)for(auto &ref : partition.second){ref.stage_id=owner;ref.port=found->second;}
            ++output;
        }
        for(auto &trace : result.traces)if(group.count(trace.stage)){trace.stage=owner;trace.ports.clear();}
        result.execution.strategy_reason+=" / shared-multi-output";
        regions=std::move(execution);
    }
}
