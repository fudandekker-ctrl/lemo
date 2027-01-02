// Private evidence builder. Own one original Stage per revision, retain only
// computation/task-position indexes; inputs and payloads are never expanded.
static std::shared_ptr<ExecutionPlanValidation> build_validation_evidence(
    const ExecutionPlan &plan,const ExecutionPlanValidation *previous, std::optional<uint32_t> selected_stage = {},
    const ExecutionPlan *source_graph = nullptr) {
    using namespace validation_detail;
    auto checked=std::make_shared<ExecutionPlanValidation>();checked->header=copy_plan_header(plan);
    uint32_t next=1;
    const bool has_regions=std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment && is_native_region(*stage.native_fragment);});
    if(has_regions)for(const auto &stage:(source_graph?source_graph->stages:plan.stages)) {require(stage.id<UINT32_MAX,"Stage identity exhausted");next=std::max(next,stage.id+1);}
    if(previous && has_regions)for(const auto &entry:previous->stages)for(const auto &node:entry.second->nodes) {
        require(node.id<UINT32_MAX,"cached Stage identity exhausted");next=std::max(next,node.id+1);
    }
    for(const auto &stage:plan.stages) {
        require(stage.native_fragment.has_value(),"missing Stage computation");
        const StageEvidence *old=nullptr;
        if(previous) {const auto found=previous->stages.find(stage.id);if(found!=previous->stages.end())old=found->second.get();}
        if(old && plan_comparison_detail::Comparison::same(stage,old->original)) {
            require(checked->stages.emplace(stage.id,previous->stages.at(stage.id)).second,"duplicate Stage");continue;
        }
        auto proof=std::make_shared<StageEvidence>();proof->original=stage;
        for(size_t i=0;i<stage.tasks.size();++i)
            require(proof->task_positions.emplace(stage.tasks[i].id,i).second,"duplicate task");
        const bool same_action = old && plan_comparison_detail::Comparison::optional(
            stage.table_output, old->original.table_output);
        // A writer needs a new Task base with its own output contract. Keep
        // the read's checked computations as candidates. StageTaskBase checks
        // the exact fragment of each variant before accepting a cached entry.
        if (old && !same_action)
            proof->original.checked_computations = old->original.checked_computations;
        for(uint32_t variant=0;variant<=stage.native_variants.size();++variant) {
            const auto &fragment=variant?stage.native_variants.at(variant-1):*stage.native_fragment;
            if(same_action && variant<=old->original.native_variants.size() && same_native_task_fragment(fragment,
                variant?old->original.native_variants.at(variant-1):*old->original.native_fragment))proof->task_bases.emplace(variant,old->task_bases.at(variant));
            else proof->task_bases.emplace(variant,std::make_shared<const StageTaskBase>(proof->original,variant));
        }
        proof->original.checked_computations.clear();
        for(const auto &base:proof->task_bases)proof->original.checked_computations.push_back(base.second->computation());
        proof->shuffle_analysis=analyze_physical_shuffle_reads(source_graph?*source_graph:plan,proof->original);
        if(!is_native_region(*stage.native_fragment)) {
            NodeDefinition node;node.id=stage.id;
            node.task_count=stage.tasks.size();
            for(size_t i=0;i<stage.exchanges.size();++i)node.exchanges.push_back(i);
            for(const auto &base:proof->task_bases)node.computations.push_back(base.second->computation());
            proof->nodes.push_back(std::move(node));
        } else {
            require(stage.native_variants.size()<=128,"invalid region variants");
            for(const auto &variant:stage.native_variants)require(is_native_region(variant) && variant.output_schema==stage.native_fragment->output_schema,"region variant changes output or computation format");
            validate_region_partition_domains(stage,proof->task_bases,selected_stage && *selected_stage==stage.id);
            std::map<uint32_t,NodeDefinition> nodes;
            for(size_t task_index=0;task_index<stage.tasks.size();++task_index) {
                const auto &task=stage.tasks[task_index];
                require(task.native_variant<=stage.native_variants.size(),"unknown region Task variant");
                const auto &fragment=plan_native_fragment(stage,task);require(is_native_region(fragment),"region Stage mixes ordinary variants");
                const auto &base=proof->task_bases.at(task.native_variant);
                task_binding_detail::validate(base->computation()->fragment(),*base->region(),
                    task_binding_detail::view(task,stage.table_output),require);
                const bool prepare_variant = proof->regions.emplace(task.native_variant,base->region()).second;
                const auto &region=*proof->regions.at(task.native_variant);
                for(size_t n=0;n<region.nodes.size();++n) {
                    const auto &part=region.nodes[n];
                    auto &node=nodes[part.identity];
                    if (prepare_variant) {
                        const auto root_node=region.outputs.front().node;
                        const bool root=n+1==root_node;std::optional<uint32_t> output;
                        for(const auto &out:region.outputs)if(out.node==n+1)output=out.port;
                        auto identity=proof->identities.find(part.identity);
                        if(identity==proof->identities.end()) {
                            require(next<UINT32_MAX,"region proof identity exhausted");uint32_t selected=root?stage.id:next++;
                            if(!root && output && old && old->output_nodes.count(*output))selected=old->output_nodes.at(*output);
                            identity=proof->identities.emplace(part.identity,selected).first;
                        }
                        node.id=identity->second;node.identity=part.identity;node.region=true;node.root|=root;
                        require(!node.task_count || node.partition_domain_slice==part.partition_id.has_value(),
                            "region computation changes partition-domain role");
                        node.partition_domain_slice=part.partition_id.has_value();
                        uint32_t variant=0;
                        for(;variant<node.computations.size();++variant)if(same_native_task_fragment(node.computations[variant]->fragment(),part.fragment))break;
                        const auto child=base->computation()->children().at(n);
                        if(variant==node.computations.size())node.computations.push_back(child);else node.computations[variant]=child;
                        const auto binding = node.bindings.emplace(task.native_variant,LeafBinding{variant,n,output});
                        require(binding.second || binding.first->second.node==n,"duplicate region computation identity");
                        if(output) {
                            const auto alias=proof->output_nodes.emplace(*output,node.id);
                            require(alias.second || alias.first->second==node.id,"region variants change output computation identity");
                            node.output_port=output;node.exchanges.clear();
                            for(size_t i=0;i<stage.exchanges.size();++i)if(stage.exchanges[i].port==*output)node.exchanges.push_back(i);
                        }
                    }
                    const auto output=node.bindings.at(task.native_variant).output_port;
                    ++node.task_count;
                    for(const auto &binding:part.inputs)if(!binding.node && binding.nodes.empty()) {
                        const auto external=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port==binding.external;});
                        require(external!=task.input_ports.end(),"region Task external port missing");
                        require(external->read_group==binding.read_group,"region external read group differs from frozen computation");
                    }
                    if(output) {
                        require(std::any_of(task.output_ports.begin(),task.output_ports.end(),[&](const auto &p){return p.port==*output;}),"region output contract missing");
                    }
                }
            }
            for (const auto &exchange : stage.exchanges) {
                const auto output = proof->output_nodes.find(exchange.port);
                require(output != proof->output_nodes.end(), "region Exchange has no declared output port");
                const auto node = std::find_if(nodes.begin(), nodes.end(), [&](const auto &entry) {
                    return entry.second.id == output->second;
                });
                require(node != nodes.end() && node->second.task_count == stage.tasks.size() &&
                    std::all_of(node->second.bindings.begin(), node->second.bindings.end(), [&](const auto &binding) {
                        return binding.second.output_port == exchange.port;
                    }),
                    "region Exchange output must cover every producer Task");
            }
            for(auto &entry:nodes)proof->nodes.push_back(std::move(entry.second));
        }
        log_planning_decision("plan_validation", "stage_evidence", [&](LogRecord &record) {
            record.field("stage", uint64_t(stage.id)).field("tasks", uint64_t(stage.tasks.size()))
                .field("declared_variants", uint64_t(stage.native_variants.size()+1))
                .field("used_region_variants", uint64_t(proof->regions.size()))
                .field("evidence_nodes", uint64_t(proof->nodes.size()));
        });
        require(checked->stages.emplace(stage.id,std::move(proof)).second,"duplicate Stage");
    }
    return checked;
}
static void populate_validation_view(validation_detail::GraphView &graph,
    const ExecutionPlanValidation &proof,const ExecutionPlan *order=nullptr) {
    for(const auto &entry:proof.stages)for(const auto &output:entry.second->output_nodes)
        graph.aliases.emplace(std::make_pair(entry.first,output.first),output.second);
    if(order)for(const auto &stage:order->stages)graph.add(*proof.stages.at(stage.id));
    else for(const auto &stage:proof.stages)graph.add(*stage.second);
}
static bool same_validation_node(const validation_detail::NodeView &a,const validation_detail::NodeView &b) {
    using plan_comparison_detail::Comparison;
    if(a.id!=b.id || a.definition.partition_domain_slice!=b.definition.partition_domain_slice || bool(a.native_fragment)!=bool(b.native_fragment) ||
        bool(a.table_output)!=bool(b.table_output) ||
        a.tasks.size()!=b.tasks.size() || a.exchanges.size()!=b.exchanges.size() ||
        a.native_variants.size()!=b.native_variants.size() || a.shuffle_reads!=b.shuffle_reads)return false;
    if(a.native_fragment && !same_native_task_fragment(*a.native_fragment,*b.native_fragment))return false;
    if(a.table_output && !Comparison::same(*a.table_output,*b.table_output))return false;
    for(size_t i=0;i<a.native_variants.size();++i)if(!same_native_task_fragment(a.native_variants[i],b.native_variants[i]))return false;
    for(size_t i=0;i<a.exchanges.size();++i) {const auto x=a.exchanges[i],y=b.exchanges[i];
        if(x.id!=y.id || x.port!=y.port || x.kind!=y.kind || x.buckets!=y.buckets || x.key_fields!=y.key_fields)return false;
    }
    auto other_task=b.tasks.begin();
    for(const auto &x:a.tasks) {const auto y=*other_task++;
        if(x.id!=y.id || x.native_variant!=y.native_variant || x.partition_id!=y.partition_id || x.publishes_output!=y.publishes_output || x.sort_read_interval!=y.sort_read_interval ||
            x.inputs.size()!=y.inputs.size() || x.input_ports.size()!=y.input_ports.size() || x.output_ports.size()!=y.output_ports.size())return false;
        for(size_t j=0;j<x.inputs.size();++j) {const auto p=x.inputs[j],q=y.inputs[j];
            if(!Comparison::optional(p.producer,q.producer) || p.uri!=q.uri || p.empty!=q.empty ||
                !(p.range==q.range) || !(p.shuffle==q.shuffle) || !(p.cache==q.cache) ||
                (p.cache && p.parquet_read_schema!=q.parquet_read_schema))return false;
        }
        for(size_t j=0;j<x.input_ports.size();++j) {const auto p=x.input_ports[j],q=y.input_ports[j];
            if(p.port!=q.port || p.kind!=q.kind || p.exchange!=q.exchange || p.read_group!=q.read_group || p.inputs.size()!=q.inputs.size())return false;
            for(size_t k=0;k<p.inputs.size();++k)if(p.inputs[k]!=q.inputs[k])return false;
        }
        for(size_t j=0;j<x.output_ports.size();++j) {const auto p=x.output_ports[j],q=y.output_ports[j];
            if(p.port!=q.port || p.layout!=q.layout || p.buckets!=q.buckets || p.partition!=q.partition || p.key_fields!=q.key_fields)return false;
        }
    }
    return true;
}
