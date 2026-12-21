#include "lemo/common/compilation_diagnostic.hpp"
#include "physical_compilation.hpp"
#include "lemo/common/startup_trace.hpp"
#include <algorithm>
#include <tuple>

namespace lemo::physical::compilation {
namespace {
void require(bool value, const std::string &message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw InvalidPhysicalPlan("Execution regions: " + message); });
}
void validate_computation_graph(const PhysicalComputationPlan &plan) {
    std::map<uint32_t, const PhysicalComputation *> records;
    std::map<uint32_t, std::set<uint32_t>> partitions, parents, children;
    for (const auto &record : plan.computations) {
        require(record.id && records.emplace(record.id, &record).second, "duplicate/zero computation identity");
        require(record.request.identity == plan.identity && record.request.session == plan.session,
            "computation request belongs to another physical compilation");
        const auto &request = record.request;
        if (request.selected_node)
            require(request.selected_node->kind() == request.kind, "selected snapshot kind differs from request");
        // These are the core compiler's actual typed Spec reads. Public graph
        // callers do not inherit the old physical builder's nonnull guarantee.
        switch (request.kind) {
        case PhysicalNodeKind::Generator:
            require(dynamic_cast<const GeneratorNode *>(request.selected_node.get()), "Generator requires its selected Spec");
            break;
        case PhysicalNodeKind::Sort:
            require(dynamic_cast<const SortNode *>(request.selected_node.get()), "Sort requires its selected Spec");
            break;
        case PhysicalNodeKind::Limit:
            require(dynamic_cast<const LimitNode *>(request.selected_node.get()), "Limit requires its selected Spec");
            break;
        case PhysicalNodeKind::PartitionLocal:
            require(dynamic_cast<const PartitionLocalNode *>(request.selected_node.get()), "PartitionLocal requires its selected Spec");
            break;
        case PhysicalNodeKind::ClosedSubquery:
            require(dynamic_cast<const ClosedSubqueryNode *>(request.selected_node.get()), "ClosedSubquery requires its selected Spec");
            break;
        default:
            break;
        }
        partitions.try_emplace(record.id); // A genuine zero-partition computation has no Task.
        if (record.range_map) {
            const auto &map = *record.range_map;
            require(!record.table_output && record.exchanges.size() == 1 &&
                record.exchanges.front().kind == ExchangeKind::Range &&
                record.exchanges.front().port == 0 && record.exchanges.front().buckets == map.buckets &&
                record.partitions.size() == map.input_partitions && !map.keys.empty() &&
                map.keys.front().column_index < record.request.output_schema.size() &&
                record.exchanges.front().single_key() == record.request.output_schema[map.keys.front().column_index].id,
                "Range writer differs from its actual computation output and Exchange");
        }
        require(!record.partitions.empty() || record.exchanges.empty() ||
            std::all_of(record.exchanges.begin(), record.exchanges.end(), [&](const auto &exchange) {
                return exchange.kind == ExchangeKind::Hash || exchange.kind == ExchangeKind::RoundRobin ||
                    exchange.kind == ExchangeKind::Gather ||
                    (exchange.kind == ExchangeKind::Range && record.range_map &&
                     record.range_map->input_partitions == 0 && record.range_map->buckets == 1 &&
                     record.range_map->bounds.empty());
            }), "unsupported zero-map Exchange");
        for (const auto &part : record.partitions)
            require(partitions[record.id].insert(part.id).second, "duplicate computation partition");
    }
    require(records.count(plan.execution.result_stage), "missing result computation");
    for (const auto &trace : plan.traces)
        require(records.count(trace.stage), "trace names a missing computation");
    for (const auto &record : plan.computations) for (const auto &part : record.partitions) {
        std::set<uint32_t> ports, covered;
        for (const auto &port : part.input_ports) {
            require(ports.insert(port.port).second && !port.inputs.empty(), "duplicate/empty computation input port");
            for (auto index : port.inputs) {
                require(index < part.inputs.size() && covered.insert(index).second, "invalid/repeated computation input slot");
                const auto &input = part.inputs[index];
                require(unsigned(bool(input.producer)) + unsigned(!input.uri.empty()) +
                    unsigned(input.empty) + unsigned(input.cache.has_value()) == 1,
                    "computation input must select exactly one source");
                if (!input.producer) continue;
                const auto &ref = *input.producer;
                require(records.count(ref.stage_id) && (partitions.at(ref.stage_id).count(ref.task_id) ||
                    (input.shuffle && partitions.at(ref.stage_id).empty() && !input.shuffle->map_begin &&
                     !input.shuffle->map_end && !ref.task_id)),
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
    ExecutionRegionProofs proofs;
    proofs.identity = prepared.plan().identity();
    proofs.session = prepared.plan().session();
    proofs.native_evaluation_dependencies = prepared.plan().native_evaluation_dependencies();
    for (const auto &entry : prepared.plan().nodes())
        if (entry.second->kind() == PhysicalNodeKind::SharedBoundary)
            proofs.shared_boundaries.insert(entry.first);
    return plan_execution_regions(std::move(result), proofs);
}
ExecutionRegionPlan plan_execution_regions(PhysicalComputationPlan result,
                                          const ExecutionRegionProofs &proofs) {
    require(result.identity == proofs.identity && result.session == proofs.session,
        "computation plan belongs to another physical compilation");
    validate_computation_graph(result);
    const auto &original = result;
    std::map<uint32_t, const PhysicalComputation *> records;
    std::map<uint32_t, std::set<uint32_t>> consumers;
    for (const auto &stage : original.computations) {
        records.emplace(stage.id, &stage);
        for (const auto &task : stage.partitions) for (const auto &input : task.inputs)
            if (input.producer) consumers[input.producer->stage_id].insert(stage.id);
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
        bool narrow = id != original.execution.result_stage && parent.exchanges.empty() && !parent.table_output &&
            !consumers[id].empty() && parent.request.kind!=PhysicalNodeKind::Offset && parent.request.kind!=PhysicalNodeKind::GlobalRank;
        if (narrow) for (auto child_id : consumers[id]) {
            const auto child_sink = self(self, child_id);
            if (sink && sink != child_sink) { narrow = false; break; }
            sink = child_sink;
            const auto &child = *records.at(child_id);
            narrow &= child.request.kind!=PhysicalNodeKind::Offset && child.request.kind!=PhysicalNodeKind::GlobalRank &&
                !(child.request.range && !child.request.range->output_keys.empty());
            std::set<uint32_t> covered;
            for (const auto &task : child.partitions) for (const auto &port : task.input_ports)
                for (auto index : port.inputs) {
                    const auto &ref = task.inputs.at(index).producer;
                    if (!ref || ref->stage_id != id) continue;
                    narrow &= port.kind == PartitionReadKind::Narrow && !port.exchange &&
                        ref->port == 0 && ref->partition == 0;
                    covered.insert(ref->task_id);
                    const auto target = task_owners.at(child_id).at(task.id);
                    const auto found = assignments.emplace(ref->task_id,target);
                    narrow &= found.second || found.first->second == target;
                }
            narrow &= covered.size() == parent.partitions.size();
            for (const auto &task : parent.partitions) narrow &= covered.count(task.id) != 0;
        }
        std::set<uint32_t> targets;
        for (const auto &entry : assignments) {
            targets.insert(entry.second);
            // Range Sort owns bucket-indexed tasks. A concatenating consumer
            // can renumber its branch; keep the materialized boundary when
            // that would erase the bucket identity from the region envelope.
            if (parent.request.range && parent.request.range->role == NativeRangeRole::Sort)
                narrow &= entry.first == entry.second;
        }
        if (narrow) { successor.emplace(id,sink); task_owners.emplace(id,std::move(assignments)); }
        else {
            auto &owners = task_owners[id];
            for (const auto &task : parent.partitions) owners.emplace(task.id,task.id);
        }
        resolving.erase(id);
        return narrow ? sink : id;
    };
    for (const auto &stage : original.computations) resolve(resolve,stage.id);
    for (const auto &stage : original.computations) if (stage.request.require_inline_inputs)
        for (const auto &part : stage.partitions) for (const auto &port : part.input_ports)
            for (auto index : port.inputs) {
                const auto &input = part.inputs.at(index);
                require(input.producer && port.kind == PartitionReadKind::Narrow && !port.exchange &&
                    successor.count(input.producer->stage_id) && successor.at(input.producer->stage_id) ==
                    (successor.count(stage.id) ? successor.at(stage.id) : stage.id),
                    "required native concatenation cannot cross a materialization boundary");
            }
    const auto owner = [&](uint32_t id) { return successor.count(id) ? successor.at(id) : id; };
    std::map<uint32_t, std::set<uint32_t>> groups;
    for (const auto &stage : original.computations) groups[owner(stage.id)].insert(stage.id);
    // A Task id alone is not a native evaluation domain: multi-output assembly
    // can subsequently combine independent computations. Check before that
    // assembly, against the narrow, inlined region selected above.
    std::map<NodeId,std::set<uint32_t>> native_computations;
    for (const auto &trace : original.traces) native_computations[trace.node].insert(trace.stage);
    for (const auto &dependency : proofs.native_evaluation_dependencies) {
        const auto a = native_computations.find(dependency.producer);
        const auto b = native_computations.find(dependency.consumer);
        if (a == native_computations.end() || b == native_computations.end() ||
            a->second.size() != 1 || b->second.size() != 1 ||
            owner(*a->second.begin()) != owner(*b->second.begin()))
            throw EvaluationBoundaryUnavailable("checked native computation would cross a materialization boundary");
        if (proofs.shared_boundaries.count(dependency.producer) ||
            proofs.shared_boundaries.count(dependency.consumer))
            throw EvaluationBoundaryUnavailable("checked native computation would become a materialized CTE");
    }
    ExecutionRegionPlan selected(std::move(result));
    for (const auto &entry : records) selected.owners_.emplace(entry.first, owner(entry.first));
    selected.groups_ = std::move(groups);
    return selected;
}
// Synthetic headers expose exactly the contract of the eventual envelope to
// fusion selection (in particular, no leaf rank/offset/range escapes a region).
static NativeTaskFragment region_header(const RegionDefinition &region, std::vector<NativeTaskSource> sources) {
    NativeTaskFragment fragment;
    fragment.sources = std::move(sources);
    require(!region.outputs.empty(),"region requires explicit outputs");
    const auto root = region.outputs.front().node;
    fragment.output_schema = region.nodes.at(root - 1).computation->fragment().output_schema;
    return fragment;
}
static bool same_region_definition(const RegionDefinition &left, const RegionDefinition &right) {
    if (left.nodes.size() != right.nodes.size() || left.outputs.size() != right.outputs.size()) return false;
    for (size_t i = 0; i < left.outputs.size(); ++i)
        if (left.outputs[i].port != right.outputs[i].port || left.outputs[i].node != right.outputs[i].node) return false;
    for (size_t i = 0; i < left.nodes.size(); ++i) {
        const auto &a = left.nodes[i]; const auto &b = right.nodes[i];
        if (a.identity != b.identity || a.shared != b.shared || a.partition_id != b.partition_id || a.computation_identity != b.computation_identity || a.inputs.size() != b.inputs.size() ||
            !same_native_task_fragment(a.computation->fragment(), b.computation->fragment())) return false;
        for (size_t j = 0; j < a.inputs.size(); ++j) {
            const auto &x = a.inputs[j]; const auto &y = b.inputs[j];
            if (x.port != y.port || x.node != y.node || x.external != y.external || x.read_group != y.read_group || x.nodes != y.nodes) return false;
        }
    }
    return true;
}
namespace {
#include "physical_multi_output_regions.inc"
// Region edges refer to one-based positions. In a single-template Stage
// those positions also give a stable bijection for ordinary computation
// identities, independent of unrelated branches in the enclosing Job.
void number_prepared_region(NativeTaskRegion &region) {
    if (region.outputs.size() != 1) return;
    std::set<uint32_t> identities;
    for (const auto &node : region.nodes) {
        if (!node.identity || !identities.insert(node.identity).second || node.shared ||
                node.partition_id || node.computation_identity ||
                std::any_of(node.inputs.begin(), node.inputs.end(),
                    [](const auto &input) { return !input.nodes.empty(); })) return;
    }
    for (size_t i = 0; i < region.nodes.size(); ++i) region.nodes[i].identity = uint32_t(i + 1);
}
}
CompiledExecutionPlan compile_execution_regions(ExecutionRegionPlan selected, const NativeFragmentFactory &factory) {
    return lemo::diagnose_compilation("ep.regions",__FILE__,__LINE__,[&] { return "execution region compilation"; },[&]() -> CompiledExecutionPlan {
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
    struct CompiledComputation : PhysicalComputation {
        NativeTaskFragment fragment;
        std::shared_ptr<const TaskComputationBase> checked;
    };
    std::vector<CompiledComputation> compiled;
    compiled.reserve(computations.computations.size());
    for (auto &computation : computations.computations) {
        StartupTrace timing("master", "stages.fragment_compile");
        auto encoded = compile_fragment(computation.request, factory);
        std::map<uint32_t, uint32_t> native_ports;
        for (const auto &port : encoded.ports) native_ports.emplace(port.physical_port, port.native_port);
        for (auto &partition : computation.partitions)
            for (auto &port : partition.input_ports) port.port = native_ports.at(port.port);
        for (auto &trace : result.traces)
            if (trace.stage == computation.id && !trace.ports.empty()) trace.ports = encoded.ports;
        auto checked=std::move(encoded.checked);
        compiled.push_back({std::move(computation), std::move(encoded.fragment),std::move(checked)});
    }
    const auto &original = result.execution;
    const auto &groups = selected.groups();
    const auto owner = [&](uint32_t id) { return selected.owner(id); };
    std::map<uint32_t, const CompiledComputation *> records;
    for (const auto &computation : compiled) records.emplace(computation.id, &computation);
    ExecutionPlan execution = copy_plan_header(original);
    std::vector<CompiledRegion> regions;
    size_t internal_count = 0;
    uint32_t next_occurrence = records.empty() ? 1 : records.rbegin()->first + 1;
    require(next_occurrence, "region occurrence identity exhausted");
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> occurrence_ids;
    std::set<uint32_t> concatenated;
    for (const auto &record : compiled) for (const auto &part : record.partitions)
        for (const auto &port : part.input_ports) if (port.kind == PartitionReadKind::Narrow && port.inputs.size() > 1)
            for (auto index : port.inputs) if (part.inputs.at(index).producer)
                concatenated.insert(part.inputs.at(index).producer->stage_id);
    bool added = true;
    while (added) {
        added = false;
        for (const auto &record : compiled) if (concatenated.count(record.id))
            for (const auto &part : record.partitions) for (const auto &input : part.inputs)
                if (input.producer && owner(input.producer->stage_id) == owner(record.id))
                    added |= concatenated.insert(input.producer->stage_id).second;
    }
    for (auto &root : compiled) {
        const auto group = groups.find(root.id); if (group == groups.end()) continue;
        CompiledRegion stage;
        bool has_fragment = false;
        stage.id = root.id; stage.exchanges = root.exchanges; stage.table_output = root.table_output;
        stage.range_map = std::move(root.range_map);
        if ((group->second.size() == 1 && !is_native_sample(root.fragment) && root.fragment.format_version != 101) ||
            root.partitions.empty()) {
            // A zero-Task region never evaluates its internal graph. Retain
            // the actual root's checked output declaration; do not manufacture
            // a Task merely to obtain a region template.
            stage.fragment = std::move(root.fragment);
            stage.checked_computations.push_back(root.checked);
            if (const auto &region = root.checked->region()) {
                RegionDefinition definition;
                definition.outputs = region->outputs;
                for (size_t i = 0; i < region->nodes.size(); ++i) {
                    const auto &node = region->nodes[i];
                    definition.nodes.push_back({node.identity, root.checked->children().at(i), node.inputs, node.shared, node.partition_id, node.computation_identity});
                }
                stage.definitions.push_back(std::make_shared<const RegionDefinition>(std::move(definition)));
            }
            for (auto &partition : root.partitions) {
                CompiledPartition task;
                task.id = partition.id;
                task.inputs = std::move(partition.inputs);
                task.input_ports = std::move(partition.input_ports);
                for (const auto &port : task.input_ports)
                    task.input_origins.emplace(port.port,ComputationInputOrigin{root.id,partition.id,port.port});
                task.output_ports = std::move(partition.output_ports);
                task.partition_id = partition.partition_id;
                stage.partitions.push_back(std::move(task));
            }
            regions.push_back(std::move(stage));
            continue;
        }
        // Compiled computation records remain immutable throughout Task expansion. Task bindings never form computation identity.
        struct NodeReference {
            uint32_t identity, variant;
            bool shared;
            const NativeTaskFragment *fragment;
            std::vector<NativeExecutionRegionInput> inputs;
            std::optional<uint32_t> partition_id;
            uint32_t computation_identity = 0;
        };
        using InputKey = std::tuple<uint32_t,uint32_t,uint32_t,bool,uint32_t,std::vector<uint32_t>>;
        using NodeKey = std::tuple<uint32_t,uint32_t,bool,std::optional<uint32_t>,uint32_t,std::vector<InputKey>>;
        using CompositionKey = std::vector<NodeKey>;
        std::map<CompositionKey,uint32_t> compositions;
        for (const auto &root_task : root.partitions) {
            CompiledPartition task;
            task.id = root_task.id; task.output_ports = root_task.output_ports;
            task.partition_id = root_task.partition_id;
            std::vector<NodeReference> nodes;
            std::vector<const NativeTaskSource *> source_references;
            std::map<std::pair<uint32_t,uint32_t>,uint32_t> visited;
            const auto collect = [&](const auto &self, uint32_t id, const ComputationPartition &part) -> uint32_t {
                const auto previous = visited.find({id,part.id});
                if (previous != visited.end()) {
                    nodes.at(previous->second-1).shared = true;
                    return previous->second;
                }
                const auto &record = *records.at(id);
                uint32_t identity = id;
                if (id != root.id && concatenated.count(id)) {
                    auto occurrence = occurrence_ids.find({id,part.id});
                    if (occurrence == occurrence_ids.end()) {
                        require(next_occurrence < UINT32_MAX, "region occurrence identity exhausted");
                        occurrence = occurrence_ids.emplace(std::make_pair(id,part.id), next_occurrence++).first;
                    }
                    identity = occurrence->second;
                }
                NodeReference node{identity,id,id != root.id && record.request.kind == PhysicalNodeKind::SharedBoundary,&record.fragment,{},{}};
                if (record.fragment.format_version == 101) node.partition_id = part.id;
                else if (record.fragment.collection_partitions || record.fragment.range_input || is_native_sample(record.fragment))
                    node.partition_id = part.partition_id.value_or(part.id);
                // Occurrence identity and source-recipe coverage are separate facts.
                // Ordinary computed parents need distinct occurrences, but have no partition recipe.
                if (node.partition_id) node.computation_identity = id;
                for (const auto &port : part.input_ports) {
                    NativeExecutionRegionInput binding; binding.port = port.port; binding.read_group = port.read_group;
                    const auto &first = part.inputs.at(port.inputs.front()).producer;
                    if (first && group->second.count(first->stage_id)) {
                        require(port.kind == PartitionReadKind::Narrow && !port.exchange,
                            "execution region crosses a materialized dependency");
                        for (auto index : port.inputs) {
                            const auto &ref = part.inputs.at(index).producer;
                            require(ref && group->second.count(ref->stage_id) && !ref->port && !ref->partition,
                                "region concatenation mixes internal and materialized inputs");
                            const auto &parent = *records.at(ref->stage_id);
                            const auto found = std::find_if(parent.partitions.begin(), parent.partitions.end(),
                                [&](const auto &value) { return value.id == ref->task_id; });
                            require(found != parent.partitions.end(), "execution region parent task missing");
                            binding.nodes.push_back(self(self, parent.id, *found));
                        }
                        if (binding.nodes.size() == 1) { binding.node = binding.nodes.front(); binding.nodes.clear(); }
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
                        task.input_origins.emplace(binding.external,ComputationInputOrigin{record.id,part.id,port.port});
                    }
                    node.inputs.push_back(binding);
                }
                nodes.push_back(std::move(node));
                const auto index=static_cast<uint32_t>(nodes.size());
                visited.emplace(std::make_pair(id,part.id),index); return index;
            };
            collect(collect, root.id, root_task);
            // Source recipe partitions are bound per node in V4. The Task retains its own context.
            CompositionKey key;
            for (const auto &node : nodes) {
                std::vector<InputKey> inputs;
                for (const auto &input : node.inputs) inputs.emplace_back(input.port,input.node,
                    input.external,bool(input.read_group),input.read_group.value_or(0),input.nodes);
                key.emplace_back(node.identity,node.variant,node.shared,node.partition_id,node.computation_identity,std::move(inputs));
            }
            auto composition = compositions.find(key);
            if (composition == compositions.end()) {
                RegionDefinition region;
                region.outputs.push_back({0, static_cast<uint32_t>(nodes.size())});
                for (auto &node : nodes) region.nodes.push_back(
                    {node.identity,records.at(node.variant)->checked,std::move(node.inputs),node.shared,node.partition_id,node.computation_identity});
                std::vector<NativeTaskSource> sources;
                for (const auto *source : source_references) {
                    auto external = *source; external.port = static_cast<uint32_t>(sources.size()+1);
                    sources.push_back(std::move(external));
                }
                auto fragment = region_header(region, std::move(sources));
                size_t variant = 0;
                for (; variant < stage.definitions.size(); ++variant) {
                    const auto &header = variant ? stage.variants.at(variant - 1) : stage.fragment;
                    if (same_native_task_fragment(header, fragment) &&
                        same_region_definition(*stage.definitions[variant], region)) break;
                }
                if (variant == stage.definitions.size()) {
                    stage.definitions.push_back(std::make_shared<const RegionDefinition>(std::move(region)));
                    if(!has_fragment){stage.fragment=std::move(fragment);has_fragment=true;}
                    else stage.variants.push_back(std::move(fragment));
                }
                composition = compositions.emplace(std::move(key),variant).first;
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
    assemble_multi_output_regions(result,regions);
    for (auto &stage : regions) {
        // A singleton factory product is already final. Its parsed graph may
        // have been exposed for grouping, but preserve its original wire value.
        if (!stage.checked_computations.empty()) {
            stage.definitions.clear();
            continue;
        }
        for (size_t variant = 0; variant < stage.definitions.size(); ++variant) {
            StartupTrace timing("master", "stages.region_finalize");
            const auto &definition = *stage.definitions[variant];
            NativeTaskRegion region;
            region.outputs = definition.outputs;
            std::vector<std::shared_ptr<const TaskComputationBase>> children;
            for (const auto &node : definition.nodes) {
                region.nodes.push_back({node.identity, node.computation->fragment(), node.inputs, node.shared, node.partition_id, node.computation_identity});
                children.push_back(node.computation);
            }
            if (computations.prepared_exchange_roots.count(stage.id) && stage.definitions.size() == 1 &&
                    !stage.table_output && !stage.range_map)
                number_prepared_region(region);
            auto &fragment = variant ? stage.variants.at(variant - 1) : stage.fragment;
            auto checked = make_native_region_base(std::move(region), std::move(fragment.sources), std::move(children));
            fragment = checked->fragment();
            stage.checked_computations.push_back(std::move(checked));
        }
        stage.definitions.clear();
    }
    // Range routing consumes the complete child output, including all fused
    // Project/Filter/Join/aggregate work. It is a writer action, not a leaf that
    // can be nested into another local Region or moved before its producers.
    for (auto &stage : regions) if (stage.range_map) {
        const auto &map = *stage.range_map;
        require(stage.checked_computations.size() == stage.variants.size() + 1 &&
            stage.partitions.size() == map.input_partitions && stage.exchanges.size() == 1 &&
            stage.exchanges.front().kind == ExchangeKind::Range &&
            stage.exchanges.front().buckets == map.buckets && !stage.table_output,
            "completed Range writer lost its checked region or partition domain");
        for (size_t i = 0; i < stage.partitions.size(); ++i) {
            require(stage.partitions[i].id == i, "Range writer changed the actual parent Partition sequence");
            stage.partitions[i].partition_id = uint32_t(i);
        }
        const bool computed_input = std::any_of(stage.partitions.begin(), stage.partitions.end(), [](const auto &partition) {
            return std::any_of(partition.input_ports.begin(), partition.input_ports.end(), [](const auto &port) {
                return port.kind != PartitionReadKind::Source;
            });
        });
        for (size_t i = 0; i < stage.checked_computations.size(); ++i) {
            const auto &input = stage.checked_computations[i]->fragment();
            const bool general = computed_input || is_native_region(input) || is_native_tail(input) ||
                input.sources.size() > 1 || input.range || input.offset || input.rank || input.topn ||
                (!input.sources.empty() && input.partitioning.scope != NativePartitionScope::RowLocal);
            StartupTrace timing("master", "stages.range_map_build");
            auto routed = make_native_range_map_base(stage.checked_computations[i], map, general);
            if (i) stage.variants[i - 1] = routed->fragment();
            else stage.fragment = routed->fragment();
            stage.checked_computations[i] = std::move(routed);
        }
        stage.range_map.reset();
    }
    return CompiledExecutionPlan(std::move(result), std::move(regions));

    });
}

LoweringResult expand_execution_tasks(CompiledExecutionPlan compiled) {
    return lemo::diagnose_compilation("task.expand",__FILE__,__LINE__,[&] { return "execution Task expansion"; },[&]() -> LoweringResult {
    auto result = std::move(compiled.metadata_);
    require(result.execution.stages.empty(), "native compiler produced schedulable Stages");
    auto &regions = compiled.regions_;
    std::map<uint32_t, size_t> positions;
    for (size_t i = 0; i < regions.size(); ++i)
        require(positions.emplace(regions[i].id, i).second, "duplicate compiled region identity");
    std::vector<std::vector<size_t>> consumers(regions.size());
    std::vector<size_t> remaining_parents(regions.size());
    std::set<size_t> ready;
    for (size_t i = 0; i < regions.size(); ++i) {
        std::set<size_t> parents;
        for (const auto &partition : regions[i].partitions)
            for (const auto &input : partition.inputs)
                if (input.producer) parents.insert(positions.at(input.producer->stage_id));
        for (auto parent : parents) consumers[parent].push_back(i);
        remaining_parents[i] = parents.size();
        if (parents.empty()) ready.insert(i);
    }
    // Preserve the compiler's order among ready regions. Internal computation
    // identities stay in the native templates and are independent of Stage IDs.
    std::vector<size_t> order;
    std::vector<uint32_t> stage_ids(regions.size());
    while (!ready.empty()) {
        const auto i = *ready.begin();
        ready.erase(ready.begin());
        stage_ids[i] = static_cast<uint32_t>(order.size());
        order.push_back(i);
        for (auto child : consumers[i])
            if (--remaining_parents[child] == 0) ready.insert(child);
    }
    require(order.size() == regions.size(), "cyclic compiled region graph");
    const auto stage_id = [&](uint32_t region) { return stage_ids.at(positions.at(region)); };
    result.execution.result_stage = stage_id(result.execution.result_stage);
    for (auto &entry : result.outputs) {
        auto &output = entry.second;
        output.stage = stage_id(output.stage);
        for (auto &partition : output.partitions)
            for (auto &producer : partition.second) producer.stage_id = stage_id(producer.stage_id);
    }
    for (auto &trace : result.traces) trace.stage = stage_id(trace.stage);
    for (auto index : order) {
        auto &region = regions[index];
        PlanStage stage;
        stage.id = stage_ids[index];
        stage.exchanges = std::move(region.exchanges);
        stage.table_output = std::move(region.table_output);
        stage.native_fragment = std::move(region.fragment);
        stage.native_variants = std::move(region.variants);
        stage.checked_computations = std::move(region.checked_computations);
        for (auto &partition : region.partitions) {
            for (auto &input : partition.inputs)
                if (input.producer) input.producer->stage_id = stage_id(input.producer->stage_id);
            PlanTask task;
            task.id = partition.id;
            task.inputs = std::move(partition.inputs);
            task.input_ports = std::move(partition.input_ports);
            task.output_ports = std::move(partition.output_ports);
            task.partition_id = partition.partition_id;
            task.native_variant = partition.native_variant;
            for (const auto &port : task.input_ports) {
                const auto origin = partition.input_origins.find(port.port);
                require(origin != partition.input_origins.end(),"final Task input lost its computation provenance");
                result.input_origins.push_back({origin->second,stage.id,task.id,port.port,port.read_group});
            }
            stage.tasks.push_back(std::move(task));
        }
        result.execution.stages.push_back(std::move(stage));
    }
    return result;

    });
}

LoweringResult lower_execution_regions(PhysicalComputationPlan computations,
        const ExecutionRegionProofs &proofs, const NativeFragmentFactory &factory) {
    require(bool(factory), "missing native fragment factory");
    auto selected = [&] {
        StartupTrace timing("master", "stages.region_select");
        return plan_execution_regions(std::move(computations), proofs);
    }();
    auto compiled = [&] {
        StartupTrace timing("master", "stages.region_compile");
        return compile_execution_regions(std::move(selected), factory);
    }();
    auto result = [&] {
        StartupTrace timing("master", "stages.task_expand");
        return expand_execution_tasks(std::move(compiled));
    }();
    PlanValidationReuse validation_reuse;
    {
        StartupTrace timing("master", "stages.plan_validate");
        (void)validate_plan_reusing(result.execution, nullptr, result.validation, validation_reuse);
    }
    return result;
}

} // namespace lemo::physical::compilation
