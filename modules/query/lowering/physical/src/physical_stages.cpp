#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/startup_trace.hpp"
#include "physical_compilation.hpp"
#include "lemo/plan/source_inputs.hpp"
#include <algorithm>
#include <set>
#include <tuple>

namespace lemo::physical {
using namespace compilation;
namespace {
void require(bool value, const std::string &message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw InvalidPhysicalPlan("Stage lowering: " + message); });
}
struct ComputationContext : VisitContext {
    const PreparedPhysicalPlan &prepared;
    const PartitionedPhysicalPlan &partitioned;
    PhysicalComputationPlan result;
    uint32_t next_computation = 1, next_exchange = 1;
    std::set<OutputRef> hash_lineage_outputs;
    ComputationContext(const PreparedPhysicalPlan &p, const PartitionedPhysicalPlan &r)
        : prepared(p), partitioned(r) {
        result.identity = p.plan().identity(); result.session = p.plan().session(); result.result = p.plan().result();
        result.execution.partition_rule = PartitionRule::DuckDBHash;
        result.execution.partition_count = 1;
        result.execution.strategy_reason = "explicit physical plan / dependency execution regions";
        // Only consumers that actually omit an Exchange need persisted lineage.
        // Ordinary terminal Joins keep their existing fragment/protocol contract.
        std::vector<OutputRef> pending;
        for(const auto &entry:p.plan().nodes()) {
            const auto &node=*entry.second;
            if(node.kind()==PhysicalNodeKind::HashPartitionedJoin) {
                for(const auto &input:node.inputs()) pending.push_back(input.producer);
                if(dynamic_cast<const HashPartitionedJoinNode &>(node).parameters().keys.size()>1 &&
                    std::any_of(node.inputs().begin(),node.inputs().end(),[&](const auto &input) {
                        return p.plan().node(input.producer.node).kind()!=PhysicalNodeKind::Exchange;
                    }))pending.push_back({node.id(),node.outputs().front().port});
            }
            if(ordinary_group_aggregate(node) && node.kind()!=PhysicalNodeKind::PartialAggregate && !node.inputs().empty() &&
                p.plan().node(node.inputs().front().producer.node).kind()!=PhysicalNodeKind::Exchange &&
                p.properties().at({node.id(),node.outputs().front().port}).partitioning.kind==PartitioningKind::Hash)
                pending.push_back({node.id(),node.outputs().front().port});
        }
        while(!pending.empty()) {
            const auto ref=pending.back();pending.pop_back();const auto &node=p.plan().node(ref.node);
            if(node.kind()!=PhysicalNodeKind::PartitionLocal && node.kind()!=PhysicalNodeKind::HashPartitionedJoin &&
               node.kind()!=PhysicalNodeKind::BroadcastJoin && node.kind()!=PhysicalNodeKind::Window &&
               node.kind()!=PhysicalNodeKind::Distinct && node.kind()!=PhysicalNodeKind::SetOperation && !ordinary_group_aggregate(node))continue;
            if(!hash_lineage_outputs.insert(ref).second)continue;
            for(const auto &input:node.inputs()) {
                if(node.kind()==PhysicalNodeKind::BroadcastJoin && input.port!=
                    dynamic_cast<const BroadcastJoinNode &>(node).parameters().probe_port)continue;
                pending.push_back(input.producer);
            }
        }
        for (const auto &source : p.plan().sources())
            if (source.second.snapshot) result.execution.snapshots.push_back(*source.second.snapshot);
    }
    FragmentRequest request(const PhysicalNode &node) {
        return make_fragment_request(prepared, node);
    }
    void public_result(FragmentRequest &request, OutputRef ref) {
        bind_public_result(prepared, request, ref);
    }
    void register_computation(PhysicalComputation &computation, FragmentRequest request,
                              std::vector<FragmentPortBinding> &ports) {
        // Planning uses physical ports. Native port assignment belongs to compilation.
        if (request.source) ports.push_back({0, 0});
        else for (const auto &input : request.inputs) ports.push_back({input.port, input.port});
        computation.request = std::move(request);
    }
    void input(ComputationPartition &task, uint32_t native_port, const PhysicalStageOutput &parent, uint32_t partition) {
        PlanInputPort port; port.port = native_port; port.kind = parent.read_kind; port.exchange = parent.exchange;
        if (parent.shared_maps) {
            require(parent.partitions.count(partition) && parent.shared_maps->count,"unknown shared Exchange partition");
            PlanInput input;
            input.producer = ProducerPartition{parent.stage,parent.shared_maps->first,partition,parent.port};
            input.shuffle = SharedShuffleRead{0,parent.shared_maps->count,partition+1};
            port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
            task.inputs.push_back(std::move(input));
            task.input_ports.push_back(std::move(port));
            return;
        }
        for (const auto &producer : parent.partitions.at(partition)) {
            port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
            PlanInput in; in.producer = producer; task.inputs.push_back(std::move(in));
        }
        require(!port.inputs.empty(), "dependency has no producer coordinates");
        task.input_ports.push_back(std::move(port));
    }
    void source_input(ComputationPartition &task, uint32_t port, const FixedSource &source, const PhysicalSourcePartition &split) {
        append_fixed_source_inputs(task.inputs, task.input_ports, {source.ranges, source.empty},
            split, source.parquet_read_schema, port);
    }
    // This is a compile-time computation/partition contract record. Region
    // planning below determines schedulable Stage boundaries before returning.
    void computation(const PhysicalNode &node) {
        require(next_computation <= 10000, "Stage count limit");
        PhysicalComputation stage; stage.id = next_computation++;
        auto requested = request(node);
        requested.hash_lineage = hash_lineage_outputs.count({node.id(),node.outputs().front().port}) != 0;
        public_result(requested, {node.id(), node.outputs().front().port});
        std::vector<FragmentPortBinding> ports; register_computation(stage, requested, ports);
        const OutputRef ref{node.id(), node.outputs().front().port};
        const auto &rdd = partitioned.output(ref);
        PhysicalStageOutput output; output.rdd = rdd.id; output.stage = stage.id;
        for (auto partition : rdd.partitions) {
            ComputationPartition task; task.id = partition;
            if (requested.source) {
                const auto split = std::find_if(rdd.source_partitions.begin(), rdd.source_partitions.end(),
                    [&](const PhysicalSourcePartition &s) { return s.id == partition; });
                require(split != rdd.source_partitions.end(), "source split missing");
                source_input(task, ports.front().native_port, prepared.plan().sources().at(*requested.source), *split);
            } else for (const auto &port : ports) {
                const auto in = std::find_if(node.inputs().begin(), node.inputs().end(),
                    [&](const InputPort &i) { return i.port == port.physical_port; });
                const auto &parent = result.outputs.at(in->producer);
                // RDD owns same-partition and replicated-domain mappings.
                // An already exchanged probe is not implicitly a Narrow read.
                const auto reads = partitioned.reads(ref, port.physical_port, partition);
                require(reads.size() == 1 && !reads.front().bucket,
                    "compute input requires one declared logical parent partition");
                const auto dependency = std::find_if(rdd.inputs.begin(), rdd.inputs.end(),
                    [&](const PhysicalRDDDependency &d) { return d.port == port.physical_port; });
                require(dependency != rdd.inputs.end(), "missing declared RDD input dependency");
                if (dependency->replicated_input)
                    require(parent.read_kind == PartitionReadKind::Broadcast &&
                        parent.partitions.size() == 1 && parent.partitions.count(0),
                        "replicated input requires one complete Broadcast domain");
                input(task, port.native_port, parent, reads.front().partition);
                if(rdd.cartesian_inputs) task.input_ports.back().kind=PartitionReadKind::PartitionPairs;
            }
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            output.partitions[partition] = {{stage.id, task.id, 0, 0}};
            stage.partitions.push_back(std::move(task));
        }
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, node.description().regions, ports});
        result.computations.push_back(std::move(stage));
    }
    bool range_exchange(const ExchangeNode &node) {
        const auto &spec = node.parameters();
        const auto producer = node.inputs().front().producer;
        const auto &producer_node = prepared.plan().node(producer.node);
        const OutputRef ref{node.id(), node.outputs().front().port};
        bool bounds_gather = false;
        if (spec.mode == ExchangeMode::Gather) {
            for (const auto &entry : prepared.plan().nodes())
                for (const auto &input : entry.second->inputs())
                    if (input.producer == ref && entry.second->kind() == PhysicalNodeKind::RangeBounds)
                        bounds_gather = true;
        }
        const bool bounds_broadcast = spec.mode == ExchangeMode::Broadcast &&
            producer_node.kind() == PhysicalNodeKind::RangeBounds;
        const bool range_route = spec.mode == ExchangeMode::Range;
        if (!bounds_gather && !bounds_broadcast && !range_route) return false;
        const auto &mapping = node.inputs().front();
        const auto &physical = prepared.plan().output(producer).columns;
        if (mapping.columns.size() != physical.size())
            throw PhysicalCapabilityUnavailable("Range layout cannot project its producer payload");
        for (const auto &binding : mapping.bindings)
            if (binding.source_ordinal != binding.target_ordinal)
                throw PhysicalCapabilityUnavailable("Range layout cannot permute its producer payload");
        if (range_route && !spec.fixed_range_bounds) {
            require(producer_node.kind() == PhysicalNodeKind::RangeRoute,
                "Range Exchange must realize an explicit Route output");
            const auto &route = dynamic_cast<const RangeRouteNode &>(producer_node).parameters();
            require(spec.bounds && *spec.bounds == route.bounds && spec.buckets == route.buckets,
                "Range Exchange/Route bounds or bucket count differs");
            size_t consumers = 0;
            for (const auto &entry : prepared.plan().nodes())
                for (const auto &input : entry.second->inputs()) if (input.producer == producer) ++consumers;
            require(consumers == 1, "Range Route output layout has another direct consumer");
        }
        const auto &parent = result.outputs.at(producer);
        require(parent.read_kind == PartitionReadKind::Narrow, "Range layout requires evaluated narrow producer");
        const auto found = std::find_if(result.computations.begin(), result.computations.end(),
            [&](const PhysicalComputation &stage) { return stage.id == parent.stage; });
        require(found != result.computations.end() && found->exchanges.empty(),
            "Range layout requires one previously unassigned output layout");
        require(next_exchange <= 10000, "Range Exchange count limit");
        const auto exchange_id = next_exchange++;
        uint32_t key = 0;
        if (range_route) {
            const auto &columns = producer_node.outputs().front().columns;
            const auto routed_value=spec.fixed_range_bounds?spec.range_order.front().value.value:
                dynamic_cast<const RangeRouteNode &>(producer_node).parameters().bucket_output;
            const auto bucket = std::find_if(columns.begin(), columns.end(),
                [&](const PhysicalColumn &column) { return column.value == routed_value; });
            require(bucket != columns.end(), "Range Route hidden bucket missing");
            key = static_cast<uint32_t>(bucket - columns.begin()) + 1;
            result.execution.partition_count = std::max(result.execution.partition_count, spec.buckets);
        }
        found->exchanges = {{exchange_id, parent.port, range_route ? ExchangeKind::Range :
            bounds_broadcast ? ExchangeKind::Broadcast : ExchangeKind::Gather, range_route ? spec.buckets : 1, key}};
        if (range_route) for (auto &task : found->partitions) {
            require(task.output_ports.size() == 1 && task.output_ports.front().port == parent.port,
                "Range Route has unexpected output ports");
            task.output_ports = {{parent.port, OutputLayout::Range, spec.buckets, 0, key}};
        }
        PhysicalStageOutput output;
        output.rdd = partitioned.output(ref).id; output.stage = parent.stage; output.port = parent.port;
        output.exchange = exchange_id;
        output.read_kind = range_route ? PartitionReadKind::Shuffle :
            bounds_broadcast ? PartitionReadKind::Broadcast : PartitionReadKind::Gather;
        output.shared_maps = PhysicalStageOutput::SharedMaps{static_cast<uint32_t>(found->partitions.size()),
            found->partitions.empty()?0:std::min_element(found->partitions.begin(),found->partitions.end(),[](const auto &a,const auto &b) {return a.id < b.id;})->id};
        for (auto destination : partitioned.output(ref).partitions) output.partitions.emplace(destination,std::vector<ProducerPartition>{});
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), found->id, {}, {}});
        return true;
    }
    void union_all(const UnionAllNode &node) {
        require(next_computation <= 10000 && !node.inputs().empty(), "UnionAll Stage/input limit");
        const auto ref = OutputRef{node.id(), node.outputs().front().port};
        const auto &rdd = partitioned.output(ref);
        auto requested = request(node);
        if(!rdd.concatenated_inputs) {
            requested.union_phase=UnionFragmentPhase::PartitionLocal;
            requested.node.regions.clear();public_result(requested,ref);
            PhysicalComputation stage;stage.id=next_computation++;
            std::vector<FragmentPortBinding> ports;register_computation(stage,requested,ports);
            PhysicalStageOutput output;output.rdd=rdd.id;output.stage=stage.id;
            for(auto partition:rdd.partitions) {
                ComputationPartition task;task.id=partition;
                for(const auto &port:ports) {
                    const auto reads = partitioned.reads(ref, port.physical_port, partition);
                    if (reads.empty()) {
                        PlanInputPort empty;empty.port=port.native_port;empty.kind=PartitionReadKind::Source;
                        empty.inputs.push_back(task.inputs.size());PlanInput value;value.empty=true;
                        task.inputs.push_back(std::move(value));task.input_ports.push_back(std::move(empty));
                        continue;
                    }
                    require(reads.size() == 1 && !reads.front().bucket,
                        "partition-local Union input does not name one complete branch partition");
                    const auto branch = std::find_if(node.inputs().begin(), node.inputs().end(),
                        [&](const auto &value) { return value.port == port.physical_port; });
                    require(branch != node.inputs().end(), "partition-local Union branch missing");
                    input(task, port.native_port, result.outputs.at(branch->producer), reads.front().partition);
                }
                task.output_ports={{0,OutputLayout::Single,1,0,0}};
                output.partitions[partition]={{stage.id,task.id,0,0}};
                stage.partitions.push_back(std::move(task));
            }
            result.outputs.emplace(ref,std::move(output));
            result.traces.push_back({node.id(),stage.id,{},ports,UnionFragmentPhase::PartitionLocal});
            result.computations.push_back(std::move(stage));return;
        }
        // Normalize each branch occurrence with its own source schema and slot
        // mapping. The final Union stage can then expose one result-stage domain.
        const auto &columns = node.outputs().front().columns;
        std::map<uint32_t, PhysicalStageOutput> normalized;
        for (size_t side = 0; side < node.inputs().size(); ++side) {
            const auto &branch = node.inputs()[side];
            require(branch.columns.size() == columns.size(), "UnionAll input/output width differs");
            for (size_t i = 0; i < columns.size(); ++i)
                require(branch.columns[i].type.EqualsIncludingCollation(columns[i].type) &&
                    (!branch.columns[i].nullable || columns[i].nullable),
                    "UnionAll input/output type or nullability differs");
            require(next_computation <= 10000, "UnionAll branch Stage limit");
            auto adapter_request = request(node);
            auto selected = std::move(adapter_request.inputs[side]);
            adapter_request.inputs.clear();
            adapter_request.inputs.push_back(std::move(selected));
            adapter_request.node.regions.clear();
            adapter_request.union_phase = UnionFragmentPhase::BranchProjection;
            PhysicalComputation adapter; adapter.id = next_computation++;
            std::vector<FragmentPortBinding> adapter_ports;
            register_computation(adapter, adapter_request, adapter_ports);
            require(adapter_ports.size() == 1, "UnionAll branch requires one native port");
            PhysicalStageOutput output; output.stage = adapter.id;
            const auto &parent = result.outputs.at(branch.producer);
            for (auto partition : partitioned.output(branch.producer).partitions) {
                ComputationPartition task; task.id = partition;
                input(task, adapter_ports.front().native_port, parent, partition);
                task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
                output.partitions[partition] = {{adapter.id, task.id, 0, 0}};
                adapter.partitions.push_back(std::move(task));
            }
            normalized.emplace(branch.port, std::move(output));
            result.traces.push_back({node.id(), adapter.id, {}, adapter_ports, UnionFragmentPhase::BranchProjection});
            result.computations.push_back(std::move(adapter));
        }
        requested.inputs.resize(1);
        requested.node.regions.clear();
        requested.union_phase = UnionFragmentPhase::Concatenate;
        auto &common = requested.inputs.front();
        common.columns = columns;
        common.source_columns = columns;
        common.bindings.clear();
        common.ordering.clear();
        for (size_t i = 0; i < columns.size(); ++i)
            common.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), columns[i].value});
        common.schema = physical_wire_schema(columns);
        public_result(requested, ref);
        require(next_computation <= 10000, "UnionAll concatenation Stage limit");
        PhysicalComputation stage; stage.id = next_computation++;
        std::vector<FragmentPortBinding> ports; register_computation(stage, requested, ports);
        require(ports.size() == 1, "UnionAll identity requires one native port");
        PhysicalStageOutput output; output.rdd = rdd.id; output.stage = stage.id;
        for (auto partition : rdd.partitions) {
            ComputationPartition task; task.id = partition;
            size_t owners = 0;
            for (const auto &branch : node.inputs()) {
                const auto reads = partitioned.reads(ref, branch.port, partition);
                if (reads.empty()) continue;
                require(++owners == 1 && reads.size() == 1 && !reads.front().bucket,
                    "UnionAll partition does not own one complete branch partition");
                input(task, ports.front().native_port, normalized.at(branch.port), reads.front().partition);
                // Branch occurrence is the coverage domain, even when two
                // branches reference the same producer dataset.
                task.input_ports.back().read_group = branch.port;
            }
            require(owners == 1, "UnionAll partition has no branch owner");
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            output.partitions[partition] = {{stage.id, task.id, 0, 0}};
            stage.partitions.push_back(std::move(task));
        }
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, {}, ports, UnionFragmentPhase::Concatenate});
        result.computations.push_back(std::move(stage));
    }
    bool exchange_writer(const ExchangeNode &node, uint32_t key, const std::vector<uint32_t> &keys) {
        const auto producer = node.inputs().front().producer;
        const auto &producer_node = prepared.plan().node(producer.node);
        // A shared boundary explicitly retains an independently readable result.
        if (producer == prepared.plan().result().root ||
            producer_node.kind() == PhysicalNodeKind::SharedBoundary) return false;
        size_t consumers = 0;
        for (const auto &entry : prepared.plan().nodes())
            for (const auto &input : entry.second->inputs())
                if (input.producer == producer) ++consumers;
        if (consumers != 1) return false;
        const auto &mapping = node.inputs().front();
        const auto &columns = prepared.plan().output(producer).columns;
        // A writer consumes the computation's actual slots. Projection/permutation
        // needs an encoded computation; never reinterpret those slots as identity.
        if (mapping.bindings.size() != columns.size() || mapping.columns.size() != columns.size() ||
            physical_wire_schema(columns) != physical_wire_schema(node.outputs().front().columns)) return false;
        for (const auto &binding : mapping.bindings)
            if (binding.source_ordinal != binding.target_ordinal ||
                columns.at(binding.source_ordinal).value != binding.value ||
                node.outputs().front().columns.at(binding.target_ordinal).value != binding.value) return false;
        const auto &parent = result.outputs.at(producer);
        if (parent.read_kind != PartitionReadKind::Narrow || parent.port != 0) return false;
        auto stage = std::find_if(result.computations.begin(), result.computations.end(),
            [&](const PhysicalComputation &value) { return value.id == parent.stage; });
        if (stage == result.computations.end() || !stage->exchanges.empty() ||
            stage->partitions.size() != parent.partitions.size()) return false;
        for (const auto &task : stage->partitions) {
            const auto partition = parent.partitions.find(task.id);
            if (partition == parent.partitions.end() || partition->second.size() != 1) return false;
            const auto &coordinate = partition->second.front();
            if (coordinate.stage_id != stage->id || coordinate.task_id != task.id || coordinate.partition || coordinate.port ||
                task.output_ports.size() != 1 || task.output_ports.front().port ||
                task.output_ports.front().layout != OutputLayout::Single || task.output_ports.front().partition) return false;
        }
        const auto &spec = node.parameters();
        const auto exchange_id = next_exchange++;
        const bool hash = spec.mode == ExchangeMode::Hash;
        const bool round_robin = spec.mode == ExchangeMode::RoundRobin;
        const auto kind = hash ? ExchangeKind::Hash : round_robin ? ExchangeKind::RoundRobin :
            spec.mode == ExchangeMode::Broadcast ? ExchangeKind::Broadcast : ExchangeKind::Gather;
        stage->exchanges = {{exchange_id, 0, kind, hash || round_robin ? spec.buckets : 1, key, keys}};
        for (auto &task : stage->partitions)
            task.output_ports = {{0, hash ? OutputLayout::Hash : round_robin ? OutputLayout::RoundRobin : OutputLayout::Single,
                hash || round_robin ? spec.buckets : 1, 0, key, keys}};
        const OutputRef ref{node.id(), node.outputs().front().port};
        PhysicalStageOutput output; output.rdd = partitioned.output(ref).id;
        output.stage = stage->id; output.exchange = exchange_id;
        output.read_kind = hash || round_robin ? PartitionReadKind::Shuffle :
            spec.mode == ExchangeMode::Broadcast ? PartitionReadKind::Broadcast : PartitionReadKind::Gather;
        output.shared_maps = PhysicalStageOutput::SharedMaps{static_cast<uint32_t>(stage->partitions.size()),
            std::min_element(stage->partitions.begin(),stage->partitions.end(),[](const auto &a,const auto &b) {return a.id < b.id;})->id};
        for (auto destination : partitioned.output(ref).partitions) output.partitions.emplace(destination,std::vector<ProducerPartition>{});
        result.outputs.erase(producer);
        result.inline_outputs.emplace(producer, node.id());
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage->id, {}, {}});
        return true;
    }
    void exchange(const ExchangeNode &node) {
        require(next_computation <= 10000 && next_exchange <= 10000, "Exchange Stage count limit");
        if (range_exchange(node)) return;
        const auto &spec = node.parameters();
        const bool round_robin = spec.mode == ExchangeMode::RoundRobin;
        const bool partitioned_exchange = spec.mode == ExchangeMode::Hash || round_robin;
        if (!partitioned_exchange && spec.mode != ExchangeMode::Gather && spec.mode != ExchangeMode::Broadcast)
            throw PhysicalCapabilityUnavailable("Stage Exchange mode is not connected");
        uint32_t key = 0;
        std::vector<uint32_t> keys;
        if (spec.mode == ExchangeMode::Hash) {
            require(!spec.keys.empty() && spec.hash && spec.hash->engine_version == "v2.0.0" &&
                spec.hash->algorithm == "duckdb_hash" && spec.hash->bucket_mapping == "unsigned_hash_modulo",
                "unsupported selected Hash writer contract");
            const auto &columns = node.outputs().front().columns;
            for (const auto &value : spec.keys) {
                // Equal ValueIds may occur in several output slots. Preserve
                // the selected occurrence when the Exchange keeps its slot.
                const auto selected = value.ordinal<columns.size() && columns[value.ordinal].value==value.value ?
                    columns.begin()+value.ordinal : std::find_if(columns.begin(), columns.end(),
                    [&](const PhysicalColumn &column) { return column.value == value.value; });
                require(selected != columns.end(), "Hash Exchange output omits its selected key");
                keys.push_back(static_cast<uint32_t>(selected - columns.begin()) + 1);
            }
            if (keys.size() == 1) { key = keys.front(); keys.clear(); }
            result.execution.partition_count = std::max(result.execution.partition_count, spec.buckets);
        }
        if (round_robin) result.execution.partition_count = std::max(result.execution.partition_count, spec.buckets);
        if (exchange_writer(node, key, keys)) return;
        const auto producer = node.inputs().front().producer;
        const auto &parent = result.outputs.at(producer);
        auto requested = request(node);
        // The map side applies the selected input projection to each already
        // evaluated parent partition. Destination reads live in the output mapping.
        PhysicalComputation stage; stage.id = next_computation++;
        std::vector<FragmentPortBinding> ports; register_computation(stage, requested, ports);
        require(ports.size() == 1, "Exchange map requires one input");
        const auto exchange_id = next_exchange++;
        const auto exchange_kind = spec.mode == ExchangeMode::Hash ? ExchangeKind::Hash : round_robin ? ExchangeKind::RoundRobin :
            spec.mode == ExchangeMode::Broadcast ? ExchangeKind::Broadcast : ExchangeKind::Gather;
        stage.exchanges = {{exchange_id, 0, exchange_kind,
            partitioned_exchange ? spec.buckets : 1, key, keys}};
        const OutputRef ref{node.id(), node.outputs().front().port};
        PhysicalStageOutput output; output.rdd = partitioned.output(ref).id; output.stage = stage.id; output.exchange = exchange_id;
        output.read_kind = partitioned_exchange ? PartitionReadKind::Shuffle :
            spec.mode == ExchangeMode::Broadcast ? PartitionReadKind::Broadcast : PartitionReadKind::Gather;
        for (auto partition : partitioned.output(producer).partitions) {
            ComputationPartition task; task.id = partition; input(task, ports.front().native_port, parent, partition);
            task.output_ports = {{0, spec.mode == ExchangeMode::Hash ? OutputLayout::Hash : round_robin ? OutputLayout::RoundRobin : OutputLayout::Single,
                partitioned_exchange ? spec.buckets : 1, 0, key, keys}};
            stage.partitions.push_back(std::move(task));
        }
        output.shared_maps = PhysicalStageOutput::SharedMaps{static_cast<uint32_t>(stage.partitions.size()),
            std::min_element(stage.partitions.begin(),stage.partitions.end(),[](const auto &a,const auto &b) {return a.id < b.id;})->id};
        for (auto destination : partitioned.output(ref).partitions) output.partitions.emplace(destination,std::vector<ProducerPartition>{});
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, {}, ports}); result.computations.push_back(std::move(stage));
    }
};
class PhysicalLoweringVisitor final : public UnavailablePhysicalNodeVisitor {
    static ComputationContext &get(VisitContext &c) { return static_cast<ComputationContext &>(c); }
public:
#define COMPUTE(Name) void visit(const Name##Node &node, VisitContext &c) override { get(c).computation(node); }
    COMPUTE(Source) COMPUTE(Empty) COMPUTE(PartitionLocal) COMPUTE(HashPartitionedJoin)
    COMPUTE(PartialAggregate) COMPUTE(MergeAggregate) COMPUTE(FinalAggregate) COMPUTE(ClosedSubquery)
    COMPUTE(CompleteAggregate) COMPUTE(Sort) COMPUTE(Limit)
    COMPUTE(SingleJoin) COMPUTE(GroupingSetsAggregate)
    COMPUTE(BroadcastJoin)
    COMPUTE(PartitionedNestedLoopJoin)
    COMPUTE(SharedBoundary) COMPUTE(SharedRead) COMPUTE(TopN)
    COMPUTE(GlobalRank) COMPUTE(Offset) COMPUTE(RangeBounds) COMPUTE(RangeSummary) COMPUTE(RangeRoute)
    COMPUTE(Distinct) COMPUTE(OrderedDistinct) COMPUTE(SetOperation) COMPUTE(Window) COMPUTE(WindowGroupLimit)
#undef COMPUTE
    void visit(const ValuesNode &node, VisitContext &c) override {
        get(c).computation(node);
    }
    void visit(const GeneratorNode &node, VisitContext &c) override {
        get(c).computation(node);
    }
    void visit(const UnionAllNode &node, VisitContext &c) override { get(c).union_all(node); }
    void visit(const SingleRegionNode &node, VisitContext &c) override {
        const auto &spec = node.parameters();
        const bool closed_native = spec.reason == SingleRegionReason::ClosedNativeRegion &&
            (spec.semantic_families == std::vector<std::string>{"grouping_sets_state"} ||
            spec.semantic_families == std::vector<std::string>{"grouping_sets_input"} ||
            spec.semantic_families == std::vector<std::string>{"compressed_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"private_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"});
        const bool evaluation = spec.reason == SingleRegionReason::ClosedEvaluation &&
            (spec.semantic_families == std::vector<std::string>{"evaluation_demand"} ||
            spec.semantic_families == std::vector<std::string>{"aggregate_demand"});
        if (!closed_native && !evaluation && (spec.reason != SingleRegionReason::SourceFree || !node.inputs().empty()))
            throw PhysicalCapabilityUnavailable("Stage SingleRegion family is not connected");
        get(c).computation(node);
    }
    void visit(const ExchangeNode &node, VisitContext &c) override { get(c).exchange(node); }
};
} // namespace
LoweringResult lower_physical_stages(const PreparedPhysicalPlan &prepared,
        const PartitionedPhysicalPlan &partitioned, const NativeFragmentFactory &factory,
        const PhysicalStageLoweringOptions &options,
        const PhysicalExchangeReusePlan *reuse, const ExchangeReuseProofVerifier &verify) {
    return lemo::diagnose_compilation("ep.stages",__FILE__,__LINE__,[&] { return "plan_id="+std::to_string(prepared.plan().identity().plan.value)+" revision="+std::to_string(prepared.plan().identity().revision); },[&]() -> LoweringResult {
    require(bool(factory), "missing native fragment factory"); validate_physical_rdd_graph(prepared, partitioned.graph());
    if(reuse)validate_physical_exchange_reuse(prepared,partitioned,*reuse,verify);
    ComputationContext context(prepared, partitioned); PhysicalLoweringVisitor visitor;
    std::set<NodeId> done;
    std::vector<std::pair<NodeId, bool>> stack{{prepared.plan().result().root.node, false}};
    while (!stack.empty()) {
        auto item = stack.back(); stack.pop_back(); if (done.count(item.first)) continue;
        const auto &node = prepared.plan().node(item.first);
        const OutputRef ref{node.id(),node.outputs().front().port};
        const auto alias=reuse ? reuse->references().find(ref) : std::map<OutputRef,OutputRef>::const_iterator{};
        if(reuse && alias!=reuse->references().end()) {
            if(!item.second) {
                stack.push_back({item.first,true});
                if(!done.count(alias->second.node))stack.push_back({alias->second.node,false});
            } else {
                auto output=context.result.outputs.at(alias->second);
                output.rdd=partitioned.output(ref).id; // Logical occurrence retains its own Dataset/RDD identity.
                context.result.outputs.emplace(ref,std::move(output));
                context.result.reused_exchanges.emplace(ref,alias->second);
                PhysicalStageTrace trace;trace.node=node.id();trace.stage=context.result.outputs.at(ref).stage;
                context.result.traces.push_back(std::move(trace));
                done.insert(item.first);
            }
            continue; // Do not expand the duplicate producer's original ancestors.
        }
        if (!item.second) {
            stack.push_back({item.first, true});
            for (auto input = node.inputs().rbegin(); input != node.inputs().rend(); ++input)
                if (!done.count(input->producer.node)) stack.push_back({input->producer.node, false});
        } else { node.accept(visitor, context); done.insert(item.first); }
    }
    for(const auto &entry:prepared.plan().nodes())if(!done.count(entry.first))context.result.pruned_nodes.insert(entry.first);
    const auto &root = context.result.outputs.at(prepared.plan().result().root);
    if (root.read_kind != PartitionReadKind::Narrow)
        throw PhysicalCapabilityUnavailable("terminal Exchange requires an explicit physical result computation");
    context.result.execution.result_stage = root.stage; context.result.execution.result_port = root.port;
    auto regions = [&] { StartupTrace timing("master","stages.region_select"); return plan_execution_regions(std::move(context.result), prepared); }();
    auto compiled = [&] { StartupTrace timing("master","stages.region_compile"); return compile_execution_regions(std::move(regions), factory); }();
    auto result = [&] { StartupTrace timing("master","stages.task_expand"); return expand_execution_tasks(std::move(compiled)); }();
    if (options.adaptive_coalesce) {
        StartupTrace timing("master","stages.shuffle_analysis");
        for (auto &stage : result.execution.stages) {
            stage.shuffle_reads = analyze_physical_shuffle_reads(result.execution, stage).groups;
        }
    }
    if (options.describe_exchange_reuse) result.execution.strategy_reason += *options.describe_exchange_reuse ?
        " / exchange-reuse applied=" + std::to_string(result.reused_exchanges.size()) +
            " pruned-nodes=" + std::to_string(result.pruned_nodes.size()) : " / exchange-reuse disabled";
    PlanValidationReuse validation_reuse;
    { StartupTrace timing("master","stages.plan_validate");
        (void)validate_plan_reusing(result.execution, nullptr, result.validation, validation_reuse); }
    return result;

    });
}
} // namespace lemo::physical
