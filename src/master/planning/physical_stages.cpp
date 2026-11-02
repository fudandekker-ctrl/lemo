#include "cspark/plan/physical_lowering.hpp"
#include <algorithm>
#include <set>

namespace cspark::physical {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw InvalidPhysicalPlan("Stage lowering: " + message);
}
struct StageContext : VisitContext {
    const PreparedPhysicalPlan &prepared;
    const PartitionedPhysicalPlan &partitioned;
    const NativeFragmentFactory &factory;
    const PhysicalStageLoweringOptions &options;
    LoweringResult result;
    uint32_t next_stage = 1, next_exchange = 1;
    std::set<OutputRef> hash_lineage_outputs;
    StageContext(const PreparedPhysicalPlan &p, const PartitionedPhysicalPlan &r, const NativeFragmentFactory &f,
                 const PhysicalStageLoweringOptions &o)
        : prepared(p), partitioned(r), factory(f), options(o) {
        result.identity = p.plan().identity(); result.session = p.plan().session(); result.result = p.plan().result();
        result.execution.partition_rule = PartitionRule::DuckDBHash;
        result.execution.partition_count = 1;
        result.execution.strategy_reason = "explicit physical plan / materialized regions";
        // Only consumers that actually omit an Exchange need persisted lineage.
        // Ordinary terminal Joins keep their existing fragment/protocol contract.
        std::vector<OutputRef> pending;
        for(const auto &entry:p.plan().nodes()) if(entry.second->kind()==PhysicalNodeKind::HashPartitionedJoin)
            for(const auto &input:entry.second->inputs()) pending.push_back(input.producer);
        while(!pending.empty()) {
            const auto ref=pending.back();pending.pop_back();const auto &node=p.plan().node(ref.node);
            if(node.kind()!=PhysicalNodeKind::PartitionLocal && node.kind()!=PhysicalNodeKind::HashPartitionedJoin)continue;
            if(!hash_lineage_outputs.insert(ref).second)continue;
            for(const auto &input:node.inputs())pending.push_back(input.producer);
        }
        for (const auto &source : p.plan().sources())
            if (source.second.snapshot) result.execution.snapshots.push_back(*source.second.snapshot);
    }
    FragmentRequest request(const PhysicalNode &node) {
        FragmentRequest r; r.identity = result.identity; r.session = result.session;
        r.kind = node.kind(); r.node = node.description();
        r.selected_node = node.with_inputs(node.inputs());
        r.output_schema = physical_wire_schema(node.outputs().front().columns);
        for (const auto &input : node.inputs()) {
            const auto &parent = prepared.plan().output(input.producer).columns;
            require(input.bindings.size() == input.columns.size(), "incomplete physical boundary mapping");
            std::set<uint32_t> targets;
            for (const auto &binding : input.bindings) {
                require(binding.source_ordinal < parent.size() && binding.target_ordinal < input.columns.size() &&
                    targets.insert(binding.target_ordinal).second, "invalid physical boundary slot");
                const auto &source = parent[binding.source_ordinal];
                const auto &target = input.columns[binding.target_ordinal];
                require(binding.value == source.value && source.value == target.value && source.type == target.type &&
                    source.nullable == target.nullable && source.role == target.role &&
                    source.comparison.domain == target.comparison.domain &&
                    source.comparison.collation == target.comparison.collation &&
                    source.comparison.nulls_equal == target.comparison.nulls_equal &&
                    source.comparison.nans_equal == target.comparison.nans_equal,
                    "physical boundary changes value/type/nullability/comparison");
            }
            r.inputs.push_back({input.port, input.producer, input.columns, physical_wire_schema(parent), {}, parent, input.bindings});
        }
        for (const auto &required : node.required_inputs()) {
            auto input = std::find_if(r.inputs.begin(), r.inputs.end(), [&](const FragmentInput &i) { return i.port == required.port; });
            require(input != r.inputs.end(), "unknown required fragment input"); input->ordering = required.ordering;
        }
        if (node.kind() == PhysicalNodeKind::HashPartitionedJoin) {
            const auto &spec = dynamic_cast<const HashPartitionedJoinNode &>(node).parameters();
            r.partition_keys = {{node.inputs()[0].port, spec.keys.front().left.ordinal},
                {node.inputs()[1].port, spec.keys.front().right.ordinal}};
        }
        if (node.kind() == PhysicalNodeKind::BroadcastJoin) {
            const auto &spec = dynamic_cast<const BroadcastJoinNode &>(node).parameters();
            require(spec.join.keys.size() == 1, "Broadcast Join requires one selected key");
            r.partition_keys = {{node.inputs()[0].port, spec.join.keys.front().left.ordinal},
                {node.inputs()[1].port, spec.join.keys.front().right.ordinal}};
            r.broadcast = PhysicalBroadcastPorts{spec.build_port, spec.probe_port};
        }
        if (node.kind() == PhysicalNodeKind::PartitionedNestedLoopJoin) {
            const auto &spec = dynamic_cast<const PartitionedNestedLoopJoinNode &>(node).parameters();
            r.broadcast = PhysicalBroadcastPorts{spec.replicated_port,spec.stream_port};
        }
        if (node.kind() == PhysicalNodeKind::CompleteAggregate) {
            const auto &spec = dynamic_cast<const CompleteAggregateNode &>(node).parameters();
            r.aggregate_states = spec.states;
            for (const auto &key : spec.groups) r.partition_keys.push_back({node.inputs().front().port, key.ordinal});
        }
        if (node.kind() == PhysicalNodeKind::PartialAggregate)
            r.aggregate_states = dynamic_cast<const PartialAggregateNode &>(node).parameters().states;
        if (node.kind() == PhysicalNodeKind::MergeAggregate)
            r.aggregate_states = dynamic_cast<const MergeAggregateNode &>(node).parameters().states;
        if (node.kind() == PhysicalNodeKind::FinalAggregate)
            r.aggregate_states = dynamic_cast<const FinalAggregateNode &>(node).parameters().states;
        if (node.kind() == PhysicalNodeKind::GroupingSetsAggregate)
            r.grouping_sets = dynamic_cast<const GroupingSetsAggregateNode &>(node).parameters();
        if (node.kind() == PhysicalNodeKind::Source) r.source = dynamic_cast<const SourceNode &>(node).parameters().source;
        if (node.kind() == PhysicalNodeKind::Sort && node.description().regions.empty())
            r.synthetic_order = dynamic_cast<const SortNode &>(node).parameters();
        if (node.kind() == PhysicalNodeKind::TopN) {
            const auto &spec = dynamic_cast<const TopNNode &>(node).parameters();
            if (spec.slice.role != SliceRole::GlobalFinal || !spec.slice.limit)
                throw PhysicalCapabilityUnavailable("Stage TopN only supports selected GlobalFinal computation");
            NativeTopNContract selected{NativeTopNRole::Global, *spec.slice.limit, spec.slice.offset, {}};
            for (const auto &key : spec.order.keys)
                selected.keys.push_back({key.value.ordinal, key.descending, key.nulls_first});
            r.topn = std::move(selected);
        }
        const auto range_keys = [](const SortKeys &order) {
            std::vector<NativeTopNKey> keys;
            for (const auto &key : order) keys.push_back({key.value.ordinal, key.descending, key.nulls_first});
            return keys;
        };
        if (node.kind() == PhysicalNodeKind::RangeBounds) {
            const auto &spec = dynamic_cast<const RangeBoundsNode &>(node).parameters();
            r.range = NativeRangeContract{NativeRangeRole::Bounds, spec.buckets, node.inputs().front().port, 0, 0,
                range_keys(spec.order)};
        } else if (node.kind() == PhysicalNodeKind::RangeRoute) {
            const auto &spec = dynamic_cast<const RangeRouteNode &>(node).parameters();
            const auto &columns = node.outputs().front().columns;
            const auto bucket = std::find_if(columns.begin(), columns.end(),
                [&](const PhysicalColumn &column) { return column.value == spec.bucket_output; });
            require(bucket != columns.end() && bucket + 1 == columns.end(), "Range bucket must be the final hidden slot");
            r.range = NativeRangeContract{NativeRangeRole::Route, spec.buckets, node.inputs()[0].port,
                node.inputs()[1].port, static_cast<uint32_t>(bucket - columns.begin()), range_keys(spec.order)};
        } else if (node.kind() == PhysicalNodeKind::Sort) {
            const auto &parent = prepared.plan().node(node.inputs().front().producer.node);
            if (parent.kind() == PhysicalNodeKind::Exchange &&
                dynamic_cast<const ExchangeNode &>(parent).parameters().mode == ExchangeMode::Range) {
                const auto &exchange = dynamic_cast<const ExchangeNode &>(parent).parameters();
                const auto &spec = dynamic_cast<const SortNode &>(node).parameters();
                const auto &columns = node.inputs().front().columns;
                require(!columns.empty() && columns.back().role == ValueRole::Bucket,
                    "Range Sort input has no final hidden bucket");
                r.range = NativeRangeContract{NativeRangeRole::Sort, exchange.buckets, node.inputs().front().port,
                    0, static_cast<uint32_t>(columns.size() - 1), range_keys(spec.keys)};
            }
        }
        return r;
    }
    void encode(PlanStage &stage, const FragmentRequest &request, std::vector<FragmentPortBinding> &ports) {
        auto encoded = factory(request); validate_native_task_fragment(encoded.fragment);
        require(encoded.fragment.output_schema == request.output_schema, "factory changed output schema");
        require(encoded.ports.size() == encoded.fragment.sources.size(), "factory port/source dimensions");
        std::set<uint32_t> physical_ports, native_ports;
        for (const auto &port : encoded.ports) {
            require(physical_ports.insert(port.physical_port).second && native_ports.insert(port.native_port).second,
                "duplicate fragment port mapping");
            const auto source = std::find_if(encoded.fragment.sources.begin(), encoded.fragment.sources.end(),
                [&](const NativeTaskSource &s) { return s.port == port.native_port; });
            require(source != encoded.fragment.sources.end(), "factory mapped unknown native source");
            if (!request.source) {
                const auto input = std::find_if(request.inputs.begin(), request.inputs.end(),
                    [&](const FragmentInput &i) { return i.port == port.physical_port; });
                require(input != request.inputs.end() && input->schema == source->schema, "factory changed input schema");
            } else require(port.physical_port == 0, "Source requires physical read port zero");
        }
        require(encoded.ports.size() == (request.source ? 1 : request.inputs.size()), "factory changed input arity");
        if (!request.partition_keys.empty()) {
            std::vector<NativeHashKey> expected;
            for (const auto &key : request.partition_keys) {
                const auto port = std::find_if(encoded.ports.begin(), encoded.ports.end(),
                    [&](const FragmentPortBinding &p) { return p.physical_port == key.port; });
                require(port != encoded.ports.end(), "key has no encoded port"); expected.push_back({port->native_port, key.field + 1});
            }
            const auto scope = request.broadcast ? NativePartitionScope::BroadcastJoin :
                request.kind == PhysicalNodeKind::HashPartitionedJoin ? NativePartitionScope::HashJoin : NativePartitionScope::HashAggregate;
            require(encoded.fragment.partitioning.scope == scope && encoded.fragment.partitioning.keys == expected,
                "native codec qualification differs from selected physical keys");
        }
        if(request.kind==PhysicalNodeKind::WindowGroupLimit)
            require(encoded.fragment.partitioning.scope==NativePartitionScope::PartialWindow,"native codec changed local window candidate domain");
        if (request.kind == PhysicalNodeKind::PartitionedNestedLoopJoin)
            require(encoded.fragment.partitioning.scope == NativePartitionScope::PartitionedNestedLoopJoin &&
                encoded.fragment.partitioning.keys.empty(), "native codec changed non-equi distribution");
        if (request.broadcast) {
            const auto native_port = [&](uint32_t physical_port) {
                const auto found = std::find_if(encoded.ports.begin(), encoded.ports.end(),
                    [&](const FragmentPortBinding &p) { return p.physical_port == physical_port; });
                require(found != encoded.ports.end(), "Broadcast role has no native port");
                return found->native_port;
            };
            const NativeBroadcastJoin expected{native_port(request.broadcast->build_port),
                native_port(request.broadcast->probe_port)};
            require(encoded.fragment.partitioning.broadcast && *encoded.fragment.partitioning.broadcast == expected,
                "native codec changed Broadcast build/probe roles");
        }
        if (request.topn)
            require(encoded.fragment.topn && *encoded.fragment.topn == *request.topn,
                "native codec changed selected TopN role/order/limit/offset");
        if (request.range) {
            auto expected = *request.range;
            const auto native_port = [&](uint32_t physical_port) {
                const auto found = std::find_if(encoded.ports.begin(), encoded.ports.end(),
                    [&](const FragmentPortBinding &p) { return p.physical_port == physical_port; });
                require(found != encoded.ports.end(), "Range role has no native port");
                return found->native_port;
            };
            expected.data_port = native_port(expected.data_port);
            if (expected.role == NativeRangeRole::Route) expected.bounds_port = native_port(expected.bounds_port);
            require(encoded.fragment.range && *encoded.fragment.range == expected,
                "native codec changed selected Range factory contract");
        }
        ports = std::move(encoded.ports); stage.native_fragment = std::move(encoded.fragment);
    }
    void input(PlanTask &task, uint32_t native_port, const PhysicalStageOutput &parent, uint32_t partition) {
        PlanInputPort port; port.port = native_port; port.kind = parent.read_kind; port.exchange = parent.exchange;
        for (const auto &producer : parent.partitions.at(partition)) {
            port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
            PlanInput in; in.producer = producer; task.inputs.push_back(std::move(in));
        }
        require(!port.inputs.empty(), "dependency has no producer coordinates");
        task.input_ports.push_back(std::move(port));
    }
    void source_input(PlanTask &task, uint32_t port, const FixedSource &source, const PhysicalSourcePartition &split) {
        PlanInputPort read; read.port = port; read.kind = PartitionReadKind::Source;
        for (const auto &slice : split.slices) {
            const auto &fixed = source.ranges.at(slice.range);
            PlanInput input;
            input.uri = fixed.location.find("://") == std::string::npos ?
                "file://" + std::filesystem::absolute(fixed.location).lexically_normal().string() : fixed.location;
            const auto range = slice.rows ? slice.rows : fixed.rows;
            if (range) input.range = ParquetReadRange{range->begin, range->end};
            read.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(std::move(input));
        }
        if (source.empty) {
            PlanInput input; input.empty = true;
            read.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(std::move(input));
        }
        task.input_ports.push_back(std::move(read));
    }
    void public_result(FragmentRequest &requested, OutputRef ref) {
        const auto &contract = prepared.plan().result();
        if (!(ref == contract.root)) return;
        const auto &internal = requested.node.outputs.front().columns;
        require(contract.bindings.size() == contract.columns.size(), "incomplete public output mapping");
        requested.output_schema = physical_wire_schema(contract.columns);
        for (size_t i = 0; i < contract.columns.size(); ++i) {
            const auto binding = std::find_if(contract.bindings.begin(), contract.bindings.end(),
                [&](const SlotBinding &b) { return b.target_ordinal == i; });
            require(binding != contract.bindings.end() && binding->source_ordinal < internal.size() &&
                binding->value == contract.columns[i].value && internal[binding->source_ordinal].value == binding->value,
                "invalid public result slot mapping");
            requested.output_schema[i].name = contract.columns[i].name;
        }
        requested.public_result = true;
        requested.result_bindings = contract.bindings;
        // Public metadata is a result view. Internal ValueIds and proofs remain unchanged.
        validate_schema(requested.output_schema);
    }
    void computation(const PhysicalNode &node) {
        require(next_stage <= 10000, "Stage count limit");
        PlanStage stage; stage.id = next_stage++;
        auto requested = request(node);
        requested.hash_lineage = hash_lineage_outputs.count({node.id(),node.outputs().front().port}) != 0;
        public_result(requested, {node.id(), node.outputs().front().port});
        std::vector<FragmentPortBinding> ports; encode(stage, requested, ports);
        const OutputRef ref{node.id(), node.outputs().front().port};
        const auto &rdd = partitioned.output(ref);
        PhysicalStageOutput output; output.rdd = rdd.id; output.stage = stage.id;
        for (auto partition : rdd.partitions) {
            PlanTask task; task.id = partition;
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
            }
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            output.partitions[partition] = {{stage.id, task.id, 0, 0}};
            stage.tasks.push_back(std::move(task));
        }
        // First AQE slice: unary Hash consumers with a proven native grouping
        // or row-local contract. Other physical algorithms retain their layout.
        if (options.adaptive_coalesce && (node.kind() == PhysicalNodeKind::CompleteAggregate || node.kind() == PhysicalNodeKind::PartitionLocal) &&
            ports.size() == 1 && stage.tasks.size() > 1 &&
            stage.tasks.front().input_ports.front().kind == PartitionReadKind::Shuffle &&
            (stage.native_fragment->partitioning.scope == NativePartitionScope::HashAggregate ||
             stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal)) {
            PhysicalCoalesceRead read;
            read.plan = result.identity.plan.value; read.node = node.id().value;
            read.buckets = static_cast<uint32_t>(stage.tasks.size());
            for (uint32_t i = 0; i <= read.buckets; ++i) read.boundaries.push_back(i);
            stage.physical_read = std::move(read);
        }
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, node.description().regions, ports});
        result.execution.stages.push_back(std::move(stage));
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
        if (range_route) {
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
        const auto found = std::find_if(result.execution.stages.begin(), result.execution.stages.end(),
            [&](const PlanStage &stage) { return stage.id == parent.stage; });
        require(found != result.execution.stages.end() && found->exchanges.empty(),
            "Range layout requires one previously unassigned output layout");
        require(next_exchange <= 10000, "Range Exchange count limit");
        const auto exchange_id = next_exchange++;
        uint32_t key = 0;
        if (range_route) {
            const auto &columns = producer_node.outputs().front().columns;
            const auto &route = dynamic_cast<const RangeRouteNode &>(producer_node).parameters();
            const auto bucket = std::find_if(columns.begin(), columns.end(),
                [&](const PhysicalColumn &column) { return column.value == route.bucket_output; });
            require(bucket != columns.end(), "Range Route hidden bucket missing");
            key = static_cast<uint32_t>(bucket - columns.begin()) + 1;
            result.execution.partition_count = std::max(result.execution.partition_count, spec.buckets);
        }
        found->exchanges = {{exchange_id, parent.port, range_route ? ExchangeKind::Range :
            bounds_broadcast ? ExchangeKind::Broadcast : ExchangeKind::Gather, range_route ? spec.buckets : 1, key}};
        if (range_route) for (auto &task : found->tasks) {
            require(task.output_ports.size() == 1 && task.output_ports.front().port == parent.port,
                "Range Route has unexpected output ports");
            task.output_ports = {{parent.port, OutputLayout::Range, spec.buckets, 0, key}};
        }
        PhysicalStageOutput output;
        output.rdd = partitioned.output(ref).id; output.stage = parent.stage; output.port = parent.port;
        output.exchange = exchange_id;
        output.read_kind = range_route ? PartitionReadKind::Shuffle :
            bounds_broadcast ? PartitionReadKind::Broadcast : PartitionReadKind::Gather;
        for (auto destination : partitioned.output(ref).partitions)
            for (const auto &task : found->tasks)
                output.partitions[destination].push_back({found->id, task.id, range_route ? destination : 0, parent.port});
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), found->id, {}, {}});
        return true;
    }
    void union_all(const UnionAllNode &node) {
        require(next_stage <= 10000 && !node.inputs().empty(), "UnionAll Stage/input limit");
        const auto ref = OutputRef{node.id(), node.outputs().front().port};
        const auto &rdd = partitioned.output(ref);
        auto requested = request(node);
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
            require(next_stage <= 10000, "UnionAll branch Stage limit");
            auto adapter_request = request(node);
            auto selected = std::move(adapter_request.inputs[side]);
            adapter_request.inputs.clear();
            adapter_request.inputs.push_back(std::move(selected));
            adapter_request.node.regions.clear();
            adapter_request.union_phase = UnionFragmentPhase::BranchProjection;
            PlanStage adapter; adapter.id = next_stage++;
            std::vector<FragmentPortBinding> adapter_ports;
            encode(adapter, adapter_request, adapter_ports);
            require(adapter_ports.size() == 1, "UnionAll branch requires one native port");
            PhysicalStageOutput output; output.stage = adapter.id;
            const auto &parent = result.outputs.at(branch.producer);
            for (auto partition : partitioned.output(branch.producer).partitions) {
                PlanTask task; task.id = partition;
                input(task, adapter_ports.front().native_port, parent, partition);
                task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
                output.partitions[partition] = {{adapter.id, task.id, 0, 0}};
                adapter.tasks.push_back(std::move(task));
            }
            normalized.emplace(branch.port, std::move(output));
            result.traces.push_back({node.id(), adapter.id, {}, adapter_ports, UnionFragmentPhase::BranchProjection});
            result.execution.stages.push_back(std::move(adapter));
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
        require(next_stage <= 10000, "UnionAll concatenation Stage limit");
        PlanStage stage; stage.id = next_stage++;
        std::vector<FragmentPortBinding> ports; encode(stage, requested, ports);
        require(ports.size() == 1, "UnionAll identity requires one native port");
        PhysicalStageOutput output; output.rdd = rdd.id; output.stage = stage.id;
        for (auto partition : rdd.partitions) {
            PlanTask task; task.id = partition;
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
            stage.tasks.push_back(std::move(task));
        }
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, {}, ports, UnionFragmentPhase::Concatenate});
        result.execution.stages.push_back(std::move(stage));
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
        auto stage = std::find_if(result.execution.stages.begin(), result.execution.stages.end(),
            [&](const PlanStage &value) { return value.id == parent.stage; });
        if (stage == result.execution.stages.end() || !stage->exchanges.empty() ||
            stage->tasks.size() != parent.partitions.size()) return false;
        for (const auto &task : stage->tasks) {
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
        const auto kind = hash ? ExchangeKind::Hash :
            spec.mode == ExchangeMode::Broadcast ? ExchangeKind::Broadcast : ExchangeKind::Gather;
        stage->exchanges = {{exchange_id, 0, kind, hash ? spec.buckets : 1, key, keys}};
        for (auto &task : stage->tasks)
            task.output_ports = {{0, hash ? OutputLayout::Hash : OutputLayout::Single,
                hash ? spec.buckets : 1, 0, key, keys}};
        const OutputRef ref{node.id(), node.outputs().front().port};
        PhysicalStageOutput output; output.rdd = partitioned.output(ref).id;
        output.stage = stage->id; output.exchange = exchange_id;
        output.read_kind = hash ? PartitionReadKind::Shuffle :
            spec.mode == ExchangeMode::Broadcast ? PartitionReadKind::Broadcast : PartitionReadKind::Gather;
        for (auto destination : partitioned.output(ref).partitions)
            for (const auto &task : stage->tasks)
                output.partitions[destination].push_back({stage->id, task.id, hash ? destination : 0, 0});
        result.outputs.erase(producer);
        result.inline_outputs.emplace(producer, node.id());
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage->id, {}, {}});
        return true;
    }
    void exchange(const ExchangeNode &node) {
        require(next_stage <= 10000 && next_exchange <= 10000, "Exchange Stage count limit");
        if (range_exchange(node)) return;
        const auto &spec = node.parameters();
        if (spec.mode != ExchangeMode::Hash && spec.mode != ExchangeMode::Gather && spec.mode != ExchangeMode::Broadcast)
            throw PhysicalCapabilityUnavailable("Stage Exchange mode is not connected");
        uint32_t key = 0;
        std::vector<uint32_t> keys;
        if (spec.mode == ExchangeMode::Hash) {
            require(!spec.keys.empty() && spec.hash && spec.hash->engine_version == "v2.0.0" &&
                spec.hash->algorithm == "duckdb_hash" && spec.hash->bucket_mapping == "unsigned_hash_modulo",
                "unsupported selected Hash writer contract");
            const auto &columns = node.outputs().front().columns;
            for (const auto &value : spec.keys) {
                const auto selected = std::find_if(columns.begin(), columns.end(),
                    [&](const PhysicalColumn &column) { return column.value == value.value; });
                require(selected != columns.end(), "Hash Exchange output omits its selected key");
                keys.push_back(static_cast<uint32_t>(selected - columns.begin()) + 1);
            }
            if (keys.size() == 1) { key = keys.front(); keys.clear(); }
            result.execution.partition_count = std::max(result.execution.partition_count, spec.buckets);
        }
        if (exchange_writer(node, key, keys)) return;
        const auto producer = node.inputs().front().producer;
        const auto &parent = result.outputs.at(producer);
        auto requested = request(node);
        // The map side applies the selected input projection to each already
        // evaluated parent partition. Destination reads live in the output mapping.
        PlanStage stage; stage.id = next_stage++;
        std::vector<FragmentPortBinding> ports; encode(stage, requested, ports);
        require(ports.size() == 1, "Exchange map requires one input");
        const auto exchange_id = next_exchange++;
        const auto exchange_kind = spec.mode == ExchangeMode::Hash ? ExchangeKind::Hash :
            spec.mode == ExchangeMode::Broadcast ? ExchangeKind::Broadcast : ExchangeKind::Gather;
        stage.exchanges = {{exchange_id, 0, exchange_kind,
            spec.mode == ExchangeMode::Hash ? spec.buckets : 1, key, keys}};
        const OutputRef ref{node.id(), node.outputs().front().port};
        PhysicalStageOutput output; output.rdd = partitioned.output(ref).id; output.stage = stage.id; output.exchange = exchange_id;
        output.read_kind = spec.mode == ExchangeMode::Hash ? PartitionReadKind::Shuffle :
            spec.mode == ExchangeMode::Broadcast ? PartitionReadKind::Broadcast : PartitionReadKind::Gather;
        for (auto partition : partitioned.output(producer).partitions) {
            PlanTask task; task.id = partition; input(task, ports.front().native_port, parent, partition);
            task.output_ports = {{0, spec.mode == ExchangeMode::Hash ? OutputLayout::Hash : OutputLayout::Single,
                spec.mode == ExchangeMode::Hash ? spec.buckets : 1, 0, key, keys}};
            stage.tasks.push_back(std::move(task));
        }
        for (auto destination : partitioned.output(ref).partitions)
            for (const auto &task : stage.tasks)
                output.partitions[destination].push_back({stage.id, task.id, spec.mode == ExchangeMode::Hash ? destination : 0, 0});
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, {}, ports}); result.execution.stages.push_back(std::move(stage));
    }
};
// Build Stage boundaries from actual dependencies. This is compiler-only:
// no output is published and no Attempt exists while a narrow region is folded.
void compose_narrow_stages(LoweringResult &result, const PreparedPhysicalPlan &prepared,
                          const NativeFragmentComposer &compose) {
    if (!compose) return;
    auto &plan = result.execution;
    std::set<uint32_t> protected_stages;
    for (const auto &trace : result.traces) {
        const auto kind = prepared.plan().node(trace.node).kind();
        if (kind == PhysicalNodeKind::SharedBoundary || kind == PhysicalNodeKind::SharedRead ||
            kind == PhysicalNodeKind::ClosedSubquery || kind == PhysicalNodeKind::SingleRegion)
            protected_stages.insert(trace.stage);
    }
    size_t joined = 0;
    while (true) {
        std::map<uint32_t, std::set<uint32_t>> consumers;
        for (const auto &stage : plan.stages) for (const auto &task : stage.tasks)
            for (const auto &input : task.inputs) if (input.producer)
                consumers[input.producer->stage_id].insert(stage.id);
        bool changed = false;
        for (size_t ci = 0; ci < plan.stages.size() && !changed; ++ci) {
            const auto &child = plan.stages[ci];
            if (!child.native_fragment || !child.native_variants.empty() || child.tasks.empty() || protected_stages.count(child.id)) continue;
            for (const auto &port : child.tasks.front().input_ports) {
                if (port.kind != PartitionReadKind::Narrow || port.read_group || port.inputs.size() != 1) continue;
                const auto &ref = child.tasks.front().inputs.at(port.inputs.front()).producer;
                if (!ref) continue;
                const auto pi = std::find_if(plan.stages.begin(), plan.stages.end(),
                    [&](const PlanStage &stage) { return stage.id == ref->stage_id; });
                if (pi == plan.stages.end() || pi->id == plan.result_stage || protected_stages.count(pi->id) ||
                    !pi->native_fragment || !pi->native_variants.empty() || !pi->exchanges.empty() || pi->table_output ||
                    consumers[pi->id] != std::set<uint32_t>{child.id} || pi->tasks.size() != child.tasks.size() ||
                    (pi->physical_read && child.physical_read)) continue;
                std::map<uint32_t, const PlanTask *> parents;
                for (const auto &task : pi->tasks) parents.emplace(task.id, &task);
                std::map<uint32_t, uint32_t> mapping;
                std::set<uint32_t> used;
                bool legal = true;
                for (const auto &task : child.tasks) {
                    const auto input = std::find_if(task.input_ports.begin(), task.input_ports.end(),
                        [&](const PlanInputPort &p) { return p.port == port.port; });
                    if (input == task.input_ports.end() || input->kind != PartitionReadKind::Narrow ||
                        input->read_group || input->inputs.size() != 1) { legal = false; break; }
                    const auto &producer = task.inputs.at(input->inputs.front()).producer;
                    if (!producer || producer->stage_id != pi->id || producer->partition || producer->port ||
                        !parents.count(producer->task_id) || !used.insert(producer->task_id).second) { legal = false; break; }
                    mapping.emplace(task.id, producer->task_id);
                }
                if (!legal || used.size() != parents.size()) continue;
                const auto fused = compose(*pi->native_fragment, *child.native_fragment, port.port);
                if (!fused) continue;
                auto replacement = child;
                replacement.native_fragment = fused->fragment;
                if (pi->physical_read) replacement.physical_read = pi->physical_read;
                if (!replacement.exchanges.empty() || fused->fragment.sources.size() != 1 ||
                    (fused->fragment.partitioning.scope != NativePartitionScope::RowLocal &&
                     fused->fragment.partitioning.scope != NativePartitionScope::HashAggregate))
                    replacement.physical_read.reset();
                for (auto &task : replacement.tasks) {
                    const auto original = task;
                    const auto &parent = *parents.at(mapping.at(task.id));
                    if (parent.partition_id || std::any_of(parent.input_ports.begin(),parent.input_ports.end(),
                        [](const auto &input) { return input.read_group.has_value(); }))
                        task.partition_id = parent.partition_id.value_or(parent.id);
                    task.inputs.clear(); task.input_ports.clear();
                    auto append = [&](const PlanTask &source, const auto &ports, uint32_t removed) {
                        for (const auto &old : source.input_ports) {
                            if (old.port == removed) continue;
                            auto input = old; input.port = ports.at(old.port); input.inputs.clear();
                            for (auto index : old.inputs) {
                                input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                                task.inputs.push_back(source.inputs.at(index));
                            }
                            task.input_ports.push_back(std::move(input));
                        }
                    };
                    append(*parents.at(mapping.at(task.id)), fused->producer_ports, 0);
                    append(original, fused->consumer_ports, port.port);
                }
                const auto parent_id = pi->id, child_id = child.id;
                NodeId target;
                for (const auto &trace : result.traces) if (trace.stage == child_id) target = trace.node;
                for (auto output = result.outputs.begin(); output != result.outputs.end();) {
                    if (output->second.stage == parent_id) {
                        result.inline_outputs[output->first] = target;
                        output = result.outputs.erase(output);
                    } else ++output;
                }
                for (auto &trace : result.traces) {
                    if (trace.stage != parent_id && trace.stage != child_id) continue;
                    const auto &ports = trace.stage == parent_id ? fused->producer_ports : fused->consumer_ports;
                    for (auto binding = trace.ports.begin(); binding != trace.ports.end();) {
                        const auto mapped = ports.find(binding->native_port);
                        if (mapped == ports.end()) binding = trace.ports.erase(binding);
                        else { binding->native_port = mapped->second; ++binding; }
                    }
                    trace.stage = child_id;
                }
                plan.stages[ci] = std::move(replacement);
                plan.stages.erase(std::remove_if(plan.stages.begin(), plan.stages.end(),
                    [&](const PlanStage &stage) { return stage.id == parent_id; }), plan.stages.end());
                ++joined; changed = true; break;
            }
        }
        if (!changed) break;
    }
    plan.strategy_reason += " / narrow-pipeline folded=" + std::to_string(joined);
}
// Union's partition domain concatenates parent RDD partitions. Carry the
// branch's computation as a Task variant instead of copying every branch to files.
void compose_union_stages(LoweringResult &result, const PreparedPhysicalPlan &prepared,
                         const NativeFragmentComposer &compose) {
    if (!compose) return;
    auto &plan = result.execution;
    std::set<uint32_t> protected_stages;
    for (const auto &trace : result.traces) {
        const auto kind = prepared.plan().node(trace.node).kind();
        if (kind == PhysicalNodeKind::SharedBoundary || kind == PhysicalNodeKind::SharedRead ||
            kind == PhysicalNodeKind::SingleRegion || kind == PhysicalNodeKind::ClosedSubquery)
            protected_stages.insert(trace.stage);
    }
    size_t folded = 0;
    while (true) {
        std::map<uint32_t, std::set<uint32_t>> consumers;
        for (const auto &stage : plan.stages) for (const auto &task : stage.tasks)
            for (const auto &input : task.inputs) if (input.producer)
                consumers[input.producer->stage_id].insert(stage.id);
        bool changed = false;
        for (size_t ci = 0; ci < plan.stages.size() && !changed; ++ci) {
            const auto &child = plan.stages[ci];
            if (!child.native_fragment || !child.native_variants.empty() || protected_stages.count(child.id) ||
                child.native_fragment->partitioning.scope != NativePartitionScope::RowLocal ||
                child.native_fragment->sources.size() != 1) continue;
            const auto port = child.native_fragment->sources.front().port;
            std::map<uint32_t, const PlanStage *> parents;
            std::map<std::pair<uint32_t,uint32_t>, const PlanTask *> selected;
            bool legal = true;
            for (const auto &task : child.tasks) {
                if (task.input_ports.size() != 1 || task.input_ports.front().port != port ||
                    task.input_ports.front().kind != PartitionReadKind::Narrow ||
                    !task.input_ports.front().read_group || task.input_ports.front().inputs.size() != 1) { legal = false; break; }
                const auto &ref = task.inputs.at(task.input_ports.front().inputs.front()).producer;
                if (!ref || ref->port || ref->partition) { legal = false; break; }
                const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(),
                    [&](const PlanStage &value) { return value.id == ref->stage_id; });
                if (stage == plan.stages.end() || protected_stages.count(stage->id) || stage->id == plan.result_stage ||
                    !stage->native_fragment || stage->table_output || !stage->exchanges.empty() ||
                    consumers[stage->id] != std::set<uint32_t>{child.id}) { legal = false; break; }
                const auto parent = std::find_if(stage->tasks.begin(), stage->tasks.end(),
                    [&](const PlanTask &value) { return value.id == ref->task_id; });
                if (parent == stage->tasks.end() || plan_native_fragment(*stage,*parent).partitioning.scope == NativePartitionScope::Single ||
                    !selected.emplace(std::make_pair(stage->id,parent->id), &*parent).second) { legal = false; break; }
                parents.emplace(stage->id, &*stage);
            }
            if (!legal || parents.empty()) continue;
            size_t expected = 0; for (const auto &parent : parents) expected += parent.second->tasks.size();
            if (expected != selected.size()) continue; // Shared/repeated branches remain explicit.
            auto replacement = child;
            replacement.native_variants.clear(); replacement.physical_read.reset();
            std::map<std::string,uint32_t> variants;
            std::map<std::string,FusedPhysicalFragment> compiled;
            std::map<std::tuple<uint32_t,bool,uint32_t,uint32_t>, uint32_t> groups;
            uint32_t next_group = 1;
            bool first = true;
            for (auto &task : replacement.tasks) {
                const auto &old_port = task.input_ports.front();
                const auto ref = *task.inputs.at(old_port.inputs.front()).producer;
                const auto &parent = *selected.at({ref.stage_id,ref.task_id});
                const auto &fragment = plan_native_fragment(*parents.at(ref.stage_id),parent);
                const auto signature = encode_native_task_fragment(fragment);
                auto entry = compiled.find(signature);
                if (entry == compiled.end()) {
                    const auto fused = compose(fragment,*child.native_fragment,port);
                    if (!fused) { legal = false; break; }
                    entry = compiled.emplace(signature,*fused).first;
                }
                const auto &fused = entry->second;
                const auto output_signature = encode_native_task_fragment(fused.fragment);
                auto variant = variants.find(output_signature);
                if (variant == variants.end()) {
                    uint32_t id = 0;
                    if (first) { replacement.native_fragment = fused.fragment; first = false; }
                    else {
                        if (replacement.native_variants.size() >= 128) { legal = false; break; }
                        id = static_cast<uint32_t>(replacement.native_variants.size() + 1);
                        replacement.native_variants.push_back(fused.fragment);
                    }
                    variant = variants.emplace(output_signature,id).first;
                }
                const auto branch = *old_port.read_group;
                task.inputs.clear(); task.input_ports.clear(); task.native_variant = variant->second;
                task.partition_id = parent.partition_id.value_or(parent.id);
                for (const auto &source_port : parent.input_ports) {
                    auto input = source_port; input.port = fused.producer_ports.at(source_port.port); input.inputs.clear();
                    if (input.kind != PartitionReadKind::Source) {
                        const auto key = std::make_tuple(branch,bool(source_port.read_group),source_port.read_group.value_or(0),source_port.port);
                        auto group = groups.emplace(key,next_group);
                        if (group.second) ++next_group;
                        input.read_group = group.first->second;
                    } else input.read_group.reset();
                    for (auto index : source_port.inputs) {
                        input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                        task.inputs.push_back(parent.inputs.at(index));
                    }
                    task.input_ports.push_back(std::move(input));
                }
            }
            if (!legal) continue;
            const auto child_id = child.id;
            NodeId target;
            for (const auto &trace : result.traces) if (trace.stage == child_id) target = trace.node;
            for (auto output = result.outputs.begin(); output != result.outputs.end();) {
                if (parents.count(output->second.stage)) {
                    result.inline_outputs[output->first] = target; output = result.outputs.erase(output);
                } else ++output;
            }
            for (auto &trace : result.traces) if (parents.count(trace.stage) || trace.stage == child_id) {
                trace.stage = child_id;
                // Branch variants have distinct external port maps; there is no
                // single Stage-wide native input coordinate to report.
                trace.ports.clear();
            }
            plan.stages[ci] = std::move(replacement);
            plan.stages.erase(std::remove_if(plan.stages.begin(),plan.stages.end(),
                [&](const PlanStage &stage) { return parents.count(stage.id) != 0; }),plan.stages.end());
            folded += parents.size(); changed = true;
        }
        if (!changed) break;
    }
    plan.strategy_reason += " / union-pipeline folded=" + std::to_string(folded);
}
class PhysicalLoweringVisitor final : public UnavailablePhysicalNodeVisitor {
    static StageContext &get(VisitContext &c) { return static_cast<StageContext &>(c); }
public:
#define COMPUTE(Name) void visit(const Name##Node &node, VisitContext &c) override { get(c).computation(node); }
    COMPUTE(Source) COMPUTE(Empty) COMPUTE(PartitionLocal) COMPUTE(HashPartitionedJoin)
    COMPUTE(PartialAggregate) COMPUTE(MergeAggregate) COMPUTE(FinalAggregate) COMPUTE(ClosedSubquery)
    COMPUTE(CompleteAggregate) COMPUTE(Sort) COMPUTE(Limit)
    COMPUTE(SingleJoin) COMPUTE(GroupingSetsAggregate)
    COMPUTE(BroadcastJoin)
    COMPUTE(PartitionedNestedLoopJoin)
    COMPUTE(SharedBoundary) COMPUTE(SharedRead) COMPUTE(TopN)
    COMPUTE(RangeBounds) COMPUTE(RangeRoute)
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
    require(bool(factory), "missing native fragment factory"); validate_physical_rdd_graph(prepared, partitioned.graph());
    if(reuse)validate_physical_exchange_reuse(prepared,partitioned,*reuse,verify);
    StageContext context(prepared, partitioned, factory, options); PhysicalLoweringVisitor visitor;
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
    // Exchange realization may attach an output layout to a previously lowered
    // computation. Such a stage is outside this first coalesce slice.
    if (options.adaptive_coalesce) for (auto &stage : context.result.execution.stages) {
        if (!stage.physical_read) continue;
        const auto &first = stage.tasks.front();
        const auto &producer = *first.inputs.front().producer;
        const auto parent = std::find_if(context.result.execution.stages.begin(), context.result.execution.stages.end(),
            [&](const auto &s) { return s.id == producer.stage_id; });
        const auto exchange = std::find_if(parent->exchanges.begin(), parent->exchanges.end(),
            [&](const auto &e) { return e.id == first.input_ports.front().exchange; });
        if (!stage.exchanges.empty() || exchange == parent->exchanges.end() || exchange->kind != ExchangeKind::Hash ||
            exchange->buckets != stage.physical_read->buckets) stage.physical_read.reset();
    }
    validate_plan(context.result.execution);
    if (options.narrow_pipeline) {
        compose_narrow_stages(context.result, prepared, options.compose);
        compose_union_stages(context.result, prepared, options.compose);
    }
    // Re-derive after every Stage composition. Optional read metadata is not
    // inherited by shape and cannot disappear merely because a writer is fused.
    if (options.adaptive_coalesce) for (auto &stage : context.result.execution.stages) {
        stage.physical_read.reset();
        stage.shuffle_reads = analyze_physical_shuffle_reads(context.result.execution,stage).groups;
    }
    validate_plan(context.result.execution);
    return std::move(context.result);
}
} // namespace cspark::physical
