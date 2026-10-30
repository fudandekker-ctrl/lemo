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
    LoweringResult result;
    uint32_t next_stage = 1, next_exchange = 1;
    StageContext(const PreparedPhysicalPlan &p, const PartitionedPhysicalPlan &r, const NativeFragmentFactory &f)
        : prepared(p), partitioned(r), factory(f) {
        result.identity = p.plan().identity(); result.session = p.plan().session(); result.result = p.plan().result();
        result.execution.partition_rule = PartitionRule::DuckDBHash;
        result.execution.partition_count = 1;
        result.execution.strategy_reason = "explicit physical plan / materialized regions";
        for (const auto &source : p.plan().sources())
            if (source.second.snapshot) result.execution.snapshots.push_back(*source.second.snapshot);
    }
    FragmentRequest request(const PhysicalNode &node) {
        FragmentRequest r; r.identity = result.identity; r.session = result.session;
        r.kind = node.kind(); r.node = node.description();
        r.output_schema = physical_wire_schema(node.outputs().front().columns);
        for (const auto &input : node.inputs()) {
            const auto &parent = prepared.plan().output(input.producer).columns;
            require(parent.size() == input.columns.size(), "non-positional physical boundary is not connected");
            for (const auto &binding : input.bindings)
                if (binding.source_ordinal != binding.target_ordinal)
                    throw PhysicalCapabilityUnavailable("Stage boundary slot permutation is not connected");
            for (size_t i = 0; i < parent.size(); ++i)
                require(parent[i].value == input.columns[i].value, "physical boundary ValueId/slot differs");
            r.inputs.push_back({input.port, input.producer, input.columns, physical_wire_schema(input.columns), {}});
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
        if (node.kind() == PhysicalNodeKind::CompleteAggregate) {
            const auto &spec = dynamic_cast<const CompleteAggregateNode &>(node).parameters();
            if (!spec.groups.empty()) r.partition_keys = {{node.inputs().front().port, spec.groups.front().ordinal}};
        }
        if (node.kind() == PhysicalNodeKind::Source) r.source = dynamic_cast<const SourceNode &>(node).parameters().source;
        if (node.kind() == PhysicalNodeKind::Sort && node.description().regions.empty())
            r.synthetic_order = dynamic_cast<const SortNode &>(node).parameters();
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
            const auto scope = request.kind == PhysicalNodeKind::HashPartitionedJoin ? NativePartitionScope::HashJoin : NativePartitionScope::HashAggregate;
            require(encoded.fragment.partitioning.scope == scope && encoded.fragment.partitioning.keys == expected,
                "native codec qualification differs from selected physical keys");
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
            if (fixed.location.find("://") == std::string::npos) input.file = fixed.location;
            else input.uri = fixed.location;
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
    void computation(const PhysicalNode &node) {
        require(next_stage <= 10000, "Stage count limit");
        PlanStage stage; stage.id = next_stage++;
        auto requested = request(node);
        if (OutputRef{node.id(), node.outputs().front().port} == prepared.plan().result().root) {
            const auto &contract = prepared.plan().result();
            require(contract.columns.size() == requested.output_schema.size(), "public output width differs");
            for (size_t i = 0; i < contract.columns.size(); ++i) {
                const auto binding = std::find_if(contract.bindings.begin(), contract.bindings.end(),
                    [&](const SlotBinding &b) { return b.target_ordinal == i; });
                if (binding == contract.bindings.end() || binding->source_ordinal != i)
                    throw PhysicalCapabilityUnavailable("non-positional public result mapping is not connected");
                requested.output_schema[i].name = contract.columns[i].name;
            }
            // Public aliases are encoded in the terminal fragment, never run
            // as result SQL by the coordinator. Duplicate names remain an
            // explicitly unsupported output Schema in this first slice.
            validate_schema(requested.output_schema);
        }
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
                input(task, port.native_port, result.outputs.at(in->producer), partition);
            }
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            output.partitions[partition] = {{stage.id, task.id, 0, 0}};
            stage.tasks.push_back(std::move(task));
        }
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, node.description().regions, ports});
        result.execution.stages.push_back(std::move(stage));
    }
    void exchange(const ExchangeNode &node) {
        require(next_stage <= 10000 && next_exchange <= 10000, "Exchange Stage count limit");
        const auto &spec = node.parameters();
        if (spec.mode != ExchangeMode::Hash && spec.mode != ExchangeMode::Gather)
            throw PhysicalCapabilityUnavailable("Stage Exchange mode is not connected");
        const auto producer = node.inputs().front().producer;
        const auto &parent = result.outputs.at(producer);
        auto requested = request(node);
        // The map side is an identity over each already evaluated parent
        // partition. Destination bucket reads live in the output mapping.
        requested.output_schema = physical_wire_schema(prepared.plan().output(producer).columns);
        PlanStage stage; stage.id = next_stage++;
        std::vector<FragmentPortBinding> ports; encode(stage, requested, ports);
        require(ports.size() == 1, "Exchange map requires one input");
        const auto exchange_id = next_exchange++;
        uint32_t key = 0;
        if (spec.mode == ExchangeMode::Hash) {
            require(spec.keys.size() == 1 && spec.hash && spec.hash->engine_version == "v2.0.0" &&
                spec.hash->algorithm == "duckdb_hash" && spec.hash->bucket_mapping == "unsigned_hash_modulo",
                "unsupported selected Hash writer contract");
            key = spec.keys.front().ordinal + 1;
            result.execution.partition_count = std::max(result.execution.partition_count, spec.buckets);
        }
        stage.exchanges = {{exchange_id, 0, spec.mode == ExchangeMode::Hash ? ExchangeKind::Hash : ExchangeKind::Gather,
            spec.mode == ExchangeMode::Hash ? spec.buckets : 1, key}};
        const OutputRef ref{node.id(), node.outputs().front().port};
        PhysicalStageOutput output; output.rdd = partitioned.output(ref).id; output.stage = stage.id; output.exchange = exchange_id;
        output.read_kind = spec.mode == ExchangeMode::Hash ? PartitionReadKind::Shuffle : PartitionReadKind::Gather;
        for (auto partition : partitioned.output(producer).partitions) {
            PlanTask task; task.id = partition; input(task, ports.front().native_port, parent, partition);
            task.output_ports = {{0, spec.mode == ExchangeMode::Hash ? OutputLayout::Hash : OutputLayout::Single,
                spec.mode == ExchangeMode::Hash ? spec.buckets : 1, 0, key}};
            stage.tasks.push_back(std::move(task));
        }
        for (auto destination : partitioned.output(ref).partitions)
            for (const auto &task : stage.tasks)
                output.partitions[destination].push_back({stage.id, task.id, spec.mode == ExchangeMode::Hash ? destination : 0, 0});
        result.outputs.emplace(ref, std::move(output));
        result.traces.push_back({node.id(), stage.id, {}, ports}); result.execution.stages.push_back(std::move(stage));
    }
};
class PhysicalLoweringVisitor final : public UnavailablePhysicalNodeVisitor {
    static StageContext &get(VisitContext &c) { return static_cast<StageContext &>(c); }
public:
#define COMPUTE(Name) void visit(const Name##Node &node, VisitContext &c) override { get(c).computation(node); }
    COMPUTE(Source) COMPUTE(Empty) COMPUTE(PartitionLocal) COMPUTE(HashPartitionedJoin)
    COMPUTE(CompleteAggregate) COMPUTE(Sort) COMPUTE(Limit)
#undef COMPUTE
    void visit(const SingleRegionNode &node, VisitContext &c) override {
        if (node.parameters().reason != SingleRegionReason::SourceFree || !node.inputs().empty())
            throw PhysicalCapabilityUnavailable("Stage SingleRegion is not source-free");
        get(c).computation(node);
    }
    void visit(const ExchangeNode &node, VisitContext &c) override { get(c).exchange(node); }
};
} // namespace
LoweringResult lower_physical_stages(const PreparedPhysicalPlan &prepared,
        const PartitionedPhysicalPlan &partitioned, const NativeFragmentFactory &factory) {
    require(bool(factory), "missing native fragment factory"); validate_physical_rdd_graph(prepared, partitioned.graph());
    StageContext context(prepared, partitioned, factory); PhysicalLoweringVisitor visitor;
    std::set<NodeId> done;
    std::vector<std::pair<NodeId, bool>> stack{{prepared.plan().result().root.node, false}};
    while (!stack.empty()) {
        auto item = stack.back(); stack.pop_back(); if (done.count(item.first)) continue;
        const auto &node = prepared.plan().node(item.first);
        if (!item.second) {
            stack.push_back({item.first, true});
            for (auto input = node.inputs().rbegin(); input != node.inputs().rend(); ++input)
                if (!done.count(input->producer.node)) stack.push_back({input->producer.node, false});
        } else { node.accept(visitor, context); done.insert(item.first); }
    }
    const auto &root = context.result.outputs.at(prepared.plan().result().root);
    if (root.read_kind != PartitionReadKind::Narrow)
        throw PhysicalCapabilityUnavailable("terminal Exchange requires an explicit physical result computation");
    context.result.execution.result_stage = root.stage; context.result.execution.result_port = root.port;
    validate_plan(context.result.execution);
    return std::move(context.result);
}
} // namespace cspark::physical
