#include "physical_compilation.hpp"
#include <algorithm>
#include <set>

namespace cspark::physical::compilation {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw InvalidPhysicalPlan("Physical compilation: " + message);
}
}
FragmentRequest make_fragment_request(const PreparedPhysicalPlan &prepared, const PhysicalNode &node) {
    FragmentRequest r; r.identity = prepared.plan().identity(); r.session = prepared.plan().session();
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
    if(node.kind()==PhysicalNodeKind::Distinct) {
        const auto &spec=dynamic_cast<const DistinctNode &>(node).parameters();
        if(spec.hash)r.partition_keys={{node.inputs().front().port,spec.keys.front().ordinal}};
    }
    if(node.kind()==PhysicalNodeKind::SetOperation) {
        const auto &spec=dynamic_cast<const SetOperationNode &>(node).parameters();
        if(spec.hash)for(size_t side=0;side<2;++side)r.partition_keys.push_back({node.inputs()[side].port,spec.keys[side].ordinal});
    }
    if (node.kind()==PhysicalNodeKind::Window) {
        const auto &spec=dynamic_cast<const WindowNode &>(node).parameters();
        if (spec.hash) r.partition_keys={{node.inputs().front().port,spec.partition_keys.front().ordinal}};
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
        r.range = NativeRangeContract{spec.phase==BoundsPhase::Partial?NativeRangeRole::PartialBounds:
            spec.phase==BoundsPhase::Final?NativeRangeRole::FinalBounds:NativeRangeRole::Bounds, spec.buckets, node.inputs().front().port, 0, 0,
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
void bind_public_result(const PreparedPhysicalPlan &prepared, FragmentRequest &requested, OutputRef ref) {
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
    validate_storage_schema(requested.output_schema);
}
EncodedPhysicalFragment compile_fragment(const FragmentRequest &request, const NativeFragmentFactory &factory) {
    auto encoded = factory(request);
    if(!encoded.checked || !same_native_task_fragment(encoded.checked->fragment(),encoded.fragment))
        encoded.checked=make_task_computation_base(encoded.fragment);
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
            request.kind == PhysicalNodeKind::HashPartitionedJoin ? NativePartitionScope::HashJoin :
            request.kind == PhysicalNodeKind::Window ? NativePartitionScope::HashWindow :
            request.kind == PhysicalNodeKind::Distinct ? NativePartitionScope::HashDistinct :
            request.kind == PhysicalNodeKind::SetOperation ? NativePartitionScope::HashSet : NativePartitionScope::HashAggregate;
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
    return encoded;
}
}
