#include <cmath>
#include <limits>
#include "lemo/plan/physical_nodes.hpp"
#include "lemo/duckdb/types.hpp"
#include <algorithm>
#include <limits>
#include <set>

namespace lemo::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan(message);
}
bool same_comparison(const ComparisonSemantics &a, const ComparisonSemantics &b) {
    return a.domain == b.domain && a.collation == b.collation &&
        a.nulls_equal == b.nulls_equal && a.nans_equal == b.nans_equal && a.decoded_type == b.decoded_type;
}
bool same_column(const PhysicalColumn &a, const PhysicalColumn &b) {
    return a.value == b.value && a.type.EqualsIncludingCollation(b.type) && a.nullable == b.nullable &&
        a.role == b.role && same_comparison(a.comparison, b.comparison);
}
void check_columns(const Columns &columns) {
    for (const auto &column : columns) {
        require(bool(column.value), "zero ValueId");
        require(column.type.IsComplete(), "invalid/incomplete value type");
        require(static_cast<unsigned>(column.role) <= static_cast<unsigned>(ValueRole::NativeValue),
            "invalid column role");
        require(!column.comparison.decoded_type || column.role == ValueRole::NativeValue || column.role == ValueRole::AggregateState || column.role == ValueRole::BoundsMetadata, "decoded computational type requires a private native role");
        if (column.role == ValueRole::NativeValue)
            require(column.type == duckdb::LogicalType::BLOB || column.type == duckdb::LogicalType::UUID ||
                column.type.id() == duckdb::LogicalTypeId::STRUCT,
                "private value wire type must be BLOB, UUID or restricted STRUCT");
        if (column.type.id() == duckdb::LogicalTypeId::STRUCT) {
            require(column.role == ValueRole::NativeValue || column.role == ValueRole::AggregateState || column.role==ValueRole::BoundsMetadata,
                "STRUCT storage requires a private native role");
            (void)encode_duckdb_storage_type(column.type);
        }
        if (column.role == ValueRole::AggregateState) {
            // Physical columns describe storage, not DuckDB's state alias. The
            // frozen native signature separately proves the exact state type.
            bool scalar = false;
            switch (column.type.id()) {
            case duckdb::LogicalTypeId::BOOLEAN:
            case duckdb::LogicalTypeId::TINYINT:
            case duckdb::LogicalTypeId::SMALLINT:
            case duckdb::LogicalTypeId::INTEGER:
            case duckdb::LogicalTypeId::BIGINT:
            case duckdb::LogicalTypeId::UTINYINT:
            case duckdb::LogicalTypeId::USMALLINT:
            case duckdb::LogicalTypeId::UINTEGER:
            case duckdb::LogicalTypeId::UBIGINT:
            case duckdb::LogicalTypeId::FLOAT:
            case duckdb::LogicalTypeId::DOUBLE:
            case duckdb::LogicalTypeId::DECIMAL:
            case duckdb::LogicalTypeId::DATE:
            case duckdb::LogicalTypeId::TIME:
            case duckdb::LogicalTypeId::TIMESTAMP:
            case duckdb::LogicalTypeId::TIMESTAMP_TZ:
            case duckdb::LogicalTypeId::UUID:
            case duckdb::LogicalTypeId::VARCHAR:
            case duckdb::LogicalTypeId::BLOB:
            case duckdb::LogicalTypeId::STRUCT: scalar = true; break;
            default: break;
            }
            require(scalar && !column.type.HasAlias() && !column.type.HasExtensionInfo(),
                "aggregate state wire type must be a supported scalar or BLOB");
        }
    }
}
const InputPort &input_port(const NodeDescription &node, uint32_t port) {
    for (const auto &input : node.inputs) if (input.port == port) return input;
    throw InvalidPhysicalPlan("parameter references missing input port");
}
const PhysicalColumn &check_ref(const PhysicalValueRef &ref, const NodeDescription &node) {
    require(bool(ref.value) && bool(ref.output.node), "invalid key reference");
    for (const auto &input : node.inputs) {
        if (!(input.producer == ref.output)) continue;
        for (const auto &binding : input.bindings) {
            if (binding.source_ordinal != ref.ordinal) continue;
            const auto &column = input.columns[binding.target_ordinal];
            if (column.value == ref.value) return column;
        }
    }
    throw InvalidPhysicalPlan("key references a value outside the node inputs");
}
void check_keys(const PhysicalKey &keys, const NodeDescription &node) {
    for (const auto &key : keys)
        require(check_ref(key, node).role != ValueRole::AggregateState, "aggregate state is not a comparison key");
}
void check_order(const SortKeys &keys, const NodeDescription &node) {
    for (const auto &key : keys) {
        const auto &column = check_ref(key.value, node);
        require(column.role != ValueRole::AggregateState, "aggregate state is not an ordering key");
        if (column.role == ValueRole::NativeValue) {
            const auto &type = column.comparison.decoded_type;
            require((column.type.id() == duckdb::LogicalTypeId::BLOB || column.type.id() == duckdb::LogicalTypeId::UUID) && type &&
                (type->id() == duckdb::LogicalTypeId::HUGEINT || type->id() == duckdb::LogicalTypeId::UHUGEINT),
                "encoded native ordering key has no supported computational type proof");
        }
        require(same_comparison(key.comparison, column.comparison), "sort comparison domain mismatch");
    }
}
void check_region(RegionRef ref, const NodeDescription &node) {
    require(bool(ref.session) && bool(ref.region), "zero native region identity");
    require(std::find(node.regions.begin(), node.regions.end(), ref) != node.regions.end(),
        "typed parameter region is not declared by node");
}
void check_buckets(uint32_t buckets) {
    require(buckets && buckets <= 4096, "bucket count outside physical contract");
}
void check_hash(const HashContract &hash, const std::vector<PhysicalValueRef> &keys,
                const NodeDescription &node) {
    require(!hash.engine_version.empty() && !hash.algorithm.empty() && !hash.bucket_mapping.empty(),
        "incomplete fixed hash contract");
    require(!keys.empty() && hash.key_types.size() == keys.size() &&
        hash.comparisons.size() == keys.size(), "hash signature width mismatch");
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto &column = check_ref(keys[i], node);
        require(column.role != ValueRole::AggregateState, "aggregate state is not a hash key");
        require(hash.key_types[i].EqualsIncludingCollation(column.type) && same_comparison(hash.comparisons[i], column.comparison),
            "hash type/comparison differs from key");
    }
}
void check_output_value(ValueId value, const NodeDescription &node, ValueRole role) {
    for (const auto &column : node.outputs.front().columns)
        if (column.value == value && column.role == role) return;
    throw InvalidPhysicalPlan("missing output value or incorrect output role");
}
void check_complete_domain(const NodeDescription &node) {
    for (const auto &input : node.inputs)
        require(input.domain == ConsumptionDomain::Complete, "complete native region requires complete input");
}
void check_join_type(JoinType type) {
    require(static_cast<unsigned>(type) <= static_cast<unsigned>(JoinType::Existence), "invalid JoinType");
}
void check_states(const std::vector<AggregateStateSignature> &states) {
    require(!states.empty(), "aggregate stage has no state signature");
    for (const auto &state : states) {
        require(!state.engine_version.empty() && !state.function_identity.empty() && !state.codec.empty(),
            "incomplete aggregate state signature");
        require(!state.state_columns.empty(), "aggregate state has no columns");
        check_columns(state.state_columns);
        for (const auto &column : state.state_columns)
            require(column.role == ValueRole::AggregateState, "state column has scalar role");
    }
}
} // namespace

const std::vector<NodeDescriptor> &physical_node_catalog() {
    static const std::vector<NodeDescriptor> catalog = {
#define LEMO_PHYSICAL_NODE(id, name, spec, shape, low, high) \
        {PhysicalNodeKind::name, #name, low, high},
#include "lemo/plan/physical_node_list.inc"
#undef LEMO_PHYSICAL_NODE
    };
    return catalog;
}
const NodeDescriptor &node_descriptor(PhysicalNodeKind kind) {
    for (const auto &descriptor : physical_node_catalog()) if (descriptor.kind == kind) return descriptor;
    throw InvalidPhysicalPlan("unknown physical node kind");
}
PhysicalNode::PhysicalNode(NodeDescription description, size_t minimum_inputs, size_t maximum_inputs)
    : description_(std::move(description)), minimum_inputs_(minimum_inputs), maximum_inputs_(maximum_inputs) {
    validate_common({});
}
void PhysicalNode::validate_common(const NodeValidationContext &context) const {
    const auto &node = description_;
    require(bool(node.id), "zero NodeId");
    require(node.inputs.size() >= minimum_inputs_ && node.inputs.size() <= maximum_inputs_,
        "wrong input arity");
    require(node.outputs.size() == 1, "physical catalogue nodes require one output");
    require(bool(node.outputs.front().dataset), "zero output DatasetId");
    check_columns(node.outputs.front().columns);
    std::set<uint32_t> ports;
    for (const auto &input : node.inputs) {
        require(ports.insert(input.port).second, "duplicate input port");
        require(bool(input.producer.node), "zero input producer");
        require(static_cast<unsigned>(input.kind) <= static_cast<unsigned>(InputKind::Shared) &&
            static_cast<unsigned>(input.domain) <= static_cast<unsigned>(ConsumptionDomain::ReplicatedBuild),
            "invalid input kind/domain");
        check_columns(input.columns);
        require(input.bindings.size() == input.columns.size(), "incomplete input slot mapping");
        std::set<uint32_t> targets;
        const PhysicalOutput *producer = context.resolve_output ? &context.resolve_output(input.producer) : nullptr;
        for (const auto &binding : input.bindings) {
            require(binding.target_ordinal < input.columns.size() &&
                targets.insert(binding.target_ordinal).second, "invalid/duplicate target column slot");
            const auto &target = input.columns[binding.target_ordinal];
            require(binding.value == target.value, "input slot ValueId mismatch");
            if (producer) {
                require(binding.source_ordinal < producer->columns.size(), "source column slot out of range");
                require(same_column(producer->columns[binding.source_ordinal], target),
                    "input binding changes value/type/nullability/comparison");
            }
        }
    }
    for (const auto &region : node.regions) {
        require(bool(region.session) && bool(region.region), "invalid region identity");
        if (context.session) require(region.session == *context.session, "region belongs to another session");
    }
}
void PhysicalNode::validate_replacement_inputs(const InputPorts &replacement) const {
    require(replacement.size() == inputs().size(), "with_inputs cannot change node arity");
    for (size_t i = 0; i < replacement.size(); ++i) {
        const auto &old = inputs()[i];
        const auto &next = replacement[i];
        require(old.port == next.port && old.kind == next.kind && old.domain == next.domain &&
            old.columns.size() == next.columns.size(), "with_inputs changes the input contract");
        for (size_t j = 0; j < old.columns.size(); ++j)
            require(same_column(old.columns[j], next.columns[j]), "with_inputs changes bound values");
    }
}

PhysicalKey aggregate_routing_keys(const AggregateSpec &spec) {
    if(!spec.hash)return {};
    return spec.routing_keys?*spec.routing_keys:spec.groups;
}

PhysicalKey window_routing_keys(const WindowSpec &spec) {
    if(!spec.hash) return {};
    if(spec.routing_keys)return *spec.routing_keys;
    const auto width=spec.hash->key_types.size();
    require(width && width<=spec.partition_keys.size(),"Window routing tuple width");
    return {spec.partition_keys.begin(),spec.partition_keys.begin()+width};
}

PhysicalKey distinct_routing_keys(const DistinctSpec &spec) {
    if(!spec.hash)return {};
    const auto width=spec.hash->key_types.size();
    require(width && width<=spec.keys.size(),"Distinct routing tuple width");
    return {spec.keys.begin(),spec.keys.begin()+width};
}

PhysicalKey distinct_routing_keys(const OrderedDistinctSpec &spec) {
    if(!spec.hash)return {};
    const auto width=spec.hash->key_types.size();
    require(width && width<=spec.keys.size(),"DISTINCT ON routing tuple width");
    return {spec.keys.begin(),spec.keys.begin()+width};
}

PhysicalKey set_routing_keys(const SetSpec &spec,uint32_t side) {
    if(!spec.hash)return {};
    const auto width=spec.hash->key_types.size();
    require(side<2 && width && spec.keys.size()==2*width,"Set routing tuple width");
    return {spec.keys.begin()+side*width,spec.keys.begin()+(side+1)*width};
}

bool ordinary_hash_window(const PhysicalNode &node) {
    if(node.kind()!=PhysicalNodeKind::Window || !dynamic_cast<const WindowNode &>(node).parameters().hash)return false;
    const auto state_column=[](const PhysicalColumn &column) {
        return column.role==ValueRole::AggregateState || column.type.IsAggregateState() ||
            (column.comparison.decoded_type && column.comparison.decoded_type->IsAggregateState());
    };
    for(const auto &input:node.inputs())if(std::any_of(input.columns.begin(),input.columns.end(),state_column))return false;
    for(const auto &output:node.outputs())if(std::any_of(output.columns.begin(),output.columns.end(),state_column))return false;
    return true;
}

const PhysicalKey *aggregate_group_keys(const PhysicalNode &node) {
    switch(node.kind()) {
    case PhysicalNodeKind::CompleteAggregate: return &dynamic_cast<const CompleteAggregateNode &>(node).parameters().groups;
    case PhysicalNodeKind::PartialAggregate: return &dynamic_cast<const PartialAggregateNode &>(node).parameters().groups;
    case PhysicalNodeKind::MergeAggregate: return &dynamic_cast<const MergeAggregateNode &>(node).parameters().groups;
    case PhysicalNodeKind::FinalAggregate: return &dynamic_cast<const FinalAggregateNode &>(node).parameters().groups;
    default: return nullptr;
    }
}
bool ordinary_group_aggregate(const PhysicalNode &node) {
    const auto *groups=aggregate_group_keys(node);return groups && !groups->empty();
}
bool single_group_aggregate(const PhysicalNode &node) {
    const auto *groups=aggregate_group_keys(node);return groups && groups->size()==1;
}

bool same_region_computation(const PhysicalNode &frozen, const PhysicalNode &selected) {
    const bool broadcast_conversion = frozen.kind() == PhysicalNodeKind::HashPartitionedJoin &&
        selected.kind() == PhysicalNodeKind::BroadcastJoin;
    if (frozen.kind() != selected.kind() && !broadcast_conversion) return false;
    const auto key_input = [](const PhysicalNode &node, const PhysicalValueRef &key) {
        std::pair<uint32_t,const PhysicalColumn *> result{0,nullptr};
        for (const auto &input : node.inputs()) {
            if (!(input.producer == key.output)) continue;
            for (const auto &binding : input.bindings) {
                if (binding.source_ordinal != key.ordinal || binding.value != key.value ||
                    binding.target_ordinal >= input.columns.size()) continue;
                const auto &column = input.columns[binding.target_ordinal];
                if (column.value == key.value) return std::make_pair(input.port,&column);
            }
        }
        return result;
    };
    const auto same_key = [&](const PhysicalValueRef &left, const PhysicalValueRef &right) {
        const auto a=key_input(frozen,left), b=key_input(selected,right);
        return a.second && b.second && a.first == b.first && same_column(*a.second,*b.second);
    };
    const auto same_order = [&](const SortKeys &left, const SortKeys &right) {
        if (left.size() != right.size()) return false;
        for (size_t i=0;i<left.size();++i)
            if (!same_key(left[i].value,right[i].value) || left[i].descending != right[i].descending ||
                left[i].nulls_first != right[i].nulls_first || !same_comparison(left[i].comparison,right[i].comparison)) return false;
        return true;
    };
    const auto same_keys = [&](const PhysicalKey &left, const PhysicalKey &right) {
        if (left.size() != right.size()) return false;
        for (size_t i = 0; i < left.size(); ++i)
            if (!same_key(left[i], right[i])) return false;
        return true;
    };
    if (frozen.kind() == PhysicalNodeKind::GlobalRank) {
        const auto &a=dynamic_cast<const GlobalRankNode &>(frozen).parameters();
        const auto &b=dynamic_cast<const GlobalRankNode &>(selected).parameters();
        return a.role==b.role && a.computation==b.computation && a.data_columns==b.data_columns &&
            a.functions==b.functions && same_order(a.order,b.order);
    }
    if (frozen.kind() == PhysicalNodeKind::Offset) {
        const auto &a = dynamic_cast<const OffsetNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const OffsetNode &>(selected).parameters();
        return a.role == b.role && a.offset == b.offset && a.computation == b.computation && same_order(a.order,b.order);
    }
    if (frozen.kind() == PhysicalNodeKind::ClosedSubquery) {
        const auto &a = dynamic_cast<const ClosedSubqueryNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const ClosedSubqueryNode &>(selected).parameters();
        return a.mode == b.mode && a.computation == b.computation && same_keys(a.correlation,b.correlation) &&
            a.null_aware == b.null_aware && a.reject_multiple_rows == b.reject_multiple_rows &&
            a.independent_evaluation == b.independent_evaluation && a.stream_port==b.stream_port;
    }
    if (frozen.kind() == PhysicalNodeKind::RangeSummary) {
        const auto &a = dynamic_cast<const RangeSummaryNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const RangeSummaryNode &>(selected).parameters();
        return a.bounds == b.bounds && a.buckets == b.buckets && a.algorithm == b.algorithm && same_order(a.order,b.order);
    }
    if (frozen.kind() == PhysicalNodeKind::RangeBounds) {
        const auto &a = dynamic_cast<const RangeBoundsNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const RangeBoundsNode &>(selected).parameters();
        return a.bounds == b.bounds && a.buckets == b.buckets && a.algorithm == b.algorithm && a.phase==b.phase && same_order(a.order,b.order);
    }
    if (frozen.kind() == PhysicalNodeKind::RangeRoute) {
        const auto &a = dynamic_cast<const RangeRouteNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const RangeRouteNode &>(selected).parameters();
        return a.bounds == b.bounds && a.buckets == b.buckets && a.bucket_output == b.bucket_output && a.sampled==b.sampled && same_order(a.order,b.order);
    }
    if (frozen.kind() == PhysicalNodeKind::SharedBoundary || frozen.kind() == PhysicalNodeKind::SharedRead) {
        if (frozen.kind() == PhysicalNodeKind::SharedBoundary) {
            const auto &a = dynamic_cast<const SharedBoundaryNode &>(frozen).parameters();
            const auto &b = dynamic_cast<const SharedBoundaryNode &>(selected).parameters();
            if (a.shared != b.shared || a.complete_production != b.complete_production) return false;
        } else {
            const auto &a = dynamic_cast<const SharedReadNode &>(frozen).parameters();
            const auto &b = dynamic_cast<const SharedReadNode &>(selected).parameters();
            if (a.shared != b.shared || a.occurrence != b.occurrence) return false;
        }
        if (!frozen.description().regions.empty() || !selected.description().regions.empty() ||
            frozen.inputs().size() != selected.inputs().size() || frozen.outputs().size() != selected.outputs().size()) return false;
        for (size_t i = 0; i < frozen.outputs().size(); ++i) {
            const auto &a = frozen.outputs()[i]; const auto &b = selected.outputs()[i];
            if (a.port != b.port || a.dataset != b.dataset || a.columns.size() != b.columns.size()) return false;
            for (size_t j = 0; j < a.columns.size(); ++j) if (!same_column(a.columns[j],b.columns[j])) return false;
        }
        for (size_t i = 0; i < frozen.inputs().size(); ++i) {
            const auto &a = frozen.inputs()[i]; const auto &b = selected.inputs()[i];
            if (a.port != b.port || a.kind != b.kind || a.domain != b.domain || a.columns.size() != b.columns.size()) return false;
            for (size_t j = 0; j < a.columns.size(); ++j) if (!same_column(a.columns[j],b.columns[j])) return false;
            if (a.bindings.size() != b.bindings.size()) return false;
            for (const auto &slot : a.bindings) {
                const auto match = std::find_if(b.bindings.begin(),b.bindings.end(),[&](const SlotBinding &other) {
                    return slot.target_ordinal == other.target_ordinal;
                });
                if (match == b.bindings.end() || slot.source_ordinal != match->source_ordinal || slot.value != match->value) return false;
            }
        }
        return true;
    }
    const auto same_join = [&](const JoinSpec &a, const JoinSpec &b) {
        if (a.type != b.type || !(a.predicate == b.predicate) || a.keys.size() != b.keys.size()) return false;
        for (size_t i = 0; i < a.keys.size(); ++i)
            if (a.keys[i].equality != b.keys[i].equality || !same_key(a.keys[i].left, b.keys[i].left) ||
                !same_key(a.keys[i].right, b.keys[i].right)) return false;
        // Hash codec and bucket counts are independently checked layout contracts.
        return true;
    };
    if (broadcast_conversion || frozen.kind() == PhysicalNodeKind::BroadcastJoin) {
        const auto &a = broadcast_conversion ?
            dynamic_cast<const HashPartitionedJoinNode &>(frozen).parameters() :
            dynamic_cast<const BroadcastJoinNode &>(frozen).parameters().join;
        const auto &broadcast = dynamic_cast<const BroadcastJoinNode &>(selected).parameters();
        if (!broadcast_conversion) {
            const auto &before = dynamic_cast<const BroadcastJoinNode &>(frozen).parameters();
            if (before.build_port != broadcast.build_port || before.probe_port != broadcast.probe_port) return false;
        }
        const auto &b = broadcast.join;
        if (!same_join(a,b) || a.buckets != b.buckets || !same_hash_contract(a.hash,b.hash) ||
            frozen.id() != selected.id() || frozen.inputs().size() != selected.inputs().size() ||
            frozen.outputs().size() != selected.outputs().size()) return false;
        for (size_t i=0;i<frozen.inputs().size();++i) {
            const auto &before=frozen.inputs()[i], &after=selected.inputs()[i];
            if (before.port!=after.port || before.kind!=after.kind || before.columns.size()!=after.columns.size() ||
                before.bindings.size()!=after.bindings.size() ||
                before.domain!=(broadcast_conversion ? ConsumptionDomain::CoPartitioned : after.domain) ||
                after.domain!=(after.port==broadcast.build_port ? ConsumptionDomain::ReplicatedBuild : ConsumptionDomain::PerPartition)) return false;
            for(size_t j=0;j<before.columns.size();++j)
                if(!same_column(before.columns[j],after.columns[j]))return false;
            for(size_t j=0;j<before.bindings.size();++j) {
                const auto &x=before.bindings[j], &y=after.bindings[j];
                if(x.source_ordinal!=y.source_ordinal || x.target_ordinal!=y.target_ordinal || x.value!=y.value)return false;
            }
        }
        for(size_t i=0;i<frozen.outputs().size();++i) {
            const auto &before=frozen.outputs()[i], &after=selected.outputs()[i];
            if(before.port!=after.port || before.dataset!=after.dataset || before.columns.size()!=after.columns.size())return false;
            for(size_t j=0;j<before.columns.size();++j)
                if(!same_column(before.columns[j],after.columns[j]))return false;
        }
        return true;
    }
    if (frozen.kind() == PhysicalNodeKind::HashPartitionedJoin)
        return same_join(dynamic_cast<const HashPartitionedJoinNode &>(frozen).parameters(),
            dynamic_cast<const HashPartitionedJoinNode &>(selected).parameters());
    if (frozen.kind() == PhysicalNodeKind::PartitionedNestedLoopJoin) {
        const auto &a = dynamic_cast<const PartitionedNestedLoopJoinNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const PartitionedNestedLoopJoinNode &>(selected).parameters();
        // Inner/Cross roles and Cartesian are independently validated distribution choices.
        return a.type == b.type && a.predicate == b.predicate &&
            ((a.type==JoinType::Inner || a.type==JoinType::Cross) ||
             (a.stream_port == b.stream_port && a.replicated_port == b.replicated_port));
    }
    if (frozen.kind() == PhysicalNodeKind::SingleJoin) {
        const auto &a = dynamic_cast<const SingleJoinNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const SingleJoinNode &>(selected).parameters();
        return a.type == b.type && a.predicate == b.predicate;
    }
    const auto aggregate_spec = [](const PhysicalNode &node) -> const AggregateSpec * {
        switch (node.kind()) {
        case PhysicalNodeKind::CompleteAggregate: return &dynamic_cast<const CompleteAggregateNode &>(node).parameters();
        case PhysicalNodeKind::PartialAggregate: return &dynamic_cast<const PartialAggregateNode &>(node).parameters();
        case PhysicalNodeKind::MergeAggregate: return &dynamic_cast<const MergeAggregateNode &>(node).parameters();
        case PhysicalNodeKind::FinalAggregate: return &dynamic_cast<const FinalAggregateNode &>(node).parameters();
        default: return nullptr;
        }
    };
    if (const auto *a = aggregate_spec(frozen)) {
        const auto &b = *aggregate_spec(selected);
        if (!(a->computation == b.computation) || !same_keys(a->groups,b.groups) || a->states.size() != b.states.size()) return false;
        if(bool(a->routing_keys)!=bool(b.routing_keys) ||
            (a->routing_keys && (!same_keys(*a->routing_keys,*b.routing_keys) ||
             a->buckets!=b.buckets || !a->hash || !b.hash || !same_hash_contract(*a->hash,*b.hash))))return false;
        for (size_t i = 0; i < a->states.size(); ++i) {
            const auto &x = a->states[i]; const auto &y = b.states[i];
            if (x.engine_version != y.engine_version || x.function_identity != y.function_identity ||
                x.codec != y.codec || !same_duckdb_types(x.arguments, y.arguments) || x.state_columns.size() != y.state_columns.size()) return false;
            for (size_t j = 0; j < x.state_columns.size(); ++j)
                if (x.state_columns[j].name != y.state_columns[j].name || !same_column(x.state_columns[j],y.state_columns[j])) return false;
        }
        return true;
    }
    if (frozen.kind() == PhysicalNodeKind::Empty)
        return frozen.description().regions == selected.description().regions;
    if (frozen.kind() == PhysicalNodeKind::Values) {
        const auto &a = dynamic_cast<const ValuesNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const ValuesNode &>(selected).parameters();
        return a.expression == b.expression && a.seed == b.seed && a.template_rows == b.template_rows;
    }
    if (frozen.kind() == PhysicalNodeKind::Generator) {
        const auto &a = dynamic_cast<const GeneratorNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const GeneratorNode &>(selected).parameters();
        return a.function == b.function && a.parameters == b.parameters && a.seed == b.seed &&
            a.result_type.EqualsIncludingCollation(b.result_type) && a.inclusive_end == b.inclusive_end && a.partitioned_seed == b.partitioned_seed && a.ordinality == b.ordinality;
    }
    if (frozen.kind() == PhysicalNodeKind::SingleRegion) {
        const auto &a = dynamic_cast<const SingleRegionNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const SingleRegionNode &>(selected).parameters();
        return a.reason == b.reason && a.source_partitions == b.source_partitions && a.computation == b.computation && a.closure_reason == b.closure_reason &&
            a.semantic_families == b.semantic_families;
    }
    if (frozen.kind() == PhysicalNodeKind::PartitionLocal) {
        const auto &a = dynamic_cast<const PartitionLocalNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const PartitionLocalNode &>(selected).parameters();
        if (bool(a.sample) != bool(b.sample) || (a.sample &&
            (a.sample->fraction != b.sample->fraction || a.sample->seed != b.sample->seed || a.sample->partitions != b.sample->partitions))) return false;
        if (a.steps.size() != b.steps.size() || !same_order(a.input_order, b.input_order) ||
            a.partitioned_order != b.partitioned_order || a.ordered_filter_outputs != b.ordered_filter_outputs) return false;
        for (size_t i = 0; i < a.steps.size(); ++i)
            if (a.steps[i].kind != b.steps[i].kind || !(a.steps[i].computation == b.steps[i].computation)) return false;
        return true;
    }
    if (frozen.kind() == PhysicalNodeKind::Distinct) {
        const auto &a = dynamic_cast<const DistinctNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const DistinctNode &>(selected).parameters();
        return a.full_outer_match_set==b.full_outer_match_set && a.comparison == b.comparison && same_keys(a.keys, b.keys) && a.buckets==b.buckets &&
            bool(a.hash)==bool(b.hash) && (!a.hash || same_hash_contract(*a.hash,*b.hash));
    }
    if (frozen.kind() == PhysicalNodeKind::OrderedDistinct) {
        const auto &a = dynamic_cast<const OrderedDistinctNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const OrderedDistinctNode &>(selected).parameters();
        return a.computation == b.computation && same_keys(a.keys, b.keys) &&
            same_order(a.selection_order, b.selection_order) && a.buckets==b.buckets &&
            bool(a.hash)==bool(b.hash) && (!a.hash || same_hash_contract(*a.hash,*b.hash));
    }
    if (frozen.kind() == PhysicalNodeKind::SetOperation) {
        const auto &a = dynamic_cast<const SetOperationNode &>(frozen).parameters();
        const auto &b = dynamic_cast<const SetOperationNode &>(selected).parameters();
        return a.mode == b.mode && a.all == b.all && a.comparison == b.comparison && same_keys(a.keys,b.keys) &&
            a.buckets==b.buckets && bool(a.hash)==bool(b.hash) && (!a.hash || same_hash_contract(*a.hash,*b.hash));
    }
    if (frozen.kind() == PhysicalNodeKind::Sort) {
        const auto &a=dynamic_cast<const SortNode &>(frozen).parameters();
        const auto &b=dynamic_cast<const SortNode &>(selected).parameters();
        return a.scope == b.scope && same_order(a.keys,b.keys);
    }
    if (frozen.kind() == PhysicalNodeKind::TopN) {
        const auto &a=dynamic_cast<const TopNNode &>(frozen).parameters();
        const auto &b=dynamic_cast<const TopNNode &>(selected).parameters();
        return a.order.scope==b.order.scope && same_order(a.order.keys,b.order.keys) &&
            a.slice.from_end==b.slice.from_end && a.slice.limit==b.slice.limit && a.slice.offset==b.slice.offset && a.slice.role==b.slice.role &&
            same_order(a.slice.required_order,b.slice.required_order);
    }
    if (frozen.kind() == PhysicalNodeKind::Limit) {
        const auto &a=dynamic_cast<const LimitNode &>(frozen).parameters();
        const auto &b=dynamic_cast<const LimitNode &>(selected).parameters();
        return a.from_end == b.from_end && a.limit == b.limit && a.offset == b.offset && a.role == b.role && same_order(a.required_order,b.required_order);
    }
    if (frozen.kind() == PhysicalNodeKind::WindowGroupLimit) {
        const auto &a=dynamic_cast<const WindowGroupLimitNode &>(frozen).parameters();
        const auto &b=dynamic_cast<const WindowGroupLimitNode &>(selected).parameters();
        if(!(a.computation==b.computation) || a.limit!=b.limit || a.function_ordinal!=b.function_ordinal ||
            a.function!=b.function || a.partition_keys.size()!=b.partition_keys.size() || !same_order(a.order,b.order))return false;
        for(size_t i=0;i<a.partition_keys.size();++i)if(!same_key(a.partition_keys[i],b.partition_keys[i]))return false;
        return true;
    }
    if (frozen.kind() == PhysicalNodeKind::Window) {
        const auto &a=dynamic_cast<const WindowNode &>(frozen).parameters();
        const auto &b=dynamic_cast<const WindowNode &>(selected).parameters();
        if (a.full_outer_numbering!=b.full_outer_numbering || !(a.functions == b.functions) || a.mode != b.mode || a.exclusion != b.exclusion ||
            a.start.kind != b.start.kind || !(a.start.offset == b.start.offset) ||
            a.end.kind != b.end.kind || !(a.end.offset == b.end.offset) ||
            a.partition_keys.size() != b.partition_keys.size() || !same_order(a.order,b.order) ||
            bool(a.routing_keys)!=bool(b.routing_keys) ||
            a.buckets != b.buckets || bool(a.hash) != bool(b.hash) ||
            (a.hash && !same_hash_contract(*a.hash,*b.hash))) return false;
        for (size_t i=0;i<a.partition_keys.size();++i)
            if (!same_key(a.partition_keys[i],b.partition_keys[i])) return false;
        if(a.routing_keys) {
            if(a.routing_keys->size()!=b.routing_keys->size())return false;
            for(size_t i=0;i<a.routing_keys->size();++i)
                if(!same_key(a.routing_keys->at(i),b.routing_keys->at(i)))return false;
        }
        return true;
    }
    return false;
}

namespace detail {
void validate_parameters(const SourceSpec &spec, const NodeDescription &, PhysicalNodeKind) {
    require(bool(spec.source), "zero source identity");
}
void validate_parameters(const EmptySpec &, const NodeDescription &, PhysicalNodeKind) {}
void validate_parameters(const ValuesSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    check_region(spec.expression, node);
    require(static_cast<unsigned>(spec.seed) <= static_cast<unsigned>(SeedMode::PerSeedRow), "invalid seed mode");
    require(node.inputs.size() == (spec.seed == SeedMode::Independent ? 0u : 1u), "VALUES seed arity");
    check_complete_domain(node);
}
void validate_parameters(const GeneratorSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(!spec.function.empty(), "missing generator function");
    check_region(spec.parameters, node);
    require(static_cast<unsigned>(spec.seed) <= static_cast<unsigned>(SeedMode::PerSeedRow), "invalid seed mode");
    require(node.inputs.size() == (spec.seed == SeedMode::Independent ? 0u : 1u), "generator seed arity");
    if (spec.partitioned_seed)
        require(spec.seed == SeedMode::PerSeedRow && node.inputs.size() == 1 &&
            node.inputs.front().domain == ConsumptionDomain::PerPartition, "partitioned Generator seed domain");
    else check_complete_domain(node);
    if (spec.function == "spark_expand" || spec.function == "spark_replicate_rows" || spec.function == "spark_merge_rows" ||
        spec.function == "spark_merge_target_id") {
        require(spec.partitioned_seed && !spec.ordinality && node.outputs.size() == 1 &&
            !node.outputs[0].columns.empty() && spec.result_type.id() == duckdb::LogicalTypeId::STRUCT &&
            duckdb::StructType::GetChildCount(spec.result_type) == node.outputs[0].columns.size(),
            "Expand requires a partition-local generated row schema");
        const auto &columns = node.outputs[0].columns;
        const bool row_witness = columns.size() == 1 && columns.front().role == ValueRole::RowWitness;
        if (row_witness)
            require(spec.function == "spark_expand" && columns.front().type == duckdb::LogicalType::BIGINT && !columns.front().nullable &&
                duckdb::StructType::GetChildType(spec.result_type, 0) == duckdb::LogicalType::BIGINT,
                "Expand row witness requires one non-null BIGINT generated field");
        for (size_t i = 0; i < columns.size(); ++i) {
            const auto &column = columns[i];
            require(column.role == (row_witness ? ValueRole::RowWitness : ValueRole::Business) &&
                column.type.EqualsIncludingCollation(duckdb::StructType::GetChildType(spec.result_type, i)),
                "Expand generated output type/role differs");
            for (const auto &input : node.inputs[0].columns)
                require(column.value != input.value, "Expand cannot inherit seed value identity");
        }
    }
    if (spec.ordinality) check_output_value(*spec.ordinality, node, ValueRole::Business);
}
void validate_parameters(const LocalRegionSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    if (spec.sample) {
        const auto &sample = *spec.sample;
        require(spec.steps.empty() && spec.input_order.empty() && !spec.partitioned_order &&
            spec.ordered_filter_outputs.empty() && std::isfinite(sample.fraction) && sample.fraction >= 0 && sample.fraction <= 1 && sample.seed >= 0 &&
            sample.partitions <= 10000 && uint64_t(sample.seed) <= uint64_t(INT64_MAX) -
                (sample.partitions ? sample.partitions - 1 : 0) && node.inputs.size() == 1 &&
            node.inputs[0].domain == ConsumptionDomain::PerPartition &&
            node.outputs[0].columns.size() == node.inputs[0].columns.size(),
            "invalid partition-local Bernoulli Sample contract");
        for (size_t i = 0; i < node.outputs[0].columns.size(); ++i)
            require(same_column(node.outputs[0].columns[i], node.inputs[0].columns[i]), "Sample changed an input value occurrence");
        return;
    }
    require(!spec.steps.empty(), "empty partition-local program");
    require(!spec.partitioned_order || !spec.input_order.empty(), "local ordered program has no order");
    require(node.inputs.front().domain == (spec.input_order.empty() || spec.partitioned_order ?
        ConsumptionDomain::PerPartition : ConsumptionDomain::Complete), "local program input domain");
    const auto &filter_outputs=spec.ordered_filter_outputs;
    if (!filter_outputs.empty())
        require(spec.steps.size()==1 && spec.steps[0].kind==LocalStepKind::Filter &&
            filter_outputs.size()==spec.input_order.size() &&
            node.outputs.front().columns.size()==node.inputs.front().columns.size(),
            "ordered Filter mapping requires the actual single Filter and unchanged output width");
    if (!spec.input_order.empty()) {
        require(spec.steps.size()==1,"ordered local program requires one unfused step");
        check_order(spec.input_order,node);
        const auto &output=node.outputs.front().columns;
        for (size_t i=0;i<spec.input_order.size();++i) {
            const auto &key=spec.input_order[i];
            const auto &input=check_ref(key.value,node);
            if (!filter_outputs.empty()) {
                const auto ordinal=filter_outputs[i];
                require(ordinal==key.value.ordinal && ordinal<output.size(),
                    "ordered Filter key must retain its exact input ordinal");
                const auto &retained=output[ordinal];
                const auto &input_columns=node.inputs.front().columns;
                const bool fresh=std::none_of(input_columns.begin(),input_columns.end(),
                    [&](const auto &column) { return column.value==retained.value; });
                require(same_column(input,retained) ||
                    (input.nullable && !retained.nullable && fresh &&
                     input.type.EqualsIncludingCollation(retained.type) && input.role==retained.role &&
                     input.name==retained.name && same_comparison(input.comparison,retained.comparison)),
                    "ordered Filter key changed its value or comparison contract");
                continue;
            }
            const auto retained=std::find_if(output.begin(),output.end(),
                [&](const PhysicalColumn &column) { return column.value==key.value.value; });
            require(retained!=output.end() && same_column(input,*retained),
                "ordered local program must retain its complete ordering keys");
        }
    }
    for (const auto &step : spec.steps) {
        require(static_cast<unsigned>(step.kind) <= static_cast<unsigned>(LocalStepKind::Project), "invalid local step");
        check_region(step.computation, node);
    }
}
void validate_parameters(const ExchangeSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(!spec.fixed_range_bounds || (spec.mode==ExchangeMode::Range && !spec.bounds && spec.buckets>0 &&
        spec.fixed_range_bounds->size()==size_t(spec.buckets-1)),"fixed Range partitioner has another layout/bucket count");
    if(spec.fixed_range_bounds)for(size_t i=1;i<spec.fixed_range_bounds->size();++i)
        require((*spec.fixed_range_bounds)[i-1]<(*spec.fixed_range_bounds)[i],"fixed Range boundaries are not strictly increasing");
    check_buckets(spec.buckets);
    switch (spec.mode) {
    case ExchangeMode::Hash:
        require(bool(spec.hash) && !spec.bounds && spec.range_order.empty(), "invalid Hash Exchange parameters");
        check_hash(*spec.hash, spec.keys, node); break;
    case ExchangeMode::Range:
        require(((spec.bounds && bool(*spec.bounds)) || spec.fixed_range_bounds) && !spec.hash && !spec.range_order.empty(),
            "Range Exchange has no bounds/order");
        check_keys(spec.keys, node); check_order(spec.range_order, node); break;
    case ExchangeMode::RoundRobin:
        require(spec.buckets > 1 && spec.keys.empty() && !spec.hash && !spec.bounds && spec.range_order.empty(),
            "RoundRobin requires an unkeyed multi-partition output"); break;
    case ExchangeMode::Gather:
        require(spec.buckets == 1 && spec.keys.empty() && !spec.hash && !spec.bounds && spec.range_order.empty(),
            "Gather must have a single complete output"); break;
    case ExchangeMode::Broadcast:
        require(spec.buckets == 1 && spec.keys.empty() && !spec.hash && !spec.bounds && spec.range_order.empty(),
            "Broadcast is not a hash bucket layout"); break;
    default: throw InvalidPhysicalPlan("unknown Exchange mode");
    }
}
void validate_parameters(const JoinSpec &spec, const NodeDescription &node, PhysicalNodeKind kind) {
    check_join_type(spec.type);
    require(spec.type != JoinType::Cross && !spec.keys.empty(), "Hash Join requires equality keys");
    check_region(spec.predicate, node); check_buckets(spec.buckets);
    PhysicalKey left_keys, right_keys;
    for (const auto &key : spec.keys) {
        const auto &left = check_ref(key.left, node);
        const auto &right = check_ref(key.right, node);
        require(key.left.output == node.inputs[0].producer && key.right.output == node.inputs[1].producer,
            "Join key side mismatch");
        require(left.type.EqualsIncludingCollation(right.type) && same_comparison(left.comparison, right.comparison),
            "Join equality key domains differ");
        require(static_cast<unsigned>(key.equality) <= static_cast<unsigned>(EqualityMode::NotDistinct),
            "invalid Join equality mode");
        left_keys.push_back(key.left); right_keys.push_back(key.right);
    }
    if (kind == PhysicalNodeKind::HashPartitionedJoin) {
        check_hash(spec.hash, left_keys, node); check_hash(spec.hash, right_keys, node);
        for (const auto &input : node.inputs)
            require(input.domain == ConsumptionDomain::CoPartitioned, "Hash Join requires a common partition domain");
    }
}
void validate_parameters(const BroadcastJoinSpec &spec, const NodeDescription &node, PhysicalNodeKind kind) {
    validate_parameters(spec.join, node, kind);
    require(spec.build_port != spec.probe_port, "identical broadcast build/probe ports");
    const auto &build = input_port(node, spec.build_port);
    const auto &probe = input_port(node, spec.probe_port);
    require(build.domain == ConsumptionDomain::ReplicatedBuild &&
        probe.domain == ConsumptionDomain::PerPartition, "broadcast input domains");
    const auto type = spec.join.type;
    const bool build_left = spec.build_port == node.inputs[0].port;
    require(type != JoinType::Full &&
        (!build_left || (type != JoinType::Left && type != JoinType::LeftSemi && type != JoinType::LeftAnti)) &&
        (build_left || (type != JoinType::Right && type != JoinType::RightSemi && type != JoinType::RightAnti)),
        "broadcast side cannot preserve unmatched rows");
}
void validate_parameters(const PartitionedNestedLoopJoinSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    const bool right=spec.type==JoinType::Right;
    require(spec.type==JoinType::Inner || spec.type==JoinType::Cross || spec.type==JoinType::Left || right ||
        spec.type==JoinType::LeftSemi || spec.type==JoinType::LeftAnti,"unsupported partitioned nested-loop Join semantics");
    check_region(spec.predicate,node);
    require(!spec.cartesian || spec.type==JoinType::Inner || spec.type==JoinType::Cross,"Cartesian requires Inner/Cross");
    const bool inner=spec.type==JoinType::Inner || spec.type==JoinType::Cross;
    const bool stream_left=spec.stream_port==node.inputs[0].port && spec.replicated_port==node.inputs[1].port;
    const bool stream_right=spec.stream_port==node.inputs[1].port && spec.replicated_port==node.inputs[0].port;
    require((inner ? (stream_left || (!spec.cartesian && stream_right)) : (right?stream_right:stream_left)) &&
        spec.stream_port!=spec.replicated_port,"partitioned nested-loop Join preserved side differs");
    for(const auto &input:node.inputs)
        require(input.domain==(spec.cartesian || input.port==spec.stream_port?
            ConsumptionDomain::PerPartition:ConsumptionDomain::ReplicatedBuild),"partitioned nested-loop Join domains");
}
void validate_parameters(const SingleJoinSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    check_join_type(spec.type); check_complete_domain(node);
    if (spec.predicate) check_region(*spec.predicate, node);
    else require(spec.type == JoinType::Cross, "only Cross Join may omit predicate");
}
void validate_parameters(const ClosedSubquerySpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(static_cast<unsigned>(spec.mode) <= static_cast<unsigned>(SubqueryMode::Delim), "invalid subquery mode");
    require(spec.independent_evaluation == node.inputs.empty(), "closed evaluation seed/input arity mismatch");
    check_region(spec.computation, node); check_keys(spec.correlation, node);
    if(spec.stream_port) {
        require(!spec.independent_evaluation && node.inputs.size()>=2,"partitioned subquery requires an outer and complete build inputs");
        size_t streams=0;
        for(const auto &input:node.inputs) {
            const bool stream=input.port==*spec.stream_port;streams+=stream;
            require(input.domain==(stream?ConsumptionDomain::PerPartition:ConsumptionDomain::ReplicatedBuild),"partitioned subquery input role differs");
        }
        require(streams==1,"partitioned subquery outer port missing");
    }else check_complete_domain(node);
    if (spec.mode == SubqueryMode::Scalar || spec.mode == SubqueryMode::Single)
        require(spec.reject_multiple_rows, "scalar subquery must retain cardinality error");
}
void validate_parameters(const AggregateSpec &spec, const NodeDescription &node, PhysicalNodeKind kind) {
    check_region(spec.computation, node); check_keys(spec.groups, node);
    require(!spec.routing_keys || spec.hash.has_value(),"aggregate Single cannot declare Hash routing keys");
    if(spec.routing_keys) {
        require(!spec.routing_keys->empty(),"aggregate routing tuple is empty");
        check_keys(*spec.routing_keys,node);check_buckets(spec.buckets);
        for(const auto &route:*spec.routing_keys)
            require(std::any_of(spec.groups.begin(),spec.groups.end(),
                [&](const auto &group) {
                    return route.output == group.output && route.ordinal == group.ordinal && route.value == group.value;
                }),"aggregate route is outside its logical grouping tuple");
        check_hash(*spec.hash,*spec.routing_keys,node);
    }
    if (kind==PhysicalNodeKind::PartialAggregate && spec.states.empty()) {
        require(!spec.groups.empty(), "local grouping requires nonempty keys");
        require(node.outputs.front().columns.size()==spec.groups.size(), "local grouping has non-key output");
        for(size_t i=0;i<spec.groups.size();++i)
            require(node.outputs.front().columns[i].value==spec.groups[i].value &&
                node.outputs.front().columns[i].role!=ValueRole::AggregateState,"local grouping changed key identity");
    } else if (kind != PhysicalNodeKind::CompleteAggregate || !spec.states.empty()) check_states(spec.states);
    if (spec.groups.empty() && kind != PhysicalNodeKind::PartialAggregate) check_complete_domain(node);
    if (kind == PhysicalNodeKind::CompleteAggregate && !spec.groups.empty()) {
        check_buckets(spec.buckets);
        if(spec.hash)check_hash(*spec.hash,aggregate_routing_keys(spec),node);
        else {
            require(spec.buckets==1,"complete grouped Single aggregate has multiple buckets");
            check_complete_domain(node);
        }
    }
    if (kind == PhysicalNodeKind::PartialAggregate || kind == PhysicalNodeKind::MergeAggregate ||
        kind == PhysicalNodeKind::CompleteAggregate) {
        for (const auto &state : spec.states)
            for (const auto &column : state.state_columns)
                check_output_value(column.value, node, ValueRole::AggregateState);
    }
    if (kind == PhysicalNodeKind::MergeAggregate || kind == PhysicalNodeKind::FinalAggregate) {
        bool has_state = false;
        for (const auto &column : node.inputs.front().columns) has_state |= column.role == ValueRole::AggregateState;
        require(has_state, "merge/final input has no aggregate state");
    }
    if (kind == PhysicalNodeKind::CompleteAggregate || kind == PhysicalNodeKind::FinalAggregate)
        for (const auto &column : node.outputs.front().columns) if (column.role == ValueRole::AggregateState) {
            require(kind == PhysicalNodeKind::CompleteAggregate && std::any_of(spec.states.begin(), spec.states.end(),
                [&](const AggregateStateSignature &state) { return std::any_of(state.state_columns.begin(), state.state_columns.end(),
                    [&](const PhysicalColumn &declared) { return declared.value == column.value; }); }),
                "scalar aggregate exposes an undeclared state column");
        }
}
void validate_parameters(const GroupingSetsSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    check_region(spec.aggregate.computation, node); check_keys(spec.aggregate.groups, node); check_complete_domain(node);
    require(!spec.sets.empty(), "no grouping set occurrences");
    for (const auto &set : spec.sets) {
        std::set<uint32_t> keys;
        for (auto key : set)
            require(key < spec.aggregate.groups.size() && keys.insert(key).second, "invalid grouping set key");
    }
    for (const auto &grouping : spec.grouping_functions)
        for (auto key : grouping) require(key < spec.aggregate.groups.size(), "invalid GROUPING argument");
    for (auto value : spec.synthetic_null_outputs) check_output_value(value, node, ValueRole::Business);
}
void validate_parameters(const DistinctSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    if(spec.full_outer_match_set)require(!spec.hash && spec.buckets==1 && node.inputs.size()==1 &&
        node.inputs[0].columns.size()==1 && node.inputs[0].columns[0].type==duckdb::LogicalType::BIGINT &&
        node.outputs[0].columns.size()==1 && node.outputs[0].columns[0].type==duckdb::LogicalType::BIGINT &&
        !node.outputs[0].columns[0].nullable && spec.keys.size()==1 && spec.keys[0].ordinal==0,
        "Full BNLJ match set requires its single complete BIGINT occurrence");
    check_keys(spec.keys, node); check_region(spec.comparison, node);check_buckets(spec.buckets);
    if(spec.hash) {
        require(!spec.keys.empty(),"partitioned Distinct has no complete tuple key");
        check_hash(*spec.hash,distinct_routing_keys(spec),node);
        require(node.inputs.front().domain==ConsumptionDomain::CoPartitioned,"Distinct requires complete co-partitioned groups");
    } else {require(spec.buckets==1,"Single Distinct has multiple buckets");check_complete_domain(node);}
}
void validate_parameters(const OrderedDistinctSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(!spec.keys.empty(), "DISTINCT ON has no keys");
    check_keys(spec.keys, node); check_order(spec.selection_order, node);
    check_region(spec.computation, node); check_buckets(spec.buckets);
    if(spec.hash) {
        check_hash(*spec.hash,distinct_routing_keys(spec),node);
        require(node.inputs.front().domain==ConsumptionDomain::CoPartitioned,"DISTINCT ON requires complete co-partitioned target groups");
    } else {require(spec.buckets==1,"Single DISTINCT ON has multiple buckets");check_complete_domain(node);}
}
void validate_parameters(const UnionAllSpec &, const NodeDescription &node, PhysicalNodeKind) {
    const auto &output = node.outputs.front().columns;
    for (const auto &input : node.inputs) {
        require(input.columns.size() == output.size(), "Union output width mismatch");
        for (size_t i = 0; i < output.size(); ++i)
            require(input.columns[i].type.EqualsIncludingCollation(output[i].type) &&
                (!input.columns[i].nullable || output[i].nullable), "Union output type/nullability mismatch");
    }
}
void validate_parameters(const SetSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(static_cast<unsigned>(spec.mode) <= static_cast<unsigned>(SetMode::Except), "invalid set mode");
    require(node.inputs.size()==2,"Set requires two inputs");
    check_region(spec.comparison, node);check_buckets(spec.buckets);
    if(spec.hash) {
        const auto left=set_routing_keys(spec,0);
        for(uint32_t side=0;side<2;++side) {
            const auto keys=set_routing_keys(spec,side);
            for(size_t i=0;i<keys.size();++i)
                require(keys[i].output==node.inputs[side].producer && keys[i].ordinal==left[i].ordinal,
                    "Set routing key differs from its input tuple");
            check_hash(*spec.hash,keys,node);
            require(node.inputs[side].domain==ConsumptionDomain::CoPartitioned,"Set requires complete co-partitioned groups");
        }
    } else {require(spec.keys.empty() && spec.buckets==1,"Single Set has distributed keys");check_complete_domain(node);}
    const auto &output=node.outputs.front().columns;
    for(const auto &input:node.inputs) {
        require(input.columns.size()==output.size(),"Set output width mismatch");
        for(size_t i=0;i<output.size();++i)
            require(input.columns[i].type.EqualsIncludingCollation(output[i].type),"Set output type mismatch");
    }
    for(size_t i=0;i<output.size();++i) {
        const bool nullable=spec.mode==SetMode::Except?node.inputs[0].columns[i].nullable:
            node.inputs[0].columns[i].nullable && node.inputs[1].columns[i].nullable;
        require(output[i].nullable || !nullable,"Set output requires a non-null input proof");
    }
}
void validate_parameters(const OrderSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(!spec.keys.empty(), "Sort has no ordering"); check_order(spec.keys, node);
    require(static_cast<unsigned>(spec.scope) <= static_cast<unsigned>(OrderScope::Global), "invalid order scope");
}
void validate_parameters(const GlobalRankSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(unsigned(spec.role)<=unsigned(GlobalRankPhase::Apply),"invalid GlobalRank phase");
    check_region(spec.computation,node); check_order(spec.order,node);
    require(spec.data_columns && spec.data_columns<=9996 && !spec.functions.empty() && spec.functions.size()<=10000-spec.data_columns,"GlobalRank dimensions");
    for(const auto &f:spec.functions) require(f.kind<=5 && (f.kind==5?(f.tiles && f.tiles<=uint64_t(INT64_MAX)):!f.tiles),"GlobalRank function");
    const bool apply=spec.role==GlobalRankPhase::Apply, prefix=spec.role==GlobalRankPhase::Prefix;
    require(node.inputs.size()==(apply?2u:1u),"GlobalRank arity");
    require(node.inputs[0].domain==(prefix?ConsumptionDomain::Complete:ConsumptionDomain::PerPartition),"GlobalRank input domain");
    if(apply) require(node.inputs[1].kind==InputKind::Metadata && node.inputs[1].domain==ConsumptionDomain::ReplicatedBuild,"GlobalRank metadata domain");
    const auto metadata=[&](const Columns &cols,size_t size) {
        require(cols.size()==size,"GlobalRank metadata width");
        for(const auto &c:cols)require(c.type==duckdb::LogicalType::BIGINT && !c.nullable,"GlobalRank metadata type");
    };
    const auto &out=node.outputs.front().columns;
    if(prefix) {metadata(node.inputs[0].columns,3);metadata(out,4);}
    else if(spec.role==GlobalRankPhase::Count) {require(node.inputs[0].columns.size()==spec.data_columns+4,"GlobalRank count width");metadata(out,3);}
    else {
        require(node.inputs[0].columns.size()==spec.data_columns+(apply?4:0) && out.size()==spec.data_columns+(apply?spec.functions.size():4),"GlobalRank data width");
        for(size_t i=0;i<spec.data_columns;++i)require(out[i].type==node.inputs[0].columns[i].type,"GlobalRank data type");
        for(size_t i=spec.data_columns;i<out.size();++i)require(out[i].type==((apply && (spec.functions[i-spec.data_columns].kind==3 || spec.functions[i-spec.data_columns].kind==4))?duckdb::LogicalType::DOUBLE:duckdb::LogicalType::BIGINT),"GlobalRank result type");
        if(apply) metadata(node.inputs[1].columns,4);
    }
}
void validate_parameters(const OffsetSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(spec.role == OffsetPhase::Count || spec.role == OffsetPhase::Prefix || spec.role == OffsetPhase::Apply,
        "invalid Offset phase");
    check_region(spec.computation,node);
    require(spec.offset <= uint64_t(INT64_MAX), "Offset exceeds signed row domain");
    check_order(spec.order,node);
    const bool apply = spec.role == OffsetPhase::Apply;
    require(node.inputs.size() == (apply ? 2u : 1u), "Offset phase arity mismatch");
    require(apply || spec.order.empty(), "Offset metadata phase carries business ordering");
    require(node.inputs[0].domain == (spec.role == OffsetPhase::Prefix ? ConsumptionDomain::Complete : ConsumptionDomain::PerPartition),
        "Offset input domain differs from phase");
    if (apply) require(node.inputs[1].kind == InputKind::Metadata &&
        node.inputs[1].domain == ConsumptionDomain::ReplicatedBuild, "Offset prefix is not complete replicated metadata");
    const auto metadata = [&](const Columns &columns) {
        require(columns.size() == 2 && columns[0].type == duckdb::LogicalType::BIGINT &&
            columns[1].type == duckdb::LogicalType::BIGINT && !columns[0].nullable && !columns[1].nullable,
            "Offset metadata requires two non-NULL BIGINTs");
    };
    if (!apply) metadata(node.outputs.front().columns);
    if (spec.role == OffsetPhase::Prefix) metadata(node.inputs[0].columns);
    if (apply) metadata(node.inputs[1].columns);
}
void validate_parameters(const SliceSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    check_order(spec.required_order, node);
    if (spec.from_end) require(spec.limit && spec.offset == 0 && spec.required_order.empty(), "Tail requires a bounded input-order slice");
    require(static_cast<unsigned>(spec.role) <= static_cast<unsigned>(SliceRole::GlobalFinal), "invalid slice role");
    if (spec.role == SliceRole::LocalCandidate)
        require(spec.limit && *spec.limit <= uint64_t(INT64_MAX) && spec.offset == 0 &&
            node.inputs.front().domain == ConsumptionDomain::PerPartition, "invalid local Limit contract");
    if (spec.limit) require(spec.offset <= std::numeric_limits<uint64_t>::max() - *spec.limit,
        "candidate limit+offset overflow");
}
void validate_parameters(const TopNSpec &spec, const NodeDescription &node, PhysicalNodeKind kind) {
    validate_parameters(spec.order, node, kind); validate_parameters(spec.slice, node, kind);
    require(!spec.slice.from_end, "TopN cannot use Tail semantics");
    require(spec.slice.limit && *spec.slice.limit>0 && *spec.slice.limit<=uint64_t(INT64_MAX) &&
        spec.slice.offset<=uint64_t(INT64_MAX)-*spec.slice.limit,"TopN has invalid candidate bounds");
    if(spec.slice.role==SliceRole::LocalCandidate)
        require(spec.slice.offset==0 && !spec.order.keys.empty() &&
            node.inputs.front().domain==ConsumptionDomain::PerPartition,"invalid local TopN contract");
    require((spec.slice.role == SliceRole::GlobalFinal) == (spec.order.scope == OrderScope::Global),
        "TopN ordering/role mismatch");
}
void validate_parameters(const WindowSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    if(spec.full_outer_numbering)require(!spec.hash && spec.buckets==1 && spec.partition_keys.empty() && spec.order.empty() &&
        spec.mode==WindowFrameMode::Rows && spec.start.kind==FrameBoundary::UnboundedPreceding &&
        spec.end.kind==FrameBoundary::CurrentRow && !spec.start.offset && !spec.end.offset &&
        spec.exclusion==FrameExclusion::NoOthers && node.inputs.size()==1 &&
        node.outputs[0].columns.size()==node.inputs[0].columns.size()+1 &&
        node.outputs[0].columns.back().type==duckdb::LogicalType::BIGINT && !node.outputs[0].columns.back().nullable,
        "Full BNLJ numbering requires one complete appended BIGINT identity");
    check_keys(spec.partition_keys, node); check_order(spec.order, node); check_region(spec.functions, node);
    check_buckets(spec.buckets);
    require(!spec.routing_keys || spec.hash.has_value(),"Single Window cannot declare Hash routing keys");
    if(spec.routing_keys) {
        require(!spec.routing_keys->empty(),"Window routing tuple is empty");
        check_keys(*spec.routing_keys,node);
        for(const auto &route:*spec.routing_keys)
            require(std::any_of(spec.partition_keys.begin(),spec.partition_keys.end(),
                [&](const auto &group) {
                    return route.output == group.output && route.ordinal == group.ordinal && route.value == group.value;
                }),"Window route is outside its logical grouping tuple");
    }
    if (spec.hash) {
        require(!spec.partition_keys.empty(), "partitioned Window has no partition key");
        check_hash(*spec.hash,window_routing_keys(spec),node);
        require(node.inputs.front().domain==ConsumptionDomain::CoPartitioned,
            "partitioned Window requires complete co-partitioned groups");
    } else {
        require(spec.buckets==1,"Single Window has multiple buckets");
        check_complete_domain(node);
    }
    require(static_cast<unsigned>(spec.mode) <= static_cast<unsigned>(WindowFrameMode::Groups) &&
        static_cast<unsigned>(spec.exclusion) <= static_cast<unsigned>(FrameExclusion::Ties), "invalid window mode");
    for (const auto &bound : {spec.start, spec.end}) {
        require(static_cast<unsigned>(bound.kind) <= static_cast<unsigned>(FrameBoundary::UnboundedFollowing),
            "invalid frame boundary");
        const bool needs_offset = bound.kind == FrameBoundary::Preceding || bound.kind == FrameBoundary::Following;
        require(needs_offset == bool(bound.offset), "window frame offset mismatch");
        if (bound.offset) check_region(*bound.offset, node);
    }
    require(spec.start.kind != FrameBoundary::UnboundedFollowing &&
        spec.end.kind != FrameBoundary::UnboundedPreceding, "invalid frame endpoints");
}
void validate_parameters(const WindowGroupLimitSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    check_region(spec.computation,node);
    require(spec.limit>0 && spec.limit<=uint64_t(std::numeric_limits<int32_t>::max()),"invalid WindowGroupLimit bound");
    check_keys(spec.partition_keys,node);check_order(spec.order,node);
    require(!spec.order.empty() && (spec.function=="rank" || spec.function=="dense_rank" || spec.function=="rank_dense" || spec.function=="row_number"),"invalid WindowGroupLimit ranking");
    require(node.outputs.front().columns.size()==node.inputs.front().columns.size(),"WindowGroupLimit changed input width");
    for(size_t i=0;i<node.inputs.front().columns.size();++i)
        require(same_column(node.outputs.front().columns[i],node.inputs.front().columns[i]),
                "WindowGroupLimit changed retained value/type/comparison");
}
void validate_parameters(const BoundsSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(bool(spec.bounds) && (!spec.order.empty() && (spec.algorithm==BoundsAlgorithm::SampledRangeV1 || spec.order.size()==1)), "Range bounds require one key and identity");
    require((spec.algorithm == BoundsAlgorithm::ExistingNativeRangeV1 || spec.algorithm==BoundsAlgorithm::SampledRangeV1), "unknown bounds algorithm");
    check_buckets(spec.buckets); check_order(spec.order, node);
    require(spec.phase==BoundsPhase::Direct || spec.phase==BoundsPhase::Partial || spec.phase==BoundsPhase::Final,"unknown bounds phase");
    if(spec.phase!=BoundsPhase::Partial)check_complete_domain(node);
    else require(node.inputs.front().domain==ConsumptionDomain::PerPartition,"partial bounds require partition-local input");
    require(node.outputs.front().columns.size() == 2, "min/max bounds require two output columns");
    for (const auto &column : node.outputs.front().columns)
        require(column.role == ValueRole::BoundsMetadata, "bounds output is not metadata");
}
void validate_parameters(const RouteSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(bool(spec.bounds) && (!spec.order.empty() && (spec.sampled || spec.order.size()==1)), "Range route requires bounds and one key");
    check_buckets(spec.buckets); check_order(spec.order, node);
    require(node.inputs[0].kind == InputKind::Data && node.inputs[1].kind == InputKind::Metadata,
        "Range route requires data and metadata ports");
    check_output_value(spec.bucket_output, node, ValueRole::Bucket);
    for (const auto &column : node.outputs.front().columns)
        if (column.value == spec.bucket_output)
            require(column.type == duckdb::LogicalType::BIGINT && !column.nullable,
                "Range bucket must be a non-null BIGINT");
}
void validate_parameters(const SharedSpec &spec, const NodeDescription &, PhysicalNodeKind) {
    require(bool(spec.shared) && spec.complete_production, "shared producer must retain complete production");
}
void validate_parameters(const SharedReadSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(bool(spec.shared) && bool(spec.occurrence), "shared read has no occurrence identity");
    require(node.inputs.front().kind == InputKind::Shared, "shared read requires explicit shared dependency");
}
void validate_parameters(const SingleRegionSpec &spec, const NodeDescription &node, PhysicalNodeKind) {
    require(static_cast<unsigned>(spec.reason) <= static_cast<unsigned>(SingleRegionReason::ClosedNativeRegion),
        "unknown SingleRegion reason");
    check_region(spec.computation, node); check_complete_domain(node);
    require(spec.source_partitions<=10000 && (spec.reason==SingleRegionReason::SourceFree || spec.source_partitions==1),
        "invalid source-free partition domain");
    if (spec.reason == SingleRegionReason::SourceFree) require(node.inputs.empty(), "source-free region has inputs");
    else require(!spec.closure_reason.empty(), "closed region has no closure reason");
    if (spec.reason == SingleRegionReason::ClosedEvaluation)
        require((spec.semantic_families == std::vector<std::string>{"evaluation_demand"} ||
            spec.semantic_families == std::vector<std::string>{"aggregate_demand"}),
            "closed evaluation family is not connected");
    if (spec.reason == SingleRegionReason::ClosedNativeRegion) {
        require((spec.semantic_families == std::vector<std::string>{"grouping_sets_state"} ||
            spec.semantic_families == std::vector<std::string>{"grouping_sets_input"} ||
            spec.semantic_families == std::vector<std::string>{"compressed_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"private_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"}),
            "closed native region family is not connected");
        // A proven global aggregate may own its VALUES/dummy input inside the
        // native body. Its complete domain then has no external input ports.
        require(!node.inputs.empty() || spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"} ||
            spec.semantic_families == std::vector<std::string>{"private_aggregate"},
            "closed native region has no fixed input domain");
    }
}
} // namespace detail

bool broadcast_join_codec_supported(const NodeDescription &node) {
    const auto supported = [](const auto &port) {
        return std::none_of(port.columns.begin(), port.columns.end(), [](const PhysicalColumn &column) {
            return column.role == ValueRole::AggregateState || column.role == ValueRole::NativeValue;
        });
    };
    return std::all_of(node.inputs.begin(), node.inputs.end(), supported) &&
        std::all_of(node.outputs.begin(), node.outputs.end(), supported);
}

std::unique_ptr<BroadcastJoinNode> make_broadcast_join(
    NodeDescription node, JoinSpec join, uint32_t build_port) {
    require(node.inputs.size() == 2, "Broadcast Join requires two inputs");
    const bool build_left = node.inputs[0].port == build_port;
    require(build_left || node.inputs[1].port == build_port, "selected broadcast build port is not a Join input");
    auto &build = node.inputs[build_left ? 0 : 1];
    auto &probe = node.inputs[build_left ? 1 : 0];
    build.domain = ConsumptionDomain::ReplicatedBuild;
    probe.domain = ConsumptionDomain::PerPartition;
    BroadcastJoinSpec spec{std::move(join), build_port, probe.port};
    return std::make_unique<BroadcastJoinNode>(std::move(node), std::move(spec));
}

std::unique_ptr<PartitionedNestedLoopJoinNode> make_partitioned_nested_loop_join(
    NodeDescription node, JoinType type, RegionRef predicate, std::optional<uint32_t> build_port) {
    require(node.inputs.size() == 2, "partitioned nested-loop Join requires two inputs");
    const auto left = node.inputs[0].port, right = node.inputs[1].port;
    const auto build = build_port.value_or(right);
    require(build == left || build == right, "selected nested-loop build port is not a Join input");
    const auto stream = build == left ? right : left;
    for (auto &input : node.inputs) {
        input.domain = build_port && input.port == build ?
            ConsumptionDomain::ReplicatedBuild : ConsumptionDomain::PerPartition;
    }
    return std::make_unique<PartitionedNestedLoopJoinNode>(std::move(node),
        PartitionedNestedLoopJoinSpec{type, predicate, stream, build, !build_port});
}
} // namespace lemo::physical
