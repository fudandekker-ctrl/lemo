#include "lemo/common/compilation_diagnostic.hpp"
#include "physical_compilation.hpp"
#include <algorithm>
#include <set>

namespace lemo::physical::compilation {
namespace {
void require(bool value, const std::string &message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw InvalidPhysicalPlan("Physical compilation: " + message); });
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
        for(size_t side=0;side<2;++side) for(const auto &key:spec.keys)
            r.partition_keys.push_back({node.inputs()[side].port,side?key.right.ordinal:key.left.ordinal});
    }
    if (node.kind() == PhysicalNodeKind::BroadcastJoin) {
        const auto &spec = dynamic_cast<const BroadcastJoinNode &>(node).parameters();
        for(size_t side=0;side<2;++side) for(const auto &key:spec.join.keys)
            r.partition_keys.push_back({node.inputs()[side].port,side?key.right.ordinal:key.left.ordinal});
        r.broadcast = PhysicalBroadcastPorts{spec.build_port, spec.probe_port};
    }
    if (node.kind() == PhysicalNodeKind::PartitionedNestedLoopJoin) {
        const auto &spec = dynamic_cast<const PartitionedNestedLoopJoinNode &>(node).parameters();
        r.broadcast = PhysicalBroadcastPorts{spec.replicated_port,spec.stream_port};
        r.partition_pairs=spec.cartesian;
    }
    if (node.kind() == PhysicalNodeKind::CompleteAggregate) {
        const auto &spec = dynamic_cast<const CompleteAggregateNode &>(node).parameters();
        r.aggregate_states = spec.states;
        for (const auto &key : spec.groups) r.partition_keys.push_back({node.inputs().front().port, key.ordinal});
    }
    if(node.kind()==PhysicalNodeKind::OrderedDistinct) {const auto &spec=dynamic_cast<const OrderedDistinctNode &>(node).parameters();if(spec.hash)for(const auto &key:distinct_routing_keys(spec))r.partition_keys.push_back({node.inputs().front().port,key.ordinal});}
    if(node.kind()==PhysicalNodeKind::Distinct) {
        const auto &spec=dynamic_cast<const DistinctNode &>(node).parameters();
        if(spec.hash)for(const auto &key:distinct_routing_keys(spec))r.partition_keys.push_back({node.inputs().front().port,key.ordinal});
    }
    if(node.kind()==PhysicalNodeKind::SetOperation) {
        const auto &spec=dynamic_cast<const SetOperationNode &>(node).parameters();
        if(spec.hash)for(uint32_t side=0;side<2;++side)for(const auto &key:set_routing_keys(spec,side))r.partition_keys.push_back({node.inputs()[side].port,key.ordinal});
    }
    if (node.kind()==PhysicalNodeKind::Window) {
        const auto &spec=dynamic_cast<const WindowNode &>(node).parameters();
        // Explicit routes are the new full-group qualification path. Keep
        // absent-field legacy prefix/Single codec admission unchanged.
        if(spec.hash)for(const auto &key:spec.routing_keys?spec.partition_keys:window_routing_keys(spec))
            r.partition_keys.push_back({node.inputs().front().port,key.ordinal});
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
        if (!spec.slice.limit)
            throw PhysicalCapabilityUnavailable("Stage TopN only supports selected GlobalFinal computation");
        NativeTopNContract selected{spec.slice.role==SliceRole::LocalCandidate?NativeTopNRole::Local:NativeTopNRole::Global, *spec.slice.limit, spec.slice.offset, {}};
        for (const auto &key : spec.order.keys)
            selected.keys.push_back({key.value.ordinal, key.descending, key.nulls_first});
        r.topn = std::move(selected);
    }
    const auto range_keys = [](const SortKeys &order) {
        std::vector<NativeTopNKey> keys;
        for (const auto &key : order) keys.push_back({key.value.ordinal, key.descending, key.nulls_first});
        return keys;
    };
        if(node.kind()==PhysicalNodeKind::GlobalRank) {
            const auto &s=dynamic_cast<const GlobalRankNode &>(node).parameters();
            NativeRankContract rank;rank.role=static_cast<NativeRankRole>(s.role);rank.data_columns=s.data_columns;
            rank.data_port=node.inputs()[0].port;if(s.role==GlobalRankPhase::Apply)rank.metadata_port=node.inputs()[1].port;
            for(const auto &key:s.order){rank.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});rank.key_types.push_back(key.comparison.domain);}
            for(const auto &f:s.functions)rank.functions.push_back({static_cast<NativeRankKind>(f.kind),f.tiles});r.rank=std::move(rank);
        }
        if(node.kind()==PhysicalNodeKind::Offset) {
            const auto &spec=dynamic_cast<const OffsetNode &>(node).parameters();
            NativeOffsetContract offset;offset.role=static_cast<NativeOffsetRole>(spec.role);offset.offset=spec.offset;
            offset.data_port=node.inputs()[0].port;
            if(spec.role==OffsetPhase::Apply)offset.metadata_port=node.inputs()[1].port;
            for(const auto &key:spec.order) {
                offset.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});offset.key_types.push_back(key.comparison.domain);
            }
            r.offset=std::move(offset);
        }
    if (node.kind() == PhysicalNodeKind::RangeBounds) {
        const auto &spec = dynamic_cast<const RangeBoundsNode &>(node).parameters();
        r.range = NativeRangeContract{spec.phase==BoundsPhase::Partial?NativeRangeRole::PartialBounds:
            spec.phase==BoundsPhase::Final?NativeRangeRole::FinalBounds:NativeRangeRole::Bounds, spec.buckets, node.inputs().front().port, 0, 0,
            range_keys(spec.order)};
        r.range->sampled=spec.algorithm==BoundsAlgorithm::SampledRangeV1;
    } else if (node.kind() == PhysicalNodeKind::RangeRoute) {
        const auto &spec = dynamic_cast<const RangeRouteNode &>(node).parameters();
        const auto &columns = node.outputs().front().columns;
        const auto bucket = std::find_if(columns.begin(), columns.end(),
            [&](const PhysicalColumn &column) { return column.value == spec.bucket_output; });
        require(bucket != columns.end() && bucket + 1 == columns.end(), "Range bucket must be the final hidden slot");
        r.range = NativeRangeContract{NativeRangeRole::Route, spec.buckets, node.inputs()[0].port,
            node.inputs()[1].port, static_cast<uint32_t>(bucket - columns.begin()), range_keys(spec.order)};
        r.range->sampled=spec.sampled;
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
        if (r.range) {
            const auto &keys = node.kind()==PhysicalNodeKind::RangeRoute ? dynamic_cast<const RangeRouteNode &>(node).parameters().order :
                node.kind()==PhysicalNodeKind::RangeBounds ? dynamic_cast<const RangeBoundsNode &>(node).parameters().order :
                node.kind()==PhysicalNodeKind::RangeSummary ? dynamic_cast<const RangeSummaryNode &>(node).parameters().order :
                dynamic_cast<const SortNode &>(node).parameters().keys;
            r.range->key_type_identity=keys.front().comparison.domain;
        }
        bool offset_consumer=false;
        for(const auto &entry:prepared.plan().nodes()) {
            const auto *rank=dynamic_cast<const GlobalRankNode *>(entry.second.get());
            if(rank && rank->parameters().role==GlobalRankPhase::Local && rank->inputs()[0].producer==OutputRef{node.id(),node.outputs()[0].port})offset_consumer=true;
            const auto *consumer=dynamic_cast<const OffsetNode *>(entry.second.get());
            if(consumer && consumer->parameters().role==OffsetPhase::Apply &&
                consumer->inputs()[0].producer==OutputRef{node.id(),node.outputs()[0].port})offset_consumer=true;
        }
        if(r.range && r.range->role==NativeRangeRole::Sort && offset_consumer) {
            const auto &sort=dynamic_cast<const SortNode &>(node).parameters();
            for(const auto &key:sort.keys) {
                const auto &columns=node.outputs()[0].columns;
                const auto found=std::find_if(columns.begin(),columns.end(),[&](const auto &column){return column.value==key.value.value;});
                if(found==columns.end()){r.range->output_keys.clear();break;}
                r.range->output_keys.push_back({static_cast<uint32_t>(found-columns.begin()),key.descending,key.nulls_first});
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
    return lemo::diagnose_compilation("task.fragment",__FILE__,__LINE__,[&] { return "plan_id="+std::to_string(request.identity.plan.value)+" revision="+std::to_string(request.identity.revision)+" operator_kind="+std::to_string(int(request.kind))+" output_columns="+std::to_string(request.output_schema.size()); },[&]() -> EncodedPhysicalFragment {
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
        const bool merge_rows = request.kind == PhysicalNodeKind::Generator && request.selected_node &&
            dynamic_cast<const GeneratorNode &>(*request.selected_node).parameters().function == "spark_merge_rows";
        const auto scope = request.broadcast ? NativePartitionScope::BroadcastJoin :
            request.kind == PhysicalNodeKind::HashPartitionedJoin ? NativePartitionScope::HashJoin :
            (request.kind == PhysicalNodeKind::Window || merge_rows) ? NativePartitionScope::HashWindow :
            (request.kind == PhysicalNodeKind::Distinct || request.kind == PhysicalNodeKind::OrderedDistinct) ? NativePartitionScope::HashDistinct :
            request.kind == PhysicalNodeKind::SetOperation ? NativePartitionScope::HashSet : NativePartitionScope::HashAggregate;
        if (encoded.fragment.partitioning.scope != scope || encoded.fragment.partitioning.keys != expected) {
            const auto describe = [](const auto &keys) {
                std::string result;
                for (const auto &key : keys)
                    result += " " + std::to_string(key.port) + "/" + std::to_string(key.field);
                return result;
            };
            throw std::invalid_argument("native codec qualification differs from selected physical keys: format=" +
                std::to_string(encoded.fragment.format_version) + " scope=" +
                std::to_string(unsigned(encoded.fragment.partitioning.scope)) + "/" +
                std::to_string(unsigned(scope)) + " actual=[" + describe(encoded.fragment.partitioning.keys) +
                " ] expected=[" + describe(expected) + " ]");
        }
    }
        require(bool(request.rank)==bool(encoded.fragment.rank),"native codec changed GlobalRank capability");
        if(request.rank) {
            auto expected=*request.rank;
            const auto map=[&](uint32_t port){for(const auto &p:encoded.ports)if(p.physical_port==port)return p.native_port;throw std::invalid_argument("GlobalRank port mapping");};
            expected.data_port=map(expected.data_port);if(expected.role==NativeRankRole::Apply)expected.metadata_port=map(expected.metadata_port);
            require(expected==*encoded.fragment.rank,"native codec changed selected GlobalRank computation");
        }
        require(bool(request.offset)==bool(encoded.fragment.offset),"native codec changed Offset capability");
        if(request.offset) {
            auto expected=*request.offset;
            const auto map_port=[&](uint32_t value) {
                const auto found=std::find_if(encoded.ports.begin(),encoded.ports.end(),[&](const auto &port){return port.physical_port==value;});
                require(found!=encoded.ports.end(),"Offset port mapping missing");return found->native_port;
            };
            expected.data_port=map_port(expected.data_port);
            if(expected.role==NativeOffsetRole::Apply)expected.metadata_port=map_port(expected.metadata_port);
            require(expected==*encoded.fragment.offset,"native codec changed selected Offset phase/formula/order");
        }
        if(request.kind==PhysicalNodeKind::PartialAggregate && request.aggregate_states.empty())
            require(encoded.fragment.partitioning.scope==NativePartitionScope::PartialGroups,"local grouping lost its native proof");
        const bool full_number=request.kind==PhysicalNodeKind::Window &&
            dynamic_cast<const WindowNode &>(*request.selected_node).parameters().full_outer_numbering;
        const bool full_matches=request.kind==PhysicalNodeKind::Distinct &&
            dynamic_cast<const DistinctNode &>(*request.selected_node).parameters().full_outer_match_set;
        require(full_number==(encoded.fragment.format_version==95) && full_matches==(encoded.fragment.format_version==96),
            "native codec changed selected Full BNLJ phase");
        if(full_number || full_matches)require(request.node.inputs.size()==1 &&
            request.node.inputs[0].domain==ConsumptionDomain::Complete &&
            encoded.fragment.partitioning.scope==NativePartitionScope::Single && request.require_inline_inputs,
            "Full BNLJ phase lost its complete immediate input");
        const auto selected_sample = request.kind == PhysicalNodeKind::PartitionLocal ?
            dynamic_cast<const PartitionLocalNode &>(*request.selected_node).parameters().sample : std::optional<LocalSampleSpec>{};
        require(bool(selected_sample) == is_native_sample(encoded.fragment), "native codec changed selected Sample role");
        if (selected_sample) {
            const auto actual = decode_native_sample(encoded.fragment).sample;
            require(actual.fraction == selected_sample->fraction && actual.seed == selected_sample->seed &&
                actual.partitions == selected_sample->partitions && request.require_inline_inputs,
                "native codec changed Sample probability, seed or partition domain");
        }
        const bool seeded_generator=request.kind==PhysicalNodeKind::Generator &&
            dynamic_cast<const GeneratorNode &>(*request.selected_node).parameters().partitioned_seed;
        const bool expand = seeded_generator &&
            dynamic_cast<const GeneratorNode &>(*request.selected_node).parameters().function == "spark_expand";
        const bool replicate = seeded_generator &&
            dynamic_cast<const GeneratorNode &>(*request.selected_node).parameters().function == "spark_replicate_rows";
        require(replicate == (encoded.fragment.format_version == 94), "native codec changed selected ReplicateRows role");
        const bool merge_rows = seeded_generator &&
            dynamic_cast<const GeneratorNode &>(*request.selected_node).parameters().function == "spark_merge_rows";
        require(merge_rows == (encoded.fragment.format_version == 100), "native codec changed selected MERGE action role");
        const bool merge_id = seeded_generator &&
            dynamic_cast<const GeneratorNode &>(*request.selected_node).parameters().function == "spark_merge_target_id";
        require(merge_id == (encoded.fragment.format_version == 101), "native codec changed selected MERGE target ID role");
        require(expand == (encoded.fragment.format_version == 82), "native codec changed selected Expand role");
        require(seeded_generator == (expand || replicate || merge_rows || merge_id || encoded.fragment.format_version==41 || encoded.fragment.format_version==42),
            "native codec changed selected Generator seed domain");
        const bool selected_range_sort = request.kind==PhysicalNodeKind::Sort &&
            request.range && request.range->role==NativeRangeRole::Sort;
        const bool local_pipeline =
            (request.kind==PhysicalNodeKind::Sort && dynamic_cast<const SortNode &>(*request.selected_node).parameters().scope==OrderScope::PartitionLocal && !selected_range_sort) ||
            (request.kind==PhysicalNodeKind::Limit && dynamic_cast<const LimitNode &>(*request.selected_node).parameters().role==SliceRole::LocalCandidate) ||
            (request.kind==PhysicalNodeKind::PartitionLocal && dynamic_cast<const PartitionLocalNode &>(*request.selected_node).parameters().partitioned_order);
        const bool local_sort_lineage=local_pipeline &&
            (request.kind==PhysicalNodeKind::Sort || request.kind==PhysicalNodeKind::PartitionLocal) && request.hash_lineage;
        require(local_sort_lineage == (encoded.fragment.format_version==66),
            "native codec changed selected local Sort lineage role");
        if(local_sort_lineage)
            require(!encoded.fragment.output_lineage.empty(),"selected local Sort lost its bound-slot lineage");
        const bool zero_limit = request.kind==PhysicalNodeKind::Limit && local_pipeline &&
            dynamic_cast<const LimitNode &>(*request.selected_node).parameters().limit==std::optional<uint64_t>(0);
        require(zero_limit == (encoded.fragment.format_version==67),
            "native codec changed selected zero-bound local Limit role");
        require(local_pipeline == (encoded.fragment.format_version==39 || encoded.fragment.format_version==40 || encoded.fragment.format_version==66 || encoded.fragment.format_version==67),
            "native codec changed selected local Order/Limit role: node=" + std::to_string(request.node.id.value) +
                " kind=" + std::to_string(static_cast<unsigned>(request.kind)) +
                " expected_local=" + std::to_string(local_pipeline) + " format=" + std::to_string(encoded.fragment.format_version) +
                " selected_range=" + std::to_string(bool(request.range)));
    if(request.kind==PhysicalNodeKind::WindowGroupLimit) {
        require(encoded.fragment.partitioning.scope==NativePartitionScope::PartialWindow,"native codec changed local window candidate domain");
        if(encoded.fragment.format_version==89 || encoded.fragment.format_version==97) {
            const auto &spec=dynamic_cast<const WindowGroupLimitNode &>(*request.selected_node).parameters();
            const bool general=encoded.fragment.format_version==97;
            require(spec.limit>0 && (general || (spec.function=="row_number" && spec.partition_keys.size()==1)),
                "ordered candidate differs from its selected ranking domain");
            std::vector<NativeHashKey> keys;
            for(const auto &key:spec.partition_keys) {
                const auto input=std::find_if(request.inputs.begin(),request.inputs.end(),[&](const auto &value) {
                    return value.producer==key.output;
                });
                require(input!=request.inputs.end() && key.ordinal<input->schema.size() &&
                    key.ordinal<input->source_columns.size() && input->source_columns[key.ordinal].value==key.value,
                    "ordered candidate grouping key has no actual source slot");
                const auto port=std::find_if(encoded.ports.begin(),encoded.ports.end(),[&](const auto &value) {
                    return value.physical_port==input->port;
                });
                require(port!=encoded.ports.end(),"ordered candidate lost its actual source port");
                keys.push_back({port->native_port,input->schema[key.ordinal].id});
            }
            require(encoded.fragment.partitioning.keys==keys,
                "ordered candidate native grouping differs from its selected physical tuple");
        }
    }
    if (request.kind == PhysicalNodeKind::PartitionedNestedLoopJoin)
        require(encoded.fragment.partitioning.scope == NativePartitionScope::PartitionedNestedLoopJoin &&
            encoded.fragment.partitioning.keys.empty() && encoded.fragment.partition_pairs==request.partition_pairs &&
            (!request.partition_pairs || encoded.fragment.format_version==53), "native codec changed non-equi distribution");
    if (request.kind == PhysicalNodeKind::HashPartitionedJoin) {
        const auto &join = dynamic_cast<const HashPartitionedJoinNode &>(*request.selected_node);
        require((join.parameters().type == JoinType::Existence) ==
                (encoded.fragment.format_version == ordered_mark_join_format),
            "native codec changed selected ordered ExistenceJoin semantics");
    }
        if(request.kind==PhysicalNodeKind::ClosedSubquery) {
            const auto &spec=dynamic_cast<const ClosedSubqueryNode &>(*request.selected_node).parameters();
            if(spec.stream_port) {
                const auto native_port=[&](uint32_t physical) {
                    const auto found=std::find_if(encoded.ports.begin(),encoded.ports.end(),[&](const auto &port){return port.physical_port==physical;});
                    require(found!=encoded.ports.end(),"subquery role has no encoded port");return found->native_port;
                };
                std::vector<uint32_t> builds;
                for(const auto &input:request.node.inputs)if(input.port!=*spec.stream_port)builds.push_back(native_port(input.port));
                require(encoded.fragment.partitioning.scope==NativePartitionScope::MapPipeline &&
                    (encoded.fragment.format_version==37 || encoded.fragment.format_version==38) &&
                    encoded.fragment.partitioning.probe_port==native_port(*spec.stream_port) && encoded.fragment.partitioning.build_ports==builds,
                    "native codec changed closed subquery row/build domains");
            } else require(encoded.fragment.partitioning.scope==NativePartitionScope::Single,"complete subquery acquired a partitioned domain");
        }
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

    });
}
}
