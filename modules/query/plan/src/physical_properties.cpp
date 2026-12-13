#include "lemo/plan/physical_nodes.hpp"
#include <algorithm>

namespace lemo::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan(message);
}
bool same_comparison(const ComparisonSemantics &a, const ComparisonSemantics &b) {
    return a.domain == b.domain && a.collation == b.collation &&
        a.nulls_equal == b.nulls_equal && a.nans_equal == b.nans_equal && a.decoded_type == b.decoded_type;
}
bool same_keys(const PhysicalKey &a, const PhysicalKey &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (a[i].value != b[i].value) return false;
    return true;
}
bool single(const OutputProperties &properties) {
    const auto &p = properties.partitioning;
    return p.kind == PartitioningKind::Single ||
        ((p.kind == PartitioningKind::Hash || p.kind == PartitioningKind::Range) && p.partitions == 1);
}
PhysicalValueRef output_value(const PhysicalNode &node, ValueId value) {
    const auto &output = node.outputs().front();
    for (size_t i = 0; i < output.columns.size(); ++i)
        if (output.columns[i].value == value)
            return {{node.id(), output.port}, static_cast<uint32_t>(i), value};
    throw PhysicalCapabilityUnavailable("physical property key is not visible in the output");
}
SortKeys output_order(const PhysicalNode &node, SortKeys keys) {
    for (auto &key : keys) key.value = output_value(node, key.value.value);
    return keys;
}
// A direct retained ValueId is established by native lowering, never by display names.
// Retain ordinary modulo facts; optional Exchange omission remains a separate decision.
void retain_hash(const PhysicalNode &node, const OutputProperties &input, OutputProperties &output, bool composite = false, const PhysicalKey *groups = nullptr) {
    auto retain = [&](PartitioningGuarantee layout) {
        const auto width=layout.keys.size();
        if (groups && !same_keys(layout.keys,*groups)) {
            // Hash(k,k) still keeps every k group within one bucket after an
            // aggregate groups by k. Preserve both actual routing positions.
            if (groups->size() != 1 || layout.keys.size() != 2 ||
                layout.keys[0].value != groups->front().value || layout.keys[1].value != groups->front().value) return;
        }
        if (layout.kind != PartitioningKind::Hash || !width || (!composite && width!=1) || !layout.hash ||
            layout.hash->key_types.size()!=width || layout.hash->comparisons.size()!=width ||
            !layout.partitions || !layout.bucket_groups.empty()) return;
        const auto &columns = node.outputs().front().columns;
        for(size_t i=0;i<width;++i) {
            const auto found=std::find_if(columns.begin(),columns.end(),[&](const PhysicalColumn &column){
                return column.value==layout.keys[i].value;
            });
            if(found==columns.end() || !found->type.EqualsIncludingCollation(layout.hash->key_types[i]) ||
                !same_comparison(found->comparison,layout.hash->comparisons[i])) return;
            layout.keys[i]={{node.id(),node.outputs().front().port},static_cast<uint32_t>(found-columns.begin()),found->value};
        }
        if (output.partitioning.kind == PartitioningKind::Unknown) output.partitioning = std::move(layout);
        else if (!same_keys(output.partitioning.keys, layout.keys) &&
            std::none_of(output.proven_alternatives.begin(), output.proven_alternatives.end(),
                [&](const PartitioningGuarantee &p) { return same_keys(p.keys, layout.keys); }))
            output.proven_alternatives.push_back(std::move(layout));
    };
    retain(input.partitioning);
    for (const auto &layout : input.proven_alternatives) retain(layout);
}
struct ContractContext : VisitContext {
    const ChildProperties *children = nullptr;
    InputRequirements requirements;
    OutputProperties output;
};
class Contracts final : public UnavailablePhysicalNodeVisitor {
    static ContractContext &context(VisitContext &ctx) { return static_cast<ContractContext &>(ctx); }
    static InputRequirement any(uint32_t port) { InputRequirement r; r.port = port; return r; }
    static InputRequirement one(uint32_t port) {
        auto r = any(port); r.distribution.kind = DistributionKind::Single;
        r.distribution.partitions = 1; return r;
    }
    static const OutputProperties &child(const PhysicalNode &node, const ContractContext &ctx, size_t index = 0) {
        require(ctx.children != nullptr, "missing child properties");
        const auto found = ctx.children->find(node.inputs().at(index).port);
        require(found != ctx.children->end(), "missing input property port");
        return found->second;
    }
    static void establish_single(ContractContext &ctx) {
        ctx.output.partitioning.kind = PartitioningKind::Single;
        ctx.output.partitioning.partitions = 1;
    }
    static void complete(const PhysicalNode &node, ContractContext &ctx) {
        for (const auto &input : node.inputs()) {
            ctx.requirements.push_back(one(input.port));
            if (ctx.children) require(single(ctx.children->at(input.port)), "complete input is not Single");
        }
        establish_single(ctx);
    }
    static void shared_layout(const PhysicalNode &node, ContractContext &ctx) {
        ctx.requirements = {any(node.inputs().front().port)};
        if (!ctx.children) return;
        auto layout = child(node, ctx).partitioning;
        const auto &input = node.inputs().front();
        const auto &output = node.outputs().front();
        for (auto &key : layout.keys) {
            const auto binding = std::find_if(input.bindings.begin(), input.bindings.end(),
                [&](const SlotBinding &slot) { return slot.source_ordinal == key.ordinal; });
            if (binding == input.bindings.end() || binding->target_ordinal >= output.columns.size()) {
                layout = {}; break;
            }
            const auto target = binding->target_ordinal;
            const auto &column = output.columns[target];
            if (!column.type.EqualsIncludingCollation(input.columns[target].type) ||
                !same_comparison(column.comparison, input.columns[target].comparison)) {
                layout = {}; break;
            }
            key = {{node.id(), output.port}, target, column.value};
        }
        ctx.output.partitioning = std::move(layout);
        // Shared materialization preserves the selected partition domain, not scan order.
    }
public:
    void visit(const SourceNode &, VisitContext &) override {}
    void visit(const EmptyNode &, VisitContext &ctx) override { establish_single(context(ctx)); }
    void visit(const ValuesNode &node, VisitContext &ctx) override {
        complete(node, context(ctx));
    }
    void visit(const GeneratorNode &node, VisitContext &ctx) override {
        auto &c=context(ctx);
        if (!node.parameters().partitioned_seed) {complete(node,c);return;}
        c.requirements={any(node.inputs().front().port)};
        if (c.children && single(child(node,c))) establish_single(c);
        // Cardinality expansion does not establish Hash or output ordering.
    }
    void visit(const SingleJoinNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    void visit(const GroupingSetsAggregateNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    static void set_groups(const SetOperationNode &node, ContractContext &c) {
        const auto &spec=node.parameters();
        if (!spec.hash) { complete(node,c);return; }
        for(size_t side=0;side<node.inputs().size();++side) {
            auto r=any(node.inputs()[side].port);
            r.distribution.kind=DistributionKind::Clustered;
            r.distribution.keys=set_routing_keys(spec,side);
            r.distribution.hash=spec.hash;r.distribution.partitions=spec.buckets;
            c.requirements.push_back(r);
            if(c.children) require(distribution_satisfies(c.children->at(r.port),r.distribution),
                "set input splits a complete tuple group");
        }
        if(c.children && single(child(node,c))) establish_single(c);
        else if(c.children) {
            auto layout=child(node,c).partitioning;
            const auto &columns=node.outputs().front().columns;
            if(layout.kind!=PartitioningKind::Hash || !layout.hash || !layout.bucket_groups.empty())return;
            for(size_t i=0;i<layout.keys.size();++i) {
                const auto ordinal=layout.keys[i].ordinal;
                if(ordinal>=columns.size() || !columns[ordinal].type.EqualsIncludingCollation(layout.hash->key_types.at(i)) ||
                    !same_comparison(columns[ordinal].comparison,layout.hash->comparisons.at(i)))return;
                layout.keys[i]={{node.id(),node.outputs().front().port},ordinal,columns[ordinal].value};
            }
            c.output.partitioning=std::move(layout);
        }
    }
    template<class Node> static void distinct_groups(const Node &node, ContractContext &c) {
        const auto &spec=node.parameters();
        if(!spec.hash){complete(node,c);return;}
        auto r=any(node.inputs().front().port);r.distribution.kind=DistributionKind::Clustered;
        r.distribution.keys=distinct_routing_keys(spec);r.distribution.hash=spec.hash;r.distribution.partitions=spec.buckets;
        c.requirements={r};
        if(c.children)require(distribution_satisfies(child(node,c),r.distribution),"Distinct input splits a complete tuple group");
        if(c.children && single(child(node,c)))establish_single(c);
    }
    void visit(const SetOperationNode &node, VisitContext &ctx) override { set_groups(node,context(ctx)); }
    void visit(const DistinctNode &node, VisitContext &ctx) override {
        auto &c=context(ctx);distinct_groups(node,c);
        if(c.children && node.parameters().hash && !single(child(node,c)))retain_hash(node,child(node,c),c.output,true);
    }
    void visit(const ClosedSubqueryNode &node, VisitContext &ctx) override {
        auto &c=context(ctx);const auto &spec=node.parameters();
        if(!spec.stream_port) {complete(node,c);return;}
        for(const auto &input:node.inputs()) {
            auto r=any(input.port);
            if (input.domain == ConsumptionDomain::ReplicatedBuild) r.distribution.kind = DistributionKind::Broadcast;
            c.requirements.push_back(r);
            if(c.children)require(distribution_satisfies(c.children->at(input.port),r.distribution),"closed subquery build is not complete and replicated");
        }
        // Output belongs to the outer task domain, without a Hash/order claim.
    }
    void visit(const SharedBoundaryNode &node, VisitContext &ctx) override { shared_layout(node, context(ctx)); }
    void visit(const SharedReadNode &node, VisitContext &ctx) override { shared_layout(node, context(ctx)); }
    void visit(const UnionAllNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        for (const auto &input : node.inputs()) c.requirements.push_back(any(input.port));
        // Concatenated branch partitions have a new domain, no inherited layout or order.
    }
    void visit(const OrderedDistinctNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); distinct_groups(node,c);
        // The keyed native DISTINCT_ON region retains order_by on FIRST itself;
        // input-file order is not its selection proof. Legacy Single retains its
        // stronger external ordering requirement.
        if(!node.parameters().hash) {
            c.requirements.front().ordering = node.parameters().selection_order;
            if (c.children) require(ordering_satisfies(child(node, c).ordering, c.requirements.front().ordering),
                "DISTINCT ON input lacks its selection order");
        }
        // Native selection ordering is not a materialized output-order proof.
    }
    void visit(const WindowNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        const auto &spec = node.parameters();
        if (spec.hash) {
            auto r=any(node.inputs().front().port);
            r.distribution.kind=DistributionKind::Clustered;
            r.distribution.keys=window_routing_keys(spec);
            r.distribution.partitions=spec.buckets;
            r.distribution.hash=spec.hash;
            c.requirements={r};
            if (c.children) {
                require(distribution_satisfies(child(node,c),r.distribution),
                    "Window input splits a complete partition group");
                if (single(child(node,c))) establish_single(c);
                else retain_hash(node,child(node,c),c.output,true);
            }
            // DuckDB PhysicalWindow owns partition/order sorting. The frozen
            // WindowSpec and native region retain the full order and frame;
            // no scan or materialized output order is promised here.
            return;
        }
        complete(node, c);
        // As for Hash Window above, the frozen native WindowSpec owns local
        // order/frame evaluation. A complete Single input need not publish a
        // separate materialized ordering; SparkPlan still prepares its source
        // ordering contract before this backend lowering.
    }
    void visit(const WindowGroupLimitNode &node, VisitContext &ctx) override {
        auto &c=context(ctx); c.requirements={any(node.inputs().front().port)};
        // Local candidates do not establish a complete ranking or an order.
        if(c.children && single(child(node,c))) establish_single(c);
    }
    void visit(const SingleRegionNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        if (spec.reason == SingleRegionReason::ClosedEvaluation &&
            (spec.semantic_families == std::vector<std::string>{"evaluation_demand"} ||
            spec.semantic_families == std::vector<std::string>{"aggregate_demand"})) {
            complete(node, context(ctx)); return;
        }
        if (spec.reason == SingleRegionReason::ClosedNativeRegion &&
            (spec.semantic_families == std::vector<std::string>{"grouping_sets_state"} ||
            spec.semantic_families == std::vector<std::string>{"grouping_sets_input"} ||
            spec.semantic_families == std::vector<std::string>{"compressed_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"private_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"})) {
            complete(node, context(ctx)); return;
        }
        if (spec.reason != SingleRegionReason::SourceFree || !node.inputs().empty())
            throw PhysicalCapabilityUnavailable("SingleRegion family properties are not connected");
        if(spec.source_partitions==1)establish_single(context(ctx));
        else context(ctx).output.partitioning.partitions=spec.source_partitions;
    }
    void visit(const PartitionLocalNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        const auto &spec = node.parameters();
        const auto &order = spec.input_order;
        if (!order.empty()) {
            auto requirement = spec.partitioned_order ? any(node.inputs().front().port) : one(node.inputs().front().port);
            requirement.ordering = order;
            c.requirements = {std::move(requirement)};
            if (c.children) require((spec.partitioned_order || single(child(node, c))) && ordering_satisfies(child(node, c).ordering, order),
                "ordered local program lacks its complete input order");
            if (spec.partitioned_order && c.children) {
                auto layout = child(node,c).partitioning;
                const auto &columns = node.outputs().front().columns;
                for (auto &key : layout.keys) {
                    if (std::none_of(columns.begin(),columns.end(),[&](const PhysicalColumn &column) { return column.value == key.value; })) {
                        layout = {}; break;
                    }
                    key = output_value(node,key.value);
                }
                c.output.partitioning = std::move(layout);
                retain_hash(node,child(node,c),c.output,true);
            } else establish_single(c);
            if (c.children) {
                if (spec.ordered_filter_outputs.empty()) c.output.ordering.keys=output_order(node,order);
                else {
                    const auto &output=node.outputs().front();
                    c.output.ordering.keys=order;
                    for (size_t i=0;i<spec.ordered_filter_outputs.size();++i) {
                        const auto ordinal=spec.ordered_filter_outputs[i];
                        c.output.ordering.keys[i].value={{node.id(),output.port},ordinal,output.columns.at(ordinal).value};
                    }
                }
            }
        } else {
            c.requirements = {any(node.inputs().front().port)};
            if (c.children) {
                if (single(child(node, c))) establish_single(c);
                else retain_hash(node, child(node, c), c.output,true);
            }
        }
        // Hash retention does not imply ordering or a file-read guarantee.
    }
    void visit(const ExchangeNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        c.requirements = {any(node.inputs().front().port)};
        const auto &spec = node.parameters();
        if (spec.mode == ExchangeMode::Gather) { establish_single(c); return; }
        if (spec.mode == ExchangeMode::RoundRobin) {
            c.output.partitioning.partitions = spec.buckets;
            return;
        }
        if (spec.mode == ExchangeMode::Broadcast) {
            c.output.partitioning.kind = PartitioningKind::Replicated;
            c.output.partitioning.partitions = 1;
            if (c.children) c.output.partitioning.bounds = child(node, c).partitioning.bounds;
            return;
        }
        if (spec.mode == ExchangeMode::Range) {
            if (c.children && !spec.fixed_range_bounds) require(child(node, c).partitioning.bounds == spec.bounds,
                "Range Exchange input has another Bounds identity");
            c.output.partitioning.kind = PartitioningKind::Range;
            c.output.partitioning.partitions = spec.buckets;
            c.output.partitioning.bounds = spec.bounds;
            c.output.partitioning.fixed_range_bounds = spec.fixed_range_bounds;
            for (const auto &key : spec.range_order)
                c.output.partitioning.keys.push_back(output_value(node, key.value.value));
            return;
        }
        if (spec.mode != ExchangeMode::Hash)
            throw PhysicalCapabilityUnavailable("Range Exchange properties are not connected");
        c.output.partitioning.kind = PartitioningKind::Hash;
        c.output.partitioning.partitions = spec.buckets;
        c.output.partitioning.hash = spec.hash;
        for (const auto &key : spec.keys) c.output.partitioning.keys.push_back(output_value(node, key.value));
    }
    void visit(const HashPartitionedJoinNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        auto &c = context(ctx);
        for (size_t side = 0; side < 2; ++side) {
            auto r = any(node.inputs()[side].port);
            r.distribution.kind = DistributionKind::Clustered;
            r.distribution.key_match = spec.keys.size()==1?KeyMatch::ProvenSingleKeyAlternative:KeyMatch::Exact;
            for(const auto &key:spec.keys) r.distribution.keys.push_back(side?key.right:key.left);
            r.distribution.partitions = spec.buckets;
            r.distribution.hash = spec.hash;
            c.requirements.push_back(std::move(r));
        }
        if (c.children) {
            for (const auto &r : c.requirements)
                require(distribution_satisfies(c.children->at(r.port), r.distribution),
                    "Join input properties do not satisfy the selected common layout");
            if (spec.buckets == 1) establish_single(c);
            else if (spec.type == JoinType::Inner) {
                // Independent tuples from both inputs, never a concatenation of the two.
                for (const auto &input : node.inputs()) retain_hash(node, c.children->at(input.port), c.output, true);
            } else if (spec.type == JoinType::Left || spec.type == JoinType::Existence || spec.type == JoinType::LeftSemi || spec.type == JoinType::LeftAnti) {
                retain_hash(node, c.children->at(node.inputs()[0].port), c.output, true);
            } else if (spec.type == JoinType::Right || spec.type == JoinType::RightSemi || spec.type == JoinType::RightAnti) {
                retain_hash(node, c.children->at(node.inputs()[1].port), c.output, true);
            }
        }
    }
    void visit(const PartitionedNestedLoopJoinNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); const auto &spec = node.parameters();
        auto stream = any(spec.stream_port);
        auto replica = any(spec.replicated_port);
        if (!spec.cartesian) { replica.distribution.kind = DistributionKind::Broadcast; replica.distribution.partitions = 1; }
        c.requirements = {stream,replica};
        if (c.children) {
            for (const auto &r : c.requirements)
                require(distribution_satisfies(c.children->at(r.port),r.distribution), "non-equi Join input layout mismatch");
            if (spec.cartesian) { c.output.partitioning = {}; return; }
            auto layout = c.children->at(spec.stream_port).partitioning;
            // Inner matching can duplicate/filter streamed rows, but does not
            // move them between partitions. Retain a keyed layout only while
            // its original values and comparison semantics remain visible.
            for (auto &key : layout.keys) {
                const auto &stream = *std::find_if(node.inputs().begin(),node.inputs().end(),[&](const InputPort &input){return input.port==spec.stream_port;});
                const auto binding = std::find_if(stream.bindings.begin(),stream.bindings.end(),
                    [&](const SlotBinding &slot) { return slot.source_ordinal == key.ordinal && slot.value == key.value; });
                if (binding == stream.bindings.end()) { layout = {}; break; }
                const auto &input = stream.columns.at(binding->target_ordinal);
                const auto &columns = node.outputs().front().columns;
                const auto visible = std::find_if(columns.begin(), columns.end(),
                    [&](const PhysicalColumn &column) { return column.value == key.value &&
                        column.type == input.type && same_comparison(column.comparison,input.comparison); });
                if (visible == columns.end()) { layout = {}; break; }
                key = {{node.id(), node.outputs().front().port},static_cast<uint32_t>(visible-columns.begin()),key.value};
            }
            c.output.partitioning = std::move(layout);
            // Native Join algorithms need not preserve streamed row order.
        }
    }
    void visit(const BroadcastJoinNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        const auto &spec = node.parameters();
        for (const auto &input : node.inputs()) {
            auto r = any(input.port);
            if (input.port == spec.build_port) {
                r.distribution.kind = DistributionKind::Broadcast;
                r.distribution.partitions = 1;
            }
            c.requirements.push_back(std::move(r));
        }
        if (c.children) {
            require(distribution_satisfies(c.children->at(spec.build_port),
                std::find_if(c.requirements.begin(), c.requirements.end(),
                    [&](const InputRequirement &r) { return r.port == spec.build_port; })->distribution),
                "Broadcast Join build input is not replicated");
            if (single(c.children->at(spec.probe_port))) establish_single(c);
            else
                retain_hash(node, c.children->at(spec.probe_port), c.output, true);
            // No build-side equality expansion or ordering guarantee is inferred.
        }
    }
    void visit(const CompleteAggregateNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        auto &c = context(ctx);
        auto r = one(node.inputs().front().port);
        if (!spec.groups.empty()) {
            r.distribution.kind = DistributionKind::Clustered;
            r.distribution.keys = spec.hash?aggregate_routing_keys(spec):spec.groups;
            r.distribution.partitions = spec.buckets;
            r.distribution.hash = spec.hash;
        }
        c.requirements = {r};
        if (c.children) {
            require(distribution_satisfies(child(node, c), r.distribution), "aggregate input domain is incomplete");
            if (single(child(node, c))) establish_single(c);
            else if(!spec.groups.empty()) {
                const auto route=spec.routing_keys?*spec.routing_keys:spec.groups;
                retain_hash(node,child(node,c),c.output,true,&route);
            }
        }
    }
    void visit(const PartialAggregateNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        c.requirements = {any(node.inputs().front().port)};
        if (c.children && single(child(node, c))) establish_single(c);
        if(c.children && !single(child(node,c)) && !node.parameters().groups.empty()) {
            const auto &spec=node.parameters();
            const auto route=spec.routing_keys?*spec.routing_keys:spec.groups;
            retain_hash(node,child(node,c),c.output,true,&route);
        }
        // Partial output state roles/signatures remain those of the selected Spec.
    }
    static void aggregate_states(const PhysicalNode &node, const AggregateSpec &spec, ContractContext &c) {
        auto r = one(node.inputs().front().port);
        if (!spec.groups.empty()) {
            require(spec.hash.has_value() || spec.buckets == 1, "grouped state aggregate has no selected Hash contract");
            r.distribution.kind = DistributionKind::Clustered;
            r.distribution.keys = spec.hash?aggregate_routing_keys(spec):spec.groups;
            r.distribution.partitions = spec.buckets;
            r.distribution.hash = spec.hash;
            if (!spec.routing_keys && spec.groups.size() == 1 && spec.hash && spec.hash->key_types.size() == 2)
                r.distribution.key_match = KeyMatch::RepeatedSingleKey;
        }
        c.requirements = {r};
        if (c.children) {
            require(distribution_satisfies(child(node, c), r.distribution), "aggregate state input domain is incomplete");
            if (single(child(node, c))) establish_single(c);
            else if(!spec.groups.empty()) {
                const auto route=spec.routing_keys?*spec.routing_keys:spec.groups;
                retain_hash(node,child(node,c),c.output,true,&route);
            }
        }
    }
    void visit(const MergeAggregateNode &node, VisitContext &ctx) override {
        aggregate_states(node, node.parameters(), context(ctx));
    }
    void visit(const FinalAggregateNode &node, VisitContext &ctx) override {
        aggregate_states(node, node.parameters(), context(ctx));
    }
    void visit(const SortNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        auto &c = context(ctx);
        c.requirements = {spec.scope == OrderScope::Global ? one(node.inputs().front().port) : any(node.inputs().front().port)};
        if (c.children) {
            if (spec.scope == OrderScope::Global) require(single(child(node, c)), "global Sort requires Single input");
            if (spec.scope == OrderScope::PartitionLocal)
                shared_layout(node, c);
            else if (single(child(node, c))) establish_single(c);
            c.output.ordering.keys = output_order(node, spec.keys);
        }
    }
    void visit(const GlobalRankNode &node, VisitContext &ctx) override {
        auto &c=context(ctx); const auto &s=node.parameters();
        if(s.role==GlobalRankPhase::Prefix){complete(node,c);return;}
        c.requirements={any(node.inputs()[0].port)};
        if(s.role==GlobalRankPhase::Apply) {
            auto metadata=any(node.inputs()[1].port);metadata.distribution.kind=DistributionKind::Broadcast;
            c.requirements.push_back(metadata);
            if(c.children)require(distribution_satisfies(c.children->at(metadata.port),metadata.distribution),"GlobalRank prefix is not replicated");
        }
        // Rank outputs do not promise SQL result ordering or preserved key identity.
    }
    void visit(const OffsetNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); const auto &spec = node.parameters();
        if (spec.role == OffsetPhase::Prefix) { complete(node,c); return; }
        c.requirements = {any(node.inputs()[0].port)};
        if (spec.role == OffsetPhase::Count) return;
        auto metadata = any(node.inputs()[1].port);
        metadata.distribution.kind = DistributionKind::Broadcast;
        c.requirements.push_back(metadata);
        if (c.children) {
            require(distribution_satisfies(c.children->at(metadata.port),metadata.distribution), "Offset prefix is not replicated");
            const auto &input = child(node,c);
            if (!spec.order.empty() && !single(input)) {
                const auto &range = input.partitioning;
                require(range.kind == PartitioningKind::Range && !range.keys.empty() &&
                    range.keys.front().value == spec.order.front().value.value && range.keys.front().output == spec.order.front().value.output && range.keys.front().ordinal == spec.order.front().value.ordinal && range.bounds && range.bucket_groups.empty() &&
                    ordering_satisfies(input.ordering,{spec.order}), "ordered Offset lacks its complete Range sequence");
            }
            shared_layout(node,c);
            c.output.ordering.keys = output_order(node,spec.order);
        }
    }
    void visit(const RangeSummaryNode &node, VisitContext &ctx) override { context(ctx).requirements = {any(node.inputs().front().port)}; }
    void visit(const RangeBoundsNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        if(node.parameters().phase==BoundsPhase::Partial)c.requirements={any(node.inputs().front().port)};
        else complete(node,c);
        c.output.partitioning.bounds = node.parameters().bounds;
    }
    void visit(const RangeRouteNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        auto bounds = any(node.inputs()[1].port);
        bounds.distribution.kind = DistributionKind::Broadcast;
        bounds.distribution.partitions = 1;
        bounds.distribution.bounds = node.parameters().bounds;
        c.requirements = {any(node.inputs()[0].port), bounds};
        if (c.children) {
            require(distribution_satisfies(c.children->at(bounds.port), bounds.distribution),
                "Range Route lacks its complete selected Bounds");
            if (single(child(node, c))) establish_single(c);
        }
        c.output.partitioning.bounds = node.parameters().bounds;
    }
    void visit(const LimitNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        if (spec.role == SliceRole::LocalCandidate) {
            auto &c = context(ctx); auto r = any(node.inputs().front().port);
            r.ordering = spec.required_order; c.requirements = {r};
            if (c.children) {
                require(ordering_satisfies(child(node,c).ordering,r.ordering), "local Limit lost its selected input order");
                shared_layout(node,c);
                c.output.ordering.keys = output_order(node,spec.required_order);
            }
            return;
        }
        auto &c = context(ctx);
        auto r = one(node.inputs().front().port);
        r.ordering = spec.required_order;
        c.requirements = {r};
        if (c.children) {
            require(single(child(node, c)) && ordering_satisfies(child(node, c).ordering, r.ordering),
                "Limit input does not satisfy its complete ordered domain");
            establish_single(c);
            c.output.ordering.keys = output_order(node, spec.required_order);
        }
    }
    void visit(const TopNNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        if(spec.slice.role==SliceRole::LocalCandidate) {
            auto &c=context(ctx);c.requirements={any(node.inputs().front().port)};
            if(c.children) {
                if(single(child(node,c)))establish_single(c);
                c.output.ordering.keys=output_order(node,spec.order.keys);
            }
            return;
        }
        auto &c = context(ctx); complete(node, c);
        if (c.children) c.output.ordering.keys = output_order(node, spec.order.keys);
    }
};
} // namespace

bool same_hash_contract(const HashContract &a, const HashContract &b) {
    if (a.engine_version != b.engine_version || a.algorithm != b.algorithm || a.bucket_mapping != b.bucket_mapping ||
        !same_duckdb_types(a.key_types, b.key_types) || a.comparisons.size() != b.comparisons.size()) return false;
    for (size_t i = 0; i < a.comparisons.size(); ++i)
        if (!same_comparison(a.comparisons[i], b.comparisons[i])) return false;
    return true;
}
bool distribution_satisfies(const OutputProperties &output, const DistributionRequirement &requirement) {
    if (requirement.kind == DistributionKind::Clustered &&
        requirement.key_match == KeyMatch::ProvenSingleKeyAlternative && requirement.keys.size() == 1) {
        auto exact = requirement; exact.key_match = KeyMatch::Exact;
        if (distribution_satisfies(output, exact)) return true;
        for (const auto &alternative : output.proven_alternatives) {
            OutputProperties candidate; candidate.partitioning = alternative;
            if (distribution_satisfies(candidate, exact)) return true;
        }
        return false;
    }
    const auto &p = output.partitioning;
    if (requirement.kind == DistributionKind::Any) return true;
    if (requirement.bounds && p.bounds != requirement.bounds) return false;
    if (requirement.partitions && p.partitions != requirement.partitions) return false;
    if (requirement.kind == DistributionKind::Single) return single(output);
    if (requirement.kind == DistributionKind::Broadcast) return p.kind == PartitioningKind::Replicated;
    if (requirement.kind == DistributionKind::Clustered) {
        if (requirement.key_match == KeyMatch::RepeatedSingleKey) {
            return requirement.keys.size() == 1 && p.kind == PartitioningKind::Hash &&
                p.keys.size() == 2 && p.hash && requirement.hash && p.hash->key_types.size() == 2 &&
                p.hash->comparisons.size() == 2 && p.hash->key_types[0].EqualsIncludingCollation(p.hash->key_types[1]) &&
                same_comparison(p.hash->comparisons[0], p.hash->comparisons[1]) &&
                same_hash_contract(*p.hash, *requirement.hash) &&
                p.keys[0].value == requirement.keys[0].value && p.keys[1].value == requirement.keys[0].value &&
                p.bucket_groups.empty();
        }
        if (single(output) && !requirement.hash) return true;
        return p.kind == PartitioningKind::Hash && p.hash && requirement.hash &&
            same_hash_contract(*p.hash, *requirement.hash) && same_keys(p.keys, requirement.keys) &&
            p.bucket_groups.empty(); // AQE bucket mappings are not ordinary modulo layouts.
    }
    return false; // Broadcast/Range satisfaction must be connected explicitly later.
}
bool ordering_satisfies(const OrderingGuarantee &output, const SortKeys &required) {
    if (output.keys.size() < required.size()) return false;
    for (size_t i = 0; i < required.size(); ++i) {
        const auto &a = output.keys[i]; const auto &b = required[i];
        if (a.value.value != b.value.value || a.descending != b.descending || a.nulls_first != b.nulls_first ||
            !same_comparison(a.comparison, b.comparison)) return false;
    }
    return true;
}
InputRequirements physical_input_requirements(const PhysicalNode &node) {
    Contracts visitor;
    ContractContext context;
    node.accept(visitor, context);
    return context.requirements;
}
PhysicalOutputProperties derive_physical_output_properties(const PhysicalNode &node, const ChildProperties &children) {
    require(children.size() == node.inputs().size(), "child property count mismatch");
    Contracts visitor;
    ContractContext context;
    context.children = &children;
    node.accept(visitor, context);
    return {{node.outputs().front().port, std::move(context.output)}};
}

PhysicalOutputProperties derive_prepared_output_properties(const PhysicalNode &node, const ChildProperties &children) {
    const auto requirements = node.required_inputs();
    require(requirements.size() == node.inputs().size(), "incomplete physical input contract");
    for (const auto &requirement : requirements) {
        const auto found = children.find(requirement.port);
        require(found != children.end() && distribution_satisfies(found->second, requirement.distribution) &&
            ordering_satisfies(found->second.ordering, requirement.ordering), "unsatisfied prepared input contract");
    }
    return node.derive_output_properties(children);
}

} // namespace lemo::physical
