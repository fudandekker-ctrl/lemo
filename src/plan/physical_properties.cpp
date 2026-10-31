#include "cspark/plan/physical_nodes.hpp"
#include <algorithm>

namespace cspark::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan(message);
}
bool same_comparison(const ComparisonSemantics &a, const ComparisonSemantics &b) {
    return a.domain == b.domain && a.collation == b.collation &&
        a.nulls_equal == b.nulls_equal && a.nans_equal == b.nans_equal;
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
            if (column.type != input.columns[target].type ||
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
        complete(node, context(ctx));
    }
    void visit(const SingleJoinNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    void visit(const GroupingSetsAggregateNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    void visit(const DistinctNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    void visit(const SetOperationNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    void visit(const ClosedSubqueryNode &node, VisitContext &ctx) override { complete(node, context(ctx)); }
    void visit(const SharedBoundaryNode &node, VisitContext &ctx) override { shared_layout(node, context(ctx)); }
    void visit(const SharedReadNode &node, VisitContext &ctx) override { shared_layout(node, context(ctx)); }
    void visit(const UnionAllNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        for (const auto &input : node.inputs()) c.requirements.push_back(any(input.port));
        // Concatenated branch partitions have a new domain, no inherited layout or order.
    }
    void visit(const OrderedDistinctNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); complete(node, c);
        c.requirements.front().ordering = node.parameters().selection_order;
        if (c.children) require(ordering_satisfies(child(node, c).ordering, c.requirements.front().ordering),
            "DISTINCT ON input lacks its selection order");
        // Native selection ordering is not a materialized output-order proof.
    }
    void visit(const WindowNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); complete(node, c);
        const auto &spec = node.parameters();
        auto &order = c.requirements.front().ordering;
        for (const auto &key : spec.partition_keys) {
            const auto &input = node.inputs().front();
            const auto binding = std::find_if(input.bindings.begin(), input.bindings.end(),
                [&](const SlotBinding &slot) { return slot.source_ordinal == key.ordinal; });
            require(binding != input.bindings.end(), "window partition key has no input slot");
            order.push_back({key, false, false, input.columns.at(binding->target_ordinal).comparison});
        }
        order.insert(order.end(), spec.order.begin(), spec.order.end());
        if (c.children) require(ordering_satisfies(child(node, c).ordering, order),
            "Window input lacks its partition/order requirement");
        // This implementation executes one complete window domain. It does
        // not claim Hash placement or globally ordered Window output.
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
            spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"})) {
            complete(node, context(ctx)); return;
        }
        if (spec.reason != SingleRegionReason::SourceFree || !node.inputs().empty())
            throw PhysicalCapabilityUnavailable("SingleRegion family properties are not connected");
        establish_single(context(ctx));
    }
    void visit(const PartitionLocalNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        const auto &order = node.parameters().input_order;
        if (!order.empty()) {
            auto requirement = one(node.inputs().front().port);
            requirement.ordering = order;
            c.requirements = {std::move(requirement)};
            if (c.children) require(single(child(node, c)) && ordering_satisfies(child(node, c).ordering, order),
                "ordered local program lacks its complete input order");
            establish_single(c);
            if (c.children) c.output.ordering.keys = output_order(node, order);
        } else {
            c.requirements = {any(node.inputs().front().port)};
            if (c.children && single(child(node, c))) establish_single(c);
        }
        // Only the declared ordered computation proves order; no Hash or file-read inference.
    }
    void visit(const ExchangeNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        c.requirements = {any(node.inputs().front().port)};
        const auto &spec = node.parameters();
        if (spec.mode == ExchangeMode::Gather) { establish_single(c); return; }
        if (spec.mode == ExchangeMode::Broadcast) {
            c.output.partitioning.kind = PartitioningKind::Replicated;
            c.output.partitioning.partitions = 1;
            if (c.children) c.output.partitioning.bounds = child(node, c).partitioning.bounds;
            return;
        }
        if (spec.mode == ExchangeMode::Range) {
            if (c.children) require(child(node, c).partitioning.bounds == spec.bounds,
                "Range Exchange input has another Bounds identity");
            c.output.partitioning.kind = PartitioningKind::Range;
            c.output.partitioning.partitions = spec.buckets;
            c.output.partitioning.bounds = spec.bounds;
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
        if (spec.keys.size() != 1)
            throw PhysicalCapabilityUnavailable("only single-key Hash Join properties are connected");
        auto &c = context(ctx);
        for (size_t side = 0; side < 2; ++side) {
            auto r = any(node.inputs()[side].port);
            r.co_partition_group = 1;
            r.distribution.kind = DistributionKind::Clustered;
            r.distribution.keys = {side ? spec.keys.front().right : spec.keys.front().left};
            r.distribution.partitions = spec.buckets;
            r.distribution.hash = spec.hash;
            c.requirements.push_back(std::move(r));
        }
        if (c.children) {
            for (const auto &r : c.requirements)
                require(distribution_satisfies(c.children->at(r.port), r.distribution),
                    "Join input properties do not satisfy the selected common layout");
            if (spec.buckets == 1) establish_single(c);
            // No automatic Join-output Hash propagation in the first slice.
        }
    }
    void visit(const PartitionedNestedLoopJoinNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); const auto &spec = node.parameters();
        auto stream = any(spec.stream_port);
        auto replica = any(spec.replicated_port);
        replica.distribution.kind = DistributionKind::Broadcast; replica.distribution.partitions = 1;
        c.requirements = {stream,replica};
        if (c.children) {
            for (const auto &r : c.requirements)
                require(distribution_satisfies(c.children->at(r.port),r.distribution), "non-equi Join input layout mismatch");
            auto layout = c.children->at(spec.stream_port).partitioning;
            // Inner matching can duplicate/filter streamed rows, but does not
            // move them between partitions. Retain a keyed layout only while
            // its original values and comparison semantics remain visible.
            for (auto &key : layout.keys) {
                const auto &stream = node.inputs()[0];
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
            // The probe domain is retained, but no new Hash/order guarantee is inferred.
        }
    }
    void visit(const CompleteAggregateNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        auto &c = context(ctx);
        auto r = one(node.inputs().front().port);
        if (!spec.groups.empty()) {
            r.distribution.kind = DistributionKind::Clustered;
            r.distribution.keys = {spec.groups.front()};
            r.distribution.partitions = spec.buckets;
            r.distribution.hash = spec.hash;
        }
        c.requirements = {r};
        if (c.children) {
            require(distribution_satisfies(child(node, c), r.distribution), "aggregate input domain is incomplete");
            if (single(child(node, c))) establish_single(c);
        }
    }
    void visit(const PartialAggregateNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        c.requirements = {any(node.inputs().front().port)};
        if (c.children && single(child(node, c))) establish_single(c);
        // Partial output state roles/signatures remain those of the selected Spec.
    }
    static void aggregate_states(const PhysicalNode &node, const AggregateSpec &spec, ContractContext &c) {
        auto r = one(node.inputs().front().port);
        if (!spec.groups.empty()) {
            require(spec.hash.has_value(), "grouped state aggregate has no selected Hash contract");
            r.distribution.kind = DistributionKind::Clustered;
            r.distribution.keys = {spec.groups.front()};
            r.distribution.partitions = spec.buckets;
            r.distribution.hash = spec.hash;
        }
        c.requirements = {r};
        if (c.children) {
            require(distribution_satisfies(child(node, c), r.distribution), "aggregate state input domain is incomplete");
            if (single(child(node, c))) establish_single(c);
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
            if (spec.scope == OrderScope::PartitionLocal && child(node, c).partitioning.kind == PartitioningKind::Range)
                shared_layout(node, c);
            else if (single(child(node, c))) establish_single(c);
            c.output.ordering.keys = output_order(node, spec.keys);
        }
    }
    void visit(const RangeBoundsNode &node, VisitContext &ctx) override {
        auto &c = context(ctx); complete(node, c);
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
        if (spec.role != SliceRole::GlobalFinal)
            throw PhysicalCapabilityUnavailable("local candidate Limit is not connected");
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
        if (spec.slice.role != SliceRole::GlobalFinal || spec.order.scope != OrderScope::Global)
            throw PhysicalCapabilityUnavailable("local-candidate TopN is not connected");
        auto &c = context(ctx); complete(node, c);
        if (c.children) c.output.ordering.keys = output_order(node, spec.order.keys);
    }
};
} // namespace

bool same_hash_contract(const HashContract &a, const HashContract &b) {
    if (a.engine_version != b.engine_version || a.algorithm != b.algorithm || a.bucket_mapping != b.bucket_mapping ||
        a.key_types != b.key_types || a.comparisons.size() != b.comparisons.size()) return false;
    for (size_t i = 0; i < a.comparisons.size(); ++i)
        if (!same_comparison(a.comparisons[i], b.comparisons[i])) return false;
    return true;
}
bool distribution_satisfies(const OutputProperties &output, const DistributionRequirement &requirement) {
    const auto &p = output.partitioning;
    if (requirement.kind == DistributionKind::Any) return true;
    if (requirement.bounds && p.bounds != requirement.bounds) return false;
    if (requirement.partitions && p.partitions != requirement.partitions) return false;
    if (requirement.kind == DistributionKind::Single) return single(output);
    if (requirement.kind == DistributionKind::Broadcast) return p.kind == PartitioningKind::Replicated;
    if (requirement.kind == DistributionKind::Clustered) {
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

} // namespace cspark::physical
