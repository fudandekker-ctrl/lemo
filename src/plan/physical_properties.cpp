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
public:
    void visit(const SourceNode &, VisitContext &) override {}
    void visit(const EmptyNode &, VisitContext &ctx) override { establish_single(context(ctx)); }
    void visit(const SingleRegionNode &node, VisitContext &ctx) override {
        if (node.parameters().reason != SingleRegionReason::SourceFree || !node.inputs().empty())
            throw PhysicalCapabilityUnavailable("only source-free SingleRegion properties are connected");
        establish_single(context(ctx));
    }
    void visit(const PartitionLocalNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        c.requirements = {any(node.inputs().front().port)};
        if (c.children && single(child(node, c))) establish_single(c);
        // Do not infer Hash or preserved materialized read order from a region name.
    }
    void visit(const ExchangeNode &node, VisitContext &ctx) override {
        auto &c = context(ctx);
        c.requirements = {any(node.inputs().front().port)};
        const auto &spec = node.parameters();
        if (spec.mode == ExchangeMode::Gather) { establish_single(c); return; }
        if (spec.mode != ExchangeMode::Hash)
            throw PhysicalCapabilityUnavailable("only Hash/Gather Exchange properties are connected");
        c.output.partitioning.kind = PartitioningKind::Hash;
        c.output.partitioning.partitions = spec.buckets;
        c.output.partitioning.hash = spec.hash;
        for (const auto &key : spec.keys) c.output.partitioning.keys.push_back(output_value(node, key.value));
    }
    void visit(const HashPartitionedJoinNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        if (spec.type != JoinType::Inner || spec.keys.size() != 1)
            throw PhysicalCapabilityUnavailable("only single-key Inner Join properties are connected");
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
    void visit(const SortNode &node, VisitContext &ctx) override {
        const auto &spec = node.parameters();
        auto &c = context(ctx);
        c.requirements = {spec.scope == OrderScope::Global ? one(node.inputs().front().port) : any(node.inputs().front().port)};
        if (c.children) {
            if (spec.scope == OrderScope::Global) require(single(child(node, c)), "global Sort requires Single input");
            if (single(child(node, c))) establish_single(c);
            c.output.ordering.keys = output_order(node, spec.keys);
        }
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
    if (requirement.partitions && p.partitions != requirement.partitions) return false;
    if (requirement.kind == DistributionKind::Single) return single(output);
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
