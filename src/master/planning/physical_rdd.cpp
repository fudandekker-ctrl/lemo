#include "cspark/plan/rdd.hpp"
#include <limits>
#include <numeric>
#include <set>

namespace cspark::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan("RDD lowering: " + message);
}
struct LowerContext : VisitContext {
    const PreparedPhysicalPlan &prepared;
    const SourceSplitProvider &provider;
    PhysicalRDDGraph graph;
    uint64_t next_rdd = 1;
    LowerContext(const PreparedPhysicalPlan &p, const SourceSplitProvider &s) : prepared(p), provider(s) {
        graph.identity = p.plan().identity(); graph.session = p.plan().session();
    }
    const PhysicalRDD &parent(const PhysicalNode &node, size_t side = 0) const {
        return graph.rdds.at(graph.outputs.at(node.inputs().at(side).producer));
    }
    void add(const PhysicalNode &node, std::vector<uint32_t> domain,
             std::optional<SourceId> source = {}, std::vector<PhysicalSourcePartition> splits = {},
             DependencyKind dependency_kind = DependencyKind::Narrow) {
        require(node.outputs().size() == 1, "only single-output nodes are connected");
        require(next_rdd < std::numeric_limits<uint64_t>::max(), "RDD identity exhausted");
        const auto &output = node.outputs().front();
        PhysicalRDD rdd; rdd.id = RddId(next_rdd++); rdd.output = {node.id(), output.port}; rdd.dataset = output.dataset;
        rdd.partitions = std::move(domain); rdd.source = source; rdd.source_partitions = std::move(splits);
        for (const auto &input : node.inputs()) {
            PhysicalRDDDependency dependency;
            dependency.port = input.port; dependency.parent = graph.outputs.at(input.producer);
            dependency.producer = input.producer; dependency.kind = dependency_kind;
            if (dependency_kind != DependencyKind::Narrow) dependency.exchange = node.id();
            rdd.inputs.push_back(std::move(dependency));
        }
        require(graph.outputs.emplace(rdd.output, rdd.id).second, "duplicate physical output");
        const auto id = rdd.id; graph.rdds.emplace(id, std::move(rdd));
    }
};
class LowerPartitions final : public UnavailablePhysicalNodeVisitor {
    static LowerContext &get(VisitContext &context) { return static_cast<LowerContext &>(context); }
    static void unary(const PhysicalNode &node, VisitContext &context) {
        auto &c = get(context); c.add(node, c.parent(node).partitions);
    }
public:
    void visit(const SourceNode &node, VisitContext &context) override {
        auto &c = get(context); const auto &source = c.prepared.plan().sources().at(node.parameters().source);
        auto splits = c.provider ? c.provider(source) : fixed_source_partitions(source);
        validate_source_partitions(source, splits);
        std::vector<uint32_t> domain; for (const auto &split : splits) domain.push_back(split.id);
        c.add(node, std::move(domain), source.id, std::move(splits));
    }
    void visit(const EmptyNode &node, VisitContext &context) override { get(context).add(node, {0}); }
    void visit(const SingleRegionNode &node, VisitContext &context) override {
        if (node.parameters().reason != SingleRegionReason::SourceFree || !node.inputs().empty())
            throw PhysicalCapabilityUnavailable("RDD lowering only supports source-free SingleRegion");
        get(context).add(node, {0});
    }
    void visit(const PartitionLocalNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const SortNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const LimitNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const CompleteAggregateNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const HashPartitionedJoinNode &node, VisitContext &context) override {
        auto &c = get(context);
        require(c.parent(node, 0).partitions == c.parent(node, 1).partitions, "Join partition domains differ");
        c.add(node, c.parent(node).partitions);
    }
    void visit(const ExchangeNode &node, VisitContext &context) override {
        auto &c = get(context); const auto &spec = node.parameters();
        if (spec.mode == ExchangeMode::Gather) { c.add(node, {0}, {}, {}, DependencyKind::Gather); return; }
        if (spec.mode != ExchangeMode::Hash)
            throw PhysicalCapabilityUnavailable("RDD lowering only supports Hash/Gather Exchange");
        std::vector<uint32_t> domain(spec.buckets); std::iota(domain.begin(), domain.end(), 0);
        c.add(node, std::move(domain), {}, {}, DependencyKind::HashExchange);
    }
};
} // namespace

PartitionedPhysicalPlan lower_physical_partitions(const PreparedPhysicalPlan &prepared, const SourceSplitProvider &provider) {
    prepared.plan().validate();
    LowerContext context(prepared, provider); LowerPartitions visitor;
    std::set<NodeId> done;
    std::vector<std::pair<NodeId, bool>> stack{{prepared.plan().result().root.node, false}};
    while (!stack.empty()) {
        const auto entry = stack.back(); stack.pop_back();
        if (done.count(entry.first)) continue;
        const auto &node = prepared.plan().node(entry.first);
        if (!entry.second) {
            stack.push_back({entry.first, true});
            for (auto input = node.inputs().rbegin(); input != node.inputs().rend(); ++input)
                if (!done.count(input->producer.node)) stack.push_back({input->producer.node, false});
            continue;
        }
        node.accept(visitor, context); done.insert(entry.first);
    }
    context.graph.result = context.graph.outputs.at(prepared.plan().result().root);
    validate_physical_rdd_graph(prepared, context.graph);
    return PartitionedPhysicalPlan(std::move(context.graph));
}
} // namespace cspark::physical
