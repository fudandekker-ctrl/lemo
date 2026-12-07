#include "lemo/plan/capacity.hpp"
#include "lemo/plan/rdd.hpp"
#include <limits>
#include <numeric>
#include <set>

namespace lemo::physical {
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
        rdd.concatenated_inputs = node.kind() == PhysicalNodeKind::UnionAll &&
            !shared_union_partition_domain(prepared,graph,node);
        rdd.cartesian_inputs=node.kind()==PhysicalNodeKind::PartitionedNestedLoopJoin &&
            dynamic_cast<const PartitionedNestedLoopJoinNode &>(node).parameters().cartesian;
        rdd.partition_local_union = node.kind()==PhysicalNodeKind::UnionAll && !rdd.concatenated_inputs;
        rdd.partitions = std::move(domain); rdd.source = source; rdd.source_partitions = std::move(splits);
        for (const auto &input : node.inputs()) {
            PhysicalRDDDependency dependency;
            dependency.port = input.port; dependency.parent = graph.outputs.at(input.producer);
            dependency.producer = input.producer; dependency.kind = dependency_kind;
            if (node.kind() == PhysicalNodeKind::BroadcastJoin)
                dependency.replicated_input = input.port == dynamic_cast<const BroadcastJoinNode &>(node).parameters().build_port;
            if (node.kind() == PhysicalNodeKind::PartitionedNestedLoopJoin)
                dependency.replicated_input = input.domain == ConsumptionDomain::ReplicatedBuild;
            if (node.kind() == PhysicalNodeKind::ClosedSubquery)
                dependency.replicated_input = input.domain == ConsumptionDomain::ReplicatedBuild;
            if(node.kind()==PhysicalNodeKind::GlobalRank && dynamic_cast<const GlobalRankNode &>(node).parameters().role==GlobalRankPhase::Apply)
                dependency.replicated_input=input.port==node.inputs()[1].port;
            if (node.kind() == PhysicalNodeKind::Offset && dynamic_cast<const OffsetNode &>(node).parameters().role == OffsetPhase::Apply)
                dependency.replicated_input = input.port == node.inputs()[1].port;
            if (node.kind() == PhysicalNodeKind::RangeRoute)
                dependency.replicated_input = input.port == node.inputs()[1].port;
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
    void visit(const ValuesNode &node, VisitContext &context) override {
        if (node.inputs().empty()) get(context).add(node, {0});
        else unary(node, context);
    }
    void visit(const GeneratorNode &node, VisitContext &context) override {
        if (node.inputs().empty()) get(context).add(node, {0});
        else unary(node, context);
    }
    void visit(const SingleRegionNode &node, VisitContext &context) override {
        const auto &spec = node.parameters();
        if ((spec.reason == SingleRegionReason::ClosedNativeRegion &&
            (spec.semantic_families == std::vector<std::string>{"grouping_sets_state"} ||
            spec.semantic_families == std::vector<std::string>{"grouping_sets_input"} ||
            spec.semantic_families == std::vector<std::string>{"compressed_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"private_aggregate"} ||
            spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"})) ||
            (spec.reason == SingleRegionReason::ClosedEvaluation &&
            (spec.semantic_families == std::vector<std::string>{"evaluation_demand"} ||
            spec.semantic_families == std::vector<std::string>{"aggregate_demand"}))) {
            auto &c = get(context);
            for (size_t side = 0; side < node.inputs().size(); ++side)
                require(c.parent(node,side).partitions == std::vector<uint32_t>{0},
                    "closed native region input is not complete Single");
            c.add(node,{0}); return;
        }
        if (spec.reason != SingleRegionReason::SourceFree || !node.inputs().empty())
            throw PhysicalCapabilityUnavailable("RDD SingleRegion family is not connected");
        get(context).add(node, {0});
    }
    void visit(const PartitionLocalNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const SortNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const LimitNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const CompleteAggregateNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const PartialAggregateNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const MergeAggregateNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const FinalAggregateNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const DistinctNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const OrderedDistinctNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const GroupingSetsAggregateNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const WindowNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const WindowGroupLimitNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const GlobalRankNode &node, VisitContext &context) override {
        auto &c=get(context);
        if(node.parameters().role==GlobalRankPhase::Prefix) {
            require(c.parent(node).partitions==std::vector<uint32_t>{0},"GlobalRank prefix incomplete");c.add(node,{0});return;
        }
        if(node.parameters().role==GlobalRankPhase::Apply)require(c.parent(node,1).partitions==std::vector<uint32_t>{0},"GlobalRank metadata incomplete");
        unary(node,context);
    }
    void visit(const OffsetNode &node, VisitContext &context) override {
        auto &c = get(context);
        if (node.parameters().role == OffsetPhase::Prefix) {
            require(c.parent(node).partitions == std::vector<uint32_t>{0}, "Offset count domain is not complete Single");
            c.add(node,{0}); return;
        }
        if (node.parameters().role == OffsetPhase::Apply)
            require(c.parent(node,1).partitions == std::vector<uint32_t>{0}, "Offset prefix domain is incomplete");
        unary(node,context);
    }
    void visit(const RangeSummaryNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const RangeBoundsNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const RangeRouteNode &node, VisitContext &context) override {
        auto &c = get(context);
        require(c.parent(node, 1).partitions == std::vector<uint32_t>{0}, "Range Bounds domain is incomplete");
        c.add(node, c.parent(node, 0).partitions);
    }
    void visit(const ClosedSubqueryNode &node, VisitContext &context) override {
        auto &c = get(context);const auto &spec=node.parameters();
        if(spec.stream_port) {
            const PhysicalRDD *stream=nullptr;
            for(size_t side=0;side<node.inputs().size();++side) {
                if (node.inputs()[side].domain == ConsumptionDomain::PerPartition) stream = &c.parent(node, side);
                else require(c.parent(node,side).partitions==std::vector<uint32_t>{0},"closed subquery replica domain is incomplete");
            }
            require(stream,"closed subquery outer domain missing");c.add(node,stream->partitions);return;
        }
        for (size_t side = 0; side < node.inputs().size(); ++side)
            require(c.parent(node, side).partitions == std::vector<uint32_t>{0},
                "closed subquery requires complete Single parents");
        c.add(node, {0});
    }
    void visit(const SharedBoundaryNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const SharedReadNode &node, VisitContext &context) override { unary(node, context); }
    void visit(const TopNNode &node, VisitContext &context) override {

        unary(node, context);
    }
    void visit(const SingleJoinNode &node, VisitContext &context) override {
        auto &c = get(context);
        require(c.parent(node, 0).partitions == std::vector<uint32_t>{0} &&
            c.parent(node, 1).partitions == std::vector<uint32_t>{0}, "Single Join requires complete Single parents");
        c.add(node, {0});
    }
    void visit(const SetOperationNode &node, VisitContext &context) override {
        auto &c=get(context);
        std::vector<uint32_t> expected(node.parameters().hash?node.parameters().buckets:1);
        std::iota(expected.begin(),expected.end(),0);
        require(c.parent(node,0).partitions==expected && c.parent(node,1).partitions==expected,
            "Set input partition domains differ from the selected complete groups");
        c.add(node,std::move(expected));
    }
    void visit(const UnionAllNode &node, VisitContext &context) override {
        auto &c = get(context);
        if(shared_union_partition_domain(c.prepared,c.graph,node)) {
            size_t largest=0;
            for(size_t side=1;side<node.inputs().size();++side)
                if(c.parent(node,side).partitions.size()>c.parent(node,largest).partitions.size())largest=side;
            c.add(node,c.parent(node,largest).partitions);return;
        }
        size_t count = 0;
        for (size_t side = 0; side < node.inputs().size(); ++side) count += c.parent(node, side).partitions.size();
        require(count > 0, "empty Union partition domain");
        if (count > max_execution_partitions) {
            std::string inputs;
            const auto shown = std::min<size_t>(node.inputs().size(), 16);
            for (size_t side = 0; side < shown; ++side) {
                const auto &parent = c.parent(node,side);
                inputs += " node=" + std::to_string(parent.output.node.value) +
                    "/partitions=" + std::to_string(parent.partitions.size());
            }
            throw PlanCapacityExceeded("Union partition count " + std::to_string(count) +
                " exceeds " + std::to_string(max_execution_partitions) + " node=" + std::to_string(node.id().value) + " input_count=" +
                std::to_string(node.inputs().size()) + " inputs_shown=" + std::to_string(shown) + inputs);
        }
        std::vector<uint32_t> domain(count); std::iota(domain.begin(), domain.end(), 0);
        c.add(node, std::move(domain));
    }
    void visit(const HashPartitionedJoinNode &node, VisitContext &context) override {
        auto &c = get(context);
        require(c.parent(node, 0).partitions == c.parent(node, 1).partitions, "Join partition domains differ");
        c.add(node, c.parent(node).partitions);
    }
    void visit(const PartitionedNestedLoopJoinNode &node, VisitContext &context) override {
        auto &c = get(context);
        const auto &spec=node.parameters();
        if(spec.cartesian) {
            const auto left = c.parent(node,0).partitions.size(), right = c.parent(node,1).partitions.size();
            const uint64_t count=uint64_t(left)*right;
            require(count > 0,"empty Cartesian partition domain");
            if (count > max_execution_partitions) {
                const auto &estimates = c.prepared.plan().estimates();
                const auto size = [&](size_t side) {
                    const auto &port = node.inputs()[side];
                    const auto found = estimates.find(port.producer);
                    const auto bytes = found == estimates.end() ? std::nullopt :
                        estimate_row_bytes(found->second, port.columns);
                    return bytes ? std::to_string(*bytes) : std::string("unknown");
                };
                throw PlanCapacityExceeded("Cartesian partition pair count " + std::to_string(count) +
                    " exceeds " + std::to_string(max_execution_partitions) + " (" +
                    std::to_string(c.parent(node,0).partitions.size()) + " x " +
                    std::to_string(c.parent(node,1).partitions.size()) +
                    "; estimated input row bytes: left=" + size(0) + ", right=" + size(1) + ") node=" + std::to_string(node.id().value) +
                    " left_partitions=" + std::to_string(left) + " right_partitions=" + std::to_string(right) +
                    " pairs=" + std::to_string(count));
            }
            std::vector<uint32_t> domain(count);std::iota(domain.begin(),domain.end(),0);
            c.add(node,std::move(domain));return;
        }
        const size_t stream = node.inputs().front().domain == ConsumptionDomain::PerPartition ? 0 : 1;
        const size_t replica = 1 - stream;
        require(c.parent(node,replica).partitions==std::vector<uint32_t>{0},"non-equi replica domain is incomplete");
        c.add(node,c.parent(node,stream).partitions);
    }
    void visit(const BroadcastJoinNode &node, VisitContext &context) override {
        auto &c = get(context); const auto &spec = node.parameters();
        const size_t build = node.inputs()[0].port == spec.build_port ? 0 : 1;
        const size_t probe = node.inputs()[0].port == spec.probe_port ? 0 : 1;
        require(c.parent(node, build).partitions == std::vector<uint32_t>{0},
            "Broadcast build must have one complete logical partition");
        c.add(node, c.parent(node, probe).partitions);
    }
    void visit(const ExchangeNode &node, VisitContext &context) override {
        auto &c = get(context); const auto &spec = node.parameters();
        if (spec.mode == ExchangeMode::Gather) { c.add(node, {0}, {}, {}, DependencyKind::Gather); return; }
        if (spec.mode == ExchangeMode::Broadcast) { c.add(node, {0}, {}, {}, DependencyKind::Broadcast); return; }
        if (spec.mode == ExchangeMode::Range) {
            std::vector<uint32_t> domain(spec.buckets); std::iota(domain.begin(), domain.end(), 0);
            c.add(node, std::move(domain), {}, {}, DependencyKind::RangeExchange); return;
        }
        if (spec.mode != ExchangeMode::Hash && spec.mode != ExchangeMode::RoundRobin)
            throw PhysicalCapabilityUnavailable("RDD lowering has no selected Exchange mode");
        std::vector<uint32_t> domain(spec.buckets); std::iota(domain.begin(), domain.end(), 0);
        c.add(node, std::move(domain), {}, {},
            spec.mode == ExchangeMode::Hash ? DependencyKind::HashExchange : DependencyKind::RoundRobinExchange);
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
} // namespace lemo::physical
