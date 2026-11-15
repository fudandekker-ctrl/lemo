#include "cspark/plan/physical_plan.hpp"
#include "cspark/common/startup_trace.hpp"
#include <algorithm>
#include <limits>
#include <set>

namespace cspark::physical {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw InvalidPhysicalPlan(message);
}
// A replacement boundary retains its complete schema and ValueIds. Only the
// producer identity changes; native regions bind their input by port and slot.
struct RebindContext : VisitContext {
    NodeDescription description;
    std::map<OutputRef, OutputRef> replacements;
    PhysicalNodePtr result;
    void rebind(PhysicalValueRef &value) const {
        const auto found = replacements.find(value.output);
        if (found != replacements.end()) value.output = found->second;
    }
    void rebind(SortKeys &keys) const { for (auto &key : keys) rebind(key.value); }
};
class Rebind final : public UnavailablePhysicalNodeVisitor {
    static RebindContext &get(VisitContext &c) { return static_cast<RebindContext &>(c); }
public:
#define SIMPLE(Name) void visit(const Name##Node &node, VisitContext &base) override { \
    auto &c = get(base); c.result = std::make_unique<Name##Node>(c.description, node.parameters()); }
    SIMPLE(Source)
    SIMPLE(Empty)
    SIMPLE(Values)
    SIMPLE(Generator)
    SIMPLE(SingleRegion)
    SIMPLE(SingleJoin)
    SIMPLE(UnionAll)
    SIMPLE(SharedBoundary)
    SIMPLE(SharedRead)
#undef SIMPLE
    void visit(const PartitionLocalNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters(); c.rebind(spec.input_order);
        c.result = std::make_unique<PartitionLocalNode>(c.description, std::move(spec));
    }
    void visit(const ExchangeNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.keys) c.rebind(key);
        c.rebind(spec.range_order);
        c.result = std::make_unique<ExchangeNode>(c.description, std::move(spec));
    }
    void visit(const HashPartitionedJoinNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.keys) { c.rebind(key.left); c.rebind(key.right); }
        c.result = std::make_unique<HashPartitionedJoinNode>(c.description, std::move(spec));
    }
    void visit(const PartitionedNestedLoopJoinNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        c.result = std::make_unique<PartitionedNestedLoopJoinNode>(c.description,std::move(spec));
    }
    void visit(const BroadcastJoinNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.join.keys) { c.rebind(key.left); c.rebind(key.right); }
        c.result = std::make_unique<BroadcastJoinNode>(c.description, std::move(spec));
    }
    void visit(const CompleteAggregateNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.groups) c.rebind(key);
        c.result = std::make_unique<CompleteAggregateNode>(c.description, std::move(spec));
    }
    void visit(const GroupingSetsAggregateNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.aggregate.groups) c.rebind(key);
        c.result = std::make_unique<GroupingSetsAggregateNode>(c.description, std::move(spec));
    }
    void visit(const SetOperationNode &node, VisitContext &base) override {
        auto &c=get(base);auto spec=node.parameters();for(auto &key:spec.keys)c.rebind(key);
        c.result=std::make_unique<SetOperationNode>(c.description,std::move(spec));
    }
    void visit(const DistinctNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.keys) c.rebind(key);
        c.result = std::make_unique<DistinctNode>(c.description, std::move(spec));
    }
    void visit(const OrderedDistinctNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.keys) c.rebind(key);
        c.rebind(spec.selection_order);
        c.result = std::make_unique<OrderedDistinctNode>(c.description, std::move(spec));
    }
    void visit(const WindowNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.partition_keys) c.rebind(key);
        c.rebind(spec.order);
        c.result = std::make_unique<WindowNode>(c.description, std::move(spec));
    }
    void visit(const WindowGroupLimitNode &node, VisitContext &base) override {
        auto &c=get(base);auto spec=node.parameters();
        for(auto &key:spec.partition_keys)c.rebind(key);c.rebind(spec.order);
        c.result=std::make_unique<WindowGroupLimitNode>(c.description,std::move(spec));
    }
    void visit(const PartialAggregateNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.groups) c.rebind(key);
        c.result = std::make_unique<PartialAggregateNode>(c.description, std::move(spec));
    }
    void visit(const MergeAggregateNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.groups) c.rebind(key);
        c.result = std::make_unique<MergeAggregateNode>(c.description, std::move(spec));
    }
    void visit(const FinalAggregateNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.groups) c.rebind(key);
        c.result = std::make_unique<FinalAggregateNode>(c.description, std::move(spec));
    }
    void visit(const ClosedSubqueryNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        for (auto &key : spec.correlation) c.rebind(key);
        c.result = std::make_unique<ClosedSubqueryNode>(c.description, std::move(spec));
    }
    void visit(const SortNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters(); c.rebind(spec.keys);
        c.result = std::make_unique<SortNode>(c.description, std::move(spec));
    }
    void visit(const LimitNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters(); c.rebind(spec.required_order);
        c.result = std::make_unique<LimitNode>(c.description, std::move(spec));
    }
    void visit(const TopNNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters();
        c.rebind(spec.order.keys); c.rebind(spec.slice.required_order);
        c.result = std::make_unique<TopNNode>(c.description, std::move(spec));
    }
    void visit(const GlobalRankNode &node, VisitContext &base) override {
        auto &c=get(base);auto spec=node.parameters();c.rebind(spec.order);
        c.result=std::make_unique<GlobalRankNode>(c.description,std::move(spec));
    }
    void visit(const OffsetNode &node, VisitContext &base) override {
        auto &c=get(base);auto spec=node.parameters();c.rebind(spec.order);
        c.result=std::make_unique<OffsetNode>(c.description,std::move(spec));
    }
    void visit(const RangeSummaryNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters(); c.rebind(spec.order);
        c.result = std::make_unique<RangeSummaryNode>(c.description, std::move(spec));
    }
    void visit(const RangeBoundsNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters(); c.rebind(spec.order);
        c.result = std::make_unique<RangeBoundsNode>(c.description, std::move(spec));
    }
    void visit(const RangeRouteNode &node, VisitContext &base) override {
        auto &c = get(base); auto spec = node.parameters(); c.rebind(spec.order);
        c.result = std::make_unique<RangeRouteNode>(c.description, std::move(spec));
    }
};
PhysicalNodePtr rebound(const PhysicalNode &node, NodeDescription description) {
    RebindContext context; context.description = std::move(description);
    for (size_t i = 0; i < node.inputs().size(); ++i) {
        const auto before = node.inputs()[i].producer;
        const auto after = context.description.inputs[i].producer;
        const auto found = context.replacements.find(before);
        require(found == context.replacements.end() || found->second == after,
            "shared producer requires distinct explicit input occurrences");
        context.replacements[before] = after;
    }
    Rebind visitor; node.accept(visitor, context); return std::move(context.result);
}
} // namespace

PreparedPhysicalPlan prepare_physical_plan(DraftPhysicalPlan draft, const PhysicalPreparationOptions &options) {
    // Optional proofs never disable mandatory requirement enforcement.
    const auto &original = draft.plan(); original.validate();
    if (options.hash_reuse) validate_hash_partitioning_reuse(original, *options.hash_reuse);
    DraftPhysicalPlan result(original.identity(), original.session());
    for (const auto &source : original.sources()) result.add_source(source.second);
    uint64_t next_node = 1, next_dataset = 1;
    for (const auto &entry : original.nodes()) {
        require(entry.first.value < std::numeric_limits<uint64_t>::max(), "node identity exhausted");
        next_node = std::max(next_node, entry.first.value + 1);
        for (const auto &output : entry.second->outputs()) {
            require(output.dataset.value < std::numeric_limits<uint64_t>::max(), "dataset identity exhausted");
            next_dataset = std::max(next_dataset, output.dataset.value + 1);
        }
    }
    std::map<OutputRef, OutputProperties> properties;
    std::vector<PropertyEvidence> evidence;
    std::map<OutputRef, bool> hash_reuse_eligible;
    auto append = [&](PhysicalNodePtr node, const std::string &rule) {
        ChildProperties children; std::vector<OutputRef> parents;
        for (const auto &input : node->inputs()) {
            children.emplace(input.port, properties.at(input.producer)); parents.push_back(input.producer);
        }
        const auto requirements = node->required_inputs();
        require(requirements.size() == node->inputs().size(), "incomplete physical input contract");
        for (const auto &r : requirements) {
            require(distribution_satisfies(children.at(r.port), r.distribution) &&
                ordering_satisfies(children.at(r.port).ordering, r.ordering), "unsatisfied prepared input contract");
        }
        for (auto &output : node->derive_output_properties(children)) {
            OutputRef ref{node->id(), output.first};
            bool eligible = node->kind() == PhysicalNodeKind::Exchange;
            if (eligible) {
                const auto &exchange = dynamic_cast<const ExchangeNode &>(*node).parameters();
                // A repeated input slot needs an alias-equivalence proof at the
                // Shuffle boundary. Keep a conservative Exchange without it.
                if (exchange.mode == ExchangeMode::Hash && exchange.keys.size() > 1) {
                    std::map<ValueId, size_t> occurrences;
                    for (const auto &column : node->outputs().front().columns) ++occurrences[column.value];
                    for (const auto &key : exchange.keys) eligible = eligible && occurrences[key.value] == 1;
                }
            }
            if (options.hash_reuse && options.hash_reuse->retained_outputs.count(ref)) {
                eligible = true;
                for (const auto &input : node->inputs()) {
                    if (node->kind() == PhysicalNodeKind::BroadcastJoin && input.port !=
                        dynamic_cast<const BroadcastJoinNode &>(*node).parameters().probe_port) continue;
                    eligible = eligible && hash_reuse_eligible.at(input.producer);
                }
            }
            hash_reuse_eligible.emplace(ref, eligible);
            const bool retained_hash = output.second.partitioning.kind == PartitioningKind::Hash &&
                (node->kind() == PhysicalNodeKind::PartitionLocal || node->kind() == PhysicalNodeKind::HashPartitionedJoin ||
                 node->kind() == PhysicalNodeKind::BroadcastJoin || node->kind() == PhysicalNodeKind::Window || node->kind() == PhysicalNodeKind::Distinct ||
                 node->kind() == PhysicalNodeKind::SetOperation || ordinary_group_aggregate(*node));
            const bool tuple=retained_hash && output.second.partitioning.keys.size()>1;
            require(properties.emplace(ref, std::move(output.second)).second, "duplicate physical property");
            evidence.push_back({original.identity(), ref, retained_hash ? (tuple?"RetainCompositeHash":"RetainSingleKeyHash") : rule, parents});
        }
        result.add_node(std::move(node));
    };
    auto boundary = [&](OutputRef producer) {
        require(next_node < std::numeric_limits<uint64_t>::max() &&
            next_dataset < std::numeric_limits<uint64_t>::max(), "inserted physical identity exhausted");
        const auto &source = result.plan().output(producer);
        InputPort input; input.port = 0; input.producer = producer; input.columns = source.columns;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
        return NodeDescription{NodeId(next_node++), {input},
            {{0, DatasetId(next_dataset++), source.columns}}, {}, {{}, "physical requirement enforcement"}};
    };
    auto satisfy = [&](OutputRef producer, InputRequirement requirement, bool allow_hash_reuse = false,
                       NodeId consumer = NodeId{}) {
        const auto &producer_node = result.plan().node(producer.node);
        // Facts remain intact. The scoped optimization choice controls whether
        // this consumer may omit a conservative Exchange across computation.
        const bool computed_hash = properties.at(producer).partitioning.kind == PartitioningKind::Hash &&
            producer_node.kind() != PhysicalNodeKind::Exchange;
        const bool selected_output = hash_reuse_eligible.at(producer);
        const bool keep_exchange = computed_hash && !(allow_hash_reuse && selected_output) &&
            requirement.distribution.kind == DistributionKind::Clustered;
        const bool insert_exchange = keep_exchange || !distribution_satisfies(properties.at(producer), requirement.distribution);
        if(computed_hash && requirement.distribution.kind==DistributionKind::Clustered)
            log_planning_decision("physical_preparation","hash_reuse_decision",[&](LogRecord &record) {
                record.field("node_id",consumer.value).field("input_port",uint64_t(requirement.port))
                    .field("producer_node",producer.node.value).field("producer_port",uint64_t(producer.port))
                    .field("choice",insert_exchange?"insert_exchange":"reuse")
                    .field("reason",keep_exchange?"reuse-ineligible":insert_exchange?"distribution-mismatch":"matching-distribution");
            });
        if (insert_exchange) {
            ExchangeSpec spec;
            const auto &r = requirement.distribution;
            if (r.kind == DistributionKind::Single) { spec.mode = ExchangeMode::Gather; spec.buckets = 1; }
            else if (r.kind == DistributionKind::Broadcast) { spec.mode = ExchangeMode::Broadcast; spec.buckets = 1; }
            else if (r.kind == DistributionKind::Clustered && r.hash && !r.keys.empty() && r.partitions) {
                spec.mode = ExchangeMode::Hash; spec.buckets = *r.partitions; spec.hash = r.hash; spec.keys = r.keys;
                for (auto &key : spec.keys) key.output = producer;
            } else throw PhysicalCapabilityUnavailable("distribution enforcer is not connected");
            auto description = boundary(producer);
            producer = {description.id, 0};
            append(std::make_unique<ExchangeNode>(std::move(description), std::move(spec)), "EnsureDistribution");
        }
        if (!ordering_satisfies(properties.at(producer).ordering, requirement.ordering)) {
            OrderSpec spec{requirement.ordering, OrderScope::PartitionLocal};
            for (auto &key : spec.keys) key.value.output = producer;
            auto description = boundary(producer); producer = {description.id, 0};
            append(std::make_unique<SortNode>(std::move(description), std::move(spec)), "EnsureOrdering");
        }
        return producer;
    };
    // Iterative dependency traversal also handles shared subgraphs without copying
    // a node twice. Structural validation already rejected cycles.
    std::set<NodeId> done;
    std::vector<std::pair<NodeId, bool>> stack{{original.result().root.node, false}};
    while (!stack.empty()) {
        const auto item = stack.back(); stack.pop_back();
        if (done.count(item.first)) continue;
        const auto &node = original.node(item.first);
        if (!item.second) {
            stack.push_back({item.first, true});
            for (const auto &input : node.inputs()) if (!done.count(input.producer.node))
                stack.push_back({input.producer.node, false});
            continue;
        }
        auto description = node.description();
        for (const auto &r : node.required_inputs()) {
            auto found = std::find_if(description.inputs.begin(), description.inputs.end(),
                [&](const InputPort &input) { return input.port == r.port; });
            require(found != description.inputs.end(), "requirement refers to unknown input port");
            found->producer = satisfy(found->producer, r,
                options.hash_reuse && options.hash_reuse->consumers.count(node.id()),node.id());
        }
        append(rebound(node, std::move(description)), "DeriveSelectedPhysicalContract");
        done.insert(item.first);
    }
    auto contract = original.result();
    if (!contract.ordering.empty()) {
        const auto &root_properties = properties.at(contract.root);
        const bool ordered_range = root_properties.partitioning.kind == PartitioningKind::Range &&
            root_properties.partitioning.bounds && root_properties.partitioning.partitions &&
            ordering_satisfies(root_properties.ordering, contract.ordering);
        if (!ordered_range) {
            InputRequirement requirement; requirement.distribution.kind = DistributionKind::Single;
            requirement.distribution.partitions = 1; requirement.ordering = contract.ordering;
            contract.root = satisfy(contract.root, requirement);
        }
        for (auto &key : contract.ordering) key.value.output = contract.root;
        contract.ordered_partition_consumption = true;
    }
    result.set_result(std::move(contract));
    result.set_native_evaluation_dependencies(original.native_evaluation_dependencies());
    for (const auto &entry : original.estimates())
        if (done.count(entry.first.node)) result.set_estimate(entry.first, entry.second);
    for (const auto &entry : original.broadcast_candidates())
        if (done.count(entry.first)) result.set_broadcast_candidate(entry.first, entry.second);
    result.plan().validate();
    PreparedPhysicalPlan prepared(std::move(result.plan_));
    prepared.properties_ = std::move(properties); prepared.evidence_ = std::move(evidence);
    return prepared;
}
} // namespace cspark::physical
