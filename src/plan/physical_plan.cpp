#include "lemo/plan/physical_plan.hpp"
#include <algorithm>
#include <set>

namespace lemo::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan(message);
}
bool same_value(const PhysicalColumn &a, const PhysicalColumn &b) {
    return a.value == b.value && a.type.EqualsIncludingCollation(b.type) && a.nullable == b.nullable && a.role == b.role &&
        a.comparison.domain == b.comparison.domain && a.comparison.collation == b.comparison.collation &&
        a.comparison.nulls_equal == b.comparison.nulls_equal && a.comparison.nans_equal == b.comparison.nans_equal && a.comparison.decoded_type == b.comparison.decoded_type;
}
} // namespace

PhysicalPlan::PhysicalPlan(PlanIdentity identity, SessionId session) : identity_(identity), session_(session) {
    require(bool(identity.plan) && bool(session), "plan/session identity must be nonzero");
}
const ResultContract &PhysicalPlan::result() const {
    require(bool(result_), "missing root result contract");
    return *result_;
}
const PhysicalNode &PhysicalPlan::node(NodeId id) const {
    const auto found = nodes_.find(id);
    require(found != nodes_.end() && bool(found->second), "missing physical node");
    return *found->second;
}
const PhysicalOutput &PhysicalPlan::output(OutputRef ref) const {
    for (const auto &port : node(ref.node).outputs()) if (port.port == ref.port) return port;
    throw InvalidPhysicalPlan("missing producer output port");
}
void PhysicalPlan::validate() const {
    validate(false);
}
void PhysicalPlan::validate(bool prepared) const {
    const auto &root = result();
    const auto &root_output = output(root.root);
    require(root.bindings.size() == root.columns.size(), "incomplete root output mapping");
    std::set<uint32_t> targets;
    for (const auto &binding : root.bindings) {
        require(binding.source_ordinal < root_output.columns.size() && binding.target_ordinal < root.columns.size() &&
            targets.insert(binding.target_ordinal).second, "invalid root column slot mapping");
        const auto &column = root.columns[binding.target_ordinal];
        const auto &internal = root_output.columns[binding.source_ordinal];
        require(internal.role != ValueRole::RowWitness && internal.role != ValueRole::AggregateState &&
            internal.role != ValueRole::NativeValue, "private native value cannot be a public result value");
        auto public_view = internal;
        public_view.nullable = column.nullable;
        require(binding.value == column.value && (!internal.nullable || column.nullable) && same_value(public_view, column),
            "root output changes value/type/comparison or narrows nullability");
    }
    for (const auto &key : root.ordering) {
        require(key.value.output == root.root && key.value.ordinal < root_output.columns.size() &&
            key.value.value == root_output.columns[key.value.ordinal].value,
            "result ordering refers to another output or value");
    }

    NodeValidationContext context;
    context.session = session_;
    context.resolve_output = [this](OutputRef ref) -> const PhysicalOutput & { return output(ref); };
    std::set<DatasetId> datasets;
    std::map<ValueId, PhysicalColumn> values;
    std::map<SharedId, NodeId> shared_producers;
    std::map<BoundsId, NodeId> bounds_producers;
    std::set<std::pair<SharedId, uint64_t>> shared_occurrences;
    auto register_value = [&](const PhysicalColumn &column) {
        const auto inserted = values.emplace(column.value, column);
        require(inserted.second || same_value(inserted.first->second, column), "ValueId changes its type or role");
    };
    for (const auto &entry : nodes_) {
        require(bool(entry.second) && entry.first == entry.second->id(), "node table identity mismatch");
        const auto &current = *entry.second;
        (void)node_descriptor(current.kind());
        current.validate(context);
        for (const auto &port : current.outputs()) {
            require(datasets.insert(port.dataset).second, "DatasetId has multiple producing outputs");
            for (const auto &column : port.columns) register_value(column);
        }
        for (const auto &input : current.inputs())
            for (const auto &column : input.columns) register_value(column);
        if (current.kind() == PhysicalNodeKind::Source) {
            const auto *source_node = dynamic_cast<const SourceNode *>(&current);
            require(source_node != nullptr, "Source kind is not a SourceNode");
            const auto source_id = source_node->parameters().source;
            const auto source = sources_.find(source_id);
            require(source != sources_.end(), "SourceNode has no fixed source binding");
            const auto &columns = current.outputs().front().columns;
            require(columns.size() == source->second.columns.size(), "source output width mismatch");
            for (size_t i = 0; i < columns.size(); ++i)
                require(same_value(columns[i], source->second.columns[i]), "source output binding mismatch");
        }
        if (current.kind() == PhysicalNodeKind::RangeBounds) {
            const auto *bounds = dynamic_cast<const RangeBoundsNode *>(&current);
            require(bounds != nullptr, "RangeBounds kind is not a RangeBoundsNode");
            require(bounds_producers.emplace(bounds->parameters().bounds, entry.first).second,
                "duplicate range bounds identity");
        }
        if (current.kind() == PhysicalNodeKind::SharedBoundary) {
            const auto *boundary = dynamic_cast<const SharedBoundaryNode *>(&current);
            require(boundary != nullptr, "SharedBoundary kind is not a SharedBoundaryNode");
            auto shared = boundary->parameters().shared;
            require(shared_producers.emplace(shared, entry.first).second, "duplicate shared production identity");
        }
        if (current.kind() == PhysicalNodeKind::SharedRead) {
            const auto *read = dynamic_cast<const SharedReadNode *>(&current);
            require(read != nullptr, "SharedRead kind is not a SharedReadNode");
            const auto &spec = read->parameters();
            require(shared_occurrences.emplace(spec.shared, spec.occurrence).second, "duplicate shared read occurrence");
        }
    }
    const auto metadata_producer = [&](OutputRef ref, ExchangeMode mode, const char *message) {
        const auto *exchange = dynamic_cast<const ExchangeNode *>(&node(ref.node));
        if (!prepared && !exchange) return ref;
        require(exchange && exchange->parameters().mode == mode && exchange->inputs().size() == 1, message);
        return exchange->inputs().front().producer;
    };
    for (const auto &entry : nodes_) {
        const auto &current = *entry.second;
        if(current.kind()==PhysicalNodeKind::GlobalRank && dynamic_cast<const GlobalRankNode &>(current).parameters().role==GlobalRankPhase::Apply) {
            const auto &apply=dynamic_cast<const GlobalRankNode &>(current).parameters();
            const auto prefix_ref = metadata_producer(current.inputs()[1].producer, ExchangeMode::Broadcast,
                "GlobalRank metadata exchange provenance");
            const auto *prefix = dynamic_cast<const GlobalRankNode *>(&node(prefix_ref.node));
            require(prefix && prefix->parameters().role==GlobalRankPhase::Prefix && prefix->parameters().data_columns==apply.data_columns && prefix->parameters().functions==apply.functions,"GlobalRank Prefix computation differs");
            const auto count_ref = metadata_producer(prefix->inputs()[0].producer, ExchangeMode::Gather,
                "GlobalRank metadata exchange provenance");
            const auto *count = dynamic_cast<const GlobalRankNode *>(&node(count_ref.node));
            require(count && count->parameters().role==GlobalRankPhase::Count && count->parameters().data_columns==apply.data_columns && count->parameters().functions==apply.functions && count->inputs()[0].producer==current.inputs()[0].producer,"GlobalRank Count and Apply must share a Local materialization");
            const auto *local=dynamic_cast<const GlobalRankNode *>(&node(current.inputs()[0].producer.node));
            require(local && local->parameters().role==GlobalRankPhase::Local && local->parameters().data_columns==apply.data_columns && local->parameters().functions==apply.functions,"GlobalRank matching Local phase missing");
        }
        if (current.kind() == PhysicalNodeKind::Offset &&
            dynamic_cast<const OffsetNode &>(current).parameters().role == OffsetPhase::Apply) {
            const auto &apply = dynamic_cast<const OffsetNode &>(current);
            const auto prefix_ref = metadata_producer(current.inputs()[1].producer, ExchangeMode::Broadcast,
                "Offset metadata exchange provenance differs");
            const auto *prefix = dynamic_cast<const OffsetNode *>(&node(prefix_ref.node));
            require(prefix && prefix->parameters().role == OffsetPhase::Prefix &&
                prefix->parameters().offset == apply.parameters().offset, "Offset prefix phase/constant differs");
            const auto count_ref = metadata_producer(prefix->inputs()[0].producer, ExchangeMode::Gather,
                "Offset metadata exchange provenance differs");
            const auto *count = dynamic_cast<const OffsetNode *>(&node(count_ref.node));
            require(count && count->parameters().role == OffsetPhase::Count &&
                count->parameters().offset == apply.parameters().offset &&
                count->inputs()[0].producer == apply.inputs()[0].producer,
                "Offset count and slice must read the same materialized data");
        }
        if (current.kind() == PhysicalNodeKind::Limit &&
            dynamic_cast<const LimitNode &>(current).parameters().role == SliceRole::LocalCandidate) {
            const auto &local = dynamic_cast<const LimitNode &>(current).parameters();
            require(root.root.node != current.id(), "local Limit cannot be the result");
            auto producer = current.id();
            bool gathered = false;
            std::set<NodeId> seen;
            while (true) {
                require(seen.insert(producer).second, "cycle in local Limit consumer path");
                const PhysicalNode *consumer = nullptr;
                for (const auto &candidate : nodes_) for (const auto &input : candidate.second->inputs())
                    if (input.producer.node == producer) {
                        require(!consumer, "local Limit has multiple consumers"); consumer = candidate.second.get();
                    }
                require(consumer, "local Limit has no complete consumer");
                if (consumer->kind() == PhysicalNodeKind::Exchange) {
                    require(dynamic_cast<const ExchangeNode &>(*consumer).parameters().mode == ExchangeMode::Gather,
                        "local Limit consumer must gather candidates");
                    gathered = true;
                } else if (consumer->kind() == PhysicalNodeKind::Sort) {
                    require(gathered, "local Limit candidate reorder must follow its Gather");
                } else {
                    require(consumer->kind() == PhysicalNodeKind::Limit, "local Limit has no final slice");
                    const auto &global = dynamic_cast<const LimitNode &>(*consumer).parameters();
                    require(local.from_end == global.from_end && global.role == SliceRole::GlobalFinal && global.limit &&
                        global.offset <= uint64_t(INT64_MAX) && *global.limit <= uint64_t(INT64_MAX)-global.offset &&
                        *local.limit == *global.limit + global.offset && local.required_order.size() == global.required_order.size(),
                        "local/final Limit bounds differ");
                    for (size_t i=0;i<local.required_order.size();++i) {
                        const auto &a=local.required_order[i], &b=global.required_order[i];
                        require(a.value.value == b.value.value && a.descending == b.descending && a.nulls_first == b.nulls_first &&
                            a.comparison.domain == b.comparison.domain && a.comparison.collation == b.comparison.collation &&
                            a.comparison.nulls_equal == b.comparison.nulls_equal && a.comparison.nans_equal == b.comparison.nans_equal &&
                            a.comparison.decoded_type == b.comparison.decoded_type, "local/final Limit ordering differs");
                    }
                    break;
                }
                producer = consumer->id();
            }
        }
        if (current.kind() == PhysicalNodeKind::RangeRoute) {
            const auto *route = dynamic_cast<const RangeRouteNode *>(&current);
            require(route != nullptr, "RangeRoute kind is not a RangeRouteNode");
            const auto bounds = bounds_producers.find(route->parameters().bounds);
            require(bounds != bounds_producers.end(), "RangeRoute has no bounds producer");
            auto metadata = current.inputs()[1].producer;
            if (prepared) require(metadata.node != bounds->second, "RangeRoute requires replicated bounds metadata");
            std::set<NodeId> seen;
            while (metadata.node != bounds->second) {
                require(seen.insert(metadata.node).second, "cycle in bounds metadata path");
                const auto *exchange = dynamic_cast<const ExchangeNode *>(&node(metadata.node));
                require(exchange != nullptr && exchange->parameters().mode == ExchangeMode::Broadcast,
                    "RangeRoute metadata does not originate from its bounds producer");
                metadata = exchange->inputs().front().producer;
            }
        }
        if (current.kind() == PhysicalNodeKind::Exchange) {
            const auto *exchange = dynamic_cast<const ExchangeNode *>(&current);
            require(exchange != nullptr, "Exchange kind is not an ExchangeNode");
            if (exchange->parameters().mode == ExchangeMode::Range && !exchange->parameters().fixed_range_bounds) {
                const auto *route = dynamic_cast<const RangeRouteNode *>(
                    &node(current.inputs().front().producer.node));
                require(route != nullptr && route->parameters().bounds == *exchange->parameters().bounds,
                    "Range Exchange does not reference its declared routed input");
            }
        }
        if (current.kind() != PhysicalNodeKind::SharedRead) continue;
        const auto *read = dynamic_cast<const SharedReadNode *>(&current);
        require(read != nullptr, "SharedRead kind is not a SharedReadNode");
        const auto shared = read->parameters().shared;
        const auto producer = shared_producers.find(shared);
        require(producer != shared_producers.end() && current.inputs().front().producer.node == producer->second,
            "SharedRead does not reference its declared SharedBoundary");
    }
    // Iterative traversal avoids native stack growth and preserves shared nodes.
    std::map<NodeId, unsigned> state;
    std::vector<std::pair<NodeId, bool>> pending{{root.root.node, false}};
    while (!pending.empty()) {
        const auto item = pending.back(); pending.pop_back();
        if (item.second) { state[item.first] = 2; continue; }
        require(state[item.first] != 1, "cyclic physical graph");
        if (state[item.first] == 2) continue;
        state[item.first] = 1;
        pending.emplace_back(item.first, true);
        const auto &inputs = node(item.first).inputs();
        for (auto input = inputs.rbegin(); input != inputs.rend(); ++input)
            pending.emplace_back(input->producer.node, false);
    }
    require(state.size() == nodes_.size(), "physical graph contains unreachable nodes");
}
DraftPhysicalPlan::DraftPhysicalPlan(PlanIdentity identity, SessionId session) : plan_(identity, session) {}
void DraftPhysicalPlan::add_source(FixedSource source) {
    require(bool(source.id) && !source.identity.empty(), "invalid fixed source identity");
    require(source.empty ? source.ranges.empty() : !source.ranges.empty(), "incomplete fixed source domain");
    size_t row_groups = 0;
    for (const auto &range : source.ranges) {
        require(!range.location.empty(), "empty fixed source location");
        if (range.rows) require(range.rows->begin < range.rows->end, "invalid fixed source row range");
        auto position = range.rows ? range.rows->begin : 0;
        for (const auto &group : range.row_groups) {
            require(++row_groups <= 100000 && group.rows.begin == position &&
                group.rows.end > position && group.rows.end <= uint64_t(INT64_MAX), "invalid fixed row-group coverage/budget");
            position = group.rows.end;
        }
        require(range.row_groups.empty() || !range.rows || position == range.rows->end,
            "fixed row-group tail differs from source domain");
    }
    const auto id = source.id;
    require(plan_.sources_.emplace(id, std::move(source)).second, "duplicate SourceId");
}
void DraftPhysicalPlan::add_node(PhysicalNodePtr node) {
    require(bool(node), "null physical node");
    const auto id = node->id();
    require(plan_.nodes_.emplace(id, std::move(node)).second, "duplicate NodeId");
}
void DraftPhysicalPlan::set_estimate(OutputRef output, PhysicalEstimate estimate) {
    (void)plan_.output(output); // Bind to an existing physical output, never an alias.
    plan_.estimates_[output] = std::move(estimate);
    plan_.broadcast_candidates_.clear(); // A previous choice may depend on this input.
}
void DraftPhysicalPlan::set_broadcast_candidate(NodeId id, BroadcastSelection selection) {
    const auto &node = plan_.node(id);
    require(node.kind() == PhysicalNodeKind::HashPartitionedJoin ||
        node.kind() == PhysicalNodeKind::BroadcastJoin ||
        node.kind() == PhysicalNodeKind::PartitionedNestedLoopJoin, "broadcast selection requires a supported Join");
    if (const auto *join = dynamic_cast<const PartitionedNestedLoopJoinNode *>(&node)) {
        const auto &spec = join->parameters();
        require((spec.type == JoinType::Inner || spec.type == JoinType::Cross) &&
            (selection.build_port ? !spec.cartesian && spec.replicated_port == *selection.build_port : spec.cartesian),
            "non-equi selection differs from its physical Join");
    }
    if (selection.build_port)
        require(std::any_of(node.inputs().begin(), node.inputs().end(),
            [&](const InputPort &input) { return input.port == *selection.build_port; }),
            "broadcast selection refers to absent input port");
    plan_.broadcast_candidates_[id] = std::move(selection);
}
void DraftPhysicalPlan::set_result(ResultContract result) { plan_.result_ = std::move(result); }
void DraftPhysicalPlan::set_native_evaluation_dependencies(std::vector<NativeEvaluationDependency> dependencies) {
    for (const auto &dependency : dependencies)
        require(plan_.nodes_.count(dependency.producer) && plan_.nodes_.count(dependency.consumer) &&
            dependency.producer != dependency.consumer, "native evaluation dependency has missing/equal endpoints");
    plan_.native_evaluation_dependencies_ = std::move(dependencies);
}
DraftPhysicalPlan DraftPhysicalPlan::clone() const {
    DraftPhysicalPlan result(plan_.identity_, plan_.session_);
    result.plan_.sources_ = plan_.sources_;
    result.plan_.result_ = plan_.result_;
    result.plan_.estimates_ = plan_.estimates_;
    result.plan_.broadcast_candidates_ = plan_.broadcast_candidates_;
    result.plan_.native_evaluation_dependencies_ = plan_.native_evaluation_dependencies_;
    for (const auto &entry : plan_.nodes_)
        result.add_node(entry.second->with_inputs(entry.second->inputs()));
    return result;
}
void DraftPhysicalPlan::replace_nodes(std::vector<PhysicalNodePtr> replacements) {
    if (replacements.empty()) return;
    auto candidate = clone();
    std::set<NodeId> replaced;
    for (auto &replacement : replacements) {
        require(bool(replacement), "null replacement node");
        const auto id = replacement->id();
        require(candidate.plan_.nodes_.count(id) && replaced.insert(id).second,
            "missing or repeated replacement NodeId");
        candidate.plan_.nodes_.at(id) = std::move(replacement);
    }
    // Replacement can change any downstream estimate. Recompute explicitly.
    candidate.plan_.estimates_.clear();
    candidate.plan_.broadcast_candidates_.clear();
    candidate.plan_.validate();
    plan_ = std::move(candidate.plan_);
}

} // namespace lemo::physical
