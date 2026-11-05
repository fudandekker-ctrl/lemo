#include "cspark/optimizer/physical.hpp"

namespace cspark::physical {
HashPartitioningReusePlan select_hash_partitioning_reuse(const PhysicalPlan &plan, bool enabled) {
    plan.validate();
    HashPartitioningReusePlan result{plan.identity(), plan.session(), {}, {}};
    if (!enabled) return result;
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        const bool join = node.kind() == PhysicalNodeKind::HashPartitionedJoin;
        if (ordinary_group_aggregate(node) ||
            join)
            result.consumers.insert(node.id());
        if (ordinary_group_aggregate(node) || node.kind() == PhysicalNodeKind::PartitionLocal ||
            ordinary_hash_window(node) ||
            (node.kind()==PhysicalNodeKind::Distinct && dynamic_cast<const DistinctNode &>(node).parameters().hash.has_value()) ||
            (node.kind()==PhysicalNodeKind::SetOperation && dynamic_cast<const SetOperationNode &>(node).parameters().hash.has_value()) ||
            (join && dynamic_cast<const HashPartitionedJoinNode &>(node).parameters().type != JoinType::Full) ||
            (node.kind() == PhysicalNodeKind::BroadcastJoin &&
             dynamic_cast<const BroadcastJoinNode &>(node).parameters().join.keys.size() == 1 &&
             dynamic_cast<const BroadcastJoinNode &>(node).parameters().join.type != JoinType::Full))
            for (const auto &output : node.outputs()) result.retained_outputs.insert({node.id(), output.port});
    }
    return result;
}
} // namespace cspark::physical
