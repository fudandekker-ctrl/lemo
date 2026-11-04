#include "cspark/optimizer/physical.hpp"

namespace cspark::physical {
HashPartitioningReusePlan select_hash_partitioning_reuse(const PhysicalPlan &plan, bool enabled) {
    plan.validate();
    HashPartitioningReusePlan result{plan.identity(), plan.session(), {}, {}};
    if (!enabled) return result;
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        const bool join = node.kind() == PhysicalNodeKind::HashPartitionedJoin;
        if (single_group_aggregate(node) ||
            (join && dynamic_cast<const HashPartitionedJoinNode &>(node).parameters().keys.size()==1))
            result.consumers.insert(node.id());
        if (single_group_aggregate(node) || node.kind() == PhysicalNodeKind::PartitionLocal ||
            (join && dynamic_cast<const HashPartitionedJoinNode &>(node).parameters().keys.size() == 1 &&
             dynamic_cast<const HashPartitionedJoinNode &>(node).parameters().type != JoinType::Full) ||
            (node.kind() == PhysicalNodeKind::BroadcastJoin &&
             dynamic_cast<const BroadcastJoinNode &>(node).parameters().join.keys.size() == 1 &&
             dynamic_cast<const BroadcastJoinNode &>(node).parameters().join.type != JoinType::Full))
            for (const auto &output : node.outputs()) result.retained_outputs.insert({node.id(), output.port});
    }
    return result;
}
} // namespace cspark::physical
