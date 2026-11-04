#include "cspark/plan/physical_optimization.hpp"
#include "cspark/plan/physical_plan.hpp"
#include <algorithm>

namespace cspark::physical {
namespace {
void require(bool value, const char *message) {
    if (!value) throw InvalidPhysicalPlan(message);
}
} // namespace
void validate_hash_partitioning_reuse(const PhysicalPlan &plan, const HashPartitioningReusePlan &selected) {
    require(selected.identity == plan.identity() && selected.session == plan.session(),
        "foreign Hash partitioning reuse selection");
    for (const auto &output : selected.retained_outputs) {
        const auto &node = plan.node(output.node);
        (void)plan.output(output);
        require(ordinary_group_aggregate(node) || node.kind() == PhysicalNodeKind::PartitionLocal ||
            ordinary_hash_window(node) ||
            (node.kind()==PhysicalNodeKind::Distinct && dynamic_cast<const DistinctNode &>(node).parameters().hash.has_value()) ||
            (node.kind()==PhysicalNodeKind::SetOperation && dynamic_cast<const SetOperationNode &>(node).parameters().hash.has_value()) ||
            (node.kind() == PhysicalNodeKind::HashPartitionedJoin &&
             dynamic_cast<const HashPartitionedJoinNode &>(node).parameters().type != JoinType::Full) ||
            (node.kind() == PhysicalNodeKind::BroadcastJoin &&
             dynamic_cast<const BroadcastJoinNode &>(node).parameters().join.keys.size() == 1 &&
             dynamic_cast<const BroadcastJoinNode &>(node).parameters().join.type != JoinType::Full),
            "Hash partitioning reuse output is outside supported propagation");
    }
    for (const auto &consumer : selected.consumers)
        require(ordinary_group_aggregate(plan.node(consumer)) ||
            plan.node(consumer).kind() == PhysicalNodeKind::HashPartitionedJoin,
            "Hash partitioning reuse consumer requires a Hash Join or ordinary grouped aggregate");
}
void validate_window_group_limit_selection(const std::vector<WindowGroupLimitCandidate> &candidates,
    const std::vector<WindowGroupLimitCandidate> &selected) {
    std::set<uint64_t> windows;
    for (const auto &choice : selected) {
        require(windows.insert(choice.window).second, "duplicate WindowGroupLimit selection");
        require(std::any_of(candidates.begin(), candidates.end(), [&](const WindowGroupLimitCandidate &candidate) {
            return choice.window == candidate.window && choice.function == candidate.function &&
                choice.limit == candidate.limit;
        }), "WindowGroupLimit selection lacks current native proof");
    }
}
} // namespace cspark::physical
