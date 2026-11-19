#include "cspark/optimizer/physical.hpp"
#include "cspark/common/startup_trace.hpp"
#include <algorithm>

namespace cspark::physical {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw InvalidPhysicalPlan(message);
}
std::optional<uint32_t> smaller_broadcast_side(const BroadcastSelectionInput &input,
        const PhysicalOptimizerOptions &options, bool left_allowed, bool right_allowed) {
    const auto threshold=static_cast<uint64_t>(options.auto_broadcast_threshold_bytes);
    const bool left=left_allowed && input.bytes[0] && *input.bytes[0]<=threshold;
    const bool right=right_allowed && input.bytes[1] && *input.bytes[1]<=threshold;
    if(!left && !right)return {};
    // Spark getSmallerSide prefers the right child for equal sizes.
    return input.ports[right && (!left || *input.bytes[1]<=*input.bytes[0])?1:0];
}
} // namespace

BroadcastSelection select_broadcast_join(const BroadcastSelectionInput &input,
                                         const PhysicalOptimizerOptions &options) {
    require(input.ports[0] != input.ports[1], "broadcast selection requires distinct input ports");
    BroadcastSelection result; result.input_bytes = input.bytes;
    auto hash = [&](const char *reason) { result.reason = reason; return result; };
    if (options.join_policy == JoinSelectionPolicy::Shuffle) return hash("explicit-shuffle");
    require(options.join_policy == JoinSelectionPolicy::Auto ||
        options.join_policy == JoinSelectionPolicy::BroadcastRight, "unknown Join selection policy");
    const bool left_allowed = input.type == JoinType::Inner || input.type == JoinType::Right;
    const bool right_allowed = input.type == JoinType::Inner || input.type == JoinType::Left ||
        input.type == JoinType::LeftSemi || input.type == JoinType::LeftAnti;
    if (options.join_policy == JoinSelectionPolicy::BroadcastRight) {
        require(input.hash_keys_supported && right_allowed, "explicit right broadcast is not legal for this Join");
        result.build_port = input.ports[1]; result.reason = "explicit-broadcast-right"; return result;
    }
    if (!options.auto_broadcast) return hash("automatic-disabled");
    if (options.auto_broadcast_threshold_bytes < 0) return hash("threshold-disabled");
    if (!input.hash_keys_supported) return hash("unsupported-hash-keys");
    if (!left_allowed && !right_allowed) return hash("unsupported-join-type");
    result.build_port=smaller_broadcast_side(input,options,left_allowed,right_allowed);
    if(!result.build_port)return hash("no-eligible-size");
    result.reason = "automatic-size"; return result;
}

namespace {
void log_join_choice(const NodeDescription &node, const JoinInputEstimates &estimates,
                     const BroadcastSelection &selection, const PhysicalOptimizerOptions &options,
                     const char *strategy, bool non_equi = false) {
    log_planning_decision("optimizer","join_selection",[&](LogRecord &record) {
        record.field("node_id",node.id.value).field("strategy",strategy).field("reason",selection.reason)
            .field("broadcast_threshold_bytes",std::to_string(options.auto_broadcast_threshold_bytes))
            .field("auto_broadcast",uint64_t(options.auto_broadcast));
        if (non_equi) record.field("non_equi_broadcast_max_rows",options.non_equi_broadcast_max_rows);
        if (selection.build_port) record.field("build_port",uint64_t(*selection.build_port));
        for (size_t side = 0; side < 2; ++side) {
            const bool left = side == 0;
            const auto producer = node.inputs[side].producer;
            record.field(left?"left_node":"right_node",producer.node.value)
                .field(left?"left_output_port":"right_output_port",uint64_t(producer.port));
            const auto *estimate = estimates[side];
            if (selection.input_bytes[side])
                record.field(left?"left_bytes":"right_bytes",*selection.input_bytes[side]);
            else record.field(left?"left_bytes_unavailable":"right_bytes_unavailable",
                !estimate || estimate->bytes_unavailable.empty() ? "missing-estimate" : estimate->bytes_unavailable);
            if (non_equi && estimate) {
                const auto rows = estimate->rows ? estimate->rows : estimate->estimated_rows;
                if (rows) record.field(left?"left_rows":"right_rows",*rows);
            }
            if (estimate)
                record.field(left?"left_estimate_origin":"right_estimate_origin",estimate->origin)
                    .field(left?"left_cardinality_origin":"right_cardinality_origin",estimate->cardinality_origin);
        }
    });
}

JoinInputEstimates input_estimates(const PhysicalNode &node, const std::map<OutputRef, PhysicalEstimate> &estimates) {
    JoinInputEstimates result{};
    for (size_t side = 0; side < result.size(); ++side) {
        const auto estimate = estimates.find(node.inputs()[side].producer);
        if (estimate != estimates.end()) result[side] = &estimate->second;
    }
    return result;
}

BroadcastSelectionInput equi_join_input(const NodeDescription &node, const JoinSpec &join,
                                       const JoinInputEstimates &estimates) {
    BroadcastSelectionInput input;
    input.type = join.type;
    input.hash_keys_supported = !join.keys.empty();
    for (size_t side = 0; side < input.ports.size(); ++side) {
        input.ports[side] = node.inputs[side].port;
        if (estimates[side]) input.bytes[side] = estimates[side]->bytes;
    }
    return input;
}
} // namespace

BroadcastSelection select_equi_join(const NodeDescription &node, const JoinSpec &join,
                                    const JoinInputEstimates &estimates, const PhysicalOptimizerOptions &options) {
    const auto input = equi_join_input(node, join, estimates);
    // Explicit right broadcast is checked by the physical node and native codec
    // contracts, as it was when the bridge constructed it directly.
    auto selection = options.join_policy == JoinSelectionPolicy::BroadcastRight ?
        BroadcastSelection{input.ports[1], input.bytes, "selected-broadcast"} :
        select_broadcast_join(input, options);
    if (selection.build_port && options.join_policy == JoinSelectionPolicy::Auto &&
        !broadcast_join_codec_supported(node)) {
        selection.build_port.reset();
        selection.reason = "unsupported-native-codec";
    }
    return selection;
}

BroadcastSelection select_non_equi_join(const NodeDescription &node, JoinType type,
    const JoinInputEstimates &estimates, const PhysicalOptimizerOptions &options) {
    require(type == JoinType::Inner || type == JoinType::Cross, "non-equi selection requires Inner/Cross");
    BroadcastSelectionInput input;
    input.type = type;
    std::array<bool, 2> rows_eligible{};
    for (size_t side = 0; side < 2; ++side) {
        input.ports[side] = node.inputs.at(side).port;
        if (!estimates[side]) continue;
        const auto &stats = *estimates[side];
        const auto rows = stats.rows ? stats.rows : stats.estimated_rows;
        rows_eligible[side] = rows && *rows <= options.non_equi_broadcast_max_rows;
        input.bytes[side] = estimate_row_bytes(stats, node.inputs[side].columns);
    }
    std::optional<uint32_t> build_port;
    if (options.join_policy == JoinSelectionPolicy::BroadcastRight)
        return {input.ports[1], input.bytes, "explicit-broadcast-right"};
    if (options.join_policy == JoinSelectionPolicy::Shuffle)
        return {{}, input.bytes, "explicit-shuffle"};
    require(options.join_policy == JoinSelectionPolicy::Auto, "unknown Join selection policy");
    if (!options.auto_broadcast) return {{}, input.bytes, "automatic-disabled"};
    if (options.auto_broadcast_threshold_bytes < 0) return {{}, input.bytes, "threshold-disabled"};
    build_port = smaller_broadcast_side(input, options, rows_eligible[0], rows_eligible[1]);
    return {build_port, input.bytes, build_port ? "automatic-size" : "no-eligible-size"};
}

namespace {
DraftPhysicalPlan optimize_joins(DraftPhysicalPlan draft, const PhysicalOptimizerOptions &options,
                                bool select_equi_joins) {
    draft.plan().validate();
    const auto estimates = draft.plan().estimates();
    auto selections = select_equi_joins ? std::map<NodeId, BroadcastSelection>{} : draft.plan().broadcast_candidates();
    std::vector<PhysicalNodePtr> replacements;
    for (const auto &entry : draft.plan().nodes()) {
        const auto &node = *entry.second;
        if (node.kind()==PhysicalNodeKind::PartitionedNestedLoopJoin) {
            auto spec=dynamic_cast<const PartitionedNestedLoopJoinNode &>(node).parameters();
            if(spec.type!=JoinType::Inner && spec.type!=JoinType::Cross) continue;
            const auto inputs = input_estimates(node, estimates);
            const auto selected = selections.find(entry.first);
            if (selected != selections.end()) {
                log_join_choice(node.description(), inputs, selected->second, options,
                    selected->second.build_port ? "broadcast_nested_loop" : "partition_pairs", true);
                continue;
            }
            const auto choice = select_non_equi_join(node.description(), spec.type, inputs, options);
            log_join_choice(node.description(), inputs, choice, options,
                choice.build_port ? "broadcast_nested_loop" : "partition_pairs", true);
            replacements.push_back(make_partitioned_nested_loop_join(node.description(), spec.type, spec.predicate,
                choice.build_port));
            continue;
        }
        if (node.kind() != PhysicalNodeKind::HashPartitionedJoin &&
            node.kind() != PhysicalNodeKind::BroadcastJoin) continue;
        const auto inputs = input_estimates(node, estimates);
        if (!select_equi_joins) {
            const auto choice = selections.find(entry.first);
            if (choice != selections.end())
                log_join_choice(node.description(), inputs, choice->second, options,
                    choice->second.build_port ? "broadcast_hash" : "partitioned_hash");
            continue;
        }
        if (node.kind() == PhysicalNodeKind::BroadcastJoin) {
            const auto &broadcast = dynamic_cast<const BroadcastJoinNode &>(node).parameters();
            require(options.join_policy != JoinSelectionPolicy::Shuffle,
                "explicit Shuffle conflicts with selected Broadcast Join");
            const auto input = equi_join_input(node.description(), broadcast.join, inputs);
            BroadcastSelection selection{broadcast.build_port, input.bytes, "selected-broadcast"};
            log_join_choice(node.description(), inputs, selection, options, "broadcast_hash");
            selections.emplace(entry.first, std::move(selection));
        } else {
            require(options.join_policy != JoinSelectionPolicy::BroadcastRight,
                "explicit BroadcastRight conflicts with selected Hash Join");
            const auto &spec = dynamic_cast<const HashPartitionedJoinNode &>(node).parameters();
            auto selection = select_equi_join(node.description(), spec, inputs, options);
            log_join_choice(node.description(), inputs, selection, options,
                selection.build_port ? "broadcast_hash" : "partitioned_hash");
            if (selection.build_port)
                replacements.push_back(make_broadcast_join(node.description(), spec, *selection.build_port));
            selections.emplace(entry.first, std::move(selection));
        }
    }
    if (!replacements.empty()) {
        draft.replace_nodes(std::move(replacements));
        // Only the distribution implementation changed; relation identities,
        // predicates and output bags are unchanged. Restore their size facts.
        for (const auto &entry : estimates) draft.set_estimate(entry.first, entry.second);
    }
    for (auto &entry : selections) draft.set_broadcast_candidate(entry.first, std::move(entry.second));
    return draft;
}
} // namespace

DraftPhysicalPlan optimize_physical_plan(DraftPhysicalPlan draft, const PhysicalOptimizerOptions &options) {
    return optimize_joins(std::move(draft), options, true);
}
DraftPhysicalPlan optimize_non_equi_joins(DraftPhysicalPlan draft, const PhysicalOptimizerOptions &options) {
    return optimize_joins(std::move(draft), options, false);
}

} // namespace cspark::physical
