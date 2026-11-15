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

DraftPhysicalPlan optimize_physical_plan(DraftPhysicalPlan draft, const PhysicalOptimizerOptions &options) {
    draft.plan().validate();
    const auto estimates = draft.plan().estimates();
    std::map<NodeId, BroadcastSelection> selections;
    std::vector<PhysicalNodePtr> replacements;
    for (const auto &entry : draft.plan().nodes()) {
        const auto &node = *entry.second;
        const auto log_choice = [&](const BroadcastSelection &selection, const char *strategy) {
            log_planning_decision("optimizer","join_selection",[&](LogRecord &record) {
                record.field("node_id",node.id().value).field("strategy",strategy).field("reason",selection.reason)
                    .field("broadcast_threshold_bytes",std::to_string(options.auto_broadcast_threshold_bytes))
                    .field("auto_broadcast",uint64_t(options.auto_broadcast));
                const bool non_equi=node.kind()==PhysicalNodeKind::PartitionedNestedLoopJoin;
                if(non_equi)record.field("non_equi_broadcast_max_rows",options.non_equi_broadcast_max_rows);
                if(selection.build_port)record.field("build_port",uint64_t(*selection.build_port));
                for(size_t side=0;side<2;++side) {
                    const bool left=side==0;
                    const auto producer=node.inputs()[side].producer;
                    record.field(left?"left_node":"right_node",producer.node.value)
                        .field(left?"left_output_port":"right_output_port",uint64_t(producer.port));
                    const auto estimate=estimates.find(producer);
                    if(selection.input_bytes[side])
                        record.field(left?"left_bytes":"right_bytes",*selection.input_bytes[side]);
                    else record.field(left?"left_bytes_unavailable":"right_bytes_unavailable",
                        estimate==estimates.end() || estimate->second.bytes_unavailable.empty() ?
                            "missing-estimate" : estimate->second.bytes_unavailable);
                    if(non_equi && estimate!=estimates.end()) {
                        const auto rows=estimate->second.rows?estimate->second.rows:estimate->second.estimated_rows;
                        if(rows)record.field(left?"left_rows":"right_rows",*rows);
                    }
                    if(estimate!=estimates.end())
                        record.field(left?"left_estimate_origin":"right_estimate_origin",estimate->second.origin)
                            .field(left?"left_cardinality_origin":"right_cardinality_origin",estimate->second.cardinality_origin);
                }
            });
        };
        if (node.kind()==PhysicalNodeKind::PartitionedNestedLoopJoin) {
            auto spec=dynamic_cast<const PartitionedNestedLoopJoinNode &>(node).parameters();
            if(spec.type!=JoinType::Inner && spec.type!=JoinType::Cross) continue;
            BroadcastSelectionInput input;
            input.type=spec.type;
            std::array<bool, 2> rows_eligible{};
            for(size_t side=0;side<2;++side) {
                input.ports[side]=node.inputs()[side].port;
                const auto estimate=estimates.find(node.inputs()[side].producer);
                if (estimate != estimates.end()) {
                    const auto &stats = estimate->second;
                    const auto rows = stats.rows ? stats.rows : stats.estimated_rows;
                    rows_eligible[side] = rows && *rows <= options.non_equi_broadcast_max_rows;
                    input.bytes[side] = estimate_row_bytes(stats, node.inputs()[side].columns);
                }
            }
            require(options.join_policy==JoinSelectionPolicy::Auto || options.join_policy==JoinSelectionPolicy::Shuffle ||
                options.join_policy==JoinSelectionPolicy::BroadcastRight,"unknown Join selection policy");
            std::optional<uint32_t> build_port;
            if(options.join_policy==JoinSelectionPolicy::BroadcastRight)build_port=input.ports[1];
            else if(options.join_policy==JoinSelectionPolicy::Auto && options.auto_broadcast &&
                options.auto_broadcast_threshold_bytes>=0)
                build_port=smaller_broadcast_side(input,options,rows_eligible[0],rows_eligible[1]);
            spec.cartesian=!build_port;
            if(cspark_query_trace_enabled())capture_log([&] {
                BroadcastSelection choice;
                choice.input_bytes=input.bytes;choice.build_port=build_port;
                choice.reason=options.join_policy==JoinSelectionPolicy::BroadcastRight?"explicit-broadcast-right":
                    options.join_policy==JoinSelectionPolicy::Shuffle?"explicit-shuffle":
                    !options.auto_broadcast?"automatic-disabled":options.auto_broadcast_threshold_bytes<0?"threshold-disabled":
                    build_port?"automatic-size":"no-eligible-size";
                log_choice(choice,build_port?"broadcast_nested_loop":"partition_pairs");
            });
            if(build_port) {
                spec.replicated_port=*build_port;
                spec.stream_port=input.ports[spec.replicated_port==input.ports[0]?1:0];
            } else {
                spec.stream_port=input.ports[0]; spec.replicated_port=input.ports[1];
            }
            auto description=node.description();
            for(auto &port:description.inputs) port.domain=spec.cartesian || port.port==spec.stream_port?
                ConsumptionDomain::PerPartition:ConsumptionDomain::ReplicatedBuild;
            replacements.push_back(std::make_unique<PartitionedNestedLoopJoinNode>(std::move(description),spec));
            continue;
        }
        if (node.kind() != PhysicalNodeKind::HashPartitionedJoin &&
            node.kind() != PhysicalNodeKind::BroadcastJoin) continue;
        BroadcastSelectionInput input;
        const auto &spec = node.kind() == PhysicalNodeKind::HashPartitionedJoin ?
            dynamic_cast<const HashPartitionedJoinNode &>(node).parameters() :
            dynamic_cast<const BroadcastJoinNode &>(node).parameters().join;
        input.type = spec.type; input.hash_keys_supported = !spec.keys.empty();
        for (size_t side = 0; side < 2; ++side) {
            input.ports[side] = node.inputs()[side].port;
            const auto estimate = draft.plan().estimates().find(node.inputs()[side].producer);
            if (estimate != draft.plan().estimates().end()) input.bytes[side] = estimate->second.bytes;
        }
        if (node.kind() == PhysicalNodeKind::BroadcastJoin) {
            const auto &broadcast = dynamic_cast<const BroadcastJoinNode &>(node).parameters();
            require(options.join_policy != JoinSelectionPolicy::Shuffle,
                "explicit Shuffle conflicts with selected Broadcast Join");
            // Existing selected nodes are retained, including their exact roles.
            BroadcastSelection selection; selection.input_bytes = input.bytes;
            selection.build_port = broadcast.build_port; selection.reason = "selected-broadcast";
            log_choice(selection,"broadcast_hash");
            selections.emplace(entry.first, std::move(selection));
        } else {
            require(options.join_policy != JoinSelectionPolicy::BroadcastRight,
                "explicit BroadcastRight conflicts with selected Hash Join");
            auto selection = select_broadcast_join(input, options);
            // The native Broadcast codec currently rejects private state/value
            // envelopes. Size eligibility cannot override that execution boundary.
            auto private_values = [](const Columns &columns) {
                return std::any_of(columns.begin(), columns.end(), [](const PhysicalColumn &column) {
                    return column.role == ValueRole::AggregateState || column.role == ValueRole::NativeValue;
                });
            };
            if (selection.build_port &&
                (std::any_of(node.inputs().begin(), node.inputs().end(),
                    [&](const InputPort &port) { return private_values(port.columns); }) ||
                 std::any_of(node.outputs().begin(), node.outputs().end(),
                    [&](const PhysicalOutput &port) { return private_values(port.columns); }))) {
                selection.build_port.reset();
                selection.reason = "unsupported-native-codec";
            }
            if (selection.build_port) {
                auto description = node.description();
                BroadcastJoinSpec broadcast; broadcast.join = spec;
                broadcast.build_port = *selection.build_port;
                for (auto &port : description.inputs) {
                    const bool build = port.port == broadcast.build_port;
                    port.domain = build ? ConsumptionDomain::ReplicatedBuild : ConsumptionDomain::PerPartition;
                    if (!build) broadcast.probe_port = port.port;
                }
                replacements.push_back(std::make_unique<BroadcastJoinNode>(std::move(description), std::move(broadcast)));
            }
            log_choice(selection,selection.build_port?"broadcast_hash":"partitioned_hash");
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

} // namespace cspark::physical
