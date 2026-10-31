#pragma once

#include "cspark/plan/physical_nodes.hpp"
#include <array>

namespace cspark::physical {

// Optional property reuse; mandatory requirement enforcement is always active.
struct PhysicalPreparationOptions {
    bool reuse_hash_partitioning = true;
};

enum class JoinSelectionPolicy { Auto, Shuffle, BroadcastRight };
struct PhysicalOptimizerOptions {
    bool auto_broadcast = true;
    int64_t auto_broadcast_threshold_bytes = 10 * 1024 * 1024;
    JoinSelectionPolicy join_policy = JoinSelectionPolicy::Auto;
};
struct BroadcastSelectionInput {
    JoinType type = JoinType::Inner;
    bool hash_keys_supported = false;
    std::array<uint32_t, 2> ports{{0, 1}};
    std::array<std::optional<uint64_t>, 2> bytes;
};
struct BroadcastSelection {
    std::optional<uint32_t> build_port; // Absent means keep Hash.
    std::array<std::optional<uint64_t>, 2> input_bytes;
    std::string reason;
};
// Spark v4.0.1 JoinSelectionHelper: selection only, never a graph rewrite.
BroadcastSelection select_broadcast_join(const BroadcastSelectionInput &,
                                         const PhysicalOptimizerOptions & = {});

class DraftPhysicalPlan;
class PreparedPhysicalPlan;
class PhysicalPlan {
public:
    using Nodes = std::map<NodeId, PhysicalNodePtr>;
    PhysicalPlan(const PhysicalPlan &) = delete;
    PhysicalPlan &operator=(const PhysicalPlan &) = delete;
    PhysicalPlan(PhysicalPlan &&) noexcept = default;
    PhysicalPlan &operator=(PhysicalPlan &&) noexcept = default;
    const PlanIdentity &identity() const noexcept { return identity_; }
    SessionId session() const noexcept { return session_; }
    const Nodes &nodes() const noexcept { return nodes_; }
    const std::map<SourceId, FixedSource> &sources() const noexcept { return sources_; }
    const ResultContract &result() const;
    const std::map<OutputRef, PhysicalEstimate> &estimates() const noexcept { return estimates_; }
    // Selection diagnostics; actual node Specs remain implementation authority.
    const std::map<NodeId, BroadcastSelection> &broadcast_candidates() const noexcept { return broadcast_candidates_; }
    const PhysicalNode &node(NodeId id) const;
    const PhysicalOutput &output(OutputRef ref) const;
    // Structure only; does not claim Binder proof, property satisfaction or execution.
    void validate() const;
private:
    friend class DraftPhysicalPlan;
    friend PreparedPhysicalPlan prepare_physical_plan(DraftPhysicalPlan, const PhysicalPreparationOptions &);
    PhysicalPlan(PlanIdentity identity, SessionId session);
    PlanIdentity identity_;
    SessionId session_;
    Nodes nodes_;
    std::map<SourceId, FixedSource> sources_;
    std::optional<ResultContract> result_;
    std::map<OutputRef, PhysicalEstimate> estimates_;
    std::map<NodeId, BroadcastSelection> broadcast_candidates_;
};
class DraftPhysicalPlan {
public:
    DraftPhysicalPlan(PlanIdentity identity, SessionId session);
    DraftPhysicalPlan(const DraftPhysicalPlan &) = delete;
    DraftPhysicalPlan &operator=(const DraftPhysicalPlan &) = delete;
    DraftPhysicalPlan(DraftPhysicalPlan &&) noexcept = default;
    DraftPhysicalPlan &operator=(DraftPhysicalPlan &&) noexcept = default;
    const PhysicalPlan &plan() const noexcept { return plan_; }
    void add_source(FixedSource source);
    void add_node(PhysicalNodePtr node);
    void set_result(ResultContract result);
    void set_estimate(OutputRef output, PhysicalEstimate estimate);
    void set_broadcast_candidate(NodeId node, BroadcastSelection selection);
    // Clones descriptions, never DuckDB objects; references retain their identity.
    DraftPhysicalPlan clone() const;
    // Validate a complete candidate graph before replacing any original nodes.
    void replace_nodes(std::vector<PhysicalNodePtr> replacements);
private:
    friend PreparedPhysicalPlan prepare_physical_plan(DraftPhysicalPlan, const PhysicalPreparationOptions &);
    PhysicalPlan plan_;
};
class PreparedPhysicalPlan {
public:
    PreparedPhysicalPlan(const PreparedPhysicalPlan &) = delete;
    PreparedPhysicalPlan &operator=(const PreparedPhysicalPlan &) = delete;
    PreparedPhysicalPlan(PreparedPhysicalPlan &&) noexcept = default;
    PreparedPhysicalPlan &operator=(PreparedPhysicalPlan &&) noexcept = default;
    const PhysicalPlan &plan() const noexcept { return plan_; }
    const std::map<OutputRef, OutputProperties> &properties() const noexcept { return properties_; }
    const std::vector<PropertyEvidence> &evidence() const noexcept { return evidence_; }
private:
    friend PreparedPhysicalPlan prepare_physical_plan(DraftPhysicalPlan, const PhysicalPreparationOptions &);
    explicit PreparedPhysicalPlan(PhysicalPlan plan) : plan_(std::move(plan)) {}
    PhysicalPlan plan_;
    std::map<OutputRef, OutputProperties> properties_;
    std::vector<PropertyEvidence> evidence_;
};
// Applies legal broadcast selections while preserving the relational computation.
// Mandatory property preparation remains separate and cannot be disabled here.
DraftPhysicalPlan optimize_physical_plan(DraftPhysicalPlan, const PhysicalOptimizerOptions & = {});
// Implemented by master planning. Prepared proves the selected physical
// contracts, not that W04/W05 lowering or Worker execution is connected.
PreparedPhysicalPlan prepare_physical_plan(
    DraftPhysicalPlan draft, const PhysicalPreparationOptions &options = {});

} // namespace cspark::physical
