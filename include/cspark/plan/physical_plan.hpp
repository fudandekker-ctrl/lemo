#pragma once

#include "cspark/plan/physical_nodes.hpp"

namespace cspark::physical {

// All layouts are already selected in node Specs. Reserved for rule controls.
struct PhysicalPreparationOptions {};

struct PhysicalOptimizerOptions {};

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
// Reserved optimizer seam. Current implementation returns the input unchanged.
// Mandatory property preparation remains separate and cannot be disabled here.
DraftPhysicalPlan optimize_physical_plan(DraftPhysicalPlan, const PhysicalOptimizerOptions & = {});
// Implemented by master planning. Prepared proves the selected physical
// contracts, not that W04/W05 lowering or Worker execution is connected.
PreparedPhysicalPlan prepare_physical_plan(
    DraftPhysicalPlan draft, const PhysicalPreparationOptions &options = {});

} // namespace cspark::physical
