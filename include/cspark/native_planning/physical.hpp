#pragma once

#include "cspark/native_planning/fragment.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/plan/physical_lowering.hpp"
#include <memory>

namespace cspark {

struct PhysicalBuildOptions {
    std::shared_ptr<NativePlanningRuntime> runtime;
    uint32_t buckets = 2;
    JoinStrategy join_strategy = JoinStrategy::Shuffle;
    NativeOptimizerOptions optimizer;
    physical::WindowGroupLimitSelector window_group_limit_selector; // Empty: no optional local pruning.
    bool range_sort = true; // Distributed terminal ORDER BY when the native proof is available.
    bool global_windows = true; // Proven aggregate/ranking decomposition; otherwise retain the native complete domain.
    bool state_aggregates = true; // Select proven Partial/Merge/Final; otherwise retain Complete.
    bool scalar_boundary_separation = true; // Compile-time candidate; native-region constraints must be satisfied.
    std::function<std::optional<NativeSourceLayout>(const std::string &, const TableDefinition &)> source_layout;
    physical::EquiJoinSelector equi_join_selector;
    physical::NonEquiJoinSelector non_equi_join_selector;
};
enum class NativeBindingDirection { Input, Output };
struct NativeValueBinding {
    physical::RegionRef region;
    physical::PhysicalValueRef value;
    duckdb::ColumnBinding binding; // Binding inside the region template.
    NativeBindingDirection direction = NativeBindingDirection::Output;
    uint32_t port = 0;
    uint32_t ordinal = 0;
};
struct NativeRegionInput {
    uint32_t port = 0;
    physical::OutputRef producer;
    NativeFragmentSource proxy;
};
struct NativeRegionInfo {
    physical::RegionRef ref;
    physical::NodeId node;
    physical::PhysicalOutputs outputs;
    std::vector<NativeRegionInput> inputs;
    std::vector<NativeValueBinding> bindings; // Repeated values/slots are retained.
    bool independent_evaluation = false; // Source-free closed computation, one logical evaluation.
    bool source_leaf_inputs = false; // Explicit closed region inputs, not root children.
    std::vector<physical::AggregateStateSignature> state_signatures;
    std::optional<physical::PhysicalNodeKind> aggregate_phase;
    std::optional<physical::GroupingSetsSpec> grouping_sets;
};
struct NativePhysicalSource {
    physical::SourceId source;
    NativeTaskSource proxy; // Full physical file Schema, before scan projection.
    std::vector<uint32_t> output_to_source_column;
};
struct NativePhysicalBuild;

// Single-owner compilation session. Native objects never enter the owned plan.
// Metadata is frozen once construction finishes; native copies are serialized
// against the private connection. Typed Task bodies stay here; Stage placement
// and runtime execution remain owned by master and Worker respectively.
class NativePlanningSession {
public:
    ~NativePlanningSession();
    NativePlanningSession(const NativePlanningSession &) = delete;
    NativePlanningSession &operator=(const NativePlanningSession &) = delete;
    NativePlanningSession(NativePlanningSession &&) noexcept;
    NativePlanningSession &operator=(NativePlanningSession &&) noexcept;
    physical::PlanIdentity identity() const;
    physical::SessionId id() const;
    const NativeRegionInfo &region(physical::RegionRef ref) const;
    const std::vector<NativePhysicalSource> &source_bindings() const;
    NativeLogicalPlan copy_region(physical::RegionRef) const;
    NativeLogicalPlan copy_logical_plan() const;
    // Check structural single-domain computations before Stage lowering.
    void validate_distributed_execution(const physical::PreparedPhysicalPlan &) const;
    void validate_partitioned_execution(const physical::PreparedPhysicalPlan &,
                                         const physical::PartitionedPhysicalPlan &) const;
private:
    struct Impl;
    explicit NativePlanningSession(const PhysicalBuildOptions &);
    Impl &state() const;
    std::unique_ptr<Impl> impl_;
    friend physical::EncodedPhysicalFragment encode_native_region(
        NativePlanningSession &, const physical::FragmentRequest &);
    friend NativePhysicalBuild build_native_physical_query(
        const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions &);
};
struct NativePhysicalBuild {
    // Session outlives every RegionRef until W05 finishes encoding fragments.
    std::unique_ptr<NativePlanningSession> session;
    physical::DraftPhysicalPlan plan;
    NativePhysicalBuild(std::unique_ptr<NativePlanningSession>, physical::DraftPhysicalPlan);
    NativePhysicalBuild(const NativePhysicalBuild &) = delete;
    NativePhysicalBuild &operator=(const NativePhysicalBuild &) = delete;
    NativePhysicalBuild(NativePhysicalBuild &&) noexcept = default;
    NativePhysicalBuild &operator=(NativePhysicalBuild &&) noexcept = default;
};
physical::EncodedPhysicalFragment encode_native_region(
    NativePlanningSession &, const physical::FragmentRequest &);
// Inspect an existing checked computation and retain it for later encoding.
// Matching this capability to a Stage belongs to master planning.
std::optional<physical::AdaptiveFragmentTemplate> prepare_native_adaptive_fragment(
    std::shared_ptr<NativePlanningSession>, std::shared_ptr<const TaskComputationBase>);
// Query-local proof only. No graph rewrite, persisted cache, or output authority.
struct ExchangeReuseOptions {
    bool enabled = true;
    size_t maximum_signature_bytes = 16 * 1024 * 1024;
    size_t maximum_expression_nodes = 100000;
    unsigned maximum_expression_depth = 64;
};
// Query-local canonical computation classes. These are compiler proofs, not
// persisted hashes or runtime output identities. Unsupported nodes keep a reason.
struct NativeComputationAnalysis {
    std::map<physical::OutputRef, size_t> classes;
    std::map<physical::OutputRef, std::string> skipped;
};
NativeComputationAnalysis analyze_native_computations(const NativePlanningSession &,
    const physical::PreparedPhysicalPlan &, const physical::PartitionedPhysicalPlan &,
    const ExchangeReuseOptions & = {});
using ExchangeReuseField = physical::ExchangeReuseField;
using ExchangeReuseCandidate = physical::ExchangeReuseCandidate;
using ExchangeReuseAnalysis = physical::ExchangeReuseAnalysis;
physical::OutputProperties remap_exchange_reuse_properties(
    const physical::OutputProperties &, const physical::Columns &representative,
    const physical::Columns &requested, physical::OutputRef representative_output, physical::OutputRef requested_output);
ExchangeReuseAnalysis analyze_native_exchange_reuse(const NativePlanningSession &,
    const physical::PreparedPhysicalPlan &, const physical::PartitionedPhysicalPlan &,
    const ExchangeReuseOptions & = {});

// Recompute against the current frozen session and actual RDD contracts. Diagnostics are not authority.
bool verify_native_exchange_reuse(const NativePlanningSession &, const physical::PreparedPhysicalPlan &,
    const physical::PartitionedPhysicalPlan &, const ExchangeReuseAnalysis &, const ExchangeReuseOptions & = {});

// Builds the selected first-slice physical operators. Unsupported optimized
// shapes fail explicitly; this never falls back to old Stage lowering.
NativePhysicalBuild build_native_physical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions & = {});

} // namespace cspark
