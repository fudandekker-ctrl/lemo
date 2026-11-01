#pragma once

#include "cspark/native_planning/fragment.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/plan/physical_lowering.hpp"
#include <memory>

namespace cspark {

struct PhysicalBuildOptions {
    uint32_t buckets = 2;
    JoinStrategy join_strategy = JoinStrategy::Shuffle;
    NativeOptimizerOptions optimizer;
    bool range_sort = false; // Explicit ExistingNativeRangeV1 selection.
    bool state_aggregates = false; // Explicit phase construction; no optimizer rule.
    std::function<std::optional<NativeSourceLayout>(const std::string &, const TableDefinition &)> source_layout;
};
enum class NativeBindingDirection { Input, Output };
enum class NativeBindingSpace { Region, Logical };
struct NativeValueBinding {
    physical::RegionRef region;
    physical::PhysicalValueRef value;
    duckdb::ColumnBinding binding; // Binding inside the region template.
    duckdb::ColumnBinding logical_binding; // Binding before the region cut.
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
    std::string native_operator;
    std::vector<uint32_t> logical_path;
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
    std::vector<NativeValueBinding> bindings_for(physical::RegionRef, physical::ValueId) const;
    std::vector<physical::PhysicalValueRef> values_for(physical::RegionRef, duckdb::ColumnBinding,
        NativeBindingSpace space = NativeBindingSpace::Region) const;
    NativeLogicalPlan copy_region(physical::RegionRef) const;
    NativeLogicalPlan copy_logical_plan() const;
private:
    struct Impl;
    explicit NativePlanningSession(const PhysicalBuildOptions &);
    Impl &state() const;
    std::unique_ptr<Impl> impl_;
    friend physical::EncodedPhysicalFragment encode_native_region(
        NativePlanningSession &, const physical::FragmentRequest &);
    friend NativePhysicalBuild build_native_physical_query(
        const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions &);
    friend std::optional<physical::FusedPhysicalFragment> compose_native_regions(
        NativePlanningSession &, const NativeTaskFragment &, const NativeTaskFragment &, uint32_t);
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
std::optional<physical::FusedPhysicalFragment> compose_native_regions(
    NativePlanningSession &, const NativeTaskFragment &producer, const NativeTaskFragment &consumer,
    uint32_t consumer_port);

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

// Compile-time bridge capabilities, not Worker inventory or runtime evidence.
const std::map<physical::PhysicalNodeKind, physical::CapabilityState> &native_physical_capabilities();

// Builds the selected first-slice physical operators. Unsupported optimized
// shapes fail explicitly; this never falls back to old Stage lowering.
NativePhysicalBuild build_native_physical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions & = {});

} // namespace cspark
