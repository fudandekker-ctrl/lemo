#pragma once

#include "lemo/duckdb/types.hpp"
#include "lemo/common/source_snapshot.hpp"
#include "lemo/common/schema.hpp"
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

// Owned planning descriptions and DuckDB type values. No engine contexts,
// Task, Worker or runtime handles.
namespace lemo::physical {

template <class Tag> struct Id {
    uint64_t value = 0;
    constexpr explicit Id(uint64_t id = 0) noexcept : value(id) {}
    constexpr explicit operator bool() const noexcept { return value != 0; }
    friend constexpr bool operator==(Id a, Id b) noexcept { return a.value == b.value; }
    friend constexpr bool operator!=(Id a, Id b) noexcept { return !(a == b); }
    friend constexpr bool operator<(Id a, Id b) noexcept { return a.value < b.value; }
};
struct PlanTag; struct NodeTag; struct DatasetTag; struct ValueTag;
struct RegionTag; struct SessionTag; struct SourceTag; struct SharedTag; struct BoundsTag;
using PlanId = Id<PlanTag>;
using NodeId = Id<NodeTag>;
using DatasetId = Id<DatasetTag>;
using ValueId = Id<ValueTag>;
using RegionId = Id<RegionTag>;
using SessionId = Id<SessionTag>;
using SourceId = Id<SourceTag>;
using SharedId = Id<SharedTag>;
using BoundsId = Id<BoundsTag>;

struct PlanIdentity {
    PlanId plan;
    uint64_t revision = 0;
    friend bool operator==(const PlanIdentity &a, const PlanIdentity &b) {
        return a.plan == b.plan && a.revision == b.revision;
    }
};
struct OutputRef {
    NodeId node;
    uint32_t port = 0;
    friend bool operator==(const OutputRef &a, const OutputRef &b) {
        return a.node == b.node && a.port == b.port;
    }
    friend bool operator<(const OutputRef &a, const OutputRef &b) {
        return std::tie(a.node, a.port) < std::tie(b.node, b.port);
    }
};
struct ComparisonSemantics {
    std::string domain;
    std::string collation;
    bool nulls_equal = false;
    bool nans_equal = false;
    // Exact computational type for a private wire value; never a BLOB ordering.
    std::optional<duckdb::LogicalType> decoded_type;
};
enum class ValueRole { Business, HiddenKey, AggregateState, Bucket, BoundsMetadata, RowWitness, NativeValue };
struct PhysicalColumn {
    ValueId value;
    std::string name;
    duckdb::LogicalType type;
    bool nullable = true;
    ValueRole role = ValueRole::Business;
    ComparisonSemantics comparison;
};
using Columns = std::vector<PhysicalColumn>; // Column slots; repeated ValueId is legal.
struct PhysicalValueRef {
    OutputRef output;
    uint32_t ordinal = 0;
    ValueId value;
};
using PhysicalKey = std::vector<PhysicalValueRef>;
struct SortKey {
    PhysicalValueRef value;
    bool descending = false;
    bool nulls_first = false;
    ComparisonSemantics comparison;
};
using SortKeys = std::vector<SortKey>;
struct HashContract {
    std::string engine_version;
    std::string algorithm;
    std::string bucket_mapping;
    std::vector<duckdb::LogicalType> key_types;
    std::vector<ComparisonSemantics> comparisons;
};
struct BucketGroup {
    uint32_t partition = 0;
    std::vector<uint32_t> buckets;
};
enum class DistributionKind { Any, Single, Clustered, Broadcast, Ordered };
// RepeatedSingleKey proves group completeness only. It retains the full
// two-key Hash contract and never declares single-key bucket routing.
enum class KeyMatch { Exact, ProvenSingleKeyAlternative, RepeatedSingleKey };
enum class ConsumptionDomain { PerPartition, CoPartitioned, Complete, ReplicatedBuild };
enum class InputKind { Data, Metadata, Shared };
struct DistributionRequirement {
    DistributionKind kind = DistributionKind::Any;
    PhysicalKey keys;
    KeyMatch key_match = KeyMatch::Exact;
    std::optional<uint32_t> partitions;
    std::optional<HashContract> hash;
    std::optional<BoundsId> bounds;
};
struct InputRequirement {
    uint32_t port = 0;
    DistributionRequirement distribution;
    SortKeys ordering;
};
using InputRequirements = std::vector<InputRequirement>;
struct SlotBinding {
    uint32_t source_ordinal = 0;
    uint32_t target_ordinal = 0;
    ValueId value;
};
struct InputPort {
    uint32_t port = 0;
    OutputRef producer;
    InputKind kind = InputKind::Data;
    ConsumptionDomain domain = ConsumptionDomain::PerPartition;
    Columns columns;
    std::vector<SlotBinding> bindings;
};
using InputPorts = std::vector<InputPort>;
struct PhysicalOutput {
    uint32_t port = 0;
    DatasetId dataset;
    Columns columns;
};
using PhysicalOutputs = std::vector<PhysicalOutput>;
enum class PartitioningKind { Unknown, Single, Hash, Range, Replicated };
struct PartitioningGuarantee {
    PartitioningKind kind = PartitioningKind::Unknown;
    std::optional<uint32_t> partitions;
    PhysicalKey keys;
    std::optional<HashContract> hash;
    std::optional<BoundsId> bounds;
    std::vector<BucketGroup> bucket_groups;
    std::optional<std::vector<std::string>> fixed_range_bounds; // Completed driver RangePartitioner; no Bounds producer node.
};
struct OrderingGuarantee { SortKeys keys; };
struct OutputProperties {
    PartitioningGuarantee partitioning;
    std::vector<PartitioningGuarantee> proven_alternatives;
    OrderingGuarantee ordering;
};
using PhysicalOutputProperties = std::map<uint32_t, OutputProperties>;
using ChildProperties = std::map<uint32_t, OutputProperties>;
struct PropertyEvidence {
    PlanIdentity identity;
    OutputRef output;
    std::string rule;
    std::vector<OutputRef> parents;
};
enum class PhysicalSizeBasis { Unknown, ScaledInput, KnownRows, EstimatedRows };
struct PhysicalEstimate {
    // Fixed-source count fact. Never fill from an optimizer cardinality.
    std::optional<uint64_t> rows;
    std::optional<uint64_t> bytes;
    std::string origin;
    std::optional<uint64_t> row_upper;
    std::optional<uint64_t> stored_bytes; // Whole fixed-source bag; never decoded RAM.
    std::string bytes_unavailable; // missing-input, unsupported-width or overflow.
    // Planning-only non-NULL payload lengths, keyed by owned value identity.
    // These remain estimates after filtering, never exact output facts.
    std::map<ValueId, double> average_widths;
    // Planning-only point estimate, distinct from a count fact or upper bound.
    std::optional<uint64_t> estimated_rows;
    std::string cardinality_origin;
    PhysicalSizeBasis size_basis = PhysicalSizeBasis::Unknown;
};
// Model output bytes from an independently supplied native cardinality. Keeps
// count/storage facts separate; never creates a row upper bound.
PhysicalEstimate with_physical_cardinality(PhysicalEstimate, uint64_t estimated_rows,
    const Columns &output, std::string origin);
// Estimate decoded input size independently of file and transport bytes.
std::optional<uint64_t> estimate_row_bytes(const PhysicalEstimate &, const Columns &);
// Spark 4.0.1 size-only unary propagation, with avgLen/type-default widths.
// Known rows can supply a model size when bytes are absent. Unsupported types
// and arithmetic overflow remain unknown. Rows are not re-estimated.
PhysicalEstimate project_physical_estimate(const PhysicalEstimate &, const Columns &input,
                                           const Columns &output, bool filter);
struct ReadRange { uint64_t begin = 0, end = 0; };
struct SourceRowGroup {
    ReadRange rows;
    uint64_t compressed_bytes = 0;
};
struct SourceRange {
    std::string location;
    std::optional<ReadRange> rows;
    std::vector<SourceRowGroup> row_groups = {}; // Fixed footer facts; not an execution/read directive.
    std::optional<uint64_t> file_bytes = {}; // Known stored file size, never decoded execution memory.
};
struct FixedSource {
    SourceId id;
    std::string identity;
    std::optional<SourceSnapshot> snapshot;
    Columns columns;
    std::vector<SourceRange> ranges; // Keep repeated entries and their multiplicity.
    bool empty = false;
    StorageSchema parquet_read_schema;
};
struct RegionRef {
    SessionId session;
    RegionId region;
    friend bool operator==(const RegionRef &a, const RegionRef &b) {
        return a.session == b.session && a.region == b.region;
    }
};
struct LogicalProvenance { std::vector<uint64_t> nodes; std::string reason; };
struct NodeDescription {
    NodeId id;
    InputPorts inputs;
    PhysicalOutputs outputs;
    std::vector<RegionRef> regions;
    LogicalProvenance logical;
};
struct ResultContract {
    OutputRef root;
    Columns columns; // Public view may widen nullable; producer proofs remain unchanged.
    std::vector<SlotBinding> bindings;
    SortKeys ordering;
    bool ordered_partition_consumption = false;
    std::optional<uint64_t> limit;
    uint64_t offset = 0;
};
class InvalidPhysicalPlan : public std::invalid_argument {
public:
    explicit InvalidPhysicalPlan(const std::string &message)
        : std::invalid_argument("invalid_physical_plan: " + message) {}
};
class PhysicalCapabilityUnavailable : public std::logic_error {
public:
    explicit PhysicalCapabilityUnavailable(const std::string &message)
        : std::logic_error("physical_capability_unavailable: " + message) {}
};
// Optional native-boundary selection was legal only if these computations stayed
// in one native region. This refusal occurs before dispatch, never at runtime.
class EvaluationBoundaryUnavailable : public PhysicalCapabilityUnavailable {
public:
    explicit EvaluationBoundaryUnavailable(const std::string &message) : PhysicalCapabilityUnavailable(message) {}
};
struct NativeEvaluationDependency {
    NodeId producer, consumer;
};

struct SourceSpec { SourceId source; };
struct EmptySpec {};
enum class SeedMode { Independent, PerSeedRow };
struct ValuesSpec {
    RegionRef expression;
    SeedMode seed = SeedMode::Independent;
    uint64_t template_rows = 0;
};
struct GeneratorSpec {
    std::string function;
    RegionRef parameters;
    SeedMode seed = SeedMode::Independent;
    duckdb::LogicalType result_type;
    bool inclusive_end = true;
    bool partitioned_seed = false;
    std::optional<ValueId> ordinality;
};
enum class LocalStepKind { Filter, Project };
struct LocalStep { LocalStepKind kind = LocalStepKind::Project; RegionRef computation; };
struct LocalSampleSpec { double fraction = 0; int64_t seed = 0; uint32_t partitions = 0; };
struct LocalRegionSpec {
    std::optional<LocalSampleSpec> sample;
    std::vector<LocalStep> steps;
    // Retain every ordering key; partitioned_order consumes each ordered partition.
    SortKeys input_order;
    bool partitioned_order = false;
    // For a qualified ordered Filter, each input key retains its row slot
    // even when the output's stronger nullability requires a new ValueId.
    std::vector<uint32_t> ordered_filter_outputs;
};
enum class ExchangeMode { Hash, Broadcast, Gather, Range, RoundRobin };
struct ExchangeSpec {
    ExchangeMode mode = ExchangeMode::Gather;
    PhysicalKey keys;
    uint32_t buckets = 1;
    std::optional<HashContract> hash;
    std::optional<BoundsId> bounds;
    SortKeys range_order;
    std::optional<std::vector<std::string>> fixed_range_bounds;
};
enum class JoinType { Inner, Left, Right, Full, LeftSemi, RightSemi, LeftAnti, RightAnti, Cross, Existence };
enum class EqualityMode { Ordinary, NotDistinct };
struct JoinKey {
    PhysicalValueRef left, right;
    EqualityMode equality = EqualityMode::Ordinary;
};
struct JoinSpec {
    JoinType type = JoinType::Inner;
    RegionRef predicate; // Includes residual conditions, not only partition keys.
    std::vector<JoinKey> keys;
    HashContract hash;
    uint32_t buckets = 1;
};
struct BroadcastJoinSpec { JoinSpec join; uint32_t build_port = 0, probe_port = 1; };
// Fixed left stream / complete right replica; inherit the streamed partition domain.
struct PartitionedNestedLoopJoinSpec {
    JoinType type = JoinType::Inner;
    RegionRef predicate;
    uint32_t stream_port = 0, replicated_port = 1;
    bool cartesian = false; // INNER/CROSS: each left/right partition pair exactly once.
};
struct SingleJoinSpec { JoinType type = JoinType::Inner; std::optional<RegionRef> predicate; };
enum class SubqueryMode { Scalar, Mark, Single, Delim };
struct ClosedSubquerySpec {
    SubqueryMode mode = SubqueryMode::Scalar;
    RegionRef computation;
    PhysicalKey correlation;
    bool null_aware = false;
    bool reject_multiple_rows = false;
    bool independent_evaluation = false; // No external row domain: evaluate the closed body once.
    std::optional<uint32_t> stream_port; // Other ports are complete replicated inputs.
};
struct AggregateStateSignature {
    std::string engine_version;
    std::string function_identity;
    std::string codec;
    std::vector<duckdb::LogicalType> arguments;
    Columns state_columns;
};
// The concrete class fixes the stage; no independently mutable stage tag.
struct AggregateSpec {
    PhysicalKey groups;
    RegionRef computation;
    std::vector<AggregateStateSignature> states;
    uint32_t buckets = 2;
    std::optional<HashContract> hash; // Actual layout of complete grouped input.
    // Master-only actual Hash tuple; absent retains the legacy complete groups.
    // Native aggregate computation/state signatures always retain all groups.
    std::optional<PhysicalKey> routing_keys;
};
struct GroupingSetsSpec {
    AggregateSpec aggregate;
    std::vector<std::vector<uint32_t>> sets; // Ordered occurrences, including duplicates.
    std::vector<std::vector<uint32_t>> grouping_functions;
    std::vector<ValueId> synthetic_null_outputs;
};
struct DistinctSpec { PhysicalKey keys; RegionRef comparison; std::optional<HashContract> hash; uint32_t buckets=1; bool full_outer_match_set=false; };
struct OrderedDistinctSpec { PhysicalKey keys; SortKeys selection_order; RegionRef computation; std::optional<HashContract> hash; uint32_t buckets=1; };
struct UnionAllSpec {};
enum class SetMode { Intersect, Except };
struct SetSpec { SetMode mode = SetMode::Intersect; bool all = false; RegionRef comparison;
    // Left tuple followed by the corresponding right tuple; width comes from hash.
    PhysicalKey keys; std::optional<HashContract> hash; uint32_t buckets=1; };
enum class OrderScope { PartitionLocal, Global };
struct OrderSpec { SortKeys keys; OrderScope scope = OrderScope::PartitionLocal; };
enum class SliceRole { LocalCandidate, GlobalFinal };
struct SliceSpec {
    std::optional<uint64_t> limit;
    uint64_t offset = 0;
    SliceRole role = SliceRole::GlobalFinal;
    SortKeys required_order; // Must be re-established after a Gather if necessary.
    bool from_end = false; // Spark takeRight; retains the final rows in their input order.
};
enum class GlobalRankPhase { Local, Count, Prefix, Apply };
struct RankFunctionSpec {
    uint32_t kind = 0;
    uint64_t tiles = 0;
};
inline bool operator==(const RankFunctionSpec &a,const RankFunctionSpec &b) { return a.kind==b.kind && a.tiles==b.tiles; }
struct GlobalRankSpec {
    GlobalRankPhase role = GlobalRankPhase::Local;
    RegionRef computation;
    uint32_t data_columns = 0;
    SortKeys order;
    std::vector<RankFunctionSpec> functions;
};
enum class OffsetPhase { Count, Prefix, Apply };
struct OffsetSpec {
    OffsetPhase role = OffsetPhase::Count;
    RegionRef computation;
    uint64_t offset = 0;
    SortKeys order;
};
struct TopNSpec { OrderSpec order; SliceSpec slice; };
enum class WindowFrameMode { Rows, Range, Groups };
enum class FrameBoundary { UnboundedPreceding, Preceding, CurrentRow, Following, UnboundedFollowing };
enum class FrameExclusion { NoOthers, CurrentRow, Group, Ties };
struct FrameBound { FrameBoundary kind = FrameBoundary::CurrentRow; std::optional<RegionRef> offset; };
struct WindowSpec {
    PhysicalKey partition_keys;
    SortKeys order;
    RegionRef functions;
    WindowFrameMode mode = WindowFrameMode::Rows;
    FrameBound start, end;
    FrameExclusion exclusion = FrameExclusion::NoOthers;
    std::optional<HashContract> hash; // Selected complete partition groups; native Window owns local sorting.
    uint32_t buckets = 1;
    bool full_outer_numbering = false; // Restricted complete build-row numbering for Full BNLJ.
    // Master-only actual Hash tuple. Absent retains the legacy hash-width
    // prefix of partition_keys; the native body always carries the full group.
    std::optional<PhysicalKey> routing_keys;
};
// Candidate-only local ranking. The original Window and rank predicate remain
// responsible for final results over their complete input domain.
struct WindowGroupLimitSpec {
    RegionRef computation;
    uint64_t limit = 0;
    uint32_t function_ordinal = 0;
    PhysicalKey partition_keys;
    SortKeys order;
    std::string function;
};
enum class BoundsAlgorithm { ExistingNativeRangeV1, LocalExtremaV1, MergedExtremaV1, SampledRangeV1 };
enum class BoundsPhase { Direct, Partial, Final };
struct BoundsSpec {
    BoundsId bounds;
    SortKeys order;
    uint32_t buckets = 1;
    BoundsAlgorithm algorithm = BoundsAlgorithm::ExistingNativeRangeV1;
    BoundsPhase phase = BoundsPhase::Direct;
};
struct RouteSpec { BoundsId bounds; SortKeys order; uint32_t buckets = 1; ValueId bucket_output; bool sampled = false; };
struct SharedSpec { SharedId shared; bool complete_production = true; };
struct SharedReadSpec { SharedId shared; uint64_t occurrence = 0; };
enum class SingleRegionReason { SourceFree, ClosedEvaluation, ClosedNativeRegion };
struct SingleRegionSpec {
    SingleRegionReason reason = SingleRegionReason::SourceFree;
    RegionRef computation;
    std::string closure_reason;
    std::vector<std::string> semantic_families;
    uint32_t source_partitions = 1; // SourceFree only; physical input domain, not a Stage definition.
};

} // namespace lemo::physical
