#pragma once

#include <duckdb/common/types.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <cstdint>
#include <string>
#include <vector>
#include <utility>
#include "lemo/protocol/native_fragment.hpp"
#include <optional>
#include <memory>
#include <functional>
#include <map>
#include <array>

namespace duckdb { class Binder; class Connection; }
namespace lemo {
// Compile-time input contract, not a table location or an execution snapshot resolver.
struct NativeFragmentSource {
    uint32_t port = 0;
    std::string identity;
    std::vector<std::string> names;
    std::vector<duckdb::LogicalType> types;
};

// Proven whole-input bounds keyed by physical column ordinal; connection-local only.
using NativeSourceRanges = std::map<uint32_t, std::pair<duckdb::Value, duckdb::Value>>;

std::string native_source_function(uint32_t port);
// Check the source contract without installing a table function or connection state.
void validate_native_fragment_source(const NativeFragmentSource &, const NativeSourceRanges &);
// Register the fixed contract per connection; immutable functions may share a database.
// Optional row estimates belong to this connection, not a fragment source wire field.
// Missing estimates remain unknown. A proxy executes only after Task I/O binding.
void register_native_fragment_source(duckdb::Connection &connection, const NativeFragmentSource &source,
    std::optional<uint64_t> estimated_rows = {}, const NativeSourceRanges &ranges = {});

// Fixed-build native I/O layout is serialized once with the opaque payload.
struct NativeFragmentLayout {
    std::vector<NativeFragmentSource> sources;
    std::vector<duckdb::LogicalType> outputs;
    std::string plan;
};
NativeFragmentLayout native_fragment_layout(duckdb::Connection &, const std::string &payload);
void inherit_native_fragment_inputs(duckdb::Connection &from, duckdb::Connection &to);
// Direct source adapter: native scan states stay in the caller's pipeline.
struct NativeInputScan {
    virtual ~NativeInputScan() = default;
    virtual duckdb::unique_ptr<duckdb::GlobalTableFunctionState> init_global(
        duckdb::ClientContext &,duckdb::TableFunctionInitInput &) = 0;
    virtual duckdb::unique_ptr<duckdb::LocalTableFunctionState> init_local(
        duckdb::ExecutionContext &,duckdb::TableFunctionInitInput &,duckdb::GlobalTableFunctionState *) = 0;
    virtual void scan(duckdb::ClientContext &,duckdb::TableFunctionInput &,duckdb::DataChunk &) = 0;
};
using NativeInputFactory = std::function<std::shared_ptr<NativeInputScan>(duckdb::ClientContext &,uint64_t)>;

void register_native_fragment_input(duckdb::Connection &, const NativeFragmentSource &,
    NativeInputFactory factory);

// Owned native objects remain tied to the caller's planning context until serialized.
struct NativeLogicalPlan {
    duckdb::unique_ptr<duckdb::LogicalOperator> root;
    duckdb::vector<duckdb::Identifier> names;
    duckdb::vector<duckdb::LogicalType> types;
    // Region-local CTE references awaiting their single native producer.
    std::map<duckdb::TableIndex, uint32_t> shared_references;
    // Query-scoped capture before binding; moving/copying a plan preserves it.
    std::string binding_environment;
};
class VerifiedProjection;
// Only the authenticated receiver can import a serialized plan.
// Export while the frontend Binder owns the tree. Restore against a port
// already registered by the receiver, before optimization.
class NativeProjectionPlan {
public:
    NativeProjectionPlan(duckdb::LogicalOperator &, const NativeFragmentSource &,
        LogicalSchema output, std::string environment, const NativeFragmentSource *right = nullptr);
    explicit NativeProjectionPlan(const VerifiedProjection &);
    std::string release_bytes() && { return std::move(bytes_); }
    const LogicalSchema &output() const { return output_; }
    NativeLogicalPlan restore(duckdb::Connection &, const NativeFragmentSource &,
        const LogicalSchema &expected, const NativeFragmentSource *right = nullptr) const;

private:
    LogicalSchema output_;
    std::string environment_;
    std::string bytes_;
};

// Requires an active transaction on the binder's context: native deep-copy
// deserialization may rebind catalog functions. The caller owns that boundary.
NativeLogicalPlan copy_native_logical_plan(duckdb::Binder &, NativeLogicalPlan &);
// Inspect registered proxy contracts in the graph, deduplicated by port.
std::vector<NativeFragmentSource> native_fragment_sources(duckdb::LogicalOperator &root);

// Internal fixed-version experiment envelope. Not a production or untrusted-input wire API.
enum class NativeOuterSkewJoin { None, Left, Right };

struct NativeFragment {
    uint32_t format_version = 1;
    std::string engine_version;
    std::string payload;
    std::vector<std::string> names;
    std::vector<duckdb::LogicalType> types;
    // In this internal graph signature key fields are source column positions.
    std::optional<NativePartitionContract> partitioning;
    bool state_codec = false;
    bool state_window = false; // Explicit native combine_aggr Window capability.
    bool composition = false;
    bool window = false;
    bool ordered_window_candidates = false; // format89 retains its original narrow proof.
    bool general_window_candidates = false; // format97; ordered global or tuple ranking candidates.
    bool window_frames = false;
    bool any_join = false; // Complete-domain LogicalAnyJoin capability.
    bool set_operations = false; // Native INTERSECT/EXCEPT graph capability.
    std::optional<NativeTopNContract> topn;
    bool window_values = false; // Format 12: value/navigation functions, FILTER or extended aggregate windows.
    bool subqueries = false; // Format 15: closed native subquery domain.
    bool values = false; // Format 14: internal LogicalExpressionGet.
    bool window_ranges = false; // Format 13: typed RANGE offsets.
    bool partition_pairs = false;
    NativeOuterSkewJoin outer_skew_join = NativeOuterSkewJoin::None;
    uint32_t ordered_existence_join = 0; // Format76 Semi / 77 Anti / 102 MARK; 0 otherwise.
    uint32_t ordered_outer_join = 0; // Format92 RIGHT / 93 FULL; FULL has no output ordering.
    bool ordered_left_join = false; // Format72: exact LEFT qualification, requires ordered_join.
    bool ordered_join = false; // Formats65/72: isolated ordered Hash Join, exact type proved separately.
    bool join_keys = false; // Format17 ordinary Join qualification (Broadcast/broad).
    bool generators = false; // Format 16: fixed builtin streaming integer series.
    std::optional<NativeRangeContract> range = {};
    std::vector<NativeOutputLineage> output_lineage;
    bool seeded_generator = false;
    uint32_t full_outer_stage = 0; // Format95/96: complete build numbering / matched ID set.
    bool replicate_rows = false; // Format94: restricted set-operation streaming replication.
    bool merge_target_id = false; // Format101: original target occurrence numbering.
    bool merge_rows = false; // Format100: matched-row validation and ordered actions.
    bool expand = false; // Format82: exact partition-local Spark Expand tree.
    bool composite_set_keys = false; // Format59: complete corresponding Set tuples.
    bool composite_distinct_keys = false; // Format57/58: ordinary/ordered DISTINCT tuple.
    bool composite_window_keys = false; // Format55: exact ordered Window partition tuple.
    bool composite_join_reuse = false; // Format60: proved inherited composite Hash domain.
    bool composite_join_keys = false; // Format51: exact ordered Join key tuples.
    bool dedup_lineage = false; // Format63: ordinary DISTINCT or left-valued Set output.
    bool left_build_nested_loop = false; // Format64: Inner/Cross with complete left input.
    bool window_lineage = false; // Format61: original Window input columns only.
    bool composite_aggregate_lineage = false; // Format62: complete ordinary grouping tuple proof.
    bool aggregate_lineage = false; // Format54: ordinary single grouping-key output proof.
    bool preserved_join_lineage = false; // Format50: proven preserved-side Join lineage.
    bool local_pipeline = false; // Explicit partition-local Order/Limit capability.
    bool input_pipeline = false; // Format70/71: actual P/F above a partitioned input.
    bool input_sort = false; // Format80/81: actual partition-local source Order pipeline.
    bool input_topk = false; // Format78/79: source partition with actual bounded TopN.
    bool input_limits = false; // Format74/75: partition-local P/F/Limit input evaluator.
    std::optional<NativeRangeInputContract> range_input;
    uint32_t collection_partitions = 0; // Pure LocalTableScan; Task selects its actual Partition.
    bool zero_limit = false; // Format67: actual partition-local LIMIT 0.
    bool local_sort_lineage = false; // Format66: bound-slot lineage through an actual local Sort.
    bool partitioned_subquery = false;
    bool ordered_distinct = false;
    bool extended_nested_loop = false; // Exact preserved-side or Cartesian contract.
    bool topn_codec_candidate = false; // Wire format32; independent of the internal payload version.
    std::optional<NativeOffsetContract> offset;
    std::optional<NativeRankContract> rank;
    std::vector<NativeMetricsMarker> metrics;
};
// Logical child path to the only input whose row domain may be partitioned.
std::optional<std::vector<uint32_t>> native_subquery_probe_path(duckdb::ClientContext &context, duckdb::LogicalOperator &root);
bool native_grouped_union_graph(duckdb::LogicalOperator &root);
bool native_generator_output_nonnull(duckdb::LogicalOperator &root, size_t ordinal);
NativeFragment serialize_native_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
// Only metadata arithmetic and native graph binding; DuckDB generates every row.
std::array<int64_t, 3> native_range_input_bounds(const NativeRangeInputContract &, uint32_t partition);
NativeFragment serialize_native_range_input_fragment(duckdb::Connection &, NativeLogicalPlan &, const NativeRangeInputContract &, bool input_pipeline = false, bool input_limits = false, bool input_topk = false, bool input_sort = false);
void bind_native_range_partition(duckdb::LogicalOperator &, const NativeRangeInputContract &, uint32_t partition, bool input_pipeline = false, bool input_limits = false, bool input_topk = false, bool input_sort = false);
NativeFragment serialize_native_collection_fragment(duckdb::Connection &, NativeLogicalPlan &, uint32_t partitions, bool input_pipeline = false, bool input_limits = false, bool input_topk = false, bool input_sort = false);
// Re-prove the standalone scan and its optional ordinal-only output projection.
duckdb::LogicalOperator &native_collection_partition_scan(duckdb::LogicalOperator &, uint32_t partitions, bool input_pipeline = false, bool input_limits = false, bool input_topk = false, bool input_sort = false);
// State export describes a value, not a distributed Partial execution phase.
NativeFragment serialize_native_partial_groups_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_general_window_group_limit_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_ordered_join_fragment(duckdb::Connection &, NativeLogicalPlan &, bool left_outer = false, uint32_t existence = 0, uint32_t outer = 0, bool retain_lineage = false);
NativeFragment serialize_native_composite_join_fragment(duckdb::Connection &, NativeLogicalPlan &,
    std::optional<NativeBroadcastJoin> broadcast = {},bool inherited_domain = false);
NativeFragment serialize_native_composite_set_fragment(duckdb::Connection &,NativeLogicalPlan &);
NativeFragment serialize_native_composite_distinct_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_composite_window_fragment(duckdb::Connection &, NativeLogicalPlan &);
void attach_native_dedup_lineage(NativeFragment &, NativeLogicalPlan &);
void attach_native_window_lineage(NativeFragment &, NativeLogicalPlan &);
void attach_native_aggregate_lineage(NativeFragment &, NativeLogicalPlan &, bool composite = false);
NativeFragment serialize_native_hash_lineage_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_partitioned_subquery_fragment(duckdb::Connection &,NativeLogicalPlan &,uint32_t,const std::vector<uint32_t> &);
NativeFragment serialize_native_ordered_distinct_fragment(duckdb::Connection &,NativeLogicalPlan &,bool composite_keys = false);
NativeFragment serialize_native_partitioned_nested_loop_fragment(duckdb::Connection &,NativeLogicalPlan &,NativeBroadcastJoin);
NativeFragment serialize_native_broadcast_fragment(duckdb::Connection &,NativeLogicalPlan &,NativeBroadcastJoin, bool retain_hash_lineage = false);
NativeFragment serialize_native_map_fragment(duckdb::Connection &, NativeLogicalPlan &, uint32_t probe,
    const std::vector<uint32_t> &builds);
NativeFragment serialize_native_range_fragment(duckdb::Connection &,NativeLogicalPlan &,const NativeRangeContract &);
NativeFragment serialize_native_seeded_generator_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
NativeFragment serialize_native_full_outer_stage_fragment(duckdb::Connection &, NativeLogicalPlan &,uint32_t phase);
NativeFragment serialize_native_replicate_rows_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_expand_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_merge_rows_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_merge_target_id_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_local_pipeline_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
NativeFragment serialize_native_local_sort_lineage_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_topn_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan, NativeTopNRole role);

NativeFragment serialize_native_rank_fragment(duckdb::Connection &, NativeLogicalPlan &, const NativeRankContract &);
NativeFragment serialize_native_offset_fragment(duckdb::Connection &, NativeLogicalPlan &, const NativeOffsetContract &);

struct NativeFragmentInput {
    NativeFragmentSource source;
    // Explicit caller-owned input query, in the declared source column order.
    // A caller can supply an upstream fragment's result without SQL reconstruction.
    duckdb::unique_ptr<duckdb::QueryNode> query;
    // Connection-local owned input composition; never a runtime callback or wire handle.
    std::shared_ptr<NativeLogicalPlan> logical;
};
// Rebind an already owned tree without decoding old source registrations in
// the receiving connection. Input.source identifies the old proxy exactly;
// input.query binds the new connection's replacement (including local ports).
// Preserves output names/types; failure may consume the owned tree.
// Check a final owned plan against its registered input contracts without
// constructing replacement queries or rewriting already-final column bindings.
void validate_native_fragment_inputs(duckdb::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentSource> &inputs, bool sampled_range = false);
void rebind_native_fragment_inputs(duckdb::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentInput> &inputs, bool sampled_range = false);
NativeLogicalPlan native_range_sample_plan(duckdb::Connection &, std::shared_ptr<NativeLogicalPlan>,
    const NativeRangeSampleSpec &, uint32_t partition);
NativeLogicalPlan native_range_map_plan(duckdb::Connection &, std::shared_ptr<NativeLogicalPlan>, const NativeRangeMapSpec &);
// Each used port must have exactly one binding; repeated references retain bag multiplicity.
// The receiving database must register the expected proxy definitions before deserialization.
duckdb::unique_ptr<duckdb::LogicalOperator> restore_native_fragment(duckdb::Connection &connection,
    const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs,
    std::map<duckdb::TableIndex, uint32_t> *shared_references = nullptr);
} // namespace lemo
