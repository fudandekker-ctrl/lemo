#pragma once

#include <duckdb.hpp>
#include <duckdb/parser/query_node.hpp>
#include <duckdb/parser/sql_statement.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <cstdint>
#include <string>
#include <vector>
#include "cspark/protocol/native_fragment.hpp"
#include <optional>
#include <memory>

namespace cspark {
// Compile-time input contract, not a table location or an execution snapshot resolver.
struct NativeFragmentSource {
    uint32_t port = 0;
    std::string identity;
    std::vector<std::string> names;
    std::vector<duckdb::LogicalType> types;
};

std::string native_source_function(uint32_t port);
// Register the fixed contract per connection; immutable functions may share a database.
// Optional row estimates belong to this connection, not a fragment source wire field.
// Missing estimates remain unknown. The proxy cannot execute.
void register_native_fragment_source(duckdb::Connection &connection, const NativeFragmentSource &source,
    std::optional<uint64_t> estimated_rows = {});

// Owned native objects remain tied to the caller's planning context until serialized.
struct NativeLogicalPlan {
    duckdb::unique_ptr<duckdb::LogicalOperator> root;
    duckdb::vector<duckdb::Identifier> names;
    duckdb::vector<duckdb::LogicalType> types;
};
NativeLogicalPlan plan_native_query(duckdb::Connection &connection,
    duckdb::unique_ptr<duckdb::SQLStatement> statement);
// Inspect registered proxy contracts in the graph, deduplicated by port.
std::vector<NativeFragmentSource> native_fragment_sources(duckdb::LogicalOperator &root);

// Internal fixed-version experiment envelope. Not a production or untrusted-input wire API.
struct NativeFragment {
    uint32_t format_version = 1;
    std::string engine_version;
    std::string payload;
    std::vector<std::string> names;
    std::vector<duckdb::LogicalType> types;
    // In this internal graph signature key fields are source column positions.
    std::optional<NativePartitionContract> partitioning;
    bool state_codec = false;
    bool composition = false;
    bool window = false;
    bool window_frames = false;
    bool any_join = false; // Complete-domain LogicalAnyJoin capability.
    bool set_operations = false; // Native INTERSECT/EXCEPT graph capability.
    std::optional<NativeTopNContract> topn;
    bool window_values = false; // Format 12: value/navigation functions, FILTER or extended aggregate windows.
    bool subqueries = false; // Format 15: closed native subquery domain.
    bool values = false; // Format 14: internal LogicalExpressionGet.
    bool window_ranges = false; // Format 13: typed RANGE offsets.
    bool partition_pairs = false; // Complete Cartesian block-pair domain for ordinary Inner Join.
    bool join_keys = false; // Format17 ordinary Join qualification (Broadcast/broad).
    bool generators = false; // Format 16: fixed builtin streaming integer series.
    std::optional<NativeRangeContract> range = {};
    std::vector<NativeOutputLineage> output_lineage;
    bool seeded_generator = false;
    bool local_pipeline = false; // Explicit partition-local Order/Limit capability.
    bool partitioned_subquery = false;
    bool ordered_distinct = false;
    bool extended_nested_loop = false; // Task44: exact preserved-side or Cartesian contract.
    bool topn_codec_candidate = false; // Wire format32; independent of the internal payload version.
    std::optional<NativeOffsetContract> offset;
};
bool native_subquery_graph(duckdb::LogicalOperator &root);
// Logical child path to the only input whose row domain may be partitioned.
std::optional<std::vector<uint32_t>> native_subquery_probe_path(duckdb::LogicalOperator &root);
bool native_subquery_repeatable(duckdb::LogicalOperator &root);
bool native_generator_graph(duckdb::LogicalOperator &root);
bool native_grouped_union_graph(duckdb::LogicalOperator &root);
bool native_generator_output_nonnull(duckdb::LogicalOperator &root, size_t ordinal);
NativeFragment serialize_native_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
// State export describes a value, not a distributed Partial execution phase.
NativeFragment serialize_native_partial_groups_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_window_group_limit_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_complete_aggregate_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
NativeFragment serialize_native_hash_lineage_fragment(duckdb::Connection &, NativeLogicalPlan &);
NativeFragment serialize_native_partitioned_subquery_fragment(duckdb::Connection &,NativeLogicalPlan &,uint32_t,const std::vector<uint32_t> &);
NativeFragment serialize_native_ordered_distinct_fragment(duckdb::Connection &,NativeLogicalPlan &);
NativeFragment serialize_native_partitioned_nested_loop_fragment(duckdb::Connection &,NativeLogicalPlan &,NativeBroadcastJoin);
NativeFragment serialize_native_broadcast_fragment(duckdb::Connection &,NativeLogicalPlan &,NativeBroadcastJoin, bool retain_hash_lineage = false);
NativeFragment serialize_native_map_fragment(duckdb::Connection &, NativeLogicalPlan &, uint32_t probe,
    const std::vector<uint32_t> &builds);
NativeFragment serialize_native_range_fragment(duckdb::Connection &,NativeLogicalPlan &,const NativeRangeContract &);
NativeFragment serialize_native_seeded_generator_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
NativeFragment serialize_native_local_pipeline_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan);
NativeFragment serialize_native_topn_fragment(duckdb::Connection &connection, NativeLogicalPlan &plan, NativeTopNRole role);

NativeFragment serialize_native_offset_fragment(duckdb::Connection &, NativeLogicalPlan &, const NativeOffsetContract &);

struct NativeFragmentInput {
    NativeFragmentSource source;
    // Explicit caller-owned input query, in the declared source column order.
    // A caller can supply an upstream fragment's result without SQL reconstruction.
    duckdb::unique_ptr<duckdb::QueryNode> query;
    // Compiler-only owned input composition; never a runtime callback or wire handle.
    std::shared_ptr<NativeLogicalPlan> logical;
};
// Rebind an already owned tree without decoding old source registrations in
// the receiving connection. Input.source identifies the old proxy exactly;
// input.query binds the new connection's replacement (including local ports).
// Preserves output names/types; failure may consume the owned tree.
void rebind_native_fragment_inputs(duckdb::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentInput> &inputs);
// Each used port must have exactly one binding; repeated references retain bag multiplicity.
// The receiving database must register the expected proxy definitions before deserialization.
duckdb::unique_ptr<duckdb::LogicalOperator> restore_native_fragment(duckdb::Connection &connection,
    const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs);
} // namespace cspark
