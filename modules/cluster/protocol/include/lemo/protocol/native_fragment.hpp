#pragma once
#include "lemo/protocol/metrics.hpp"
#include "lemo/common/schema.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include "lemo/common/wire_size.hpp"
#include <cstdint>
#include <string>
#include <optional>
#include <vector>
#include <algorithm>

namespace lemo {

// Local validation dispatch identifiers, never a wire version or Worker capability.
inline constexpr uint32_t ordered_inner_join_lineage_validation_class = 110;
inline constexpr uint32_t ordered_mark_join_validation_class = 113;
inline constexpr uint32_t outer_skew_join_task_validation_class = 115;
inline constexpr uint32_t ordered_inner_skew_join_task_validation_class = 116;
constexpr bool is_terminal_skew_join_validation_class(uint32_t value) {
    return value == outer_skew_join_task_validation_class || value == ordered_inner_skew_join_task_validation_class;
}
inline constexpr uint32_t ordered_outer_join_lineage_validation_class = 117;
inline constexpr uint32_t ordered_join_wide_payload_validation_class = 122;
inline constexpr uint32_t replicate_rows_wide_multiplier_validation_class = 123;
inline constexpr uint32_t composite_broadcast_lineage_validation_class = 124;

inline constexpr uint32_t ordered_inner_join_lineage_format = 99;
inline constexpr uint32_t ordered_mark_join_format = 102;
inline constexpr uint32_t left_outer_skew_join_format = 103;
inline constexpr uint32_t right_outer_skew_join_format = 104;
inline constexpr uint32_t ordered_inner_skew_join_format = 105;
constexpr bool is_outer_skew_join_format(uint32_t format) {
    return format == left_outer_skew_join_format || format == right_outer_skew_join_format;
}
constexpr bool is_terminal_skew_join_format(uint32_t format) {
    return is_outer_skew_join_format(format) || format == ordered_inner_skew_join_format;
}
constexpr bool is_hash_partition_pair_format(uint32_t format) {
    return format == 27 || is_terminal_skew_join_format(format);
}
inline constexpr uint32_t ordered_left_join_lineage_format = 106;
inline constexpr uint32_t ordered_right_join_lineage_format = 107;
constexpr bool has_ordered_join_lineage(uint32_t format) {
    return format == ordered_inner_join_lineage_format ||
        format == ordered_left_join_lineage_format || format == ordered_right_join_lineage_format;
}
constexpr bool is_ordered_join_format(uint32_t format) {
    return has_ordered_join_lineage(format) || format == ordered_mark_join_format ||
        format == ordered_inner_skew_join_format || format == 65 || format == 72 || format == 76 || format == 77 || format == 92 || format == 93;
}
constexpr bool ordered_join_wide_payload_format(uint32_t format) {
    return format == 65 || format == 92 || format == 93 ||
        format == ordered_inner_join_lineage_format || format == ordered_right_join_lineage_format;
}
// Range actions retain a bounded child computation recipe and optional bounds.
constexpr uint64_t native_fragment_payload_limit(uint32_t format) {
    return ((format == 85 || format == 87 || format == 91) ? 5u : (format == 84 || format == 86 || format == 88 || format == 90) ? 3u : format == 52 ? 2u : 1u) * 1024u * 1024u;
}

// Scope 9 is retired and must never be reused.
enum class NativePartitionScope { Single, RowLocal, HashJoin, HashAggregate, PartialAggregate, HashJoinAggregate, HashDistinct, HashWindow, BroadcastJoin = 8, RangeRoute = 10, RangeSort, PartitionedNestedLoopJoin, MapPipeline, UnionLocal, GroupedUnionLocal, PartialWindow, HashSet, RangePartialBounds, PartialGroups };
struct NativeHashKey {
    uint32_t port = 0, field = 0;
};
inline bool operator==(const NativeHashKey &a, const NativeHashKey &b) {
    return a.port == b.port && a.field == b.field;
}
struct NativeOutputLineage {
    uint32_t output = 0;
    NativeHashKey source;
};
inline bool operator==(const NativeOutputLineage &a, const NativeOutputLineage &b) {
    return a.output == b.output && a.source == b.source;
}
struct NativeBroadcastJoin {
    uint32_t build_port = 0, probe_port = 0;
};
inline bool operator==(const NativeBroadcastJoin &a,const NativeBroadcastJoin &b) {
    return a.build_port==b.build_port && a.probe_port==b.probe_port;
}
struct NativePartitionContract {
    NativePartitionScope scope = NativePartitionScope::Single;
    std::vector<NativeHashKey> keys;
    std::optional<NativeBroadcastJoin> broadcast = {};
    // A narrow Map tree has one partition-local probe and complete build inputs.
    uint32_t probe_port = 0;
    std::vector<uint32_t> build_ports;
};
inline bool operator==(const NativePartitionContract &a, const NativePartitionContract &b) {
    return a.scope == b.scope && a.keys == b.keys && a.broadcast == b.broadcast &&
        a.probe_port == b.probe_port && a.build_ports == b.build_ports;
}
inline bool native_build_port(const NativePartitionContract &contract, uint32_t port) {
    if (contract.scope == NativePartitionScope::MapPipeline)
        return std::find(contract.build_ports.begin(), contract.build_ports.end(), port) != contract.build_ports.end();
    return contract.broadcast && contract.broadcast->build_port == port;
}
inline bool native_probe_port(const NativePartitionContract &contract, uint32_t port) {
    return contract.scope == NativePartitionScope::MapPipeline ? contract.probe_port == port :
        contract.broadcast && contract.broadcast->probe_port == port;
}
enum class NativeTopNRole { Local, Global };
struct NativeTopNKey {
    uint32_t column_index = 0;
    bool descending = false, nulls_first = false;
};
inline bool operator==(const NativeTopNKey &a,const NativeTopNKey &b) {
    return a.column_index==b.column_index && a.descending==b.descending && a.nulls_first==b.nulls_first;
}
struct NativeTopNContract {
    NativeTopNRole role = NativeTopNRole::Local;
    uint64_t limit = 0, offset = 0;
    std::vector<NativeTopNKey> keys;
};
inline bool operator==(const NativeTopNContract &a,const NativeTopNContract &b) {
    return a.role==b.role && a.limit==b.limit && a.offset==b.offset && a.keys==b.keys;
}
enum class NativeRangeRole { Route, Sort, Bounds, PartialBounds, FinalBounds, LocalBounds=PartialBounds, MergedBounds=FinalBounds };
struct NativeRangeContract {
    NativeRangeRole role = NativeRangeRole::Route;
    uint32_t buckets = 1, data_port = 0, bounds_port = 0, bucket_column = 0;
    // Column positions (0-based), not public schema field IDs. Route keys refer
    // to data input; bucket_column is produced only by the Shuffle writer.
    // Route native output is data + low/high, or sampled key + boundary STRUCT; storage is data + bucket. Sort uses data input.
    std::vector<NativeTopNKey> keys;
    std::string key_type_identity; // Proven decoded comparison domain of the routing prefix.
    std::vector<NativeTopNKey> output_keys; // Actual retained output positions, proved through projections.
    bool sampled = false; // Native bounded priority sample and weighted order-key boundaries.
};
inline bool operator==(const NativeRangeContract &a,const NativeRangeContract &b) {
    return a.role==b.role && a.buckets==b.buckets && a.data_port==b.data_port &&
        a.bounds_port==b.bounds_port && a.bucket_column==b.bucket_column && a.keys==b.keys && a.key_type_identity==b.key_type_identity && a.output_keys==b.output_keys && a.sampled==b.sampled;
}
enum class NativeOffsetRole { Count, Prefix, Apply };
struct NativeOffsetContract {
    NativeOffsetRole role = NativeOffsetRole::Count;
    uint64_t offset = 0;
    uint32_t data_port = 0, metadata_port = 0;
    std::vector<NativeTopNKey> keys;
    std::vector<std::string> key_types;
};
inline bool operator==(const NativeOffsetContract &a, const NativeOffsetContract &b) {
    return a.role == b.role && a.offset == b.offset && a.data_port == b.data_port &&
        a.metadata_port == b.metadata_port && a.keys == b.keys && a.key_types == b.key_types;
}
enum class NativeRankRole { Local, Count, Prefix, Apply };
enum class NativeRankKind { RowNumber, Rank, DenseRank, PercentRank, CumeDist, Ntile };
struct NativeRankFunction {
    NativeRankKind kind = NativeRankKind::RowNumber;
    uint64_t tiles = 0;
};
inline bool operator==(const NativeRankFunction &a,const NativeRankFunction &b) {
    return a.kind==b.kind && a.tiles==b.tiles;
}
struct NativeRankContract {
    NativeRankRole role = NativeRankRole::Local;
    uint32_t data_port = 0, metadata_port = 0, data_columns = 0;
    std::vector<NativeTopNKey> keys;
    std::vector<std::string> key_types;
    std::vector<NativeRankFunction> functions;
};
inline bool operator==(const NativeRankContract &a,const NativeRankContract &b) {
    return a.role==b.role && a.data_port==b.data_port && a.metadata_port==b.metadata_port &&
        a.data_columns==b.data_columns && a.keys==b.keys && a.key_types==b.key_types && a.functions==b.functions;
}
struct NativeRangeInputContract {
    int64_t start = 0, end = 0, step = 1;
    uint32_t partitions = 1;
};
inline bool operator==(const NativeRangeInputContract &a, const NativeRangeInputContract &b) {
    return a.start==b.start && a.end==b.end && a.step==b.step && a.partitions==b.partitions;
}
inline constexpr const char *native_fragment_build_id = native_engine_build_id;
struct NativeTaskSource {
    uint32_t port = 0;
    std::string identity;
    StorageSchema schema;
};
// Values only: no DuckDB objects or execution locations in the native computation contract.
struct NativeTaskFragment {
    uint32_t format_version = 1;
    std::string engine_version;
    std::string build_id;
    std::string payload;
    std::vector<NativeTaskSource> sources;
    StorageSchema output_schema;
    NativePartitionContract partitioning = {};
    bool state_codec = false;
    std::optional<NativeTopNContract> topn;
    bool composition = false; // Format 6/7: UNION/DISTINCT graph capability.
    bool window = false; // Format 8/9: native window graph capability.
    bool window_frames = false; // Format 9: peer frames, exclusion or fractional ranking.
    bool any_join = false; // Complete-domain LogicalAnyJoin capability.
    bool set_operations = false; // Native INTERSECT/EXCEPT graph capability.
    bool window_values = false; // Format 12: value/navigation functions, FILTER or extended aggregate windows.
    bool subqueries = false; // Format 15: closed native subquery domain.
    bool values = false; // Format 14: internal LogicalExpressionGet.
    bool window_ranges = false; // Format 13: typed RANGE offsets.
    bool generators = false; // Format 16: streaming builtin integer series.
    bool partition_pairs = false; // Hash-bucket Join pairs, or format53 global INNER/CROSS partition pairs.
    bool join_keys = false; // Format17: ordinary Join qualification. Format18 is retired.
    std::optional<NativeRangeContract> range = {}; // Format19, strict min/max range proof, terminal or intermediate.
    std::vector<NativeOutputLineage> output_lineage; // Explicit proof formats; format66 is local Sort lineage with a state flag.
    std::optional<NativeOffsetContract> offset;
    std::optional<NativeRankContract> rank;
    uint32_t collection_partitions = 0; // Format68: Spark parallel collection domain.
    std::optional<NativeRangeInputContract> range_input; // Format69: Spark Range RDD definition.
    std::vector<NativeMetricsMarker> metrics;
};
// Exact owned-value equality; this does not establish protocol validity.
inline bool same_native_task_fragment(const NativeTaskFragment &a, const NativeTaskFragment &b) {
    bool sources_equal = a.sources.size() == b.sources.size();
    for (size_t i = 0; sources_equal && i < a.sources.size(); ++i)
        sources_equal = a.sources[i].port == b.sources[i].port &&
            a.sources[i].identity == b.sources[i].identity && a.sources[i].schema == b.sources[i].schema;
    // Equality of owned values is not a second validation/serialization pass.
    return a.format_version == b.format_version && a.collection_partitions == b.collection_partitions && a.range_input == b.range_input && a.engine_version == b.engine_version &&
        a.build_id == b.build_id && a.payload == b.payload && sources_equal &&
        a.output_schema == b.output_schema && a.metrics == b.metrics && a.partitioning == b.partitioning &&
        a.state_codec == b.state_codec && a.topn == b.topn && a.composition == b.composition &&
        a.window == b.window && a.window_frames == b.window_frames && a.any_join == b.any_join &&
        a.set_operations == b.set_operations && a.window_values == b.window_values &&
        a.subqueries == b.subqueries && a.values == b.values && a.window_ranges == b.window_ranges &&
        a.generators == b.generators && a.partition_pairs == b.partition_pairs &&
        a.join_keys == b.join_keys && a.range == b.range && a.offset == b.offset && a.rank == b.rank && a.output_lineage == b.output_lineage;
}
// A Stage executes this whole graph as one native plan. Internal edges carry
// values, not file coordinates; constituent contracts remain independently
// checkable at the master and Worker. Node references are 1-based/topological.
struct NativeExecutionRegionInput {
    uint32_t port = 0, node = 0, external = 0;
    std::optional<uint32_t> read_group;
    // V4: ordered native parent occurrences concatenated at this one port.
    std::vector<uint32_t> nodes;
};
struct NativeExecutionRegionNode {
    uint32_t identity = 0; // Compile-time computation identity, never a runtime Stage.
    NativeTaskFragment fragment;
    std::vector<NativeExecutionRegionInput> inputs;
    bool shared = false; // One native CTE producer; never copy its evaluation.
    // The original source recipe partition, independent of the enclosing TaskContext.
    std::optional<uint32_t> partition_id;
    uint32_t computation_identity = 0; // Original recipe domain for coverage proofs.
};
struct NativeRegionOutput {
    uint32_t port = 0, node = 0;
};
struct NativeTaskRegion {
    std::vector<NativeExecutionRegionNode> nodes;
    std::vector<NativeRegionOutput> outputs; // Nonempty explicit output mapping.
    uint32_t version = 3;
};
bool is_native_region(const NativeTaskFragment &);
NativeTaskRegion decode_native_region(const NativeTaskFragment &);
NativeTaskFragment native_output_fragment(const NativeTaskFragment &, uint32_t port);
uint32_t native_task_validation_class(const NativeTaskFragment &fragment);
void validate_native_task_fragment(const NativeTaskFragment &fragment);
std::string encode_native_task_fragment(const NativeTaskFragment &fragment);
// Size inspection only; caller must validate before using it as admission evidence.
WireSize native_task_fragment_wire_size(const NativeTaskFragment &fragment);
NativeTaskFragment decode_native_task_fragment(const std::string &text);
// Construction-time RangePartitioner actions. The child is the original
// checked per-partition computation (source-free or one fixed external source); sampling never introduces a
// Task I/O boundary or a row/value transport codec.
// User Bernoulli sampling, distinct from Range partitioner sketch actions.
struct NativeSampleSpec { double fraction = 0; int64_t seed = 0; uint32_t partitions = 0; };
struct NativeSampleProgram { NativeSampleSpec sample; NativeTaskFragment input; };
bool is_native_sample(const NativeTaskFragment &);
NativeSampleProgram decode_native_sample(const NativeTaskFragment &);
NativeTaskFragment make_native_sample(const NativeTaskFragment &, const NativeSampleSpec &);
struct NativeRangeSampleSpec {
    bool resample = false;
    uint32_t partitions = 1, sample_size = 0;
    int64_t seed = 0;
    double fraction = 0;
    std::vector<NativeTopNKey> keys;
};
struct NativeRangeSampleProgram {
    NativeRangeSampleSpec sample;
    NativeTaskFragment input;
};
bool is_native_range_sample(const NativeTaskFragment &);
bool is_native_range_external(const NativeTaskFragment &);
bool is_native_range_general(const NativeTaskFragment &);
NativeRangeSampleProgram decode_native_range_sample(const NativeTaskFragment &);
NativeTaskFragment make_native_range_sample(const NativeTaskFragment &, const NativeRangeSampleSpec &, bool general = false);
struct NativeRangeMapSpec {
    uint32_t input_partitions = 1, buckets = 1;
    std::vector<NativeTopNKey> keys;
    std::vector<std::string> bounds;
};
struct NativeTailProgram { uint64_t limit = 0; bool final = false; NativeTaskFragment input; };
bool is_native_tail(const NativeTaskFragment &);
bool native_fragment_requires_input_order(const NativeTaskFragment &);
NativeTailProgram decode_native_tail(const NativeTaskFragment &);
NativeTaskFragment make_native_tail(const NativeTaskFragment &, uint64_t limit, bool final);
struct NativeRangeMapProgram { NativeRangeMapSpec map; NativeTaskFragment input; };
bool is_native_range_map(const NativeTaskFragment &);
NativeRangeMapProgram decode_native_range_map(const NativeTaskFragment &);
NativeTaskFragment make_native_range_map(const NativeTaskFragment &, const NativeRangeMapSpec &, bool general = false);
} // namespace lemo
