#pragma once

#include "lemo/common/schema.hpp"
#include "lemo/protocol/native_fragment.hpp"
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>
#include <optional>
#include <memory>
#include <utility>

namespace lemo {

// Task envelope schema generation; independent of computation kind and options.
inline constexpr uint32_t current_task_protocol = 3;

struct TaskIdentity {
    std::string query_id;
    uint32_t stage_id = 0;
    uint32_t task_id = 0;
    uint32_t attempt_id = 0;
};

bool operator==(const TaskIdentity &left, const TaskIdentity &right);
std::string task_name(const TaskIdentity &identity);


struct ParquetReadRange {
    uint64_t begin = 0, end = 0; // Half-open file row numbers; row-group aligned.
};
inline bool operator==(const ParquetReadRange &a, const ParquetReadRange &b) {
    return a.begin == b.begin && a.end == b.end;
}
struct TaskInput {
    std::filesystem::path path;
    uint64_t bytes = 0;
    std::string uri = {}; // Exact immutable S3/HDFS/shared-local file; path empty and bytes zero.
    bool empty = false;
    std::optional<ParquetReadRange> range = {};
    StorageSchema parquet_read_schema = {}; // Empty retains strict physical matching.
};
struct TaskInputPort {
    uint32_t port = 0;
    std::vector<uint32_t> inputs;
};
enum class OutputLayout { Single, Hash, Range, RoundRobin };
inline bool partitioned_output(OutputLayout layout) { return layout==OutputLayout::Hash || layout==OutputLayout::Range || layout==OutputLayout::RoundRobin; }
// Scalar types whose native binary ordering can distinguish different output
// values. Floating point and encoded containers need a separate tie contract.
inline bool round_robin_field(const StorageField &field) {
    return field.type.kind == StorageTypeId::Boolean || field.type.kind == StorageTypeId::TinyInt ||
        field.type.kind == StorageTypeId::SmallInt || field.type.kind == StorageTypeId::Integer ||
        field.type.kind == StorageTypeId::BigInt || field.type.kind == StorageTypeId::Varchar;
}
struct TaskOutputPort {
    uint32_t port = 0;
    OutputLayout layout = OutputLayout::Single;
    uint32_t buckets = 1;
    uint32_t partition = 0;
    std::vector<uint32_t> key_fields = {};
    TaskOutputPort() = default;
    TaskOutputPort(uint32_t port, OutputLayout layout, uint32_t buckets, uint32_t partition, uint32_t key,
        std::vector<uint32_t> keys = {}) : port(port), layout(layout), buckets(buckets), partition(partition),
        key_fields(keys.empty() && key ? std::vector<uint32_t>{key} : std::move(keys)) {}
    uint32_t single_key() const { return key_fields.size()==1 ? key_fields.front() : 0; }
    const std::vector<uint32_t> &hash_fields() const { return key_fields; }
};

// Output intent is independent of computation. Absence means ordinary data,
// used by an Exchange or by the plan's explicitly selected query result port.
struct IcebergWritePartitionField {
    uint32_t source_id = 0;
    uint32_t field_id = 0;
    std::string name;
    std::string transform;

    bool operator==(const IcebergWritePartitionField &other) const {
        return source_id == other.source_id && field_id == other.field_id &&
            name == other.name && transform == other.transform;
    }
};
struct IcebergWritePartitionSpec {
    uint32_t spec_id = 0;
    uint32_t source_id = 0;
    uint32_t field_id = 0;
    std::string name;
    std::string transform;

    std::vector<IcebergWritePartitionField> additional_fields{};

    bool operator==(const IcebergWritePartitionSpec &other) const {
        return spec_id == other.spec_id && source_id == other.source_id &&
            field_id == other.field_id && name == other.name && transform == other.transform &&
            additional_fields == other.additional_fields;
    }
};
struct TableOutput {
    uint32_t port = 0;
    LogicalSchema schema;
    std::string destination; // Managed operation directory; empty only for legacy output.
    uint32_t identity_partition_source = 0;
    std::string upload_registry;
    bool count_matched_rows = false;
    std::optional<IcebergWritePartitionSpec> partition_spec;
    StorageSchema storage_schema = {}; // Explicit versioned table storage adaptation.
    bool preserve_input_file = false;

    uint32_t partition_source() const {
        return partition_spec ? partition_spec->source_id : identity_partition_source;
    }
};
// Immutable Stage computation version. Only the checked factory can create a
// base; Task-local inputs, output layout and Attempt identity remain separate.
struct TaskMetricExpectation {
    int64_t accumulator = 0;
    std::string definition;
    bool empty_state = false;
};
class TaskComputationBase {
public:
    const NativeTaskFragment &fragment() const { return fragment_; }
    const std::string &encoded_fragment() const { return encoded_fragment_; }
    const std::vector<TaskMetricsBinding> &metrics() const { return metrics_; }
    const std::vector<TaskMetricExpectation> &metric_expectations() const { return metric_expectations_; }
    uint32_t validation_class() const { return validation_class_; }
    const std::shared_ptr<const NativeTaskRegion> &region() const { return region_; }
    const std::vector<std::shared_ptr<const TaskComputationBase>> &children() const { return children_; }
    const std::optional<NativeSampleSpec> &sample() const { return sample_; }
    const std::optional<NativeRangeSampleSpec> &range_sample() const { return range_sample_; }
    const std::optional<NativeRangeMapSpec> &range_map() const { return range_map_; }
private:
    TaskComputationBase(const TaskComputationBase &) = delete;
    TaskComputationBase &operator=(const TaskComputationBase &) = delete;
    TaskComputationBase(NativeTaskFragment fragment, std::string encoded, uint32_t validation_class, std::shared_ptr<const NativeTaskRegion> region,
        std::vector<std::shared_ptr<const TaskComputationBase>> children = {},
        std::optional<NativeRangeSampleSpec> sample = {}, std::optional<NativeRangeMapSpec> map = {},
        std::vector<TaskMetricsBinding> metrics = {}, std::vector<TaskMetricExpectation> expectations = {},
        std::optional<NativeSampleSpec> bernoulli = {})
        : fragment_(std::move(fragment)), encoded_fragment_(std::move(encoded)), validation_class_(validation_class), region_(std::move(region)),
          children_(std::move(children)),range_sample_(std::move(sample)),range_map_(std::move(map)),
          metrics_(std::move(metrics)),metric_expectations_(std::move(expectations)), sample_(bernoulli) {}
    NativeTaskFragment fragment_;
    std::string encoded_fragment_;
    uint32_t validation_class_;
    std::shared_ptr<const NativeTaskRegion> region_;
    std::vector<std::shared_ptr<const TaskComputationBase>> children_;
    std::optional<NativeRangeSampleSpec> range_sample_;
    std::optional<NativeRangeMapSpec> range_map_;
    std::vector<TaskMetricsBinding> metrics_;
    std::vector<TaskMetricExpectation> metric_expectations_;
    std::optional<NativeSampleSpec> sample_;
    static std::shared_ptr<const TaskComputationBase> wrap(NativeTaskFragment,
        const std::shared_ptr<const TaskComputationBase> &, std::optional<NativeRangeSampleSpec> = {},
        std::optional<NativeRangeMapSpec> = {}, std::optional<NativeSampleSpec> = {});
    friend std::shared_ptr<const TaskComputationBase> make_native_tail_base(
        const std::shared_ptr<const TaskComputationBase> &, uint64_t, bool);
    friend std::shared_ptr<const TaskComputationBase> make_native_range_sample_base(
        const std::shared_ptr<const TaskComputationBase> &, const NativeRangeSampleSpec &, bool);
    friend std::shared_ptr<const TaskComputationBase> make_native_sample_base(
        const std::shared_ptr<const TaskComputationBase> &, const NativeSampleSpec &);
    friend std::shared_ptr<const TaskComputationBase> make_task_computation_base(const NativeTaskFragment &);
    friend std::shared_ptr<const TaskComputationBase> make_native_range_map_base(
        const std::shared_ptr<const TaskComputationBase> &, const NativeRangeMapSpec &, bool);
    friend std::shared_ptr<const TaskComputationBase> make_native_region_base(NativeTaskRegion,
        std::vector<NativeTaskSource>, std::vector<std::shared_ptr<const TaskComputationBase>>);
};
std::shared_ptr<const TaskComputationBase> make_task_computation_base(const NativeTaskFragment &fragment);
std::shared_ptr<const TaskComputationBase> make_native_sample_base(
    const std::shared_ptr<const TaskComputationBase> &child, const NativeSampleSpec &sample);
std::shared_ptr<const TaskComputationBase> make_native_tail_base(
    const std::shared_ptr<const TaskComputationBase> &child, uint64_t limit, bool final);
std::shared_ptr<const TaskComputationBase> make_native_range_sample_base(
    const std::shared_ptr<const TaskComputationBase> &child, const NativeRangeSampleSpec &sample, bool general);
std::shared_ptr<const TaskComputationBase> make_native_range_map_base(
    const std::shared_ptr<const TaskComputationBase> &child, const NativeRangeMapSpec &map, bool general);
std::shared_ptr<const TaskComputationBase> make_native_region_base(NativeTaskRegion,
    std::vector<NativeTaskSource>, std::vector<std::shared_ptr<const TaskComputationBase>> = {});
struct TaskSpec {
    TaskIdentity identity;
    std::vector<TaskInput> inputs;
    std::filesystem::path output_directory;
    std::vector<TaskInputPort> input_ports = {};
    std::vector<TaskOutputPort> output_ports = {};
    std::optional<TableOutput> table_output = {};
    std::optional<NativeTaskFragment> native_fragment = {};
    std::shared_ptr<const TaskComputationBase> computation_base = {};
    bool sparse_shuffle = false; // Explicit empty Shuffle blocks and mixed empty inputs.
    std::optional<uint32_t> result_port = {}; // Explicit query-result intent; never inferred from layout.
    std::optional<uint32_t> collection_partition = {}; // actual parallel collection Partition index.
    std::optional<uint32_t> range_partition = {}; // actual Range RDD Partition index.
    std::optional<uint32_t> input_partition = {}; // actual input RDD Partition for a mapPartitions computation.
};
// Exactly one of a standalone fragment and an immutable base may be present.
const NativeTaskFragment *task_native_fragment(const TaskSpec &spec);
TaskSpec make_task_spec_snapshot(const TaskSpec &spec);

enum class ShuffleFormat { Parquet, DuckDB };

struct OutputFile {
    uint32_t partition = 0;
    std::filesystem::path path;
    uint64_t rows = 0;
    uint64_t bytes = 0;
    uint32_t port = 0;
    std::string uri, sha256; // Closed immutable table candidate; never a filesystem::path URI.
    // A packed Shuffle payload contains complete Parquet files in this order.
    // Empty retains the ordinary single-file representation.
    std::vector<uint64_t> parquet_parts;
    ShuffleFormat format = ShuffleFormat::Parquet;
    std::optional<uint64_t> matched_rows;
};

void validate_parquet_parts(const std::vector<uint64_t> &parts, uint64_t bytes);

struct TaskMetricStateFile {
    int64_t accumulator = 0;
    std::string definition;
    bool zero = true;
    std::filesystem::path path;
    uint64_t bytes = 0;
    std::string sha256;
};
struct ResultManifest {
    TaskIdentity identity;
    std::vector<OutputFile> outputs;
    bool table_output = false;
    std::vector<TaskMetricStateFile> metrics;
};
inline bool is_table_output(const TaskSpec &task) {
    return task.table_output.has_value();
}
inline bool is_table_output(const ResultManifest &result) {
    return result.table_output;
}
// Layout validation is shared by local acceptance, network mirroring and recovery.
// Untrusted TaskSpec entry: validate the binding and then its result.
void validate_result_layout(const TaskSpec &spec, const ResultManifest &manifest);
// Result-only boundary for already validated immutable request/plan bindings.
// Never use this to admit a TaskSpec or authorize computation.
void validate_result_receipt(const TaskSpec &spec, const ResultManifest &manifest);
bool task_has_metrics(const TaskSpec &spec);
std::string table_candidate_uri(const TableOutput &, const TaskIdentity &, uint32_t file_index = 0);
std::string output_suffix(uint32_t port, uint32_t partition);
std::string output_file_name(uint32_t port, uint32_t partition);

// Versioned, named-field text protocol. Strings use std::quoted; readers reject
// unsupported versions, missing fields and trailing data. This is a trusted local protocol.
uint32_t required_task_protocol(const TaskSpec &spec);
// Internal execution requires matching Task schema generations; no mixed-version negotiation.
bool task_protocol_compatible(const TaskSpec &spec, uint32_t advertised_protocol);
std::string encode_task_spec(const TaskSpec &spec);
TaskSpec decode_task_spec(const std::string &text);
std::string encode_result_manifest(const ResultManifest &manifest);
ResultManifest decode_result_manifest(const std::string &text);

void write_task_spec(const std::filesystem::path &path, const TaskSpec &spec);
void validate_task_spec(const TaskSpec &spec);
// A bounded, call-local validator. Only an exactly matching owned fragment can
// reuse a prior successful check; every Task binding/layout is always checked.
class TaskSpecValidator {
public:
    void validate(const TaskSpec &spec);
private:
    std::optional<NativeTaskFragment> fragment_;
};
void write_result_manifest(const std::filesystem::path &path, const ResultManifest &manifest);
ResultManifest read_result_manifest(const std::filesystem::path &path);

// Match the exact dispatched attempt and require complete, uniquely partitioned files.
bool empty_shuffle_output(const TaskSpec &spec,const OutputFile &output);
ResultManifest accept_result(const TaskSpec &spec);

} // namespace lemo
