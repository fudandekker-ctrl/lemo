#pragma once

#include "cspark/common/schema.hpp"
#include "cspark/protocol/local_plan.hpp"
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>
#include <optional>

namespace cspark {

struct TaskIdentity {
    std::string query_id;
    uint32_t stage_id = 0;
    uint32_t task_id = 0;
    uint32_t attempt_id = 0;
};

bool operator==(const TaskIdentity &left, const TaskIdentity &right);
std::string task_name(const TaskIdentity &identity);

enum class TaskOperation { PartialSum, FinalSum, PartitionRows, InnerJoin, ScanProject, HashProject, JoinProject, WriteTable, BroadcastRows, LocalPlan };

bool partitions_output(TaskOperation operation);
bool explicit_schema(TaskOperation operation);
bool joins_inputs(TaskOperation operation);

struct ParquetReadRange {
    uint64_t begin = 0, end = 0; // Half-open file row numbers; row-group aligned.
};
inline bool operator==(const ParquetReadRange &a, const ParquetReadRange &b) {
    return a.begin == b.begin && a.end == b.end;
}
struct TaskInput {
    std::filesystem::path path;
    uint64_t bytes = 0;
    std::string uri = {}; // Exact immutable S3/HDFS file; path empty and bytes zero.
    bool empty = false;
    std::optional<ParquetReadRange> range = {};
};
struct TaskInputPort {
    uint32_t port = 0;
    std::vector<uint32_t> inputs;
};
enum class OutputLayout { Single, Hash };
struct TaskOutputPort {
    uint32_t port = 0;
    OutputLayout layout = OutputLayout::Single;
    uint32_t buckets = 1;
    uint32_t partition = 0;
    uint32_t key_field = 0;
};

struct TaskSpec {
    TaskIdentity identity;
    TaskOperation operation = TaskOperation::PartialSum;
    std::vector<TaskInput> inputs;
    // Executes against input, or left_input/right_input for InnerJoin; schemas are checked.
    std::string local_sql;
    std::filesystem::path output_directory;
    // PartialSum/PartitionRows: normalized user_id modulo partition_count, NULL -> 0.
    uint32_t partition_count = 2;
    // FinalSum/InnerJoin emit one output for this downstream partition.
    uint32_t output_partition = 0;
    // InnerJoin: first left_input_count files form left_input, the rest right_input.
    uint32_t left_input_count = 0;
    // Explicit contracts for ScanProject/HashProject; empty for legacy operations.
    Schema input_schema;
    Schema output_schema;
    std::string partition_key;
    Schema right_input_schema;
    std::optional<LocalPlan> local_plan = {};
    std::vector<TaskInputPort> input_ports = {};
    std::vector<TaskOutputPort> output_ports = {};
};

struct OutputFile {
    uint32_t partition = 0;
    std::filesystem::path path;
    uint64_t rows = 0;
    uint64_t bytes = 0;
    uint32_t port = 0;
};

struct ResultManifest {
    TaskIdentity identity;
    TaskOperation operation = TaskOperation::PartialSum;
    std::vector<OutputFile> outputs;
};
// Layout validation is shared by local acceptance, network mirroring and recovery.
void validate_result_layout(const TaskSpec &spec, const ResultManifest &manifest);
std::string output_suffix(TaskOperation operation, uint32_t port, uint32_t partition);
std::string output_file_name(TaskOperation operation, uint32_t port, uint32_t partition);

// Versioned, named-field text protocol. Strings use std::quoted; readers reject
// unsupported versions, missing fields and trailing data. This is a trusted local protocol.
std::string encode_task_spec(const TaskSpec &spec);
TaskSpec decode_task_spec(const std::string &text);
std::string encode_result_manifest(const ResultManifest &manifest);
ResultManifest decode_result_manifest(const std::string &text);

void write_task_spec(const std::filesystem::path &path, const TaskSpec &spec);
void validate_task_spec(const TaskSpec &spec);
TaskSpec read_task_spec(const std::filesystem::path &path);
void write_result_manifest(const std::filesystem::path &path, const ResultManifest &manifest);
ResultManifest read_result_manifest(const std::filesystem::path &path);

// Restore only a completed execute_table handoff; verify the expected schema,
// selected identities, confined paths and data fingerprints. No directory scan.
// Requires trusted stable directories; does not itself authorize table commit.
std::vector<ResultManifest> read_table_outputs(const std::filesystem::path &directory,
    const Schema &expected_schema);

// Match the exact dispatched attempt and require complete, uniquely partitioned files.
ResultManifest accept_result(const TaskSpec &spec);
// Select one partition from each accepted producer, never by scanning directories.
std::vector<TaskInput> select_partition(const std::vector<ResultManifest> &selected, uint32_t partition);

} // namespace cspark
