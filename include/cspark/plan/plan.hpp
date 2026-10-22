#pragma once

#include "cspark/runtime/task.hpp"
#include "cspark/common/schema.hpp"
#include <optional>

namespace cspark {

// None preserves legacy plans; other values retain the dataset-to-stage mapping.
enum class DatasetInputKind { None, Source, Narrow, HashExchange, Gather };
const char *dataset_input_name(DatasetInputKind kind);

enum class PartitionRule { UserIdModuloNullZero, DuckDBHash, FileRoundRobin };

struct ProducerPartition {
    uint32_t stage_id = 0;
    uint32_t task_id = 0;
    uint32_t partition = 0;
};
struct PlanInput {
    // Exactly one source: coordinator-local file or selected producer partition.
    std::filesystem::path file;
    std::optional<ProducerPartition> producer;
    std::string uri = {};
    bool empty = false;
};
struct PlanTask {
    uint32_t id = 0;
    std::vector<PlanInput> inputs;
    uint32_t output_partition = 0;
    uint32_t left_input_count = 0;
};
struct PlanStage {
    uint32_t id = 0;
    TaskOperation operation = TaskOperation::PartialSum;
    Schema input_schema = raw_schema();
    Schema output_schema = partial_sum_schema();
    std::string local_sql;
    std::vector<PlanTask> tasks;
    std::string partition_key = {};
    Schema right_input_schema = {};
    // Explicit block references may span multiple physical buckets per task.
    // Only unary ScanProject supports this; input coverage is checked globally.
    bool explicit_read_sets = false;
    DatasetInputKind dataset_input = DatasetInputKind::None;
};
struct SourceSnapshot {
    std::string table_id;
    int64_t catalog_revision = 0;
    std::string metadata_uri;
    int64_t snapshot_id = 0;
};
struct ExecutionPlan {
    std::vector<SourceSnapshot> snapshots;
    std::string strategy_reason;
    uint32_t partition_count = 2;
    PartitionRule partition_rule = PartitionRule::UserIdModuloNullZero;
    std::vector<PlanStage> stages;
    uint32_t result_stage = 0;
    // Final projection over the collected result view named input.
    std::string result_sql = "SELECT * FROM input";
};

// Validates the whole graph before dispatch; returns stage IDs in topological order.
std::vector<uint32_t> validate_plan(const ExecutionPlan &plan);
std::string describe_plan(const ExecutionPlan &plan);
// Versioned recovery format, bound to the original query. Decoding validates the whole graph.
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id);
ExecutionPlan decode_plan(const std::string &text, const std::string &expected_query_id);
// Trusted, exclusively owned directories; immutable publication, no replacement.
void save_plan(const std::filesystem::path &path, const ExecutionPlan &plan, const std::string &query_id);
ExecutionPlan load_plan(const std::filesystem::path &path, const std::string &expected_query_id);
ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions = 2);
ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs,
                             uint32_t partitions = 2, const std::string &map_sql = {});
ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
                              const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);

} // namespace cspark
