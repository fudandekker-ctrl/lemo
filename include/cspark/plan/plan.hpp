#pragma once

#include "cspark/protocol/task.hpp"
#include "cspark/common/schema.hpp"
#include "cspark/common/source_snapshot.hpp"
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
    uint32_t port = 0;
};
struct PlanInput {
    // Exactly one source: coordinator-local file or selected producer partition.
    std::filesystem::path file;
    std::optional<ProducerPartition> producer;
    std::string uri = {};
    bool empty = false;
    std::optional<ParquetReadRange> range = {};
};
enum class PartitionReadKind { Source, Narrow, Shuffle, Broadcast, Gather, SkewProbe, SkewBuild, SkewPairLeft, SkewPairRight };
struct PlanInputPort {
    uint32_t port = 0;
    std::vector<uint32_t> inputs;
    PartitionReadKind kind = PartitionReadKind::Source;
    uint32_t exchange = 0;
    // Cloned local input ports can consume disjoint pieces of one RDD
    // dependency. Coverage and ownership apply to the original dependency.
    std::optional<uint32_t> read_group = {};
};
enum class ExchangeKind { Hash, Broadcast, Gather, Range };
inline bool partitioned_exchange(ExchangeKind kind) { return kind==ExchangeKind::Hash || kind==ExchangeKind::Range; }
struct PlanExchange {
    uint32_t id = 0;
    uint32_t port = 0;
    ExchangeKind kind = ExchangeKind::Hash;
    uint32_t buckets = 1;
    uint32_t key_field = 0;
};
struct LegacyPlanTask {
    uint32_t output_partition = 0;
    uint32_t left_input_count = 0;
    bool empty() const { return !output_partition && !left_input_count; }
};
struct PlanTask {
    uint32_t id = 0;
    std::vector<PlanInput> inputs;
    LegacyPlanTask legacy = {};
    std::vector<PlanInputPort> input_ports = {};
    std::vector<TaskOutputPort> output_ports = {};
    // A partition mapping may produce a different fragment shape while keeping
    // the Stage's output contracts. Most tasks share the Stage template.
    std::optional<LocalPlan> local_plan = {};
};
struct LegacyStageComputation {
    Schema input_schema = {};
    Schema output_schema = {};
    std::string local_sql = {};
    std::string partition_key = {};
    Schema right_input_schema = {};
    bool explicit_read_sets = false;
    DatasetInputKind dataset_input = DatasetInputKind::None;
    bool empty() const {
        return input_schema.empty() && output_schema.empty() && local_sql.empty() && partition_key.empty() &&
            right_input_schema.empty() && !explicit_read_sets && dataset_input == DatasetInputKind::None;
    }
};
struct PlanStage {
    uint32_t id = 0;
    TaskOperation operation = TaskOperation::LocalPlan;
    LegacyStageComputation legacy = {};
    std::vector<PlanTask> tasks;
    std::optional<LocalPlan> local_plan = {};
    std::vector<PlanExchange> exchanges = {};
    std::optional<TableOutput> table_output = {};
    std::optional<NativeTaskFragment> native_fragment = {};
};
inline bool is_table_output(const PlanStage &stage) {
    return stage.table_output.has_value() || stage.operation == TaskOperation::WriteTable;
}
const Schema &table_output_schema(const PlanStage &stage);
struct ExecutionPlan {
    std::vector<SourceSnapshot> snapshots;
    std::string strategy_reason;
    uint32_t partition_count = 2;
    PartitionRule partition_rule = PartitionRule::UserIdModuloNullZero;
    std::vector<PlanStage> stages;
    uint32_t result_stage = 0;
    // Final projection over the collected result view named input.
    std::string result_sql = "SELECT * FROM input";
    uint32_t result_port = 0;
};

// Validate the chosen action before dispatch/recovery. Table files are a
// computation handoff, never evidence that a table transaction committed.
void validate_output_action(const ExecutionPlan &plan, bool table_files);
const Schema &stage_output_schema(const PlanStage &stage, uint32_t port = 0);
// Derive the dispatched contract from the immutable task definition. Producer
// locations remain placeholders until the coordinator selects valid Attempts.
TaskSpec plan_task_spec(const ExecutionPlan &plan, const PlanStage &stage, const PlanTask &task,
    const TaskIdentity &identity, const std::filesystem::path &output_directory);
std::vector<uint32_t> validate_typed_execution_plan(const ExecutionPlan &plan);

// Validates the whole graph before dispatch; returns stage IDs in topological order.
std::vector<uint32_t> validate_plan(const ExecutionPlan &plan);
std::string describe_plan(const ExecutionPlan &plan);
// Versioned recovery format, bound to the original query. Decoding validates the whole graph.
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id);
// Optionally retain the independent result of the same mandatory round-trip
// validation. Wire bytes/checks are identical; output is unchanged on rejection.
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id, ExecutionPlan *validated);
ExecutionPlan decode_plan(const std::string &text, const std::string &expected_query_id);
// Trusted, exclusively owned directories; immutable publication, no replacement.
void save_plan(const std::filesystem::path &path, const ExecutionPlan &plan, const std::string &query_id);
ExecutionPlan load_plan(const std::filesystem::path &path, const std::string &expected_query_id);
} // namespace cspark
