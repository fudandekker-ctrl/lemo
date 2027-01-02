#pragma once
#include <map>
#include <stdexcept>

#include "lemo/protocol/task.hpp"
#include "lemo/common/schema.hpp"
#include "lemo/common/source_snapshot.hpp"
#include <optional>
#include <memory>
#include <mutex>

namespace lemo {

class PlanCapacityExceeded : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// The graph is rejected when its native descriptors cannot certify a required
// partition domain. Optional replanning may retain its already validated base;
// this exception never makes the rejected candidate executable.
class NativePartitionProofUnavailable : public std::invalid_argument {
public:
    using std::invalid_argument::invalid_argument;
};

enum class PartitionRule { DuckDBHash };

struct ProducerPartition {
    uint32_t stage_id = 0;
    uint32_t task_id = 0;
    uint32_t partition = 0;
    uint32_t port = 0;
};
// A read of a shared Exchange domain, not an expanded list of its blocks.
// Map bounds index the producing Stage's Task-ID-sorted domain. The producer
// coordinate supplies Stage/output port and the first (original) bucket.
// Runtime selected Attempts and locations never belong to this logical value.
struct SharedShuffleRead {
    uint32_t map_begin = 0, map_end = 0, bucket_end = 0;
    bool operator==(const SharedShuffleRead &other) const {
        return map_begin == other.map_begin && map_end == other.map_end && bucket_end == other.bucket_end;
    }
};
struct CachedPartitionRef {
    uint64_t generation = 0;
    uint32_t partition = 0;
    bool operator==(const CachedPartitionRef &other) const {
        return generation == other.generation && partition == other.partition;
    }
};
struct PlanInput {
    // Exactly one source: storage URI, selected producer, cache partition, or empty.
    std::string uri;
    std::optional<ProducerPartition> producer;
    bool empty = false;
    std::optional<ParquetReadRange> range = {};
    StorageSchema parquet_read_schema = {}; // Empty retains strict physical matching.
    std::optional<SharedShuffleRead> shuffle = {};
    std::optional<CachedPartitionRef> cache = {};
};
enum class PartitionReadKind { Source = 0, Narrow = 1, Shuffle = 2, Broadcast = 3, Gather = 4, PartitionPairs = 9, MapRange = 10 /* 5..8 retired; never reuse */ };
struct PlanInputPort {
    uint32_t port = 0;
    std::vector<uint32_t> inputs;
    PartitionReadKind kind = PartitionReadKind::Source;
    uint32_t exchange = 0;
    // Cloned local input ports can consume disjoint pieces of one RDD
    // dependency. Coverage and ownership apply to the original dependency.
    std::optional<uint32_t> read_group = {};
};
enum class ExchangeKind { Hash, Broadcast, Gather, Range, RoundRobin };
inline bool partitioned_exchange(ExchangeKind kind) { return kind==ExchangeKind::Hash || kind==ExchangeKind::Range || kind==ExchangeKind::RoundRobin; }
struct PlanExchange {
    uint32_t id = 0;
    uint32_t port = 0;
    ExchangeKind kind = ExchangeKind::Hash;
    uint32_t buckets = 1;
    std::vector<uint32_t> key_fields = {};
    PlanExchange() = default;
    PlanExchange(uint32_t id, uint32_t port, ExchangeKind kind, uint32_t buckets, uint32_t key,
        std::vector<uint32_t> keys = {}) : id(id), port(port), kind(kind), buckets(buckets),
        key_fields(keys.empty() && key ? std::vector<uint32_t>{key} : std::move(keys)) {}
    uint32_t single_key() const { return key_fields.size()==1 ? key_fields.front() : 0; }
    const std::vector<uint32_t> &hash_fields() const { return key_fields; }
};
struct PlanTask {
    uint32_t id = 0;
    std::vector<PlanInput> inputs;
    std::vector<PlanInputPort> input_ports = {};
    std::vector<TaskOutputPort> output_ports = {};
    uint32_t native_variant = 0; // Zero selects the Stage template.
    std::optional<uint32_t> partition_id; // Parent-RDD domain, distinct from a Union Task ID.
};
struct PhysicalShuffleReadInput {
    uint32_t port = 0, exchange = 0;
    std::optional<uint32_t> read_group;
    bool operator==(const PhysicalShuffleReadInput &other) const {
        return port == other.port && exchange == other.exchange && read_group == other.read_group;
    }
};
// One compatible group of Shuffle inputs, independent of output Exchange and
// other Union branch computations. Boundaries refer to immutable reducer IDs.
struct PhysicalShuffleReadGroup {
    uint32_t id = 0, revision = 0, buckets = 0;
    std::vector<PhysicalShuffleReadInput> inputs;
    std::vector<uint32_t> tasks, boundaries;
    bool operator==(const PhysicalShuffleReadGroup &other) const {
        return id == other.id && revision == other.revision && buckets == other.buckets &&
            inputs == other.inputs && tasks == other.tasks && boundaries == other.boundaries;
    }
};
struct PlanStage {
    uint32_t id = 0;
    std::vector<PlanTask> tasks;
    std::vector<PlanExchange> exchanges = {};
    std::optional<TableOutput> table_output = {};
    std::optional<NativeTaskFragment> native_fragment = {};
    std::vector<NativeTaskFragment> native_variants;
    std::vector<PhysicalShuffleReadGroup> shuffle_reads;
    // In-memory evidence only; mutable value inputs must still match exactly. Never encoded.
    std::vector<std::shared_ptr<const TaskComputationBase>> checked_computations = {};
};
inline bool has_native_partition_domains(const PlanStage &stage) {
    for (const auto &task : stage.tasks) if (task.partition_id) return true;
    return false;
}
inline const NativeTaskFragment &plan_native_fragment(const PlanStage &stage, const PlanTask &task) {
    if (task.native_variant) return stage.native_variants.at(task.native_variant - 1);
    return stage.native_fragment.value();
}
inline bool is_table_output(const PlanStage &stage) {
    return stage.table_output.has_value();
}
struct ExecutionPlan {
    std::vector<SourceSnapshot> snapshots;
    std::string strategy_reason;
    uint32_t partition_count = 2;
    PartitionRule partition_rule = PartitionRule::DuckDBHash;
    std::vector<PlanStage> stages;
    uint32_t result_stage = 0;
    uint32_t result_port = 0;
    // AQE execution versions only: exact, sorted Stage IDs retained for their
    // existing runtime/output owners but unreachable from the current Result.
    // This is definition metadata, never evidence of selected materialization.
    std::vector<uint32_t> historical_stages;
};

// Copy only the definition header when constructing a different Stage graph.
inline ExecutionPlan copy_plan_header(const ExecutionPlan &plan) {
    return {plan.snapshots, plan.strategy_reason, plan.partition_count,
        plan.partition_rule, {}, plan.result_stage, plan.result_port, plan.historical_stages};
}

// Validate the chosen action before dispatch/recovery. Table files are a
// computation handoff, never evidence that a table transaction committed.
void validate_output_action(const ExecutionPlan &plan, bool table_files);
StorageSchema stage_output_schema(const PlanStage &stage, uint32_t port = 0);
// Derive the dispatched contract from the immutable task definition. Producer
// locations remain placeholders until the coordinator selects valid Attempts.
TaskSpec plan_task_spec(const ExecutionPlan &plan, const PlanStage &stage, const PlanTask &task,
    const TaskIdentity &identity, const std::filesystem::path &output_directory);
// Stage/version-owned base: bind only per-partition values, never compare or
// copy the computation payload again for every Task.
class StageTaskBase {
public:
    StageTaskBase(const PlanStage &stage, uint32_t native_variant);
    const std::shared_ptr<const TaskComputationBase> &computation() const { return computation_; }
    uint32_t validation_class() const { return computation_->validation_class(); }
    const std::shared_ptr<const NativeTaskRegion> &region() const { return computation_->region(); }
    TaskSpec bind(const PlanTask &task, const TaskIdentity &identity,
        const std::filesystem::path &directory) const;
    // Coordinator preparation only: input_ports still index PlanTask inputs.
    // Fill inputs before validation, encoding or dispatch; this is not a complete TaskSpec.
    TaskSpec bind_without_inputs(const PlanTask &task, const TaskIdentity &identity,
        const std::filesystem::path &directory) const;
private:
    uint32_t stage_id_, native_variant_;
    std::optional<TableOutput> table_output_;
    std::shared_ptr<const TaskComputationBase> computation_;
};
std::shared_ptr<const TaskComputationBase> checked_stage_computation(const PlanStage &, uint32_t variant);
// Contract inspection only: the expanded computation records must never be scheduled.
ExecutionPlan expand_native_execution_regions_for_validation(const ExecutionPlan &);
std::vector<uint32_t> validate_typed_execution_plan(const ExecutionPlan &plan);

// Validates the whole graph before dispatch; returns stage IDs in topological order.
struct PhysicalShuffleReadAnalysis {
    std::vector<PhysicalShuffleReadGroup> groups;
    std::map<uint32_t,std::string> skipped;
};
// Derive from actual frozen computations and complete input domains. Never
// infer compatibility from a Stage name, SQL, task count or runtime statistics.
PhysicalShuffleReadAnalysis analyze_physical_shuffle_reads(const ExecutionPlan &, const PlanStage &);
void validate_plan_header(const ExecutionPlan &plan);
std::vector<uint32_t> validate_plan(const ExecutionPlan &plan);
// Diagnostic text only. Byte budgets never change plan validation or wire data.
inline constexpr size_t max_plan_description_bytes = 480 * 1024;
std::string describe_plan(const ExecutionPlan &plan, size_t max_bytes = max_plan_description_bytes);
// Current plan interchange only; obsolete saved plans must be recompiled.
inline constexpr uint32_t execution_plan_wire_version = 27;
// Versioned plan interchange, bound to the query. Decoding validates the whole graph.
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id);
// Optionally retain the independent result of the same mandatory round-trip
// validation. Wire bytes/checks are identical; output is unchanged on rejection.
std::string encode_plan(const ExecutionPlan &plan, const std::string &query_id, ExecutionPlan *validated);
ExecutionPlan decode_plan(const std::string &text, const std::string &expected_query_id);
// Own supplied values (move a completed candidate), validate or reuse proven parts,
// and count exact wire capacity. Lvalue callers retain independent-copy semantics.
// Runtime admission never encodes/decodes the graph; wire() is explicit export.
class ExecutionPlanValidation;
// Compare the owned execution definition against its existing mandatory
// validation evidence. This issues no proof and does not serialize or validate
// a changed plan; derived caches are not part of the execution contract.
bool execution_plan_matches_validation(const ExecutionPlan &,
    const std::shared_ptr<const ExecutionPlanValidation> &);
// Read only the immutable template owned by this proof. A caller associating
// it with a mutable plan must first establish execution_plan_matches_validation.
std::shared_ptr<const StageTaskBase> validated_task_base(const ExecutionPlanValidation &,
    uint32_t stage, uint32_t variant);
class ExecutionPlanSnapshot;
std::string describe_plan(const ExecutionPlanSnapshot &plan, size_t max_bytes = max_plan_description_bytes);
struct PlanValidationReuse {
    // Counts expanded computation records, not necessarily schedulable Stages.
    size_t reused_stages = 0;
    size_t checked_stages = 0;
};
// Opaque evidence is created only by successful validation, never by a caller's
// list of supposedly unchanged Stages. Untrusted inputs use the normal factory.
std::vector<uint32_t> validate_plan_reusing(const ExecutionPlan &,
    const std::shared_ptr<const ExecutionPlanValidation> &base,
    std::shared_ptr<const ExecutionPlanValidation> &result, PlanValidationReuse &);
// Query-local action only. The normal saved-plan validator still requires
// every active Stage to be reachable from the single Result.
std::shared_ptr<const ExecutionPlanValidation> validate_exchange_preparation_graph(
    const ExecutionPlan &, const std::vector<uint32_t> &targets);
class ExecutionPlanSnapshot {
public:
    const std::vector<uint32_t> &preparation_roots() const;
    const ExecutionPlan &plan() const { return plan_; }
    const std::string &query() const { return query_; }
    std::string wire() const;
    // Query-bound identity of this immutable definition, computed once in memory.
    const std::string &sha256() const;
    WireSize wire_size() const { return wire_size_; }
    const std::vector<uint32_t> &topological_order() const { return order_; }
    const PlanValidationReuse &validation_reuse() const { return reuse_; }
    std::shared_ptr<const StageTaskBase> task_base(uint32_t stage, uint32_t variant) const;
    // Borrowed immutable definition; valid while this snapshot is retained.
    // Unknown Stage or Task returns nullptr, without changing selection state.
    const PlanTask *find_task(uint32_t stage, uint32_t task) const;
    const PhysicalShuffleReadAnalysis &shuffle_read_analysis(uint32_t stage) const;
private:
    ExecutionPlanSnapshot(ExecutionPlan, std::string, const ExecutionPlanSnapshot * = nullptr,
        std::shared_ptr<const ExecutionPlanValidation> = {});
    friend std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan, const std::string &);
    friend std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan, const std::string &,
        const std::shared_ptr<const ExecutionPlanSnapshot> &);
    friend std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot_from_validation(
        ExecutionPlan, const std::string &, const std::shared_ptr<const ExecutionPlanValidation> &);
    std::shared_ptr<const ExecutionPlanValidation> validation_;
    PlanValidationReuse reuse_;
    ExecutionPlan plan_;
    std::string query_;
    WireSize wire_size_;
    std::vector<uint32_t> order_;
    mutable std::once_flag digest_once_;
    mutable std::string digest_;
};
// Already validated immutable graph; still check the requested output action.
void validate_output_action(const ExecutionPlanSnapshot &, bool table_files);
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan, const std::string &);
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot(ExecutionPlan, const std::string &,
    const std::shared_ptr<const ExecutionPlanSnapshot> &base);


// Reuse only matching immutable evidence; altered content is revalidated.
std::shared_ptr<const ExecutionPlanSnapshot> make_plan_snapshot_from_validation(
    ExecutionPlan, const std::string &, const std::shared_ptr<const ExecutionPlanValidation> &);
} // namespace lemo
