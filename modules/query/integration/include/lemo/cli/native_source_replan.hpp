#pragma once
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/cli/native_source_aqe_observer.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/native_broadcast_payload.hpp"
#include "lemo/execution/shuffle_partition_spec.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/plan/shuffle_read_layout.hpp"
#include <map>

namespace lemo::execution::adaptive { class AdaptiveExecutionContext; }
namespace lemo {
class MapOutputStatistics;
// Execution-owner local identity budget, retained across accepted AND rejected
// proposals. These are native EP/Job identities, never source AQE QueryStage ids.
class NativeSourceReplanIds final {
public:
    NativeSourceReplanIds(const ExecutionPlanSnapshot &, const NativeJobCompilation &);
    NativeSourceReplanIds(const NativeSourceReplanIds &) = delete;
    NativeSourceReplanIds &operator=(const NativeSourceReplanIds &) = delete;
    // Issued to either native lowering adapter by this same external execution
    // owner. Rejection never returns an identity to the budget. These calls do
    // not allocate source QueryStage ids or establish runtime ownership.
    uint32_t stage();
    uint32_t exchange();
    int32_t job_stage();
private:
    friend class NativeSourceReplanCompilation;
    void observe(const ExecutionPlanSnapshot &, const NativeJobCompilation &);
    const std::string query_;
    uint64_t next_stage_ = 0, next_exchange_ = 1, next_job_stage_ = 0;
};

// Compiled suffix after authentic prefix import and source-selected ordinary
// reducer-spec replay. It has a typed definition and matching native Job graph,
// but NO action/revision interface: the existing production driver consumes
// this product through prepared registry installation and source receipts.
// This is an external owner object: binding witnesses use explicit Roots and
// must never enter a managed field, qualified RDD core or native Job artifact.
class NativeSourceReplanPrefix final {
public:
    struct EmptyReducerPadding {
        size_t input;
        std::vector<uint32_t> reducers;
        // Exact current source publication observed by the compiler, never an
        // independent availability proof. Null is allowed only for zero maps.
        std::shared_ptr<const MapOutputStatistics> statistics;
    };
    const std::shared_ptr<const ExecutionPlanSnapshot> &base() const { return base_; }
    const std::shared_ptr<const ExecutionPlanSnapshot> &definition() const { return definition_; }
    const std::shared_ptr<const NativeJobCompilation> &native_job() const { return native_job_; }
    const std::map<uint32_t,uint32_t> &stage_ids() const { return stage_ids_; }
    const std::map<uint32_t,uint32_t> &exchange_ids() const { return exchange_ids_; }
    const std::map<int32_t,int32_t> &job_stage_ids() const { return job_stage_ids_; }
    const std::vector<uint32_t> &retained_stages() const { return retained_; }
    const std::vector<uint32_t> &revised_stages() const { return revised_; }
    const std::vector<uint32_t> &retired_stages() const { return retired_; }
    bool read_specs_replayed() const { return read_specs_replayed_; }
    const std::vector<EmptyReducerPadding> &empty_reducer_padding() const { return padding_; }
    struct BroadcastBinding {
        execution::PlanningRoot<const execution::SparkPlan> exchange;
        NativeResultPlanBinding::BroadcastCut cut;
        execution::NativeBroadcastPayload payload;
    };
    const std::vector<BroadcastBinding> &broadcast_bindings() const { return broadcasts_; }
    std::vector<NativeSourceShuffleStageRegistry::ReplanBinding> registry_bindings(execution::PlanningOwnerAccess &) const;
private:
    friend class NativeSourceReplanCompilation;
    NativeSourceReplanPrefix() = default;
    std::shared_ptr<const ExecutionPlanSnapshot> base_, definition_;
    std::shared_ptr<const NativeJobCompilation> native_job_;
    std::map<uint32_t,uint32_t> stage_ids_, exchange_ids_;
    std::map<int32_t,int32_t> job_stage_ids_;
    std::vector<uint32_t> retained_, revised_, retired_;
    bool read_specs_replayed_ = false;
    std::vector<EmptyReducerPadding> padding_;
    struct BoundShuffle {
        execution::PlanningRoot<const execution::exchange::ShuffleExchangeLike> exchange;
        execution::PlanningRoot<const execution::PlanningRDD> reader;
        int32_t shuffle;
        uint32_t id, producer, port, buckets;
        bool required;
        std::vector<execution::PlanningRoot<const execution::exchange::ShuffleExchangeLike>> aliases;
    };
    execution::PlanningDispatcher owner_;
    std::vector<BoundShuffle> bindings_;
    std::vector<BroadcastBinding> broadcasts_;
};

// Compile-only product owned by the external native revision driver. Explicit
// Roots retain source identity on its planning owner; no managed value enters
// an RDD core, Task, publication or native Job attachment.
//
// The normalized Task lowering contains original producer computations.
// merge_prefix replaces authenticated input cuts and replays ordinary source
// reducer specs; mapper/split-domain lowering and source/registry receipts remain.
// Neither product is an executable revision.
// No dispatchable CompiledQuery or ResultAction is exposed here.
class NativeSourceReplanCompilation final {
public:
    struct Input {
        // Both identities are needed when one producer appears at different
        // source read positions/specs; Exchange identity alone is insufficient.
        execution::PlanningObjectIdentity node, normalized_node, stage, reader, normalized_rdd;
        int32_t source_stage_id, shuffle_id;
        uint32_t producer_stage, exchange_id, output_port, buckets;
        uint32_t lowered_producer_stage, lowered_exchange_id, lowered_output_port;
        execution::PartitionSpecs partition_specs;
        std::vector<NativeRDDPath> paths;
        std::vector<NativeResultPlanBinding::ReadInput> native_reads;
        bool cache_hit = false;
        uint32_t mappers = 0;
        std::vector<ShuffleReadRectangle> read_ranges;
    };
    static std::unique_ptr<NativeSourceReplanCompilation> compile(
        execution::PlanningOwnerAccess &, execution::QueryExecutionSession::Ptr,
        NativeSourceShuffleStageRegistry::Ptr, std::shared_ptr<const ExecutionPlanSnapshot> base,
        execution::SparkPlan::Ptr candidate, physical::PlanIdentity, physical::SessionId,
        const std::optional<StorageSchema> &storage_output_schema = {},
        execution::PlanningBorrow<const execution::adaptive::AdaptiveExecutionContext> source_context = {},
        native_rdd_execution_detail::RangeCompilationReuse *reuse = nullptr);
    NativeSourceReplanCompilation(const NativeSourceReplanCompilation &) = delete;
    NativeSourceReplanCompilation &operator=(const NativeSourceReplanCompilation &) = delete;
    const std::shared_ptr<const ExecutionPlanSnapshot> &base() const { return base_; }
    const std::shared_ptr<const ExecutionPlanSnapshot> &provisional_definition() const { return definition_; }
    const std::vector<Input> &inputs() const { return inputs_; }
    std::vector<NativeResultPlanBinding::ReadOccurrence> read_occurrences(const NativeSourceReplanPrefix &) const;
    const std::vector<NativeCompiledStage> &compiled_stages() const;
    // frozen_stages come from the existing execution owner, not Task ids or
    // source materialization claims. Their full dependency closure is retained.
    // No output selection, Stage transition or source QueryStage is created.
    std::unique_ptr<NativeSourceReplanPrefix> merge_prefix(execution::PlanningOwnerAccess &,
        const NativeJobCompilation &installed_job, const std::vector<uint32_t> &frozen_stages,
        NativeSourceReplanIds &) const;
    execution::SparkPlan::Ptr candidate(execution::PlanningOwnerAccess &) const;
    execution::SparkPlan::Ptr task_plan(execution::PlanningOwnerAccess &) const;
    execution::PlanningRDD::Ptr rdd(execution::PlanningOwnerAccess &) const;
    execution::PlanningRDD::Ptr input_rdd(execution::PlanningOwnerAccess &, size_t input) const;
    std::vector<NativeShuffleQueryStageBinding> lowered_bindings(execution::PlanningOwnerAccess &) const;
    // Recheck after compilation or before constructing a provisional revision;
    // this does not replace the Coordinator's prepare/commit materialization fences.
    void validate_current_inputs(execution::PlanningOwnerAccess &) const;
    void validate_prefix(execution::PlanningOwnerAccess &, const NativeSourceReplanPrefix &) const;
private:
    void replay_reads(execution::PlanningOwnerAccess &, NativeSourceReplanPrefix &) const;
    void replay_skew_join_reads(NativeSourceReplanPrefix &, uint32_t format) const;
    void replay_rectangles(NativeSourceReplanPrefix &,const Input &) const;
    void bind_registry(execution::PlanningOwnerAccess &, NativeSourceReplanPrefix &) const;
    struct Boundary {
        execution::PlanningRoot<const execution::SparkPlan> stage;
        execution::PlanningRoot<const execution::PlanningRDD> reader;
        execution::PlanningRoot<const execution::SparkPlan> normalized;
        execution::PlanningRoot<const execution::PlanningRDD> normalized_reader;
    };
    struct Exchange {
        execution::PlanningRoot<const execution::SparkPlan> source;
        execution::PlanningRoot<const execution::PlanningRDD> reader;
        struct Broadcast {
            NativeResultPlanBinding::BroadcastCut cut;
            execution::NativeBroadcastPayload payload;
        };
        std::optional<Broadcast> broadcast;
    };
    struct CacheProbe {
        execution::PlanningRoot<const execution::SparkPlan> key, stage;
    };
    struct MetricObservation {
        execution::PlanningRoot<const execution::SparkPlan> source, normalized;
    };
    NativeSourceReplanCompilation(execution::PlanningOwnerAccess &, execution::QueryExecutionSession::Ptr,
        NativeSourceShuffleStageRegistry::Ptr, std::shared_ptr<const ExecutionPlanSnapshot>,
        execution::SparkPlan::Ptr, execution::SparkPlan::Ptr, execution::PlanningRDD::Ptr,
        NativeRDDExecution, std::vector<Input>, std::vector<Boundary>, std::vector<Exchange>,
        execution::PlanningBorrow<const execution::adaptive::AdaptiveExecutionContext>, bool, std::vector<CacheProbe>,
        std::vector<MetricObservation>);
    const execution::PlanningDispatcher owner_;
    const execution::PlanningRoot<const execution::QueryExecutionSession> session_;
    const execution::PlanningRoot<const NativeSourceShuffleStageRegistry> registry_;
    const std::shared_ptr<const ExecutionPlanSnapshot> base_, definition_;
    const execution::PlanningRoot<const execution::SparkPlan> candidate_, task_plan_;
    const execution::PlanningRoot<const execution::PlanningRDD> rdd_;
    const NativeRDDExecution lowered_;
    const std::vector<Input> inputs_;
    const std::vector<Boundary> boundaries_;
    const std::vector<Exchange> exchanges_;
    const execution::PlanningRoot<const execution::adaptive::AdaptiveExecutionContext> source_context_;
    const bool reuse_enabled_;
    const std::vector<CacheProbe> cache_probes_;
    const std::vector<MetricObservation> metrics_;
};
} // namespace lemo
