#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/cli/native_read_result.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace lemo {
namespace execution::columnar { class InMemoryTableScanLike; }
namespace sql::internal { class SQLConf; }
struct NativeRDDExecution;
struct NativeShuffleQueryStageBinding;
struct NativeJobCaptures;
class NativeJobStageIds;
class NativeResultStageExecution;
class PlanningRequestContext;
namespace native_rdd_execution_detail { class RangeCompilationReuse; }
class NativeShuffledPlanningRDD;
class NativeBatchRDD;
using NativeRDDPath = std::vector<uint32_t>;
// Non-retaining association minted by actual lowering. It proves which live
// physical plan produced this validated EP, without rooting that graph in the
// sealed artifact or creating another planning/selection authority.
class NativeResultPlanBinding final {
public:
    struct ReadInput {
        uint32_t stage = 0, task = 0, port = 0, original_partition = 0, exchange = 0;
        std::optional<uint32_t> read_group;
        uint32_t computation = 0, computation_port = 0;
    };
    struct ReadOccurrence {
        NativeRDDPath path;
        execution::PlanningObjectIdentity occurrence;
        std::shared_ptr<const std::vector<ReadInput>> inputs;
    };
    NativeResultPlanBinding() = default;
    const std::vector<ReadOccurrence> &read_occurrences() const { return reads_; }
    const std::shared_ptr<const ExecutionPlanValidation> &validation() const { return validation_; }
    bool matches(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::SparkPlan>, const CompiledQuery &) const;
    bool matches_plan(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::SparkPlan>, const ExecutionPlan &) const;
    NativeShuffleQueryStageBinding source_shuffle_plan(execution::PlanningOwnerAccess &,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD>, const ExecutionPlan &) const;
    NativeShuffleQueryStageBinding source_shuffle(execution::PlanningOwnerAccess &,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD>, const CompiledQuery &) const;
    struct BroadcastCut {
        uint32_t exchange, producer, port;
    };
    BroadcastCut source_broadcast(const std::shared_ptr<NativeBatchRDD> &build, const CompiledQuery &) const;
    const std::vector<ReadInput> &source_read(execution::PlanningOwnerAccess &, const NativeRDDPath &,
        execution::PlanningRDD::Ptr occurrence, const CompiledQuery &) const;
private:
    struct ShuffleBinding {
        execution::PlanningObjectIdentity reader, exchange;
        int32_t shuffle;
        uint32_t id, producer, port, buckets;
    };
    std::vector<ShuffleBinding> shuffles_;
    struct BroadcastBinding {
        std::weak_ptr<NativeBatchRDD> build;
        BroadcastCut cut;
    };
    std::vector<BroadcastBinding> broadcasts_;
    std::vector<ReadOccurrence> reads_;
    friend struct NativeRDDGraphCompiler;
    friend class NativeResultStageExecution;
    NativeResultPlanBinding(execution::PlanningObjectIdentity plan, std::shared_ptr<const ExecutionPlanValidation> validation)
        : plan_(std::move(plan)), validation_(std::move(validation)) {}
    execution::PlanningObjectIdentity plan_;
    std::shared_ptr<const ExecutionPlanValidation> validation_;
};
// Integration-only lowering product. The base is the public compilation value;
// the proof stays with Result/AQE collaborators and is never exported to callers.
// Value inheritance preserves the existing internal field access and copying;
// there is no polymorphic ownership or second copy of the compiled query.
struct NativeRDDExecution : NativeReadCompilationResult {
    NativeResultPlanBinding result_plan;
};
// Consume the owner-local SQLPlanningRDD and its native planning views; export
// the same sealed SQLExecutionRDD core for the existing Job attachment.
// Identity arguments belong to this compilation, never derived by casting RDD
// or expression IDs. The caller retains/attaches the existing query read scope;
// this function neither resolves latest nor acquires a new pin or Task lease.
enum class NativeRDDResultPurpose { Public, RangeSampling, BoundedScalarHugeint, PreparedBroadcastHugeint };
NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr,
    physical::PlanIdentity, physical::SessionId, const std::optional<StorageSchema> &storage_output_schema = {},
    execution::PlanningDispatcher planning_owner = {}, NativeJobCaptures *action_captures = nullptr,
    const std::vector<NativeRDDPath> &source_read_paths = {}, NativeJobStageIds *stage_ids = nullptr,
    native_rdd_execution_detail::RangeCompilationReuse *range_reuse = nullptr,
    const PlanningRequestContext *request = nullptr,
    NativeRDDResultPurpose purpose = NativeRDDResultPurpose::Public);
CompiledQuery lower_native_cache_fill(execution::PlanningBorrow<const execution::columnar::InMemoryTableScanLike>,
    execution::PlanningRDD::Ptr, const std::vector<int32_t> &, const sql::internal::SQLConf &,
    physical::PlanIdentity, physical::SessionId, NativeJobStageIds *stage_ids = nullptr);
// Compile the checked producer graph without Result-only bindings/observers.
// The preparation host binds its actual writer and target before publication.
CompiledQuery lower_native_exchange_preparation(execution::PlanningRDD::Ptr,
    physical::PlanIdentity, physical::SessionId, const std::optional<StorageSchema> &,
    execution::PlanningDispatcher, NativeJobStageIds *,
    native_rdd_execution_detail::RangeCompilationReuse *, NativeRDDResultPurpose = NativeRDDResultPurpose::Public);
} // namespace lemo
