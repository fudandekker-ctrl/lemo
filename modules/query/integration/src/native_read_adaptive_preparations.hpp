#pragma once
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/cli/native_job_compilation.hpp"

namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<NativeJobStageIds>> {
    static std::shared_ptr<NativeJobStageIds> prepare(std::shared_ptr<NativeJobStageIds> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<NativeJobStageIds> &value) {
        if (!value) throw std::invalid_argument("missing query-local native Stage namespace");
    }
};
} // namespace lemo::catalyst

namespace lemo {
namespace native_rdd_execution_detail { class RangeCompilationReuse; }
class NativeSparkPlanRDDBackend;
class NativePreparedExchangeData;
// Execution-frame leases only. Neither a GC field nor a qualified native
// provider may retain this object or its producer/managed submission root.
struct NativePreparedExchangeTarget {
    std::shared_ptr<NativePreparedExchangeData> source;
    execution::PlanningRoot<const execution::adaptive::StageMaterializationSubmission> submission;
    execution::adaptive::MaterializationProducerGuard producer;
    bool settled = false;
};
struct NativePreparedExchangeJob {
    CompiledQuery query;
    std::vector<uint32_t> targets;
    std::vector<NativePreparedExchangeTarget> owners;
};
struct NativePreparedResultJob {
    execution::PlanningRoot<const execution::adaptive::StageMaterializationSubmission> submission;
    execution::adaptive::MaterializationProducerGuard producer;
};
struct NativePreparedCacheJob {
    std::optional<CompiledQuery> query;
    std::shared_ptr<DiskCacheGeneration> generation;
    execution::PlanningRoot<const execution::adaptive::StageMaterializationSubmission> submission;
    execution::adaptive::MaterializationProducerGuard producer;
    bool settled = false;
    bool published = false;
};
class NativeReadPreparedServices final : public NativeAdaptivePlanServices {
    struct State;
    struct GCArgs { cppgc::Member<const State> state; };
    friend struct catalyst::NodeFactory<NativeReadPreparedServices>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, NativeReadSession::Ptr,
        execution::QueryExecution::Ptr, execution::SparkPlan::Ptr,
        execution::PlanningBorrow<const NativeSparkPlanRDDBackend>, std::shared_ptr<NativeJobStageIds>,
        bool independent_pruning = false);
public:
    using Ptr = execution::PlanningBorrow<const NativeReadPreparedServices>;
    NativeReadPreparedServices(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeAdaptivePlanServices(access), state_(args.state) {}
    bool owns_preparation_jobs() const override { return true; }
    int32_t runtime_default_parallelism() const override;
    Rules preprocessing_rules(execution::adaptive::AdaptiveExecutionContext::Ptr) const override;
    execution::SparkPlan::Ptr post_stage_creation(execution::SparkPlan::Ptr, bool) const override;
    ShuffleRuntime shuffle_runtime(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>) const override;
    BroadcastRuntime broadcast_runtime(execution::PlanningBorrow<const execution::exchange::BroadcastExchangeLike>) const override;
    bool range_preparation_required(execution::SparkPlan::Ptr) const override;
    bool supports_prepared_reads(execution::SparkPlan::Ptr) const override;
    void validate_prepared_candidate(execution::SparkPlan::Ptr) const override;
    void register_non_shuffle_submission(execution::adaptive::StageMaterializationSubmission::Ptr) const override;
    void register_submission(execution::adaptive::StageMaterializationSubmission::Ptr) const override;
    execution::adaptive::TableCacheQueryStageExec::Handler table_cache_materialization_handler() const override;
    std::optional<NativePreparedExchangeJob> take_exchange_graph(execution::PlanningOwnerAccess &) const;
    std::vector<NativePreparedCacheJob> take_cache_jobs(execution::PlanningOwnerAccess &) const;
    bool completed_cache(execution::PlanningOwnerAccess &, NativePreparedCacheJob &) const;
    void failed_cache(execution::PlanningOwnerAccess &, NativePreparedCacheJob &,
        catalyst::PlanningFailureHandle) const;
    NativePreparedResultJob take_result(execution::PlanningOwnerAccess &) const;
    void completed(execution::PlanningOwnerAccess &, NativePreparedExchangeJob &, const PreparedExchangeOutputs &) const;
    void close(execution::PlanningOwnerAccess &, std::exception_ptr) const;
    native_rdd_execution_detail::RangeCompilationReuse &compilation_reuse() const;
    std::string execution_query() const;
    execution::adaptive::ResultQueryStageExec::Handler result_handler() const;
    void Trace(cppgc::Visitor *) const override;
private:
    execution::SparkPlan::Ptr validated_task_plan(execution::SparkPlan::Ptr) const;
    mutable cppgc::Member<const State> state_;
};
bool supports_native_read_preparation_aqe(execution::SparkPlan::Ptr,
    execution::PlanningBorrow<const execution::columnar::CacheRuntime> cache_runtime, bool force_apply);
std::shared_ptr<const ResultActionFactory> make_native_prepared_result_action(
    execution::PlanningOwnerAccess &, NativeAdaptiveSparkPlanExec::NativePtr, NativeReadPreparedServices::Ptr,
    NativeReadSession::Ptr, execution::SparkPlan::Ptr, const NativeRDDExecution &, PlanningRequestContext);
} // namespace lemo
