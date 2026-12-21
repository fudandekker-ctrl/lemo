#pragma once
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/cli/native_source_aqe_observer.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"

namespace lemo {
// Managed, owner-local collaborators. Implementations must retain graph edges
// as Members, not native callbacks/Roots. These are execution adaptations, not
// replacements for Spark's default planning, cost or optimizer rule groups.
class NativeAdaptivePlanServices : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const NativeAdaptivePlanServices>;
    using Rules = std::vector<execution::PlanningBorrow<const catalyst::Rule<execution::SparkPlan>>>;
    virtual int32_t runtime_default_parallelism() const { throw std::logic_error("actual native scheduler parallelism unavailable"); }
    // Serial construction actions lower and execute each source Exchange via
    // the SQL-owned preparation bridge, before lowering the final Result.
    virtual bool owns_preparation_jobs() const { return false; }
    struct ShuffleRuntime {
        execution::adaptive::NativeShuffleRuntime runtime;
        execution::adaptive::MaterializationOutcome::Ptr outcome;
        execution::PlanningRDD::Ptr read_source;
    };
    virtual ShuffleRuntime shuffle_runtime(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>) const {
        throw std::logic_error("preparation Shuffle runtime unavailable");
    }
    virtual bool range_preparation_required(execution::SparkPlan::Ptr) const { return false; }
    virtual bool supports_prepared_reads(execution::SparkPlan::Ptr) const { return true; }
    virtual void validate_prepared_candidate(execution::SparkPlan::Ptr) const {
        throw std::logic_error("preparation candidate validation unavailable");
    }
    virtual Rules preprocessing_rules(execution::adaptive::AdaptiveExecutionContext::Ptr) const = 0;
    virtual execution::SparkPlan::Ptr post_stage_creation(execution::SparkPlan::Ptr, bool outputs_columnar) const = 0;
    struct BroadcastRuntime {
        execution::adaptive::NativeBroadcastRuntime runtime;
        execution::adaptive::MaterializationOutcome::Ptr outcome;
    };
    virtual BroadcastRuntime broadcast_runtime(execution::PlanningBorrow<const execution::exchange::BroadcastExchangeLike>) const = 0;
    virtual execution::adaptive::TableCacheQueryStageExec::Handler table_cache_materialization_handler() const { return {}; }
    virtual void register_non_shuffle_submission(execution::adaptive::StageMaterializationSubmission::Ptr) const = 0;
    virtual void register_submission(execution::adaptive::StageMaterializationSubmission::Ptr value) const {
        register_non_shuffle_submission(value);
    }
protected:
    explicit NativeAdaptivePlanServices(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

// Validate the actual row-mode Task domain and physical requirements after
// normalizing source wrappers; computation remains in the DuckDB Task compiler.
NativeAdaptivePlanServices::Ptr make_native_row_adaptive_plan_services(
    execution::PlanningOwnerAccess &, execution::QueryExecution::Ptr);

// Concrete source controller. Only runtime and non-JVM execution adaptation
// differ from AdaptiveSparkPlanExec; stage creation/reuse, source rules, cost
// adoption and queue publication use the inherited implementation.
class NativeAdaptiveSparkPlanExec final : public execution::adaptive::AdaptiveSparkPlanExec {
    struct GCArgs {
        BaseGCArgs base;
        std::tuple<cppgc::Member<const NativeSourceShuffleStageRegistry>, cppgc::Member<const NativeAdaptivePlanServices>> fields;
    };
    friend struct catalyst::NodeFactory<NativeAdaptiveSparkPlanExec>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr,
        execution::adaptive::AdaptiveExecutionContext::Ptr, execution::adaptive::QueryStageIdGenerator::Ptr,
        NativeSourceShuffleStageRegistry::Ptr, NativeAdaptivePlanServices::Ptr, bool, bool);
public:
    using NativePtr = execution::PlanningBorrow<const NativeAdaptiveSparkPlanExec>;
    static NativePtr create(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr,
        execution::adaptive::AdaptiveExecutionContext::Ptr, execution::adaptive::QueryStageIdGenerator::Ptr,
        NativeSourceShuffleStageRegistry::Ptr, NativeAdaptivePlanServices::Ptr,
        bool supports_columnar = false, bool is_subquery = false);
    NativeAdaptiveSparkPlanExec(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AdaptiveSparkPlanExec(access, std::move(args.base)), native_fields_(std::move(args.fields)) {}
    NativeSourceShuffleStageRegistry::Ptr registry() const;
    // Invoke after the native observer revoked the exact selected generation,
    // before that generation's replacement completion can arrive. No Attempt
    // or native DAG is created here; the existing runtime owns recomputation.
    ActionProgress recover_invalidated_shuffles() const;
    void handoff_result_read_recovery(execution::adaptive::StageMaterializationSubmission::Ptr) const;
    void invalidate_result_reads() const;
    void enable_result_admission() const;
    void enable_shuffle_admission() const;
    void enable_replan_admission() const;
    execution::SparkPlan::Ptr provisional_replan_plan() const { return pending_reoptimized_plan(); }
    template<class Function> decltype(auto) with_source_plan_scope(Function &&function) const {
        return with_adaptive_logical_link_scope(std::forward<Function>(function));
    }
    ActionProgress resolve_replan_admission(bool installed) const;
    void validate_stage_reuse_selection() const;
    void close_stage_reuse_selection() const;
    void bind_replan_candidate(execution::SparkPlan::Ptr plan) const { bind_reoptimized_plan(plan); }
    void install_broadcast_bindings(const NativeSourceReplanPrefix &, const ExecutionPlanSnapshot &initial) const;
    execution::SparkPlan::Ptr with_installed_broadcast_child(execution::PlanningBorrow<const execution::exchange::BroadcastExchangeLike>, execution::SparkPlan::Ptr) const;
    std::optional<uint32_t> broadcast_output_port(uint32_t stage) const;
    void complete_broadcast(uint32_t stage,const std::string &query,const std::string &digest,
        uint64_t generation,std::vector<uint32_t> tasks,uint64_t bytes,uint64_t rows) const;
    void validate_result_candidate(execution::SparkPlan::Ptr plan) const;
    execution::SparkPlan::Ptr provisional_shuffle_plan() const;
    execution::SparkPlan::Ptr conservative_shuffle_plan() const;
    bool has_pending_shuffle_admission(uint32_t producer_stage) const;
    // The read builder must first prove the complete Hash interval and actual
    // single native partition. False leaves the pending Range admission intact.
    bool try_admit_single_partition_sort(execution::SparkPlan::Ptr exchange) const;
    ActionProgress resolve_shuffle_admission(bool installed) const;
    execution::SparkPlan::Ptr provisional_result_plan() const;
    NativeAdaptivePlanServices::Ptr preparation_services() const;
    execution::SparkPlan::Ptr conservative_result_plan() const;
    ActionProgress resolve_result_admission(bool installed, execution::SparkPlan::Ptr conservative = {}) const;
    execution::SparkPlan::Ptr optimize_query_stage(execution::SparkPlan::Ptr, bool is_final_stage) const override;
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return input_plan()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *) const override;
protected:
    int32_t runtime_default_parallelism() const override;
    bool supports_query_stage_rule_result(execution::SparkPlan::Ptr plan) const override {
        return registry() || services()->supports_prepared_reads(plan);
    }
    bool defer_result_stage(execution::SparkPlan::Ptr, execution::SparkPlan::Ptr) const override;
    bool defer_shuffle_stage(execution::SparkPlan::Ptr, execution::SparkPlan::Ptr) const override;
    bool defer_reoptimized_plan(execution::SparkPlan::Ptr) const override;
    StageReuseSelection select_stage_reuse(execution::PlanningBorrow<const execution::adaptive::ExchangeQueryStageExec>,
        execution::PlanningBorrow<const execution::exchange::Exchange>) const override;
    bool awaiting_plan_admission() const override {
        return bool(provisional_replan_plan()) || bool(provisional_shuffle_plan()) || bool(provisional_result_plan());
    }
    execution::SparkPlan::Ptr prepared_shuffle_stage(execution::SparkPlan::Ptr) const override;
    bool can_restore_admitted_read(execution::PlanningBorrow<const execution::adaptive::AQEShuffleReadExec>) const override;
    PhysicalRules preprocessing_rules() const override;
    PhysicalRules query_stage_preparation_rules() const override;
    bool initial_input_is_lowered() const override { return bool(registry()); }
    void validate_reoptimized_plan(execution::SparkPlan::Ptr) const override;
    execution::SparkPlan::Ptr exchange_with_child(execution::PlanningBorrow<const execution::exchange::Exchange>, execution::SparkPlan::Ptr) const override;
    execution::SparkPlan::Ptr apply_post_stage_creation_rules(execution::SparkPlan::Ptr, bool) const override;
    ShuffleStageRuntime shuffle_stage_runtime(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>) const override;
    BroadcastStageRuntime broadcast_stage_runtime(execution::PlanningBorrow<const execution::exchange::BroadcastExchangeLike>) const override;
    execution::adaptive::TableCacheQueryStageExec::Handler table_cache_materialization_handler() const override;
    void on_stage_submitted(execution::adaptive::StageMaterializationSubmission::Ptr) const override;
    execution::PlanningBorrow<const execution::adaptive::AdaptiveSparkPlanExec> copy_with_input_plan(execution::SparkPlan::Ptr) const override;
    execution::PlanningBorrow<const execution::adaptive::AdaptiveSparkPlanExec> copy_with_plan_options(execution::SparkPlan::Ptr, bool) const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    execution::PlanningRDD::Ptr do_execute() const override;
private:
    NativeAdaptivePlanServices::Ptr services() const;
    struct BroadcastBinding {
        cppgc::Member<const execution::exchange::BroadcastExchangeLike> exchange;
        cppgc::Member<const execution::adaptive::MaterializationOutcome> outcome;
        std::vector<cppgc::Member<const execution::adaptive::StageMaterializationSubmission>> submissions;
        execution::adaptive::NativeBroadcastRuntime runtime;
        execution::NativeBroadcastPayload payload;
        uint32_t producer,port,cut;
        std::vector<uint32_t> tasks;
        std::string query,digest;
        std::vector<cppgc::Member<const execution::exchange::BroadcastExchangeLike>> views;
    };
    mutable std::vector<BroadcastBinding> broadcast_bindings_;
    mutable bool result_admission_enabled_ = false, shuffle_admission_enabled_ = false;
    mutable bool replan_admission_enabled_ = false;
    struct ShuffleAdmission {
        cppgc::Member<const execution::SparkPlan> before, provisional, chosen;
        void Trace(cppgc::Visitor *visitor) const {
            visitor->Trace(before); visitor->Trace(provisional); visitor->Trace(chosen);
        }
    };
    // Source traversal order, not EP Stage order. Each receipt resolves only
    // the front Exchange; a sibling cannot overwrite or consume its candidate.
    mutable std::vector<ShuffleAdmission> pending_shuffles_;
    struct StageReuseProposal {
        uint32_t exchange = 0;
        cppgc::Member<const execution::SparkPlan> key;
        cppgc::Member<const execution::adaptive::ShuffleQueryStageExec> stage;
        void Trace(cppgc::Visitor *visitor) const { visitor->Trace(key); visitor->Trace(stage); }
    };
    mutable StageReuseProposal pending_reuse_;
    // A rejected native graph proposal vetoes only that actual cache choice,
    // not the source cache or query-wide optional reuse policy.
    mutable std::vector<StageReuseProposal> rejected_reuses_;
    mutable bool result_read_recovery_ = false;
    mutable catalyst::PlanningFields<cppgc::Member<const execution::SparkPlan>, cppgc::Member<const execution::SparkPlan>> pending_result_{
        std::tuple<cppgc::Member<const execution::SparkPlan>, cppgc::Member<const execution::SparkPlan>>{}};
    catalyst::PlanningFields<cppgc::Member<const NativeSourceShuffleStageRegistry>, cppgc::Member<const NativeAdaptivePlanServices>> native_fields_;
};
// Per native execution: verify the original lowering, issue a fresh registry
// and reuse the actual Result controller's Stage-ID domain. Caller exports a
// Root before leaving this owner frame and supplies the external action driver.
NativeAdaptiveSparkPlanExec::NativePtr make_native_adaptive_spark_plan(
    execution::PlanningOwnerAccess &, const NativeRDDExecution &, execution::SparkPlan::Ptr,
    execution::adaptive::AdaptiveExecutionContext::Ptr, std::shared_ptr<const ExecutionPlanSnapshot>,
    const NativeAQEControllerContext &, std::vector<NativeShuffleQueryStageBinding>, NativeAdaptivePlanServices::Ptr, execution::PlanningRDD::Ptr source = {});
// Consume the existing immutable execution snapshot with its lowering-issued lineage.
NativeAdaptiveSparkPlanExec::NativePtr make_native_adaptive_spark_plan(
    execution::PlanningOwnerAccess &, const NativeResultPlanBinding &, execution::SparkPlan::Ptr,
    execution::adaptive::AdaptiveExecutionContext::Ptr, std::shared_ptr<const ExecutionPlanSnapshot>,
    const NativeAQEControllerContext &, std::vector<NativeShuffleQueryStageBinding>, NativeAdaptivePlanServices::Ptr, execution::PlanningRDD::Ptr source = {});
} // namespace lemo
