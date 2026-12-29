#pragma once
#include "lemo/plan/plan.hpp"
#include "lemo/query/execution_preparation.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/query/execution_lifecycle.hpp"
#include "lemo/query/native_job.hpp"
#include <memory>
#include <functional>
#include <stdexcept>

namespace lemo {
// Query-owned cancellation check and blocking-wait notification. Resolvers must
// not retain it after return; subscriptions may only wake/cancel local waits.
using PlanningCheck = CancellationContext;
struct AdaptivePhysicalPlan;
struct SchedulingWorker;
class NetworkCoordinator;
class DiskCacheGeneration;
class PlanningJobExecutor;
class CacheReadFallback;
struct DeliveredQueryResult;
struct Materialization;
// Read-only observations of the SQL-owned OutputTracker. Holding these values
// does not keep a selection valid or authorize reuse. The execution owner must
// recheck the selected Attempt/generation when the continuation is installed.
struct PreparedExchangeOutputs {
    std::shared_ptr<const ExecutionPlanSnapshot> definition;
    std::vector<std::shared_ptr<const Materialization>> outputs;
    uint32_t default_parallelism = 0;
};
enum class QueryResultDelivery;
class ResultActionFactory;
class NativeSubqueryPreparationBuilder;
class NativeCachePreparationBuilder;
class NativeCachePreparation final {
    friend class NativeCachePreparationBuilder;
    NativeCachePreparation(std::shared_ptr<const ExecutionPlanValidation> validation, uint32_t stage)
        : validation_(std::move(validation)), stage_(stage) {}
public:
    bool matches(const std::shared_ptr<const ExecutionPlanValidation> &validation, uint32_t stage) const {
        return validation && validation_ == validation && stage_ == stage;
    }
private:
    const std::shared_ptr<const ExecutionPlanValidation> validation_;
    const uint32_t stage_;
};
// In-process construction proof, never a Worker protocol or a second Job
// state authority. Only the native source adapter can bind it to a validated
// ordinary SubqueryExec action and its actual result Stage.
class NativeSubqueryPreparation final {
    friend class NativeSubqueryPreparationBuilder;
    NativeSubqueryPreparation(std::shared_ptr<const ExecutionPlanValidation> validation,
            uint32_t result_stage) : validation_(std::move(validation)), result_stage_(result_stage) {}
public:
    bool matches(const std::shared_ptr<const ExecutionPlanValidation> &validation,uint32_t stage) const {
        return validation && validation_==validation && result_stage_==stage;
    }
private:
    const std::shared_ptr<const ExecutionPlanValidation> validation_;
    const uint32_t result_stage_;
};
// Opaque per-controller attachment. Native planning owns its concrete identity
// and Stage-id generator; master only carries it to the observer factory.
class AdaptiveControllerContext {
public:
    virtual ~AdaptiveControllerContext() = default;
};
// Query-bound execution input. The plan snapshot and its compilation
// attachments travel together when the service hands off to the coordinator.
struct QueryExecutionDefinition {
    std::shared_ptr<const ExecutionPlanSnapshot> plan;
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive;
    ExecutionPreparationFactory preparation;
    std::shared_ptr<const NativeJobCompilation> native_job;
    std::shared_ptr<const ResultActionFactory> result_action_factory;
    std::shared_ptr<const AdaptiveControllerContext> adaptive_controller;
    // Session-issued live owners. A serialized plan cannot supply these.
    std::vector<std::shared_ptr<const DiskCacheGeneration>> cache_generations;
};
class ResultAction {
public:
    virtual ~ResultAction() = default;
    virtual DeliveredQueryResult execute(NetworkCoordinator &, QueryExecutionDefinition, QueryResultDelivery) = 0;
};
class ResultActionFactory {
public:
    virtual ~ResultActionFactory() = default;
    virtual std::unique_ptr<ResultAction> create() const = 0;
};
// Execution bytes remain a value. This query-local compilation attachment is
// never encoded in a Task, diagnostic plan or selected-output definition.
struct CompiledQuery : ExecutionPlan {
    // Bounded pre-optimization observations for EXPLAIN, never Task input.
    std::string udf_bindings;
    // Optional foreground observation. Only the service publishing a successful
    // read may consume this callback. Never transfer it into task definitions.
    std::function<void()> read_published;
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive;
    std::shared_ptr<const ExecutionPlanValidation> validation;
    ExecutionPreparationFactory preparation;
    std::shared_ptr<ExecutionLifecycle> lifecycle;
    std::shared_ptr<const NativeJobCompilation> native_job;
    std::shared_ptr<const ResultActionFactory> result_action_factory;
    std::shared_ptr<const NativeSubqueryPreparation> subquery_preparation;
    std::shared_ptr<const NativeCachePreparation> cache_preparation;
    std::vector<std::shared_ptr<const DiskCacheGeneration>> cache_generations;
    std::shared_ptr<const CacheReadFallback> cache_read_fallback;
    CompiledQuery(ExecutionPlan plan) : ExecutionPlan(std::move(plan)) {}

    QueryExecutionDefinition bind_execution(const std::string &query) && {
        if (native_job && native_job->fragment) {
            const auto &original = native_job->fragment->definition;
            if (!result_action_factory || !validation || validation != original || validation != native_job->definition ||
                validation.owner_before(original) || original.owner_before(validation) ||
                subquery_preparation || cache_preparation || cache_read_fallback)
                throw std::invalid_argument("fragment Job lost its original compilation or action");
        }
        auto snapshot = make_plan_snapshot_from_validation(std::move(static_cast<ExecutionPlan &>(*this)),
            query, validation);
        return {std::move(snapshot), std::move(adaptive), std::move(preparation), std::move(native_job),
            std::move(result_action_factory), {}, std::move(cache_generations)};
    }
};
// A retry is compiled from the original fixed input bindings. It cannot
// resolve the source again at a newer catalog revision.
class CacheReadFallback {
public:
    virtual ~CacheReadFallback() = default;
    virtual const std::vector<SourceSnapshot> &fixed_snapshots() const = 0;
    virtual CompiledQuery compile(const PlanningCheck &, PlanningJobExecutor &) const = 0;
};
// Synchronous execution-owner bridge for construction-time RDD actions (Spark
// SparkContext.runJob/collect). A resolver borrows it only for its call. Plans
// and managed planning objects must never retain it. Returned local artifacts
// remain owned by this runner until the resolver returns. Fixed external-input
// Jobs may carry their own independent existing read lifecycle.
class PlanningJobExecutor {
public:
    virtual ~PlanningJobExecutor() = default;
    virtual DeliveredQueryResult run_job(CompiledQuery) = 0;
    virtual PreparedExchangeOutputs run_exchanges(CompiledQuery, const std::vector<uint32_t> &) {
        throw std::logic_error("Exchange preparation requires the SQL execution owner");
    }
    // Run a validated, fixed native Result computation for the caller's
    // cache generation. The caller retains unfinished release obligations on
    // an admission miss or exception.
    virtual bool run_cache_fill(CompiledQuery, DiskCacheGeneration &) {
        throw std::logic_error("cache preparation requires the SQL execution owner");
    }
};
} // namespace lemo
