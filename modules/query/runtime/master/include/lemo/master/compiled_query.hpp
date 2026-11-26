#pragma once
#include "lemo/plan/plan.hpp"
#include "lemo/master/execution_preparation.hpp"
#include "lemo/cluster/resources.hpp"
#include "lemo/common/cancellation.hpp"
#include <memory>
#include <functional>

namespace lemo {
// Query-owned cancellation check and blocking-wait notification. Resolvers must
// not retain it after return; subscriptions may only wake/cancel local waits.
using PlanningCheck = CancellationContext;
struct AdaptivePhysicalPlan;
struct NativeJobCompilation;
class NetworkCoordinator;
struct DeliveredQueryResult;
enum class QueryResultDelivery;
class ResultActionFactory;
class NativeSubqueryPreparationBuilder;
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
// Opaque resource lifecycle attachment: no table/transaction identity enters plans.
class ExecutionLifecycle {
public:
    virtual ~ExecutionLifecycle() = default;
    virtual void bind(const std::string &query) = 0;
    virtual void before_dispatch(const SchedulingWorker &) = 0;
    virtual void execution_started() = 0;
    virtual void local_drained() = 0;
    virtual void finish(bool success) = 0;
};
// Execution bytes remain a value. This query-local compilation attachment is
// never encoded in a Task, diagnostic plan or selected-output definition.
struct CompiledQuery : ExecutionPlan {
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive;
    std::shared_ptr<const ExecutionPlanValidation> validation;
    ExecutionPreparationFactory preparation;
    std::shared_ptr<ExecutionLifecycle> lifecycle;
    std::shared_ptr<const NativeJobCompilation> native_job;
    std::shared_ptr<const ResultActionFactory> result_action_factory;
    std::shared_ptr<const NativeSubqueryPreparation> subquery_preparation;
    CompiledQuery(ExecutionPlan plan) : ExecutionPlan(std::move(plan)) {}

    QueryExecutionDefinition bind_execution(const std::string &query) && {
        auto snapshot = make_plan_snapshot_from_validation(std::move(static_cast<ExecutionPlan &>(*this)),
            query, validation);
        return {std::move(snapshot), std::move(adaptive), std::move(preparation), std::move(native_job),
            std::move(result_action_factory), {}};
    }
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
};
} // namespace lemo
