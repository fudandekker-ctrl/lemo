#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/master/execution_preparation.hpp"
#include "cspark/master/resources.hpp"
#include <memory>
#include <functional>

namespace cspark {
// Synchronous planning boundary check. Resolvers must not retain it after return.
using PlanningCheck = std::function<void()>;
struct AdaptivePhysicalPlan;
struct NativeJobCompilation;
// Query-bound execution input. The plan snapshot and its compilation
// attachments travel together when the service hands off to the coordinator.
struct QueryExecutionDefinition {
    std::shared_ptr<const ExecutionPlanSnapshot> plan;
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive;
    ExecutionPreparationFactory preparation;
    std::shared_ptr<const NativeJobCompilation> native_job;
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
    CompiledQuery(ExecutionPlan plan) : ExecutionPlan(std::move(plan)) {}

    QueryExecutionDefinition bind_execution(const std::string &query) && {
        auto snapshot = make_plan_snapshot_from_validation(std::move(static_cast<ExecutionPlan &>(*this)),
            query, validation);
        return {std::move(snapshot), std::move(adaptive), std::move(preparation), std::move(native_job)};
    }
};
} // namespace cspark
