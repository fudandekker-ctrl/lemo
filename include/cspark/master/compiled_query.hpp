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
    CompiledQuery(ExecutionPlan plan) : ExecutionPlan(std::move(plan)) {}
};
} // namespace cspark
