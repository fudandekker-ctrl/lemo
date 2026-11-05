#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/master/execution_preparation.hpp"
#include <memory>
#include <functional>

namespace cspark {
// Synchronous planning boundary check. Resolvers must not retain it after return.
using PlanningCheck = std::function<void()>;
struct AdaptivePhysicalPlan;
// Execution bytes remain a value. This query-local compilation attachment is
// never encoded in a Task, diagnostic plan or selected-output definition.
struct CompiledQuery : ExecutionPlan {
    std::shared_ptr<const AdaptivePhysicalPlan> adaptive;
    std::shared_ptr<const ExecutionPlanValidation> validation;
    ExecutionPreparationFactory preparation;
    CompiledQuery(ExecutionPlan plan) : ExecutionPlan(std::move(plan)) {}
};
} // namespace cspark
