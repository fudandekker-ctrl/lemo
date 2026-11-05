#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/master/execution_preparation.hpp"
#include <memory>

namespace cspark {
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
