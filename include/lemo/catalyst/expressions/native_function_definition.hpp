// Shared native adaptation of source PythonFunction identity. Apache 2.0.
#pragma once
#include "lemo/execution/planning_heap.hpp"
namespace lemo::catalyst {
// Function definition identity is independent of scalar/table result shape.
// This metadata interface has no evaluator, transport or runtime authority.
class NativeFunctionDefinition : public execution::PlanningHeapObject {
public:
    virtual bool equals(const NativeFunctionDefinition &) const = 0;
    virtual size_t hash_code() const = 0;
protected:
    explicit NativeFunctionDefinition(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::catalyst
