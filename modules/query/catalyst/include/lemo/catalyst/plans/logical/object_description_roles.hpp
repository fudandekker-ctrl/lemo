// Apache Spark 4.0.1 object.scala/CatalystSerde metadata adaptation; Apache-2.0.
// Fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// These are graph-owned source references, not executable scalar functions,
// JVM Class objects, object rows or a second resource/runtime owner.
class IteratorMappingFunctionDescription : public execution::PlanningHeapObject {
protected: explicit IteratorMappingFunctionDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class ElementMappingFunctionDescription : public execution::PlanningHeapObject {
protected: explicit ElementMappingFunctionDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class GroupMappingFunctionDescription : public execution::PlanningHeapObject {
protected: explicit GroupMappingFunctionDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class CoGroupMappingFunctionDescription : public execution::PlanningHeapObject {
protected: explicit CoGroupMappingFunctionDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class ObjectClassDescription : public execution::PlanningHeapObject {
protected: explicit ObjectClassDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual bool is_primitive() const = 0;
    virtual bool equals(const ObjectClassDescription &other) const { return this == &other; }
    virtual size_t hash_code() const { return CurrentAccess::get().identity_hash(local_self<ObjectClassDescription>()); }
};
// Encoder ASTs only: no encode/decode methods or row/value transport format.
class ObjectEncoderPlan : public execution::PlanningHeapObject {
protected: explicit ObjectEncoderPlan(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual Expression::Ptr deserializer() const = 0;
    virtual std::vector<NamedExpressionPtr> named_expressions() const = 0;
    virtual PlanningBorrow<const ObjectClassDescription> runtime_class() const = 0;
    virtual const PlanSchema &schema() const = 0;
};
} // namespace lemo::catalyst
