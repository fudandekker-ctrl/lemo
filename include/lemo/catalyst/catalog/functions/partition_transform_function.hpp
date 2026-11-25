// Spark 4.0.1 connector/catalog/functions/{ScalarFunction,ReducibleFunction,Reducer}.java.
// Apache-2.0; 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/catalog/functions/function.hpp"
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"

namespace lemo::catalyst {

// Exact typed source UnsupportedOperationException boundary. Missing function
// metadata may disable reported partitioning; unrelated errors must propagate.
class UnsupportedFunctionOperation : public std::logic_error {
public:
    using std::logic_error::logic_error;
};

// JVM invoke/produceResult reflection is adapted to the existing native scalar
// binding boundary. Merely being a BoundFunction never promises row evaluation.
class ScalarFunction : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~ScalarFunction() = default;
    virtual PlanningBorrow<const NativeScalarFunction> native_definition() const = 0;
};

class Reducer : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const Reducer>;
    // Source reduce(I): only the existing native scalar mechanism may compute
    // values. This planning role does not introduce a C++ reduction kernel.
    virtual PlanningBorrow<const NativeScalarFunction> native_definition() const = 0;
protected:
    explicit Reducer(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

class ReducibleFunction : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~ReducibleFunction() = default;
    virtual Reducer::Ptr reducer(int32_t, const ReducibleFunction &, int32_t) const {
        throw UnsupportedFunctionOperation("parameterized function reduction unsupported");
    }
    virtual Reducer::Ptr reducer(const ReducibleFunction &) const {
        throw UnsupportedFunctionOperation("function reduction unsupported");
    }
};

} // namespace lemo::catalyst
