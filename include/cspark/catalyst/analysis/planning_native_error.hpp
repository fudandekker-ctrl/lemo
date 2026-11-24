#pragma once
#include "cspark/catalyst/trees/planning_native.hpp"
#include <typeinfo>

namespace cspark::catalyst {
template<class Exact> class PlanningNativeError;

// Native planning errors opt in at their owning concrete type. The private
// constructor prevents an arbitrary payload from implementing this interface;
// the CRTP adapter also rejects unreviewed derived types of a reviewed error.
class PlanningNativeErrorSource {
public:
    virtual ~PlanningNativeErrorSource() = default;
    virtual bool is_exact_native_type() const noexcept = 0;
    virtual void validate_native_error() const = 0;
private:
    template<class Exact> friend class PlanningNativeError;
    PlanningNativeErrorSource() = default;
};
template<class Exact> class PlanningNativeError : public PlanningNativeErrorSource {
public:
    bool is_exact_native_type() const noexcept final { return typeid(*this) == typeid(Exact); }
    void validate_native_error() const final {
        if (!is_exact_native_type()) throw std::bad_cast();
        NativeQualification<Exact>::validate(static_cast<const Exact &>(*this));
    }
protected:
    PlanningNativeError() = default;
};
} // namespace cspark::catalyst
