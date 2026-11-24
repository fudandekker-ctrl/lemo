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
// A reviewed leaf in an existing exception hierarchy overrides the same
// Source virtuals through this adapter. It never adds a second Source base.
template<class Exact> struct PlanningNativeErrorAdapter final {
    static bool is_exact(const PlanningNativeErrorSource &source) noexcept {
        return typeid(source) == typeid(Exact);
    }
    static void validate(const PlanningNativeErrorSource &source) {
        if (!is_exact(source)) throw std::bad_cast();
        NativeQualification<Exact>::validate(dynamic_cast<const Exact &>(source));
    }
};
template<class Exact> class PlanningNativeError : public PlanningNativeErrorSource {
public:
    bool is_exact_native_type() const noexcept override { return PlanningNativeErrorAdapter<Exact>::is_exact(*this); }
    void validate_native_error() const override { PlanningNativeErrorAdapter<Exact>::validate(*this); }
protected:
    PlanningNativeError() = default;
};
} // namespace cspark::catalyst
