#pragma once
#include "lemo/catalyst/trees/planning_native.hpp"
#include "lemo/common/cancelled.hpp"
#include <typeinfo>
#include <exception>
#include <memory>
#include <type_traits>
#include <stdexcept>

namespace lemo::catalyst {
template<class Exact> class PlanningNativeError;
class PlanningFailure;
class NativePlanningError;
// Separate from NativeQualification: that protocol may prepare a safe copy.
// Here allows() must certify the original thrown object's entire payload.
// There is deliberately no default eligibility or engine/base specialization.
template<class Exact> struct ExternalPlanningNativeErrorQualification;
// Exact Cancelled owns only runtime_error text. Share this existing native
// materialization qualification with AQE eager cleanup; generic planning
// capture still propagates cancellation instead of caching it.
template<> struct ExternalPlanningNativeErrorQualification<lemo::Cancelled> {
    static bool allows(const lemo::Cancelled &) { return true; }
};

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
    static bool is_exact_exception(const std::exception &source) noexcept {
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
// This native value can be minted only by authenticating an original runtime
// exception. It is not itself an admitted planning field or generic eptr leaf.
class PlanningNativeErrorWitness final {
public:
    PlanningNativeErrorWitness(const PlanningNativeErrorWitness &) noexcept = default;
    PlanningNativeErrorWitness(PlanningNativeErrorWitness &&) noexcept = default;
    PlanningNativeErrorWitness &operator=(const PlanningNativeErrorWitness &) noexcept = default;
    PlanningNativeErrorWitness &operator=(PlanningNativeErrorWitness &&) noexcept = default;
    template<class Exact> static PlanningNativeErrorWitness certify(std::exception_ptr error) {
        static_assert(std::is_base_of_v<std::exception, Exact> && std::is_same_v<Exact, std::remove_cv_t<Exact>>,
            "external native certification requires an exact standard exception type");
        static_assert(std::is_same_v<decltype(ExternalPlanningNativeErrorQualification<Exact>::allows(
            std::declval<const Exact &>())), bool>, "external qualification must review the original object and return bool");
        if (!error) throw std::invalid_argument("external native certification requires an actual exception");
        try { std::rethrow_exception(error); }
        catch (const std::exception &original) {
            if (!PlanningNativeErrorAdapter<Exact>::is_exact_exception(original) ||
                !ExternalPlanningNativeErrorQualification<Exact>::allows(dynamic_cast<const Exact &>(original))) throw;
            return PlanningNativeErrorWitness(std::move(error), &typeid(original), dynamic_cast<const void *>(&original),
                +[](const std::exception &current) {
                    return PlanningNativeErrorAdapter<Exact>::is_exact_exception(current) &&
                        ExternalPlanningNativeErrorQualification<Exact>::allows(dynamic_cast<const Exact &>(current));
                });
        }
    }
private:
    friend class PlanningFailure;
    friend struct NativeQualification<NativePlanningError>;
    using Revalidate = bool (*)(const std::exception &);
    PlanningNativeErrorWitness(std::exception_ptr error, const std::type_info *type, const void *object,
            Revalidate revalidate) noexcept
        : error_(std::move(error)), type_(type), object_(object), revalidate_(revalidate) {}
    void validate(const std::exception_ptr &) const;
    std::exception_ptr error_;
    const std::type_info *type_;
    const void *object_;
    Revalidate revalidate_;
};
} // namespace lemo::catalyst
