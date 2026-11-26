// Planning-domain adaptation of Spark 4.0.1 LazyTry/ExtendedAnalysisException.
#pragma once
#include "lemo/catalyst/analysis/planning_failure_fields.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <exception>
#include <memory>

namespace lemo::catalyst {
class LogicalPlan;
class AnyTreeNode;
class PlanningFailure;

// Copyable external facade only. Its native envelope owns one actual record
// Root and a same-owner dispatcher; managed caches must never store this type.
class PlanningFailureHandle final {
    struct Envelope;
public:
    PlanningFailureHandle() = default;
    explicit operator bool() const noexcept { return bool(envelope_); }
    uint64_t identity() const;
    PlanningFailureKind kind() const;
    std::optional<PlanningFailureValue> snapshot() const;
    std::string simple_message() const;
    std::string formatted_message() const;
    execution::PlanningRoot<const LogicalPlan> plan() const;
    PlanningFailureHandle cause() const;
    std::vector<PlanningFailureHandle> suppressed() const;
    [[noreturn]] void rethrow() const;
private:
    friend class PlanningFailure;
    explicit PlanningFailureHandle(std::shared_ptr<Envelope> envelope) : envelope_(std::move(envelope)) {}
    execution::PlanningBorrow<const PlanningFailure> local(execution::PlanningOwnerAccess &) const;
    execution::PlanningDispatcher owner() const;
    std::shared_ptr<Envelope> envelope_;
};

// Explicit typed adapters live in their owning higher layer. The foundational
// record only calls this interface and stores a capture-free rethrow function.
class PlanningFailureSource {
public:
    virtual ~PlanningFailureSource() = default;
    virtual bool is_exact_failure_source() const noexcept = 0;
    virtual execution::PlanningBorrow<const PlanningFailure> capture_into(execution::PlanningOwnerAccess &) const = 0;
};
struct PlanningFailureAdapter {
    using Rethrow = void (*)(PlanningFailureHandle);
    PlanningFailureKind kind;
    Rethrow rethrow;
};
template<> struct PlanningFieldTraits<PlanningFailureAdapter> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const PlanningFailureAdapter &) noexcept {}
    static void pin_into(execution::PlanningOwnerAccess &, const PlanningFailureAdapter &) noexcept {}
};

// A closed native-error attachment, never a generic exception_ptr field. Only
// the reviewed graph-free native adapters can create this value.
class NativePlanningError final {
public:
    const std::exception_ptr &exception() const noexcept { return exception_; }
private:
    friend class PlanningFailure;
    friend struct NativeQualification<NativePlanningError>;
    explicit NativePlanningError(std::exception_ptr error) noexcept : exception_(std::move(error)) {}
    NativePlanningError(std::exception_ptr error, PlanningNativeErrorWitness witness) noexcept
        : exception_(std::move(error)), witness_(std::move(witness)) {}
    std::exception_ptr exception_;
    std::optional<PlanningNativeErrorWitness> witness_;
};
template<> struct NativeQualification<NativePlanningError> {
    static NativePlanningError prepare(NativePlanningError value);
    static void validate(const NativePlanningError &);
};
template<> struct PlanningFieldTraits<PlanningFailureValue> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const PlanningFailureValue &) noexcept {}
    static void pin_into(execution::PlanningOwnerAccess &, const PlanningFailureValue &) noexcept {}
};

class PlanningFailure final : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const PlanningFailure>;
    using ActualPtr = execution::PlanningBorrow<const AnyTreeNode>;
    static Ptr capture_current(execution::PlanningOwnerAccess &);
    static Ptr capture(execution::PlanningOwnerAccess &, std::exception_ptr);
    static Ptr capture_native(execution::PlanningOwnerAccess &, std::exception_ptr,
        const PlanningNativeErrorWitness &);
    static Ptr from_fields(execution::PlanningOwnerAccess &, PlanningFailureValue, ActualPtr, Ptr,
        PlanningFailureAdapter, std::vector<Ptr> suppressed = {});
    static Ptr with_plan(execution::PlanningOwnerAccess &, Ptr, ActualPtr, PlanningFailureAdapter);
    static Ptr import_handle(execution::PlanningOwnerAccess &, const PlanningFailureHandle &);
    static PlanningFailureHandle export_handle(execution::PlanningOwnerAccess &, Ptr);
    [[noreturn]] static void rethrow(execution::PlanningOwnerAccess &, Ptr);
    uint64_t identity() const { return fields_.get<0>(); }
    PlanningFailureKind kind() const;
    bool matches_native_exception(const std::exception_ptr &) const noexcept;
    const std::optional<PlanningFailureValue> &value() const { return fields_.get<1>(); }
    const std::string &simple_message() const { return fields_.get<2>(); }
    ActualPtr actual() const;
    Ptr cause() const;
    std::vector<Ptr> suppressed() const;
    void Trace(cppgc::Visitor *) const override;
private:
    friend struct NodeFactory<PlanningFailure>;
    friend class PlanningFailureHandle;
    using Stored = PlanningFields<uint64_t, std::optional<PlanningFailureValue>, std::string,
        cppgc::Member<const AnyTreeNode>, cppgc::Member<const PlanningFailure>,
        std::optional<QualifiedNative<NativePlanningError>>, std::optional<PlanningFailureAdapter>,
        std::vector<cppgc::Member<const PlanningFailure>>>;
    using GCArgs = std::tuple<uint64_t, std::optional<PlanningFailureValue>, std::string,
        cppgc::Member<const AnyTreeNode>, cppgc::Member<const PlanningFailure>,
        std::optional<QualifiedNative<NativePlanningError>>, std::optional<PlanningFailureAdapter>,
        std::vector<cppgc::Member<const PlanningFailure>>>;
    struct Prepared { GCArgs args; };
    static Prepared prepare(execution::PlanningOwnerAccess &, std::optional<PlanningFailureValue>,
        std::string, ActualPtr, Ptr, std::optional<QualifiedNative<NativePlanningError>>, std::optional<PlanningFailureAdapter>,
        std::vector<Ptr> suppressed = {});
public:
    PlanningFailure(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args)) {}
private:
    Stored fields_;
};
} // namespace lemo::catalyst
