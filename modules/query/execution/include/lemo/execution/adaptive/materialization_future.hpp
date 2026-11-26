#pragma once

#include "lemo/catalyst/trees/planning_native.hpp"
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include <any>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <utility>

namespace lemo::execution::adaptive {
class MaterializationOutcome;
class MaterializationProducerGuard;
class MaterializationHandle;
class QueryStageExec;
class ResultQueryStageSubmission;
class ResultQueryStageExec;
class ShuffleQueryStageCompletion;

// Native wake-up only. The source factory issues this state; neither a result,
// an exception, nor a planning root is stored in the promise's shared state.
class NativeMaterializationSignal final {
    struct State;
public:
    NativeMaterializationSignal() = default;
    static NativeMaterializationSignal create();
    bool valid() const noexcept { return bool(state_); }
    bool ready() const;
    bool same_source(const NativeMaterializationSignal &other) const noexcept {
        return state_ && state_ == other.state_;
    }
private:
    friend class MaterializationOutcome;
    friend class MaterializationHandle;
    std::future_status wait_for(std::chrono::nanoseconds) const;
    void wait() const;
    explicit NativeMaterializationSignal(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}
    void notify() const;
    std::shared_ptr<State> state_;
};

// The erased backing is created here exclusively from an exact, reviewed
// native value. Copies share that backing rather than copying the payload.
class NativeMaterializationResult final {
public:
    template<class T> static NativeMaterializationResult from(catalyst::QualifiedNative<T> value) {
        return NativeMaterializationResult(std::make_shared<const std::any>(value.get()));
    }
    template<class T> const T *get_if() const noexcept { return std::any_cast<T>(value_.get()); }
    template<class T> const T &get() const {
        if (!value_) throw std::bad_any_cast();
        return std::any_cast<const T &>(*value_);
    }
    bool valid() const noexcept { return bool(value_); }
    bool same_instance(const NativeMaterializationResult &other) const noexcept { return value_ == other.value_; }
private:
    explicit NativeMaterializationResult(std::shared_ptr<const std::any> value) noexcept : value_(std::move(value)) {}
    std::shared_ptr<const std::any> value_;
};

class MaterializationOutcome final : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const MaterializationOutcome>;
    static Ptr from_signal(PlanningOwnerAccess &, NativeMaterializationSignal, catalyst::PlanningFailure::Ptr closed_failure);
    bool ready() const { return ready_; }
    NativeMaterializationResult get_ready() const;
    NativeMaterializationSignal signal() const { return fields_.get<0>().get(); }
    catalyst::PlanningFailure::Ptr failure() const;
    void Trace(cppgc::Visitor *) const override;
private:
    friend struct catalyst::NodeFactory<MaterializationOutcome>;
    friend class MaterializationProducerGuard;
    friend class ShuffleQueryStageCompletion;
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativeMaterializationSignal>,
        cppgc::Member<const catalyst::PlanningFailure>>;
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &, NativeMaterializationSignal, catalyst::PlanningFailure::Ptr);
    void success(PlanningOwnerAccess &, NativeMaterializationResult) const;
    void fail(PlanningOwnerAccess &, catalyst::PlanningFailure::Ptr) const;
    void close(PlanningOwnerAccess &) const;
public:
    MaterializationOutcome(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args)) {}
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<NativeMaterializationSignal>,
        cppgc::Member<const catalyst::PlanningFailure>> fields_;
    mutable std::optional<catalyst::QualifiedNative<NativeMaterializationResult>> result_;
    mutable cppgc::Member<const catalyst::PlanningFailure> failure_;
    mutable bool ready_ = false;
};

// The AQE event owner writes these cells. Submission readiness alone does not
// make a stage materialized, and reuse shares these exact cells independently.
class MaterializationPublication final : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const MaterializationPublication>;
    static Ptr create(PlanningOwnerAccess &);
    bool has_result() const noexcept { return bool(result_); }
    bool has_failed() const noexcept { return bool(failure_); }
    NativeMaterializationResult result() const;
    catalyst::PlanningFailure::Ptr failure() const;
    void Trace(cppgc::Visitor *) const override;
private:
    friend struct catalyst::NodeFactory<MaterializationPublication>;
    friend class QueryStageExec;
    friend class ShuffleQueryStageCompletion;
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &) { return {{}}; }
    void publish_result(NativeMaterializationResult) const;
    friend class ResultQueryStageExec;
    NativeMaterializationResult take_result() const;
    void publish_failure(PlanningOwnerAccess &, catalyst::PlanningFailure::Ptr) const;
public:
    MaterializationPublication(PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
private:
    mutable std::optional<catalyst::QualifiedNative<NativeMaterializationResult>> result_;
    mutable cppgc::Member<const catalyst::PlanningFailure> failure_;
};

// This facade expires with its owner frame. It never waits for pending work.
class MaterializationFuture final {
public:
    MaterializationFuture() = default;
    explicit MaterializationFuture(MaterializationOutcome::Ptr outcome) : outcome_(std::move(outcome)) {}
    bool valid() const { return bool(outcome_); }
    bool ready() const;
    std::future_status wait_for(std::chrono::nanoseconds) const;
    NativeMaterializationResult get_ready() const;
    MaterializationOutcome::Ptr outcome() const { return outcome_; }
private:
    MaterializationOutcome::Ptr outcome_;
};

// An explicit external lease. Managed fields must never store this facade.
class MaterializationHandle final {
    struct Envelope;
public:
    MaterializationHandle() = default;
    static MaterializationHandle export_handle(PlanningOwnerAccess &, MaterializationOutcome::Ptr);
    bool valid() const noexcept { return bool(envelope_); }
    bool ready() const;
    void wait() const;
    std::future_status wait_for(std::chrono::nanoseconds) const;
    NativeMaterializationResult get_ready() const;
    NativeMaterializationResult get() const;
private:
    friend class ResultQueryStageSubmission;
    friend class MaterializationProducerGuard;
    MaterializationFuture owner_future(PlanningOwnerAccess &) const;
    explicit MaterializationHandle(std::shared_ptr<Envelope> value) : envelope_(std::move(value)) {}
    std::shared_ptr<Envelope> envelope_;
};

// The actual external source controller owns this guard. A native runtime or
// managed provider must not retain it. Destruction settles before dropping root.
class MaterializationProducerGuard final {
    struct Envelope;
public:
    MaterializationProducerGuard();
    static MaterializationProducerGuard create(PlanningOwnerAccess &, MaterializationOutcome::Ptr);
    static MaterializationProducerGuard create(PlanningOwnerAccess &, const MaterializationHandle &, NativeMaterializationSignal expected_source);
    ~MaterializationProducerGuard();
    MaterializationProducerGuard(MaterializationProducerGuard &&) noexcept;
    MaterializationProducerGuard &operator=(MaterializationProducerGuard &&) noexcept;
    MaterializationProducerGuard(const MaterializationProducerGuard &) = delete;
    MaterializationProducerGuard &operator=(const MaterializationProducerGuard &) = delete;
    void success(NativeMaterializationResult) const;
    void failure(catalyst::PlanningFailureHandle) const;
    void close();
private:
    explicit MaterializationProducerGuard(std::shared_ptr<Envelope> value);
    std::shared_ptr<Envelope> envelope_;
};
}

namespace lemo::catalyst {
template<> struct NativeQualification<execution::adaptive::NativeMaterializationSignal> {
    static execution::adaptive::NativeMaterializationSignal prepare(execution::adaptive::NativeMaterializationSignal value) { return value; }
    static void validate(const execution::adaptive::NativeMaterializationSignal &);
};
template<> struct NativeQualification<execution::adaptive::NativeMaterializationResult> {
    static execution::adaptive::NativeMaterializationResult prepare(execution::adaptive::NativeMaterializationResult value) { return value; }
    static void validate(const execution::adaptive::NativeMaterializationResult &value) {
        if (!value.valid()) throw std::invalid_argument("invalid native materialization result");
    }
};
}

namespace lemo::execution {
template<> struct PlanningOwnerResultTraits<adaptive::NativeMaterializationResult> : std::true_type {};
}
