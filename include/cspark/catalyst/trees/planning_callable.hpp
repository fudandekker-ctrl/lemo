#pragma once
#include "cspark/catalyst/trees/planning_fields.hpp"

namespace cspark::catalyst {
// Legacy native deferred containers cannot retain graph-local or managed values.
// Native-only values preserve the existing generic implementation.
template<class T> struct LegacyDeferredValueAllowed : std::true_type {};
template<class T> struct LegacyDeferredValueAllowed<PlanningBorrow<T>> : std::false_type {};
template<class T> struct LegacyDeferredValueAllowed<execution::PlanningRoot<T>> : std::false_type {};
template<class T> struct LegacyDeferredValueAllowed<cppgc::Member<T>> : std::false_type {};
template<class T> struct LegacyDeferredValueAllowed<FrameLocal<T>> : std::false_type {};
template<class T> struct LegacyDeferredValueAllowed<std::shared_ptr<T>>
    : std::bool_constant<!std::is_base_of_v<execution::PlanningHeapObject,std::remove_const_t<T>>> {};
template<class T,class A> struct LegacyDeferredValueAllowed<std::vector<T,A>> : LegacyDeferredValueAllowed<T> {};
template<class T> struct LegacyDeferredValueAllowed<std::optional<T>> : LegacyDeferredValueAllowed<T> {};
template<class A,class B> struct LegacyDeferredValueAllowed<std::pair<A,B>>
    : std::bool_constant<LegacyDeferredValueAllowed<A>::value && LegacyDeferredValueAllowed<B>::value> {};
template<class... T> struct LegacyDeferredValueAllowed<std::tuple<T...>>
    : std::bool_constant<(LegacyDeferredValueAllowed<T>::value && ...)> {};
// Persistent code is a bare function pointer. The sole capture representation
// is a closed, traced Stored field; Local captures exist only during invocation.
template<class Signature> class PlanningClosure;
template<class T> class PlanningIterator;
template<class T> class PlanningSequence;
template<class S> struct LegacyDeferredValueAllowed<PlanningClosure<S>> : std::false_type {};
template<class T> struct LegacyDeferredValueAllowed<PlanningIterator<T>> : std::false_type {};
template<class T> struct LegacyDeferredValueAllowed<PlanningSequence<T>> : std::false_type {};
template<class R, class... Args> class PlanningClosure<R(Args...)> {
public:
    class State : public execution::PlanningHeapObject {
    public:
        explicit State(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
        virtual R invoke(PlanningOwnerAccess &, Args...) = 0;
    };
    PlanningClosure() = default;
    explicit operator bool() const { return bool(state_); }
    explicit PlanningClosure(PlanningBorrow<State> state) : state_(std::move(state)) {}
    template<class Captures, class F> static PlanningClosure make(
            PlanningOwnerAccess &access, const Captures &captures, F function) {
        using Fn = R (*)(PlanningOwnerAccess &, const Captures &, Args...);
        static_assert(std::is_convertible_v<F, Fn>, "planning callback must be captureless with the exact signature");
        const Fn callback = function;
        if (!callback) throw std::invalid_argument("missing planning callback");
        using Stored = typename FieldCodec<Captures>::Stored;
        auto stored = FieldCodec<Captures>::store(access, captures);
        auto state = access.template make_local<Closed<Captures>>(std::move(stored), callback);
        return PlanningClosure(state);
    }
    R operator()(Args... args) const {
        if (!state_) throw std::invalid_argument("missing planning callback");
        auto access = execution::CurrentAccess::get();
        return state_->invoke(access, std::forward<Args>(args)...);
    }
    PlanningBorrow<State> state() const { return state_; }
private:
    template<class Captures> class Closed final : public State {
        using Stored = typename FieldCodec<Captures>::Stored;
        using Fn = R (*)(PlanningOwnerAccess &, const Captures &, Args...);
    public:
        Closed(PlanningOwnerAccess &access, Stored &&captures, Fn function) noexcept
            : State(access), fields_(std::tuple<Stored>(std::move(captures))), function_(function) {}
        R invoke(PlanningOwnerAccess &access, Args... args) override {
            const auto captures = FieldRead<Stored>::read(access, fields_.template get<0>());
            return function_(access, captures, std::forward<Args>(args)...);
        }
        void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    private:
        PlanningFields<Stored> fields_;
        Fn function_;
    };
    PlanningBorrow<State> state_;
};
// Distinct storage wrapper preserves the typed facade when reading a Member.
template<class Signature> struct PlanningClosureField {
    cppgc::Member<typename PlanningClosure<Signature>::State> state;
};
template<class S> struct PlanningFieldTraits<PlanningClosureField<S>> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *v, const PlanningClosureField<S> &x) { v->Trace(x.state); }
    static void pin_into(PlanningOwnerAccess &a, const PlanningClosureField<S> &x) { (void)a.local(x.state); }
};
template<class S> struct FieldCodec<PlanningClosure<S>> {
    using Stored = PlanningClosureField<S>;
    static Stored store(PlanningOwnerAccess &a, const PlanningClosure<S> &x) { return {a.member(x.state())}; }
};
template<class S> struct FieldRead<PlanningClosureField<S>> {
    using Local = PlanningClosure<S>;
    static Local read(PlanningOwnerAccess &a, const PlanningClosureField<S> &x) { return Local(a.local(x.state)); }
};
} // namespace cspark::catalyst
