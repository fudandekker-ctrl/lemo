#pragma once

#include <type_traits>
#include <utility>

namespace cspark::catalyst {

// Each attachment owner must define validate(const T&) for its closed domain.
// There is intentionally no blanket specialization for shared_ptr or interfaces.
template<class T> struct NativeQualification;
template<class T> class QualifiedNative;
template<class T> QualifiedNative<std::decay_t<T>> qualify_native(T &&value);

template<class T> class QualifiedNative final {
public:
    QualifiedNative(const QualifiedNative &) = default;
    QualifiedNative(QualifiedNative &&) noexcept(std::is_nothrow_move_constructible_v<T>) = default;
    QualifiedNative &operator=(const QualifiedNative &) = default;
    QualifiedNative &operator=(QualifiedNative &&) noexcept(std::is_nothrow_move_assignable_v<T>) = default;
    const T &get() const noexcept { return value_; }
private:
    template<class U> friend QualifiedNative<std::decay_t<U>> qualify_native(U &&);
    explicit QualifiedNative(T &&value) noexcept(std::is_nothrow_move_constructible_v<T>)
        : value_(std::move(value)) {}
    T value_;
};

template<class T> QualifiedNative<std::decay_t<T>> qualify_native(T &&value) {
    using Value = std::decay_t<T>;
    // Materialize first: validate the exact value that will become the field.
    Value prepared(std::forward<T>(value));
    static_assert(std::is_same_v<decltype(NativeQualification<Value>::validate(
        std::declval<const Value &>())), void>, "native qualification must validate or throw");
    NativeQualification<Value>::validate(prepared);
    return QualifiedNative<Value>(std::move(prepared));
}

// Native container policies are a separate, explicitly reviewed eligibility
// domain. An empty functor is not proof of a closed implementation.
template<class T> struct PlanningNativePolicy : std::false_type {};

} // namespace cspark::catalyst
