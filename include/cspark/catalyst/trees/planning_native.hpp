#pragma once

#include <memory>
#include <type_traits>
#include <utility>

namespace cspark::catalyst {

// Each owner supplies prepare(T)->T to rebuild a closed native value, then
// validate(const T&) for the exact retained domain. Unknown types have no hook.
template<class T> struct NativeQualification;
template<class T> class QualifiedNative;
template<class T> QualifiedNative<std::decay_t<T>> qualify_native(T &&value);

namespace native_detail {
template<class T, bool Inline = std::is_nothrow_move_constructible_v<T>, bool Copy = std::is_copy_constructible_v<T>>
class Storage;
template<class T, bool Copy> class Storage<T, true, Copy> {
public:
    explicit Storage(T &&value) noexcept : value_(std::move(value)) {}
    Storage(const Storage &) = default;
    Storage &operator=(const Storage &) = default;
    Storage(Storage &&) noexcept = default;
    Storage &operator=(Storage &&) noexcept(std::is_nothrow_move_assignable_v<T>) = default;
    const T &get() const noexcept { return value_; }
private:
    T value_;
};
template<class T> class Storage<T, false, true> {
public:
    explicit Storage(T &&value) : value_(std::make_unique<const T>(std::move_if_noexcept(value))) {}
    Storage(const Storage &other) : value_(std::make_unique<const T>(other.get())) {}
    Storage &operator=(const Storage &other) {
        if (this != &other) { auto prepared = std::make_unique<const T>(other.get()); value_ = std::move(prepared); }
        return *this;
    }
    Storage(Storage &&) noexcept = default;
    Storage &operator=(Storage &&) noexcept = default;
    const T &get() const noexcept { return *value_; }
private:
    std::unique_ptr<const T> value_;
};
template<class T> class Storage<T, false, false> {
public:
    explicit Storage(T &&value) : value_(std::make_unique<const T>(std::move(value))) {}
    Storage(const Storage &) = delete;
    Storage &operator=(const Storage &) = delete;
    Storage(Storage &&) noexcept = default;
    Storage &operator=(Storage &&) noexcept = default;
    const T &get() const noexcept { return *value_; }
private:
    std::unique_ptr<const T> value_;
};
} // namespace native_detail

template<class T> class QualifiedNative final {
    static_assert(std::is_nothrow_move_constructible_v<native_detail::Storage<T>>,
        "qualified native backing must move without throwing");
public:
    QualifiedNative(const QualifiedNative &) = default;
    QualifiedNative(QualifiedNative &&) noexcept = default;
    QualifiedNative &operator=(const QualifiedNative &) = default;
    QualifiedNative &operator=(QualifiedNative &&) noexcept(std::is_nothrow_move_assignable_v<native_detail::Storage<T>>) = default;
    const T &get() const noexcept { return value_.get(); }
private:
    template<class U> friend QualifiedNative<std::decay_t<U>> qualify_native(U &&);
    // Any allocation or throwing T move happens here, before managed allocation.
    explicit QualifiedNative(T &&value) : value_(std::move(value)) {}
    native_detail::Storage<T> value_;
};

template<class T> QualifiedNative<std::decay_t<T>> qualify_native(T &&value) {
    using Value = std::decay_t<T>;
    static_assert(std::is_same_v<decltype(NativeQualification<Value>::prepare(std::declval<Value>())), Value>,
                  "native prepare must produce its exact normalized value type");
    Value prepared = NativeQualification<Value>::prepare(Value(std::forward<T>(value)));
    static_assert(std::is_same_v<decltype(NativeQualification<Value>::validate(prepared)), void>,
                  "native validation must succeed or throw, never return an ignored bool");
    NativeQualification<Value>::validate(prepared);
    return QualifiedNative<Value>(std::move(prepared));
}

// Native container policies are a separately reviewed domain, not is_empty.
template<class T> struct PlanningNativePolicy : std::false_type {};

} // namespace cspark::catalyst
