#pragma once

#include "lemo/catalyst/trees/planning_native.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <functional>
#include <memory>
#include <map>
#include <set>
#include <variant>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace lemo::catalyst {

using execution::PlanningBorrow;
using execution::PlanningOwnerAccess;

// A specialization describes the actual stored value, never a mirror of
// another owning field. Unknown fields and local wrappers are rejected.
template<class T, class Enable = void> struct PlanningFieldTraits {
    static constexpr bool allowed = false;
    static constexpr bool graph_free = false;
};

template<class T> struct PlanningFieldTraits<T, std::enable_if_t<
    std::is_arithmetic_v<T> || std::is_enum_v<T>>> {
    static constexpr bool allowed = true;
    static constexpr bool graph_free = true;
    static void trace(cppgc::Visitor *, const T &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const T &) noexcept {}
};

template<> struct PlanningFieldTraits<std::monostate> {
    static constexpr bool allowed = true;
    static constexpr bool graph_free = true;
    static void trace(cppgc::Visitor *, const std::monostate &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const std::monostate &) noexcept {}
};

template<class C> struct PlanningFieldTraits<std::basic_string<C, std::char_traits<C>, std::allocator<C>>> {
    static constexpr bool allowed = std::is_same_v<C, char> || std::is_same_v<C, char16_t> ||
                                    std::is_same_v<C, char32_t> || std::is_same_v<C, wchar_t>;
    static constexpr bool graph_free = true;
    static void trace(cppgc::Visitor *, const std::basic_string<C> &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const std::basic_string<C> &) noexcept {}
};

template<class T> struct PlanningFieldTraits<QualifiedNative<T>> {
    static constexpr bool allowed = true;
    static constexpr bool graph_free = true;
    static void trace(cppgc::Visitor *, const QualifiedNative<T> &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const QualifiedNative<T> &) noexcept {}
};

template<class T> struct PlanningFieldTraits<cppgc::Member<T>> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const cppgc::Member<T> &value) { visitor->Trace(value); }
    static void pin_into(PlanningOwnerAccess &access, const cppgc::Member<T> &value) {
        // Native Member storage is not a root. The current frame owns this pin.
        (void)access.local(value);
    }
};

template<class T> struct PlanningNativePolicy<std::allocator<T>> : std::true_type {};
template<class T> struct PlanningNativePolicy<std::equal_to<T>>
    : std::bool_constant<std::is_arithmetic_v<T> || std::is_enum_v<T> ||
                         std::is_same_v<T, std::string> || std::is_same_v<T, std::u16string>> {};
template<class T> struct PlanningNativePolicy<std::less<T>>
    : std::bool_constant<std::is_arithmetic_v<T> || std::is_enum_v<T> ||
                         std::is_same_v<T, std::string> || std::is_same_v<T, std::u16string>> {};
template<class T> struct PlanningNativePolicy<std::hash<T>>
    : std::bool_constant<std::is_arithmetic_v<T> || std::is_enum_v<T> ||
                         std::is_same_v<T, std::string> || std::is_same_v<T, std::u16string>> {};

template<class T, class A> struct PlanningFieldTraits<std::vector<T, A>> {
    static constexpr bool allowed = PlanningFieldTraits<T>::allowed && PlanningNativePolicy<A>::value;
    static void trace(cppgc::Visitor *visitor, const std::vector<T, A> &value) {
        static_assert(allowed, "unqualified planning vector field");
        for (const auto &item : value) PlanningFieldTraits<T>::trace(visitor, item);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::vector<T, A> &value) {
        static_assert(allowed, "unqualified planning vector field");
        for (const auto &item : value) PlanningFieldTraits<T>::pin_into(access, item);
    }
};

template<class T> struct PlanningFieldTraits<std::optional<T>> {
    static constexpr bool allowed = PlanningFieldTraits<T>::allowed;
    static void trace(cppgc::Visitor *visitor, const std::optional<T> &value) {
        static_assert(allowed, "unqualified optional planning field");
        if (value) PlanningFieldTraits<T>::trace(visitor, *value);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::optional<T> &value) {
        static_assert(allowed, "unqualified optional planning field");
        if (value) PlanningFieldTraits<T>::pin_into(access, *value);
    }
};

template<class A, class B> struct PlanningFieldTraits<std::pair<A, B>> {
    static constexpr bool allowed = PlanningFieldTraits<std::remove_const_t<A>>::allowed &&
                                    PlanningFieldTraits<B>::allowed;
    static void trace(cppgc::Visitor *visitor, const std::pair<A, B> &value) {
        static_assert(allowed, "unqualified pair planning field");
        PlanningFieldTraits<std::remove_const_t<A>>::trace(visitor, value.first);
        PlanningFieldTraits<B>::trace(visitor, value.second);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::pair<A, B> &value) {
        static_assert(allowed, "unqualified pair planning field");
        PlanningFieldTraits<std::remove_const_t<A>>::pin_into(access, value.first);
        PlanningFieldTraits<B>::pin_into(access, value.second);
    }
};

template<class... Ts> struct PlanningFieldTraits<std::tuple<Ts...>> {
    static constexpr bool allowed = (PlanningFieldTraits<Ts>::allowed && ...);
    static void trace(cppgc::Visitor *visitor, const std::tuple<Ts...> &value) {
        static_assert(allowed, "unqualified tuple planning field");
        std::apply([&](const auto &...item) {
            (PlanningFieldTraits<std::decay_t<decltype(item)>>::trace(visitor, item), ...);
        }, value);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::tuple<Ts...> &value) {
        static_assert(allowed, "unqualified tuple planning field");
        std::apply([&](const auto &...item) {
            (PlanningFieldTraits<std::decay_t<decltype(item)>>::pin_into(access, item), ...);
        }, value);
    }
};

template<class T, class C, class A> struct PlanningFieldTraits<std::set<T, C, A>> {
    static constexpr bool allowed = PlanningFieldTraits<T>::allowed &&
        PlanningNativePolicy<C>::value && PlanningNativePolicy<A>::value;
    static void trace(cppgc::Visitor *visitor, const std::set<T, C, A> &value) {
        static_assert(allowed, "unqualified ordered planning set or policy");
        for (const auto &item : value) PlanningFieldTraits<T>::trace(visitor, item);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::set<T, C, A> &value) {
        static_assert(allowed, "unqualified ordered planning set or policy");
        for (const auto &item : value) PlanningFieldTraits<T>::pin_into(access, item);
    }
};

template<class T, class H, class E, class A> struct PlanningFieldTraits<std::unordered_set<T, H, E, A>> {
    static constexpr bool allowed = PlanningFieldTraits<T>::allowed && PlanningNativePolicy<H>::value &&
                                    PlanningNativePolicy<E>::value && PlanningNativePolicy<A>::value;
    static void trace(cppgc::Visitor *visitor, const std::unordered_set<T, H, E, A> &value) {
        static_assert(allowed, "unqualified planning set or policy");
        for (const auto &item : value) PlanningFieldTraits<T>::trace(visitor, item);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::unordered_set<T, H, E, A> &value) {
        static_assert(allowed, "unqualified planning set or policy");
        for (const auto &item : value) PlanningFieldTraits<T>::pin_into(access, item);
    }
};

template<class K, class V, class H, class E, class A>
struct PlanningFieldTraits<std::unordered_map<K, V, H, E, A>> {
    using Item = std::pair<const K, V>;
    static constexpr bool allowed = PlanningFieldTraits<Item>::allowed && PlanningNativePolicy<H>::value &&
                                    PlanningNativePolicy<E>::value && PlanningNativePolicy<A>::value;
    static void trace(cppgc::Visitor *visitor, const std::unordered_map<K, V, H, E, A> &value) {
        static_assert(allowed, "unqualified planning map or policy");
        for (const auto &item : value) PlanningFieldTraits<Item>::trace(visitor, item);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::unordered_map<K, V, H, E, A> &value) {
        static_assert(allowed, "unqualified planning map or policy");
        for (const auto &item : value) PlanningFieldTraits<Item>::pin_into(access, item);
    }
};

template<class K, class V, class C, class A>
struct PlanningFieldTraits<std::map<K, V, C, A>> {
    using Item = std::pair<const K, V>;
    static constexpr bool allowed = PlanningFieldTraits<Item>::allowed &&
        PlanningNativePolicy<C>::value && PlanningNativePolicy<A>::value;
    static void trace(cppgc::Visitor *visitor, const std::map<K, V, C, A> &value) {
        static_assert(allowed, "unqualified ordered planning map or policy");
        for (const auto &item : value) PlanningFieldTraits<Item>::trace(visitor, item);
    }
    static void pin_into(PlanningOwnerAccess &access, const std::map<K, V, C, A> &value) {
        static_assert(allowed, "unqualified ordered planning map or policy");
        for (const auto &item : value) PlanningFieldTraits<Item>::pin_into(access, item);
    }
};

template<class... Ts> class PlanningFields final {
    static_assert((PlanningFieldTraits<Ts>::allowed && ...), "planning field has no closed descriptor");
    static_assert(std::is_nothrow_move_constructible_v<std::tuple<Ts...>>,
                  "managed field construction must only move without throwing");
public:
    explicit PlanningFields(std::tuple<Ts...> &&values) noexcept : values_(std::move(values)) {}
    template<std::size_t I> decltype(auto) get() & { return std::get<I>(values_); }
    template<std::size_t I> decltype(auto) get() const & { return std::get<I>(values_); }
    void Trace(cppgc::Visitor *visitor) const { PlanningFieldTraits<std::tuple<Ts...>>::trace(visitor, values_); }
private:
    std::tuple<Ts...> values_;
};

template<class... Ts> struct PlanningFieldTraits<PlanningFields<Ts...>> {
    static constexpr bool allowed = (PlanningFieldTraits<Ts>::allowed && ...);
    static void trace(cppgc::Visitor *visitor, const PlanningFields<Ts...> &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PlanningFields<Ts...> &value) {
        pin(access, value, std::index_sequence_for<Ts...>{});
    }
private:
    template<std::size_t... Is> static void pin(PlanningOwnerAccess &access,
        const PlanningFields<Ts...> &value, std::index_sequence<Is...>) {
        (PlanningFieldTraits<Ts>::pin_into(access, value.template get<Is>()), ...);
    }
};

template<class T> struct NodeFactory {
    template<class... Args> static PlanningBorrow<const T> make(PlanningOwnerAccess &access, Args &&...args) {
        auto prepared = T::prepare(access, std::forward<Args>(args)...);
        static_assert(std::is_nothrow_constructible_v<T, PlanningOwnerAccess &, typename T::GCArgs &&>,
                      "managed constructor and prepared move must not throw");
        if constexpr (std::is_same_v<std::decay_t<decltype(prepared)>, typename T::GCArgs>) {
            auto result = access.template make_local<T>(std::move(prepared));
            return access.template cast<const T>(result);
        } else {
            static_assert(std::is_same_v<std::decay_t<decltype(prepared.args)>, typename T::GCArgs>,
                          "private prepared wrapper must contain the node's exact GCArgs");
            auto result = access.template make_local<T>(std::move(prepared.args));
            return access.template cast<const T>(result);
        }
    }
};

// Local reads never expose a Member. Specialized family codecs may return a
// checked view instead of materializing these generic local containers.
template<class T, class Enable = void> struct FieldRead;
namespace field_detail {
template<class T, class = void> struct IsGraphFree : std::false_type {};
template<class T> struct IsGraphFree<T, std::void_t<decltype(PlanningFieldTraits<T>::graph_free)>>
    : std::bool_constant<PlanningFieldTraits<T>::allowed && PlanningFieldTraits<T>::graph_free> {};
}
template<class T> struct FieldRead<T, std::enable_if_t<field_detail::IsGraphFree<T>::value>> {
    using Local = T;
    static Local read(PlanningOwnerAccess &access, const T &value) {
        PlanningFieldTraits<T>::pin_into(access, value);
        return value;
    }
};
template<class T> struct FieldRead<cppgc::Member<T>, void> {
    using Local = PlanningBorrow<T>;
    static Local read(PlanningOwnerAccess &access, const cppgc::Member<T> &value) { return access.local(value); }
};
template<class T, class A> struct FieldRead<std::vector<T, A>, void> {
    using Local = std::vector<typename FieldRead<T>::Local>;
    static Local read(PlanningOwnerAccess &access, const std::vector<T, A> &value) {
        PlanningFieldTraits<std::vector<T, A>>::pin_into(access, value);
        Local result;
        result.reserve(value.size());
        for (const auto &item : value) result.push_back(FieldRead<T>::read(access, item));
        return result;
    }
};
template<class T> struct FieldRead<std::optional<T>, void> {
    using Local = std::optional<typename FieldRead<T>::Local>;
    static Local read(PlanningOwnerAccess &access, const std::optional<T> &value) {
        return value ? Local(FieldRead<T>::read(access, *value)) : Local();
    }
};
template<class A, class B> struct FieldRead<std::pair<A, B>, void> {
    using Local = std::pair<typename FieldRead<std::remove_const_t<A>>::Local, typename FieldRead<B>::Local>;
    static Local read(PlanningOwnerAccess &access, const std::pair<A, B> &value) {
        PlanningFieldTraits<std::pair<A, B>>::pin_into(access, value);
        return {FieldRead<std::remove_const_t<A>>::read(access, value.first), FieldRead<B>::read(access, value.second)};
    }
};
template<class... Ts> struct FieldRead<std::tuple<Ts...>, void> {
    using Local = std::tuple<typename FieldRead<Ts>::Local...>;
    static Local read(PlanningOwnerAccess &access, const std::tuple<Ts...> &value) {
        PlanningFieldTraits<std::tuple<Ts...>>::pin_into(access, value);
        return std::apply([&](const auto &...item) {
            return Local(FieldRead<std::decay_t<decltype(item)>>::read(access, item)...);
        }, value);
    }
};

// A native local envelope is deliberately not a field type. Its weak frame
// stamp expires independently of surviving copies; no envelope owns a heap.
template<class Stored> class FrameLocal final {
    static_assert(PlanningFieldTraits<Stored>::allowed, "local storage must have a closed descriptor");
    static_assert(std::is_nothrow_move_constructible_v<Stored>, "field publication must move without throwing");
public:
    template<class Checkpoint = std::nullptr_t>
    static FrameLocal load(PlanningOwnerAccess &access, const Stored &stored, Checkpoint checkpoint = nullptr) {
        PlanningFieldTraits<Stored>::pin_into(access, stored);
        if constexpr (!std::is_same_v<Checkpoint, std::nullptr_t>) checkpoint();
        // Pin every source edge before a possibly allocating/copying operation.
        Stored prepared(stored);
        if constexpr (!std::is_same_v<Checkpoint, std::nullptr_t>) checkpoint();
        return FrameLocal(access.frame_stamp(), std::move(prepared));
    }
    FrameLocal(const FrameLocal &other)
        : stamp_(other.checked_stamp()), stored_(*other.stored_) {}
    FrameLocal(FrameLocal &&other)
        : stamp_(other.checked_stamp()), stored_(std::move(*other.stored_)) { other.stored_.reset(); }
    FrameLocal &operator=(const FrameLocal &other) {
        auto access = execution::CurrentAccess::get();
        (void)checked(access);
        Stored prepared(other.checked(access));
        stored_.emplace(std::move(prepared));
        return *this;
    }
    FrameLocal &operator=(FrameLocal &&other) {
        auto access = execution::CurrentAccess::get();
        (void)checked(access);
        (void)other.checked(access);
        if (this != &other) {
            stored_.emplace(std::move(*other.stored_));
            other.stored_.reset();
        }
        return *this;
    }
    // Family implementations use this only behind checked value/view getters;
    // they must never publish this Stored reference to a graph consumer.
    const Stored &checked(PlanningOwnerAccess &access) const {
        access.check_frame(stamp_);
        if (!stored_) throw std::logic_error("planning local value was consumed");
        return *stored_;
    }
    Stored for_fields(PlanningOwnerAccess &access) && {
        (void)checked(access);
        Stored result(std::move(*stored_));
        stored_.reset();
        return result;
    }
private:
    FrameLocal(execution::PlanningFrameStamp stamp, Stored &&stored) noexcept
        : stamp_(std::move(stamp)), stored_(std::move(stored)) {}
    const execution::PlanningFrameStamp &checked_stamp() const {
        auto access = execution::CurrentAccess::get();
        (void)checked(access);
        return stamp_;
    }
    execution::PlanningFrameStamp stamp_;
    std::optional<Stored> stored_;
};

// Explicit family mappings between local wrappers and closed stored values.
// The primary is identity only for reviewed graph-free leaves. Families with
// graph-bearing local wrappers specialize this exact one-parameter interface.
template<class Local> struct FieldCodec {
    static_assert(field_detail::IsGraphFree<Local>::value,
                  "planning local value needs an explicit closed field codec");
    using Stored = Local;
    static Stored store(PlanningOwnerAccess &access, const Local &value) {
        (void)access.frame_stamp();
        return value;
    }
};

template<class T> struct FieldCodec<PlanningBorrow<T>> {
    using Stored = cppgc::Member<T>;
    static Stored store(PlanningOwnerAccess &access, const PlanningBorrow<T> &value) {
        return access.member(value);
    }
};

template<class T, class A> struct FieldCodec<std::vector<T, A>> {
    static_assert(PlanningNativePolicy<A>::value, "unqualified local vector allocator");
    using Element = FieldCodec<T>;
    using Stored = std::vector<typename Element::Stored>;
    static Stored store(PlanningOwnerAccess &access, const std::vector<T, A> &values) {
        (void)access.frame_stamp();
        Stored result;
        result.reserve(values.size());
        for (const auto &value : values) result.push_back(Element::store(access, value));
        return result;
    }
};

template<class T> struct FieldCodec<std::optional<T>> {
    using Element = FieldCodec<T>;
    using Stored = std::optional<typename Element::Stored>;
    static Stored store(PlanningOwnerAccess &access, const std::optional<T> &value) {
        (void)access.frame_stamp();
        return value ? Stored(Element::store(access, *value)) : Stored();
    }
};

template<class A, class B> struct FieldCodec<std::pair<A, B>> {
    using First = FieldCodec<std::remove_const_t<A>>;
    using Second = FieldCodec<B>;
    using Stored = std::pair<typename First::Stored, typename Second::Stored>;
    static Stored store(PlanningOwnerAccess &access, const std::pair<A, B> &value) {
        (void)access.frame_stamp();
        return {First::store(access, value.first), Second::store(access, value.second)};
    }
};

template<class... Ts> struct FieldCodec<std::tuple<Ts...>> {
    using Stored = std::tuple<typename FieldCodec<Ts>::Stored...>;
    static Stored store(PlanningOwnerAccess &access, const std::tuple<Ts...> &value) {
        (void)access.frame_stamp();
        return std::apply([&](const auto &...item) {
            return Stored(FieldCodec<std::decay_t<decltype(item)>>::store(access, item)...);
        }, value);
    }
};

} // namespace lemo::catalyst
