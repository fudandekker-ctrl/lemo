// Native owner host for standalone cppgc, V8 12.4.254.21.
#pragma once
#include "lemo/execution/planning_owner_executor.hpp"
#include <cppgc/allocation.h>
#include <cppgc/garbage-collected.h>
#include <cppgc/member.h>
#include <cppgc/visitor.h>
#if !defined(CPPGC_SUPPORTS_OBJECT_NAMES) || !CPPGC_SUPPORTS_OBJECT_NAMES
#error "planning heap requires the pinned cppgc object-names ABI for concrete allocation callbacks"
#endif
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <string>
#include <type_traits>
#include <typeindex>
#include <typeinfo>
#include <vector>

namespace lemo::execution {
class PlanningOwnerAccess;
class PlanningHeapObject;
class CurrentAccess;
class PlanningFrameStamp;
class PlanningDispatcher;
class PlanningObjectIdentity;
template<class> class PlanningMemberView;
template<class T> class PlanningRoot;
template<class T> class PlanningBorrow;
namespace heap_detail {
class Control;
class DispatcherLease;
struct AccessFrame;
struct BorrowPin;
struct IdentityCell;
std::shared_ptr<Control> create_control();
void check_call(const std::shared_ptr<Control> &);
void run(const std::shared_ptr<Control> &, std::function<void(PlanningOwnerAccess &)>);
void collect(const std::shared_ptr<Control> &);
void close(const std::shared_ptr<Control> &);
std::shared_ptr<DispatcherLease> create_dispatcher(const std::shared_ptr<Control> &);
std::shared_ptr<Control> dispatcher_control(const std::shared_ptr<DispatcherLease> &);
void check_dispatcher_owner(const std::shared_ptr<DispatcherLease> &);
void release_native(const std::shared_ptr<DispatcherLease> &, std::function<void()>) noexcept;
void release_root(const std::shared_ptr<Control> &, uint64_t) noexcept;
std::shared_ptr<BorrowPin> pin_view(const std::shared_ptr<AccessFrame> &, const void *,
    bool (*matches)(PlanningHeapObject *, const void *));
void check_pin(const std::shared_ptr<BorrowPin> &);
void check_pin_in(const std::shared_ptr<AccessFrame> &, const std::shared_ptr<BorrowPin> &);
void check_pin_pair(const std::shared_ptr<BorrowPin> &, const std::shared_ptr<BorrowPin> &);
bool same_pin_identity(const std::shared_ptr<BorrowPin> &, const std::shared_ptr<BorrowPin> &);
void check_frame(const std::shared_ptr<AccessFrame> &);
const std::shared_ptr<Control> &control(const std::shared_ptr<AccessFrame> &);
cppgc::AllocationHandle &allocation(const std::shared_ptr<AccessFrame> &);
uint64_t add_root(const std::shared_ptr<AccessFrame> &, PlanningHeapObject *, bool borrow);
PlanningHeapObject *resolve(const std::shared_ptr<AccessFrame> &, const std::shared_ptr<Control> &, uint64_t);
bool owns(const std::shared_ptr<AccessFrame> &, const PlanningHeapObject *);
std::shared_ptr<AccessFrame> current_access_frame();
PlanningHeapObject *canonical(const std::shared_ptr<AccessFrame> &, const void *,
    bool (*matches)(PlanningHeapObject *, const void *));
PlanningHeapObject *pin_object(const std::shared_ptr<AccessFrame> &, const std::shared_ptr<BorrowPin> &);
void object_completed(void *, PlanningHeapObject *) noexcept;
std::weak_ptr<IdentityCell> object_identity(const std::shared_ptr<AccessFrame> &, PlanningHeapObject *);
bool matches_object_identity(const std::shared_ptr<AccessFrame> &, const std::weak_ptr<IdentityCell> &, PlanningHeapObject *);
// The native key map owns no Persistent or Control. Published service tokens
// refer to the same canonical root registry as external roots and frame pins.
class ServiceScope final {
public:
    ServiceScope(std::shared_ptr<AccessFrame>, std::type_index, std::string);
    ~ServiceScope() noexcept;
    ServiceScope(const ServiceScope &) = delete;
    ServiceScope &operator=(const ServiceScope &) = delete;
    PlanningHeapObject *existing() const noexcept { return existing_; }
    void publish(PlanningHeapObject *);
private:
    std::shared_ptr<AccessFrame> frame_;
    std::pair<std::type_index, std::string> key_;
    PlanningHeapObject *existing_ = nullptr;
    bool pending_ = false;
};
// Native preparation precedes cppgc allocation. Consuming its record in the
// managed base performs no allocation and cannot unwind through placement new.
class ConstructionScope final {
public:
    explicit ConstructionScope(std::shared_ptr<AccessFrame>);
    ~ConstructionScope() noexcept;
    ConstructionScope(const ConstructionScope &) = delete;
    ConstructionScope &operator=(const ConstructionScope &) = delete;
private:
    friend void *object_created(const std::shared_ptr<AccessFrame> &, PlanningHeapObject *) noexcept;
    const std::shared_ptr<AccessFrame> frame_;
    void *record_ = nullptr;
};
void *object_created(const std::shared_ptr<AccessFrame> &, PlanningHeapObject *) noexcept;
void object_destroyed(void *, PlanningHeapObject *) noexcept;
} // namespace heap_detail

// Non-final cppgc base: derived types override virtual Trace and trace every
// Member, including non-child caches/backlinks. Destructors must not allocate,
// resurrect roots, enter callbacks, or access other managed objects. All
// fallible payload preparation must precede make_root. Managed constructors
// consume prepared values without throwing or allocating; do not specialize
// cppgc construction traits to bypass this contract.
class PlanningHeapObject : public cppgc::GarbageCollected<PlanningHeapObject> {
public:
    virtual ~PlanningHeapObject() noexcept;
    virtual void Trace(cppgc::Visitor *) const {}
    PlanningHeapObject(const PlanningHeapObject &) = delete;
    PlanningHeapObject &operator=(const PlanningHeapObject &) = delete;
protected:
    explicit PlanningHeapObject(PlanningOwnerAccess &) noexcept;
    template<class T> PlanningBorrow<const T> local_self() const;
    template<class T> PlanningMemberView<T> member_view(const std::vector<cppgc::Member<T>> &) const;
    template<class T> PlanningMemberView<T> member_view(std::vector<cppgc::Member<T>> &&) const = delete;
    template<class T> PlanningMemberView<T> member_view(const std::vector<cppgc::Member<T>> &&) const = delete;
private:
    friend class PlanningOwnerAccess;
    void *const heap_record_;
};

// Opaque non-owning exact-object marker. It carries no graph address, frame,
// owner or lookup capability; a retired object's control block prevents ABA.
class PlanningObjectIdentity final {
public:
    PlanningObjectIdentity() = default;
    PlanningObjectIdentity(const PlanningObjectIdentity &) noexcept = default;
    PlanningObjectIdentity(PlanningObjectIdentity &&) noexcept = default;
    PlanningObjectIdentity &operator=(const PlanningObjectIdentity &) noexcept = default;
    PlanningObjectIdentity &operator=(PlanningObjectIdentity &&) noexcept = default;
private:
    friend class PlanningOwnerAccess;
    explicit PlanningObjectIdentity(std::weak_ptr<heap_detail::IdentityCell> cell) noexcept : cell_(std::move(cell)) {}
    std::weak_ptr<heap_detail::IdentityCell> cell_;
};

// External native token only. No managed pointer, dereference or cppgc handle
// crosses the owner boundary. Roots keep the native host alive until release.
template<class T> class PlanningRoot final {
public:
    PlanningRoot() = default;
    ~PlanningRoot() { reset(); }
    PlanningRoot(const PlanningRoot &) = delete;
    PlanningRoot &operator=(const PlanningRoot &) = delete;
    PlanningRoot(PlanningRoot &&other) noexcept
        : control_(std::move(other.control_)), token_(std::exchange(other.token_, 0)) {}
    PlanningRoot &operator=(PlanningRoot &&other) noexcept {
        if (this != &other) { reset(); control_ = std::move(other.control_); token_ = std::exchange(other.token_, 0); }
        return *this;
    }
    explicit operator bool() const noexcept { return token_ != 0; }
    void reset() noexcept {
        const auto token = std::exchange(token_, 0);
        auto control = std::move(control_);
        if (token) heap_detail::release_root(control, token);
    }
private:
    friend class PlanningOwnerAccess;
    PlanningRoot(std::shared_ptr<heap_detail::Control> owner, uint64_t token)
        : control_(std::move(owner)), token_(token) {}
    std::shared_ptr<heap_detail::Control> control_;
    uint64_t token_ = 0;
};

// Copyable owner-local lease. The native cell holds only a weak frame/slot;
// its real Persistent is owned by the frame until outermost callback exit.
// Escaped copies expire together and never keep the heap or a GC pin alive.
template<class T> class PlanningBorrow final {
public:
    using element_type = T;
    PlanningBorrow() = default;
    PlanningBorrow(std::nullptr_t) noexcept {}
    PlanningBorrow &operator=(std::nullptr_t) noexcept { reset(); return *this; }
    ~PlanningBorrow() = default;
    PlanningBorrow(const PlanningBorrow &other) {
        if (other.pin_) heap_detail::check_pin(other.pin_);
        pin_ = other.pin_; pointer_ = other.pointer_;
    }
    PlanningBorrow(PlanningBorrow &&other) {
        if (other.pin_) heap_detail::check_pin(other.pin_);
        pin_ = std::move(other.pin_); pointer_ = std::exchange(other.pointer_, nullptr);
    }
    PlanningBorrow &operator=(const PlanningBorrow &other) {
        if (this == &other) { if (pin_) heap_detail::check_pin(pin_); return *this; }
        heap_detail::check_pin_pair(pin_, other.pin_);
        pin_ = other.pin_; pointer_ = other.pointer_; return *this;
    }
    PlanningBorrow &operator=(PlanningBorrow &&other) {
        if (this == &other) { if (pin_) heap_detail::check_pin(pin_); return *this; }
        heap_detail::check_pin_pair(pin_, other.pin_);
        pin_ = std::move(other.pin_); pointer_ = std::exchange(other.pointer_, nullptr); return *this;
    }
    template<class U, std::enable_if_t<!std::is_same_v<T, U> && std::is_convertible_v<U *, T *>, int> = 0>
    PlanningBorrow(const PlanningBorrow<U> &other) {
        if (other.pin_) heap_detail::check_pin(other.pin_);
        pin_ = other.pin_; pointer_ = other.pointer_;
    }
    template<class U, std::enable_if_t<!std::is_same_v<T, U> && std::is_convertible_v<U *, T *>, int> = 0>
    PlanningBorrow(PlanningBorrow<U> &&other) {
        if (other.pin_) heap_detail::check_pin(other.pin_);
        pin_ = std::move(other.pin_); pointer_ = std::exchange(other.pointer_, nullptr);
    }
    template<class U, std::enable_if_t<!std::is_same_v<T, U> && std::is_convertible_v<U *, T *>, int> = 0>
    PlanningBorrow &operator=(const PlanningBorrow<U> &other) {
        heap_detail::check_pin_pair(pin_, other.pin_);
        pin_ = other.pin_; pointer_ = other.pointer_; return *this;
    }
    template<class U, std::enable_if_t<!std::is_same_v<T, U> && std::is_convertible_v<U *, T *>, int> = 0>
    PlanningBorrow &operator=(PlanningBorrow<U> &&other) {
        heap_detail::check_pin_pair(pin_, other.pin_);
        pin_ = std::move(other.pin_); pointer_ = std::exchange(other.pointer_, nullptr); return *this;
    }
    void reset() noexcept { pin_.reset(); pointer_ = nullptr; }
    explicit operator bool() const {
        if (!pin_) return false;
        heap_detail::check_pin(pin_); return true;
    }
    bool operator==(std::nullptr_t) const { return !static_cast<bool>(*this); }
    bool operator!=(std::nullptr_t) const { return static_cast<bool>(*this); }
    friend bool operator==(std::nullptr_t, const PlanningBorrow &value) { return value == nullptr; }
    friend bool operator!=(std::nullptr_t, const PlanningBorrow &value) { return value != nullptr; }
    T *operator->() const {
        if (!pin_) throw std::logic_error("empty planning borrow");
        heap_detail::check_pin(pin_); return pointer_;
    }
    T &operator*() const { return *operator->(); }
    template<class U> bool operator==(const PlanningBorrow<U> &other) const {
        return heap_detail::same_pin_identity(pin_, other.pin_);
    }
    template<class U> bool operator!=(const PlanningBorrow<U> &other) const { return !(*this == other); }
private:
    friend class PlanningOwnerAccess;
    friend class CurrentAccess;
    template<class> friend class PlanningBorrow;
    PlanningBorrow(std::shared_ptr<heap_detail::BorrowPin> pin, T *pointer)
        : pin_(std::move(pin)), pointer_(pointer) {}
    std::shared_ptr<heap_detail::BorrowPin> pin_;
    T *pointer_ = nullptr;
};

namespace heap_detail {
template<class T> struct BorrowElement;
template<class T> struct BorrowElement<PlanningBorrow<T>> { using type = T; };
template<class To, class From> using EnableView = std::enable_if_t<
    (std::is_base_of_v<PlanningHeapObject, std::remove_const_t<To>> ||
     std::is_base_of_v<cppgc::GarbageCollectedMixin, std::remove_const_t<To>>) &&
    !std::is_volatile_v<To> && !std::is_volatile_v<From> &&
    (!std::is_const_v<From> || std::is_const_v<To>), int>;
} // namespace heap_detail

// Weak native identity only: retaining a stamp cannot extend its callback frame.
class PlanningFrameStamp final {
public:
    PlanningFrameStamp() = default;
private:
    friend class PlanningOwnerAccess;
    explicit PlanningFrameStamp(const std::shared_ptr<heap_detail::AccessFrame> &frame) : frame_(frame) {}
    std::weak_ptr<heap_detail::AccessFrame> frame_;
};

class PlanningOwnerAccess final {
public:
    PlanningDispatcher dispatcher() const;
    PlanningOwnerAccess(const PlanningOwnerAccess &) = delete;
    PlanningOwnerAccess &operator=(const PlanningOwnerAccess &) = delete;
    PlanningFrameStamp frame_stamp() const {
        heap_detail::check_frame(frame_);
        return PlanningFrameStamp(frame_);
    }
    void check_frame(const PlanningFrameStamp &stamp) const {
        heap_detail::check_frame(frame_);
        if (stamp.frame_.lock() != frame_) throw std::logic_error("planning local value belongs to another callback frame");
    }
    template<class T, class... Args, std::enable_if_t<
        !std::is_const_v<T> && std::is_base_of_v<PlanningHeapObject, T> &&
        std::is_nothrow_constructible_v<T, PlanningOwnerAccess &, Args &&...>, int> = 0>
    PlanningRoot<T> make_root(Args &&...args) {
        return root_object(construct<T>(std::forward<Args>(args)...));
    }
    template<class T, class... Args, std::enable_if_t<
        !std::is_const_v<T> && std::is_base_of_v<PlanningHeapObject, T> &&
        std::is_nothrow_constructible_v<T, PlanningOwnerAccess &, Args &&...>, int> = 0>
    PlanningBorrow<T> make_local(Args &&...args) {
        return local_object(construct<T>(std::forward<Args>(args)...));
    }
    // Per-heap service roots have no external token/Control ownership cycle.
    // Factories run immediately only on a miss; neither factory nor captures
    // are stored in the service registry.
    template<class T, class Factory>
    PlanningBorrow<const T> host_service(std::string native_key, Factory &&factory) {
        static_assert(!std::is_const_v<T> && !std::is_volatile_v<T> &&
            (std::is_base_of_v<PlanningHeapObject, T> || std::is_base_of_v<cppgc::GarbageCollectedMixin, T>),
            "host services require a non-cv managed object or official mixin view");
        using Result = std::invoke_result_t<Factory &&, PlanningOwnerAccess &>;
        static_assert(std::is_convertible_v<Result, PlanningBorrow<const T>>,
            "host service factory must return a compatible owner-local borrow");
        heap_detail::ServiceScope service(frame_, std::type_index(typeid(T)), std::move(native_key));
        if (auto *existing = service.existing()) {
            auto *view = dynamic_cast<const T *>(existing);
            if (!view) throw std::logic_error("planning service has an incompatible stored view type");
            return local_object(view);
        }
        PlanningBorrow<const T> value = std::invoke(std::forward<Factory>(factory), *this);
        heap_detail::check_pin_in(frame_, value.pin_);
        if (!value.pin_) throw std::logic_error("planning host service factory returned an empty borrow");
        service.publish(heap_detail::pin_object(frame_, value.pin_));
        return value;
    }
    template<class T> PlanningBorrow<T> local(const cppgc::Member<T> &value) {
        heap_detail::check_frame(frame_);
        return local_checked(frame_, value.Get());
    }
    template<class T> PlanningBorrow<T> borrow(const PlanningRoot<T> &root) {
        auto *object = dynamic_cast<T *>(heap_detail::resolve(frame_, root.control_, root.token_));
        return local_object(object);
    }
    template<class T> cppgc::Member<T> member(const PlanningBorrow<T> &value) {
        heap_detail::check_pin_in(frame_, value.pin_);
        return cppgc::Member<T>(value.pointer_);
    }
    template<class U, class T, heap_detail::EnableView<U, T> = 0>
    PlanningBorrow<U> cast(const PlanningBorrow<T> &value) {
        heap_detail::check_pin_in(frame_, value.pin_);
        if (!value.pin_) return {};
        // A final target cannot be a base of another dynamic type. Reject
        // misses before searching the hierarchy, but keep dynamic_cast for
        // access checks and pointer adjustment through mixins.
        if constexpr (std::is_final_v<U> && !std::is_convertible_v<T *, U *>) {
            if (typeid(*value.pointer_) != typeid(U)) return {};
        }
        auto *object = dynamic_cast<U *>(value.pointer_);
        return object ? PlanningBorrow<U>(value.pin_, object) : PlanningBorrow<U>();
    }
    template<class T> PlanningObjectIdentity identity_key(const PlanningBorrow<T> &value) {
        heap_detail::check_frame(frame_);
        heap_detail::check_pin_in(frame_, value.pin_);
        if (!value.pin_) throw std::invalid_argument("cannot issue planning object identity for an empty borrow");
        return PlanningObjectIdentity(heap_detail::object_identity(frame_, heap_detail::pin_object(frame_, value.pin_)));
    }
    template<class T> bool matches_identity(const PlanningObjectIdentity &key, const PlanningBorrow<T> &value) {
        heap_detail::check_frame(frame_);
        heap_detail::check_pin_in(frame_, value.pin_);
        return heap_detail::matches_object_identity(frame_, key.cell_, heap_detail::pin_object(frame_, value.pin_));
    }
    template<class T> size_t identity_hash(const PlanningBorrow<T> &value) {
        heap_detail::check_pin_in(frame_, value.pin_);
        return std::hash<const void *>{}(heap_detail::pin_object(frame_, value.pin_));
    }
    template<class A, class B> bool same_identity(const PlanningBorrow<A> &left,
                                                const PlanningBorrow<B> &right) {
        heap_detail::check_pin_in(frame_, left.pin_);
        heap_detail::check_pin_in(frame_, right.pin_);
        return heap_detail::pin_object(frame_, left.pin_) == heap_detail::pin_object(frame_, right.pin_);
    }
    template<class T> PlanningRoot<T> export_root(const PlanningBorrow<T> &value) {
        heap_detail::check_pin_in(frame_, value.pin_);
        return value.pin_ ? root_object(value.pointer_) : PlanningRoot<T>();
    }
    template<class T> PlanningRoot<T> retain_root(const PlanningRoot<T> &root) {
        heap_detail::check_frame(frame_);
        if (!root) return {};
        auto *object = dynamic_cast<T *>(heap_detail::resolve(frame_, root.control_, root.token_));
        return root_object(object);
    }
    template<class U, class T, heap_detail::EnableView<U, T> = 0>
    PlanningRoot<U> cast_root(const PlanningRoot<T> &root) {
        heap_detail::check_frame(frame_);
        if (!root) return {};
        auto value = borrow(root);
        return export_root(cast<U>(value));
    }
private:
    friend class heap_detail::Control;
    friend class PlanningHeapObject;
    friend class CurrentAccess;
    explicit PlanningOwnerAccess(std::shared_ptr<heap_detail::AccessFrame> frame) : frame_(std::move(frame)) {}
    template<class T, class... Args> T *construct(Args &&...args) {
        static_assert(std::is_convertible_v<T *, PlanningHeapObject *>,
            "managed allocations require one public unambiguous PlanningHeapObject base");
        heap_detail::ConstructionScope construction(frame_);
        auto *object = cppgc::MakeGarbageCollected<T>(heap_detail::allocation(frame_), *this, std::forward<Args>(args)...);
        auto *base = static_cast<PlanningHeapObject *>(object);
        // This validation is outside cppgc placement construction, after its
        // MarkFullyConstructed step and before native completion or any root.
        // The required official object-names ABI retains T's actual callbacks,
        // so a rejected allocation can be finalized normally without folding
        // the payload address to an offset PlanningHeapObject subobject.
        if (static_cast<const void *>(object) != static_cast<const void *>(base))
            throw std::logic_error("managed allocation requires its PlanningHeapObject base at the allocation payload start");
        heap_detail::object_completed(base->heap_record_, base);
        return object;
    }
    // The scope owns this reference. Consume it synchronously, with only
    // Member::Get or addressof between validation and the typed pin lookup.
    static const std::shared_ptr<heap_detail::AccessFrame> &current_for_read();
    static std::shared_ptr<heap_detail::BorrowPin> pin_after_check(
        const std::shared_ptr<heap_detail::AccessFrame> &, const void *, bool (*)(PlanningHeapObject *, const void *));
    template<class T> static PlanningBorrow<T> local_checked(
            const std::shared_ptr<heap_detail::AccessFrame> &frame, T *object) {
        if (!object) return {};
        return PlanningBorrow<T>(pin_after_check(frame, object, canonical_matcher<T>()), object);
    }
    template<class T> PlanningBorrow<T> local_object(T *object) {
        heap_detail::check_frame(frame_);
        return local_checked(frame_, object);
    }
    template<class T> PlanningRoot<T> root_object(T *object) {
        auto *base = canonical_object(object);
        const auto token = heap_detail::add_root(frame_, base, false);
        return PlanningRoot<T>(heap_detail::control(frame_), token);
    }
    template<class T> static auto canonical_matcher() {
        static_assert(std::is_base_of_v<PlanningHeapObject, std::remove_const_t<T>> ||
            std::is_base_of_v<cppgc::GarbageCollectedMixin, std::remove_const_t<T>>,
            "planning views require the managed base or official cppgc mixin");
        return +[](PlanningHeapObject *base, const void *candidate) {
            // Only the already validated native registry object is cast. A
            // foreign Member is an opaque candidate address, never dereferenced.
            return dynamic_cast<T *>(base) == candidate;
        };
    }
    template<class T> PlanningHeapObject *canonical_object(T *object) const {
        return heap_detail::canonical(frame_, object, canonical_matcher<T>());
    }
    const std::shared_ptr<heap_detail::AccessFrame> frame_;
};

// No owner is created here. A facade expires with the current outermost frame.
class CurrentAccess final {
public:
    static PlanningOwnerAccess get() { return PlanningOwnerAccess(heap_detail::current_access_frame()); }
private:
    friend class PlanningHeapObject;
    template<class> friend class PlanningMemberView;
    template<class T> static PlanningBorrow<const T> local_self(const T &object) {
        const auto &frame = PlanningOwnerAccess::current_for_read();
        return PlanningOwnerAccess::local_checked(frame, std::addressof(object));
    }
    using Parent = PlanningBorrow<const PlanningHeapObject>;
    static Parent retain_parent(const Parent &parent) {
        if (!parent.pin_) throw std::logic_error("empty planning children view");
        return parent; // Borrow copy checks the live frame and slot.
    }
    static void check_parents(const Parent &left, const Parent &right) {
        if (!left.pin_ || !right.pin_) throw std::logic_error("empty planning child iterator");
        heap_detail::check_pin_pair(left.pin_, right.pin_);
    }
    static const std::shared_ptr<heap_detail::AccessFrame> &checked_parent_frame(const Parent &parent);
    template<class T> static PlanningBorrow<T> local_member(const Parent &parent,
            const std::vector<cppgc::Member<T>> *storage, size_t index) {
        if (!storage || !parent.pin_) throw std::logic_error("empty planning child iterator");
        const auto &frame = checked_parent_frame(parent);
        // No allocation or callback on the successful path from checking
        // the parent through the immutable slot read to the typed lookup.
        return PlanningOwnerAccess::local_checked(frame, storage->at(index).Get());
    }
};
// Explicit local-container policies. They never turn a Borrow into a stored field.
struct PlanningBorrowIdentityHash {
    template<class T> size_t operator()(const PlanningBorrow<T> &value) const {
        return CurrentAccess::get().identity_hash(value);
    }
};
template<class T> PlanningBorrow<const T> PlanningHeapObject::local_self() const {
    return CurrentAccess::local_self(*static_cast<const T *>(this));
}

namespace heap_detail {
// Only explicit Root-returning entry points use this bridge. Generic invoke
// remains restricted to the closed reviewed-native result set.
template<class T, class F> PlanningRoot<T> root_result(const std::shared_ptr<Control> &owner, F &&action) {
    check_call(owner);
    auto request = std::make_shared<std::unique_ptr<std::decay_t<F>>>(
        std::make_unique<std::decay_t<F>>(std::forward<F>(action)));
    std::optional<PlanningRoot<T>> result;
    run(owner, [request, &result](PlanningOwnerAccess &access) {
        auto owned = std::move(*request);
        result.emplace(std::invoke(*owned, access));
    });
    return std::move(*result);
}
} // namespace heap_detail

// Native lease on this same heap owner, without collection/close authority.
// Copies share one lease; the last copy releases it. Actual planning values
// still require Root/Member -- this is not a managed graph storage wrapper.
class PlanningDispatcher final {
public:
    PlanningDispatcher() = default;
    explicit operator bool() const noexcept { return bool(lease_); }
    void assert_owner_thread() const { heap_detail::check_dispatcher_owner(lease_); }
    template<class F, class R = std::invoke_result_t<F, PlanningOwnerAccess &>> R invoke(F &&action) const {
        static_assert(!std::is_reference_v<R> && !std::is_pointer_v<R> && PlanningOwnerResultTraits<R>::value,
            "planning dispatcher results must be reviewed native values, never graph handles/borrows");
        const auto lease = lease_;
        auto control = heap_detail::dispatcher_control(lease);
        heap_detail::check_call(control);
        auto request = std::make_shared<std::unique_ptr<std::decay_t<F>>>(
            std::make_unique<std::decay_t<F>>(std::forward<F>(action)));
        if constexpr (std::is_void_v<R>) {
            heap_detail::run(control, [request](PlanningOwnerAccess &access) {
                auto owned = std::move(*request);
                std::invoke(*owned, access);
            });
        } else {
            std::optional<R> result;
            heap_detail::run(control, [request, &result](PlanningOwnerAccess &access) {
                auto owned = std::move(*request);
                result.emplace(std::invoke(*owned, access));
            });
            return std::move(*result);
        }
    }
    template<class F, class T = typename heap_detail::BorrowElement<
        std::invoke_result_t<std::decay_t<F> &, PlanningOwnerAccess &>>::type>
    PlanningRoot<T> export_root(F &&action) const {
        const auto lease = lease_;
        const auto owner = heap_detail::dispatcher_control(lease);
        return heap_detail::root_result<T>(owner, [action = std::forward<F>(action)](PlanningOwnerAccess &access) mutable {
            auto local = std::invoke(action, access);
            return access.export_root(local);
        });
    }
    template<class T> PlanningRoot<T> retain_root(const PlanningRoot<T> &root) const {
        const auto lease = lease_;
        const auto owner = heap_detail::dispatcher_control(lease);
        return heap_detail::root_result<T>(owner, [&root](PlanningOwnerAccess &access) { return access.retain_root(root); });
    }
    template<class U, class T, heap_detail::EnableView<U, T> = 0>
    PlanningRoot<U> cast_root(const PlanningRoot<T> &root) const {
        const auto lease = lease_;
        const auto owner = heap_detail::dispatcher_control(lease);
        return heap_detail::root_result<U>(owner, [&root](PlanningOwnerAccess &access) { return access.template cast_root<U>(root); });
    }
    // Final release of an existing native registry only. No managed allocation,
    // root resurrection or new callback work is permitted. External releases
    // can queue behind collection; finalizers cannot call this on the owner.
    void release_native(std::function<void()> action) const noexcept {
        heap_detail::release_native(lease_, std::move(action));
    }
private:
    friend class PlanningHeapHost;
    friend class PlanningOwnerAccess;
    explicit PlanningDispatcher(std::shared_ptr<heap_detail::DispatcherLease> lease) : lease_(std::move(lease)) {}
    std::shared_ptr<heap_detail::DispatcherLease> lease_;
};

inline PlanningDispatcher PlanningOwnerAccess::dispatcher() const {
    heap_detail::check_frame(frame_);
    return PlanningDispatcher(heap_detail::create_dispatcher(heap_detail::control(frame_)));
}

class PlanningHeapHost final {
public:
    PlanningHeapHost();
    ~PlanningHeapHost() = default;
    PlanningHeapHost(const PlanningHeapHost &) = delete;
    PlanningHeapHost &operator=(const PlanningHeapHost &) = delete;
    // Destruction drops this facade; extant opaque roots retain the native host.
    // Explicit close rejects live roots/borrows/dispatcher leases/admitted work
    // without closing it.
    void close() { heap_detail::close(control_); }
    // Independent owner action: never a collection point within a user callback.
    void collect() { heap_detail::collect(control_); }
    PlanningDispatcher dispatcher() const { return PlanningDispatcher(heap_detail::create_dispatcher(control_)); }
    template<class F, class R = std::invoke_result_t<F, PlanningOwnerAccess &>> R invoke(F &&action) {
        static_assert(!std::is_reference_v<R> && !std::is_pointer_v<R> && PlanningOwnerResultTraits<R>::value,
            "planning heap results must be reviewed native values, never graph handles/borrows");
        auto control = control_;
        heap_detail::check_call(control);
        // Destroy the actual user callable on owner before completion, even if
        // the caller retains the native std::function/future envelope.
        auto request = std::make_shared<std::unique_ptr<std::decay_t<F>>>(
            std::make_unique<std::decay_t<F>>(std::forward<F>(action)));
        if constexpr (std::is_void_v<R>) {
            heap_detail::run(control, [request](PlanningOwnerAccess &access) {
                auto owned = std::move(*request);
                std::invoke(*owned, access);
            });
        } else {
            std::optional<R> result;
            heap_detail::run(control, [request, &result](PlanningOwnerAccess &access) {
                auto owned = std::move(*request);
                result.emplace(std::invoke(*owned, access));
            });
            return std::move(*result);
        }
    }
    template<class F, class T = typename heap_detail::BorrowElement<
        std::invoke_result_t<std::decay_t<F> &, PlanningOwnerAccess &>>::type>
    PlanningRoot<T> export_root(F &&action)  {
        const auto owner = control_;
        return heap_detail::root_result<T>(owner, [action = std::forward<F>(action)](PlanningOwnerAccess &access) mutable {
            auto local = std::invoke(action, access);
            return access.export_root(local);
        });
    }
    template<class T> PlanningRoot<T> retain_root(const PlanningRoot<T> &root)  {
        const auto owner = control_;
        return heap_detail::root_result<T>(owner, [&root](PlanningOwnerAccess &access) { return access.retain_root(root); });
    }
    template<class U, class T, heap_detail::EnableView<U, T> = 0>
    PlanningRoot<U> cast_root(const PlanningRoot<T> &root)  {
        const auto owner = control_;
        return heap_detail::root_result<U>(owner, [&root](PlanningOwnerAccess &access) { return access.template cast_root<U>(root); });
    }
    // Caller-side copies into this native payload may throw, before any GC
    // allocation. The owner then moves these exact decayed argument types.
    template<class T, class... Args, std::enable_if_t<
        std::is_base_of_v<PlanningHeapObject, T> &&
        std::is_nothrow_constructible_v<T, PlanningOwnerAccess &, std::decay_t<Args> &&...>, int> = 0>
    PlanningRoot<T> make_root(Args &&...args) {
        std::optional<PlanningRoot<T>> result;
        invoke([arguments = std::tuple<std::decay_t<Args>...>(std::forward<Args>(args)...), &result](PlanningOwnerAccess &access) mutable {
            std::apply([&](auto &&...values) { result.emplace(access.make_root<T>(std::move(values)...)); }, arguments);
        });
        return std::move(*result);
    }
private:
    const std::shared_ptr<heap_detail::Control> control_;
};
} // namespace lemo::execution
