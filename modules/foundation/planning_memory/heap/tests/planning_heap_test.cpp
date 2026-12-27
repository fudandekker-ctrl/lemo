#include "gtest_runner.hpp"
// Real cppgc host contract; no LogicalPlan/PhysicalPlan migration is claimed.
#include "lemo/execution/planning_heap.hpp"
#include "lemo/execution/planning_heap_trace.hpp"
#include <atomic>
#include <array>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>
namespace {
using namespace lemo::execution;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F &&action) {
    try { action(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("planning heap must reject this lifetime boundary");
}
struct ReleasePromise {
    std::promise<void> &promise;
    bool released = false;
    void signal() { if (!released) { promise.set_value(); released = true; } }
    ~ReleasePromise() { signal(); }
};
struct Facts {
    std::atomic<unsigned> created{0}, destroyed{0};
    std::atomic<bool> wrong_owner{false};
    std::thread::id owner;
    PlanningHeapHost *reentry_host = nullptr;
    PlanningDispatcher *reentry_dispatcher = nullptr;
    std::atomic<unsigned> rejected_reentry{0};
};
class Node final : public PlanningHeapObject {
public:
    Node(PlanningOwnerAccess &access, std::shared_ptr<Facts> facts, int value) noexcept
        : PlanningHeapObject(access), facts_(std::move(facts)), value_(value) {
        if (facts_->created++ == 0) facts_->owner = std::this_thread::get_id();
        else if (facts_->owner != std::this_thread::get_id()) facts_->wrong_owner = true;
    }
    ~Node() noexcept override {
        if (facts_->owner != std::this_thread::get_id()) facts_->wrong_owner = true;
        if (facts_->reentry_host) {
            try { facts_->reentry_host->invoke([](PlanningOwnerAccess &) {}); }
            catch (const std::logic_error &) { ++facts_->rejected_reentry; }
        }
        if (facts_->reentry_dispatcher) {
            try { facts_->reentry_dispatcher->invoke([](PlanningOwnerAccess &) {}); }
            catch (const std::logic_error &) { ++facts_->rejected_reentry; }
        }
        ++facts_->destroyed;
    }
    int value() const { return value_; }
    void link(Node &other) { next_ = &other; }
    const cppgc::Member<Node> &next() const { return next_; }
    void Trace(cppgc::Visitor *visitor) const override {
        visitor->Trace(next_);
        PlanningHeapObject::Trace(visitor);
    }
private:
    const std::shared_ptr<Facts> facts_;
    const int value_;
    cppgc::Member<Node> next_;
    // Enough real cppgc allocation pressure for the Borrow/root-reset stress;
    // no explicit kNoHeapPointers collection is allowed inside that callback.
    std::array<unsigned char, 16384> allocation_pressure_{};
};
static_assert(!std::is_copy_constructible_v<PlanningRoot<Node>>);
static_assert(std::is_move_constructible_v<PlanningBorrow<Node>>);
static_assert(std::is_copy_constructible_v<PlanningBorrow<Node>>);
static_assert(std::is_nothrow_destructible_v<PlanningBorrow<Node>>);
static_assert(!PlanningOwnerResultTraits<PlanningRoot<Node>>::value);
static_assert(!PlanningOwnerResultTraits<PlanningBorrow<Node>>::value);
template<class T, class = void> struct has_close : std::false_type {};
template<class T> struct has_close<T, std::void_t<decltype(std::declval<T &>().close())>> : std::true_type {};
template<class T, class = void> struct has_collect : std::false_type {};
template<class T> struct has_collect<T, std::void_t<decltype(std::declval<T &>().collect())>> : std::true_type {};
static_assert(std::is_copy_constructible_v<PlanningDispatcher>);
static_assert(!has_close<PlanningDispatcher>::value && !has_collect<PlanningDispatcher>::value);

template<class Factory, class T, class... Args>
auto can_make_root(int) -> decltype(std::declval<Factory &>().template make_root<T>(std::declval<Args>()...), std::true_type{});
template<class Factory, class T, class... Args>
std::false_type can_make_root(...);
class ThrowingManagedConstructor final : public PlanningHeapObject {
public:
    explicit ThrowingManagedConstructor(PlanningOwnerAccess &); // potentially throwing: must not be accepted
};
struct ThrowingMovePayload {
    ThrowingMovePayload(ThrowingMovePayload &&) noexcept(false);
};
class UnsafeArgumentMove final : public PlanningHeapObject {
public:
    UnsafeArgumentMove(PlanningOwnerAccess &, ThrowingMovePayload) noexcept;
};
static_assert(!decltype(can_make_root<PlanningOwnerAccess, ThrowingManagedConstructor>(0))::value);
static_assert(!decltype(can_make_root<PlanningHeapHost, ThrowingManagedConstructor>(0))::value);
static_assert(!decltype(can_make_root<PlanningOwnerAccess, UnsafeArgumentMove, ThrowingMovePayload>(0))::value);
static_assert(!decltype(can_make_root<PlanningHeapHost, UnsafeArgumentMove, ThrowingMovePayload>(0))::value);
static_assert(decltype(can_make_root<PlanningOwnerAccess, Node, std::shared_ptr<Facts>, int>(0))::value);
static_assert(decltype(can_make_root<PlanningHeapHost, Node, std::shared_ptr<Facts> &, int>(0))::value);
static_assert(noexcept(heap_detail::object_created(
    std::declval<const std::shared_ptr<heap_detail::AccessFrame> &>(), std::declval<PlanningHeapObject *>())));

struct PreparedPayload {
    std::shared_ptr<Facts> facts;
    std::string label;
    bool fail_copy = false;
    PreparedPayload(std::shared_ptr<Facts> value, std::string text) noexcept
        : facts(std::move(value)), label(std::move(text)) {}
    PreparedPayload(PreparedPayload &&) noexcept = default;
    PreparedPayload(const PreparedPayload &other) : facts(other.facts), label(other.label), fail_copy(other.fail_copy) {
        if (fail_copy) throw std::runtime_error("native prepared payload copy failed");
    }
    static PreparedPayload prepare(const std::shared_ptr<Facts> &facts, bool fail) {
        if (fail) throw std::runtime_error("native payload preparation failed");
        // All allocation/validation happens before entering managed placement
        // construction. Only the nothrow move below is used inside cppgc.
        return PreparedPayload(facts, std::string(1024, 'p'));
    }
};
class PreparedNode final : public PlanningHeapObject {
public:
    PreparedNode(PlanningOwnerAccess &access, PreparedPayload payload) noexcept
        : PlanningHeapObject(access), payload_(std::move(payload)) {
        if (payload_.facts->created++ == 0) payload_.facts->owner = std::this_thread::get_id();
        else if (payload_.facts->owner != std::this_thread::get_id()) payload_.facts->wrong_owner = true;
    }
    ~PreparedNode() noexcept override {
        if (payload_.facts->owner != std::this_thread::get_id()) payload_.facts->wrong_owner = true;
        ++payload_.facts->destroyed;
    }
    size_t label_size() const noexcept { return payload_.label.size(); }
private:
    PreparedPayload payload_;
};
static_assert(std::is_nothrow_constructible_v<PreparedNode, PlanningOwnerAccess &, PreparedPayload &&>);
static_assert(!std::is_nothrow_constructible_v<PreparedNode, PlanningOwnerAccess &, PreparedPayload &>);
static_assert(decltype(can_make_root<PlanningHeapHost, PreparedNode, PreparedPayload &>(0))::value);
static_assert(!decltype(can_make_root<PlanningOwnerAccess, PreparedNode, PreparedPayload &>(0))::value);

void prepared_construction_contract() {
    PlanningHeapHost host;
    auto facts = std::make_shared<Facts>();
    bool preparation_failed = false;
    try { host.make_root<PreparedNode>(PreparedPayload::prepare(facts, true)); }
    catch (const std::runtime_error &failure) { preparation_failed = std::string(failure.what()) == "native payload preparation failed"; }
    auto native_payload = PreparedPayload::prepare(facts, false);
    native_payload.fail_copy = true;
    bool copy_failed = false;
    try { host.make_root<PreparedNode>(native_payload); }
    catch (const std::runtime_error &failure) { copy_failed = std::string(failure.what()) == "native prepared payload copy failed"; }
    host.collect();
    check(preparation_failed && copy_failed && facts->created == 0 && facts->destroyed == 0,
        "preparation and caller-side payload-copy failures propagate before any managed construction");
    auto root = host.make_root<PreparedNode>(PreparedPayload::prepare(facts, false));
    check(host.invoke([&](PlanningOwnerAccess &access) {
        auto borrowed = access.borrow(root);
        return borrowed->label_size();
    }) == 1024, "managed constructor consumes a genuinely prepared nothrow payload");
    root.reset();
    host.collect();
    // Failure must not leave a reservation that a later valid construction
    // accidentally consumes, or let an already-destroyed base be finalized twice.
    auto next = host.make_root<Node>(facts, 12);
    next.reset();
    host.close();
    check(facts->created == 2 && facts->destroyed == 2 && !facts->wrong_owner,
        "prepared failure leaves admission/bookkeeping intact and each complete object finalizes exactly once");
}

void concurrent_process_hosts() {
    auto create_and_close = [] {
        PlanningHeapHost host;
        auto facts = std::make_shared<Facts>();
        auto root = host.make_root<Node>(facts, 1);
        root.reset();
        host.close();
        check(facts->created == 1 && facts->destroyed == 1 && !facts->wrong_owner,
            "concurrent heaps share process bootstrap but keep independent owner lifetimes");
    };
    auto first = std::async(std::launch::async, create_and_close);
    auto second = std::async(std::launch::async, create_and_close);
    first.get(); second.get();
}

void cycles_and_opaque_roots() {
    PlanningHeapHost host;
    auto facts = std::make_shared<Facts>();
    auto first = host.make_root<Node>(facts, 10);
    auto second = host.make_root<Node>(facts, 11);
    host.invoke([&](PlanningOwnerAccess &access) {
        auto a = access.borrow(first);
        auto b = access.borrow(second);
        a->link(*b);
        b->link(*a);
    });
    host.collect();
    check(facts->destroyed == 0, "external root retains real Member cycle");
    rejects([&] { host.close(); });
    PlanningRoot<Node> retained;
    host.invoke([&](PlanningOwnerAccess &access) {
        auto original = access.borrow(first);
        retained = access.export_root(access.local(original->next()));
    });
    first.reset(); second.reset();
    host.collect();
    check(facts->destroyed == 0 && host.invoke([&](PlanningOwnerAccess &access) {
        auto value = access.borrow(retained);
        return value->value();
    }) == 11, "root promoted from actual traced Member retains graph identity");
    std::thread caller([owned = std::move(retained)]() mutable { owned.reset(); });
    caller.join();
    host.collect();
    check(facts->destroyed == 2 && !facts->wrong_owner, "last opaque root release collects cycle on actual owner");
    host.close(); host.close();
    rejects([&] { host.invoke([](PlanningOwnerAccess &) {}); });
}

void borrowed_lifetime_and_rejection() {
    PlanningHeapHost host;
    PlanningHeapHost foreign;
    auto facts = std::make_shared<Facts>();
    auto root = host.make_root<Node>(facts, 30);
    rejects([&] { foreign.invoke([&](PlanningOwnerAccess &access) { auto invalid = access.borrow(root); }); });
    host.invoke([&](PlanningOwnerAccess &access) {
        auto borrowed = access.borrow(root);
        root.reset();
        // Borrow is really pinned even after the external root is reset and
        // subsequent allocations are allowed to initiate cppgc collection.
        for (int i = 0; i < 1000; ++i) { auto temporary = access.make_root<Node>(facts, i); }
        check(borrowed->value() == 30, "temporary Persistent pin keeps Borrow alive across root reset and allocations");
        rejects([&] { host.close(); });
        rejects([&] { host.collect(); });
        std::exception_ptr failed;
        std::thread outsider([&] {
            try { (void)borrowed->value(); } catch (...) { failed = std::current_exception(); }
        });
        outsider.join();
        check(bool(failed), "Borrow cannot be dereferenced on an outside thread");
    });
    host.collect();
    check(facts->destroyed == facts->created && !facts->wrong_owner, "all temporary roots and Borrow pins are released");
    // Deliberate escape through a native side effect fails safely. Outermost
    // frame exit withdraws its pin, regardless of the escaped native cell.
    auto escaped_root = host.make_root<Node>(facts, 41);
    std::unique_ptr<PlanningBorrow<Node>> escaped;
    host.invoke([&](PlanningOwnerAccess &access) {
        escaped.reset(new PlanningBorrow<Node>(access.borrow(escaped_root)));
    });
    escaped_root.reset();
    rejects([&] { (void)(*escaped)->value(); });
    host.collect();
    check(facts->destroyed == facts->created, "escaped expired cell does not retain its managed object");
    std::thread release_expired([value = std::move(escaped)]() mutable { value.reset(); });
    release_expired.join();
    // Failure cannot leak access scope or pin, nor close admission permanently.
    auto again = host.make_root<Node>(facts, 42);
    bool failed = false;
    try { host.invoke([&](PlanningOwnerAccess &access) { auto value = access.borrow(again); throw std::runtime_error("body"); }); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "body"; }
    check(failed, "native callback exception is preserved");
    again.reset();
    host.close(); foreign.close();
    check(facts->destroyed == facts->created, "close performs final atomic GC before heap reset");
}

template<class To, class From, class = void> struct can_borrow_cast : std::false_type {};
template<class To, class From> struct can_borrow_cast<To, From, std::void_t<decltype(
    std::declval<PlanningOwnerAccess &>().template cast<To>(std::declval<const PlanningBorrow<From> &>()))>> : std::true_type {};
static_assert(can_borrow_cast<const Node, Node>::value);
static_assert(!can_borrow_cast<Node, const Node>::value);
static_assert(!PlanningOwnerResultTraits<std::vector<PlanningBorrow<Node>>>::value);

// The official cppgc mixin is an offset view of the same allocation, not a
// second GarbageCollected base and not a separate root registry.
class MixinView : public cppgc::GarbageCollectedMixin {
public:
    virtual int value() const = 0;
};
class MixinNode final : public PlanningHeapObject, public MixinView {
public:
    MixinNode(PlanningOwnerAccess &access, std::shared_ptr<Facts> facts, int value) noexcept
        : PlanningHeapObject(access), facts_(std::move(facts)), value_(value) { ++facts_->created; }
    ~MixinNode() noexcept override { ++facts_->destroyed; }
    int value() const override { return value_; }
    void link(PlanningOwnerAccess &access, const PlanningBorrow<MixinView> &other) { next_ = access.member(other); }
    const cppgc::Member<MixinView> &next() const { return next_; }
    PlanningBorrow<const MixinNode> self() const { return local_self<MixinNode>(); }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        MixinView::Trace(visitor);
        visitor->Trace(next_);
    }
private:
    std::shared_ptr<Facts> facts_;
    int value_;
    cppgc::Member<MixinView> next_;
};
// Count trusted RTTI probes, rather than depending on a wall-clock threshold.
size_t lookup_probes = 0;
bool match_mixin(PlanningHeapObject *base, const void *candidate) {
    ++lookup_probes;
    return dynamic_cast<MixinView *>(base) == candidate;
}
void indexed_mixin_lookup_and_collection() {
    PlanningHeapHost host;
    auto facts = std::make_shared<Facts>();
    const void *retired_view = nullptr;
    host.invoke([&](PlanningOwnerAccess &access) {
        std::vector<cppgc::Member<MixinView>> views;
        for (int i = 0; i < 512; ++i) {
            auto node = access.make_local<MixinNode>(facts, i);
            views.push_back(access.member(access.cast<MixinView>(node)));
        }
        lookup_probes = 0;
        for (const auto &view : views) {
            auto *base = heap_detail::canonical(heap_detail::current_access_frame(), view.Get(), match_mixin);
            check(dynamic_cast<MixinView *>(base) == view.Get(), "indexed offset view resolves its exact allocation");
        }
        check(lookup_probes == views.size(), "view lookup needs one trusted RTTI probe independent of heap size");
        const auto frame = heap_detail::current_access_frame();
        std::vector<std::shared_ptr<heap_detail::BorrowPin>> pins;
        lookup_probes = 0;
        for (const auto &view : views) {
            pins.push_back(heap_detail::pin_view(frame, view.Get(), match_mixin));
            // Warm the same indexed view before and after growth. An old
            // hint must never outlive the backing slots it points into.
            for (int repeat = 0; repeat < 2; ++repeat) {
                check(heap_detail::pin_view(frame, views.front().Get(), match_mixin) == pins.front(),
                    "a recent view survives intervening insertions and index growth");
            }
        }
        check(lookup_probes == views.size(), "each distinct offset view must be authenticated");
        for (size_t i = views.size(); i > 0; --i) {
            const auto &view = views[i - 1];
            auto pin = heap_detail::pin_view(frame, view.Get(), match_mixin);
            check(pin == pins[i - 1] && heap_detail::pin_object(frame, pin) ==
                dynamic_cast<MixinNode *>(view.Get()), "growth must preserve each canonical object and pin");
        }
        const auto reject_view = +[](PlanningHeapObject *, const void *) { return false; };
        rejects([&] { heap_detail::pin_view(frame, views.front().Get(), reject_view); });
        check(heap_detail::pin_view(frame, views.front().Get(), match_mixin) == pins.front() &&
              lookup_probes == views.size(), "failed matcher must not replace an authenticated view");
        retired_view = views.front().Get();
        int foreign = 0;
        rejects([&] { heap_detail::canonical(heap_detail::current_access_frame(), &foreign, match_mixin); });
    });
    host.collect();
    check(facts->destroyed == 512, "native lookup index does not keep managed allocations alive");
    host.invoke([&](PlanningOwnerAccess &) {
        const auto current = heap_detail::current_access_frame();
        rejects([&] { heap_detail::canonical(current, retired_view, match_mixin); });
        rejects([&] { heap_detail::pin_view(current, retired_view, match_mixin); });
    });
    host.close();
}
void shared_frame_pins_and_slot_growth() {
    PlanningHeapHost host;
    PlanningHeapHost other;
    auto facts = std::make_shared<Facts>();
    std::shared_ptr<heap_detail::BorrowPin> escaped_pin;
    std::weak_ptr<heap_detail::AccessFrame> observed_frame;
    host.invoke([&](PlanningOwnerAccess &access) {
        auto node = access.make_local<MixinNode>(facts, 77);
        auto frame = heap_detail::current_access_frame();
        observed_frame = frame;
        // A matching address alone cannot authorize another control block.
        const std::shared_ptr<heap_detail::AccessFrame> alias(facts, frame.get());
        rejects([&] { heap_detail::check_frame(alias); });
        auto concrete_match = +[](PlanningHeapObject *base, const void *candidate) {
            return dynamic_cast<MixinNode *>(base) == candidate;
        };
        auto *candidate = &*node;
        escaped_pin = heap_detail::pin_view(frame, candidate, concrete_match);
        auto repeated = heap_detail::pin_view(frame, candidate, concrete_match);
        check(escaped_pin == repeated, "cached view reuses the same native pin cell");
        lookup_probes = 0;
        auto *mixin = static_cast<MixinView *>(candidate);
        rejects([&] { (void)heap_detail::canonical(alias, mixin, match_mixin); });
        rejects([&] { (void)heap_detail::pin_view(alias, mixin, match_mixin); });
        check(lookup_probes == 0, "foreign frame must be rejected before authenticating a new view");
        auto offset = heap_detail::pin_view(frame, mixin, match_mixin);
        rejects([&] { (void)heap_detail::pin_view(alias, mixin, match_mixin); });
        auto offset_again = heap_detail::pin_view(frame, mixin, match_mixin);
        check(offset == escaped_pin && offset_again == offset,
              "distinct authenticated view types share one canonical frame pin");
        check(lookup_probes == 1, "a rooted cached typed view is authenticated once per frame");
        // Both heaps have their first local root in slot zero. A live frame
        // with matching slot and token must not authorize a foreign borrow.
        std::async(std::launch::async, [&] {
            other.invoke([&](PlanningOwnerAccess &other_access) {
                auto local = other_access.make_local<MixinNode>(std::make_shared<Facts>(), 78);
                rejects([&] { (void)node->value(); });
                rejects([&] { (void)other_access.member(node); });
                rejects([&] { (void)(node == local); });
                rejects([&] { (void)(local == node); });
                rejects([&] { local = node; });
                check(local->value() == 78, "failed assignment leaves the local pin intact");
            });
        }).get();
        for (int i = 0; i < 512; ++i) (void)access.make_local<MixinNode>(facts, i);
        heap_detail::check_pin(escaped_pin);
        check(node->value() == 77, "numeric pin slots survive frame vector growth");
    });
    other.close();
    check(observed_frame.expired(), "owner thread releases its callback frame on return");
    rejects([&] { heap_detail::check_pin(escaped_pin); });
    host.collect();
    check(facts->created == facts->destroyed,
          "escaped shared pin cells do not retain the frame or its managed roots");
    host.invoke([&](PlanningOwnerAccess &access) {
        (void)access.make_local<MixinNode>(facts, 88);
        rejects([&] { heap_detail::check_pin_in(heap_detail::current_access_frame(), escaped_pin); });
        rejects([&] { heap_detail::check_pin(escaped_pin); });
    });
    host.close();
}
class ConstructionSelfProbe final : public PlanningHeapObject {
public:
    ConstructionSelfProbe(PlanningOwnerAccess &access, bool *rejected) noexcept : PlanningHeapObject(access) {
        try { auto invalid = local_self<ConstructionSelfProbe>(); }
        catch (const std::logic_error &) { *rejected = true; }
    }
    PlanningBorrow<const ConstructionSelfProbe> self() const { return local_self<ConstructionSelfProbe>(); }
};
static_assert(can_borrow_cast<const MixinView, MixinNode>::value);
static_assert(can_borrow_cast<const MixinNode, const MixinView>::value);
static_assert(!can_borrow_cast<MixinNode, const MixinView>::value);
static_assert(!PlanningOwnerResultTraits<PlanningFrameStamp>::value);
static_assert(std::is_convertible_v<PlanningBorrow<MixinNode>, PlanningBorrow<const MixinView>>);
static_assert(!std::is_convertible_v<PlanningBorrow<const MixinView>, PlanningBorrow<MixinNode>>);
static_assert(!std::is_assignable_v<PlanningBorrow<MixinView> &, PlanningBorrow<const MixinNode>>);
struct LayoutFacts {
    unsigned constructed = 0, destroyed = 0;
    bool offset = false;
};
class NativeLayoutPrefix {
public:
    virtual ~NativeLayoutPrefix() = default;
private:
    uintptr_t prefix_ = 0;
};
class OffsetManaged final : public NativeLayoutPrefix, public PlanningHeapObject {
public:
    OffsetManaged(PlanningOwnerAccess &access, std::shared_ptr<LayoutFacts> facts, OffsetManaged **observed) noexcept
        : PlanningHeapObject(access), facts_(std::move(facts)) {
        ++facts_->constructed;
        facts_->offset = static_cast<const void *>(this) != static_cast<const void *>(static_cast<PlanningHeapObject *>(this));
        *observed = this; // Test-only observation; the production factory must never publish this object.
    }
    ~OffsetManaged() noexcept override { ++facts_->destroyed; }
    PlanningBorrow<const PlanningHeapObject> self() const { return local_self<PlanningHeapObject>(); }
private:
    std::shared_ptr<LayoutFacts> facts_;
};
class VirtualManaged final : public NativeLayoutPrefix, public virtual PlanningHeapObject {
public:
    VirtualManaged(PlanningOwnerAccess &access, std::shared_ptr<LayoutFacts> facts, VirtualManaged **observed) noexcept
        : PlanningHeapObject(access), facts_(std::move(facts)) {
        ++facts_->constructed;
        facts_->offset = static_cast<const void *>(this) != static_cast<const void *>(static_cast<PlanningHeapObject *>(this));
        *observed = this;
    }
    ~VirtualManaged() noexcept override { ++facts_->destroyed; }
    PlanningBorrow<const PlanningHeapObject> self() const { return local_self<PlanningHeapObject>(); }
private:
    std::shared_ptr<LayoutFacts> facts_;
};
static_assert(std::is_convertible_v<OffsetManaged *, PlanningHeapObject *>);
static_assert(std::is_convertible_v<VirtualManaged *, PlanningHeapObject *>);
static_assert(std::is_convertible_v<MixinNode *, PlanningHeapObject *>);
void managed_allocation_layout_gate() {
    PlanningHeapHost host;
    auto offset_facts = std::make_shared<LayoutFacts>();
    auto virtual_facts = std::make_shared<LayoutFacts>();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto layout_rejects = [](auto &&action) {
            try { action(); }
            catch (const std::logic_error &error) {
                check(std::string(error.what()).find("allocation payload start") != std::string::npos,
                    "layout rejection must identify the required canonical GC base address");
                return;
            }
            throw std::runtime_error("invalid managed allocation layout was published");
        };
        OffsetManaged *offset = nullptr;
        layout_rejects([&] { (void)access.make_root<OffsetManaged>(offset_facts, &offset); });
        check(offset && offset_facts->constructed == 1 && offset_facts->offset,
            "polymorphic prefix fixture must complete construction with an offset GC base");
        rejects([&] { (void)offset->self(); });
        rejects([&] { (void)access.local(cppgc::Member<OffsetManaged>(offset)); });
        VirtualManaged *virtual_object = nullptr;
        layout_rejects([&] { (void)access.make_local<VirtualManaged>(virtual_facts, &virtual_object); });
        check(virtual_object && virtual_facts->constructed == 1 && virtual_facts->offset,
            "virtual-base fixture must complete construction before layout rejection");
        rejects([&] { (void)virtual_object->self(); });
        rejects([&] { (void)access.local(cppgc::Member<VirtualManaged>(virtual_object)); });
        // Neither native record is completed. No Persistent or outward Borrow
        // was published; only concrete-type callbacks in the official ABI may
        // finalize these fully constructed but unreachable allocations.
    });
    host.collect();
    check(offset_facts->destroyed == 1 && virtual_facts->destroyed == 1,
        "rejected fully constructed allocations finalize once through their actual concrete callbacks");
    auto healthy_facts = std::make_shared<Facts>();
    auto healthy = host.make_root<MixinNode>(healthy_facts, 701);
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto node = access.borrow(healthy);
        auto view = access.cast<const MixinView>(node);
        check(view->value() == 701 && access.same_identity(node, view),
            "layout failures do not prevent subsequent official mixin allocation and rooted survival");
    });
    healthy.reset();
    host.close();
    check(healthy_facts->destroyed == 1 && offset_facts->destroyed == 1 && virtual_facts->destroyed == 1,
        "close must not finalize any rejected object twice");
}
void current_frames_and_mixin_views() {
    rejects([] { auto invalid = CurrentAccess::get(); });
    PlanningHeapHost host, foreign;
    auto facts = std::make_shared<Facts>();
    auto foreign_facts = std::make_shared<Facts>();
    auto first = host.make_root<MixinNode>(facts, 101);
    auto second = host.make_root<MixinNode>(facts, 102);
    auto outsider = foreign.make_root<MixinNode>(foreign_facts, 201);
    cppgc::Member<MixinView> foreign_member;
    foreign.invoke([&](PlanningOwnerAccess &access) {
        foreign_member = access.member(access.cast<MixinView>(access.borrow(outsider)));
    });
    PlanningFrameStamp escaped_stamp;
    PlanningRoot<MixinView> view_root;
    PlanningRoot<const MixinView> const_view_root;
    host.invoke([&](PlanningOwnerAccess &access) {
        auto current = CurrentAccess::get();
        escaped_stamp = current.frame_stamp();
        access.check_frame(escaped_stamp);
        auto concrete = access.borrow(first);
        auto view = access.cast<MixinView>(concrete);
        PlanningBorrow<const MixinView> implicit_view = concrete;
        PlanningBorrow<const MixinView> assigned_view;
        assigned_view = concrete;
        auto concrete_copy = concrete;
        PlanningBorrow<MixinView> moved_view = std::move(concrete_copy);
        check(!concrete_copy && access.same_identity(implicit_view, moved_view) &&
            access.same_identity(assigned_view, concrete), "covariant borrow conversion shares pin and adjusts offset");
        check(implicit_view == concrete && concrete == assigned_view && !(concrete != moved_view),
            "borrow operators compare canonical identity across offset views");
        PlanningBorrow<MixinNode> empty;
        check(empty == PlanningBorrow<const MixinView>() && empty != concrete,
            "empty borrow identity comparison does not dereference a view");
        check(static_cast<const void *>(&*concrete) != static_cast<const void *>(&*view),
            "official mixin test must exercise a nonzero view offset");
        check(access.same_identity(concrete, view) && access.same_identity(concrete, concrete->self()),
            "self and mixin identity use the canonical allocation");
        check(access.identity_hash(concrete) == access.identity_hash(view) &&
            PlanningBorrowIdentityHash{}(view) == access.identity_hash(concrete),
            "identity hash uses the canonical object across mixin offsets");
        PlanningBorrow<const MixinView> empty_view = nullptr;
        check(empty_view == nullptr && nullptr == empty_view && view != nullptr,
            "nullptr is only an empty borrow sentinel");
        check(!access.cast<const MixinNode>(empty_view) && !access.cast<const Node>(implicit_view),
            "empty and unrelated mixin views cannot yield a final node");
        auto base = access.cast<const PlanningHeapObject>(implicit_view);
        check(access.cast<const MixinView>(base) == implicit_view &&
            access.cast<const MixinNode>(implicit_view) == concrete,
            "cross-casts and final downcasts must preserve the offset view's canonical pin");
        auto member = access.member(view);
        auto local = access.local(member);
        check(local->value() == 101 && access.same_identity(local, concrete), "mixin Member local promotion preserves identity");
        for (int i = 0; i < 64; ++i) {
            auto repeated = access.local(member);
            check(repeated->value() == 101 && access.same_identity(repeated, concrete),
                "repeated typed view lookup preserves the original canonical root");
        }
        rejects([&] { auto invalid = access.local(foreign_member); });
        concrete->link(access, access.cast<MixinView>(access.borrow(second)));
        view_root = access.export_root(local);
        const_view_root = access.cast_root<const MixinView>(view_root);
        auto restored = access.cast_root<MixinNode>(view_root);
        check(access.borrow(restored)->value() == 101, "mixin root cast recovers concrete view");
        std::atomic<bool> rejected{false};
        std::thread caller([&] {
            try { current.check_frame(escaped_stamp); } catch (const std::logic_error &) { rejected = true; }
        });
        caller.join();
        check(rejected, "native frame stamp does not authorize a foreign thread");
    });
    first.reset(); second.reset();
    host.collect();
    check(facts->destroyed == 0, "mixin opaque root and traced mixin edge retain canonical objects");
    host.invoke([&](PlanningOwnerAccess &access) {
        rejects([&] { access.check_frame(escaped_stamp); });
        auto value = access.borrow(const_view_root);
        check(value->value() == 101, "const mixin external root retains its view type");
        auto concrete = access.cast<const MixinNode>(value);
        check(access.local(concrete->next())->value() == 102, "mixin field survives full collection");
    });
    view_root.reset(); const_view_root.reset();
    host.collect();
    check(facts->destroyed == 2, "last mixin roots release the actual allocations");
    bool rejected_in_constructor = false;
    auto probe = host.make_root<ConstructionSelfProbe>(&rejected_in_constructor);
    check(rejected_in_constructor, "base registration must not authorize self before placement completes");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto object = access.borrow(probe);
        check(access.same_identity(object, object->self()), "completed native record authorizes self after MakeGC returns");
    });
    probe.reset(); host.close(); // Escaped weak stamp is not a root or lease.
    outsider.reset(); foreign.close();
}

static_assert(std::is_copy_constructible_v<PlanningObjectIdentity>);
static_assert(std::is_nothrow_move_constructible_v<PlanningObjectIdentity>);
static_assert(!PlanningOwnerResultTraits<PlanningObjectIdentity>::value);
static_assert(!PlanningOwnerResultTraits<std::vector<PlanningObjectIdentity>>::value);
void opaque_object_identity_keys() {
    PlanningHeapHost host, foreign;
    auto first_facts = std::make_shared<Facts>();
    auto second_facts = std::make_shared<Facts>();
    auto foreign_facts = std::make_shared<Facts>();
    auto first = host.make_root<MixinNode>(first_facts, 801);
    auto second = host.make_root<MixinNode>(second_facts, 801);
    auto outsider = foreign.make_root<MixinNode>(foreign_facts, 801);
    PlanningObjectIdentity key, mixin_key, foreign_key;
    std::unique_ptr<PlanningOwnerAccess> escaped_access;
    host.invoke([&](PlanningOwnerAccess &access) {
        auto object = access.borrow(first);
        auto mixin = access.cast<const MixinView>(object);
        key = access.identity_key(object);
        mixin_key = access.identity_key(mixin);
        check(access.matches_identity(key, mixin) && access.matches_identity(mixin_key, object),
            "identity keys use canonical allocation identity across offset and const views");
        check(!access.matches_identity(key, access.borrow(second)),
            "equal values in different allocations must not share an exact identity key");
        check(!access.matches_identity(PlanningObjectIdentity{}, object) &&
            !access.matches_identity(key, PlanningBorrow<MixinNode>{}) &&
            !access.matches_identity(PlanningObjectIdentity{}, PlanningBorrow<MixinNode>{}),
            "empty keys and borrows are false only after validating the current frame");
        rejects([&] { (void)access.identity_key(PlanningBorrow<MixinNode>{}); });
        // C++17 guaranteed elision permits an intentionally escaped facade even
        // though Access is neither copyable nor movable. It must still expire.
        escaped_access.reset(new PlanningOwnerAccess(CurrentAccess::get()));
    });
    rejects([&] { (void)escaped_access->matches_identity(PlanningObjectIdentity{}, PlanningBorrow<MixinNode>{}); });
    rejects([&] { (void)escaped_access->identity_key(PlanningBorrow<MixinNode>{}); });
    escaped_access.reset();
    foreign.invoke([&](PlanningOwnerAccess &access) { foreign_key = access.identity_key(access.borrow(outsider)); });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto object = access.borrow(first);
        check(access.matches_identity(key, object) && access.matches_identity(mixin_key, access.cast<MixinView>(object)),
            "a fresh frame can match the same live allocation after full collection");
        check(!access.matches_identity(foreign_key, object), "a live foreign-host key is not this allocation's identity");
    });

    // Hold an actually live foreign Borrow on its owner. Matching must reject
    // that facade before reading its managed view, even with an empty key.
    std::promise<void> ready, release;
    auto entered = ready.get_future();
    auto released = release.get_future().share();
    std::unique_ptr<PlanningBorrow<MixinView>> foreign_borrow;
    auto pending = std::async(std::launch::async, [&] {
        try {
            foreign.invoke([&](PlanningOwnerAccess &access) {
                foreign_borrow = std::make_unique<PlanningBorrow<MixinView>>(access.cast<MixinView>(access.borrow(outsider)));
                ready.set_value();
                released.wait();
                foreign_borrow.reset();
            });
        } catch (...) {
            try { ready.set_exception(std::current_exception()); } catch (const std::future_error &) {}
            throw;
        }
    });
    struct ReleaseForeign {
        std::promise<void> &release;
        bool done = false;
        void signal() { if (!done) { release.set_value(); done = true; } }
        ~ReleaseForeign() { if (!done) release.set_value(); }
    } release_foreign{release};
    check(entered.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
        "foreign owner callback did not enter before deadline");
    entered.get();
    host.invoke([&](PlanningOwnerAccess &access) {
        rejects([&] { (void)access.matches_identity(key, *foreign_borrow); });
        rejects([&] { (void)access.matches_identity(PlanningObjectIdentity{}, *foreign_borrow); });
    });
    release_foreign.signal();
    pending.get();

    first.reset();
    host.collect();
    check(first_facts->destroyed == 1, "escaped identity keys must not keep the allocation alive");
    auto replacement_facts = std::make_shared<Facts>();
    auto replacement = host.make_root<MixinNode>(replacement_facts, 801);
    host.invoke([&](PlanningOwnerAccess &access) {
        auto current = access.borrow(replacement);
        auto new_key = access.identity_key(current);
        check(access.matches_identity(new_key, current) && !access.matches_identity(key, current) &&
            !access.matches_identity(mixin_key, access.borrow(second)),
            "retired identity control blocks must not match a newly identified allocation, regardless of address reuse");
    });
    replacement.reset(); second.reset(); outsider.reset();
    host.close(); foreign.close();
    std::thread retire_keys([old = std::move(key), old_view = std::move(mixin_key), other = std::move(foreign_key)]() mutable {
        old = {}; old_view = {}; other = {};
    });
    retire_keys.join();

    PlanningObjectIdentity service_free_key;
    auto facade_facts = std::make_shared<Facts>();
    {
        PlanningHeapHost facade;
        facade.invoke([&](PlanningOwnerAccess &access) {
            auto only_local = access.make_local<MixinNode>(facade_facts, 802);
            service_free_key = access.identity_key(only_local);
        });
    }
    check(facade_facts->destroyed == 1, "an escaped identity key must not retain the heap Control or its last facade");
    std::thread retire_last_key([key = std::move(service_free_key)]() mutable { key = {}; });
    retire_last_key.join();
}

void host_service_roots() {
    PlanningHeapHost host, other;
    auto facts = std::make_shared<Facts>();
    auto other_facts = std::make_shared<Facts>();
    auto mixin_facts = std::make_shared<Facts>();
    unsigned calls = 0, attempts = 0;
    PlanningRoot<const Node> external;
    host.invoke([&](PlanningOwnerAccess &access) {
        auto factory = [&](PlanningOwnerAccess &owner) {
            ++calls;
            return owner.make_local<Node>(facts, 301);
        };
        auto first = access.host_service<Node>("builtin", factory);
        auto again = access.host_service<Node>("builtin", [&](PlanningOwnerAccess &) -> PlanningBorrow<Node> {
            throw std::runtime_error("a service hit must never invoke its factory");
        });
        check(first == again && calls == 1, "same typed service key preserves canonical identity");
        auto named = access.host_service<Node>("another-name", [&](PlanningOwnerAccess &owner) {
            return owner.make_local<Node>(facts, 302);
        });
        check(first != named && named->value() == 302, "service names distinguish independent values");
        auto typed = access.host_service<PlanningHeapObject>("builtin", [&](PlanningOwnerAccess &owner) {
            return owner.make_local<Node>(facts, 303);
        });
        check(first != typed && access.cast<const Node>(typed)->value() == 303,
            "service type participates in the native key and supports checked polymorphic views");
        bool failed = false;
        try {
            (void)access.host_service<Node>("retry", [&](PlanningOwnerAccess &) -> PlanningBorrow<Node> {
                ++attempts;
                throw std::runtime_error("service preparation failed");
            });
        } catch (const std::runtime_error &error) { failed = std::string(error.what()) == "service preparation failed"; }
        auto retry = access.host_service<Node>("retry", [&](PlanningOwnerAccess &owner) {
            ++attempts;
            return owner.make_local<Node>(facts, 304);
        });
        check(failed && attempts == 2 && retry->value() == 304, "failed factory is not cached and can be retried");
        rejects([&] {
            (void)access.host_service<Node>("recursive", [&](PlanningOwnerAccess &owner) {
                return owner.host_service<Node>("recursive", [&](PlanningOwnerAccess &nested) {
                    return nested.make_local<Node>(facts, 999);
                });
            });
        });
        auto recovered = access.host_service<Node>("recursive", [&](PlanningOwnerAccess &owner) {
            return owner.make_local<Node>(facts, 305);
        });
        check(recovered->value() == 305, "recursive same-key failure removes the pending reservation");
        rejects([&] { (void)access.host_service<Node>("empty", [](PlanningOwnerAccess &) { return PlanningBorrow<Node>{}; }); });
        auto nonempty = access.host_service<Node>("empty", [&](PlanningOwnerAccess &owner) {
            return owner.make_local<Node>(facts, 306);
        });
        check(nonempty->value() == 306, "empty factory result is rejected without caching an entry");
        auto marker = std::make_shared<int>(7);
        std::weak_ptr<int> weak_marker = marker;
        (void)access.host_service<Node>("immediate", [marker, facts](PlanningOwnerAccess &owner) {
            check(*marker == 7, "factory capture remains live during immediate invocation");
            return owner.make_local<Node>(facts, 307);
        });
        marker.reset();
        check(weak_marker.expired(), "host service registry must not retain its factory or native captures");
        auto view = access.host_service<MixinView>("mixin", [&](PlanningOwnerAccess &owner) {
            return owner.cast<MixinView>(owner.make_local<MixinNode>(mixin_facts, 401));
        });
        auto view_again = access.host_service<MixinView>("mixin", [&](PlanningOwnerAccess &) -> PlanningBorrow<MixinView> {
            throw std::runtime_error("mixin service unexpectedly rebuilt");
        });
        check(view == view_again && access.cast<const MixinNode>(view)->value() == 401,
            "service registry stores canonical allocation while preserving an official mixin view");
        external = access.export_root(first);
    });
    rejects([&] { host.close(); });
    host.collect();
    check(facts->destroyed == 0 && mixin_facts->destroyed == 0, "service roots survive ordinary full collection");
    other.invoke([&](PlanningOwnerAccess &access) {
        auto own = access.host_service<Node>("builtin", [&](PlanningOwnerAccess &owner) {
            return owner.make_local<Node>(other_facts, 501);
        });
        check(own->value() == 501, "another host has an independent service registry");
    });
    other.close();
    check(other_facts->created == 1 && other_facts->destroyed == 1, "service-only heap can close and finalize its values");
    external.reset();
    host.collect();
    check(facts->destroyed == 0, "retiring external roots leaves internal service ownership intact until host close");
    host.close();
    check(facts->created == 7 && facts->destroyed == facts->created && mixin_facts->destroyed == 1,
        "close withdraws all service roles from the canonical registry before final collection");

    auto retained_facts = std::make_shared<Facts>();
    PlanningRoot<const Node> retained;
    {
        PlanningHeapHost facade;
        retained = facade.export_root([&](PlanningOwnerAccess &access) {
            return access.host_service<Node>("outliving-facade", [&](PlanningOwnerAccess &owner) {
                return owner.make_local<Node>(retained_facts, 601);
            });
        });
    }
    check(retained_facts->destroyed == 0, "external service root keeps the host alive after its facade retires");
    retained.reset();
    check(retained_facts->destroyed == 1, "last external root tears down service-only ownership without a Control cycle");
    auto service_only_facts = std::make_shared<Facts>();
    {
        PlanningHeapHost facade;
        facade.invoke([&](PlanningOwnerAccess &access) {
            (void)access.host_service<Node>("service-only", [&](PlanningOwnerAccess &owner) {
                return owner.make_local<Node>(service_only_facts, 602);
            });
        });
    }
    check(service_only_facts->destroyed == 1, "service roots do not retain the host facade or Control");
}

void copyable_frame_protocol() {
    PlanningHeapHost host;
    PlanningHeapHost foreign;
    auto facts = std::make_shared<Facts>();
    auto root = host.make_root<Node>(facts, 81);
    auto foreign_facts = std::make_shared<Facts>();
    auto foreign_root = foreign.make_root<Node>(foreign_facts, 82);
    cppgc::Member<Node> foreign_member;
    foreign.invoke([&](PlanningOwnerAccess &access) { foreign_member = access.member(access.borrow(foreign_root)); });
    auto dispatcher = host.dispatcher();
    std::unique_ptr<PlanningBorrow<Node>> escaped;
    std::unique_ptr<PlanningOwnerAccess> escaped_access;
    host.invoke([&](PlanningOwnerAccess &access) {
        check(!access.local(cppgc::Member<Node>{}), "empty Member is valid only in its live owner frame");
        auto first = access.borrow(root);
        auto copy = first;
        auto moved = std::move(copy);
        check(!copy && access.same_identity(first, moved), "copy/move preserves actual object identity");
        std::vector<PlanningBorrow<Node>> values{first, moved};
        PlanningBorrow<Node> assigned;
        assigned = values.front();
        assigned = std::move(values.back());
        auto base = access.cast<PlanningHeapObject>(assigned);
        auto readonly = access.cast<const Node>(base);
        check(readonly->value() == 81 && access.same_identity(first, readonly), "const/cast views preserve identity");
        check(!access.cast<PreparedNode>(base), "wrong dynamic cast is empty rather than a different node");
        static_assert(std::is_same_v<decltype(access.member(readonly)), cppgc::Member<const Node>>);
        auto from_member = access.local(access.member(first));
        check(access.same_identity(first, from_member), "Member promotion uses a real local pin");
        rejects([&] { auto invalid = access.local(foreign_member); });
        rejects([&] { foreign.invoke([](PlanningOwnerAccess &) {}); });
        PlanningBorrow<Node> nested_result;
        dispatcher.invoke([&](PlanningOwnerAccess &nested) {
            auto nested_copy = first;
            nested_result = nested.borrow(root);
            check(nested.same_identity(nested_copy, nested_result), "same-host inline work reuses outer frame");
        });
        bool nested_failed = false;
        try { dispatcher.invoke([&](PlanningOwnerAccess &nested) { auto value = nested.borrow(root); throw std::runtime_error("nested"); }); }
        catch (const std::runtime_error &) { nested_failed = true; }
        check(nested_failed && first->value() == 81 && nested_result->value() == 81,
            "nested success and exception do not retire outer pins");
        std::atomic<unsigned> rejected{0};
        std::thread outsider([&] {
            try { (void)CurrentAccess::get(); } catch (const std::logic_error &) { ++rejected; }
            try { auto invalid = first; } catch (const std::logic_error &) { ++rejected; }
            try { auto invalid = std::move(first); } catch (const std::logic_error &) { ++rejected; }
            try { (void)first->value(); } catch (const std::logic_error &) { ++rejected; }
            try { (void)access.local(cppgc::Member<Node>{}); } catch (const std::logic_error &) { ++rejected; }
        });
        outsider.join();
        check(rejected == 5 && first->value() == 81, "off-owner current access, copy/move/deref and empty Member access reject");
        escaped_access.reset(new PlanningOwnerAccess(CurrentAccess::get()));
        escaped = std::make_unique<PlanningBorrow<Node>>(first);
        root.reset();
    });
    rejects([&] { (void)escaped_access->local(cppgc::Member<Node>{}); });
    dispatcher = {};
    host.collect();
    check(facts->destroyed == 1, "frame exit releases pins even while escaped copies exist");
    rejects([&] { (void)(*escaped)->value(); });
    rejects([&] { auto invalid = *escaped; });
    rejects([&] { auto invalid = std::move(*escaped); });
    auto fresh = host.make_root<Node>(facts, 83);
    host.invoke([&](PlanningOwnerAccess &access) {
        auto current = access.borrow(fresh);
        const auto member = access.member(current);
        check(access.local(member) == current, "fresh Member resolves in the new frame");
        rejects([&] { (void)access.cast<PreparedNode>(*escaped); });
        rejects([&] { (void)escaped_access->local(member); });
        rejects([&] { (void)escaped_access->local(cppgc::Member<Node>{}); });
        rejects([&] { current = *escaped; });
        rejects([&] { *escaped = current; });
        rejects([&] { current = std::move(*escaped); });
        check(current->value() == 83, "a new frame cannot renew an expired lease by assignment");
    });
    escaped_access.reset();
    fresh.reset();
    host.close(); // An invalid native cell has no lease and cannot block close.
    check(facts->destroyed == 2, "close finalizes new-frame objects without expired-cell retention");
    std::thread caller([owned = std::move(escaped)]() mutable { owned.reset(); });
    caller.join();
    foreign_root.reset(); foreign.close();
}

void explicit_root_operations() {
    PlanningHeapHost host;
    auto facts = std::make_shared<Facts>();
    auto root = host.make_root<Node>(facts, 91);
    auto retained = host.retain_root(root);
    auto readonly = host.cast_root<const Node>(retained);
    auto base = host.cast_root<PlanningHeapObject>(retained);
    auto wrong = host.cast_root<PreparedNode>(base);
    check(!wrong, "wrong external root cast is empty");
    PlanningRoot<Node> empty;
    check(!host.retain_root(empty) && !host.cast_root<const Node>(empty), "empty external handles remain empty");
    auto exported = host.export_root([&](PlanningOwnerAccess &access) { return access.borrow(root); });
    auto dispatcher = host.dispatcher();
    auto dispatcher_root = dispatcher.export_root([&](PlanningOwnerAccess &access) { return access.borrow(root); });
    auto dispatcher_retained = dispatcher.retain_root(dispatcher_root);
    auto dispatcher_const = dispatcher.cast_root<const Node>(dispatcher_retained);
    root.reset();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto value = access.borrow(retained);
        check(access.same_identity(value, access.borrow(readonly)) &&
              access.same_identity(value, access.borrow(base)) &&
              access.same_identity(value, access.borrow(exported)) &&
              access.same_identity(value, access.borrow(dispatcher_const)), "explicit roots share object, not root tokens");
        auto created = access.make_local<Node>(facts, 92);
        auto temporary = access.export_root(created);
        check(access.borrow(temporary)->value() == 92, "existing prepared factory can publish a local node");
    });
    retained.reset(); readonly.reset(); base.reset(); exported.reset();
    dispatcher_root.reset(); dispatcher_retained.reset(); dispatcher_const.reset(); dispatcher = {};
    host.collect();
    check(facts->created == 2 && facts->destroyed == 2, "external and local roots retire independently");
    host.close();
}

void frame_exception_invalidates_escapes() {
    PlanningHeapHost host;
    auto facts = std::make_shared<Facts>();
    auto root = host.make_root<Node>(facts, 93);
    std::unique_ptr<PlanningBorrow<Node>> escaped;
    auto retained = host.make_root<Node>(facts, 94);
    PlanningFrameStamp failed_frame;
    bool failed = false;
    try {
        host.invoke([&](PlanningOwnerAccess &access) {
            failed_frame = CurrentAccess::get().frame_stamp();
            auto local = access.borrow(root);
            escaped = std::make_unique<PlanningBorrow<Node>>(local);
            check(access.borrow(retained)->value() == 94, "pin both objects in the failed frame");
            root.reset();
            throw std::runtime_error("frame body failed");
        });
    } catch (const std::runtime_error &error) { failed = std::string(error.what()) == "frame body failed"; }
    check(failed, "original callback exception is preserved");
    host.collect();
    check(facts->destroyed == 1, "exceptional pin cleanup preserves only the external root");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto current = CurrentAccess::get();
        current.check_frame(access.frame_stamp());
        rejects([&] { current.check_frame(failed_frame); });
        auto fresh = access.borrow(retained);
        retained.reset();
        check(fresh->value() == 94, "a surviving object binds a fresh pin after exceptional cleanup");
        rejects([&] { (void)(*escaped)->value(); });
    });
    host.collect(); host.close();
    check(facts->destroyed == 2, "exceptional and replacement frames retire all real pins");
    rejects([&] { (void)(*escaped)->value(); });
    escaped.reset();
}

void capture_and_finalizer_boundaries() {
    PlanningHeapHost host;
    auto facts = std::make_shared<Facts>();
    auto root = host.make_root<Node>(facts, 60);
    struct Request {
        PlanningRoot<Node> root;
        std::shared_ptr<std::atomic<bool>> destroyed;
        Request(PlanningRoot<Node> value, std::shared_ptr<std::atomic<bool>> flag)
            : root(std::move(value)), destroyed(std::move(flag)) {}
        ~Request() { *destroyed = true; }
        void operator()(PlanningOwnerAccess &) {}
    };
    auto destroyed = std::make_shared<std::atomic<bool>>(false);
    // The move-only callable owns the last external root. Its actual capture
    // must be destroyed on owner before invoke completion, not held by future.
    auto request = std::make_unique<Request>(std::move(root), destroyed);
    host.invoke([owned = std::move(request)](PlanningOwnerAccess &access) { (*owned)(access); });
    check(*destroyed && facts->destroyed == 0, "callable releases its root before completion without collecting on its stack");
    facts->reentry_host = &host;
    host.collect();
    check(facts->destroyed == 1 && facts->rejected_reentry == 1,
        "independent atomic collection rejects managed finalizer callback reentry");
    host.close();
}

void facade_and_admitted_lifetimes() {
    auto facts = std::make_shared<Facts>();
    PlanningRoot<Node> retained;
    {
        auto host = std::make_unique<PlanningHeapHost>();
        retained = host->make_root<Node>(facts, 70);
        host.reset();
        check(facts->destroyed == 0, "facade destruction cannot reset a heap with an external root");
    }
    retained.reset();
    check(facts->destroyed == 1 && !facts->wrong_owner, "last root owns native host through owner teardown");

    PlanningHeapHost host;
    std::promise<void> entered, resume;
    auto release = resume.get_future().share();
    std::future<void> running;
    ReleasePromise release_running{resume};
    running = std::async(std::launch::async, [&] {
        host.invoke([&](PlanningOwnerAccess &) { entered.set_value(); release.wait(); });
    });
    check(entered.get_future().wait_for(std::chrono::seconds(2)) == std::future_status::ready,
        "admitted owner callback did not enter before deadline");
    bool rejected = false;
    try { host.close(); } catch (const std::logic_error &) { rejected = true; }
    release_running.signal();
    running.get();
    check(rejected, "close rejects admitted callback without waiting on its caller");
    check(host.invoke([](PlanningOwnerAccess &) { return 9; }) == 9, "rejected close preserves open admission");
    host.close();

    auto owner_dropped = std::make_shared<PlanningHeapHost>();
    owner_dropped->invoke([&](PlanningOwnerAccess &) { owner_dropped.reset(); });
    check(!owner_dropped, "last facade can be dropped in owner callback without self join");
}

void dispatcher_lease_lifetimes() {
    PlanningHeapHost host;
    PlanningDispatcher empty;
    rejects([&] { empty.invoke([](PlanningOwnerAccess &) {}); });
    auto dispatcher = host.dispatcher();
    auto copy = dispatcher;
    auto facts = std::make_shared<Facts>();
    auto root = host.make_root<Node>(facts, 81);
    dispatcher.invoke([&](PlanningOwnerAccess &access) {
        dispatcher.assert_owner_thread();
        auto borrowed = access.borrow(root);
        check(borrowed->value() == 81, "host and dispatcher borrow on one owner");
        check(copy.invoke([](PlanningOwnerAccess &) { return 82; }) == 82, "same-owner dispatcher inline reentry");
        // The frame and its pins stay live across inline native cleanup, but
        // neither may be used until the heap admits mutator work again.
        const auto stamp = access.frame_stamp();
        bool denied_current = false, denied_borrow = false, denied_member = false;
        copy.release_native([&] {
            try { (void)CurrentAccess::get(); } catch (const std::logic_error &) { denied_current = true; }
            try { (void)borrowed->value(); } catch (const std::logic_error &) { denied_borrow = true; }
            try { (void)access.member(borrowed); } catch (const std::logic_error &) { denied_member = true; }
        });
        check(denied_current && denied_borrow && denied_member, "native cleanup forbids access through an active frame");
        CurrentAccess::get().check_frame(stamp);
        check(borrowed->value() == 81, "inline cleanup returns to the original live frame");
    });
    rejects([&] { dispatcher.assert_owner_thread(); });
    root.reset();
    facts->reentry_dispatcher = &dispatcher;
    host.collect();
    check(facts->destroyed == 1 && facts->rejected_reentry == 1,
        "collection rejects dispatcher reentry from managed finalizer");
    facts->reentry_dispatcher = nullptr;
    dispatcher = {};
    rejects([&] { host.close(); });
    check(copy.invoke([](PlanningOwnerAccess &) { return 83; }) == 83,
        "live copied lease rejects close without closing admission");
    bool cleaned = false;
    bool callback_rejected = false, allocation_rejected = false;
    copy.release_native([&] {
        cleaned = std::this_thread::get_id() == facts->owner;
        copy.assert_owner_thread();
        try { copy.invoke([](PlanningOwnerAccess &) {}); }
        catch (const std::logic_error &) { callback_rejected = true; }
        try { auto invalid = host.make_root<Node>(facts, 99); }
        catch (const std::logic_error &) { allocation_rejected = true; }
    });
    check(cleaned && callback_rejected && allocation_rejected,
        "native final cleanup stays on owner and cannot admit callbacks or resurrect a managed root");
    copy = {};
    host.close();
    rejects([&] { (void)host.dispatcher(); });

    PlanningDispatcher retained;
    auto retained_facts = std::make_shared<Facts>();
    {
        PlanningHeapHost facade;
        retained = facade.dispatcher();
        auto temporary = facade.make_root<Node>(retained_facts, 84);
        temporary.reset();
    }
    check(retained_facts->destroyed == 0, "dispatcher keeps owner heap alive after facade release");
    retained.invoke([](PlanningOwnerAccess &) {});
    retained.release_native([&] {
        check(std::this_thread::get_id() == retained_facts->owner, "late native cleanup remains on same owner");
    });
    retained = {};
    check(retained_facts->destroyed == 1 && !retained_facts->wrong_owner,
        "last native dispatcher release completes ordinary lifecycle heap teardown");
}

struct CollectionPause {
    std::promise<void> entered;
    std::shared_future<void> release;
};
// Test-only atomic collection gate: it never touches another managed object or
// invokes a host callback. This makes the external release/collection race exact.
class CollectionGate final : public PlanningHeapObject {
public:
    CollectionGate(PlanningOwnerAccess &access, std::shared_ptr<CollectionPause> pause) noexcept
        : PlanningHeapObject(access), pause_(std::move(pause)) {}
    ~CollectionGate() noexcept override { pause_->entered.set_value(); pause_->release.wait(); }
private:
    std::shared_ptr<CollectionPause> pause_;
};
void dispatcher_cleanup_queues_after_collection() {
    using namespace std::chrono_literals;
    PlanningHeapHost host;
    auto dispatcher = host.dispatcher();
    auto pause = std::make_shared<CollectionPause>();
    std::promise<void> release;
    pause->release = release.get_future().share();
    auto entered = pause->entered.get_future();
    auto root = host.make_root<CollectionGate>(pause);
    root.reset();
    std::future<void> collecting, cleaned;
    ReleasePromise release_collection{release};
    collecting = std::async(std::launch::async, [&] { host.collect(); });
    check(entered.wait_for(2s) == std::future_status::ready,
        "collection finalizer did not enter before deadline");
    cleaned = std::async(std::launch::async, [dispatcher] {
        dispatcher.release_native([] {});
    });
    const bool blocked = cleaned.wait_for(10ms) == std::future_status::timeout;
    release_collection.signal();
    collecting.get(); cleaned.get();
    check(blocked, "external native cleanup queues behind active atomic collection");
    dispatcher = {};
    host.close();
}
void dispatcher_invocation_queues_after_collection() {
    using namespace std::chrono_literals;
    PlanningHeapHost host;
    auto dispatcher = host.dispatcher();
    auto facts = std::make_shared<Facts>();
    auto alive = host.make_root<Node>(facts, 901);
    auto pause = std::make_shared<CollectionPause>();
    std::promise<void> release_collection, release_callback, submitted, callback_entered;
    pause->release = release_collection.get_future().share();
    auto collection_entered = pause->entered.get_future();
    auto callback_release = release_callback.get_future().share();
    auto submission_started = submitted.get_future();
    auto entered_callback = callback_entered.get_future();
    auto gate = host.make_root<CollectionGate>(pause);
    gate.reset();
    // Declare futures before this guard, so any failed assertion releases both
    // owner gates before a future destructor waits for its asynchronous task.
    std::future<void> collecting, queued;
    struct ReleaseGates {
        std::promise<void> &collection, &callback;
        bool collection_done = false, callback_done = false;
        void release_collection() { if (!collection_done) { collection.set_value(); collection_done = true; } }
        void release_callback() { if (!callback_done) { callback.set_value(); callback_done = true; } }
        ~ReleaseGates() { release_collection(); release_callback(); }
    } releases{release_collection, release_callback};
    collecting = std::async(std::launch::async, [&] { host.collect(); });
    check(collection_entered.wait_for(2s) == std::future_status::ready,
        "collection finalizer did not enter before deadline");
    collection_entered.get();
    queued = std::async(std::launch::async, [&, dispatcher] {
        submitted.set_value();
        try {
            dispatcher.invoke([&](PlanningOwnerAccess &access) {
                auto object = access.borrow(alive);
                check(object->value() == 901, "queued callback must borrow its surviving external root after GC");
                dispatcher.invoke([&](PlanningOwnerAccess &nested) {
                    check(nested.same_identity(object, nested.borrow(alive)),
                        "queued callback inline reentry must reuse the current live frame");
                    alive.reset();
                    check(object->value() == 901, "nested root release must leave the outer frame pin valid");
                });
                callback_entered.set_value();
                callback_release.wait();
                throw std::runtime_error("queued planning callback failure");
            });
        } catch (...) {
            // If admission or nested work fails before the callback announces
            // entry, expose that error instead of waiting forever on its gate.
            try { callback_entered.set_exception(std::current_exception()); } catch (const std::future_error &) {}
            throw;
        }
    });
    check(submission_started.wait_for(2s) == std::future_status::ready,
        "external dispatcher caller did not submit before deadline");
    submission_started.get();
    check(queued.wait_for(10ms) == std::future_status::timeout,
        "external dispatcher invocation during atomic GC must wait instead of throwing");
    check(entered_callback.wait_for(0ms) == std::future_status::timeout,
        "external callback must not enter its owner frame during the collection pause");
    rejects([&] { host.close(); });
    releases.release_collection();
    check(entered_callback.wait_for(2s) == std::future_status::ready,
        "queued owner callback did not enter before deadline");
    entered_callback.get();
    check(!alive, "nested inline root reset must complete before the queued callback pauses");
    rejects([&] { host.close(); }); // Admitted callback, frame pin and native lease remain alive.
    collecting.get();
    releases.release_callback();
    bool failed = false;
    try { queued.get(); }
    catch (const std::runtime_error &error) { failed = std::string(error.what()) == "queued planning callback failure"; }
    check(failed, "queued callback exception must return to its external caller without poisoning owner admission");
    rejects([&] { host.close(); }); // The dispatcher lease alone still prevents close.
    dispatcher = {};
    host.collect();
    check(facts->destroyed == 1 && !facts->wrong_owner,
        "the next independent collection retires the node after the failed callback releases all frame pins");
    host.close();
}
} // namespace

TEST(PlanningHeap, ShutdownTimingFollowsFinalCollectionOnce) {
    static std::atomic<unsigned> records{0};
    records = 0;
    auto facts = std::make_shared<Facts>();
    PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        heap_detail::observe_current_heap_shutdown("query", [](const std::string &label,
                const heap_detail::ShutdownTiming &timing) noexcept {
            if (label == "query" && timing.begin_steady_ns <= timing.collect_begin_steady_ns &&
                timing.collect_begin_steady_ns <= timing.collect_end_steady_ns &&
                timing.collect_end_steady_ns <= timing.end_steady_ns && timing.objects_before_collection == 1)
                ++records;
        });
    });
    host.collect();
    auto root = host.make_root<Node>(facts, 7);
    rejects([&] { host.close(); });
    EXPECT_EQ(records.load(), 0u);
    root.reset();
    host.close();
    host.close();
    EXPECT_EQ(records.load(), 1u);
    EXPECT_EQ(facts->destroyed.load(), 1u);
}

TEST(PlanningHeap, ConcurrentProcessHosts) {
    concurrent_process_hosts();
}

TEST(PlanningHeap, PreparedConstructionContract) {
    prepared_construction_contract();
}

TEST(PlanningHeap, CyclesAndOpaqueRoots) {
    cycles_and_opaque_roots();
}

TEST(PlanningHeap, BorrowedLifetimeAndRejection) {
    borrowed_lifetime_and_rejection();
}

TEST(PlanningHeap, ManagedAllocationLayoutGate) {
    managed_allocation_layout_gate();
}

TEST(PlanningHeap, IndexedMixinLookupAndCollection) {
    indexed_mixin_lookup_and_collection();
}

TEST(PlanningHeap, SharedFramePinsAndSlotGrowth) {
    shared_frame_pins_and_slot_growth();
}

TEST(PlanningHeap, CurrentFramesAndMixinViews) {
    current_frames_and_mixin_views();
}

TEST(PlanningHeap, OpaqueObjectIdentityKeys) {
    opaque_object_identity_keys();
}

TEST(PlanningHeap, HostServiceRoots) {
    host_service_roots();
}

TEST(PlanningHeap, CopyableFrameProtocol) {
    copyable_frame_protocol();
}

TEST(PlanningHeap, ExplicitRootOperations) {
    explicit_root_operations();
}

TEST(PlanningHeap, FrameExceptionInvalidatesEscapes) {
    frame_exception_invalidates_escapes();
}

TEST(PlanningHeap, CaptureAndFinalizerBoundaries) {
    capture_and_finalizer_boundaries();
}

TEST(PlanningHeap, FacadeAndAdmittedLifetimes) {
    facade_and_admitted_lifetimes();
}

TEST(PlanningHeap, DispatcherLeaseLifetimes) {
    dispatcher_lease_lifetimes();
}

TEST(PlanningHeap, DispatcherCleanupQueuesAfterCollection) {
    dispatcher_cleanup_queues_after_collection();
}

TEST(PlanningHeap, DispatcherInvocationQueuesAfterCollection) {
    dispatcher_invocation_queues_after_collection();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
