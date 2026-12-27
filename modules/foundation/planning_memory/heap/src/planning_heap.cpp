// Standalone cppgc 12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1.
// Real Heap/Persistent/Member semantics; no legacy shared ownership graph bridge.
#include "lemo/execution/planning_heap.hpp"
#include "lemo/execution/planning_heap_trace.hpp"
#include <cppgc/default-platform.h>
#include <cppgc/heap.h>
#include <cppgc/heap-state.h>
#include <cppgc/persistent.h>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <map>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>


namespace lemo::execution::heap_detail {
// Native-only marker: deliberately no payload or back-reference.
struct IdentityCell {};
namespace {
struct ProcessRuntime {
    ProcessRuntime() {
        cppgc::InitializeProcess();
        try { platform = std::make_shared<cppgc::DefaultPlatform>(); }
        catch (...) { cppgc::ShutdownProcess(); throw; }
    }
    ~ProcessRuntime() {
        if (heaps.load() != 0) std::terminate();
        platform.reset();
        cppgc::ShutdownProcess();
    }
    std::shared_ptr<cppgc::Platform> platform;
    std::atomic<size_t> heaps{0};
};
std::shared_ptr<ProcessRuntime> process_runtime() {
    static auto runtime = std::make_shared<ProcessRuntime>();
    return runtime;
}
struct HeapState;
struct ObjectRecord;
using ObjectIndex = std::map<const void *, ObjectRecord *, std::less<const void *>>;
struct ObjectRecord {
    HeapState *state;
    PlanningHeapObject *object = nullptr;
    bool completed = false; // Set only after cppgc completion and the public GC-base layout gate.
    std::shared_ptr<IdentityCell> identity; // Only this record strongly owns its marker.
    ObjectRecord *previous = nullptr, *next = nullptr;
    ObjectIndex::node_type index_node;
    ObjectIndex::iterator position;
    // One owner runs one outer frame at a time. Nested calls share it.
    // This native cell only names that frame weakly and owns no GC root.
    std::shared_ptr<BorrowPin> frame_pin;
    explicit ObjectRecord(HeapState *owner) : state(owner) {
        // Reserve the native tree node before cppgc placement construction.
        ObjectIndex reservation;
        reservation.emplace(nullptr, this);
        index_node = reservation.extract(reservation.begin());
    }
};
enum class RootRole { External, Borrow, Service };
struct HeapState {
    struct Entry {
        cppgc::Persistent<PlanningHeapObject> object;
        RootRole role;
    };
    const std::thread::id owner = std::this_thread::get_id();
    std::shared_ptr<ProcessRuntime> runtime;
    std::unique_ptr<cppgc::Heap> heap;
    using Roots = std::map<uint64_t, Entry>;
    Roots roots;
    std::map<std::pair<std::type_index, std::string>, uint64_t> services; // Zero token means factory in progress.
    uint64_t next = 0;
    size_t live_objects = 0;
    ObjectRecord *objects = nullptr;
    // Non-owning acceleration of the native records, never a GC root. Keys
    // are completed allocation starts (the public GC-base layout gate).
    ObjectIndex object_index;
    bool collecting = false;
    bool native_cleanup = false;
    ShutdownObserver shutdown_observer = nullptr;
    std::string shutdown_label;
    void assert_owner() const {
        if (owner != std::this_thread::get_id()) throw std::logic_error("planning heap access requires owner thread");
    }
    void assert_mutator() const {
        assert_owner();
        assert_mutator_state(heap->GetHeapHandle());
    }
    void assert_mutator_state(const cppgc::HeapHandle &handle) const {
        // The fixed public API also catches allocation-triggered collections,
        // not only the explicit host collection flag.
        if (collecting || native_cleanup || cppgc::subtle::HeapState::IsInAtomicPause(handle) ||
                cppgc::subtle::HeapState::IsSweepingOnOwningThread(handle))
            throw std::logic_error("planning finalizers/native cleanup cannot reenter callbacks, allocate or resurrect roots");
    }
    void collect() {
        assert_owner();
        if (collecting) throw std::logic_error("planning heap collection is not reentrant");
        collecting = true;
        struct EndCollection { bool &flag; ~EndCollection() { flag = false; } } end{collecting};
        heap->ForceGarbageCollectionSlow("lemo planning heap", "owner boundary",
            cppgc::Heap::StackState::kNoHeapPointers);
    }
};
class Lifecycle final : public OwnerLifecycle {
public:
    explicit Lifecycle(std::shared_ptr<std::unique_ptr<HeapState>> slot) : slot_(std::move(slot)) {}
    void start() override {
        auto runtime = process_runtime();
        auto state = std::make_unique<HeapState>();
        state->runtime = runtime;
        cppgc::Heap::HeapOptions options;
        options.marking_support = cppgc::Heap::MarkingType::kAtomic;
        options.sweeping_support = cppgc::Heap::SweepingType::kAtomic;
        state->heap = cppgc::Heap::Create(runtime->platform, std::move(options));
        if (!state->heap) throw std::runtime_error("cppgc failed to create planning heap");
        ++runtime->heaps;
        *slot_ = std::move(state);
    }
    void stop() noexcept override {
        if (!*slot_) return;
        auto &state = **slot_;
        // Executor calls this only after every admitted callable/capture has
        // unwound. No managed pointer or user Borrow remains on this stack.
        if (state.owner != std::this_thread::get_id()) std::terminate();
        const auto observer = state.shutdown_observer;
        auto label = std::move(state.shutdown_label);
        const auto timestamp = [observer]() -> uint64_t {
            if (!observer) return 0;
            using namespace std::chrono;
            return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
        };
        const auto begin = timestamp();
        // Services are internal roots only. Once all admitted work/external
        // roots/leases have gone, retire their keys and registry entries before
        // the final full collection. They never retain Control themselves.
        for (const auto &service : state.services) {
            const auto found = state.roots.find(service.second);
            if (!service.second || found == state.roots.end() || found->second.role != RootRole::Service)
                std::terminate();
            state.roots.erase(found);
        }
        state.services.clear();
        if (!state.roots.empty()) std::terminate();
        const auto objects = state.live_objects;
        const auto collect_begin = timestamp();
        state.collect();
        const auto collect_end = timestamp();
        if (state.live_objects != 0 || state.objects != nullptr || !state.object_index.empty()) std::terminate();
        auto runtime = state.runtime;
        state.heap.reset();
        slot_->reset();
        --runtime->heaps;
        if (observer) observer(label, {begin, collect_begin, collect_end, timestamp(), objects});
    }
private:
    const std::shared_ptr<std::unique_ptr<HeapState>> slot_;
};
} // namespace

struct ViewKey {
    const void *candidate;
    bool (*matches)(PlanningHeapObject *, const void *);
    bool operator==(const ViewKey &other) const noexcept {
        return candidate == other.candidate && matches == other.matches;
    }
};
// Spark 4.0.1 AppendOnlyMap: typed views live for the whole frame, so
// probing never needs tombstones. A hit still requires the exact address
// and matcher, and the caller checks the pin against the live frame.
class ViewIndex {
    struct Slot {
        ViewKey key{};
        std::shared_ptr<BorrowPin> pin;
    };
    // Like V8's DescriptorLookupCache, check both parts of the key even
    // for recent hits. These are hints into the append-only native table,
    // never owners of pins, managed objects, or frame lifetimes.
    struct Hint {
        ViewKey key{};
        const std::shared_ptr<BorrowPin> *pin = nullptr;
    };
    std::array<Hint, 256> recent_{};
    std::vector<Slot> slots_;
    size_t count_ = 0;

    Hint &hint_for(const ViewKey &key) noexcept {
        const auto index = (reinterpret_cast<uintptr_t>(key.candidate) >> 4) ^
            (reinterpret_cast<uintptr_t>(key.matches) >> 2);
        return recent_[index & (recent_.size() - 1)];
    }
    static size_t hash(const ViewKey &key) noexcept {
        // Mix the aligned addresses before masking (DuckDB 2.0 MurmurHash64).
        uint64_t value = reinterpret_cast<uintptr_t>(key.candidate) ^
            reinterpret_cast<uintptr_t>(key.matches);
        value ^= value >> 32;
        value *= 0xd6e8feb86659fd93ULL;
        value ^= value >> 32;
        value *= 0xd6e8feb86659fd93ULL;
        return static_cast<size_t>(value ^ (value >> 32));
    }
    static Slot &locate(std::vector<Slot> &slots, const ViewKey &key) noexcept {
        // Triangular offsets visit every slot for a power-of-two capacity.
        const size_t mask = slots.size() - 1;
        size_t index = hash(key) & mask;
        for (size_t step = 1; ; ++step) {
            auto &slot = slots[index];
            if (!slot.pin || slot.key == key) return slot;
            index = (index + step) & mask;
        }
    }
    void grow() {
        if (slots_.size() > slots_.max_size() / 2)
            throw std::length_error("planning view index capacity exhausted");
        // Allocate first. Relocating shared pins cannot throw or move a root.
        std::vector<Slot> next(slots_.empty() ? 8 : slots_.size() * 2);
        for (auto &slot : slots_) {
            if (slot.pin) locate(next, slot.key) = std::move(slot);
        }
        recent_.fill({});
        slots_.swap(next);
    }
public:
    const std::shared_ptr<BorrowPin> *find(const ViewKey &key) {
        auto &hint = hint_for(key);
        if (hint.key == key) return hint.pin;
        if (slots_.empty()) return {};
        auto &slot = locate(slots_, key);
        if (!slot.pin) return nullptr;
        hint = {key, &slot.pin};
        return &slot.pin;
    }
    void insert(const ViewKey &key, const std::shared_ptr<BorrowPin> &pin) {
        // Leave at least a quarter empty. Re-probe after authentication:
        // no slot reference survives a matcher call or a resize.
        if (count_ >= slots_.size() - slots_.size() / 4) grow();
        auto &slot = locate(slots_, key);
        if (slot.pin) return;
        slot.key = key;
        slot.pin = pin;
        hint_for(key) = {key, &slot.pin};
        ++count_;
    }
};
struct AccessFrame {
    const std::shared_ptr<Control> control;
    HeapState *const state;
    const std::thread::id owner = std::this_thread::get_id();
    std::atomic<bool> active{true};
    ConstructionScope *construction = nullptr;
    // Map insertion and unrelated root removal preserve these iterators.
    // The Borrow Persistent keeps its native record alive until withdrawal.
    struct PinSlot {
        uint64_t token;
        HeapState::Roots::iterator root;
        ObjectRecord *record;
    };
    std::vector<PinSlot> pins;
    // Non-owning lookup hints into this frame's existing root registry. No
    // managed pointer/Persistent is cached and no root outlives frame cleanup.
    ViewIndex views;
    AccessFrame(std::shared_ptr<Control> value, HeapState *heap) : control(std::move(value)), state(heap) {}
};

// Cells never own a frame, Control, Persistent or managed object. Frame exit
// invalidates all leases and withdraws every pin even if native copies escape.
struct BorrowPin {
    explicit BorrowPin(const std::shared_ptr<AccessFrame> &value) : frame(value) {}
    const std::weak_ptr<AccessFrame> frame;
    uint64_t token = 0;
    size_t slot = 0;
};
namespace {
// The outer owner callback keeps its frame alive. TLS only points to this
// stack guard. Nested calls use the same guard and cannot replace it.
class FrameScope final {
public:
    explicit FrameScope(std::shared_ptr<AccessFrame> value);
    ~FrameScope() noexcept;
    FrameScope(const FrameScope &) = delete;
    FrameScope &operator=(const FrameScope &) = delete;

    const std::shared_ptr<AccessFrame> frame;
    const cppgc::HeapHandle &handle;
};
thread_local const FrameScope *current_frame = nullptr;
}

class DispatcherLease final {
public:
    explicit DispatcherLease(std::shared_ptr<Control> value) : owner(std::move(value)) {}
    ~DispatcherLease() noexcept;
    const std::shared_ptr<Control> owner;
    bool active = false;
};

class Control final : public std::enable_shared_from_this<Control> {
public:
    Control() : slot_(std::make_shared<std::unique_ptr<HeapState>>()),
        executor_(std::make_unique<PlanningOwnerExecutor>(std::make_unique<Lifecycle>(slot_))) {}
    ~Control() { executor_->close(); }
    void check_call() {
        if (current_frame && current_frame->frame->control.get() != this)
            throw std::logic_error("planning graph calls cannot bridge different owners");
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || (collecting_ && executor_->is_owner_thread()))
            throw std::logic_error("planning heap is closed or collecting");
        if (executor_->is_owner_thread()) (**slot_).assert_mutator();
    }
    void run(std::function<void(PlanningOwnerAccess &)> action) {
        admit(false);
        struct Exit { Control &owner; ~Exit() { owner.finish(false); } } exit{*this};
        executor_->invoke([this, action = std::move(action)]() mutable {
            (**slot_).assert_mutator();
            if (current_frame) {
                const auto &frame = current_frame->frame;
                if (frame->control.get() != this) throw std::logic_error("planning owner frame mismatch");
                check_frame(frame);
                PlanningOwnerAccess access(frame);
                action(access);
                return;
            }
            auto frame = std::make_shared<AccessFrame>(shared_from_this(), slot_->get());
            FrameScope scope(std::move(frame));
            PlanningOwnerAccess access(scope.frame);
            action(access);
        });
    }
    void clear_frame_pins(AccessFrame &frame) noexcept {
        auto &state = *frame.state;
        if (state.owner != std::this_thread::get_id() || frame.construction) std::terminate();
        const auto count = frame.pins.size();
        for (const auto &slot : frame.pins) {
            const auto &pin = slot.record->frame_pin;
            if (!pin || pin->token != slot.token || slot.root->first != slot.token ||
                    slot.root->second.role != RootRole::Borrow ||
                    slot.root->second.object.Get() != slot.record->object) std::terminate();
            slot.record->frame_pin.reset();
            state.roots.erase(slot.root);
        }
        frame.pins.clear();
        std::lock_guard<std::mutex> lock(mutex_);
        if (borrows_ < count) std::terminate();
        borrows_ -= count;
    }
    void collect() {
        admit(true);
        struct Exit { Control &owner; ~Exit() { owner.finish(true); } } exit{*this};
        executor_->invoke([this] {
            // Withdraw the collection reservation before the queue may run its
            // next callback, not when the outside caller eventually wakes.
            struct EndCollection { Control &owner; ~EndCollection() { owner.end_collection(); } } end{*this};
            (**slot_).collect();
        });
    }
    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!closed_) {
                if (admitted_ || external_roots_ || borrows_ || dispatcher_leases_)
                    throw std::logic_error("planning heap close requires no admitted work, external roots, borrows or dispatcher leases");
                closed_ = true;
            }
        }
        executor_->close();
    }
    void retain_dispatcher() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || collecting_)
            throw std::logic_error("planning heap is closed or collecting");
        if (executor_->is_owner_thread()) (**slot_).assert_mutator();
        if (dispatcher_leases_ == std::numeric_limits<size_t>::max())
            throw std::overflow_error("planning dispatcher lease capacity exceeded");
        ++dispatcher_leases_;
    }
    void release_dispatcher() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || !dispatcher_leases_) throw std::logic_error("invalid planning dispatcher lease release");
        if (executor_->is_owner_thread()) (**slot_).assert_mutator();
        --dispatcher_leases_;
    }
    void assert_owner() const {
        executor_->assert_owner_thread();
    }
    void release_native(std::function<void()> action) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_ || !dispatcher_leases_)
                throw std::logic_error("native planning cleanup requires its live dispatcher lease");
            if (executor_->is_owner_thread()) (**slot_).assert_mutator();
            // Like root release, an outside destructor may queue behind an
            // atomic collection. Its live lease prevents owner shutdown.
            ++admitted_;
        }
        struct Exit { Control &owner; ~Exit() { owner.finish(false); } } exit{*this};
        executor_->invoke([this, action = std::move(action)]() mutable {
            auto &state = **slot_;
            state.assert_mutator();
            state.native_cleanup = true;
            struct EndCleanup { HeapState &state; ~EndCleanup() { state.native_cleanup = false; } } end{state};
            action();
        });
    }
    HeapState::Roots::iterator add(HeapState &state, PlanningHeapObject *object, RootRole role) {
        state.assert_owner();
        if (state.next == std::numeric_limits<uint64_t>::max()) throw std::overflow_error("planning root token exhausted");
        const auto token = ++state.next;
        // Tokens are strictly increasing, even across failed insertions.
        auto entry = state.roots.emplace_hint(state.roots.end(), token,
            HeapState::Entry{cppgc::Persistent<PlanningHeapObject>(object), role});
        if (role != RootRole::Service) {
            std::lock_guard<std::mutex> lock(mutex_);
            if (role == RootRole::Borrow) ++borrows_; else ++external_roots_;
        }
        return entry;
    }
    void release(uint64_t token, bool borrow) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_ || (collecting_ && executor_->is_owner_thread()))
                throw std::logic_error("planning finalizers cannot release or resurrect roots");
            // An external destructor may queue behind an atomic collection.
            // Its existing Persistent remains registered until owner release.
            ++admitted_;
        }
        struct Exit { Control &owner; ~Exit() { owner.finish(false); } } exit{*this};
        executor_->invoke([this, token, borrow] {
            auto &state = **slot_;
            state.assert_mutator();
            const auto found = state.roots.find(token);
            if (found == state.roots.end() || found->second.role != (borrow ? RootRole::Borrow : RootRole::External))
                throw std::logic_error("planning root release has invalid owner token");
            state.roots.erase(found);
            std::lock_guard<std::mutex> lock(mutex_);
            if (borrow) --borrows_; else --external_roots_;
        });
    }
private:
    void admit(bool collection) {
        if (current_frame && current_frame->frame->control.get() != this)
            throw std::logic_error("planning graph calls cannot bridge different owners");
        std::unique_lock<std::mutex> lock(mutex_);
        const bool on_owner = executor_->is_owner_thread();
        if (closed_ || (collecting_ && (collection || on_owner)))
            throw std::logic_error("planning heap is closed or collecting");
        if (on_owner) (**slot_).assert_mutator();
        if (collection && (admitted_ || borrows_))
            throw std::logic_error("planning collection requires an independent owner boundary");
        if (collection) collecting_ = true;
        ++admitted_;
        if (!collection && !on_owner) {
            // Admission precedes waiting so close cannot retire this callback.
            // Waiting before dispatch also closes the collection admission ->
            // enqueue window: a callback can never overtake the reserved GC.
            try { collection_finished_.wait(lock, [this] { return !collecting_; }); }
            catch (...) { --admitted_; throw; }
        }
    }
    void end_collection() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            collecting_ = false;
        }
        collection_finished_.notify_all();
    }
    void finish(bool collection) noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!admitted_) std::terminate();
            --admitted_;
            // This collection still contributed one admission until now, so
            // a subsequent collection could not reserve a new flag meanwhile.
            // Also handles an exception before the GC task could be enqueued.
            if (collection) collecting_ = false;
        }
        if (collection) collection_finished_.notify_all();
    }
    std::mutex mutex_;
    std::condition_variable collection_finished_;
    size_t admitted_ = 0, external_roots_ = 0, borrows_ = 0, dispatcher_leases_ = 0;
    bool closed_ = false, collecting_ = false;
    const std::shared_ptr<std::unique_ptr<HeapState>> slot_;
    const std::unique_ptr<PlanningOwnerExecutor> executor_;
};

DispatcherLease::~DispatcherLease() noexcept {
    if (!active) return;
    try { owner->release_dispatcher(); } catch (...) { std::terminate(); }
}

std::shared_ptr<Control> create_control() { return std::make_shared<Control>(); }
std::shared_ptr<DispatcherLease> create_dispatcher(const std::shared_ptr<Control> &owner) {
    auto lease = std::make_shared<DispatcherLease>(owner);
    owner->retain_dispatcher();
    lease->active = true;
    return lease;
}
std::shared_ptr<Control> dispatcher_control(const std::shared_ptr<DispatcherLease> &lease) {
    if (!lease || !lease->active) throw std::logic_error("empty planning dispatcher");
    return lease->owner;
}
void check_dispatcher_owner(const std::shared_ptr<DispatcherLease> &lease) {
    dispatcher_control(lease)->assert_owner();
}
void release_native(const std::shared_ptr<DispatcherLease> &value, std::function<void()> action) noexcept {
    // Keep the lease alive even when native cleanup drops its original envelope.
    const auto lease = value;
    try { dispatcher_control(lease)->release_native(std::move(action)); }
    catch (...) { std::terminate(); }
}
void check_call(const std::shared_ptr<Control> &owner) { owner->check_call(); }
void run(const std::shared_ptr<Control> &owner, std::function<void(PlanningOwnerAccess &)> action) { owner->run(std::move(action)); }
void collect(const std::shared_ptr<Control> &owner) { owner->collect(); }
void close(const std::shared_ptr<Control> &owner) { owner->close(); }
void release_root(const std::shared_ptr<Control> &owner, uint64_t token) noexcept {
    try { owner->release(token, false); } catch (...) { std::terminate(); }
}
namespace {
FrameScope::FrameScope(std::shared_ptr<AccessFrame> value)
    : frame(std::move(value)), handle(frame->state->heap->GetHeapHandle()) {
    if (current_frame) throw std::logic_error("planning owner frame already installed");
    // Only this owner thread can see the installed scope. Both owner IDs
    // are immutable and the guard cannot be copied or moved.
    const auto thread = std::this_thread::get_id();
    if (frame->owner != thread || frame->state->owner != thread)
        throw std::logic_error("planning heap access requires owner thread");
    current_frame = this;
}
FrameScope::~FrameScope() noexcept {
    // Invalidate and detach before withdrawing any roots, including on throw.
    frame->active.store(false, std::memory_order_release);
    current_frame = nullptr;
    frame->control->clear_frame_pins(*frame);
}

[[noreturn, gnu::cold]] void reject_borrow(const char *reason) {
    throw std::logic_error(reason);
}

const std::shared_ptr<AccessFrame> &checked_current_frame() {
    const auto *scope = current_frame;
    if (!scope || !scope->frame->active.load(std::memory_order_acquire))
        reject_borrow("planning borrow requires its live owner callback scope");
    const auto &frame = scope->frame;
    // TLS proves thread ownership, but GC and cleanup can start mid-callback.
    frame->state->assert_mutator_state(scope->handle);
    return frame;
}
void check_frame_slot(const AccessFrame &frame, const BorrowPin &pin) {
    // Borrow roots are registered once and only withdrawn at frame exit,
    // after active=false. Vector growth preserves these numeric slot indices.
    if (!pin.token || pin.slot >= frame.pins.size() || frame.pins[pin.slot].token != pin.token)
        reject_borrow("planning borrow pin is no longer registered");
}
void check_registered_pin(const std::shared_ptr<AccessFrame> &frame, const BorrowPin &pin) {
    // Only the checked callback's strong reference is needed. Weak ownership
    // distinguishes exited frames even if addresses, slots and tokens recur.
    if (pin.frame.owner_before(frame) || frame.owner_before(pin.frame))
        reject_borrow("planning borrow requires its live owner callback scope");
    check_frame_slot(*frame, pin);
}
const AccessFrame *checked_pin_pair(const std::shared_ptr<BorrowPin> &left,
                                    const std::shared_ptr<BorrowPin> &right) {
    if (!left && !right) return nullptr;
    const auto &frame = checked_current_frame();
    if (left) check_registered_pin(frame, *left);
    if (right && right != left) check_registered_pin(frame, *right);
    return frame.get();
}
}
void check_frame(const std::shared_ptr<AccessFrame> &frame) {
    const auto &current = checked_current_frame();
    if (frame != current || current.owner_before(frame) || frame.owner_before(current))
        reject_borrow("planning borrow requires its live owner callback scope");
}
namespace {
// Both entry points check the frame before this lookup. No callback or
// allocation intervenes until matches(), after which pin_record rechecks it.
ObjectRecord *canonical_record_after_check(const AccessFrame &frame, const void *candidate,
                             bool (*matches)(PlanningHeapObject *, const void *)) {
    if (!candidate) return nullptr;
    // A valid view lies inside its completed, non-overlapping allocation.
    // Its nearest preceding allocation start is therefore its canonical base.
    // Unknown/foreign addresses remain opaque: only this trusted object is cast,
    // and the matcher must still confirm the exact candidate address and type.
    auto found = frame.state->object_index.upper_bound(candidate);
    if (found != frame.state->object_index.begin()) {
        auto *record = std::prev(found)->second;
        if (matches(record->object, candidate)) return record;
    }
    throw std::logic_error("planning view requires a completed object from this owner heap");
}
std::shared_ptr<BorrowPin> pin_record(const std::shared_ptr<AccessFrame> &frame, ObjectRecord &record) {
    check_frame(frame);
    if (record.frame_pin) {
        check_registered_pin(frame, *record.frame_pin);
        return record.frame_pin;
    }
    // Finish all fallible native preparation before publishing the root.
    auto pin = std::make_shared<BorrowPin>(frame);
    if (frame->pins.size() == frame->pins.capacity()) {
        const auto capacity = frame->pins.capacity();
        const auto limit = frame->pins.max_size();
        if (capacity == limit) throw std::overflow_error("planning frame pin capacity exhausted");
        const auto next = capacity ? (capacity > limit / 2 ? limit : capacity * 2) : (limit < 8 ? limit : 8);
        frame->pins.reserve(next);
    }
    auto entry = frame->control->add(*frame->state, record.object, RootRole::Borrow);
    pin->slot = frame->pins.size();
    pin->token = entry->first;
    frame->pins.push_back({pin->token, entry, &record});
    record.frame_pin = pin;
    return pin;
}
}
namespace {
// Keep allocation and publication off the typed-view hit path.
[[gnu::noinline]] std::shared_ptr<BorrowPin> register_view(const std::shared_ptr<AccessFrame> &frame, ViewKey key) {
    auto *record = canonical_record_after_check(*frame, key.candidate, key.matches);
    if (!record) throw std::logic_error("cannot pin a null planning view");
    auto pin = pin_record(frame, *record);
    frame->views.insert(key, pin);
    return pin;
}
std::shared_ptr<BorrowPin> lookup_view(const std::shared_ptr<AccessFrame> &frame, const void *candidate,
        bool (*matches)(PlanningHeapObject *, const void *)) {
    const ViewKey key{candidate, matches};
    if (const auto *cached = frame->views.find(key)) {
        // No matcher, allocation or callback between lookup and copying
        // the pin. The canonical object remains rooted until frame exit.
        check_frame_slot(*frame, **cached);
        return *cached;
    }
    return register_view(frame, key);
}
}
std::shared_ptr<BorrowPin> pin_view(const std::shared_ptr<AccessFrame> &frame, const void *candidate,
        bool (*matches)(PlanningHeapObject *, const void *)) {
    check_frame(frame);
    return lookup_view(frame, candidate, matches);
}
void check_pin(const std::shared_ptr<BorrowPin> &pin) {
    if (!pin) reject_borrow("empty planning borrow pin");
    check_registered_pin(checked_current_frame(), *pin);
}
void check_pin_in(const std::shared_ptr<AccessFrame> &frame, const std::shared_ptr<BorrowPin> &pin) {
    check_frame(frame);
    if (pin) check_registered_pin(frame, *pin);
}
void check_pin_pair(const std::shared_ptr<BorrowPin> &left, const std::shared_ptr<BorrowPin> &right) {
    (void)checked_pin_pair(left, right);
}
bool same_pin_identity(const std::shared_ptr<BorrowPin> &left, const std::shared_ptr<BorrowPin> &right) {
    auto frame = checked_pin_pair(left, right);
    if (!left || !right) return !left && !right;
    if (left == right) return true;
    return frame->pins[left->slot].root->second.object.Get() ==
        frame->pins[right->slot].root->second.object.Get();
}
const std::shared_ptr<Control> &control(const std::shared_ptr<AccessFrame> &frame) { check_frame(frame); return frame->control; }
cppgc::AllocationHandle &allocation(const std::shared_ptr<AccessFrame> &frame) {
    check_frame(frame);
    return frame->state->heap->GetAllocationHandle();
}
uint64_t add_root(const std::shared_ptr<AccessFrame> &frame, PlanningHeapObject *object, bool borrow) {
    check_frame(frame);
    return frame->control->add(*frame->state, object, borrow ? RootRole::Borrow : RootRole::External)->first;
}
PlanningHeapObject *resolve(const std::shared_ptr<AccessFrame> &frame, const std::shared_ptr<Control> &owner, uint64_t token) {
    check_frame(frame);
    if (!token || owner != frame->control) throw std::logic_error("planning root belongs to another host or is empty");
    const auto found = frame->state->roots.find(token);
    if (found == frame->state->roots.end() || found->second.role != RootRole::External) throw std::logic_error("invalid external planning root");
    return found->second.object.Get();
}
bool owns(const std::shared_ptr<AccessFrame> &frame, const PlanningHeapObject *object) {
    check_frame(frame);
    // Native address membership rejects a foreign Member without dereferencing
    // that other heap's managed object on this owner.
    if (!object) return false;
    return frame->state->object_index.find(object) != frame->state->object_index.end();
}
std::shared_ptr<AccessFrame> current_access_frame() {
    return checked_current_frame();
}
void observe_current_heap_shutdown(std::string label, ShutdownObserver observer) {
    auto frame = checked_current_frame();
    frame->state->shutdown_label = std::move(label);
    frame->state->shutdown_observer = observer;
}
PlanningHeapObject *canonical(const std::shared_ptr<AccessFrame> &frame, const void *candidate,
                             bool (*matches)(PlanningHeapObject *, const void *)) {
    check_frame(frame);
    auto *record = canonical_record_after_check(*frame, candidate, matches);
    return record ? record->object : nullptr;
}
PlanningHeapObject *pin_object(const std::shared_ptr<AccessFrame> &frame, const std::shared_ptr<BorrowPin> &pin) {
    check_pin_in(frame, pin);
    if (!pin) return nullptr;
    return frame->pins[pin->slot].root->second.object.Get();
}
std::weak_ptr<IdentityCell> object_identity(const std::shared_ptr<AccessFrame> &frame, PlanningHeapObject *object) {
    check_frame(frame);
    if (!object) throw std::invalid_argument("cannot issue planning object identity for a null object");
    const auto found = frame->state->object_index.find(object);
    if (found != frame->state->object_index.end()) {
        auto *record = found->second;
        if (!record->identity) record->identity = std::make_shared<IdentityCell>();
        return record->identity;
    }
    throw std::logic_error("planning object identity requires a completed same-heap object");
}
bool matches_object_identity(const std::shared_ptr<AccessFrame> &frame, const std::weak_ptr<IdentityCell> &key,
                             PlanningHeapObject *object) {
    check_frame(frame);
    if (!object) return false;
    const auto found = frame->state->object_index.find(object);
    if (found != frame->state->object_index.end()) {
        auto *record = found->second;
        if (key.expired() || !record->identity) return false;
        return !key.owner_before(record->identity) && !record->identity.owner_before(key);
    }
    throw std::logic_error("planning identity match requires a completed same-heap object");
}
void object_completed(void *opaque, PlanningHeapObject *object) noexcept {
    auto *record = static_cast<ObjectRecord *>(opaque);
    if (!record || record->object != object || record->completed ||
            record->state->owner != std::this_thread::get_id()) std::terminate();
    if (record->index_node.empty()) std::terminate();
    record->index_node.key() = object;
    // The node was allocated before construction; std::less on native pointer
    // keys cannot throw. No allocation, user callback or GC is introduced here.
    auto inserted = record->state->object_index.insert(std::move(record->index_node));
    if (!inserted.inserted) std::terminate();
    record->position = inserted.position;
    record->completed = true;
}
ServiceScope::ServiceScope(std::shared_ptr<AccessFrame> frame, std::type_index type, std::string name)
    : frame_(std::move(frame)), key_(type, std::move(name)) {
    check_frame(frame_);
    auto &state = *frame_->state;
    const auto inserted = state.services.emplace(key_, 0);
    if (inserted.second) {
        pending_ = true;
        return;
    }
    if (!inserted.first->second) throw std::logic_error("recursive planning host service factory for the same key");
    const auto found = state.roots.find(inserted.first->second);
    if (found == state.roots.end() || found->second.role != RootRole::Service || !owns(frame_, found->second.object.Get()))
        throw std::logic_error("invalid planning host service registry token");
    existing_ = found->second.object.Get();
}
ServiceScope::~ServiceScope() noexcept {
    if (!pending_) return;
    auto &state = *frame_->state;
    if (state.owner != std::this_thread::get_id()) std::terminate();
    const auto found = state.services.find(key_);
    if (found == state.services.end() || found->second) std::terminate();
    state.services.erase(found);
}
void ServiceScope::publish(PlanningHeapObject *object) {
    check_frame(frame_);
    if (!pending_ || !owns(frame_, object)) throw std::logic_error("planning service publication requires a completed same-heap object");
    auto &state = *frame_->state;
    const auto found = state.services.find(key_);
    if (found == state.services.end() || found->second) throw std::logic_error("planning service reservation is no longer pending");
    // The only fallible publication operation is registry insertion. A failure
    // leaves a zero-token reservation which this scope removes on unwind.
    const auto token = frame_->control->add(state, object, RootRole::Service)->first;
    found->second = token;
    pending_ = false;
}
ConstructionScope::ConstructionScope(std::shared_ptr<AccessFrame> frame) : frame_(std::move(frame)) {
    check_frame(frame_);
    if (frame_->construction) throw std::logic_error("planning managed construction cannot consume another pending record");
    // This is the only potentially allocating bookkeeping step. Failure leaves
    // the frame unchanged, before cppgc reserves or constructs managed memory.
    record_ = new ObjectRecord(frame_->state);
    frame_->construction = this;
}
ConstructionScope::~ConstructionScope() noexcept {
    if (!record_) return; // The managed base took ownership without allocation.
    if (frame_->construction != this) std::terminate();
    frame_->construction = nullptr;
    delete static_cast<ObjectRecord *>(record_);
}
void *object_created(const std::shared_ptr<AccessFrame> &frame, PlanningHeapObject *object) noexcept {
    // No throwing validation, allocation, container insertion or callback is
    // allowed after cppgc placement construction has started. The scope above
    // validated owner/mutator access before entering that construction.
    if (!frame->active || frame->owner != std::this_thread::get_id() || !frame->construction || !object)
        std::terminate();
    const auto &handle = frame->state->heap->GetHeapHandle();
    if (frame->state->collecting || cppgc::subtle::HeapState::IsInAtomicPause(handle) ||
            cppgc::subtle::HeapState::IsSweepingOnOwningThread(handle))
        std::terminate(); // An old finalizer must never consume this reservation.
    auto &scope = *frame->construction;
    auto *record = static_cast<ObjectRecord *>(scope.record_);
    if (!record || record->state != frame->state || record->object) std::terminate();
    scope.record_ = nullptr;
    frame->construction = nullptr;
    record->object = object;
    record->next = frame->state->objects;
    if (record->next) record->next->previous = record;
    frame->state->objects = record;
    ++frame->state->live_objects;
    return record;
}
void object_destroyed(void *opaque, PlanningHeapObject *object) noexcept {
    auto *record = static_cast<ObjectRecord *>(opaque);
    auto &state = *record->state;
    if (state.owner != std::this_thread::get_id() || !state.live_objects || record->object != object)
        std::terminate();
    if (record->completed) {
        if (record->frame_pin || record->position->first != object || record->position->second != record)
            std::terminate();
        state.object_index.erase(record->position);
    }
    if (record->previous) record->previous->next = record->next;
    else {
        if (state.objects != record) std::terminate();
        state.objects = record->next;
    }
    if (record->next) record->next->previous = record->previous;
    --state.live_objects;
    delete record;
}
} // namespace lemo::execution::heap_detail

namespace lemo::execution {
const std::shared_ptr<heap_detail::AccessFrame> &CurrentAccess::checked_parent_frame(const Parent &parent) {
    const auto &frame = heap_detail::checked_current_frame();
    heap_detail::check_registered_pin(frame, *parent.pin_);
    return frame;
}
const std::shared_ptr<heap_detail::AccessFrame> &PlanningOwnerAccess::current_for_read() {
    return heap_detail::checked_current_frame();
}
std::shared_ptr<heap_detail::BorrowPin> PlanningOwnerAccess::pin_after_check(
        const std::shared_ptr<heap_detail::AccessFrame> &frame, const void *candidate,
        bool (*matches)(PlanningHeapObject *, const void *)) {
    return heap_detail::lookup_view(frame, candidate, matches);
}
PlanningHeapObject::PlanningHeapObject(PlanningOwnerAccess &access) noexcept : heap_record_(heap_detail::object_created(access.frame_, this)) {}
PlanningHeapObject::~PlanningHeapObject() noexcept { heap_detail::object_destroyed(heap_record_, this); }
PlanningHeapHost::PlanningHeapHost() : control_(heap_detail::create_control()) {}
} // namespace lemo::execution
