// Standalone cppgc 12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1.
// Real Heap/Persistent/Member semantics; no legacy shared ownership graph bridge.
#include "cspark/execution/planning_heap.hpp"
#include <cppgc/default-platform.h>
#include <cppgc/heap.h>
#include <cppgc/heap-state.h>
#include <cppgc/persistent.h>
#include <atomic>
#include <limits>
#include <map>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_set>

namespace cspark::execution::heap_detail {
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
struct HeapState {
    struct Entry {
        cppgc::Persistent<PlanningHeapObject> object;
        bool borrow;
    };
    const std::thread::id owner = std::this_thread::get_id();
    std::shared_ptr<ProcessRuntime> runtime;
    std::unique_ptr<cppgc::Heap> heap;
    std::map<uint64_t, Entry> roots;
    uint64_t next = 0;
    size_t live_objects = 0;
    std::unordered_set<const PlanningHeapObject *> objects;
    bool collecting = false;
    void assert_owner() const {
        if (owner != std::this_thread::get_id()) throw std::logic_error("planning heap access requires owner thread");
    }
    void assert_mutator() const {
        assert_owner();
        // The fixed public API also catches allocation-triggered collections,
        // not only the explicit host collection flag.
        const auto &handle = heap->GetHeapHandle();
        if (collecting || cppgc::subtle::HeapState::IsInAtomicPause(handle) ||
                cppgc::subtle::HeapState::IsSweepingOnOwningThread(handle))
            throw std::logic_error("planning finalizers cannot reenter callbacks, allocate or resurrect roots");
    }
    void collect() {
        assert_owner();
        if (collecting) throw std::logic_error("planning heap collection is not reentrant");
        collecting = true;
        heap->ForceGarbageCollectionSlow("cspark planning heap", "owner boundary",
            cppgc::Heap::StackState::kNoHeapPointers);
        collecting = false;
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
        if (state.owner != std::this_thread::get_id() || !state.roots.empty()) std::terminate();
        state.collect();
        if (state.live_objects != 0 || !state.objects.empty()) std::terminate();
        auto runtime = state.runtime;
        state.heap.reset();
        slot_->reset();
        --runtime->heaps;
    }
private:
    const std::shared_ptr<std::unique_ptr<HeapState>> slot_;
};
} // namespace

struct AccessFrame {
    const std::shared_ptr<Control> control;
    HeapState *const state;
    const std::thread::id owner = std::this_thread::get_id();
    std::atomic<bool> active{true};
    AccessFrame(std::shared_ptr<Control> value, HeapState *heap) : control(std::move(value)), state(heap) {}
};

class Control final : public std::enable_shared_from_this<Control> {
public:
    Control() : slot_(std::make_shared<std::unique_ptr<HeapState>>()),
        executor_(std::make_unique<PlanningOwnerExecutor>(std::make_unique<Lifecycle>(slot_))) {}
    ~Control() { executor_->close(); }
    void check_call() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || collecting_) throw std::logic_error("planning heap is closed or collecting");
        if (executor_->is_owner_thread()) (**slot_).assert_mutator();
    }
    void run(std::function<void(PlanningOwnerAccess &)> action) {
        admit(false);
        struct Exit { Control &owner; ~Exit() { owner.finish(false); } } exit{*this};
        executor_->invoke([this, action = std::move(action)]() mutable {
            (**slot_).assert_mutator();
            auto frame = std::make_shared<AccessFrame>(shared_from_this(), slot_->get());
            struct EndFrame { std::shared_ptr<AccessFrame> frame; ~EndFrame() { frame->active = false; } } end{frame};
            PlanningOwnerAccess access(frame);
            action(access);
        });
    }
    void collect() {
        admit(true);
        struct Exit { Control &owner; ~Exit() { owner.finish(true); } } exit{*this};
        executor_->invoke([this] { (**slot_).collect(); });
    }
    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!closed_) {
                if (admitted_ || external_roots_ || borrows_)
                    throw std::logic_error("planning heap close requires no admitted work, external roots or borrows");
                closed_ = true;
            }
        }
        executor_->close();
    }
    uint64_t add(HeapState &state, PlanningHeapObject *object, bool borrow) {
        state.assert_owner();
        if (state.next == std::numeric_limits<uint64_t>::max()) throw std::overflow_error("planning root token exhausted");
        const auto token = ++state.next;
        state.roots.emplace(token, HeapState::Entry{cppgc::Persistent<PlanningHeapObject>(object), borrow});
        std::lock_guard<std::mutex> lock(mutex_);
        if (borrow) ++borrows_; else ++external_roots_;
        return token;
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
            if (found == state.roots.end() || found->second.borrow != borrow)
                throw std::logic_error("planning root release has invalid owner token");
            state.roots.erase(found);
            std::lock_guard<std::mutex> lock(mutex_);
            if (borrow) --borrows_; else --external_roots_;
        });
    }
private:
    void admit(bool collection) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || collecting_)
            throw std::logic_error("planning heap is closed or collecting");
        if (collection && (admitted_ || borrows_))
            throw std::logic_error("planning collection requires an independent owner boundary");
        if (collection) collecting_ = true;
        ++admitted_;
    }
    void finish(bool collection) noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        --admitted_;
        if (collection) collecting_ = false;
    }
    std::mutex mutex_;
    size_t admitted_ = 0, external_roots_ = 0, borrows_ = 0;
    bool closed_ = false, collecting_ = false;
    const std::shared_ptr<std::unique_ptr<HeapState>> slot_;
    const std::unique_ptr<PlanningOwnerExecutor> executor_;
};

std::shared_ptr<Control> create_control() { return std::make_shared<Control>(); }
void check_call(const std::shared_ptr<Control> &owner) { owner->check_call(); }
void run(const std::shared_ptr<Control> &owner, std::function<void(PlanningOwnerAccess &)> action) { owner->run(std::move(action)); }
void collect(const std::shared_ptr<Control> &owner) { owner->collect(); }
void close(const std::shared_ptr<Control> &owner) { owner->close(); }
void release_root(const std::shared_ptr<Control> &owner, uint64_t token) noexcept {
    try { owner->release(token, false); } catch (...) { std::terminate(); }
}
void release_borrow(const std::shared_ptr<AccessFrame> &frame, uint64_t token) noexcept {
    try { frame->control->release(token, true); } catch (...) { std::terminate(); }
}
void check_frame(const std::shared_ptr<AccessFrame> &frame) {
    if (!frame->active || frame->owner != std::this_thread::get_id())
        throw std::logic_error("planning borrow requires its live owner callback scope");
    frame->state->assert_mutator();
}
const std::shared_ptr<Control> &control(const std::shared_ptr<AccessFrame> &frame) { check_frame(frame); return frame->control; }
cppgc::AllocationHandle &allocation(const std::shared_ptr<AccessFrame> &frame) {
    check_frame(frame);
    return frame->state->heap->GetAllocationHandle();
}
uint64_t add_root(const std::shared_ptr<AccessFrame> &frame, PlanningHeapObject *object, bool borrow) {
    check_frame(frame);
    return frame->control->add(*frame->state, object, borrow);
}
PlanningHeapObject *resolve(const std::shared_ptr<AccessFrame> &frame, const std::shared_ptr<Control> &owner, uint64_t token) {
    check_frame(frame);
    if (!token || owner != frame->control) throw std::logic_error("planning root belongs to another host or is empty");
    const auto found = frame->state->roots.find(token);
    if (found == frame->state->roots.end() || found->second.borrow) throw std::logic_error("invalid external planning root");
    return found->second.object.Get();
}
bool owns(const std::shared_ptr<AccessFrame> &frame, const PlanningHeapObject *object) {
    check_frame(frame);
    // Native address membership rejects a foreign Member without dereferencing
    // that other heap's managed object on this owner.
    return object && frame->state->objects.count(object) != 0;
}
void *object_created(const std::shared_ptr<AccessFrame> &frame, PlanningHeapObject *object) {
    check_frame(frame);
    if (!frame->state->objects.insert(object).second) throw std::logic_error("duplicate managed planning object");
    ++frame->state->live_objects;
    return frame->state;
}
void object_destroyed(void *opaque, PlanningHeapObject *object) noexcept {
    auto &state = *static_cast<HeapState *>(opaque);
    if (state.owner != std::this_thread::get_id() || !state.live_objects || state.objects.erase(object) != 1)
        std::terminate();
    --state.live_objects;
}
} // namespace cspark::execution::heap_detail

namespace cspark::execution {
PlanningHeapObject::PlanningHeapObject(PlanningOwnerAccess &access) : heap_state_(heap_detail::object_created(access.frame_, this)) {}
PlanningHeapObject::~PlanningHeapObject() noexcept { heap_detail::object_destroyed(heap_state_, this); }
void PlanningOwnerAccess::check_object(PlanningHeapObject *object) const {
    heap_detail::check_frame(frame_);
    if (!heap_detail::owns(frame_, object))
        throw std::logic_error("planning root promotion requires an object from this owner heap");
}
PlanningHeapHost::PlanningHeapHost() : control_(heap_detail::create_control()) {}
} // namespace cspark::execution
