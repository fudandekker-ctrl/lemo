// Standalone cppgc public-API consumption contract.
// V8 12.4.254.21 / 8ab91836885699b9ef686c3a30df4778501ef7d1.
// This checks the dependency and its owner-thread lifetime contract, not the
// completeness of tracing in cspark's LogicalPlan/PhysicalPlan families.
#include <cppgc/allocation.h>
#include <cppgc/default-platform.h>
#include <cppgc/garbage-collected.h>
#include <cppgc/heap.h>
#include <cppgc/member.h>
#include <cppgc/persistent.h>
#include <cppgc/visitor.h>

#include <cstdint>
#include <exception>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <thread>

static_assert(__cplusplus == 201703L, "The collector consumer must be compiled as C++17");

namespace {
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}

struct DestructionFacts {
    const std::thread::id owner = std::this_thread::get_id();
    unsigned destroyed = 0;
    bool wrong_thread = false;
};

class Node final : public cppgc::GarbageCollected<Node> {
public:
    Node(DestructionFacts &facts, uint64_t identity) : facts_(facts), identity_(identity) {}
    ~Node() {
        // No graph access, callbacks, allocation, persistent registration or
        // resurrection is permitted during this fixture's finalization.
        ++facts_.destroyed;
        facts_.wrong_thread |= std::this_thread::get_id() != facts_.owner;
    }
    void link(Node *other) { next_ = other; }
    Node *next() const { return next_.Get(); }
    uint64_t identity() const { return identity_; }
    void Trace(cppgc::Visitor *visitor) const { visitor->Trace(next_); }
private:
    DestructionFacts &facts_;
    const uint64_t identity_;
    cppgc::Member<Node> next_;
};

// All managed handles stay in this owner-only registry. Test callers exchange
// integer tokens and copied identities, never a heap pointer or Persistent.
class Fixture final {
public:
    explicit Fixture(std::shared_ptr<cppgc::Platform> platform) {
        cppgc::Heap::HeapOptions options;
        options.marking_support = cppgc::Heap::MarkingType::kAtomic;
        options.sweeping_support = cppgc::Heap::SweepingType::kAtomic;
        heap_ = cppgc::Heap::Create(std::move(platform), std::move(options));
    }
    ~Fixture() {
        roots_.clear();
        collect();
        heap_.reset();
    }
    uint64_t create_cycle(uint64_t first_identity) {
        assert_owner();
        auto *first = cppgc::MakeGarbageCollected<Node>(
            heap_->GetAllocationHandle(), facts_, first_identity);
        // Keep the first allocation explicitly rooted across the second
        // allocation; allocation-triggered collections are legal here.
        const auto token = ++next_token_;
        roots_.emplace(token, cppgc::Persistent<Node>(first));
        auto *second = cppgc::MakeGarbageCollected<Node>(
            heap_->GetAllocationHandle(), facts_, first_identity + 1);
        first->link(second);
        second->link(first);
        return token;
    }
    uint64_t retain_next(uint64_t token) {
        assert_owner();
        const auto next_token = ++next_token_;
        roots_.emplace(next_token, cppgc::Persistent<Node>(roots_.at(token)->next()));
        return next_token;
    }
    uint64_t identity(uint64_t token) const {
        assert_owner();
        return roots_.at(token)->identity();
    }
    void release(uint64_t token) {
        assert_owner();
        check(roots_.erase(token) == 1, "release must remove an admitted root");
    }
    void collect() {
        assert_owner();
        // Each graph-accessing method above has returned before this call.
        // Only registered Persistents remain; no unmanaged pointer can be used
        // after this collection. In particular, this is not called from a
        // callback which resumes access to an unrooted managed object.
        heap_->ForceGarbageCollectionSlow("cspark dependency contract", "root release",
            cppgc::Heap::StackState::kNoHeapPointers);
    }
    unsigned destroyed() const { return facts_.destroyed; }
    bool destroyed_on_owner() const { return !facts_.wrong_thread; }
private:
    void assert_owner() const {
        check(std::this_thread::get_id() == facts_.owner, "heap access must stay on its owner");
    }
    DestructionFacts facts_;
    uint64_t next_token_ = 0;
    std::unique_ptr<cppgc::Heap> heap_;
    std::map<uint64_t, cppgc::Persistent<Node>> roots_;
};

void run_owner_contract(const std::shared_ptr<cppgc::Platform> &platform) {
    Fixture heap(platform);
    const auto original = heap.create_cycle(10);
    heap.collect();
    check(heap.destroyed() == 0 && heap.identity(original) == 10,
        "a registered root must retain its real member cycle");

    const auto retained_second = heap.retain_next(original);
    heap.release(original);
    heap.collect();
    check(heap.destroyed() == 0 && heap.identity(retained_second) == 11,
        "a root obtained through a member must preserve the same object");

    const auto independent = heap.create_cycle(20);
    heap.release(retained_second);
    heap.collect();
    check(heap.destroyed() == 2 && heap.identity(independent) == 20,
        "an unrelated live root must not retain an unreachable cycle");

    heap.release(independent);
    heap.collect();
    check(heap.destroyed() == 4 && heap.destroyed_on_owner(),
        "atomic collection must finalize the released objects on their owner");
    heap.collect();
    check(heap.destroyed() == 4, "collected objects must not be finalized twice");
}
} // namespace

int main() {
    // Process metadata outlives every heap. InitializeProcess's default page
    // allocator also avoids retaining a pointer into a shorter-lived Platform.
    cppgc::InitializeProcess();
    int result = 0;
    {
        auto platform = std::make_shared<cppgc::DefaultPlatform>();
        try {
            for (unsigned iteration = 0; iteration < 3; ++iteration) {
                std::exception_ptr failure;
                std::thread owner([&] {
                    try { run_owner_contract(platform); }
                    catch (...) { failure = std::current_exception(); }
                });
                owner.join();
                if (failure) std::rethrow_exception(failure);
            }
            std::cout << "standalone planning collector contracts passed\n";
        } catch (const std::exception &error) {
            std::cerr << error.what() << '\n';
            result = 1;
        }
    }
    cppgc::ShutdownProcess();
    return result;
}
