#pragma once
#include <cstdlib>
#include <new>

// Include in exactly one translation unit of a test executable. Only the
// calling thread inside Scope injects a single allocation failure.
namespace allocation_fault {
thread_local int remaining = -1;
class Scope {
public:
    explicit Scope(int successful_allocations) : previous_(remaining) { remaining = successful_allocations; }
    ~Scope() { remaining = previous_; }
private:
    int previous_;
};
}
void *operator new(std::size_t bytes) {
    if (allocation_fault::remaining == 0) {
        allocation_fault::remaining = -1;
        throw std::bad_alloc();
    }
    if (allocation_fault::remaining > 0) --allocation_fault::remaining;
    if (auto *value = std::malloc(bytes ? bytes : 1)) return value;
    throw std::bad_alloc();
}
void *operator new[](std::size_t bytes) { return ::operator new(bytes); }
void operator delete(void *value) noexcept { std::free(value); }
void operator delete[](void *value) noexcept { std::free(value); }
void operator delete(void *value, std::size_t) noexcept { std::free(value); }
void operator delete[](void *value, std::size_t) noexcept { std::free(value); }
