/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#include "cspark/rdd/thread_context.hpp"
#include <stdexcept>
#include <exception>
#include <unordered_map>
#include <vector>
namespace cspark::util {
struct ThreadContext::State {
    struct Slot { std::weak_ptr<Key> key;Value value; };
    std::unordered_map<const Key *,Slot> slots;
};
std::shared_ptr<ThreadContext::State> &ThreadContext::current() {
    static thread_local std::shared_ptr<State> state;
    return state;
}
ThreadContext::Binding::Binding(std::shared_ptr<State> state) {
    if (current()) throw std::logic_error("Native thread context is already bound");
    current()=std::move(state);
}
ThreadContext::Binding::~Binding() {
    auto released=std::move(current()); // Publish unbound before releasing native slot values.
}
ThreadContext::Binding ThreadContext::bind_root() { return Binding(std::make_shared<State>()); }
ThreadContext::Binding ThreadContext::bind(const Snapshot &snapshot) {
    if (current()) throw std::logic_error("Native thread context is already bound");
    // Clone before publishing: one Snapshot may initialize several children.
    return Binding(inherit(*snapshot.state_));
}
ThreadContext::CapturedBinding::CapturedBinding(std::shared_ptr<State> state)
    : previous_(current()), installed_(std::move(state)) {
    current() = installed_;
}
ThreadContext::CapturedBinding::~CapturedBinding() noexcept {
    if (thread_ != std::this_thread::get_id() || current() != installed_) std::terminate();
    auto released = std::move(current());
    // Restore before releasing captured values, whose native destructors may
    // inspect the current context. Nested captured scopes unwind in LIFO order.
    current() = std::move(previous_);
    installed_.reset();
}
ThreadContext::CapturedBinding ThreadContext::bind_captured(const Snapshot &snapshot) {
    // Clone completely before changing this thread's binding.
    return CapturedBinding(inherit(*snapshot.state_));
}
bool ThreadContext::is_bound() noexcept { return bool(current()); }
ThreadContext::Snapshot ThreadContext::capture() {
    auto state=current();
    if (!state) throw std::logic_error("Native thread context is not bound");
    std::vector<Value> released;
    for (auto it=state->slots.begin();it!=state->slots.end();) {
        if (it->second.key.expired()) { released.push_back(it->second.value);it=state->slots.erase(it); }
        else ++it;
    }
    auto copy=inherit(*state);
    return Snapshot(std::move(copy));
}
std::shared_ptr<ThreadContext::State> ThreadContext::inherit(const State &source) {
    auto result = std::make_shared<State>();
    for (const auto &entry : source.slots) {
        const auto key = entry.second.key.lock();
        if (!key) continue;
        auto value = key->child_clone ? key->child_clone(entry.second.value) : entry.second.value;
        result->slots.emplace(key.get(), State::Slot{key, std::move(value)});
    }
    return result;
}
ThreadContext::Value ThreadContext::get_or_initialize(const std::shared_ptr<Key> &key,
        const std::function<Value()> &initialize) {
    const auto state = current();
    if (!state) throw std::logic_error("Native thread context is not bound");
    const auto found = state->slots.find(key.get());
    if (found != state->slots.end() && found->second.key.lock() == key) return found->second.value;
    auto value = initialize(); // Failure must not publish a partial initial value.
    set(key, value);
    return value;
}
ThreadContext::Value ThreadContext::get(const std::shared_ptr<Key> &key,const Value &initial) {
    auto state=current();
    if (!state) throw std::logic_error("Native thread context is not bound");
    auto it=state->slots.find(key.get());
    if (it!=state->slots.end() && it->second.key.lock()==key) return it->second.value;
    Value previous;
    if (it!=state->slots.end()) { previous=it->second.value;state->slots.erase(it); }
    state->slots.emplace(key.get(),State::Slot{key,initial});
    return initial;
}
void ThreadContext::set(const std::shared_ptr<Key> &key,Value value) {
    auto state=current();
    if (!state) throw std::logic_error("Native thread context is not bound");
    Value previous;
    auto it=state->slots.find(key.get());
    if (it==state->slots.end()) state->slots.emplace(key.get(),State::Slot{key,std::move(value)});
    else { previous=std::move(it->second.value);it->second.key=key;it->second.value=std::move(value); }
}
}
