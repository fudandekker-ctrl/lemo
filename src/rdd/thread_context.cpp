/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#include "cspark/rdd/thread_context.hpp"
#include <stdexcept>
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
    return Binding(std::make_shared<State>(*snapshot.state_));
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
    auto copy=std::make_shared<const State>(*state);
    return Snapshot(std::move(copy));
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
