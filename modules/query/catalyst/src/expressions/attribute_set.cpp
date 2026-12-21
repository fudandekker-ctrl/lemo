/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include <chrono>
namespace lemo::catalyst {
thread_local AttributeSetCacheReadTrace *AttributeSetCacheReadTrace::active_ = nullptr;

AttributeSetCacheReadTrace::AttributeSetCacheReadTrace(bool enabled) noexcept : enabled_(enabled) {
    if (!enabled_) return;
    previous_ = active_;
    active_ = this;
}

AttributeSetCacheReadTrace::~AttributeSetCacheReadTrace() noexcept {
    if (!enabled_) return;
    active_ = previous_;
}

AttributeSet FieldRead<AttributeSetStored>::read_cached(PlanningOwnerAccess &access, const AttributeSetStored &value) {
    auto *trace = AttributeSetCacheReadTrace::active_;
    if (!trace) return read(access, value);
    const auto begin = std::chrono::steady_clock::now();
    auto pin_end = begin;
    auto copy_end = begin;
    auto local = FrameLocal<AttributeSetStored>::load(access, value, [&] {
        pin_end = copy_end;
        copy_end = std::chrono::steady_clock::now();
    });
    ++trace->reads_;
    trace->pin_ns_ += std::chrono::duration_cast<std::chrono::nanoseconds>(pin_end - begin).count();
    trace->copy_ns_ += std::chrono::duration_cast<std::chrono::nanoseconds>(copy_end - pin_end).count();
    return AttributeSet(std::move(local));
}

bool AttributeEquals::operator()(const AttributePtr &a, const AttributePtr &b) const {
    auto access = execution::CurrentAccess::get();
    const auto left = access.cast<const AttributeReference>(a), right = access.cast<const AttributeReference>(b);
    return left && right ? left->expr_id() == right->expr_id() : a->fast_equals(*b);
}
size_t AttributeHash::operator()(const AttributePtr &attribute) const {
    auto access = execution::CurrentAccess::get();
    if (auto ref = access.cast<const AttributeReference>(attribute)) return ref->expr_id().hash_code();
    return attribute->hash_code();
}
bool AttributeEquals::operator()(const cppgc::Member<const Attribute> &a, const cppgc::Member<const Attribute> &b) const {
    auto access = execution::CurrentAccess::get(); return (*this)(access.local(a), access.local(b));
}
size_t AttributeHash::operator()(const cppgc::Member<const Attribute> &a) const {
    auto access = execution::CurrentAccess::get(); return (*this)(access.local(a));
}
AttributeSet AttributeSet::from_items(const std::vector<AttributePtr> &items) {
    auto access = execution::CurrentAccess::get(); AttributeSetStored stored;
    for (const auto &item : items) {
        if (!item) throw std::invalid_argument("null AttributeSet member");
        auto member = access.member(item);
        if (stored.fields_.get<1>().insert(member).second) stored.fields_.get<0>().push_back(member);
    }
    return AttributeSet(FrameLocal<AttributeSetStored>::load(access, stored));
}
AttributeSet::AttributeSet() : AttributeSet(from_items({})) {}
AttributeSet::AttributeSet(AttributePtr attribute) : AttributeSet(from_items({std::move(attribute)})) {}
std::vector<AttributePtr> AttributeSet::iterator() const {
    auto access = execution::CurrentAccess::get(); const auto &stored = state(access);
    return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, stored.fields_.get<0>());
}
size_t AttributeSet::size() const { auto access = execution::CurrentAccess::get(); return state(access).fields_.get<0>().size(); }
AttributeSet AttributeSet::from_expressions(const std::vector<Expression::Ptr> &expressions) {
    std::vector<AttributePtr> items;
    auto access = execution::CurrentAccess::get();
    for (const auto &expression : expressions) {
        // AttributeReference::references is a singleton containing itself.
        // Build the combined set directly instead of materializing each singleton.
        if (auto attribute = access.cast<const AttributeReference>(expression)) {
            items.push_back(std::move(attribute));
        } else {
            auto refs = expression->references().iterator();
            items.insert(items.end(), refs.begin(), refs.end());
        }
    }
    return from_items(items);
}
AttributeSet AttributeSet::from_attribute_sets(const std::vector<AttributeSet> &sets) {
    std::vector<AttributePtr> items;
    for (const auto &set : sets) { auto refs = set.iterator(); items.insert(items.end(), refs.begin(), refs.end()); }
    return from_items(items);
}
bool AttributeSet::contains(const NamedExpression &expression) const {
    auto access = execution::CurrentAccess::get();
    // FrameLocal::load pins every member until this checked frame exits.
    // Looking up an attribute only needs to visit its hash bucket.
    const auto &stored = state(access);
    return stored.fields_.get<1>().count(access.member(expression.to_attribute()));
}
std::vector<AttributePtr> AttributeSet::to_seq() const {
    auto result = iterator();
    std::stable_sort(result.begin(), result.end(), [](const auto &a, const auto &b) {
        return a->name() != b->name() ? a->name() < b->name() : a->expr_id().id < b->expr_id().id;
    }); return result;
}
AttributeSet AttributeSet::added(AttributePtr attribute) const { auto items = iterator(); items.push_back(std::move(attribute)); return from_items(items); }
AttributeSet AttributeSet::removed(AttributePtr attribute) const { return difference(AttributeSet(std::move(attribute))); }
AttributeSet AttributeSet::united(const AttributeSet &other) const {
    auto items = iterator(), more = other.iterator(); items.insert(items.end(), more.begin(), more.end()); return from_items(items);
}
AttributeSet AttributeSet::difference(const AttributeSet &other) const {
    auto access = execution::CurrentAccess::get();
    const auto &members = state(access).fields_.get<0>();
    const auto &index = other.state(access).fields_.get<1>();
    std::vector<AttributePtr> items;
    for (const auto &member : members) {
        if (!index.count(member)) items.push_back(access.local(member));
    }
    return from_items(items);
}
AttributeSet AttributeSet::intersect(const AttributeSet &other) const {
    auto access = execution::CurrentAccess::get();
    const auto &members = state(access).fields_.get<0>();
    const auto &index = other.state(access).fields_.get<1>();
    std::vector<AttributePtr> items;
    for (const auto &member : members) {
        if (index.count(member)) items.push_back(access.local(member));
    }
    return from_items(items);
}
AttributeSet AttributeSet::filter(const std::function<bool(const AttributePtr &)> &predicate) const {
    std::vector<AttributePtr> items; for (auto a : iterator()) if (predicate(a)) items.push_back(std::move(a)); return from_items(items);
}
bool AttributeSet::subset_of(const AttributeSet &other) const {
    auto access = execution::CurrentAccess::get();
    const auto &members = state(access).fields_.get<0>();
    if (members.empty()) return true;
    const auto &index = other.state(access).fields_.get<1>();
    for (const auto &member : members) {
        if (index.count(member) == 0) return false;
    }
    return true;
}
bool AttributeSet::operator==(const AttributeSet &other) const { return size() == other.size() && subset_of(other); }
size_t AttributeSet::hash_code() const { size_t result = 0; for (const auto &a : iterator()) result += AttributeHash{}(a); return result; }
} // namespace lemo::catalyst
