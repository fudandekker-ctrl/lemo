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
#pragma once
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <unordered_set>

namespace lemo::catalyst {
struct AttributeEquals {
    bool operator()(const AttributePtr &, const AttributePtr &) const;
    bool operator()(const cppgc::Member<const Attribute> &, const cppgc::Member<const Attribute> &) const;
};
struct AttributeHash {
    size_t operator()(const AttributePtr &) const;
    size_t operator()(const cppgc::Member<const Attribute> &) const;
};
template<> struct PlanningNativePolicy<AttributeHash> : std::true_type {};
template<> struct PlanningNativePolicy<AttributeEquals> : std::true_type {};
class AttributeSet;
class AttributeSetStored {
    using Member = cppgc::Member<const Attribute>;
    using Index = std::unordered_set<Member, AttributeHash, AttributeEquals>;
    friend class AttributeSet;
public:
    AttributeSetStored() noexcept : fields_(std::tuple<std::vector<Member>, Index>{}) {}
    AttributeSetStored(const AttributeSetStored &) = default;
    AttributeSetStored(AttributeSetStored &&) noexcept = default;
    AttributeSetStored &operator=(AttributeSetStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<std::vector<Member>, Index> fields_;
};
template<> struct PlanningFieldTraits<AttributeSetStored> {
    static constexpr bool allowed = true, graph_free = false;
    static void trace(cppgc::Visitor *visitor, const AttributeSetStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const AttributeSetStored &value) { value.pin_into(access); }
};
// A local algorithm value is frame-bound. Only AttributeSetStored enters fields.
class AttributeSet {
public:
    AttributeSet();
    explicit AttributeSet(AttributePtr);
    static AttributeSet from_expressions(const std::vector<Expression::Ptr> &);
    static AttributeSet from_attribute_sets(const std::vector<AttributeSet> &);
    bool contains(const NamedExpression &) const;
    bool empty() const { return size() == 0; }
    size_t size() const;
    std::vector<AttributePtr> iterator() const;
    std::vector<AttributePtr> to_seq() const;
    AttributeSet added(AttributePtr) const;
    AttributeSet removed(AttributePtr) const;
    AttributeSet united(const AttributeSet &) const;
    AttributeSet difference(const AttributeSet &) const;
    AttributeSet intersect(const AttributeSet &) const;
    AttributeSet filter(const std::function<bool(const AttributePtr &)> &) const;
    bool subset_of(const AttributeSet &) const;
    bool operator==(const AttributeSet &) const;
    size_t hash_code() const;
    void pin_into(PlanningOwnerAccess &access) const { state(access).pin_into(access); }
private:
    friend struct FieldRead<AttributeSetStored>;
    friend struct FieldCodec<AttributeSet>;
    explicit AttributeSet(FrameLocal<AttributeSetStored> value) : local_(std::move(value)) {}
    static AttributeSet from_items(const std::vector<AttributePtr> &);
    const AttributeSetStored &state(PlanningOwnerAccess &access) const { return local_.checked(access); }
    FrameLocal<AttributeSetStored> local_;
};
class AttributeSetCacheReadTrace final {
public:
    explicit AttributeSetCacheReadTrace(bool enabled) noexcept;
    ~AttributeSetCacheReadTrace() noexcept;
    AttributeSetCacheReadTrace(const AttributeSetCacheReadTrace &) = delete;
    AttributeSetCacheReadTrace &operator=(const AttributeSetCacheReadTrace &) = delete;
    uint64_t reads() const noexcept { return reads_; }
    uint64_t pin_ns() const noexcept { return pin_ns_; }
    uint64_t copy_ns() const noexcept { return copy_ns_; }
private:
    friend struct FieldRead<AttributeSetStored>;
    static thread_local AttributeSetCacheReadTrace *active_;
    AttributeSetCacheReadTrace *previous_ = nullptr;
    uint64_t reads_ = 0;
    uint64_t pin_ns_ = 0;
    uint64_t copy_ns_ = 0;
    bool enabled_ = false;
};

template<> struct FieldRead<AttributeSetStored> {
    using Local = AttributeSet;
    static Local read(PlanningOwnerAccess &access, const AttributeSetStored &value) {
        return AttributeSet(FrameLocal<AttributeSetStored>::load(access, value));
    }
    static Local read_cached(PlanningOwnerAccess &, const AttributeSetStored &);
};
template<> struct FieldCodec<AttributeSet> {
    using Stored = AttributeSetStored;
    static Stored store(PlanningOwnerAccess &access, AttributeSet value) { return std::move(value.local_).for_fields(access); }
};
} // namespace lemo::catalyst
