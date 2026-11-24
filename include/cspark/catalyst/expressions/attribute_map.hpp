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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include <unordered_map>
namespace cspark::catalyst {
template<class T> class AttributeMap;
// T denotes the algorithm's local value. Its codec determines the actual field.
template<class T> class AttributeMapStored {
    using Value = typename FieldCodec<T>::Stored;
    using Entry = std::pair<cppgc::Member<const Attribute>, Value>;
    using Index = std::unordered_map<ExprId, Entry, ExprIdHash>;
    friend class AttributeMap<T>;
public:
    AttributeMapStored() noexcept : fields_(std::tuple<Index>{}) {}
    AttributeMapStored(const AttributeMapStored &) = default;
    AttributeMapStored(AttributeMapStored &&) noexcept = default;
    AttributeMapStored &operator=(AttributeMapStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<Index> fields_;
};
template<class T> struct PlanningFieldTraits<AttributeMapStored<T>> {
    static constexpr bool allowed = PlanningFieldTraits<typename FieldCodec<T>::Stored>::allowed;
    static constexpr bool graph_free = false;
    static void trace(cppgc::Visitor *visitor, const AttributeMapStored<T> &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const AttributeMapStored<T> &value) { value.pin_into(access); }
};
template<class T> class AttributeMap {
public:
    using Entries = std::vector<std::pair<AttributePtr, T>>;
    AttributeMap() : AttributeMap(Entries{}) {}
    explicit AttributeMap(Entries entries) : local_(prepare(std::move(entries))) {}
    std::optional<T> get(const Attribute &key) const {
        auto access = execution::CurrentAccess::get(); const auto &entries = state(access).fields_.template get<0>();
        auto found = entries.find(key.expr_id());
        return found == entries.end() ? std::nullopt : std::optional<T>(FieldRead<typename FieldCodec<T>::Stored>::read(access, found->second.second));
    }
    template<class F> T get_or_else(const Attribute &key, F fallback) const { auto result = get(key); return result ? *result : fallback(); }
    bool contains(const Attribute &key) const { auto access = execution::CurrentAccess::get(); return state(access).fields_.template get<0>().count(key.expr_id()); }
    size_t size() const { auto access = execution::CurrentAccess::get(); return state(access).fields_.template get<0>().size(); }
    Entries iterator() const {
        auto access = execution::CurrentAccess::get(); Entries result;
        for (const auto &entry : state(access).fields_.template get<0>())
            result.push_back({access.local(entry.second.first), FieldRead<typename FieldCodec<T>::Stored>::read(access, entry.second.second)});
        return result;
    }
    AttributeMap added(AttributePtr key, T value) const {
        auto access = execution::CurrentAccess::get(); auto stored = state(access);
        auto id = key->expr_id(); auto member = access.member(key); auto item = FieldCodec<T>::store(access, value);
        stored.fields_.template get<0>().insert_or_assign(id, std::make_pair(member, std::move(item)));
        return from_stored(access, stored);
    }
    AttributeMap concat(const AttributeMap &other) const {
        auto access = execution::CurrentAccess::get(); auto stored = state(access);
        for (const auto &entry : other.state(access).fields_.template get<0>()) stored.fields_.template get<0>().insert_or_assign(entry.first, entry.second);
        return from_stored(access, stored);
    }
    // updated/removed deliberately use structural keys, unlike the ExprId index.
    Entries updated(AttributePtr key, T value) const {
        auto entries = iterator(); for (auto &entry : entries) if (entry.first->fast_equals(*key)) {
            entry = {std::move(key), std::move(value)}; return entries;
        }
        entries.emplace_back(std::move(key), std::move(value)); return entries;
    }
    Entries removed(const Attribute &key) const {
        auto entries = iterator(); entries.erase(std::remove_if(entries.begin(), entries.end(), [&](const auto &entry) { return entry.first->fast_equals(key); }), entries.end()); return entries;
    }
private:
    friend struct FieldCodec<AttributeMap<T>>;
    friend struct FieldRead<AttributeMapStored<T>>;
    explicit AttributeMap(FrameLocal<AttributeMapStored<T>> value) : local_(std::move(value)) {}
    static FrameLocal<AttributeMapStored<T>> prepare(Entries entries) {
        auto access = execution::CurrentAccess::get(); AttributeMapStored<T> stored;
        for (auto &entry : entries) {
            auto id = entry.first->expr_id(); auto key = access.member(entry.first); auto value = FieldCodec<T>::store(access, entry.second);
            stored.fields_.template get<0>().insert_or_assign(id, std::make_pair(key, std::move(value)));
        }
        return FrameLocal<AttributeMapStored<T>>::load(access, stored);
    }
    static AttributeMap from_stored(PlanningOwnerAccess &access, const AttributeMapStored<T> &stored) {
        return AttributeMap(FrameLocal<AttributeMapStored<T>>::load(access, stored));
    }
    const AttributeMapStored<T> &state(PlanningOwnerAccess &access) const { const auto &stored = local_.checked(access); stored.pin_into(access); return stored; }
    FrameLocal<AttributeMapStored<T>> local_;
};
template<class T> struct FieldRead<AttributeMapStored<T>> {
    using Local = AttributeMap<T>;
    static Local read(PlanningOwnerAccess &access, const AttributeMapStored<T> &stored) { return Local::from_stored(access, stored); }
};
template<class T> struct FieldCodec<AttributeMap<T>> {
    using Stored = AttributeMapStored<T>;
    static Stored store(PlanningOwnerAccess &access, const AttributeMap<T> &value) {
        auto local = value.local_; return std::move(local).for_fields(access);
    }
};
} // namespace cspark::catalyst
