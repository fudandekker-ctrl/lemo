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
#include <unordered_map>

namespace cspark::catalyst {
template<class T> class AttributeMap {
public:
    using Entries = std::vector<std::pair<AttributePtr, T>>;
    AttributeMap() = default;
    explicit AttributeMap(Entries entries) {
        for (auto &entry : entries) {
            const auto id = entry.first->expr_id();
            entries_.insert_or_assign(id, std::move(entry));
        }
    }
    std::optional<T> get(const Attribute &key) const {
        const auto found = entries_.find(key.expr_id());
        return found == entries_.end() ? std::nullopt : std::optional<T>(found->second.second);
    }
    template<class F> T get_or_else(const Attribute &key, F fallback) const {
        const auto result = get(key);
        return result ? *result : fallback();
    }
    bool contains(const Attribute &key) const { return entries_.count(key.expr_id()); }
    size_t size() const { return entries_.size(); }
    Entries iterator() const {
        Entries result;
        for (const auto &entry : entries_) result.push_back(entry.second);
        return result;
    }
    AttributeMap added(AttributePtr key, T value) const {
        auto result = *this;
        const auto id = key->expr_id();
        result.entries_.insert_or_assign(id, std::make_pair(std::move(key), std::move(value)));
        return result;
    }
    AttributeMap concat(const AttributeMap &other) const {
        auto result = *this;
        for (const auto &entry : other.entries_) result.entries_.insert_or_assign(entry.first, entry.second);
        return result;
    }
    // Spark updated/removed deliberately return ordinary structurally keyed
    // maps, unlike +/++. Ordered entries expose that distinction without a
    // second generic map wrapper or accidentally deduplicating by ExprId.
    Entries updated(AttributePtr key, T value) const {
        auto entries = iterator();
        for (auto &entry : entries) if (entry.first->fast_equals(*key)) {
            entry = {std::move(key), std::move(value)}; return entries;
        }
        entries.emplace_back(std::move(key), std::move(value));
        return entries;
    }
    Entries removed(const Attribute &key) const {
        auto entries = iterator();
        entries.erase(std::remove_if(entries.begin(), entries.end(), [&](const auto &entry) { return entry.first->fast_equals(key); }), entries.end());
        return entries;
    }
private:
    std::unordered_map<ExprId, std::pair<AttributePtr, T>, ExprIdHash> entries_;
};
} // namespace cspark::catalyst
