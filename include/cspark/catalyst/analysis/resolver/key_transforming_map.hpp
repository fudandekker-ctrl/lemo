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
#include <memory>
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <optional>
#include <type_traits>
#include <unordered_map>
namespace cspark::catalyst {
namespace detail {
template<class T> struct IsSharedPointer : std::false_type {};
template<class T> struct IsSharedPointer<std::shared_ptr<T>> : std::true_type {};
template<class T> struct IsPlanningBorrow : std::false_type {};
template<class T> struct IsPlanningBorrow<PlanningBorrow<T>> : std::true_type {};
template<class T> bool null_map_value(const T &value) {
    if constexpr (std::is_pointer_v<T> || IsSharedPointer<T>::value || IsPlanningBorrow<T>::value) return !value;
    return false;
}
}
template<class K,class V> class KeyTransformingMap {
public:
    virtual ~KeyTransformingMap() = default;
    std::optional<V> get(const K &key) const {
        const auto found=impl_.find(map_key(key));
        if (found==impl_.end() || detail::null_map_value(found->second)) return {};
        return found->second;
    }
    std::optional<V> put(const K &key,V value) {
        const auto mapped=map_key(key);const auto found=impl_.find(mapped);
        const auto old=found==impl_.end() || detail::null_map_value(found->second)?std::optional<V>{}:std::optional<V>{found->second};
        impl_.insert_or_assign(mapped,std::move(value));return old;
    }
    bool contains(const K &key) const { return impl_.count(map_key(key)); }
    template<class F> V compute_if_absent(const K &key,F &&compute) {
        const auto mapped=map_key(key);const auto found=impl_.find(mapped);
        if (found!=impl_.end() && !detail::null_map_value(found->second)) return found->second;
        V value=std::forward<F>(compute)(mapped);
        if (!detail::null_map_value(value)) impl_.insert_or_assign(mapped,value);
        return value;
    }
    const std::unordered_map<K,V> &entries() const { return impl_; }
    KeyTransformingMap &add(const std::pair<K,V> &entry) { put(entry.first,entry.second);return *this; }
    KeyTransformingMap &remove(const K &key) { impl_.erase(map_key(key));return *this; }
    virtual K map_key(const K &) const = 0;
private:
    std::unordered_map<K,V> impl_;
};
} // namespace cspark::catalyst
