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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: core/src/main/scala/org/apache/spark/rdd/RDDOperationScope.scala.
#include "cspark/rdd/operation_scope.hpp"
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <stdexcept>
namespace cspark::rdd {
namespace {
std::atomic<uint32_t> scope_counter{0};
size_t combine(size_t seed, size_t value) {
    return seed ^ (value + size_t(0x9e3779b9) + (seed << 6) + (seed >> 2));
}
}
RDDOperationScope::RDDOperationScope(std::string name, Parent parent, std::string id)
    : name(std::move(name)), parent(std::move(parent)), id(std::move(id)) {}
int32_t RDDOperationScope::next_scope_id() {
    const auto value = scope_counter.fetch_add(1, std::memory_order_relaxed);
    return value <= uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(value) :
        int32_t(int64_t(value) - (int64_t(1) << 32));
}
std::vector<RDDOperationScope::Ptr> RDDOperationScope::get_all_scopes() const {
    std::vector<Ptr> result;
    auto current = shared_from_this();
    for (;;) {
        result.push_back(current);
        if (!current->parent) break;
        current = *current->parent;
        if (!current) throw std::invalid_argument("RDDOperationScope parent is null");
    }
    std::reverse(result.begin(), result.end());
    return result;
}
bool RDDOperationScope::equals(const RDDOperationScope &other) const {
    if (id != other.id || name != other.name || parent.has_value() != other.parent.has_value()) return false;
    if (!parent) return true;
    if (!*parent || !*other.parent) return !*parent && !*other.parent;
    return (*parent)->equals(**other.parent);
}
size_t RDDOperationScope::hash_code() const {
    auto result = combine(std::hash<std::string>{}(id), std::hash<std::string>{}(name));
    // None and Some(null) are different source Option values. Equal objects
    // hash equally; native hash values are not JVM wire/hashCode numbers.
    result = combine(result, parent.has_value());
    return parent && *parent ? combine(result, (*parent)->hash_code()) : result;
}
std::string RDDOperationScope::to_json() const {
    throw std::logic_error("RDDOperationScope JSON mapping is not connected");
}
RDDOperationScope::Ptr RDDOperationScope::from_json(const std::string &) {
    throw std::logic_error("RDDOperationScope JSON mapping is not connected");
}
} // namespace cspark::rdd
