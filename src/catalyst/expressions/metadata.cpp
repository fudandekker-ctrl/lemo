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
#include "cspark/catalyst/expressions/metadata.hpp"
#include <functional>
#include <type_traits>
#include <cmath>
#include <cstring>

namespace cspark::catalyst {
namespace {
size_t combine(size_t a, size_t b) { return a ^ (b + (a << 6) + (a >> 2)); }
template<class T> size_t value_hash(const T &value) { return std::hash<T>{}(value); }
size_t value_hash(const std::monostate &) { return 0; }
size_t value_hash(const Metadata &value) { return value.hash_code(); }
uint64_t java_double_bits(double value) {
    if (std::isnan(value)) return UINT64_C(0x7ff8000000000000);
    uint64_t bits;
    std::memcpy(&bits, &value, sizeof(bits));
    return bits;
}
size_t value_hash(const std::vector<double> &values) {
    size_t hash = 0;
    for (double value : values) hash = combine(hash, std::hash<uint64_t>{}(java_double_bits(value)));
    return hash;
}
template<class T> size_t value_hash(const std::vector<T> &values) {
    size_t hash = 0;
    for (const auto &value : values) hash = combine(hash, value_hash(static_cast<T>(value)));
    return hash;
}
}
bool MetadataValue::operator==(const MetadataValue &other) const {
    if (value.index() != other.value.index()) return false;
    if (const auto *array = std::get_if<std::vector<double>>(&value)) {
        const auto &right = std::get<std::vector<double>>(other.value);
        if (array->size() != right.size()) return false;
        for (size_t i = 0; i < array->size(); ++i)
            if (java_double_bits((*array)[i]) != java_double_bits(right[i])) return false;
        return true;
    }
    return value == other.value;
}
Metadata::Metadata() : entries_(std::make_shared<const Entries>()) {}
Metadata::Metadata(Entries entries) : entries_(std::make_shared<const Entries>(std::move(entries))) {}
const Metadata::Entries &Metadata::entries() const { return *entries_; }
bool Metadata::contains(const std::string &key) const { return entries_->count(key); }
bool Metadata::empty() const { return entries_->empty(); }
bool Metadata::operator==(const Metadata &other) const { return entries_ == other.entries_ || *entries_ == *other.entries_; }
size_t Metadata::hash_code() const {
    size_t hash = 0;
    for (const auto &entry : *entries_) {
        const auto value = std::visit([](const auto &item) { return value_hash(item); }, entry.second.value);
        hash = combine(hash, combine(value_hash(entry.first), value));
    }
    return hash;
}
Metadata Metadata::without(const std::vector<std::string> &keys) const {
    bool changed = false;
    auto copy = *entries_;
    for (const auto &key : keys) changed |= copy.erase(key) != 0;
    return changed ? Metadata(std::move(copy)) : *this;
}
} // namespace cspark::catalyst
