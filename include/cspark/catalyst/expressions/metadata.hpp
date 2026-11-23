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
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <variant>
#include <vector>

namespace cspark::catalyst {
struct MetadataValue;
// Compiler column annotations, not a SQL value/type implementation.
class Metadata {
public:
    using Entries = std::map<std::string, MetadataValue>;
    Metadata();
    explicit Metadata(Entries entries);
    bool contains(const std::string &key) const;
    bool empty() const;
    const Entries &entries() const;
    template<class T> const T &get(const std::string &key) const;
    bool operator==(const Metadata &) const;
    bool operator!=(const Metadata &other) const { return !(*this == other); }
    size_t hash_code() const;
    Metadata without(const std::vector<std::string> &keys) const;
private:
    std::shared_ptr<const Entries> entries_;
};
struct MetadataValue {
    using Value = std::variant<std::monostate, bool, int64_t, double, std::string, Metadata,
        std::vector<bool>, std::vector<int64_t>, std::vector<double>, std::vector<std::string>, std::vector<Metadata>>;
    Value value;
    bool operator==(const MetadataValue &other) const;
};
template<class T> const T &Metadata::get(const std::string &key) const { return std::get<T>(entries().at(key).value); }
class MetadataBuilder {
public:
    MetadataBuilder &with_metadata(const Metadata &metadata) {
        for (const auto &entry : metadata.entries()) entries_[entry.first] = entry.second;
        return *this;
    }
    template<class T> MetadataBuilder &put(std::string key, T value) {
        entries_[std::move(key)] = MetadataValue{MetadataValue::Value(std::move(value))};
        return *this;
    }
    MetadataBuilder &remove(const std::string &key) { entries_.erase(key); return *this; }
    Metadata build() const { return Metadata(entries_); }
private:
    Metadata::Entries entries_;
};
} // namespace cspark::catalyst
