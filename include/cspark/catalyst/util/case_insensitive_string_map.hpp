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
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>
#include <cstdint>
namespace cspark::catalyst {
class UnsupportedMetadataOperation;
template<> struct NativeQualification<UnsupportedMetadataOperation> {
    static UnsupportedMetadataOperation prepare(UnsupportedMetadataOperation);
    static void validate(const UnsupportedMetadataOperation &);
};

class UnsupportedMetadataOperation final : public std::runtime_error, public PlanningNativeError<UnsupportedMetadataOperation> {
public:
    explicit UnsupportedMetadataOperation(const std::string &feature) : std::runtime_error("Unsupported metadata operation: " + feature) {}
};
inline UnsupportedMetadataOperation NativeQualification<UnsupportedMetadataOperation>::prepare(UnsupportedMetadataOperation value) { return value; }
// The exact error owns only standard native diagnostic text and containers.
inline void NativeQualification<UnsupportedMetadataOperation>::validate(const UnsupportedMetadataOperation &) {}

// Read-only source options container. Values are opaque strings, not SQL values.
class CaseInsensitiveStringMap final {
public:
    using Map = std::map<std::string,std::string>;
    explicit CaseInsensitiveStringMap(Map original = {});
    const Map &entries() const { return delegate_; }
    const Map &as_case_sensitive_map() const { return original_; }
    size_t size() const { return delegate_.size(); }
    bool empty() const { return delegate_.empty(); }
    bool operator==(const CaseInsensitiveStringMap &other) const { return delegate_==other.delegate_; }
    bool operator!=(const CaseInsensitiveStringMap &other) const { return !(*this==other); }
    size_t hash_code() const;
    bool contains_key(const std::string &) const;
    bool contains_value(const std::string &) const;
    std::optional<std::string> get(const std::string &) const;
    std::vector<std::string> key_set() const;
    std::vector<std::string> values() const;
    bool get_boolean(const std::string &,bool) const;
    int32_t get_int(const std::string &,int32_t) const;
    int64_t get_long(const std::string &,int64_t) const;
    double get_double(const std::string &,double) const;
    void put(const std::string &,const std::string &) { immutable(); }
    void remove(const std::string &) { immutable(); }
    void put_all(const Map &) { immutable(); }
    void clear() { immutable(); }
private:
    [[noreturn]] static void immutable() { throw std::logic_error("CaseInsensitiveStringMap is read-only"); }
    static std::string lower_key(std::string);
    const Map original_;
    Map delegate_;
};
} // namespace cspark::catalyst
