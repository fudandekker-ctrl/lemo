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
#include "lemo/catalyst/trees/planning_native.hpp"
#include <cstdint>
#include <functional>
#include <string>
namespace lemo::catalyst {
// Spark 4.0.1 sql/api/.../IdentityColumnSpec.java. Immutable declaration only;
// no sequence allocation, value generation, default evaluation or table write.
class IdentityColumnSpec final {
public:
    IdentityColumnSpec(int64_t start, int64_t step, bool allow_explicit_insert)
        : start_(start), step_(step), allow_explicit_insert_(allow_explicit_insert) {}
    int64_t get_start() const { return start_; }
    int64_t get_step() const { return step_; }
    bool is_allow_explicit_insert() const { return allow_explicit_insert_; }
    bool equals(const IdentityColumnSpec &other) const {
        return start_ == other.start_ && step_ == other.step_ && allow_explicit_insert_ == other.allow_explicit_insert_;
    }
    size_t hash_code() const {
        size_t hash = 31 + std::hash<int64_t>{}(start_);
        return (hash * 31 + std::hash<int64_t>{}(step_)) * 31 + std::hash<bool>{}(allow_explicit_insert_);
    }
    std::string to_string() const {
        return "IdentityColumnSpec{start=" + std::to_string(start_) + ", step=" + std::to_string(step_) + ", allowExplicitInsert=" +
            (allow_explicit_insert_ ? "true" : "false") + '}';
    }
private:
    const int64_t start_, step_;
    const bool allow_explicit_insert_;
};
template<> struct NativeQualification<std::shared_ptr<const IdentityColumnSpec>> {
    static std::shared_ptr<const IdentityColumnSpec> prepare(std::shared_ptr<const IdentityColumnSpec> value) {
        return value ? std::make_shared<const IdentityColumnSpec>(value->get_start(), value->get_step(), value->is_allow_explicit_insert()) : nullptr;
    }
    static void validate(const std::shared_ptr<const IdentityColumnSpec> &) {}
};
} // namespace lemo::catalyst
