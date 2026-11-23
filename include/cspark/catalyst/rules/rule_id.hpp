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
#include <string>
#include <cstddef>
#include <stdexcept>

namespace cspark::catalyst {
class RuleId {
public:
    static constexpr size_t capacity = 192;
    explicit RuleId(int value) : value_(value) {
        if (value < -1 || value >= static_cast<int>(capacity)) throw std::invalid_argument("invalid Catalyst RuleId");
    }
    int value() const noexcept { return value_; }
    bool known() const noexcept { return value_ != -1; }
private:
    int value_;
};
inline const RuleId unknown_rule_id{-1};
class RuleIdCollection {
public:
    explicit RuleIdCollection(bool include_test_rules = false) : include_test_rules_(include_test_rules) {}
    size_t size() const noexcept;
    RuleId get_rule_id(const std::string &upstream_rule_name) const;
private:
    bool include_test_rules_;
};
} // namespace cspark::catalyst
