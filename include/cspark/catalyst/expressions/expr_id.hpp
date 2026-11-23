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
#include <array>
#include <cstdint>
#include <string>
#include <functional>

namespace cspark::catalyst {
struct ExprId {
    using ProcessId = std::array<uint8_t, 16>;
    int64_t id;
    ProcessId process_id;
    explicit ExprId(int64_t value) : id(value), process_id(current_process_id()) {}
    ExprId(int64_t value, ProcessId process) : id(value), process_id(process) {}
    bool operator==(const ExprId &other) const { return id == other.id && process_id == other.process_id; }
    bool operator!=(const ExprId &other) const { return !(*this == other); }
    size_t hash_code() const { return std::hash<int64_t>{}(id); }
    static const ProcessId &current_process_id();
    static ExprId new_expr_id();
};
struct ExprIdHash { size_t operator()(const ExprId &id) const { return id.hash_code(); } };
} // namespace cspark::catalyst
