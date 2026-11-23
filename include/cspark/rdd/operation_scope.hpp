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
#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>
namespace cspark::rdd {
// Scope is creation provenance, not a Stage/Job identity. Reference ownership
// matches the rest of the native RDD graph; ancestry requires a shared owner.
class RDDOperationScope : public std::enable_shared_from_this<RDDOperationScope> {
public:
    using Ptr = std::shared_ptr<const RDDOperationScope>;
    using Parent = std::optional<Ptr>;
    RDDOperationScope(std::string name, Parent parent = {},
        std::string id = std::to_string(next_scope_id()));
    const std::string name;
    const Parent parent;
    const std::string id;
    std::vector<Ptr> get_all_scopes() const;
    bool equals(const RDDOperationScope &) const;
    bool operator==(const RDDOperationScope &other) const { return equals(other); }
    bool operator!=(const RDDOperationScope &other) const { return !equals(other); }
    size_t hash_code() const;
    std::string to_json() const;
    std::string to_string() const { return to_json(); }
    static Ptr from_json(const std::string &);
    static int32_t next_scope_id();
};
} // namespace cspark::rdd
