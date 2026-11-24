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
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <memory>
#include <string>
#include <vector>
namespace cspark::catalyst {
// Fixed InputPartition.java:24-54. This is an owned, replayable input split,
// never a reader, live handle, row payload, or another plan serialization layer.
class InputPartition : public execution::PlanningHeapObject {
protected:
    explicit InputPartition(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const InputPartition>;
    virtual ~InputPartition() = default;
    virtual std::vector<std::string> preferred_locations() const { return {}; }
};
} // namespace cspark::catalyst
