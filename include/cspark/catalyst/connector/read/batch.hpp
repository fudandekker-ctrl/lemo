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
#include "cspark/catalyst/connector/read/input_partition.hpp"
namespace cspark::catalyst {
// Fixed Batch.java:23-47. The execution owner calls plan_input_partitions once
// and retains its exact result for this scan. Failure is not an empty scan.
// Source createReaderFactory is adapted by the existing complete native Task
// backend, outside this metadata API: it binds the fixed partition directly
// into the Task's native input subtree. No JVM-style row reader, fake factory,
// additional file list, or second input codec is introduced here.
class Batch : public execution::PlanningHeapObject {
protected:
    explicit Batch(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const Batch>;
    using Partitions = std::vector<InputPartition::Ptr>;
    virtual ~Batch() = default;
    virtual Partitions plan_input_partitions() const = 0;
};
} // namespace cspark::catalyst
