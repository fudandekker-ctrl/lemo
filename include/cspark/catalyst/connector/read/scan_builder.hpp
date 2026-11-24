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
#include "cspark/catalyst/connector/read/scan.hpp"
namespace cspark::catalyst {
// Fixed ScanBuilder.java:31-33. Mutable, per-scan construction only; optional
// pushdown interfaces can qualify changes before publishing the immutable Scan.
class ScanBuilder : public execution::PlanningHeapObject {
protected:
    explicit ScanBuilder(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~ScanBuilder() = default;
    virtual Scan::Ptr build() const = 0;
};
} // namespace cspark::catalyst
