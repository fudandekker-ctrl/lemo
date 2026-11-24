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
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/connector/read/batch.hpp"
namespace cspark::catalyst {
class UnsupportedScanPath;
template<> struct NativeQualification<UnsupportedScanPath> {
    static UnsupportedScanPath prepare(UnsupportedScanPath);
    static void validate(const UnsupportedScanPath &);
};

class UnsupportedScanPath : public std::logic_error, public PlanningNativeError<UnsupportedScanPath> {
public:
    explicit UnsupportedScanPath(const std::string &path)
        : std::logic_error("Unsupported Scan path: " + path) {}
};
inline UnsupportedScanPath NativeQualification<UnsupportedScanPath>::prepare(UnsupportedScanPath value) { return value; }
// The exact error owns only standard native diagnostic text and containers.
inline void NativeQualification<UnsupportedScanPath>::validate(const UnsupportedScanPath &) {}

// Fixed Scan.java:45-82. build() publishes a fixed query-owned description;
// read_schema does not execute or select files. Concrete providers must preserve
// its field layout throughout native Task binding and retry.
class Scan : public execution::PlanningHeapObject {
protected:
    explicit Scan(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const Scan>;
    virtual ~Scan() = default;
    virtual PlanSchema read_schema() const = 0;
    virtual std::string description() const { return "Scan"; }
    virtual Batch::Ptr to_batch() const {
        throw UnsupportedScanPath("batch reading for " + description());
    }
};
} // namespace cspark::catalyst
