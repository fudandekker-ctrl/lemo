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
// Native ownership adapter for Spark 4.0.1 debug/package.scala:238-246.
// Fixed source 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/debug/set_accumulator.hpp"
#include "lemo/catalyst/trees/planning_native.hpp"
#include <optional>
#include <string>
#include <type_traits>

namespace lemo::execution::debug {
// Scala String permits null. Native optional retains that distinct member;
// emitted runtime class names will normally use the non-null alternative.
using ElementTypesAccumulator = SetAccumulator<std::optional<std::string>>;
// Only two known, graph-free concrete counter types can cross this boundary.
// No input shared_ptr, deleter, accumulator subclass or callback is accepted.
template<class Counter> class DebugMetricLease final {
    static_assert(std::is_same_v<Counter, util::LongAccumulator> ||
        std::is_same_v<Counter, ElementTypesAccumulator>, "Debug lease counter domain is closed");
public:
    using Handle = std::shared_ptr<Counter>;
    static DebugMetricLease create_registered(SparkContext &context) {
        // Exact concrete type plus make_shared fixes both object and control
        // block provenance. Neither counter retains the transient Context.
        auto counter = std::make_shared<Counter>();
        // SparkContext.register(acc) -> AccumulatorV2.register(sc), whose
        // source defaults are name=None and countFailedValues=false.
        counter->register_accumulator(context, std::nullopt, false);
        return DebugMetricLease(std::move(counter));
    }
    Handle get() const { return counter_; }
    void validate() const {
        if (!counter_) throw std::logic_error("empty Debug metric lease");
        // Registration may later be removed from AccumulatorContext by its
        // existing owner; that does not invalidate safe object provenance.
    }
private:
    explicit DebugMetricLease(Handle counter) noexcept : counter_(std::move(counter)) {}
    const Handle counter_;
};
using TupleCountLease = DebugMetricLease<util::LongAccumulator>;
using ElementTypesLease = DebugMetricLease<ElementTypesAccumulator>;
}
namespace lemo::catalyst {
// Explicit instantiations only, not a shared_ptr/accumulator-wide qualification.
template<> struct NativeQualification<execution::debug::TupleCountLease> {
    static execution::debug::TupleCountLease prepare(execution::debug::TupleCountLease lease) { lease.validate(); return lease; }
    static void validate(const execution::debug::TupleCountLease &lease) { lease.validate(); }
};
template<> struct NativeQualification<execution::debug::ElementTypesLease> {
    static execution::debug::ElementTypesLease prepare(execution::debug::ElementTypesLease lease) { lease.validate(); return lease; }
    static void validate(const execution::debug::ElementTypesLease &lease) { lease.validate(); }
};
}
