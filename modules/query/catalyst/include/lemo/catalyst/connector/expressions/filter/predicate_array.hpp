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
// Managed metadata representation of Scala 2.13.16 Array[Predicate].
// Source Array.scala supplies length/apply/update/clone; JVM array equality
// remains object identity. This is a connector descriptor array, not an RDD,
// SQL array value, transport buffer or SparkPlan.
#pragma once
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
#include <limits>

namespace lemo::catalyst::connector::filter {
class PredicateArray final : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const PredicateArray>;
    using Values = std::vector<Predicate::Ptr>;
private:
    using Stored = std::vector<cppgc::Member<const Predicate>>;
    using GCArgs = std::tuple<Stored>;
    friend struct catalyst::NodeFactory<PredicateArray>;
    static GCArgs prepare(PlanningOwnerAccess &, int32_t length) {
        if (length < 0) throw std::length_error("negative PredicateArray length");
        return {Stored(static_cast<size_t>(length))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Values values) {
        if (values.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
            throw std::length_error("PredicateArray length exceeds Scala Int");
        Stored stored;
        stored.reserve(values.size());
        for (auto value : values) stored.push_back(access.member(value));
        return {std::move(stored)};
    }
public:
    PredicateArray(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args)) {}
    int32_t length() const { return static_cast<int32_t>(fields_.get<0>().size()); }
    Predicate::Ptr apply(int32_t index) const {
        const auto position = checked_index(index);
        return catalyst::CurrentAccess::get().local(fields_.get<0>()[position]);
    }
    void update(int32_t index, Predicate::Ptr value) const {
        const auto position = checked_index(index);
        fields_.get<0>()[position] = catalyst::CurrentAccess::get().member(value);
    }
    Ptr clone() const {
        auto access = catalyst::CurrentAccess::get();
        Values values;
        values.reserve(fields_.get<0>().size());
        for (const auto &value : fields_.get<0>()) values.push_back(access.local(value));
        return catalyst::NodeFactory<PredicateArray>::make(access, std::move(values));
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    size_t checked_index(int32_t index) const {
        if (index < 0 || index >= length()) throw std::out_of_range("PredicateArray index out of bounds");
        return static_cast<size_t>(index);
    }
    mutable catalyst::PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst::connector::filter
