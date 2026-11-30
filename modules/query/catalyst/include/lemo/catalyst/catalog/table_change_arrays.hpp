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
// Spark 4.0.1 TableChange.java / Scala 2.13.16 array metadata adaptation.
// Fixed source metadata arrays required by TableChange.java. This helper
// stores only descriptor fields; it is not a SQL array or transport codec.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include <cstdint>
#include <limits>
#include <optional>
#include <type_traits>
#include <stdexcept>

namespace lemo::catalyst::table_change_detail {
template<class Element> class MetadataArray final : public execution::PlanningHeapObject {
    using Stored = std::vector<Element>;
    using GCArgs = std::tuple<Stored>;
    friend struct catalyst::NodeFactory<MetadataArray<Element>>;
public:
    using Ptr = PlanningBorrow<const MetadataArray<Element>>;
    using Value = typename FieldRead<Element>::Local;
    using Values = std::vector<Value>;
private:
    static GCArgs prepare(PlanningOwnerAccess &, int32_t length) {
        if (length < 0) throw std::length_error("negative metadata array length");
        return {Stored(static_cast<size_t>(length))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Values values) {
        if (values.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
            throw std::length_error("metadata array exceeds Scala/Java Int length");
        Stored stored;
        stored.reserve(values.size());
        for (auto &value : values) stored.push_back(store(access, std::move(value)));
        return {std::move(stored)};
    }
    static Element store(PlanningOwnerAccess &access, Value value) {
        if constexpr (std::is_same_v<Element, std::optional<std::string>> || std::is_same_v<Element, int8_t>) return value;
        else return access.member(value);
    }
public:
    MetadataArray(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    int32_t length() const { return static_cast<int32_t>(fields_.template get<0>().size()); }
    Value apply(int32_t index) const {
        const auto position = checked_index(index);
        auto access = CurrentAccess::get();
        return FieldRead<Element>::read(access, fields_.template get<0>()[position]);
    }
    void update(int32_t index, Value value) const {
        const auto position = checked_index(index);
        auto access = CurrentAccess::get();
        fields_.template get<0>()[position] = store(access, std::move(value));
    }
    Ptr clone() const {
        auto access = CurrentAccess::get();
        Values values;
        values.reserve(fields_.template get<0>().size());
        for (const auto &element : fields_.template get<0>()) values.push_back(FieldRead<Element>::read(access, element));
        return catalyst::NodeFactory<MetadataArray<Element>>::make(access, std::move(values));
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    size_t checked_index(int32_t index) const {
        if (index < 0 || index >= length()) throw std::out_of_range("metadata array index out of bounds");
        return static_cast<size_t>(index);
    }
    mutable PlanningFields<Stored> fields_;
};
using StringArray = MetadataArray<std::optional<std::string>>;
using NamedReferenceArray = MetadataArray<cppgc::Member<const connector::NamedReference>>;
} // namespace lemo::catalyst::table_change_detail
