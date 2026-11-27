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

// Spark 4.0.1 PhysicalWriteInfoImpl.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/write/physical_write_info.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"

namespace lemo::catalyst::connector {
class PhysicalWriteInfoImpl final : public PhysicalWriteInfo {
    using Fields = PlanningFields<int32_t>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<PhysicalWriteInfoImpl>;
    static GCArgs prepare(PlanningOwnerAccess &, int32_t num_partitions) {
        return {Fields({num_partitions})};
    }
public:
    using Ptr = PlanningBorrow<const PhysicalWriteInfoImpl>;
    PhysicalWriteInfoImpl(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PhysicalWriteInfo(access), fields_(std::move(args.fields)) {}
    int32_t num_partitions() const override { return fields_.get<0>(); }
    bool operator==(const PhysicalWriteInfoImpl &other) const {
        return num_partitions() == other.num_partitions();
    }
    bool operator!=(const PhysicalWriteInfoImpl &other) const { return !(*this == other); }
    size_t hash_code() const { return std::hash<int32_t>{}(num_partitions()); }
    Ptr copy(std::optional<int32_t> num_partitions = std::nullopt) const {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<PhysicalWriteInfoImpl>::make(access, num_partitions.value_or(this->num_partitions()));
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PhysicalWriteInfo::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    Fields fields_;
};
} // namespace lemo::catalyst::connector
