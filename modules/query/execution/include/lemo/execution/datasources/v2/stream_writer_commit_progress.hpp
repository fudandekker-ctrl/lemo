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

// Spark 4.0.1 WriteToDataSourceV2Exec.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <cstdint>

namespace lemo::execution::datasources::v2 {
// Source private[sql] case class. Description only, not a SparkPlan or a new
// stream execution capability; V2TableWriteExec also uses it for batch commit.
class StreamWriterCommitProgress final : public PlanningHeapObject {
    using Fields = catalyst::PlanningFields<int64_t>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<StreamWriterCommitProgress>;
    static GCArgs prepare(PlanningOwnerAccess &, int64_t num_output_rows) {
        return {Fields({num_output_rows})};
    }
public:
    using Ptr = PlanningBorrow<const StreamWriterCommitProgress>;
    StreamWriterCommitProgress(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    int64_t num_output_rows() const { return fields_.get<0>(); }
    bool operator==(const StreamWriterCommitProgress &other) const { return num_output_rows() == other.num_output_rows(); }
    bool operator!=(const StreamWriterCommitProgress &other) const { return !(*this == other); }
    size_t hash_code() const { return std::hash<int64_t>{}(num_output_rows()); }
    Ptr copy(std::optional<int64_t> num_output_rows = std::nullopt) const {
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<StreamWriterCommitProgress>::make(access, num_output_rows.value_or(this->num_output_rows()));
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    Fields fields_;
};
} // namespace lemo::execution::datasources::v2
