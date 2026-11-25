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
// Native adaptation of Spark 4.0.1 subquery.scala executeCollect result,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. In-process only.
#pragma once
#include "lemo/catalyst/plans/logical/local_relation.hpp"
namespace lemo::execution {
// A completed immutable result, not a future, publication cell, LP, or
// selection authority. A non-null zero-row value is a real completed empty
// collection. The native backing uses the existing LocalRelationData storage
// abstraction without creating a LocalRelation plan or an extra data copy.
class CollectedSubqueryResult final : public PlanningHeapObject {
    struct GCArgs { std::tuple<cppgc::Member<const catalyst::LocalRelationData>> fields; };
    friend struct catalyst::NodeFactory<CollectedSubqueryResult>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const catalyst::LocalRelationData> data) {
        if (!data) throw std::invalid_argument("collected subquery result requires completed native data");
        return {{access.member(data)}};
    }
public:
    using Ptr = PlanningBorrow<const CollectedSubqueryResult>;
    CollectedSubqueryResult(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::LocalRelationData> data() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    uint64_t row_count() const { return data()->row_count(); }
    const duckdb::vector<duckdb::LogicalType> &types() const { return data()->types(); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::LocalRelationData>> fields_;
};
} // namespace lemo::execution
