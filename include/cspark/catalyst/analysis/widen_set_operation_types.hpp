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
#include "cspark/catalyst/analysis/cast_support.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"

namespace cspark::catalyst {
class WidenSetOperationTypes final : public Rule<LogicalPlan>, public CastSupport {
public:
    using FindWiderType = PlanningClosure<std::optional<AnnotatedType>(const std::vector<AnnotatedType> &)>;
private:
    using FinderStored = typename FieldCodec<FindWiderType>::Stored;
    struct GCArgs { std::string name; PreparedCast cast; std::tuple<FinderStored> fields; };
    friend struct NodeFactory<WidenSetOperationTypes>;
    static GCArgs prepare(PlanningOwnerAccess &access, FindWiderType finder = {}, CastFactory factory = {}) {
        return {"org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$WidenSetOperationTypes",
            prepare_cast(access, factory), {FieldCodec<FindWiderType>::store(access, std::move(finder))}};
    }
public:
    WidenSetOperationTypes(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        Rule<LogicalPlan>::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor);
    }
    Ptr apply(const Ptr &) const override;
private:
    using Rewrite = std::pair<Ptr, LogicalPlan::AttrMapping>;
    std::optional<Rewrite> apply_locally(const Ptr &) const;
    LogicalPlan::Children build_new_children(const LogicalPlan::Children &) const;
    Ptr widen_types(const Ptr &, const std::vector<std::optional<AnnotatedType>> &) const;
    FindWiderType finder() const { auto access = CurrentAccess::get(); return FieldRead<FinderStored>::read(access, fields_.get<0>()); }
    PlanningFields<FinderStored> fields_;
};
} // namespace cspark::catalyst
