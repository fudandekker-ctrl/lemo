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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"

namespace cspark::catalyst {
struct SetOperationOptions;
class ResolveUnion final : public Rule<LogicalPlan> {
public:
    using BindNamedStruct = PlanningClosure<PlanningBorrow<const CreateNamedStruct>(const PlanningBorrow<const CreateNamedStruct> &)>;
    struct Options { bool case_sensitive = false; };
private:
    using BinderStored = typename FieldCodec<BindNamedStruct>::Stored;
    struct GCArgs { std::string name; std::tuple<bool, BinderStored> fields; };
    friend struct NodeFactory<ResolveUnion>;
    static GCArgs prepare(PlanningOwnerAccess &access, BindNamedStruct binder = {}) {
        return prepare(access, Options{}, std::move(binder));
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Options options, BindNamedStruct binder = {}) {
        return {"org.apache.spark.sql.catalyst.analysis.ResolveUnion", {options.case_sensitive,
            FieldCodec<BindNamedStruct>::store(access, std::move(binder))}};
    }
public:
    ResolveUnion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    using NamedList = std::vector<PlanningBorrow<const NamedExpression>>;
    bool name_equal(const std::string &, const std::string &) const;
    Expression::Ptr merge_fields(const Expression::Ptr &, const AnnotatedType &, bool allow_missing) const;
    Expression::Ptr add_fields(const Expression::Ptr &, const AnnotatedType &, bool allow_missing) const;
    Expression::Ptr transform_array(const Expression::Ptr &, const AnnotatedType &, bool allow_missing) const;
    std::pair<NamedList, NamedList> compare_and_add_fields(const Ptr &, const Ptr &, bool allow_missing) const;
    Ptr union_two_sides(const Ptr &, const Ptr &, bool allow_missing, SetOperationOptions options) const;
    void check_column_names(const Ptr &, const Ptr &) const;
    Options options() const { return {fields_.get<0>()}; }
    BindNamedStruct binder() const { auto access = CurrentAccess::get(); return FieldRead<BinderStored>::read(access, fields_.get<1>()); }
    PlanningFields<bool, BinderStored> fields_;
};
} // namespace cspark::catalyst
