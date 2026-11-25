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
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include <variant>
namespace cspark::catalyst {
class PropagateEmptyRelationBase : public Rule<LogicalPlan>, public CastSupport {
public:
    inline static const TreeNodeTag<std::monostate> root_repartition{"ROOT_REPARTITION"};
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
protected:
    struct BaseGCArgs {
        std::string name;
        PreparedCast cast;
        std::tuple<AliasProjectionOptionsStored> fields;
    };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access, std::string name,
            CastFactory factory = {}, AliasProjectionOptions projection = {}) {
        auto prepared_cast = prepare_cast(access, factory);
        return {std::move(name), std::move(prepared_cast), {FieldCodec<AliasProjectionOptions>::store(access, projection)}};
    }
    PropagateEmptyRelationBase(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    virtual bool is_empty(const Ptr &) const;
    virtual bool non_empty(const Ptr &) const;
    virtual Ptr empty(const Ptr &) const;
    virtual bool can_execute_without_join(const Ptr &) const { return true; }
    std::optional<Ptr> common_apply_func(const Ptr &) const;
    virtual bool user_specified_repartition(const Ptr &) const;
    virtual Ptr apply_internal(const Ptr &) const = 0;
private:
    Ptr add_tag_for_root_repartition(const Ptr &) const;
    Project::ProjectList null_value_project_list(const Ptr &) const;
    Ptr project(Project::ProjectList, const Ptr &) const;
    AliasProjectionOptions projection() const { auto access = CurrentAccess::get(); return FieldRead<AliasProjectionOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<AliasProjectionOptionsStored> fields_;
};
class PropagateEmptyRelation final : public PropagateEmptyRelationBase {
private:
    using GCArgs = BaseGCArgs;
    friend struct NodeFactory<PropagateEmptyRelation>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory factory = {}, AliasProjectionOptions projection = {}) {
        return prepare_base(access, "org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation", std::move(factory), projection);
    }
public:
    PropagateEmptyRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PropagateEmptyRelationBase(access, std::move(args)) {}
protected:
    Ptr apply_internal(const Ptr &) const override;
};
} // namespace cspark::catalyst
