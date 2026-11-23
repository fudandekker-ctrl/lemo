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
protected:
    PropagateEmptyRelationBase(std::string name, CastFactory factory = {}, AliasProjectionOptions projection = {})
        : Rule(std::move(name)), CastSupport(std::move(factory)), projection_(projection) {}
    virtual bool is_empty(const Ptr &) const;
    virtual bool non_empty(const Ptr &) const;
    Ptr empty(const Ptr &) const;
    virtual bool can_execute_without_join(const Ptr &) const { return true; }
    std::optional<Ptr> common_apply_func(const Ptr &) const;
    bool user_specified_repartition(const Ptr &) const;
    virtual Ptr apply_internal(const Ptr &) const = 0;
private:
    Ptr add_tag_for_root_repartition(const Ptr &) const;
    Project::ProjectList null_value_project_list(const Ptr &) const;
    Ptr project(Project::ProjectList, const Ptr &) const;
    const AliasProjectionOptions projection_;
};
class PropagateEmptyRelation final : public PropagateEmptyRelationBase {
public:
    explicit PropagateEmptyRelation(CastFactory factory = {}, AliasProjectionOptions projection = {})
        : PropagateEmptyRelationBase("org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation",
                                    std::move(factory), projection) {}
protected:
    Ptr apply_internal(const Ptr &) const override;
};
} // namespace cspark::catalyst
