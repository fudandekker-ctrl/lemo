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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"

namespace cspark::catalyst {
class Pivot final : public UnaryNode {
public:
    using NamedList = std::vector<Named>;
private:
    using StoredGroups = std::vector<cppgc::Member<const NamedExpression>>;
    using StoredExpressions = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::optional<StoredGroups>, cppgc::Member<const Expression>, StoredExpressions, StoredExpressions> fields;
    };
    friend struct NodeFactory<Pivot>;
    static GCArgs prepare(PlanningOwnerAccess &, std::optional<NamedList>, Expression::Ptr, Expressions, Expressions, Ptr);
public:
    Pivot(PlanningOwnerAccess &, GCArgs &&) noexcept;
    std::optional<NamedList> group_by_expressions() const;
    Expression::Ptr pivot_column() const;
    Expressions pivot_values() const;
    Expressions aggregates() const;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    bool resolved() const override { return false; }
    Attributes output() const override;
    Attributes metadata_output() const override { return {}; }
    void dispatch(LogicalPlanVisitorDispatch &) const override;
    std::string node_name() const override { return "Pivot"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PIVOT}; }
private:
    PlanningFields<std::optional<StoredGroups>, cppgc::Member<const Expression>, StoredExpressions, StoredExpressions> fields_;
};
} // namespace cspark::catalyst
