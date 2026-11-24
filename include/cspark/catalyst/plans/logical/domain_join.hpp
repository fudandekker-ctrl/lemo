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
#include "cspark/catalyst/plans/join_types.hpp"

namespace cspark::catalyst {
// Optimization placeholder: decorrelation must rewrite it before physical planning.
class DomainJoin final : public UnaryNode {
private:
    using StoredAttributes = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredAttributes, cppgc::Member<const JoinType>, std::optional<cppgc::Member<const Expression>>> fields;
    };
    friend struct NodeFactory<DomainJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, Ptr, JoinType::Ptr, std::optional<Expression::Ptr> = {});
    static GCArgs prepare(PlanningOwnerAccess &access, Attributes attributes, Ptr child) {
        return prepare(access, std::move(attributes), std::move(child), NodeFactory<Inner>::make(access));
    }
public:
    DomainJoin(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Attributes domain_attrs() const;
    JoinType::Ptr join_type() const;
    std::optional<Expression::Ptr> condition() const;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override;
    AttributeSet produced_attributes() const override;
    std::string node_name() const override { return "DomainJoin"; }
    std::string arg_string(size_t max_fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredAttributes, cppgc::Member<const JoinType>, std::optional<cppgc::Member<const Expression>>> fields_;
};
} // namespace cspark::catalyst
