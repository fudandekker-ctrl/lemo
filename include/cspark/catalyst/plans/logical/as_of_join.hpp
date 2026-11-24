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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
class AggregateFunction;
// Query-owned native construction service; no engine context is retained in LP.
class AsOfJoinBackend : public execution::PlanningHeapObject {
protected:
    explicit AsOfJoinBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~AsOfJoinBackend() = default;
    virtual Expression::Ptr add(Expression::Ptr,Expression::Ptr) const = 0;
    virtual Expression::Ptr subtract(Expression::Ptr,Expression::Ptr) const = 0;
    virtual Expression::Ptr default_value(const Expression::Ptr &) const = 0;
    virtual Expression::Ptr create_struct(const LogicalPlan::Attributes &) const = 0;
    virtual PlanningBorrow<const AggregateFunction> min_by(Expression::Ptr,Expression::Ptr) const = 0;
};
class AsOfJoin final : public BinaryNode {
public:
private:
    using StoredOptional = std::optional<cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>, StoredOptional, cppgc::Member<const JoinType>,
            cppgc::Member<const Expression>, StoredOptional> fields;
    };
    friend struct NodeFactory<AsOfJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Ptr, Expression::Ptr, std::optional<Expression::Ptr>,
        JoinType::Ptr, Expression::Ptr, std::optional<Expression::Ptr>);
public:
    AsOfJoin(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { BinaryNode::Trace(visitor); fields_.Trace(visitor); }
    static PlanningBorrow<const AsOfJoin> create(Ptr left,Ptr right,Expression::Ptr left_as_of,Expression::Ptr right_as_of,
        std::optional<Expression::Ptr> condition,JoinType::Ptr join_type,std::optional<Expression::Ptr> tolerance,
        bool allow_exact_matches,AsOfJoinDirection,const AsOfJoinBackend &);
    Expression::Ptr as_of_condition() const;
    std::optional<Expression::Ptr> condition() const;
    JoinType::Ptr join_type() const;
    Expression::Ptr order_expression() const;
    std::optional<Expression::Ptr> tolerance_assertion() const;
    Attributes output() const override { return Join::compute_output(join_type(),left()->output(),right()->output()); }
    bool duplicate_resolved() const { return left()->output_set().intersect(right()->output_set()).empty(); }
    bool resolved() const override;
    std::string node_name() const override { return "AsOfJoin"; }
    std::string arg_string(size_t fields) const override { return join_type()->to_string()+", "+as_of_condition()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"joinType",quote_json(join_type()->to_string())},{"asOfCondition",as_of_condition()->to_json()}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::AS_OF_JOIN}; }
private:
    PlanningFields<cppgc::Member<const Expression>, StoredOptional, cppgc::Member<const JoinType>,
        cppgc::Member<const Expression>, StoredOptional> fields_;
};
} // namespace cspark::catalyst
