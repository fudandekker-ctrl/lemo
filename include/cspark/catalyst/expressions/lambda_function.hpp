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
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"

namespace cspark::catalyst {
class UnresolvedNamedLambdaVariable final : public LeafLike<NamedExpression>, public LeafExpressionMarker, public detail::UnevaluableMarker {
private:
    using Fields = PlanningFields<std::vector<std::string>, std::string>;
    struct GCArgs { PreparedOrigin origin; LeafLike<NamedExpression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnresolvedNamedLambdaVariable>;
    static Prepared prepare(PlanningOwnerAccess &, std::vector<std::string>);
public:
    UnresolvedNamedLambdaVariable(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const auto &name_parts() const { return fields_.get<0>(); }
    const std::string &name() const override { return fields_.get<1>(); }
    ExprId expr_id() const override;
    duckdb::LogicalType data_type() const override;
    bool nullable() const override;
    const std::vector<std::string> &qualifier() const override;
    AttributePtr to_attribute() const override;
    NamedExpressionPtr new_instance() const override;
    bool resolved() const override { return false; }
    std::string node_name() const override { return "UnresolvedNamedLambdaVariable"; }
    std::string simple_string(size_t = 25) const override { return "lambda '" + name(); }
    std::string sql() const override { return fields_.get<1>(); }
    std::string arg_string(size_t) const override { return fields_.get<1>(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    static std::string fresh_var_name(const std::string &);
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LAMBDA_VARIABLE}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { LeafLike<NamedExpression>::Trace(v); fields_.Trace(v); }
};
// Source AtomicReference's identity only. Execution values never live here.
class LambdaVariableIdentity final : public execution::PlanningHeapObject {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<LambdaVariableIdentity>;
    static Prepared prepare(PlanningOwnerAccess &) { return {{}}; }
public:
    LambdaVariableIdentity(PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
};
class NamedLambdaVariable final : public LeafLike<NamedExpression>, public LeafExpressionMarker {
public:
    using Identity = PlanningBorrow<const LambdaVariableIdentity>;
private:
    using Fields = PlanningFields<std::string, QualifiedNative<duckdb::LogicalType>, bool, ExprId,
        cppgc::Member<const LambdaVariableIdentity>, QualifiedNative<TypeAnnotationsPtr>, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<NamedExpression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NamedLambdaVariable>;
    static Prepared prepare(PlanningOwnerAccess &, std::string, duckdb::LogicalType, bool,
        ExprId = ExprId::new_expr_id(), std::optional<Identity> = {}, TypeAnnotationsPtr = {});
public:
    NamedLambdaVariable(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::string &name() const override { return fields_.get<0>(); }
    ExprId expr_id() const override { return fields_.get<3>(); }
    duckdb::LogicalType data_type() const override { return fields_.get<1>().get(); }
    TypeAnnotationsPtr type_annotations() const override { return fields_.get<5>().get(); }
    bool nullable() const override { return fields_.get<2>(); }
    const std::vector<std::string> &qualifier() const override { return fields_.get<6>(); }
    Identity value_identity() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<4>()); }
    AttributePtr to_attribute() const override;
    AttributeSet references() const override;
    NamedExpressionPtr new_instance() const override;
    std::string node_name() const override { return "NamedLambdaVariable"; }
    std::string simple_string(size_t = 25) const override;
    std::string arg_string(size_t fields) const override { return simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { LeafLike<NamedExpression>::Trace(v); fields_.Trace(v); }

};
class LambdaFunction final : public Expression {
public:
    using Arguments = std::vector<NamedExpressionPtr>;
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const NamedExpression>>, bool,
        std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<LambdaFunction>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, Arguments, bool = false);
public:
    LambdaFunction(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr function() const { return children()[0]; }
    PlanningChildrenView<const NamedExpression> arguments() const { return member_view(fields_.get<0>()); }
    bool hidden() const { return fields_.get<1>(); }
    bool bound() const;
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    void Trace(cppgc::Visitor *v) const override { Expression::Trace(v); fields_.Trace(v); }
    duckdb::LogicalType data_type() const override { return function()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return function()->type_annotations(); }
    bool nullable() const override { return function()->nullable(); }
    AttributeSet references() const override;
    std::string node_name() const override { return "LambdaFunction"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    static PlanningBorrow<const LambdaFunction> identity();
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return hidden(); }
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LAMBDA_FUNCTION}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
