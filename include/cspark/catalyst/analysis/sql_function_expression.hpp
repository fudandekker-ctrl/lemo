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
#include "cspark/catalyst/catalog/planning_native_sql_function.hpp"
#include "cspark/catalyst/catalog/sql_function.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include <limits>
namespace cspark::catalyst {
class SQLFunctionExpression final : public UnevaluableExpression<Expression> {
public:
private:
    using Fields = PlanningFields<std::string, QualifiedNative<PlanningSQLFunctionValue>,
        std::vector<cppgc::Member<const Expression>>, std::optional<QualifiedNative<AnnotatedType>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<SQLFunctionExpression>;
    static Prepared prepare(PlanningOwnerAccess &, std::string, std::shared_ptr<const SQLFunction>, Children, std::optional<AnnotatedType>);
    static Prepared prepare(PlanningOwnerAccess &, std::string, PlanningSQLFunctionValue, Children, std::optional<AnnotatedType>);
    static Prepared prepare_parts(PlanningOwnerAccess &, PreparedOrigin &&, std::string, PlanningSQLFunctionValue, Children, std::optional<AnnotatedType>);
public:
    SQLFunctionExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return inputs(); }
    const std::string &name() const { return fields_.get<0>(); }
    const std::shared_ptr<const SQLFunction> &function() const { return fields_.get<1>().get().function(); }
    PlanningChildrenView<const Expression> inputs() const { return member_view(fields_.get<2>()); }
    std::optional<AnnotatedType> return_type() const { const auto &type = fields_.get<3>(); return type ? std::optional<AnnotatedType>(type->get()) : std::nullopt; }
    duckdb::LogicalType data_type() const override { return return_type().value().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return return_type().value().annotations; }
    bool nullable() const override { return true; }
    std::string pretty_name() const override { return name(); }
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
    std::string node_name() const override { return "SQLFunctionExpression"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"name",quote_json(name())}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SQL_FUNCTION_EXPRESSION}; }
private:
    const Fields fields_;
};
class SQLScalarFunction final : public UnevaluableExpression<UnaryExpression> {
public:
private:
    using Fields = PlanningFields<QualifiedNative<PlanningSQLFunctionValue>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<SQLScalarFunction>;
    static Prepared prepare(PlanningOwnerAccess &, std::shared_ptr<const SQLFunction>, Children, Ptr);
    static Prepared prepare(PlanningOwnerAccess &, PlanningSQLFunctionValue, Children, Ptr);
    static Prepared prepare_parts(PlanningOwnerAccess &, PreparedOrigin &&, UnaryLike<Expression>::PreparedChildren &&, PlanningSQLFunctionValue, Children);
public:
    SQLScalarFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::shared_ptr<const SQLFunction> &function() const { return fields_.get<0>().get().function(); }
    PlanningChildrenView<const Expression> inputs() const { return member_view(fields_.get<1>()); }
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool deterministic() const override { return function()->deterministic().value_or(true) && child()->deterministic(); }
    std::string node_name() const override { return "SQLScalarFunction"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"function",quote_json(function()->name().to_string())},{"child",child()->to_json()}}; }
    std::string sql() const override;
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SQL_SCALAR_FUNCTION}; }
private:
    const Fields fields_;
};
class SQLFunctionContext {
public:
    explicit SQLFunctionContext(int32_t depth=0) : nested_depth_(depth) {}
    int32_t nested_sql_function_depth() const { return nested_depth_; }
    static SQLFunctionContext get() { return value(); }
    static void reset() { value().nested_depth_=0; }
    template<class Function> static decltype(auto) with_sql_function(Function &&action) {
        Scope scope;return std::forward<Function>(action)();
    }
private:
    static SQLFunctionContext &value() { static thread_local SQLFunctionContext context;return context; }
    class Scope {
    public:
        Scope() : previous_(value().nested_depth_) {
            if (previous_==std::numeric_limits<int32_t>::max()) throw std::overflow_error("SQL function nesting exceeds depth domain");
            value().nested_depth_=previous_+1;
        }
        ~Scope() { value().nested_depth_=previous_; }
        Scope(const Scope &)=delete;Scope &operator=(const Scope &)=delete;
    private:int32_t previous_;
    };
    int32_t nested_depth_;
};
} // namespace cspark::catalyst
