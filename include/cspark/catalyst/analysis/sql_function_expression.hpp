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
#include "cspark/catalyst/catalog/sql_function.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include <limits>
namespace cspark::catalyst {
class SQLFunctionExpression final : public UnevaluableExpression<Expression> {
public:
    SQLFunctionExpression(std::string name,std::shared_ptr<const SQLFunction> function,Children inputs,std::optional<AnnotatedType> return_type);
    const Children &children() const override { return inputs_; }
    const auto &name() const { return name_; }
    const auto &function() const { return function_; }
    const auto &inputs() const { return inputs_; }
    const auto &return_type() const { return return_type_; }
    duckdb::LogicalType data_type() const override { return return_type_.value().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return return_type_.value().annotations; }
    bool nullable() const override { return true; }
    std::string pretty_name() const override { return name_; }
    std::string node_name() const override { return "SQLFunctionExpression"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"name",quote_json(name_)}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SQL_FUNCTION_EXPRESSION}; }
private:
    const std::string name_;
    const std::shared_ptr<const SQLFunction> function_;
    const Children inputs_;
    const std::optional<AnnotatedType> return_type_;
};
class SQLScalarFunction final : public UnevaluableExpression<UnaryExpression> {
public:
    SQLScalarFunction(std::shared_ptr<const SQLFunction> function,Children inputs,Ptr child);
    const auto &function() const { return function_; }
    const auto &inputs() const { return inputs_; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool deterministic() const override { return function_->deterministic().value_or(true) && child()->deterministic(); }
    std::string node_name() const override { return "SQLScalarFunction"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"function",quote_json(function_->name().to_string())},{"child",child()->to_json()}}; }
    std::string sql() const override;
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SQL_SCALAR_FUNCTION}; }
private:
    const std::shared_ptr<const SQLFunction> function_;
    const Children inputs_;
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
