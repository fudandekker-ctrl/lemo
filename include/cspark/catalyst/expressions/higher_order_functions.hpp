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
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/expects_input_types.hpp"

namespace cspark::catalyst {
class HigherOrderFunction : public InputTypesExpression<Expression> {
public:
    using ArgumentTypes = std::vector<std::pair<AnnotatedType, bool>>;
    using BindFunction = std::function<std::shared_ptr<const LambdaFunction>(const Ptr &, const ArgumentTypes &)>;
    virtual Children arguments() const = 0;
    virtual InputTypes argument_types() const = 0;
    virtual Children functions() const = 0;
    virtual InputTypes function_types() const = 0;
    InputTypes input_types() const override;
    bool nullable() const override;
    bool arguments_resolved() const;
    TypeCheckResult check_argument_data_types() const;
    bool resolved() const override;
    std::shared_ptr<const HigherOrderFunction> bind(const BindFunction &) const;
    const Children &functions_for_eval() const;
protected:
    virtual std::shared_ptr<const HigherOrderFunction> bind_internal(const BindFunction &) const = 0;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::HIGH_ORDER_FUNCTION}; }
private:
    mutable std::once_flag arguments_once_, resolved_once_, functions_once_;
    mutable bool arguments_ready_ = false, ready_ = false;
    mutable Children functions_for_eval_;
};
class SimpleHigherOrderFunction : public BinaryLike<HigherOrderFunction> {
public:
    const Ptr &argument() const { return left(); }
    const Ptr &function() const { return right(); }
    Children arguments() const override { return {argument()}; }
    Children functions() const override { return {function()}; }
    virtual NativeInputType argument_type() const = 0;
    virtual NativeInputType function_type() const { return NativeInputType::any(); }
    InputTypes argument_types() const override { return {argument_type()}; }
    InputTypes function_types() const override { return {function_type()}; }
    const Ptr &function_for_eval() const { return functions_for_eval().at(0); }
protected:
    SimpleHigherOrderFunction(Ptr argument, Ptr function) : BinaryLike(Children{std::move(argument), std::move(function)}) {}
};
class ArrayBasedSimpleHigherOrderFunction : public SimpleHigherOrderFunction {
public:
    NativeInputType argument_type() const override { return NativeInputType::array(); }
protected:
    using SimpleHigherOrderFunction::SimpleHigherOrderFunction;
};
class MapBasedSimpleHigherOrderFunction : public SimpleHigherOrderFunction {
public:
    NativeInputType argument_type() const override { return NativeInputType::map(); }
protected:
    using SimpleHigherOrderFunction::SimpleHigherOrderFunction;
};
class ArrayTransform final : public ArrayBasedSimpleHigherOrderFunction {
public:
    ArrayTransform(Ptr argument, Ptr function) : ArrayBasedSimpleHigherOrderFunction(std::move(argument), std::move(function)) {}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(function()->data_type()); }
    TypeAnnotationsPtr type_annotations() const override {
        return TypeAnnotations::collection(data_type(), function()->nullable(), function()->type_annotations());
    }
    std::shared_ptr<const NamedLambdaVariable> element_variable() const;
    std::shared_ptr<const NamedLambdaVariable> index_variable() const;
    std::string node_name() const override { return "transform"; }
    std::string arg_string(size_t fields) const override { return argument()->simple_string(fields) + ", " + function()->simple_string(fields); }
    std::string code_arguments() const override { return argument()->as_code() + ", " + function()->as_code(); }
    JsonFields json_fields() const override { return {{"argument", argument()->to_json()}, {"function", function()->to_json()}}; }
protected:
    std::shared_ptr<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    void initialize_variables() const;
    mutable std::once_flag variables_once_;
    mutable std::shared_ptr<const NamedLambdaVariable> element_, index_;
};
// Fixed higherOrderFunctions.scala:974-1009; native evaluation is external.
class TransformValues final : public MapBasedSimpleHigherOrderFunction {
public:
    TransformValues(Ptr argument, Ptr function) : MapBasedSimpleHigherOrderFunction(std::move(argument),std::move(function)) {}
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::shared_ptr<const NamedLambdaVariable> key_variable() const;
    std::shared_ptr<const NamedLambdaVariable> value_variable() const;
    std::string node_name() const override { return "transform_values"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    std::shared_ptr<const HigherOrderFunction> bind_internal(const BindFunction &) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    void initialize_variables() const;
    mutable std::once_flag variables_once_;
    mutable std::shared_ptr<const NamedLambdaVariable> key_, value_;
};
} // namespace cspark::catalyst
