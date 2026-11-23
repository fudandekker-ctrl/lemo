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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/expects_input_types.hpp"
namespace cspark::catalyst {
// Source ScalarFunction metadata is supplied by the native backend; there is
// no reused InternalRow, produceResult, JVM CodegenFallback or C++ eval kernel.
class ApplyFunctionExpression final : public Expression, public UserDefinedExpression, public ImplicitCastInputTypes {
public:
    ApplyFunctionExpression(std::shared_ptr<const NativeScalarFunction>, Children);
    const Children &children() const override { return children_; }
    const std::shared_ptr<const NativeScalarFunction> &function() const { return function_; }
    const std::string &name() const override { return function_->debug_name(); }
    duckdb::LogicalType data_type() const override { return function_->result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return function_->result_type().annotations; }
    bool nullable() const override { return function_->result_nullable(); }
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override { return function_->throwable() || Expression::throwable(); }
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "ApplyFunctionExpression"; }
    std::string arg_string(size_t) const override { return name(); }
    std::string code_arguments() const override { return name(); }
    JsonFields json_fields() const override { return {{"function",quote_json(name())}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_->hash_code(); }
private:
    const std::shared_ptr<const NativeScalarFunction> function_;
    const Children children_;
};
} // namespace cspark::catalyst
