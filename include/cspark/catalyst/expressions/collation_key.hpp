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
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
namespace cspark::catalyst {
class CollationKey final : public InputTypesExpression<UnaryExpression> {
public:
    explicit CollationKey(Ptr child,std::shared_ptr<const NativeScalarFunction> definition={})
        : InputTypesExpression(std::move(child)),definition_(std::move(definition)) {}
    const auto &definition() const { return definition_; }
    InputTypes input_types() const override { return {NativeInputType::string()}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BLOB; }
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input(); }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override { return !definition_ || definition_->result_nullable() || child()->nullable(); }
    bool foldable() const override { return binding_matches_input() && definition_->deterministic() && child()->foldable(); }
    bool deterministic() const override { return binding_matches_input() && definition_->deterministic() && child()->deterministic(); }
    bool throwable() const override { return !binding_matches_input() || definition_->throwable() || child()->throwable(); }
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "CollationKey"; }
    std::string arg_string(size_t n) const override { return child()->simple_string(n); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children c) const override { return std::make_shared<CollationKey>(c.at(0),definition_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return definition_ ? definition_->hash_code() : 0; }
private:const std::shared_ptr<const NativeScalarFunction> definition_;
};
// Query-owned semantic construction boundary. No evaluator is stored in LP.
class CollationJoinBackend {
public:
    virtual ~CollationJoinBackend() = default;
    virtual bool is_binary_stable(const AnnotatedType &) const = 0;
    virtual Expression::Ptr collation_key(Expression::Ptr) const = 0;
    virtual Expression::Ptr create_struct(Expression::Children) const = 0;
    virtual std::shared_ptr<const BinaryComparison> bind_equality(const std::shared_ptr<const BinaryComparison> &) const = 0;
};
} // namespace cspark::catalyst
