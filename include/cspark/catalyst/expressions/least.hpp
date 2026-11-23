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
#include "cspark/catalyst/expressions/conditional_expression.hpp"
#include "cspark/catalyst/expressions/commutative_expression.hpp"

namespace cspark::catalyst {
// Type-only builtin facts, independent of n-ary grouping/arity. No callable,
// evaluator, connection or execution state; the native compiler revalidates.
struct NativeLeastBinding {
    duckdb::LogicalType input_type;
    bool consistent = false, volatile_expression = true, can_throw = true;
    bool operator==(const NativeLeastBinding &) const;
    size_t hash_code() const;
};
class Least final : public ComplexTypeMergingExpression<>, public CommutativeExpression {
public:
    explicit Least(Children children, std::optional<NativeLeastBinding> binding = {});
    const Children &children() const override { return children_; }
    const auto &native_binding() const { return binding_; }
    bool binding_matches_input() const;
    std::shared_ptr<const Least> with_native_binding(NativeLeastBinding) const;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "Least"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Least>(std::move(children), binding_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return binding_ ? binding_->hash_code() ^ 1 : 0; }
    Ptr compute_canonicalized() const override;
private:
    const Children children_;
    const std::optional<NativeLeastBinding> binding_;
};
} // namespace cspark::catalyst
