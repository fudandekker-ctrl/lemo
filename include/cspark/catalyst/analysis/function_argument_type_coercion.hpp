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
#include "cspark/catalyst/analysis/cast_support.hpp"
#include "cspark/catalyst/analysis/type_coercion_rule.hpp"
namespace cspark::catalyst {
struct FunctionArgumentTypeCoercionBindings {
    // Immutable owner/value context lets the backend apply the corresponding
    // native operator's type binding, without transferring computation here.
    using FindWiderType = std::function<std::optional<AnnotatedType>(const Expression &, const Expression::Children &)>;
    FindWiderType wider_common;
    FindWiderType wider_without_string_promotion;
    CastSupport::CastFactory cast;
    FieldNameEquality names_equal;
};
class FunctionArgumentTypeCoercion final : public CastSupport {
public:
    explicit FunctionArgumentTypeCoercion(FunctionArgumentTypeCoercionBindings bindings = {})
        : CastSupport(std::move(bindings.cast)), wider_(std::move(bindings.wider_common)), without_string_(std::move(bindings.wider_without_string_promotion)), names_equal_(std::move(bindings.names_equal)) {}
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    bool have_same_type(const Expression::Children &) const;
    Expression::Children convert(const Expression &, const Expression::Children &, const FunctionArgumentTypeCoercionBindings::FindWiderType &) const;
    const FunctionArgumentTypeCoercionBindings::FindWiderType wider_, without_string_;
    const FieldNameEquality names_equal_;
};
class FunctionArgumentConversion final : public TypeCoercionRule {
public:
    explicit FunctionArgumentConversion(std::shared_ptr<const FunctionArgumentTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$FunctionArgumentConversion", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("FunctionArgumentConversion requires native services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const FunctionArgumentTypeCoercion> helper_;
};
} // namespace cspark::catalyst
