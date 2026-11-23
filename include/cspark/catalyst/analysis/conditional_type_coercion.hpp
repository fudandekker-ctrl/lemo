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
struct ConditionalTypeCoercionBindings {
    using FindWiderTypeForTwo = std::function<std::optional<AnnotatedType>(const Expression::Ptr &, const Expression::Ptr &)>;
    // Immutable values carry native literal binding context. They are THEN
    // values followed by an existing ELSE. The extra native
    // context preserves DuckDB's ELSE-first binding without adding an LP ELSE.
    using FindWiderCommonType = std::function<std::optional<AnnotatedType>(const Expression::Children &, bool has_else)>;
    FindWiderTypeForTwo wider_two;
    FindWiderCommonType wider_common;
    CastSupport::CastFactory cast;
    FieldNameEquality names_equal;
};
class IfTypeCoercion final : public CastSupport {
public:
    explicit IfTypeCoercion(ConditionalTypeCoercionBindings bindings = {})
        : CastSupport(std::move(bindings.cast)), wider_(std::move(bindings.wider_two)), names_equal_(std::move(bindings.names_equal)) {}
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    const ConditionalTypeCoercionBindings::FindWiderTypeForTwo wider_;
    const FieldNameEquality names_equal_;
};
class CaseWhenTypeCoercion final : public CastSupport {
public:
    explicit CaseWhenTypeCoercion(ConditionalTypeCoercionBindings bindings = {})
        : CastSupport(std::move(bindings.cast)), wider_(std::move(bindings.wider_common)), names_equal_(std::move(bindings.names_equal)) {}
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    const ConditionalTypeCoercionBindings::FindWiderCommonType wider_;
    const FieldNameEquality names_equal_;
};
class IfCoercion final : public TypeCoercionRule {
public:
    explicit IfCoercion(std::shared_ptr<const IfTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IfCoercion", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("IfCoercion requires native services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const IfTypeCoercion> helper_;
};
class CaseWhenCoercion final : public TypeCoercionRule {
public:
    explicit CaseWhenCoercion(std::shared_ptr<const CaseWhenTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CaseWhenCoercion", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("CaseWhenCoercion requires native services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const CaseWhenTypeCoercion> helper_;
};
} // namespace cspark::catalyst
