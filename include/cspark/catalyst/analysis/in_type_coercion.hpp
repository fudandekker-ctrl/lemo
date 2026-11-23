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
struct InTypeCoercionBindings {
    // Expressions retain the backend's literal-sensitive binding context.
    using FindWiderTypeForTwo = std::function<std::optional<AnnotatedType>(const Expression::Ptr &, const Expression::Ptr &)>;
    using FindWiderCommonType = std::function<std::optional<AnnotatedType>(const Expression::Children &)>;
    FindWiderTypeForTwo wider_two;
    FindWiderCommonType wider_common;
    CastSupport::CastFactory cast;
};
class InTypeCoercion final : public CastSupport {
public:
    explicit InTypeCoercion(InTypeCoercionBindings bindings = {})
        : CastSupport(std::move(bindings.cast)), wider_two_(std::move(bindings.wider_two)), wider_common_(std::move(bindings.wider_common)) {}
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    const InTypeCoercionBindings::FindWiderTypeForTwo wider_two_;
    const InTypeCoercionBindings::FindWiderCommonType wider_common_;
};
class InConversion final : public TypeCoercionRule {
public:
    explicit InConversion(std::shared_ptr<const InTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$InConversion", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("InConversion requires native services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const InTypeCoercion> helper_;
};
} // namespace cspark::catalyst
