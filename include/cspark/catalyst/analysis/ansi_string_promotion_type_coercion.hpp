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
#include "cspark/catalyst/expressions/binary_operator.hpp"
namespace cspark::catalyst {
struct AnsiStringPromotionTypeCoercionBindings {
    using WiderType = std::function<std::optional<AnnotatedType>(const AnnotatedType &, const AnnotatedType &)>;
    using BinaryType = std::function<std::optional<AnnotatedType>(const std::shared_ptr<const BinaryOperator> &)>;
    WiderType wider_type;
    BinaryType binary_type;
    CastSupport::CastFactory cast;
};
class AnsiStringPromotionTypeCoercion final : public CastSupport {
public:
    explicit AnsiStringPromotionTypeCoercion(AnsiStringPromotionTypeCoercionBindings bindings = {})
        : CastSupport(std::move(bindings.cast)), wider_(std::move(bindings.wider_type)), binary_(std::move(bindings.binary_type)) {}
    std::optional<AnnotatedType> find_wider_type_for_string(const AnnotatedType &, const AnnotatedType &) const;
    std::optional<AnnotatedType> find_wider_type_for_string(const std::shared_ptr<const BinaryOperator> &) const;
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    const AnsiStringPromotionTypeCoercionBindings::WiderType wider_;
    const AnsiStringPromotionTypeCoercionBindings::BinaryType binary_;
};
class AnsiPromoteStrings final : public TypeCoercionRule {
public:
    explicit AnsiPromoteStrings(std::shared_ptr<const AnsiStringPromotionTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$PromoteStrings", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("AnsiPromoteStrings requires native services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const AnsiStringPromotionTypeCoercion> helper_;
};
} // namespace cspark::catalyst
