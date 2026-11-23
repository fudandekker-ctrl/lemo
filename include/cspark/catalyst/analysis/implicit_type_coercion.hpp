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
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
namespace cspark::catalyst {
// Source ImplicitTypeCoercion control flow; native services own target choice,
// cast legality and default concrete types. Missing capability is not None.
class ImplicitTypeCoercion final : public CastSupport {
public:
    using FindTightestCommonType = std::function<std::optional<AnnotatedType>(const AnnotatedType &, const AnnotatedType &)>;
    using ImplicitCast = std::function<std::optional<Expression::Ptr>(const Expression::Ptr &, const NativeInputType &)>;
    using DefaultConcreteType = std::function<AnnotatedType(const NativeInputType &)>;
    struct NativeBindings {
        FindTightestCommonType common;
        ImplicitCast implicit;
        DefaultConcreteType concrete;
        CastFactory cast;
    };
    explicit ImplicitTypeCoercion(NativeBindings bindings)
        : ImplicitTypeCoercion(std::move(bindings.common), std::move(bindings.implicit),
              std::move(bindings.concrete), std::move(bindings.cast)) {}
    ImplicitTypeCoercion(FindTightestCommonType common = {}, ImplicitCast implicit = {},
        DefaultConcreteType concrete = {}, CastFactory factory = {})
        : CastSupport(std::move(factory)), common_(std::move(common)), implicit_(std::move(implicit)), concrete_(std::move(concrete)) {}
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    const FindTightestCommonType common_;
    const ImplicitCast implicit_;
    const DefaultConcreteType concrete_;
};
class ImplicitTypeCasts final : public TypeCoercionRule {
public:
    explicit ImplicitTypeCasts(std::shared_ptr<const ImplicitTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ImplicitTypeCasts", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("ImplicitTypeCasts requires native coercion services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const ImplicitTypeCoercion> helper_;
};
} // namespace cspark::catalyst
