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
#include "cspark/catalyst/analysis/type_coercion_rule.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
namespace cspark::catalyst {
class StackTypeCoercion final {
public:
    using Binder = std::function<std::shared_ptr<const Stack>(const std::shared_ptr<const Stack> &)>;
    explicit StackTypeCoercion(Binder binder = {}) : binder_(std::move(binder)) {}
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    const Binder binder_;
};
class StackCoercion final : public TypeCoercionRule {
public:
    explicit StackCoercion(std::shared_ptr<const StackTypeCoercion> helper, bool testing_rules = false)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StackCoercion", testing_rules), helper_(std::move(helper)) {
        if (!helper_) throw std::invalid_argument("StackCoercion requires native services");
    }
    Expression::Rule transform() const override;
private:
    const std::shared_ptr<const StackTypeCoercion> helper_;
};
} // namespace cspark::catalyst
