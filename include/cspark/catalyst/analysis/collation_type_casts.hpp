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

namespace cspark::catalyst {
class CollationTypeCasts final : public TypeCoercionRule {
public:
    using NativeCoercion = std::function<Expression::Ptr(const Expression::Ptr &)>;
    explicit CollationTypeCasts(NativeCoercion native_coercion)
        : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.CollationTypeCasts"),
          native_coercion_(std::move(native_coercion)) {
        if (!native_coercion_) throw std::invalid_argument("missing native collation coercion");
    }
    Expression::Rule transform() const override {
        return [coercion = native_coercion_](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            if (!expression->children_resolved()) return expression;
            auto result = coercion(expression);
            if (!result) throw std::logic_error("native collation coercion returned null");
            return result;
        };
    }
private:
    const NativeCoercion native_coercion_;
};
} // namespace cspark::catalyst
