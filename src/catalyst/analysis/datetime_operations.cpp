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
#include "cspark/catalyst/analysis/datetime_operations.hpp"
namespace cspark::catalyst {
DateTimeOperations::DateTimeOperations(CastSupport::CastFactory factory, bool testing_rules)
    : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.TypeCoercion$DateTimeOperations", testing_rules),
      helper_(std::make_shared<DateTimeOperationsTypeCoercion>(std::move(factory))) {}
Expression::Rule DateTimeOperations::transform() const {
    return [helper = helper_](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
AnsiDateTimeOperations::AnsiDateTimeOperations(CastSupport::CastFactory factory, bool testing_rules)
    : TypeCoercionRule("org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$DateTimeOperations", testing_rules),
      helper_(std::make_shared<AnsiDateTimeOperationsTypeCoercion>(std::move(factory))) {}
Expression::Rule AnsiDateTimeOperations::transform() const {
    return [helper = helper_](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
