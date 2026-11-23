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
#include "cspark/catalyst/expressions/named_expression.hpp"
namespace cspark::catalyst {
struct ResolvedProjectList {
    ResolvedProjectList(std::vector<std::shared_ptr<const NamedExpression>> expressions,
                        bool has_aggregate_expressions, bool has_attributes,
                        bool has_lateral_column_alias)
        : expressions(std::move(expressions)), has_aggregate_expressions(has_aggregate_expressions),
          has_attributes(has_attributes), has_lateral_column_alias(has_lateral_column_alias) {}

    bool operator==(const ResolvedProjectList &other) const {
        if (has_aggregate_expressions != other.has_aggregate_expressions ||
            has_attributes != other.has_attributes ||
            has_lateral_column_alias != other.has_lateral_column_alias ||
            expressions.size() != other.expressions.size()) return false;
        for (size_t i = 0; i < expressions.size(); ++i) {
            if (!expressions[i]->fast_equals(*other.expressions[i])) return false;
        }
        return true;
    }

    std::vector<std::shared_ptr<const NamedExpression>> expressions;
    bool has_aggregate_expressions;
    bool has_attributes;
    bool has_lateral_column_alias;
};
} // namespace cspark::catalyst
