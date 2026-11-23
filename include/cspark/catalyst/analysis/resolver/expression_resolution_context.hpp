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
namespace cspark::catalyst {
class ExpressionResolutionContext {
public:
    ExpressionResolutionContext(bool has_aggregate_expressions_in_a_subtree = false,
                                bool has_attribute_in_a_subtree = false,
                                bool has_lateral_column_alias = false)
        : has_aggregate_expressions_in_a_subtree(has_aggregate_expressions_in_a_subtree),
          has_attribute_in_a_subtree(has_attribute_in_a_subtree),
          has_lateral_column_alias(has_lateral_column_alias) {}

    void merge(const ExpressionResolutionContext &other) {
        has_aggregate_expressions_in_a_subtree |= other.has_aggregate_expressions_in_a_subtree;
        has_attribute_in_a_subtree |= other.has_attribute_in_a_subtree;
        has_lateral_column_alias |= other.has_lateral_column_alias;
    }

    bool has_aggregate_expressions_in_a_subtree;
    bool has_attribute_in_a_subtree;
    bool has_lateral_column_alias;
};
} // namespace cspark::catalyst
