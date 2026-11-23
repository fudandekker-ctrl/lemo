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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
struct SubqueryValidationSettings {
    bool scalar_subquery_use_single_join = true;
    bool legacy_scalar_group_by_non_equality = false;
    bool allow_group_by_column_equal_to_constant = true;
    bool decorrelate_inner_query_enabled = true;
    bool decorrelate_inner_query_enabled_for_exists_in = true;
    bool decorrelate_set_ops_enabled = true;
    bool decorrelate_limit_enabled = true;
    bool decorrelate_offset_enabled = true;
    bool optimize_one_row_relation_subquery = true;
    std::function<void(const std::string &)> warning_sink;
};
class ValidateSubqueryExpression {
public:
    explicit ValidateSubqueryExpression(SubqueryValidationSettings settings = {}) : settings_(std::move(settings)) {}
    void apply(const LogicalPlan::Ptr &, const std::shared_ptr<const SubqueryExpression<LogicalPlan>> &) const;
private:
    void check_correlations_in_subquery(const LogicalPlan::Ptr &, bool is_scalar = false, bool is_lateral = false) const;
    const SubqueryValidationSettings settings_;
};
} // namespace cspark::catalyst
