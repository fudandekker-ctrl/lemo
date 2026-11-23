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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/attribute_map.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
namespace cspark::catalyst {
// Query-owned native binding; no evaluator or connection is stored in the LP.
using CorrelationComparisonBinder = std::function<std::shared_ptr<const BinaryComparison>(std::shared_ptr<const BinaryComparison>)>;
struct DomainJoinRewriteOptions {
    bool decorrelate_set_ops_enabled = true;
    CorrelationComparisonBinder bind_comparison;
};
struct DecorrelateInnerQueryServices {
    DomainJoinRewriteOptions domain;
    bool decorrelate_join_predicate_enabled = true;
    bool decorrelate_union_or_set_op_under_limit_enabled = true;
    // DuckDB owns generated window/arithmetic and empty-input aggregate values.
    std::function<std::shared_ptr<const WindowExpression>(Expression::Children, SortOrder::Ordering)> row_number;
    std::function<Expression::Ptr(Expression::Ptr, Expression::Ptr)> add_offset_limit;
    std::function<AttributeMap<Expression::Ptr>(const Aggregate &)> eval_aggregate_on_zero_tuples;
};
// Source object mechanisms; services bind computation, never plan globally.
class DecorrelateInnerQuery {
public:
    static std::pair<LogicalPlan::Ptr, Expression::Children> apply(const LogicalPlan::Ptr &inner_plan,
        const LogicalPlan::Ptr &outer_plan, const DecorrelateInnerQueryServices &, bool handle_count_bug = false);
    static bool can_pull_up_over_agg(const Expression::Ptr &);
    static std::pair<LogicalPlan::Ptr, Expression::Children> deduplicate(
        const LogicalPlan::Ptr &, const Expression::Children &, const AttributeSet &outer_output);
    static Expression::Children push_domain_conditions_through_set_operation(
        const Expression::Children &, const LogicalPlan::Ptr &set_operation, const LogicalPlan::Ptr &child,
        const CorrelationComparisonBinder &);
    static Expression::Children push_domain_conditions_through_semi_anti_join(
        const Expression::Children &, const Join &, const DomainJoinRewriteOptions &);
    static LogicalPlan::Ptr rewrite_domain_joins(const LogicalPlan::Ptr &outer_plan,
        const LogicalPlan::Ptr &inner_plan, const Expression::Children &, const DomainJoinRewriteOptions &);
};
} // namespace cspark::catalyst
