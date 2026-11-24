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
#include "cspark/catalyst/expressions/default_literal_factory.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"

namespace cspark::catalyst {
class Literal;
class AggregateExpression;
struct PhysicalWindow {
    struct Result {
        WindowFunctionType window_function_type;
        Window::WindowExpressions window_expressions;
        Expression::Children partition_spec;
        SortOrder::Ordering order_spec;
        LogicalPlan::Ptr child;
    };
    static std::optional<Result> unapply(const LogicalPlan::Ptr &);
};
struct PhysicalAggregation {
    struct Result {
        std::vector<PlanningBorrow<const NamedExpression>> grouping_expressions;
        std::vector<PlanningBorrow<const AggregateExpression>> aggregate_expressions;
        std::vector<PlanningBorrow<const NamedExpression>> result_expressions;
        LogicalPlan::Ptr child;
    };
    static std::optional<Result> unapply(const LogicalPlan::Ptr &);
};
// Fixed patterns.scala extractors. These inspect the tree; they do not reorder
// joins, push filters, select implementations, or insert execution boundaries.
struct NodeWithOnlyDeterministicProjectAndFilter {
    static LogicalPlan::Ptr unapply(const LogicalPlan::Ptr &);
};
struct ExtractEquiJoinKeys : PredicateHelper {
    // Adapter for source Literal.default(dataType). The expression supplies
    // native type + recursive annotations; it is not a value-evaluation hook.
    // The provider must implement one stable type-defined default, as source
    // Literal.default does; it must not choose defaults by key side or value.
    using DefaultLiteralFactory = catalyst::DefaultLiteralFactory;
    struct Result {
        JoinType::Ptr join_type;
        Expression::Children left_keys, right_keys;
        std::optional<Expression::Ptr> other_condition, condition_on_join_keys;
        LogicalPlan::Ptr left, right;
        JoinHint hint;
    };
    static std::optional<Result> unapply(const Join &, const DefaultLiteralFactory &);
};
struct ExtractSingleColumnNullAwareAntiJoin : PredicateHelper {
    using Result = std::pair<Expression::Children, Expression::Children>;
    static std::optional<Result> unapply(const Join &, bool optimize_null_aware_anti_join = true);
};
struct ExtractFiltersAndInnerJoins : PredicateHelper {
    using Input = std::pair<LogicalPlan::Ptr, PlanningBorrow<const InnerLike>>;
    struct Result {
        std::vector<Input> inputs;
        Expression::Children conditions;
    };
    static Result flatten_join(const LogicalPlan::Ptr &,
        PlanningBorrow<const InnerLike> parent_join_type = CurrentAccess::get().cast<const InnerLike>(JoinType::parse("inner")));
    static std::optional<Result> unapply(const LogicalPlan::Ptr &);
};
} // namespace cspark::catalyst
