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

#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/main/connection.hpp>
#include <functional>
#include <vector>

namespace lemo {
class CatalystExpressionCompiler;
class NativeQueryTable;
namespace catalyst {
class DataSourceRelation;
class WindowExpression;
class NativeAggregateFunction;
}

namespace native_read_detail {
struct LambdaReadScope;
struct SubqueryReadScope {
    catalyst::LogicalPlan::Attributes outer;
    std::function<void(const catalyst::LogicalPlan::Ptr &)> visit;
    bool after_optimization = false;
};

// Callers schedule child visits and handle stage-specific rewrites. These
// checks share input and expression contracts while preserving stage diagnostics.
class ReadChecks {
public:
    enum class Stage { Analysis, Optimization };
    constexpr explicit ReadChecks(Stage stage, std::string *summary = nullptr) : stage_(stage), summary_(summary) {}

    execution::PlanningBorrow<const NativeQueryTable> check_source(
        const execution::PlanningBorrow<const catalyst::DataSourceRelation> &) const;
    // LocalRelation, Range and OneRowRelation declare slots without reading child expressions.
    bool check_local_leaf(const catalyst::LogicalPlan::Ptr &) const;
    void check_sample(const catalyst::Sample &) const;
    void check_lateral(const catalyst::LateralJoin &, duckdb::Connection &, SubqueryReadScope &) const;
    void check_expand_projections(const catalyst::Expand &, duckdb::Connection &) const;
    void check_aggregate(const catalyst::Aggregate &, const catalyst::LogicalPlan::Attributes &,
        const CatalystExpressionCompiler &, duckdb::Connection &) const;
    void describe_statistic(const catalyst::NativeAggregateFunction &) const;
    void check_window_group_limit(const catalyst::WindowGroupLimit &, duckdb::Connection &) const;
    execution::PlanningBorrow<const catalyst::WindowGroupLimit> check_window_candidate(
        const catalyst::Window &, duckdb::Connection &) const;
    void check_window_keys(const catalyst::Window &, const catalyst::LogicalPlan::Attributes &,
        const CatalystExpressionCompiler &, duckdb::Connection &) const;
    execution::PlanningBorrow<const catalyst::WindowExpression> check_window_spec(
        const catalyst::Window &, const catalyst::LogicalPlan::Named &) const;

    void reject_non_read_nodes(const catalyst::LogicalPlan::Ptr &) const;
    void check_operator(const catalyst::LogicalPlan::Ptr &) const;
    // One post-order handoff within a single read validation, never a plan cache.
    struct JoinOutput {
        catalyst::LogicalPlan::Ptr node;
        catalyst::LogicalPlan::Attributes columns;
    };
    catalyst::LogicalPlan::Attributes visible_inputs(const catalyst::LogicalPlan::Ptr &, JoinOutput &) const;
    void check_operator_expression(const catalyst::LogicalPlan::Ptr &, const catalyst::Expression::Ptr &,
        const catalyst::LogicalPlan::Attributes &, const CatalystExpressionCompiler &, duckdb::Connection &,
        SubqueryReadScope &) const;
    void check_union(const catalyst::Union &) const;
    void check_coalesce(const catalyst::Repartition &) const;
    void check_composition_consumer(const catalyst::LogicalPlan::Ptr &) const;
    void check_attribute(const catalyst::AttributeReference &, const catalyst::LogicalPlan::Attributes &) const;
    void check_expression(const catalyst::Expression::Ptr &, const catalyst::LogicalPlan::Attributes &,
        const CatalystExpressionCompiler &, duckdb::Connection &, bool aggregate_scope = false,
        bool limit_bound_scope = false, bool column_offset_scope = false, SubqueryReadScope *subqueries = nullptr,
        const LambdaReadScope *lambda_scope = nullptr,
        const std::vector<catalyst::Expression::Ptr> *nonnull_scope = nullptr,
        duckdb::unique_ptr<duckdb::Expression> *compiled_root = nullptr) const;

private:
    void unsupported(const std::string &, const char *file = __builtin_FILE(),
        int line = __builtin_LINE()) const;
    Stage stage_;
    std::string *summary_;
};

bool contains_planning_subquery(const catalyst::Expression::Ptr &);
} // namespace native_read_detail
} // namespace lemo
