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

namespace native_read_detail {
struct LambdaReadScope;
struct SubqueryReadScope {
    catalyst::LogicalPlan::Attributes outer;
    std::function<void(const catalyst::LogicalPlan::Ptr &)> visit;
    bool after_optimization = false;
};

// The callers own plan traversal and the set of visible attributes. Only the
// optimizer can admit expressions introduced by relational rewrites.
class ReadChecks {
public:
    enum class Stage { Analysis, Optimization };
    constexpr explicit ReadChecks(Stage stage) : stage_(stage) {}

    void check_union(const catalyst::Union &) const;
    void check_coalesce(const catalyst::Repartition &) const;
    void check_composition_consumer(const catalyst::LogicalPlan::Ptr &) const;
    void check_attribute(const catalyst::AttributeReference &, const catalyst::LogicalPlan::Attributes &) const;
    void check_expression(const catalyst::Expression::Ptr &, const catalyst::LogicalPlan::Attributes &,
        const CatalystExpressionCompiler &, duckdb::Connection &, bool aggregate_scope = false,
        bool limit_bound_scope = false, bool column_offset_scope = false, SubqueryReadScope *subqueries = nullptr,
        const LambdaReadScope *lambda_scope = nullptr,
        const std::vector<catalyst::Expression::Ptr> *nonnull_scope = nullptr) const;

private:
    void unsupported(const std::string &, const char *file = __builtin_FILE(),
        int line = __builtin_LINE()) const;
    Stage stage_;
};

bool contains_planning_subquery(const catalyst::Expression::Ptr &);
} // namespace native_read_detail
} // namespace lemo
