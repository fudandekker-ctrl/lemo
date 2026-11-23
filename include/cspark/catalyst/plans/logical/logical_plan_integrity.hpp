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
#include "cspark/catalyst/expressions/expr_utils.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class LogicalPlanIntegrity {
public:
    static bool can_get_output_attrs(const LogicalPlan &);
    static std::optional<std::string> has_unique_expr_ids_for_output(const LogicalPlan::Ptr &);
    static std::optional<std::string> check_if_same_expr_id_not_reused(const LogicalPlan::Ptr &);
    static std::optional<std::string> validate_expr_id_uniqueness(const LogicalPlan::Ptr &);
    static std::optional<std::string> validate_no_dangling_references(const LogicalPlan::Ptr &);
    static std::optional<std::string> validate_aggregate_expressions(const LogicalPlan::Ptr &, const ExprUtils::GroupingTypeCheck & = {});
    static std::optional<std::string> validate_optimized_plan(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &, bool lightweight, const ExprUtils::GroupingTypeCheck & = {});
    static std::optional<std::string> validate_schema_output(const LogicalPlan &, const LogicalPlan &);
};
} // namespace cspark::catalyst
