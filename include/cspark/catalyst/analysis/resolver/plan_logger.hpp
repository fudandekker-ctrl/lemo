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
#include "cspark/catalyst/rules/rule_executor.hpp"
namespace cspark::catalyst {
struct PlanLoggerSettings {
    PlanChangeLogLevel plan_level = PlanChangeLogLevel::Trace;
    PlanChangeLogLevel expression_level = PlanChangeLogLevel::Trace;
    std::function<bool(PlanChangeLogLevel)> enabled;
    std::function<void(PlanChangeLogLevel, const std::string &)> sink;
};
class PlanLogger {
public:
    explicit PlanLogger(PlanLoggerSettings settings = {}) : settings_(std::move(settings)) {}
    void log_plan_resolution_event(const LogicalPlan::Ptr &, const std::string &) const;
    void log_plan_resolution(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &) const;
    void log_expression_tree_resolution_event(const Expression::Ptr &, const std::string &) const;
    void log_expression_tree_resolution(const Expression::Ptr &, const Expression::Ptr &) const;
private:
    void log(PlanChangeLogLevel, const std::function<std::string()> &) const;
    const PlanLoggerSettings settings_;
};
} // namespace cspark::catalyst
