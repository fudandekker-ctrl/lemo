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
#include "cspark/catalyst/analysis/resolver/plan_logger.hpp"
#include <sstream>
namespace cspark::catalyst {
namespace {
std::string side_by_side(const std::string &before, const std::string &after) {
    std::vector<std::string> left, right;
    auto split = [](const std::string &text, std::vector<std::string> &out) {
        std::istringstream input(text);
        std::string line;
        while (std::getline(input, line)) out.push_back(line);
    };
    split(before, left); split(after, right);
    size_t width = 0;
    for (const auto &line : left) width = std::max(width, line.size());
    std::string result;
    for (size_t i = 0; i < std::max(left.size(), right.size()); ++i) {
        const auto a = i < left.size() ? left[i] : "";
        const auto b = i < right.size() ? right[i] : "";
        result += (a == b ? " " : "!") + a + std::string(width - a.size() + 3, ' ') + b + '\n';
    }
    return result;
}
}
void PlanLogger::log(PlanChangeLogLevel level, const std::function<std::string()> &message) const {
    if (settings().sink && (!settings().enabled || settings().enabled(level))) settings().sink(level, message());
}
void PlanLogger::log_plan_resolution_event(const LogicalPlan::Ptr &plan, const std::string &event) const {
    log(settings().plan_level, [&] { return "=== Plan resolution: " + event + " ===\n" + plan->tree_string(); });
}
void PlanLogger::log_plan_resolution(const LogicalPlan::Ptr &before, const LogicalPlan::Ptr &after) const {
    log(settings().plan_level, [&] { return "=== Unresolved plan -> Resolved plan ===\n" + side_by_side(before->tree_string(), after->tree_string()); });
}
void PlanLogger::log_expression_tree_resolution_event(const Expression::Ptr &expression, const std::string &event) const {
    log(settings().expression_level, [&] { return "=== Expression tree resolution: " + event + " ===\n" + expression->tree_string(); });
}
void PlanLogger::log_expression_tree_resolution(const Expression::Ptr &before, const Expression::Ptr &after) const {
    log(settings().expression_level, [&] { return "=== Unresolved expression tree -> Resolved expression tree ===\n" + side_by_side(before->tree_string(), after->tree_string()); });
}
} // namespace cspark::catalyst
