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
#include "cspark/catalyst/optimizer/check_cartesian_products.hpp"
#include "cspark/catalyst/expressions/literal.hpp"

namespace cspark::catalyst {
namespace {
std::string trim_plan(std::string text) {
    const auto first = text.find_first_not_of(" \t\n\r\f\v");
    if (first == std::string::npos) return {};
    const auto last = text.find_last_not_of(" \t\n\r\f\v");
    return text.substr(first, last - first + 1);
}
}
CartesianProductError::CartesianProductError(const Join &join)
    : std::runtime_error("Detected implicit cartesian product for " + join.join_type()->sql() +
          " join: Join condition is missing or trivial."),
      parameters{{"joinType", join.join_type()->sql()},
                 {"leftPlan", trim_plan(join.left()->tree_string())},
                 {"rightPlan", trim_plan(join.right()->tree_string())}} {}
bool CheckCartesianProducts::is_cartesian_product(const Join &join) {
    const auto conditions = join.condition() ? split_conjunctive_predicates(*join.condition()) : Expression::Children{};
    if (conditions.size() == 1) {
        const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = conditions.front(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (literal && literal->data_type() == duckdb::LogicalType::BOOLEAN &&
            (literal->value().IsNull() || !literal->value().GetValue<bool>())) return false;
    }
    for (const auto &condition : conditions) {
        const auto refs = condition->references();
        bool left = false;
        for (const auto &reference : refs.iterator()) {
            if (join.left()->output_set().contains(*reference)) { left = true; break; }
        }
        if (!left) continue;
        for (const auto &reference : refs.iterator()) {
            if (join.right()->output_set().contains(*reference)) return false;
        }
    }
    return true;
}
LogicalPlan::Ptr CheckCartesianProducts::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null cartesian-product check plan");
    if (cross_join_enabled_value()) return plan;
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::INNER_LIKE_JOIN) || bits.contains_pattern(TreePattern::OUTER_JOIN);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        const auto *join = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!join) return {};
        const auto &type = *join->join_type();
        const bool required = dynamic_cast<const Inner *>(&type) || dynamic_cast<const LeftOuter *>(&type) ||
            dynamic_cast<const RightOuter *>(&type) || dynamic_cast<const FullOuter *>(&type);
        if (required && is_cartesian_product(*join)) throw CartesianProductError(*join);
        return {};
    });
}
} // namespace cspark::catalyst
