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
#include "cspark/catalyst/optimizer/pull_out_grouping_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <unordered_map>
namespace cspark::catalyst {
namespace {
// Scala LinkedHashMap keyed by canonicalized structural equality. The vector
// retains first-insertion order; map lookup does not impose determinism rules.
struct CanonicalHash { size_t operator()(const Expression::Ptr &e) const { return e->hash_code(); } };
struct CanonicalEqual {
    bool operator()(const Expression::Ptr &a, const Expression::Ptr &b) const { return a->fast_equals(*b); }
};
}
LogicalPlan::Ptr PullOutGroupingExpressions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PullOutGroupingExpressions plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::AGGREGATE); },
        unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
            const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
            if (!aggregate || !aggregate->resolved()) return {};
            std::unordered_map<Expression::Ptr, PlanningBorrow<const Alias>, CanonicalHash, CanonicalEqual> aliases;
            Project::ProjectList ordered_aliases;
            Expression::Children groups;
            for (const auto &e : aggregate->grouping_expressions()) {
                if (!e->foldable() && !e->children().empty()) {
                    const auto canonical = e->canonicalized();
                    auto found = aliases.find(canonical);
                    if (found == aliases.end()) {
                        const auto alias = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e, "_groupingexpression"); }();
                        found = aliases.emplace(canonical, alias).first;
                        ordered_aliases.push_back(alias);
                    }
                    groups.push_back(found->second->to_attribute());
                } else groups.push_back(e);
            }
            if (aliases.empty()) return node;
            std::function<Expression::Ptr(const Expression::Ptr &)> replace;
            replace = [&](const Expression::Ptr &e) -> Expression::Ptr {
                if (CurrentAccess::get().cast<const AggregateExpression>(e) || e->foldable()) return e;
                const auto found = aliases.find(e->canonicalized());
                if (found != aliases.end()) return found->second->to_attribute();
                return e->map_children(replace);
            };
            Aggregate::AggregateList outputs;
            for (const auto &e : aggregate->aggregate_expressions()) {
                auto rewritten = CurrentAccess::get().cast<const NamedExpression>(replace(e));
                if (!rewritten) throw CatalystInternalError("Grouping extraction lost NamedExpression output", e->origin());
                outputs.push_back(std::move(rewritten));
            }
            const auto child_output = aggregate->child()->output();
            Project::ProjectList projection(child_output.begin(), child_output.end());
            projection.insert(projection.end(), ordered_aliases.begin(), ordered_aliases.end());
            const auto child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projection), aggregate->child()); }();
            // Source three-argument construction resets the Aggregate hint.
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, std::move(groups), std::move(outputs), child); }();
        });
}
} // namespace cspark::catalyst
