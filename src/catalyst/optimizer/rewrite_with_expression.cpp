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
#include "cspark/catalyst/optimizer/rewrite_with_expression.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/plan_helper.hpp"
#include "cspark/catalyst/expressions/conditional_expression.hpp"
#include <unordered_map>
namespace cspark::catalyst {
namespace {
bool contains_with(const Expression::Ptr &e) {
    return e->tree_pattern_bits().contains_pattern(TreePattern::WITH_EXPRESSION);
}
bool expressions_contain_with(const LogicalPlan::Ptr &p) {
    const auto expressions = p->expressions().to_vector();
    return std::any_of(expressions.begin(), expressions.end(), contains_with);
}
}
LogicalPlan::Ptr RewriteWithExpression::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RewriteWithExpression plan");
    return plan->transform_up_with_subqueries_and_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::WITH_EXPRESSION);
    }, unknown_rule_id, [&](const Ptr &p) -> std::optional<Ptr> {
        if (!expressions_contain_with(p)) return {};
        if (const auto aggregation = PhysicalAggregation::unapply(p)) {
            Aggregate::AggregateList aggregate_outputs(aggregation->grouping_expressions.begin(), aggregation->grouping_expressions.end());
            std::vector<ExprId> aggregate_ids;
            for (const auto &e : aggregation->aggregate_expressions) {
                auto alias = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e, "_aggregateexpression", e->result_id()); }();
                aggregate_ids.push_back(alias->expr_id());
                aggregate_outputs.push_back(std::move(alias));
            }
            Project::ProjectList results;
            for (const auto &e : aggregation->result_expressions) {
                const auto rewritten = e->transform([&](const Expression::Ptr &part) -> std::optional<Expression::Ptr> {
                    const auto attribute = CurrentAccess::get().cast<const AttributeReference>(part);
                    if (attribute && std::find(aggregate_ids.begin(), aggregate_ids.end(), attribute->expr_id()) != aggregate_ids.end())
                        return attribute->with_name("_aggregateexpression");
                    return {};
                });
                auto named = CurrentAccess::get().cast<const NamedExpression>(rewritten);
                if (!named) throw std::logic_error("With aggregate result lost output identity");
                results.push_back(std::move(named));
            }
            Expression::Children groups(aggregation->grouping_expressions.begin(), aggregation->grouping_expressions.end());
            auto aggregate = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, std::move(groups), std::move(aggregate_outputs), aggregation->child); }();
            return apply_internal([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(results), apply_internal(aggregate)); }());
        }
        return apply_internal(p);
    });
}
LogicalPlan::Ptr RewriteWithExpression::apply_internal(const Ptr &plan) const {
    std::unordered_map<CommonExpressionId, size_t, IdHash> counts;
    for (const auto &e : plan->expressions()) e->foreach([&](const Expression::Ptr &part) {
        if (const auto *ref = dynamic_cast<const CommonExpressionRef *>([&] { const auto planning_checked_borrow = part; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) ++counts[ref->id()];
    });
    IdSet repeated;
    for (const auto &count : counts) if (count.second > 1) repeated.insert(count.first);
    const auto inputs = plan->children().to_vector();
    CommonExpressions common(inputs.size());
    auto rewritten = plan->map_expressions([&](const Expression::Ptr &e) { return rewrite(e, inputs, common, repeated); });
    LogicalPlan::Children children;
    for (size_t i = 0; i < inputs.size(); ++i) {
        if (common[i].empty()) children.push_back(inputs[i]);
        else {
            const auto output = inputs[i]->output(); Project::ProjectList projection(output.begin(), output.end());
            for (const auto &entry : common[i]) projection.push_back(entry.first);
            children.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projection), inputs[i]); }());
        }
    }
    rewritten = rewritten->with_new_children(std::move(children));
    const auto old_output = plan->output(), new_output = rewritten->output();
    if (old_output.size() > new_output.size()) throw std::logic_error("With rewrite removed operator output");
    if (old_output.size() < new_output.size()) {
        if (!plan->output_set().subset_of(rewritten->output_set())) throw std::logic_error("With rewrite changed operator output identities");
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(old_output.begin(), old_output.end()), rewritten); }();
    }
    return rewritten;
}
Expression::Ptr RewriteWithExpression::rewrite(const Expression::Ptr &e, const LogicalPlan::Children &inputs,
    CommonExpressions &common, const IdSet &repeated, bool nested) const {
    if (!contains_with(e)) return e;
    if (const auto with = CurrentAccess::get().cast<const With>(e); with && !nested) {
        const auto child = rewrite(with->child(), inputs, common, repeated, true);
        std::unordered_map<CommonExpressionId, Expression::Ptr, IdHash> replacements;
        size_t index = 0;
        for (const auto &definition : with->defs()) {
            const auto rewritten = CurrentAccess::get().cast<const CommonExpressionDef>(rewrite(definition, inputs, common, repeated, true));
            if (!rewritten) throw std::logic_error("With rewrite lost common definition");
            const auto &id = rewritten->id(); const auto value = rewritten->child();
            if (id.canonicalized) throw std::logic_error("Cannot rewrite canonicalized Common expression definitions");
            if (CollapseProject::is_cheap(value) || !repeated.count(id)) replacements.insert_or_assign(id, value);
            else {
                size_t side = 0;
                while (side < inputs.size() && !value->references().subset_of(inputs[side]->output_set())) ++side;
                if (side == inputs.size()) {
                    // The pinned source marks repeated nondeterministic
                    // cross-input inlining as a known bug. Reject this unported
                    // domain until a native once-evaluation lowering exists.
                    if (!value->deterministic()) throw std::invalid_argument("repeated nondeterministic With cannot be inlined across input plans");
                    replacements.insert_or_assign(id, value);
                } else {
                    auto &entries = common[side];
                    const auto existing = std::find_if(entries.begin(), entries.end(), [&](const auto &entry) { return entry.second == id.id; });
                    if (existing != entries.end()) {
                        if (options_value().testing && !existing->first->child()->semantic_equals(*value))
                            throw std::logic_error("reused common expression id has different definition");
                        replacements.insert_or_assign(id, existing->first->to_attribute());
                    } else {
                        const auto name = "_common_expr_" + std::to_string(options_value().use_common_expr_id_for_alias ? id.id : static_cast<int64_t>(index));
                        auto alias = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, value, name); }();
                        auto projection = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList{alias}, inputs[side]); }();
                        if (!PlanHelper::special_expressions_in_unsupported_operator(*projection).empty()) {
                            if (!value->deterministic()) throw std::invalid_argument("repeated nondeterministic With cannot be inlined in unsupported Project");
                            replacements.insert_or_assign(id, value);
                        } else {
                            entries.emplace_back(alias, id.id);
                            replacements.insert_or_assign(id, alias->to_attribute());
                        }
                    }
                }
            }
            ++index;
        }
        return child->transform_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::COMMON_EXPR_REF);
        }, unknown_rule_id, [&](const Expression::Ptr &part) -> std::optional<Expression::Ptr> {
            const auto *ref = dynamic_cast<const CommonExpressionRef *>([&] { const auto planning_checked_borrow = part; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if (!ref) return {};
            const auto found = replacements.find(ref->id());
            if (found == replacements.end()) return {};
            if (ref->id().canonicalized) throw std::logic_error("Cannot rewrite canonicalized Common expression references");
            return found->second;
        });
    }
    if (const auto conditional = CurrentAccess::get().cast<const ConditionalExpression>(e)) {
        Expression::Children always;
        for (const auto &input : conditional->always_evaluated_inputs()) always.push_back(rewrite(input, inputs, common, repeated, nested));
        auto rewritten = conditional->with_new_always_evaluated_inputs(std::move(always));
        return rewritten->transform_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::WITH_EXPRESSION);
        }, unknown_rule_id, [&](const Expression::Ptr &part) -> std::optional<Expression::Ptr> {
            const auto *with = dynamic_cast<const With *>([&] { const auto planning_checked_borrow = part; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if (!with) return {};
            std::unordered_map<CommonExpressionId, Expression::Ptr, IdHash> replacements;
            for (const auto &definition : with->defs()) replacements.insert_or_assign(definition->id(), definition->child());
            // Count actual substitutions in this With, including dependencies
            // between definitions. Whole-operator counts conflate separate
            // With scopes in mutually exclusive branches.
            std::unordered_map<CommonExpressionId, size_t, IdHash> counts;
            IdSet expanding;
            std::function<void(const Expression::Ptr &)> count;
            count = [&](const Expression::Ptr &value) {
                if (const auto *ref = dynamic_cast<const CommonExpressionRef *>([&] { const auto planning_checked_borrow = value; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                    const auto found = replacements.find(ref->id());
                    if (found != replacements.end()) {
                        if (expanding.count(ref->id())) throw std::invalid_argument("cyclic conditional common expression definitions");
                        if (counts[ref->id()] >= 2) return;
                        ++counts[ref->id()];
                        expanding.insert(ref->id());
                        count(found->second);
                        expanding.erase(ref->id());
                        return;
                    }
                }
                for (const auto &child : value->children()) count(child);
            };
            count(with->child());
            for (const auto &entry : replacements) {
                if (!entry.second->deterministic() && counts[entry.first] > 1)
                    throw std::invalid_argument("repeated nondeterministic conditional With requires native branch-local once evaluation");
            }
            return with->child()->transform_with_pruning([](const TreePatternBits &bits) {
                return bits.contains_pattern(TreePattern::COMMON_EXPR_REF);
            }, unknown_rule_id, [&](const Expression::Ptr &value) -> std::optional<Expression::Ptr> {
                const auto *ref = dynamic_cast<const CommonExpressionRef *>([&] { const auto planning_checked_borrow = value; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                if (ref) {
                    const auto found = replacements.find(ref->id());
                    if (found != replacements.end()) return found->second;
                }
                return {};
            });
        });
    }
    return e->map_children([&](const Expression::Ptr &child) { return rewrite(child, inputs, common, repeated, nested); });
}
} // namespace cspark::catalyst
