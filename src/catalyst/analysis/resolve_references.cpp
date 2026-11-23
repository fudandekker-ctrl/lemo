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
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/common/cancelled.hpp"
#include <unordered_set>
namespace cspark::catalyst {
namespace {
bool same_attributes(const LogicalPlan::Attributes &a, const LogicalPlan::Attributes &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
}
ResolveReferences::ResolveReferences(std::shared_ptr<CatalogManager> catalog, ColumnResolutionSettings settings,
        std::shared_ptr<const CollationRulesRunner> collation, bool run_collation, bool group_by_aliases)
    : Rule("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveReferences"),
      ColumnResolutionHelper(catalog, settings), resolve_references_in_aggregate_(catalog, settings, group_by_aliases),
      resolve_references_in_sort_(std::move(catalog), std::move(settings)),
      collation_(std::move(collation)), run_collation_(run_collation) {
    if (run_collation_ && !collation_) throw std::invalid_argument("ResolveReferences requires native collation rules when enabled");
}
bool ResolveReferences::has_conflicting_attrs(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null conflicting-attribute plan");
    if (plan->children().size() < 2) return false;
    std::unordered_set<ExprId, ExprIdHash> ids;
    for (const auto &child : plan->children()) {
        const auto output = child->output_set();
        for (const auto &attribute : output.iterator())
            if (!ids.insert(attribute->expr_id()).second) return true;
    }
    return false;
}
bool ResolveReferences::contains_star(const Expression::Children &expressions) const {
    for (const auto &e : expressions) if (e->exists([](const Expression::Ptr &x) { return dynamic_cast<const Star *>(x.get()) != nullptr; })) return true;
    return false;
}
std::vector<LogicalPlan::Named> ResolveReferences::expand(const Star &star, const LogicalPlan::Ptr &child) const {
    try { return star.expand(*child, column_resolution_settings().name_comparator); }
    catch (const AnalysisException &) {
        const auto original = std::current_exception();
        const auto outer = AnalysisContext::get()->values().outer_plan;
        if (outer && (dynamic_cast<const Project *>(outer.get()) || dynamic_cast<const Aggregate *>(outer.get()) ||
            dynamic_cast<const CollectMetrics *>(outer.get()))) {
            try {
                auto result = star.expand(*outer->children().at(0), column_resolution_settings().name_comparator);
                for (auto &expression : result) {
                    expression = std::dynamic_pointer_cast<const NamedExpression>(SubExprUtils::wrap_outer_reference(*expression));
                    if (!expression) throw std::logic_error("star outer reference must be named");
                }
                return result;
            } catch (const std::bad_alloc &) { throw; }
              catch (const cspark::Cancelled &) { throw; }
              catch (const std::exception &) { std::rethrow_exception(original); }
        }
        std::rethrow_exception(original);
    }
}
Expression::Ptr ResolveReferences::expand_star_expression(const Expression::Ptr &expression, const LogicalPlan::Ptr &child) const {
    if (!expression || !child) throw std::invalid_argument("null star expansion dependencies");
    return expression->transform_up([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto function = std::dynamic_pointer_cast<const UnresolvedFunction>(e);
            function && contains_star(function->arguments())) {
            bool count = function->name_parts().size() == 1;
            if (count) {
                auto name = function->name_parts()[0];
                for (char &c : name) {
                    if (static_cast<unsigned char>(c) >= 0x80) throw UnsupportedAnalysisPath("ResolveReferences non-ASCII star function name");
                    if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
                }
                count = name == "count";
            }
            Expression::Children args;
            const bool count_star = count && !function->is_distinct() && function->arguments().size() == 1 &&
                dynamic_cast<const ResolvedStar *>(function->arguments()[0].get());
            if (count_star) args.push_back(std::make_shared<Literal>(duckdb::Value::INTEGER(1)));
            else for (const auto &arg : function->arguments()) {
                if (const auto star = dynamic_cast<const Star *>(arg.get())) {
                    const auto expanded = expand(*star, child); args.insert(args.end(), expanded.begin(), expanded.end());
                } else args.push_back(arg);
            }
            return std::make_shared<UnresolvedFunction>(count_star ? std::vector<std::string>{"count"} : function->name_parts(),
                std::move(args), function->is_distinct(), function->filter(), function->ignore_nulls(),
                function->ordering_within_group(), function->is_internal());
        }
        if (contains_star(e->children())) throw UnsupportedAnalysisPath("ResolveReferences star expansion for " + e->node_name());
        return {};
    });
}
std::vector<LogicalPlan::Named> ResolveReferences::build_expanded_project_list(
        const std::vector<LogicalPlan::Named> &list, const LogicalPlan::Ptr &child) const {
    std::vector<LogicalPlan::Named> result;
    for (const auto &e : list) {
        const Star *star = dynamic_cast<const Star *>(e.get());
        if (!star) if (const auto alias = dynamic_cast<const UnresolvedAlias *>(e.get())) star = dynamic_cast<const Star *>(alias->child().get());
        if (star) {
            const auto expanded = expand(*star, child); result.insert(result.end(), expanded.begin(), expanded.end());
        } else {
            const auto expanded = contains_star({e}) ? expand_star_expression(e, child) : e;
            const auto named = std::dynamic_pointer_cast<const NamedExpression>(expanded);
            if (!named) throw std::logic_error("expanded project expression must be named");
            result.push_back(named);
        }
    }
    return result;
}
LogicalPlan::Ptr ResolveReferences::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveReferences plan");
    return do_apply(run_collation_ ? collation_->apply(plan) : plan);
}
LogicalPlan::Ptr ResolveReferences::do_apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveReferences plan");
    return plan->resolve_operators_up([&](const Ptr &node) -> std::optional<Ptr> {
        if (!node->children_resolved() || has_conflicting_attrs(node)) return {};
        if (const auto project = dynamic_cast<const Project *>(node.get())) {
            if (contains_star({project->project_list().begin(), project->project_list().end()})) {
                auto list = build_expanded_project_list(project->project_list(), project->child());
                if (list.size() < project->project_list().size()) throw UnsupportedAnalysisPath("ResolveReferences trailing comma check after star expansion");
                return std::make_shared<Project>(std::move(list), project->child());
            }
        }
        if (const auto filter = dynamic_cast<const Filter *>(node.get()); filter && contains_star({filter->condition()}))
            return std::make_shared<Filter>(expand_star_expression(filter->condition(), filter->child()), filter->child());
        if (const auto aggregate = dynamic_cast<const Aggregate *>(node.get()); aggregate && contains_star({aggregate->aggregate_expressions().begin(), aggregate->aggregate_expressions().end()}))
            throw UnsupportedAnalysisPath("ResolveReferences Aggregate star/ordinal expansion");
        if (const auto metrics = dynamic_cast<const CollectMetrics *>(node.get()); metrics && contains_star({metrics->metrics().begin(), metrics->metrics().end()}))
            return std::make_shared<CollectMetrics>(metrics->name(), build_expanded_project_list(metrics->metrics(), metrics->child()), metrics->child(), metrics->dataframe_id());
        if (const auto generate = dynamic_cast<const Generate *>(node.get()); generate && contains_star(generate->generator()->children()))
            throw UnsupportedAnalysisPath("ResolveReferences invalid star use in generator");
        if (contains_star(node->expressions())) throw UnsupportedAnalysisPath("ResolveReferences specialized star operator " + node->node_name());
        if (const auto union_plan = dynamic_cast<const Union *>(node.get())) {
            LogicalPlan::Children children;
            bool changed = false;
            for (const auto &child : union_plan->children()) {
                std::unordered_set<ExprId, ExprIdHash> ids;
                Project::ProjectList list;
                bool duplicates = false;
                for (const auto &a : child->output()) {
                    if (!ids.insert(a->expr_id()).second) {
                        auto metadata = MetadataBuilder().with_metadata(a->metadata()).put("__is_duplicate", std::monostate{}).build();
                        list.push_back(std::make_shared<Alias>(a, a->name(), ExprId::new_expr_id(), std::vector<std::string>{}, metadata));
                        duplicates = true;
                    } else list.push_back(a);
                }
                changed = changed || duplicates;
                children.push_back(duplicates ? std::make_shared<Project>(std::move(list), child) : child);
            }
            if (changed) return union_plan->with_new_children(std::move(children));
        }
        if (const auto generate = dynamic_cast<const Generate *>(node.get())) {
            if (generate->generator()->resolved()) return {};
            const auto expression = resolve_expression_by_plan_output(generate->generator(), generate->child(), true, true);
            if (expression->fast_equals(*generate->generator())) return {};
            const auto generator = std::dynamic_pointer_cast<const Generator>(expression);
            if (!generator) throw std::logic_error("resolved generator lost Generator identity");
            return std::make_shared<Generate>(generator, generate->unrequired_child_index(), generate->outer(),
                generate->qualifier(), generate->generator_output(), generate->child());
        }
        for (const auto &expression : node->expressions())
            if (expression->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_DESERIALIZER)) return {};
        if (const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(node))
            return resolve_references_in_aggregate_.apply(aggregate);
        if (const auto project = dynamic_cast<const Project *>(node.get())) {
            Expression::Children basic;
            for (const auto &e : project->project_list()) basic.push_back(resolve_expression_by_plan_children(e, node));
            const auto lca = resolve_lateral_column_alias(basic);
            Project::ProjectList result;
            for (const auto &e : lca) {
                auto named = std::dynamic_pointer_cast<const NamedExpression>(resolve_cols_last_resort(e));
                if (!named) throw std::logic_error("resolved Project expression must be named");
                result.push_back(std::move(named));
            }
            return std::make_shared<Project>(std::move(result), project->child());
        }
        if(const auto having=std::dynamic_pointer_cast<const UnresolvedHaving>(node);
                having && dynamic_cast<const Aggregate *>(having->child().get()) && !having->having_condition()->resolved()) {
            return having->map_expressions([&](const Expression::Ptr &e) {
                return resolve_expression_by_plan_children(resolve_col_with_agg(e,having->child()),node,true);
            });
        }
        if (const auto repartition = dynamic_cast<const RepartitionByExpression *>(node.get());
            repartition && (!repartition->resolved() || !repartition->missing_input().empty())) {
            Expression::Children basic;
            for (const auto &e : repartition->partition_expressions()) basic.push_back(resolve_expression_by_plan_children(e, node));
            auto [resolved, child] = resolve_exprs_and_add_missing_attrs(basic, repartition->child());
            for (auto &e : resolved) e = resolve_cols_last_resort(e);
            auto result = std::make_shared<RepartitionByExpression>(std::move(resolved), child, repartition->opt_num_partitions(),
                repartition->opt_advisory_partition_size(), repartition->partition_expression_options());
            if (same_attributes(child->output(), repartition->child()->output())) return result;
            const auto output = repartition->child()->output();
            return std::make_shared<Project>(Project::ProjectList(output.begin(), output.end()), result);
        }
        if (const auto filter = dynamic_cast<const Filter *>(node.get()); filter && (!filter->condition()->resolved() || !filter->missing_input().empty())) {
            const auto basic = resolve_expression_by_plan_children(filter->condition(), node);
            const auto with_agg = resolve_col_with_agg(basic, filter->child());
            auto [resolved, child] = resolve_exprs_and_add_missing_attrs({with_agg}, filter->child());
            const auto condition = resolve_cols_last_resort(resolved.at(0));
            if (same_attributes(child->output(), filter->child()->output())) return std::make_shared<Filter>(condition, filter->child());
            auto result = std::make_shared<Filter>(condition, child);
            const auto output = filter->child()->output();
            return std::make_shared<Project>(Project::ProjectList(output.begin(), output.end()), result);
        }
        if (const auto sort = std::dynamic_pointer_cast<const Sort>(node); sort && (!sort->resolved() || !sort->missing_input().empty()))
            return resolve_references_in_sort_.apply(sort);
        return node->map_expressions([&](const Expression::Ptr &e) { return resolve_expression_by_plan_children(e, node, true); });
    });
}
} // namespace cspark::catalyst
