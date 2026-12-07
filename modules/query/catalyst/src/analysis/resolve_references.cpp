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
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/plans/logical/data_frame_drop_columns.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/analysis/unresolved_star.hpp"
#include "lemo/catalyst/analysis/unresolved_ordinal.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/common/cancelled.hpp"
#include <unordered_set>
namespace lemo::catalyst {
namespace {
bool same_attributes(const LogicalPlan::Attributes &a, const LogicalPlan::Attributes &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
}
ResolveReferences::GCArgs ResolveReferences::prepare(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, ColumnResolutionSettings settings,
    PlanningBorrow<const CollationRulesRunner> collation, bool run_collation, bool group_by_aliases) {
    auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveReferences");
    auto base = prepare_base(access, catalog, settings);
    auto aggregate = NodeFactory<ResolveReferencesInAggregate>::make(access, catalog, settings, group_by_aliases);
    auto sort = NodeFactory<ResolveReferencesInSort>::make(access, std::move(catalog), std::move(settings));
    if (run_collation && !collation) throw std::invalid_argument("ResolveReferences requires native collation rules when enabled");
    return {std::move(name), std::move(base), {access.member(aggregate), access.member(sort), access.member(collation), run_collation}};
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
    for (const auto &e : expressions) if (e->exists([](const Expression::Ptr &x) { return dynamic_cast<const Star *>([&] { const auto planning_checked_borrow = x; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; })) return true;
    return false;
}
std::vector<LogicalPlan::Named> ResolveReferences::expand(const Star &star, const LogicalPlan::Ptr &child) const {
    try { return star.expand(*child, column_resolution_settings().name_comparator); }
    catch (const AnalysisException &) {
        const auto original = std::current_exception();
        const auto outer = AnalysisContext::get()->values().outer_plan;
        if (outer && (dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = outer; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = outer; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
            dynamic_cast<const CollectMetrics *>([&] { const auto planning_checked_borrow = outer; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))) {
            try {
                auto result = star.expand(*outer->children()[0], column_resolution_settings().name_comparator);
                for (auto &expression : result) {
                    expression = CurrentAccess::get().cast<const NamedExpression>(SubExprUtils::wrap_outer_reference(*expression));
                    if (!expression) throw std::logic_error("star outer reference must be named");
                }
                return result;
            } catch (const std::bad_alloc &) { throw; }
              catch (const lemo::Cancelled &) { throw; }
              catch (const std::exception &) { std::rethrow_exception(original); }
        }
        std::rethrow_exception(original);
    }
}
Expression::Ptr ResolveReferences::expand_star_expression(const Expression::Ptr &expression, const LogicalPlan::Ptr &child) const {
    if (!expression || !child) throw std::invalid_argument("null star expansion dependencies");
    const auto expand_arguments = [&](const Expression::Children &arguments) {
        Expression::Children result;
        for (auto argument : arguments) {
            if (const auto star = CurrentAccess::get().cast<const Star>(argument)) {
                const auto expanded = expand(*star, child);
                result.insert(result.end(), expanded.begin(), expanded.end());
            } else result.push_back(argument);
        }
        return result;
    };
    return expression->transform_up([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        auto access = CurrentAccess::get();
        if (const auto function = access.cast<const UnresolvedFunction>(e);
                function && contains_star(function->arguments().to_vector())) {
            bool count = function->name_parts().size() == 1;
            if (count) {
                auto name = function->name_parts()[0];
                for (char &c : name) {
                    if (static_cast<unsigned char>(c) >= 0x80) throw UnsupportedAnalysisPath("ResolveReferences non-ASCII star function name");
                    if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
                }
                count = name == "count";
            }
            bool allowed_count_star = false;
            if (function->arguments().size() == 1) {
                const auto argument = function->arguments()[0];
                const auto unresolved = access.cast<const UnresolvedStar>(argument);
                allowed_count_star = (unresolved && !unresolved->target()) || access.cast<const ResolvedStar>(argument);
            }
            const bool count_star = count && !function->is_distinct() && allowed_count_star;
            if (!count_star && !conf()->allow_star_with_single_table_identifier_in_count() &&
                    function->name_parts() == std::vector<std::string>{"count"} && function->arguments().size() == 1) {
                if (const auto star = access.cast<const UnresolvedStar>(function->arguments()[0]);
                        star && star->is_qualified_by_table(*child, column_resolution_settings().name_comparator)) {
                    std::string target;
                    for (const auto &part : *star->target()) { if (!target.empty()) target += '.'; target += part; }
                    throw AnalysisException("_LEGACY_ERROR_TEMP_1021", "", {{"targetString", target}},
                        function->origin(), "single table star in count is not allowed");
                }
            }
            auto arguments = count_star ? Expression::Children{NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1))}
                : expand_arguments(function->arguments().to_vector());
            return NodeFactory<UnresolvedFunction>::make(access, count_star ? std::vector<std::string>{"count"} : function->name_parts(),
                std::move(arguments), function->is_distinct(), function->filter(), function->ignore_nulls(),
                function->ordering_within_group().to_vector(), function->is_internal());
        }
        if (const auto structure = access.cast<const CreateNamedStruct>(e);
                structure && contains_star(structure->val_exprs())) {
            Expression::Children children;
            const auto original = structure->children();
            if (original.size() % 2) throw std::logic_error("named struct has an incomplete name/value pair");
            for (size_t i = 0; i < original.size(); i += 2) {
                if (const auto star = access.cast<const Star>(original[i + 1])) {
                    const auto expanded = expand(*star, child);
                    const auto fields = CreateStruct::apply(Expression::Children(expanded.begin(), expanded.end()));
                    const auto generated = fields->children();
                    children.insert(children.end(), generated.begin(), generated.end());
                } else { children.push_back(original[i]); children.push_back(original[i + 1]); }
            }
            // Star expansion changes field count/identity. Rebind the native
            // STRUCT later rather than retaining its old positional proof.
            const auto result = NodeFactory<CreateNamedStruct>::make(access, std::move(children));
            result->copy_tags_from(*structure);
            return result;
        }
        if (const auto array = access.cast<const CreateArray>(e); array && contains_star(array->children().to_vector()))
            return array->with_new_children(expand_arguments(array->children().to_vector()));
        // Murmur3Hash/XxHash64 await their permanent native expression classes;
        // do not identify them by node_name or substitute a different hash.
        if (const auto in = access.cast<const In>(e); in && contains_star(in->children().to_vector())) {
            const auto result = NodeFactory<In>::make(access, in->value(), expand_arguments(in->list().to_vector()),
                in->legacy_null_in_empty_behavior());
            result->copy_tags_from(*in);
            return result;
        }
        if (contains_star(e->children().to_vector()))
            throw AnalysisException("INVALID_USAGE_OF_STAR_OR_REGEX", "", {{"elem", "'*'"},
                {"prettyName", "expression `" + e->pretty_name() + "`"}}, e->origin(), "invalid star usage");
        return {};
    });
}
std::vector<LogicalPlan::Named> ResolveReferences::build_expanded_project_list(
        const std::vector<LogicalPlan::Named> &list, const LogicalPlan::Ptr &child) const {
    std::vector<LogicalPlan::Named> result;
    for (const auto &e : list) {
        const Star *star = dynamic_cast<const Star *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!star) if (const auto alias = dynamic_cast<const UnresolvedAlias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) star = dynamic_cast<const Star *>([&] { const auto planning_checked_borrow = alias->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (star) {
            const auto expanded = expand(*star, child); result.insert(result.end(), expanded.begin(), expanded.end());
        } else {
            const auto expanded = contains_star({e}) ? expand_star_expression(e, child) : e;
            const auto named = CurrentAccess::get().cast<const NamedExpression>(expanded);
            if (!named) throw std::logic_error("expanded project expression must be named");
            result.push_back(named);
        }
    }
    return result;
}
LogicalPlan::Ptr ResolveReferences::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveReferences plan");
    return do_apply(run_collation() ? collation()->apply(plan) : plan);
}
LogicalPlan::Ptr ResolveReferences::do_apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveReferences plan");
    return plan->resolve_operators_up([&](const Ptr &node) -> std::optional<Ptr> {
        if (!node->children_resolved()) return {};
        if (const auto drop = CurrentAccess::get().cast<const DataFrameDropColumns>(node)) {
            auto access = CurrentAccess::get();
            Expression::Children dropped;
            for (const auto &expression : drop->drop_list()) {
                const auto attribute = access.cast<const UnresolvedAttribute>(expression);
                if (!attribute) {
                    dropped.push_back(expression);
                } else if (attribute->get_tag_value(LogicalPlan::plan_id_tag)) {
                    if (const auto resolved = try_resolve_column_by_plan_children(attribute, node))
                        dropped.push_back(*resolved);
                } else {
                    dropped.push_back(resolve_expression_by_plan_children(attribute, node));
                }
            }
            const auto child = drop->child();
            const auto output = child->output();
            Project::ProjectList remaining;
            for (const auto &attribute : output) {
                const bool remove = std::any_of(dropped.begin(), dropped.end(), [&](const auto &expression) {
                    return expression->semantic_equals(*attribute);
                });
                if (!remove) remaining.push_back(attribute);
            }
            if (remaining.size() == output.size()) return child;
            return NodeFactory<Project>::make(access, std::move(remaining), child);
        }
        if (has_conflicting_attrs(node)) return {};
        if (const auto project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (contains_star({project->project_list().begin(), project->project_list().end()})) {
                auto list = build_expanded_project_list([&] { const auto view = project->project_list(); return std::vector<LogicalPlan::Named>(view.begin(), view.end()); }(), project->child());
                auto access = CurrentAccess::get();
                const auto expanded = NodeFactory<Project>::make(access, std::move(list), project->child());
                if (expanded->project_list().size() < project->project_list().size())
                    CheckAnalysis::check_trailing_comma_in_select(expanded, true);
                return expanded;
            }
        }
        if (const auto filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); filter && contains_star({filter->condition()}))
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, expand_star_expression(filter->condition(), filter->child()), filter->child()); }();
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
                aggregate && contains_star([&] {
                    const auto values = aggregate->aggregate_expressions();
                    return Expression::Children(values.begin(), values.end());
                }())) {
            for (auto group : aggregate->grouping_expressions())
                if (CurrentAccess::get().cast<const UnresolvedOrdinal>(group))
                    throw AnalysisException("STAR_GROUP_BY_POS", "", {}, aggregate->origin(), "star is not allowed with GROUP BY ordinal");
            auto access = CurrentAccess::get();
            const auto expanded = NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(),
                build_expanded_project_list(aggregate->aggregate_expressions(), aggregate->child()), aggregate->child(), aggregate->hint());
            if (expanded->aggregate_expressions().size() < aggregate->aggregate_expressions().size())
                CheckAnalysis::check_trailing_comma_in_select(expanded, true);
            return expanded;
        }
        if (const auto metrics = dynamic_cast<const CollectMetrics *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); metrics && contains_star([&] { const auto values = metrics->metrics(); return Expression::Children(values.begin(), values.end()); }()))
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<CollectMetrics>::make(access, metrics->name(), build_expanded_project_list(metrics->metrics(), metrics->child()), metrics->child(), metrics->dataframe_id()); }();
        if (const auto generate = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); generate && contains_star([&] { const auto view = generate->generator()->children(); return Expression::Children(view.begin(), view.end()); }()))
            throw AnalysisException("INVALID_USAGE_OF_STAR_OR_REGEX", "", {{"elem", "'*'"},
                {"prettyName", "explode/json_tuple/UDTF"}}, node->origin(), "invalid star usage in generator");
        if (const auto unpivot = CurrentAccess::get().cast<const Unpivot>(node)) {
            const auto ids = unpivot->ids();
            const auto values = unpivot->values();
            const bool id_star = ids && contains_star(Expression::Children(ids->begin(), ids->end()));
            const bool single_value = values && std::any_of(values->begin(), values->end(), [](const auto &row) { return row.size() == 1; });
            const bool value_star = values && std::any_of(values->begin(), values->end(), [&](const auto &row) {
                return contains_star(Expression::Children(row.begin(), row.end()));
            });
            if (id_star || (single_value && value_star)) {
                std::optional<Unpivot::NamedList> expanded_ids;
                std::optional<Unpivot::Values> expanded_values;
                if (ids) expanded_ids = build_expanded_project_list(*ids, unpivot->child());
                if (values) {
                    expanded_values.emplace();
                    for (const auto &row : *values)
                        for (auto expanded : build_expanded_project_list(row, unpivot->child()))
                            expanded_values->push_back(Unpivot::NamedList{expanded});
                }
                auto access = CurrentAccess::get();
                return NodeFactory<Unpivot>::make(access, std::move(expanded_ids), std::move(expanded_values), unpivot->aliases(),
                    unpivot->variable_column_name(), unpivot->value_column_names(), unpivot->child());
            }
        }
        if (const auto union_plan = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            LogicalPlan::Children children;
            bool changed = false;
            for (const auto &child : union_plan->children()) {
                std::unordered_set<ExprId, ExprIdHash> ids;
                Project::ProjectList list;
                bool duplicates = false;
                for (const auto &a : child->output()) {
                    if (!ids.insert(a->expr_id()).second) {
                        auto metadata = MetadataBuilder().with_metadata(a->metadata()).put("__is_duplicate", std::monostate{}).build();
                        list.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, a, a->name(), ExprId::new_expr_id(), std::vector<std::string>{}, metadata); }());
                        duplicates = true;
                    } else list.push_back(a);
                }
                changed = changed || duplicates;
                children.push_back(duplicates ? [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(list), child); }() : child);
            }
            if (changed) return union_plan->with_new_children(std::move(children));
        }
        if (const auto generate = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (generate->generator()->resolved()) return {};
            const auto expression = resolve_expression_by_plan_output(generate->generator(), generate->child(), true, true);
            if (expression->fast_equals(*generate->generator())) return {};
            const auto generator = CurrentAccess::get().cast<const Generator>(expression);
            if (!generator) throw std::logic_error("resolved generator lost Generator identity");
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, generator, generate->unrequired_child_index(), generate->outer(),
                generate->qualifier(), generate->generator_output(), generate->child()); }();
        }
        for (const auto &expression : node->expressions())
            if (expression->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_DESERIALIZER)) return {};
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node))
            return aggregate_resolver()->apply(aggregate);
        if (const auto project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            Expression::Children basic;
            for (const auto &e : project->project_list()) basic.push_back(resolve_expression_by_plan_children(e, node));
            const auto lca = resolve_lateral_column_alias(basic);
            Project::ProjectList result;
            for (const auto &e : lca) {
                auto named = CurrentAccess::get().cast<const NamedExpression>(resolve_cols_last_resort(e));
                if (!named) throw std::logic_error("resolved Project expression must be named");
                result.push_back(std::move(named));
            }
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(result), project->child()); }();
        }
        if(const auto having=CurrentAccess::get().cast<const UnresolvedHaving>(node);
                having && dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = having->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !having->having_condition()->resolved()) {
            return having->map_expressions([&](const Expression::Ptr &e) {
                return resolve_expression_by_plan_children(resolve_col_with_agg(e,having->child()),node,true);
            });
        }
        if (const auto repartition = dynamic_cast<const RepartitionByExpression *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            repartition && (!repartition->resolved() || !repartition->missing_input().empty())) {
            Expression::Children basic;
            for (const auto &e : repartition->partition_expressions()) basic.push_back(resolve_expression_by_plan_children(e, node));
            auto resolved_inputs = resolve_exprs_and_add_missing_attrs(basic, repartition->child());
            auto &resolved = resolved_inputs.first;
            auto &child = resolved_inputs.second;
            for (auto &e : resolved) e = resolve_cols_last_resort(e);
            auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(access, std::move(resolved), child, repartition->opt_num_partitions(),
                repartition->opt_advisory_partition_size(), repartition->partition_expression_options()); }();
            if (same_attributes(child->output(), repartition->child()->output())) return result;
            const auto output = repartition->child()->output();
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), result); }();
        }
        if (const auto filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); filter && (!filter->condition()->resolved() || !filter->missing_input().empty())) {
            const auto basic = resolve_expression_by_plan_children(filter->condition(), node);
            const auto with_agg = resolve_col_with_agg(basic, filter->child());
            auto resolved_inputs = resolve_exprs_and_add_missing_attrs({with_agg}, filter->child());
            auto &resolved = resolved_inputs.first;
            auto &child = resolved_inputs.second;
            const auto condition = resolve_cols_last_resort(resolved.at(0));
            if (same_attributes(child->output(), filter->child()->output())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, condition, filter->child()); }();
            auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, condition, child); }();
            const auto output = filter->child()->output();
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), result); }();
        }
        if (const auto sort = CurrentAccess::get().cast<const Sort>(node); sort && (!sort->resolved() || !sort->missing_input().empty()))
            return sort_resolver()->apply(sort);
        if (const auto update = CurrentAccess::get().cast<const UpdateTable>(node)) {
            if (update->resolved()) return {};
            return update->map_expressions([&](const Expression::Ptr &expression) -> Expression::Ptr {
                const auto assignment = CurrentAccess::get().cast<const Assignment>(expression);
                if (!assignment) return resolve_expression_by_plan_children(expression, update);
                const auto key = assignment->key();
                const auto value = assignment->value();
                return assignment->with_new_children({
                    key->resolved() ? key : resolve_expr_in_assignment(key, update),
                    value->resolved() ? value : resolve_expr_in_assignment(value, update)});
            });
        }
        if (const auto merge = CurrentAccess::get().cast<const MergeIntoTable>(node)) {
            if (merge->resolved() || merge->skip_schema_resolution()) return {};
            auto access = CurrentAccess::get();
            const auto target = merge->target_table();
            const auto source = merge->source_table();
            const auto target_scope = NodeFactory<Project>::make(access, Project::ProjectList{}, target);
            const auto source_scope = NodeFactory<Project>::make(access, Project::ProjectList{}, source);
            const auto resolve_assignment = [&](const Expression::Ptr &expression, const LogicalPlan::Ptr &scope) {
                if (expression->resolved()) return expression;
                const auto resolved = resolve_expr_in_assignment(expression, scope);
                for (const auto &reference : resolved->references().iterator()) {
                    const auto unresolved = access.cast<const UnresolvedAttribute>(reference);
                    if (!unresolved) continue;

                    std::string proposal;
                    for (const auto &candidate : scope->input_set().to_seq()) {
                        if (!proposal.empty()) proposal += ", ";
                        proposal += quote_resolution_name({candidate->name()});
                    }
                    throw AnalysisException("UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703",
                        {{"objectName", quote_resolution_name(unresolved->name_parts())}, {"proposal", proposal}},
                        unresolved->origin(), "MERGE assignment references a column outside its resolution scope");
                }
                return resolved;
            };
            const auto matched_end = 1 + merge->matched_actions().size();
            const auto not_matched_end = matched_end + merge->not_matched_actions().size();
            size_t index = 0;
            return merge->map_expressions([&](const Expression::Ptr &expression) -> Expression::Ptr {
                const auto position = index++;
                if (position == 0) return resolve_expression_by_plan_children(expression, merge);

                const bool matched = position < matched_end;
                const bool by_source = position >= not_matched_end;
                const auto action = access.cast<const MergeAction>(expression);
                const bool update_star = matched && bool(access.cast<const UpdateStarAction>(action));
                const bool insert_star = !matched && !by_source && bool(access.cast<const InsertStarAction>(action));
                const auto condition = action->condition();
                auto resolved_condition = condition;
                if (condition) {
                    resolved_condition = matched ? resolve_expression_by_plan_children(*condition, merge)
                        : resolve_expression_by_plan_output(*condition, by_source ? target : source);
                }

                if (update_star || insert_star) {
                    MergeAction::Assignments assignments;
                    for (const auto &attribute : target->output()) {
                        const auto value = resolve_assignment(UnresolvedAttribute::quoted(attribute->name()), source_scope);
                        assignments.push_back(NodeFactory<Assignment>::make(access, attribute, value));
                    }
                    if (update_star) {
                        const auto replacement = NodeFactory<UpdateAction>::make(access, resolved_condition, std::move(assignments));
                        replacement->copy_tags_from(*action);
                        return replacement;
                    }
                    const auto replacement = NodeFactory<InsertAction>::make(access, resolved_condition, std::move(assignments));
                    replacement->copy_tags_from(*action);
                    return replacement;
                }

                const LogicalPlan::Ptr value_scope = by_source ? LogicalPlan::Ptr(target_scope)
                    : matched ? LogicalPlan::Ptr(merge) : LogicalPlan::Ptr(source_scope);
                Expression::Children children;
                if (resolved_condition) children.push_back(*resolved_condition);
                for (const auto &assignment : action->assignments()) {
                    const auto key = assignment->key();
                    const auto value = assignment->value();
                    children.push_back(assignment->with_new_children({
                        resolve_assignment(key, target_scope), resolve_assignment(value, value_scope)}));
                }
                return action->with_new_children(std::move(children));
            });
        }
        return node->map_expressions([&](const Expression::Ptr &e) { return resolve_expression_by_plan_children(e, node, true); });
    });
}
} // namespace lemo::catalyst
