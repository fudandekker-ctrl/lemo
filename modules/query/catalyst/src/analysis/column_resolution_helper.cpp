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
#include "lemo/catalyst/analysis/column_resolution_helper.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/analysis/unresolved_extract_value.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/sql_scripting_local_variable_manager.hpp"
#include "lemo/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/temp_resolved_column.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/pipe_operators.hpp"
#include "lemo/catalyst/analysis/get_column_by_ordinal.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "lemo/catalyst/analysis/view_resolution.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include <unordered_map>
namespace lemo::catalyst {
namespace {
template<class F> auto name_resolution_as_analysis(F &&action) -> decltype(action()) {
    try { return action(); }
    catch (const NameResolutionError &error) {
        throw AnalysisException(error.condition, error.sql_state, error.parameters,
            CurrentOrigin::get(), error.what(), std::current_exception());
    }
}
}
ColumnResolutionHelper::GCBase ColumnResolutionHelper::prepare_base(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, ColumnResolutionSettings settings) {
    if (!catalog || !settings.name_comparator) throw std::invalid_argument("invalid ColumnResolutionHelper dependencies");
    return {access.member(catalog), FieldCodec<ColumnResolutionSettings>::store(access, std::move(settings))};
}
std::optional<Expression::Ptr> ColumnResolutionHelper::resolve_literal_function(const std::vector<std::string> &parts) const {
    if (parts.size() != 1) return {};
    std::string name = parts[0];
    for (char &c : name) {
        if (static_cast<unsigned char>(c) >= 0x80) throw UnsupportedAnalysisPath("ColumnResolutionHelper non-ASCII literal function name");
        if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
    }
    if (name == "current_date" || name == "current_timestamp" || name == "current_user" ||
        name == "user" || name == "session_user" || name == "grouping__id")
        throw UnsupportedAnalysisPath("ColumnResolutionHelper literal function native binding: " + name);
    return {};
}
Expression::Ptr ColumnResolutionHelper::resolve_expression(const Expression::Ptr &expression, const ByName &by_name,
        const std::function<LogicalPlan::Attributes()> &get_candidates, bool throws, bool include_last_resort) const {
    if (!expression) throw std::invalid_argument("null column expression");
    std::function<Expression::Ptr(const Expression::Ptr &, bool)> inner;
    inner = [&](const Expression::Ptr &e, bool top) -> Expression::Ptr {
        return CurrentOrigin::with_origin(e->origin(), [&]() -> Expression::Ptr {
            if (e->resolved()) return e;
            if (const auto lambda = CurrentAccess::get().cast<const LambdaFunction>(e); lambda && !lambda->bound()) return e;
            Expression::Ptr resolved;
            if (const auto ordinal = CurrentAccess::get().cast<const GetColumnByOrdinal>(e)) {
                const auto candidates = get_candidates();
                if (ordinal->ordinal() < 0 || static_cast<size_t>(ordinal->ordinal()) >= candidates.size())
                    throw QueryCompilationErrors::ordinal_out_of_bounds_error(ordinal->ordinal(), candidates);
                resolved = candidates[ordinal->ordinal()];
            } else if (const auto view = CurrentAccess::get().cast<const GetViewColumnByNameAndOrdinal>(e)) {
                LogicalPlan::Attributes matched;
                const auto key = ViewResolution::column_resolution_key(view->col_name());
                for (const auto &candidate : get_candidates())
                    if (ViewResolution::column_resolution_key(candidate->name()) == key) matched.push_back(candidate);
                if (view->expected_num_candidates() < 0 || matched.size() != static_cast<size_t>(view->expected_num_candidates()))
                    throw QueryCompilationErrors::incompatible_view_schema_change_error(view->view_name(), view->col_name(),
                        view->expected_num_candidates(), matched, view->view_ddl());
                // Source indexed access fails for malformed marker ordinals too.
                // at() keeps that non-analysis failure distinct from schema drift.
                resolved = matched.at(static_cast<size_t>(view->ordinal()));
            } else if (const auto attr = CurrentAccess::get().cast<const UnresolvedAttribute>(e)) {
                auto named = name_resolution_as_analysis([&] { return by_name(attr->name_parts()); });
                if (!named) named = resolve_literal_function(attr->name_parts());
                resolved = named ? *named : e;
                if (!top) if (const auto alias = CurrentAccess::get().cast<const Alias>(resolved)) resolved = alias->child();
            } else if (const auto temporary = CurrentAccess::get().cast<const TempResolvedColumn>(e); temporary && temporary->has_tried()) {
                auto retry=inner([&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedAttribute>::make(access, temporary->name_parts()); }(),top);
                resolved=dynamic_cast<const UnresolvedAttribute *>([&] { const auto planning_checked_borrow = retry; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ? e : retry;
            } else if (const auto extract = CurrentAccess::get().cast<const UnresolvedExtractValue>(e)) {
                const auto child = inner(extract->child(), false);
                if (child->resolved()) resolved = name_resolution_as_analysis([&] {
                    return ExtractValue::apply(child, extract->extraction(), column_resolution_settings().name_comparator);
                });
                else resolved = [&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedExtractValue>::make(access, child, extract->extraction()); }();
            } else {
                resolved = e->map_children([&](const Expression::Ptr &child) { return inner(child, false); });
            }
            resolved->copy_tags_from(*e);
            return resolved;
        });
    };
    try {
        auto resolved = inner(expression, true);
        return include_last_resort ? resolve_cols_last_resort(resolved) : resolved;
    } catch (const AnalysisException &) {
        if (throws) throw;
        return expression;
    }
}
Expression::Ptr ColumnResolutionHelper::resolve_expression_by_plan_output(const Expression::Ptr &e,
        const LogicalPlan::Ptr &plan, bool throws, bool include_last_resort) const {
    if (!plan) throw std::invalid_argument("null column output plan");
    return resolve_expression(try_resolve_data_frame_columns(e, {plan}), [&](const auto &parts) -> std::optional<Expression::Ptr> {
        const auto result = plan->resolve(parts, column_resolution_settings().name_comparator);
        return result ? std::optional<Expression::Ptr>{result} : std::nullopt;
    }, [&] { return plan->output(); }, throws, include_last_resort);
}
Expression::Ptr ColumnResolutionHelper::resolve_expression_by_plan_children(const Expression::Ptr &e,
        const LogicalPlan::Ptr &plan, bool include_last_resort) const {
    if (!plan) throw std::invalid_argument("null column children plan");
    return resolve_expression(try_resolve_data_frame_columns(e, plan->children().to_vector()), [&](const auto &parts) -> std::optional<Expression::Ptr> {
        const auto result = plan->resolve_children(parts, column_resolution_settings().name_comparator);
        return result ? std::optional<Expression::Ptr>{result} : std::nullopt;
    }, [&] {
        if (plan->children().size() != 1) throw std::logic_error("ordinal candidates require exactly one plan child");
        return plan->children()[0]->output();
    }, true, include_last_resort);
}
std::optional<Expression::Ptr> ColumnResolutionHelper::try_resolve_column_by_plan_children(
        const PlanningBorrow<const UnresolvedAttribute> &u, const LogicalPlan::Ptr &plan, bool include_last_resort) const {
    if (!u || !plan) throw std::invalid_argument("null DataFrame column dependencies");
    if (!u->get_tag_value(LogicalPlan::plan_id_tag)) throw std::invalid_argument("UnresolvedAttribute should have a Plan Id tag");
    const auto resolved = resolve_data_frame_column(u, plan->children().to_vector());
    if (!resolved) return {};
    return resolve_expression(*resolved, [&](const auto &parts) -> std::optional<Expression::Ptr> {
        const auto result = plan->resolve_children(parts, column_resolution_settings().name_comparator);
        return result ? std::optional<Expression::Ptr>{result} : std::nullopt;
    }, [&] {
        if (plan->children().size() != 1) throw std::logic_error("ordinal candidates require exactly one plan child");
        return plan->children()[0]->output();
    }, true, include_last_resort);
}
Expression::Ptr ColumnResolutionHelper::resolve_expr_in_assignment(const Expression::Ptr &e, const LogicalPlan::Ptr &plan) const {
    auto resolved = resolve_expression_by_plan_children(e, plan);
    if (const auto alias = CurrentAccess::get().cast<const Alias>(resolved);
        alias && dynamic_cast<const ExtractValue *>([&] { const auto planning_checked_borrow = alias->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return alias->child();
    return resolved;
}
Expression::Ptr ColumnResolutionHelper::resolve_outer_ref(const Expression::Ptr &e) const {
    const auto outer = AnalysisContext::get()->values().outer_plan;
    if (!outer) return e;
    return e->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::UNRESOLVED_ATTRIBUTE, TreePattern::TEMP_RESOLVED_COLUMN});
    }, unknown_rule_id, [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        const auto u=CurrentAccess::get().cast<const UnresolvedAttribute>(node);
        const auto temporary=CurrentAccess::get().cast<const TempResolvedColumn>(node);
        if(u || (temporary && temporary->has_tried())) {
            const auto &parts=u ? u->name_parts() : temporary->name_parts();
            try {
                auto result = name_resolution_as_analysis([&] {
                    if (const auto having=CurrentAccess::get().cast<const UnresolvedHaving>(outer)) {
                        if (const auto aggregate=CurrentAccess::get().cast<const Aggregate>(having->child())) {
                            auto input=aggregate->resolve_children(parts,column_resolution_settings().name_comparator);
                            if(input)return input;
                        }
                    }
                    return outer->resolve_children(parts, column_resolution_settings().name_comparator);
                });
                if (result) return SubExprUtils::wrap_outer_reference(*result);
            } catch (const AnalysisException &) { return {}; }
        }
        return {};
    });
}
std::optional<PlanningBorrow<const VariableReference>> ColumnResolutionHelper::lookup_variable(const std::vector<std::string> &) const {
    const auto local = SqlScriptingLocalVariableManager::get();
    if ((!local || local->is_empty() || AnalysisContext::get()->values().is_execute_immediate) &&
        catalog_manager()->temp_variable_manager()->is_empty()) return {};
    throw UnsupportedAnalysisPath("ColumnResolutionHelper VariableReference lookup with populated variable manager");
}
Expression::Ptr ColumnResolutionHelper::resolve_variables(const Expression::Ptr &e) const {
    const auto check_name=[&](const std::vector<std::string> &parts) {
        const auto &context=AnalysisContext::get()->values();
        for(size_t size=std::min<size_t>(3,parts.size());size>0;--size) {
            const std::vector<std::string> candidate(parts.begin(),parts.begin()+size);
            if(!context.catalog_and_namespace.empty() && std::find(context.referred_temp_variable_names.begin(),
                    context.referred_temp_variable_names.end(),candidate)==context.referred_temp_variable_names.end())continue;
            const auto variable=lookup_variable(candidate);
            if(variable)throw UnsupportedAnalysisPath("ColumnResolutionHelper VariableReference expression");
        }
    };
    std::function<Expression::Ptr(const Expression::Ptr &)> inner;
    inner=[&](const Expression::Ptr &node)->Expression::Ptr {
        return CurrentOrigin::with_origin(node->origin(),[&]()->Expression::Ptr {
            if(node->resolved() || !node->tree_pattern_bits().contains_any_pattern({TreePattern::UNRESOLVED_ATTRIBUTE,TreePattern::TEMP_RESOLVED_COLUMN}))return node;
            // A hasTried temporary candidate is retried by its original name only;
            // do not subsequently traverse its stale candidate child.
            if(const auto u=CurrentAccess::get().cast<const UnresolvedAttribute>(node)){check_name(u->name_parts());return node;}
            if(const auto temp=CurrentAccess::get().cast<const TempResolvedColumn>(node);temp && temp->has_tried()){check_name(temp->name_parts());return node;}
            auto result=node->map_children(inner);result->copy_tags_from(*node);return result;
        });
    };
    return inner(e);
}

Expression::Ptr ColumnResolutionHelper::resolve_cols_last_resort(const Expression::Ptr &e) const {
    return resolve_variables(resolve_outer_ref(e));
}
Expression::Ptr ColumnResolutionHelper::resolve_col_with_agg(const Expression::Ptr &e, const LogicalPlan::Ptr &plan) const {
    const auto aggregate=CurrentAccess::get().cast<const Aggregate>(plan);
    if(!aggregate)return e;
    return e->transform_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::UNRESOLVED_ATTRIBUTE);},unknown_rule_id,
        [&](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
            const auto u=CurrentAccess::get().cast<const UnresolvedAttribute>(node);
            if(!u)return {};
            try {
                const auto found=name_resolution_as_analysis([&]{return aggregate->child()->resolve(u->name_parts(),column_resolution_settings().name_comparator);});
                if(!found)return node;
                const auto alias=CurrentAccess::get().cast<const Alias>(found);
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<TempResolvedColumn>::make(access, alias ? alias->child() : found,u->name_parts()); }();
            } catch(const AnalysisException &) {return node;}
        });
}

ColumnResolutionHelper::Exprs ColumnResolutionHelper::resolve_lateral_column_alias(const Exprs &exprs) const {
    if (!column_resolution_settings().lateral_column_alias_implicit_enabled) return exprs;
    struct Entry { PlanningBorrow<const Alias> alias; size_t count=1; };
    std::unordered_map<std::string,Entry> aliases;
    const auto lower=[](std::string name) {
        for(char &c:name) {
            if(static_cast<unsigned char>(c)>=128)throw UnsupportedAnalysisPath("LCA Unicode ROOT alias case mapping");
            if(c>='A' && c<='Z')c+='a'-'A';
        }
        return name;
    };
    std::function<Expression::Ptr(const Expression::Ptr &)> resolve;
    resolve=[&](const Expression::Ptr &expression) {
        return expression->transform_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_any_pattern({TreePattern::UNRESOLVED_ATTRIBUTE,TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE});
        },unknown_rule_id,[&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
            if(const auto window=CurrentAccess::get().cast<const WindowExpression>(e);
                    window && window->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE)) {
                const auto marker=CurrentAccess::get().cast<const LateralColumnAliasReference>(window->find([](const Expression::Ptr &x){return dynamic_cast<const LateralColumnAliasReference *>([&] { const auto planning_checked_borrow = x; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())!=nullptr;}));
                if(!marker)throw std::logic_error("LCA pattern without marker");
                throw AnalysisException("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW","0A000",
                    {{"lca",quote_resolution_name(marker->name_parts())},{"windowExpr","\""+window->sql()+"\""}},window->origin(),"LCA in window is unsupported");
            }
            if(const auto u=CurrentAccess::get().cast<const UnresolvedAttribute>(e)) {
                const auto found=aliases.find(lower(u->name_parts().front()));
                if(found==aliases.end())return e;
                const auto &entry=found->second;
                if(entry.count>1)throw AnalysisException("AMBIGUOUS_LATERAL_COLUMN_ALIAS","42702",
                    {{"name",quote_resolution_name({u->name()})},{"n",std::to_string(entry.count)}},u->origin(),"Ambiguous lateral alias");
                if(dynamic_cast<const Generator *>([&] { const auto planning_checked_borrow = entry.alias->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))return e;
                PlanningBorrow<const NamedExpression> ne=u;
                const auto a=entry.alias->to_attribute();
                if(entry.alias->resolved()) {
                    ne=CurrentAccess::get().cast<const NamedExpression>(resolve_expression_by_plan_output(u,[&] { auto access = CurrentAccess::get(); return NodeFactory<LocalRelation>::make(access, LogicalPlan::Attributes{a}); }(),true));
                    if(!ne || !ne->resolved())throw std::logic_error("LCA alias attribute did not resolve");
                }
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<LateralColumnAliasReference>::make(access, std::move(ne),u->name_parts(),a); }();
            }
            if(const auto marker=CurrentAccess::get().cast<const LateralColumnAliasReference>(e);
                    marker && dynamic_cast<const UnresolvedAttribute *>([&] { const auto planning_checked_borrow = marker->ne(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return resolve(marker->ne());
            return {};
        });
    };
    Exprs result;
    for(const auto &e:exprs) {
        result.push_back(resolve(e));
        if(const auto alias=CurrentAccess::get().cast<const Alias>(e)) {
            const auto name=lower(alias->name());
            const auto found=aliases.find(name);
            if(found==aliases.end())aliases.emplace(name,Entry{alias,1});
            else { ++found->second.count; found->second.alias.reset(); }
        }
    }
    return result;
}
namespace {
using MissingExprs = std::vector<Expression::Ptr>;
using ResolveMissing = std::function<Expression::Ptr(const Expression::Ptr &, const LogicalPlan::Ptr &)>;
std::pair<MissingExprs, LogicalPlan::Ptr> propagate_missing_attrs(
        const MissingExprs &exprs, const LogicalPlan::Ptr &plan, const ResolveMissing &resolve) {
    if (!plan) throw std::invalid_argument("null missing-attribute plan");
    const bool complete = std::all_of(exprs.begin(), exprs.end(), [&](const Expression::Ptr &e) {
        return e->resolved() && e->references().subset_of(plan->output_set());
    });
    if (complete) return {exprs, plan};
    const auto unary = dynamic_cast<const UnaryNode *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (unary && !dynamic_cast<const Distinct *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !dynamic_cast<const SubqueryAlias *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
        !dynamic_cast<const PipeOperator *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        MissingExprs resolved;
        for (const auto &e : exprs) resolved.push_back(resolve(e, plan));
        auto resolved_inputs = propagate_missing_attrs(resolved, unary->child(), resolve);
        auto &new_exprs = resolved_inputs.first;
        auto &new_child = resolved_inputs.second;
        const auto missing = AttributeSet::from_expressions(new_exprs).difference(plan->output_set()).intersect(new_child->output_set());
        if (const auto project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto original_list = project->project_list();
            Project::ProjectList list(original_list.begin(), original_list.end()); for (const auto &a : missing.iterator()) list.push_back(a);
            auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(list), new_child); }(); result->copy_tags_from(*plan);
            return {std::move(new_exprs), std::move(result)};
        }
        if (const auto aggregate = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            for (const auto &a : missing.iterator()) if ([&] { const auto planning_range_0 = aggregate->grouping_expressions(); return std::none_of(planning_range_0.begin(),
                planning_range_0.end(), [&](const Expression::Ptr &group) { return group->semantic_equals(*a); }); }())
                return {exprs, plan};
            const auto original_list = aggregate->aggregate_expressions();
            Aggregate::AggregateList list(original_list.begin(), original_list.end()); for (const auto &a : missing.iterator()) list.push_back(a);
            return {std::move(new_exprs), [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(), std::move(list), new_child, aggregate->hint()); }()};
        }
        if (const auto generate = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            return {std::move(new_exprs), [&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, generate->generator(), std::vector<int32_t>{},
                generate->outer(), generate->qualifier(), generate->generator_output(), new_child); }()};
        return {std::move(new_exprs), plan->with_new_children({new_child})};
    }
    MissingExprs resolved;
    for (const auto &e : exprs) resolved.push_back(resolve(e, plan));
    return {std::move(resolved), plan};
}
} // namespace
std::pair<ColumnResolutionHelper::Exprs, LogicalPlan::Ptr> ColumnResolutionHelper::resolve_exprs_and_add_missing_attrs(
        const Exprs &exprs, const LogicalPlan::Ptr &plan) const {
    return propagate_missing_attrs(exprs, plan, [this](const Expression::Ptr &expression, const LogicalPlan::Ptr &input) {
        return resolve_expression_by_plan_output(expression, input);
    });
}
std::pair<ColumnResolutionHelper::Exprs, LogicalPlan::Ptr> ColumnResolutionHelper::add_missing_attrs_for_bound_exprs(
        const Exprs &exprs, const LogicalPlan::Ptr &plan) {
    for (const auto &expression : exprs)
        if (!expression || !expression->resolved()) throw std::invalid_argument("missing-attribute propagation requires bound expressions");
    return propagate_missing_attrs(exprs, plan, [](const Expression::Ptr &expression, const LogicalPlan::Ptr &) {
        return expression;
    });
}
} // namespace lemo::catalyst
