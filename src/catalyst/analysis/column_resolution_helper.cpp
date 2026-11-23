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
#include "cspark/catalyst/analysis/column_resolution_helper.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/analysis/unresolved_extract_value.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/sql_scripting_local_variable_manager.hpp"
#include "cspark/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/analysis/temp_resolved_column.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/pipe_operators.hpp"
#include <unordered_map>
namespace cspark::catalyst {
namespace {
template<class F> auto name_resolution_as_analysis(F &&action) -> decltype(action()) {
    try { return action(); }
    catch (const NameResolutionError &error) {
        throw AnalysisException(error.condition, error.sql_state, error.parameters,
            CurrentOrigin::get(), error.what(), std::current_exception());
    }
}
}
ColumnResolutionHelper::ColumnResolutionHelper(std::shared_ptr<CatalogManager> catalog, ColumnResolutionSettings settings)
    : catalog_manager_(std::move(catalog)), settings_(std::move(settings)) {
    if (!catalog_manager_ || !settings_.name_comparator) throw std::invalid_argument("invalid ColumnResolutionHelper dependencies");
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
        const std::function<LogicalPlan::Attributes()> &, bool throws, bool include_last_resort) const {
    if (!expression) throw std::invalid_argument("null column expression");
    std::function<Expression::Ptr(const Expression::Ptr &, bool)> inner;
    inner = [&](const Expression::Ptr &e, bool top) -> Expression::Ptr {
        return CurrentOrigin::with_origin(e->origin(), [&]() -> Expression::Ptr {
            if (e->resolved()) return e;
            if (const auto lambda = std::dynamic_pointer_cast<const LambdaFunction>(e); lambda && !lambda->bound()) return e;
            Expression::Ptr resolved;
            if (const auto attr = std::dynamic_pointer_cast<const UnresolvedAttribute>(e)) {
                auto named = name_resolution_as_analysis([&] { return by_name(attr->name_parts()); });
                if (!named) named = resolve_literal_function(attr->name_parts());
                resolved = named ? *named : e;
                if (!top) if (const auto alias = std::dynamic_pointer_cast<const Alias>(resolved)) resolved = alias->child();
            } else if (const auto temporary = std::dynamic_pointer_cast<const TempResolvedColumn>(e); temporary && temporary->has_tried()) {
                auto retry=inner(std::make_shared<UnresolvedAttribute>(temporary->name_parts()),top);
                resolved=dynamic_cast<const UnresolvedAttribute *>(retry.get()) ? e : retry;
            } else if (const auto extract = std::dynamic_pointer_cast<const UnresolvedExtractValue>(e)) {
                const auto child = inner(extract->child(), false);
                if (child->resolved()) resolved = name_resolution_as_analysis([&] {
                    return ExtractValue::apply(child, extract->extraction(), settings_.name_comparator);
                });
                else resolved = std::make_shared<UnresolvedExtractValue>(child, extract->extraction());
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
Expression::Ptr ColumnResolutionHelper::try_resolve_data_frame_columns(const Expression::Ptr &e,
        const std::vector<LogicalPlan::Ptr> &) const {
    if (!e) throw std::invalid_argument("null DataFrame column expression");
    if (const auto attr = std::dynamic_pointer_cast<const UnresolvedAttribute>(e);
        attr && attr->get_tag_value(LogicalPlan::plan_id_tag))
        throw UnsupportedAnalysisPath("ColumnResolutionHelper DataFrame column by plan ID");
    if (e->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_DF_STAR))
        throw UnsupportedAnalysisPath("ColumnResolutionHelper DataFrame star by plan ID");
    return e->map_children([&](const Expression::Ptr &child) { return try_resolve_data_frame_columns(child, {}); });
}
Expression::Ptr ColumnResolutionHelper::resolve_expression_by_plan_output(const Expression::Ptr &e,
        const LogicalPlan::Ptr &plan, bool throws, bool include_last_resort) const {
    if (!plan) throw std::invalid_argument("null column output plan");
    return resolve_expression(try_resolve_data_frame_columns(e, {plan}), [&](const auto &parts) -> std::optional<Expression::Ptr> {
        const auto result = plan->resolve(parts, settings_.name_comparator);
        return result ? std::optional<Expression::Ptr>{result} : std::nullopt;
    }, [&] { return plan->output(); }, throws, include_last_resort);
}
Expression::Ptr ColumnResolutionHelper::resolve_expression_by_plan_children(const Expression::Ptr &e,
        const LogicalPlan::Ptr &plan, bool include_last_resort) const {
    if (!plan) throw std::invalid_argument("null column children plan");
    return resolve_expression(try_resolve_data_frame_columns(e, plan->children()), [&](const auto &parts) -> std::optional<Expression::Ptr> {
        const auto result = plan->resolve_children(parts, settings_.name_comparator);
        return result ? std::optional<Expression::Ptr>{result} : std::nullopt;
    }, [&] {
        if (plan->children().size() != 1) throw std::logic_error("ordinal candidates require exactly one plan child");
        return plan->children()[0]->output();
    }, true, include_last_resort);
}
std::optional<Expression::Ptr> ColumnResolutionHelper::try_resolve_column_by_plan_children(
        const std::shared_ptr<const UnresolvedAttribute> &u, const LogicalPlan::Ptr &plan, bool) const {
    if (!u || !plan) throw std::invalid_argument("null DataFrame column dependencies");
    if (!u->get_tag_value(LogicalPlan::plan_id_tag)) throw std::invalid_argument("UnresolvedAttribute should have a Plan Id tag");
    throw UnsupportedAnalysisPath("ColumnResolutionHelper DataFrame column by children plan ID");
}
Expression::Ptr ColumnResolutionHelper::resolve_expr_in_assignment(const Expression::Ptr &e, const LogicalPlan::Ptr &plan) const {
    auto resolved = resolve_expression_by_plan_children(e, plan);
    if (const auto alias = std::dynamic_pointer_cast<const Alias>(resolved);
        alias && dynamic_cast<const ExtractValue *>(alias->child().get())) return alias->child();
    return resolved;
}
Expression::Ptr ColumnResolutionHelper::resolve_outer_ref(const Expression::Ptr &e) const {
    const auto outer = AnalysisContext::get()->values().outer_plan;
    if (!outer) return e;
    return e->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::UNRESOLVED_ATTRIBUTE, TreePattern::TEMP_RESOLVED_COLUMN});
    }, unknown_rule_id, [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        const auto u=std::dynamic_pointer_cast<const UnresolvedAttribute>(node);
        const auto temporary=std::dynamic_pointer_cast<const TempResolvedColumn>(node);
        if(u || (temporary && temporary->has_tried())) {
            const auto &parts=u ? u->name_parts() : temporary->name_parts();
            try {
                auto result = name_resolution_as_analysis([&] {
                    if (const auto having=std::dynamic_pointer_cast<const UnresolvedHaving>(outer)) {
                        if (const auto aggregate=std::dynamic_pointer_cast<const Aggregate>(having->child())) {
                            auto input=aggregate->resolve_children(parts,settings_.name_comparator);
                            if(input)return input;
                        }
                    }
                    return outer->resolve_children(parts, settings_.name_comparator);
                });
                if (result) return SubExprUtils::wrap_outer_reference(*result);
            } catch (const AnalysisException &) { return {}; }
        }
        return {};
    });
}
std::optional<std::shared_ptr<const VariableReference>> ColumnResolutionHelper::lookup_variable(const std::vector<std::string> &) const {
    const auto local = SqlScriptingLocalVariableManager::get();
    if ((!local || local->is_empty() || AnalysisContext::get()->values().is_execute_immediate) &&
        catalog_manager_->temp_variable_manager().is_empty()) return {};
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
            if(const auto u=std::dynamic_pointer_cast<const UnresolvedAttribute>(node)){check_name(u->name_parts());return node;}
            if(const auto temp=std::dynamic_pointer_cast<const TempResolvedColumn>(node);temp && temp->has_tried()){check_name(temp->name_parts());return node;}
            auto result=node->map_children(inner);result->copy_tags_from(*node);return result;
        });
    };
    return inner(e);
}

Expression::Ptr ColumnResolutionHelper::resolve_cols_last_resort(const Expression::Ptr &e) const {
    return resolve_variables(resolve_outer_ref(e));
}
Expression::Ptr ColumnResolutionHelper::resolve_col_with_agg(const Expression::Ptr &e, const LogicalPlan::Ptr &plan) const {
    const auto aggregate=std::dynamic_pointer_cast<const Aggregate>(plan);
    if(!aggregate)return e;
    return e->transform_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::UNRESOLVED_ATTRIBUTE);},unknown_rule_id,
        [&](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
            const auto u=std::dynamic_pointer_cast<const UnresolvedAttribute>(node);
            if(!u)return {};
            try {
                const auto found=name_resolution_as_analysis([&]{return aggregate->child()->resolve(u->name_parts(),settings_.name_comparator);});
                if(!found)return node;
                const auto alias=std::dynamic_pointer_cast<const Alias>(found);
                return std::make_shared<TempResolvedColumn>(alias ? alias->child() : found,u->name_parts());
            } catch(const AnalysisException &) {return node;}
        });
}

ColumnResolutionHelper::Exprs ColumnResolutionHelper::resolve_lateral_column_alias(const Exprs &exprs) const {
    if (!settings_.lateral_column_alias_implicit_enabled) return exprs;
    struct Entry { std::shared_ptr<const Alias> alias; size_t count=1; };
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
            if(const auto window=std::dynamic_pointer_cast<const WindowExpression>(e);
                    window && window->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE)) {
                const auto marker=std::dynamic_pointer_cast<const LateralColumnAliasReference>(window->find([](const Expression::Ptr &x){return dynamic_cast<const LateralColumnAliasReference *>(x.get())!=nullptr;}));
                if(!marker)throw std::logic_error("LCA pattern without marker");
                throw AnalysisException("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW","0A000",
                    {{"lca",quote_resolution_name(marker->name_parts())},{"windowExpr","\""+window->sql()+"\""}},window->origin(),"LCA in window is unsupported");
            }
            if(const auto u=std::dynamic_pointer_cast<const UnresolvedAttribute>(e)) {
                const auto found=aliases.find(lower(u->name_parts().front()));
                if(found==aliases.end())return e;
                const auto &entry=found->second;
                if(entry.count>1)throw AnalysisException("AMBIGUOUS_LATERAL_COLUMN_ALIAS","42702",
                    {{"name",quote_resolution_name({u->name()})},{"n",std::to_string(entry.count)}},u->origin(),"Ambiguous lateral alias");
                if(dynamic_cast<const Generator *>(entry.alias->child().get()))return e;
                std::shared_ptr<const NamedExpression> ne=u;
                const auto a=entry.alias->to_attribute();
                if(entry.alias->resolved()) {
                    ne=std::dynamic_pointer_cast<const NamedExpression>(resolve_expression_by_plan_output(u,std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}),true));
                    if(!ne || !ne->resolved())throw std::logic_error("LCA alias attribute did not resolve");
                }
                return std::make_shared<LateralColumnAliasReference>(std::move(ne),u->name_parts(),a);
            }
            if(const auto marker=std::dynamic_pointer_cast<const LateralColumnAliasReference>(e);
                    marker && dynamic_cast<const UnresolvedAttribute *>(marker->ne().get())) return resolve(marker->ne());
            return {};
        });
    };
    Exprs result;
    for(const auto &e:exprs) {
        result.push_back(resolve(e));
        if(const auto alias=std::dynamic_pointer_cast<const Alias>(e)) {
            const auto name=lower(alias->name());
            const auto found=aliases.find(name);
            if(found==aliases.end())aliases.emplace(name,Entry{alias,1});
            else { ++found->second.count; found->second.alias.reset(); }
        }
    }
    return result;
}
std::pair<ColumnResolutionHelper::Exprs, LogicalPlan::Ptr> ColumnResolutionHelper::resolve_exprs_and_add_missing_attrs(
        const Exprs &exprs, const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null missing-attribute plan");
    const bool complete = std::all_of(exprs.begin(), exprs.end(), [&](const Expression::Ptr &e) {
        return e->resolved() && e->references().subset_of(plan->output_set());
    });
    if (complete) return {exprs, plan};
    const auto unary = dynamic_cast<const UnaryNode *>(plan.get());
    if (unary && !dynamic_cast<const Distinct *>(plan.get()) && !dynamic_cast<const SubqueryAlias *>(plan.get()) &&
        !dynamic_cast<const PipeOperator *>(plan.get())) {
        Exprs resolved;
        for (const auto &e : exprs) resolved.push_back(resolve_expression_by_plan_output(e, plan));
        auto [new_exprs, new_child] = resolve_exprs_and_add_missing_attrs(resolved, unary->child());
        const auto missing = AttributeSet::from_expressions(new_exprs).difference(plan->output_set()).intersect(new_child->output_set());
        if (const auto project = dynamic_cast<const Project *>(plan.get())) {
            auto list = project->project_list(); for (const auto &a : missing.iterator()) list.push_back(a);
            auto result = std::make_shared<Project>(std::move(list), new_child); result->copy_tags_from(*plan);
            return {std::move(new_exprs), std::move(result)};
        }
        if (const auto aggregate = dynamic_cast<const Aggregate *>(plan.get())) {
            for (const auto &a : missing.iterator()) if (std::none_of(aggregate->grouping_expressions().begin(),
                aggregate->grouping_expressions().end(), [&](const Expression::Ptr &group) { return group->semantic_equals(*a); }))
                return {exprs, plan};
            auto list = aggregate->aggregate_expressions(); for (const auto &a : missing.iterator()) list.push_back(a);
            return {std::move(new_exprs), std::make_shared<Aggregate>(aggregate->grouping_expressions(), std::move(list), new_child, aggregate->hint())};
        }
        if (const auto generate = dynamic_cast<const Generate *>(plan.get()))
            return {std::move(new_exprs), std::make_shared<Generate>(generate->generator(), std::vector<int32_t>{},
                generate->outer(), generate->qualifier(), generate->generator_output(), new_child)};
        return {std::move(new_exprs), plan->with_new_children({new_child})};
    }
    Exprs resolved;
    for (const auto &e : exprs) resolved.push_back(resolve_expression_by_plan_output(e, plan));
    return {std::move(resolved), plan};
}
} // namespace cspark::catalyst
