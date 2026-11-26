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
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/alias_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "lemo/catalyst/analysis/unresolved_star.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
namespace lemo::catalyst {
ExpressionResolver::GCArgs ExpressionResolver::prepare(PlanningOwnerAccess &access,PlanningBorrow<const NameScopeStack> scopes,PlanningBorrow<const FunctionResolution> functions,PlanningBorrow<const PlanLogger> logger,bool lca,ConstantEvaluator evaluator){
    if(!scopes || !logger)throw std::invalid_argument("null ExpressionResolver dependency");
    auto assigner=NodeFactory<ExpressionIdAssigner>::make(access);
    auto aliases=NodeFactory<AliasResolver>::make(access,scopes,assigner);
    auto limits=NodeFactory<LimitExpressionResolver>::make(access,evaluator);
    return {{lca,false,Parents{},access.member(assigner),Contexts{},access.member(scopes),access.member(functions),access.member(logger),access.member(aliases),access.member(limits)}};
}
void ExpressionResolver::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);TreeNodeResolver<Expression,Expression>::Trace(v);fields_.Trace(v);}
PlanningBorrow<const PlanLogger> ExpressionResolver::plan_logger()const{auto access=CurrentAccess::get();return access.local(fields_.get<7>());}
PlanningBorrow<const AliasResolver> ExpressionResolver::alias_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<8>());}
PlanningBorrow<const LimitExpressionResolver> ExpressionResolver::limit_expression_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<9>());}
Expression::Ptr ExpressionResolver::resolve_expression_tree_in_operator(
    const Expression::Ptr &expression, const LogicalPlan::Ptr &parent) const {
    return resolve_expression_tree_in_operator_impl(expression, parent).first;
}
std::pair<Expression::Ptr, ExpressionResolver::Context>
ExpressionResolver::resolve_expression_tree_in_operator_impl(
    const Expression::Ptr &expression, const LogicalPlan::Ptr &parent) const {
    if (!expression || !parent) throw std::invalid_argument("null expression analysis input");
    auto access=CurrentAccess::get();fields_.get<2>().push_back(access.member(parent));
    fields_.get<4>().push_back(CurrentAccess::get().member([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ExpressionResolutionContext>::make(planning_access); }()));
    struct Pop {
        const ExpressionResolver &self;
        ~Pop() { self.fields_.get<4>().pop_back(); self.fields_.get<2>().pop_back(); }
    } pop{*this};
    auto result = resolve(expression);
    return {result,current_context()};
}
void ExpressionResolver::push_resolution_context() const {
    if (fields_.get<4>().empty() || fields_.get<2>().empty())
        throw CatalystInternalError("Expression resolution requires an operator context", CurrentOrigin::get());
    fields_.get<1>()=fields_.get<4>().size()==1 && bool(CurrentAccess::get().cast<const Project>(*get_parent_operator()));
    fields_.get<4>().push_back(CurrentAccess::get().member([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ExpressionResolutionContext>::make(planning_access); }()));
}
void ExpressionResolver::pop_resolution_context() const {
    auto current=current_context();fields_.get<4>().pop_back();current_context()->merge(*current);
}
bool ExpressionResolver::try_pop_single_pass_subtree_boundary(const Expression::Ptr &expression) const {
    if (!expression->get_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY)) return false;
    expression->unset_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY);
    return true;
}
void ExpressionResolver::preserve_tags(const Expression::Ptr &before, const Expression::Ptr &after) const {
    if (const auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(after))
        aggregate->aggregate_function()->copy_tags_from(*before);
    after->copy_tags_from(*before);
}
Expression::Ptr ExpressionResolver::resolve(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null expression resolution input");
    return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
        plan_logger()->log_expression_tree_resolution_event(expression, "Unresolved expression tree");
        if (try_pop_single_pass_subtree_boundary(expression)) return expression;
        push_resolution_context();
        Expression::Ptr result;
        if (CurrentAccess::get().cast<const NamedExpression>(expression)) result = resolve_named_expression(expression);
        else if (CurrentAccess::get().cast<const Literal>(expression)) result = expression;
        else if (const auto view_column = CurrentAccess::get().cast<const GetViewColumnByNameAndOrdinal>(expression)) {
            const auto candidates = get_name_scopes()->top()->find_attributes_by_name(view_column->col_name());
            if (view_column->expected_num_candidates() < 0 || candidates.size() != static_cast<size_t>(view_column->expected_num_candidates()))
                throw QueryCompilationErrors::incompatible_view_schema_change_error(view_column->view_name(), view_column->col_name(),
                    view_column->expected_num_candidates(), candidates, view_column->view_ddl());
            result = candidates.at(static_cast<size_t>(view_column->ordinal()));
        }
        else result = resolve_expression_generically_with_type_coercion(expression);
        preserve_tags(expression, result);
        pop_resolution_context();
        if (!result->resolved()) throw CatalystInternalError(
            "Failed to resolve expression in single-pass: " + result->sql(), result->origin());
        plan_logger()->log_expression_tree_resolution(expression, result);
        return result;
    });
}
Expression::Ptr ExpressionResolver::resolve_named_expression(const Expression::Ptr &expression) const {
    if (auto alias = CurrentAccess::get().cast<const Alias>(expression))
        return alias_resolver()->handle_resolved_alias(local_self<ExpressionResolver>(),alias);
    if (auto alias = CurrentAccess::get().cast<const UnresolvedAlias>(expression))
        return alias_resolver()->resolve(local_self<ExpressionResolver>(),alias);
    if (auto attribute = CurrentAccess::get().cast<const UnresolvedAttribute>(expression))
        return resolve_attribute(attribute);
    if (CurrentAccess::get().cast<const UnresolvedStar>(expression))
        throw ExplicitlyUnsupportedResolverFeature("Star outside of Project list");
    if (auto attribute = CurrentAccess::get().cast<const AttributeReference>(expression))
        return handle_resolved_attribute_reference(attribute);
    if (CurrentAccess::get().cast<const UnresolvedNamedLambdaVariable>(expression))
        throw ExplicitlyUnsupportedResolverFeature("Lambda variables");
    throw AnalysisException("UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE", "0A000",
        {{"feature", expression->node_name() + " expression resolution"}}, expression->origin(),
        "Unsupported single-pass named expression: " + expression->node_name());
}
Expression::Ptr ExpressionResolver::resolve_attribute(const PlanningBorrow<const UnresolvedAttribute> &attribute) const {
    try {
        current_context()->mark_attribute();
        const auto target = get_name_scopes()->top()->resolve_multipart_name(attribute->name_parts(), is_lca_enabled());
        auto candidate = target.pick_candidate(*attribute);
        if (is_lca_enabled() && target.lateral_attribute_reference) {
            get_name_scopes()->top()->lca_registry()->mark_attribute_laterally_referenced(*target.lateral_attribute_reference);
            candidate->set_tag_value(SINGLE_PASS_IS_LCA, std::monostate{});
            current_context()->mark_lateral_column_alias();
        }
        if (is_top_of_project_list() && target.alias_name)
            candidate = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access,candidate, *target.alias_name); }();
        if (auto named = CurrentAccess::get().cast<const NamedExpression>(candidate))
            return get_expression_id_assigner()->map_expression(named);
        return candidate;
    } catch (const AnalysisException &error) {
        throw AnalysisException(error.condition, error.sql_state, error.parameters, attribute->origin(), error.what());
    }
}
Expression::Ptr ExpressionResolver::handle_resolved_attribute_reference(
    const PlanningBorrow<const AttributeReference> &attribute) const {
    auto stripped = attribute;
    if (attribute->metadata().contains("__dataset_id") || attribute->metadata().contains("__col_position"))
        stripped = CurrentAccess::get().cast<const AttributeReference>(attribute->with_metadata(
            attribute->metadata().without({"__dataset_id", "__col_position"})));
    auto mapped = get_expression_id_assigner()->map_expression(stripped);
    if (!get_name_scopes()->top()->has_attribute_with_id(mapped->expr_id()))
        throw ExplicitlyUnsupportedResolverFeature("DataFrame missing attribute propagation");
    return mapped;
}
ResolvedProjectList ExpressionResolver::resolve_project_list(
    const std::vector<LogicalPlan::Named> &expressions, const LogicalPlan::Ptr &parent) const {
    auto context=[&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ExpressionResolutionContext>::make(planning_access); }();
    std::vector<LogicalPlan::Named> resolved;
    for (const auto &expression : expressions) {
        if (const auto star = CurrentAccess::get().cast<const UnresolvedStar>(expression)) {
            const auto expanded = resolve_star(*star);
            resolved.insert(resolved.end(), expanded.begin(), expanded.end());
            continue;
        }
        auto result = resolve_expression_tree_in_operator_impl(expression, parent);
        context->merge(*result.second);
        auto named = CurrentAccess::get().cast<const NamedExpression>(result.first);
        if (!named) throw CatalystInternalError("Project element lost NamedExpression", expression->origin());
        resolved.push_back(std::move(named));
    }
    return {std::move(resolved), context->has_aggregate_expressions_in_a_subtree(),
            context->has_attribute_in_a_subtree(), context->has_lateral_column_alias()};
}
Expression::Ptr ExpressionResolver::resolve_limit_expression(const Expression::Ptr &expression,
                                                             const LogicalPlan::Ptr &parent) const {
    return limit_expression_resolver()->resolve(resolve_expression_tree_in_operator(expression, parent));
}
Expression::Ptr ExpressionResolver::resolve_expression_generically_with_type_coercion(
    const Expression::Ptr &expression) const {
    auto with_children = with_resolved_children(expression, [&](const Expression::Ptr &child) { return resolve(child); });
    throw UnsupportedAnalysisPath("native type preparation in ExpressionResolver: " + with_children->node_name());
}
std::vector<PlanningBorrow<const NamedExpression>> ExpressionResolver::resolve_star(const UnresolvedStar &star) const {
    return CurrentOrigin::with_origin(star.origin(), [&] { return get_name_scopes()->top()->expand_star(star); });
}
} // namespace lemo::catalyst
