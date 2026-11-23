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
#include "cspark/catalyst/analysis/resolver/expression_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/resolver/alias_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
namespace cspark::catalyst {
ExpressionResolver::ExpressionResolver(Resolver &resolver, std::shared_ptr<FunctionResolution> functions,
                                       PlanLogger &logger)
    : is_lca_enabled_(resolver.settings().name_scope.lateral_column_alias_implicit_enabled),
      scopes_(resolver.get_name_scopes()), function_resolution_(std::move(functions)), plan_logger_(logger),
      alias_resolver_(std::make_unique<AliasResolver>(*this)) {}
ExpressionResolver::~ExpressionResolver() = default;
Expression::Ptr ExpressionResolver::resolve_expression_tree_in_operator(
    const Expression::Ptr &expression, const LogicalPlan::Ptr &parent) {
    return resolve_expression_tree_in_operator_impl(expression, parent).first;
}
std::pair<Expression::Ptr, ExpressionResolver::Context>
ExpressionResolver::resolve_expression_tree_in_operator_impl(
    const Expression::Ptr &expression, const LogicalPlan::Ptr &parent) {
    if (!expression || !parent) throw std::invalid_argument("null expression analysis input");
    parent_operators_.push_back(parent);
    context_stack_.push_back(std::make_shared<ExpressionResolutionContext>());
    struct Pop {
        ExpressionResolver &self;
        ~Pop() { self.context_stack_.pop_back(); self.parent_operators_.pop_back(); }
    } pop{*this};
    auto result = resolve(expression);
    return {result, context_stack_.back()};
}
void ExpressionResolver::push_resolution_context() {
    if (context_stack_.empty() || parent_operators_.empty())
        throw CatalystInternalError("Expression resolution requires an operator context", CurrentOrigin::get());
    is_top_of_project_list_ = context_stack_.size() == 1 &&
        dynamic_cast<const Project *>(parent_operators_.back().get());
    context_stack_.push_back(std::make_shared<ExpressionResolutionContext>());
}
void ExpressionResolver::pop_resolution_context() {
    auto current = context_stack_.back(); context_stack_.pop_back();
    context_stack_.back()->merge(*current);
}
bool ExpressionResolver::try_pop_single_pass_subtree_boundary(const Expression::Ptr &expression) {
    if (!expression->get_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY)) return false;
    expression->unset_tag_value(SINGLE_PASS_SUBTREE_BOUNDARY);
    return true;
}
void ExpressionResolver::preserve_tags(const Expression::Ptr &before, const Expression::Ptr &after) {
    if (const auto *aggregate = dynamic_cast<const AggregateExpression *>(after.get()))
        aggregate->aggregate_function()->copy_tags_from(*before);
    after->copy_tags_from(*before);
}
Expression::Ptr ExpressionResolver::resolve(const Expression::Ptr &expression) {
    if (!expression) throw std::invalid_argument("null expression resolution input");
    return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
        plan_logger_.log_expression_tree_resolution_event(expression, "Unresolved expression tree");
        if (try_pop_single_pass_subtree_boundary(expression)) return expression;
        push_resolution_context();
        Expression::Ptr result;
        if (dynamic_cast<const NamedExpression *>(expression.get())) result = resolve_named_expression(expression);
        else if (dynamic_cast<const Literal *>(expression.get())) result = expression;
        else result = resolve_expression_generically_with_type_coercion(expression);
        preserve_tags(expression, result);
        pop_resolution_context();
        if (!result->resolved()) throw CatalystInternalError(
            "Failed to resolve expression in single-pass: " + result->sql(), result->origin());
        plan_logger_.log_expression_tree_resolution(expression, result);
        return result;
    });
}
Expression::Ptr ExpressionResolver::resolve_named_expression(const Expression::Ptr &expression) {
    if (auto alias = std::dynamic_pointer_cast<const Alias>(expression))
        return alias_resolver_->handle_resolved_alias(alias);
    if (auto alias = std::dynamic_pointer_cast<const UnresolvedAlias>(expression))
        return alias_resolver_->resolve(alias);
    if (auto attribute = std::dynamic_pointer_cast<const UnresolvedAttribute>(expression))
        return resolve_attribute(attribute);
    if (auto attribute = std::dynamic_pointer_cast<const AttributeReference>(expression))
        return handle_resolved_attribute_reference(attribute);
    if (dynamic_cast<const UnresolvedNamedLambdaVariable *>(expression.get()))
        throw ExplicitlyUnsupportedResolverFeature("Lambda variables");
    throw AnalysisException("UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE", "0A000",
        {{"feature", expression->node_name() + " expression resolution"}}, expression->origin(),
        "Unsupported single-pass named expression: " + expression->node_name());
}
Expression::Ptr ExpressionResolver::resolve_attribute(const std::shared_ptr<const UnresolvedAttribute> &attribute) {
    try {
        context_stack_.back()->has_attribute_in_a_subtree = true;
        const auto target = scopes_.top()->resolve_multipart_name(attribute->name_parts(), is_lca_enabled_);
        auto candidate = target.pick_candidate(*attribute);
        if (is_lca_enabled_ && target.lateral_attribute_reference) {
            scopes_.top()->lca_registry().mark_attribute_laterally_referenced(*target.lateral_attribute_reference);
            candidate->set_tag_value(SINGLE_PASS_IS_LCA, std::monostate{});
            context_stack_.back()->has_lateral_column_alias = true;
        }
        if (is_top_of_project_list_ && target.alias_name)
            candidate = std::make_shared<Alias>(candidate, *target.alias_name);
        if (auto named = std::dynamic_pointer_cast<const NamedExpression>(candidate))
            return expression_id_assigner_.map_expression(named);
        return candidate;
    } catch (const AnalysisException &error) {
        throw AnalysisException(error.condition, error.sql_state, error.parameters, attribute->origin(), error.what());
    }
}
Expression::Ptr ExpressionResolver::handle_resolved_attribute_reference(
    const std::shared_ptr<const AttributeReference> &attribute) {
    auto stripped = attribute;
    if (attribute->metadata().contains("__dataset_id") || attribute->metadata().contains("__col_position"))
        stripped = std::dynamic_pointer_cast<const AttributeReference>(attribute->with_metadata(
            attribute->metadata().without({"__dataset_id", "__col_position"})));
    auto mapped = expression_id_assigner_.map_expression(stripped);
    if (!scopes_.top()->has_attribute_with_id(mapped->expr_id()))
        throw ExplicitlyUnsupportedResolverFeature("DataFrame missing attribute propagation");
    return mapped;
}
ResolvedProjectList ExpressionResolver::resolve_project_list(
    const std::vector<LogicalPlan::Named> &expressions, const LogicalPlan::Ptr &parent) {
    ExpressionResolutionContext context;
    std::vector<LogicalPlan::Named> resolved;
    for (const auto &expression : expressions) {
        auto result = resolve_expression_tree_in_operator_impl(expression, parent);
        context.merge(*result.second);
        auto named = std::dynamic_pointer_cast<const NamedExpression>(result.first);
        if (!named) throw CatalystInternalError("Project element lost NamedExpression", expression->origin());
        resolved.push_back(std::move(named));
    }
    return {std::move(resolved), context.has_aggregate_expressions_in_a_subtree,
            context.has_attribute_in_a_subtree, context.has_lateral_column_alias};
}
Expression::Ptr ExpressionResolver::resolve_limit_expression(const Expression::Ptr &expression,
                                                             const LogicalPlan::Ptr &parent) {
    resolve_expression_tree_in_operator(expression, parent);
    throw UnsupportedAnalysisPath("LimitExpressionResolver native evaluation/validation");
}
Expression::Ptr ExpressionResolver::resolve_expression_generically_with_type_coercion(
    const Expression::Ptr &expression) {
    auto with_children = with_resolved_children(expression, [&](const Expression::Ptr &child) { return resolve(child); });
    throw UnsupportedAnalysisPath("native type preparation in ExpressionResolver: " + with_children->node_name());
}
std::vector<std::shared_ptr<const NamedExpression>> ExpressionResolver::resolve_star(const UnresolvedStar &star) {
    return scopes_.top()->expand_star(star);
}
} // namespace cspark::catalyst
