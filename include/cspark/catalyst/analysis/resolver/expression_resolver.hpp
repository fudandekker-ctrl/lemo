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
#pragma once
#include "cspark/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/produces_unresolved_subtree.hpp"
#include "cspark/catalyst/analysis/resolver/expression_resolution_context.hpp"
#include "cspark/catalyst/analysis/resolver/resolved_project_list.hpp"
#include "cspark/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "cspark/catalyst/analysis/resolver/name_scope.hpp"
namespace cspark::catalyst {
class Resolver;
class FunctionResolution;
class PlanLogger;
class AliasResolver;
class ExpressionResolver : public TreeNodeResolver<Expression, Expression>,
                           public ProducesUnresolvedSubtree {
public:
    ExpressionResolver(Resolver &, std::shared_ptr<FunctionResolution>, PlanLogger &);
    ~ExpressionResolver();
    ExpressionResolver(const ExpressionResolver &) = delete;
    ExpressionResolver &operator=(const ExpressionResolver &) = delete;
    Expression::Ptr resolve(const Expression::Ptr &) override;
    Expression::Ptr resolve_expression_tree_in_operator(const Expression::Ptr &, const LogicalPlan::Ptr &);
    ResolvedProjectList resolve_project_list(const std::vector<LogicalPlan::Named> &, const LogicalPlan::Ptr &);
    NameScopeStack &get_name_scopes() { return scopes_; }
    ExpressionIdAssigner &get_expression_id_assigner() { return expression_id_assigner_; }
    auto &get_expression_resolution_context_stack() { return context_stack_; }
    std::optional<LogicalPlan::Ptr> get_parent_operator() const {
        if (parent_operators_.empty()) return {};
        return parent_operators_.back();
    }
    Expression::Ptr resolve_expression_generically_with_type_coercion(const Expression::Ptr &);
    std::vector<std::shared_ptr<const NamedExpression>> resolve_star(const UnresolvedStar &);
    Expression::Ptr resolve_limit_expression(const Expression::Ptr &, const LogicalPlan::Ptr &);
    inline static const auto &SINGLE_PASS_SUBTREE_BOUNDARY = expression_resolver_tags::SINGLE_PASS_SUBTREE_BOUNDARY;
    inline static const auto &SINGLE_PASS_IS_LCA = expression_resolver_tags::SINGLE_PASS_IS_LCA;
private:
    using Context = std::shared_ptr<ExpressionResolutionContext>;
    std::pair<Expression::Ptr, Context> resolve_expression_tree_in_operator_impl(
        const Expression::Ptr &, const LogicalPlan::Ptr &);
    Expression::Ptr resolve_named_expression(const Expression::Ptr &);
    Expression::Ptr resolve_attribute(const std::shared_ptr<const UnresolvedAttribute> &);
    Expression::Ptr handle_resolved_attribute_reference(const std::shared_ptr<const AttributeReference> &);
    void push_resolution_context();
    void pop_resolution_context();
    bool try_pop_single_pass_subtree_boundary(const Expression::Ptr &);
    void preserve_tags(const Expression::Ptr &, const Expression::Ptr &);
    const bool is_lca_enabled_;
    bool is_top_of_project_list_ = false;
    std::vector<LogicalPlan::Ptr> parent_operators_;
    ExpressionIdAssigner expression_id_assigner_;
    std::vector<Context> context_stack_;
    NameScopeStack &scopes_;
    const std::shared_ptr<FunctionResolution> function_resolution_;
    PlanLogger &plan_logger_;
    std::unique_ptr<AliasResolver> alias_resolver_;
};
} // namespace cspark::catalyst
