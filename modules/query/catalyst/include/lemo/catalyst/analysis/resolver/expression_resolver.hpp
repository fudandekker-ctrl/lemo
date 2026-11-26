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
#include "lemo/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/produces_unresolved_subtree.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolution_context.hpp"
#include "lemo/catalyst/analysis/resolver/resolved_project_list.hpp"
#include "lemo/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "lemo/catalyst/analysis/resolver/name_scope.hpp"
#include "lemo/catalyst/analysis/resolver/limit_expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_type_settings.hpp"
#include "lemo/catalyst/analysis/resolver/unary_minus_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/conditional_expression_resolver.hpp"
namespace lemo::catalyst {
class Resolver;
class FunctionResolution;
class PlanLogger;
class AliasResolver;
class ExpressionResolver : public execution::PlanningHeapObject,public TreeNodeResolver<Expression,Expression>,public ProducesUnresolvedSubtree {
    friend class TimezoneAwareExpressionResolver;
    friend class UnaryMinusResolver;
    friend class ConditionalExpressionResolver;
    using StoredBinder = typename FieldCodec<TypeCoercionResolver::Transformation>::Stored;
    using Parents=std::vector<cppgc::Member<const LogicalPlan>>;
    using Contexts=std::vector<cppgc::Member<const ExpressionResolutionContext>>;
    struct GCArgs{std::tuple<bool,bool,Parents,cppgc::Member<const ExpressionIdAssigner>,Contexts,cppgc::Member<const NameScopeStack>,cppgc::Member<const FunctionResolution>,cppgc::Member<const PlanLogger>,cppgc::Member<const AliasResolver>,cppgc::Member<const LimitExpressionResolver>,cppgc::Member<const TimezoneAwareExpressionResolver>,cppgc::Member<const TypeCoercionResolver>,StoredBinder,cppgc::Member<const UnaryMinusResolver>,cppgc::Member<const ConditionalExpressionResolver>> fields;};friend struct NodeFactory<ExpressionResolver>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const NameScopeStack>,PlanningBorrow<const FunctionResolution>,PlanningBorrow<const PlanLogger>,bool,ConstantEvaluator = {},ExpressionTypeSettings = {});
public:
    ExpressionResolver(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *)const override;
    Expression::Ptr resolve(const Expression::Ptr &)const override;
    Expression::Ptr resolve_expression_tree_in_operator(const Expression::Ptr &,const LogicalPlan::Ptr &)const;
    ResolvedProjectList resolve_project_list(const std::vector<LogicalPlan::Named> &,const LogicalPlan::Ptr &)const;
    PlanningBorrow<const NameScopeStack> get_name_scopes()const{auto access=CurrentAccess::get();return access.local(fields_.get<5>());}
    PlanningBorrow<const ExpressionIdAssigner> get_expression_id_assigner()const{auto access=CurrentAccess::get();return access.local(fields_.get<3>());}
    auto get_expression_resolution_context_stack()const{auto access=CurrentAccess::get();return FieldRead<Contexts>::read(access,fields_.get<4>());}
    std::optional<LogicalPlan::Ptr> get_parent_operator()const{auto access=CurrentAccess::get();if(fields_.get<2>().empty())return {};return access.local(fields_.get<2>().back());}
    Expression::Ptr resolve_expression_generically_with_type_coercion(const Expression::Ptr &)const;
    std::vector<PlanningBorrow<const NamedExpression>> resolve_star(const UnresolvedStar &)const;
    Expression::Ptr resolve_limit_expression(const Expression::Ptr &,const LogicalPlan::Ptr &)const;
    inline static const auto &SINGLE_PASS_SUBTREE_BOUNDARY=expression_resolver_tags::SINGLE_PASS_SUBTREE_BOUNDARY;
    inline static const auto &SINGLE_PASS_IS_LCA=expression_resolver_tags::SINGLE_PASS_IS_LCA;
private:
    using Context=PlanningBorrow<const ExpressionResolutionContext>;
    std::pair<Expression::Ptr,Context> resolve_expression_tree_in_operator_impl(const Expression::Ptr &,const LogicalPlan::Ptr &)const;
    Expression::Ptr resolve_expression_generically(const Expression::Ptr &)const;
    Expression::Ptr bind_native_expression(const Expression::Ptr &)const;
    Expression::Ptr resolve_named_expression(const Expression::Ptr &)const;
    Expression::Ptr resolve_attribute(const PlanningBorrow<const UnresolvedAttribute> &)const;
    Expression::Ptr handle_resolved_attribute_reference(const PlanningBorrow<const AttributeReference> &)const;
    void push_resolution_context()const;void pop_resolution_context()const;
    bool try_pop_single_pass_subtree_boundary(const Expression::Ptr &)const;
    void preserve_tags(const Expression::Ptr &,const Expression::Ptr &)const;
    bool is_lca_enabled()const{return fields_.get<0>();}bool is_top_of_project_list()const{return fields_.get<1>();}
    PlanningBorrow<const PlanLogger> plan_logger()const;
    PlanningBorrow<const AliasResolver> alias_resolver()const;
    PlanningBorrow<const LimitExpressionResolver> limit_expression_resolver()const;
    PlanningBorrow<const TimezoneAwareExpressionResolver> timezone_resolver()const;
    PlanningBorrow<const TypeCoercionResolver> type_coercion_resolver()const;
    PlanningBorrow<const UnaryMinusResolver> unary_minus_resolver()const;
    PlanningBorrow<const ConditionalExpressionResolver> conditional_expression_resolver()const;
    Context current_context()const{auto access=CurrentAccess::get();return access.local(fields_.get<4>().back());}
    mutable PlanningFields<bool,bool,Parents,cppgc::Member<const ExpressionIdAssigner>,Contexts,cppgc::Member<const NameScopeStack>,cppgc::Member<const FunctionResolution>,cppgc::Member<const PlanLogger>,cppgc::Member<const AliasResolver>,cppgc::Member<const LimitExpressionResolver>,cppgc::Member<const TimezoneAwareExpressionResolver>,cppgc::Member<const TypeCoercionResolver>,StoredBinder,cppgc::Member<const UnaryMinusResolver>,cppgc::Member<const ConditionalExpressionResolver>> fields_;
};
} // namespace lemo::catalyst
