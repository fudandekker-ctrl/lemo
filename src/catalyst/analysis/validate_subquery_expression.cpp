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
#include "cspark/catalyst/analysis/validate_subquery_expression.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/sql_function_node.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/supports_subquery.hpp"
#include "cspark/catalyst/util/pretty_expression.hpp"
namespace cspark::catalyst {
namespace {
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
[[noreturn]] void fail(const std::string &condition, const Origin &origin, std::map<std::string,std::string> parameters = {}) {
    throw AnalysisException("UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY." + condition, "0A000", std::move(parameters), origin, condition);
}
std::string sql_expr(const Expr &e) { return std::string(1, '"') + to_pretty_sql(e) + '"'; }
std::string sql_exprs(const Expression::Children &expressions, const std::string &separator = ",") {
    std::string result;
    for (const auto &e : expressions) { if (!result.empty()) result += separator; result += sql_expr(e); }
    return result;
}
Plan clean_query(Plan plan) {
    for (;;) {
        if (const auto node = CurrentAccess::get().cast<const SubqueryAlias>(plan)) plan = node->child();
        else if (const auto node = CurrentAccess::get().cast<const SQLFunctionNode>(plan)) plan = node->child();
        else if (const auto node = CurrentAccess::get().cast<const Project>(plan)) plan = node->child();
        else if (const auto node = CurrentAccess::get().cast<const ResolvedHint>(plan)) plan = node->child();
        else return plan;
    }
}
}
void ValidateSubqueryExpression::apply(const Plan &plan, const PlanningBorrow<const SubqueryExpression<LogicalPlan>> &expr) const {
    if (!plan || !expr) throw std::invalid_argument("null subquery validation input");
    // Match source scope exactly: hasOuter searches the tree, but this check
    // examines expressions on the root of expr.plan only, for a Filter host.
    if (CurrentAccess::get().cast<const Filter>(plan) && SubExprUtils::has_outer_references(*expr->plan())) {
        for (const auto &expression : expr->plan()->expressions()) expression->foreach_up([&](const Expr &e) {
            if (const auto outer = CurrentAccess::get().cast<const OuterReference>(e)) {
                for (const auto &child : plan->children()) {
                    const auto output = child->output();
                    if (std::none_of(output.begin(), output.end(), [&](const auto &a) { return a->expr_id() == outer->expr_id(); })) fail("CORRELATED_COLUMN_NOT_FOUND", outer->origin(), {{"value",outer->name()}});
                }
            }
        });
    }
    if (const auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(expr)) {
        const auto &query = scalar->plan();
        if (query->output().size() != 1) throw AnalysisException("INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN", "42823",
            {{"number",std::to_string(query->output().size())}}, expr->origin(), "Scalar subquery must return one column");
        if (!scalar->outer_attrs().empty()) {
            if (!settings_value().scalar_subquery_use_single_join) {
                auto cleaned = clean_query(query);
                auto aggregate = CurrentAccess::get().cast<const Aggregate>(cleaned);
                if (const auto filter = CurrentAccess::get().cast<const Filter>(cleaned)) aggregate = CurrentAccess::get().cast<const Aggregate>(filter->child());
                if (aggregate) {
                    bool has_aggregate = false;
                    for (const auto &e : aggregate->expressions()) has_aggregate = has_aggregate || AggregateExpression::contains_aggregate(*e);
                    if (!has_aggregate) fail("MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY",expr->origin());
                    auto invalid = SubExprUtils::non_equivalent_groupby_cols(*query,*aggregate,settings_value().allow_group_by_column_equal_to_constant);
                    if (settings_value().legacy_scalar_group_by_non_equality) {
                        const auto groups = AttributeSet::from_expressions(aggregate->grouping_expressions());
                        Expression::Children refs;
                        for (const auto &e : scalar->outer_attrs()) { const auto attributes=e->references(); for (const auto &a : attributes.iterator()) refs.push_back(a); }
                        LogicalPlan::Attributes correlated;
                        for (const auto &e : SubExprUtils::get_correlated_predicates(*query)) { const auto attributes=e->references(); for (const auto &a : attributes.iterator()) {
                            if (std::none_of(refs.begin(),refs.end(),[&](const auto &r){return r->fast_equals(*a);})) correlated.push_back(a);
                        }}
                        const auto legacy = groups.difference(AttributeSet::from_expressions(Expression::Children(correlated.begin(),correlated.end())));
                        if (!invalid.empty() && legacy.empty() && settings_value().warning_sink) settings_value().warning_sink("Using legacy scalar subquery group-by correlation behavior; query may return wrong results");
                        const auto legacy_attributes = legacy.iterator();
                        invalid = ExpressionSet(Expression::Children(legacy_attributes.begin(), legacy_attributes.end()));
                    }
                    if (!invalid.empty()) {
                        std::string names;
                        for (const auto &e : invalid.iterator()) {
                            if (!names.empty()) names += ',';
                            const auto attribute = CurrentAccess::get().cast<const Attribute>(e);
                            names += attribute ? attribute->name() : e->simple_string();
                        }
                        fail("NON_CORRELATED_COLUMNS_IN_GROUP_BY",expr->origin(),{{"value",names}});
                    }
                } else if (!cleaned->max_rows() || *cleaned->max_rows() > 1) fail("MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY",expr->origin());
            }
            if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(plan)) {
                const auto contains = [&](const auto &expressions) { return std::any_of(expressions.begin(),expressions.end(),[&](const auto &e){return e->exists([&](const Expr &n){return n->semantic_equals(*expr);});}); };
                if (contains(aggregate->grouping_expressions()) && !contains(aggregate->aggregate_expressions())) fail("MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY",plan->origin());
            } else if (!CurrentAccess::get().cast<const Filter>(plan) && !CurrentAccess::get().cast<const Project>(plan) && !dynamic_cast<const SupportsSubquery *>(&*plan)) fail("UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY",plan->origin(),{{"treeNode",plan->tree_string()}});
        }
        check_correlations_in_subquery(query,true,false);
    } else if (const auto lateral = CurrentAccess::get().cast<const LateralSubquery>(expr)) {
        const auto join = CurrentAccess::get().cast<const LateralJoin>(plan);
        if (!join) throw std::logic_error("LateralSubquery validation requires LateralJoin host");
        if (!expr->deterministic() && (!join->left()->max_rows() || *join->left()->max_rows() > 1)) {
            const auto generator = CurrentAccess::get().cast<const Generate>(clean_query(join->right()->plan()));
            const bool one_row_udtf = generator && CurrentAccess::get().cast<const UserDefinedGenerator>(generator->generator()) && CurrentAccess::get().cast<const OneRowRelation>(generator->child()) && settings_value().optimize_one_row_relation_subquery;
            if (!one_row_udtf) fail("NON_DETERMINISTIC_LATERAL_SUBQUERIES",expr->origin(),{{"treeNode",plan->tree_string()}});
        }
        if (join->condition() && !(*join->condition())->deterministic()) fail("LATERAL_JOIN_CONDITION_NON_DETERMINISTIC",(*join->condition())->origin(),{{"condition",(*join->condition())->sql()}});
        check_correlations_in_subquery(expr->plan(),false,true);
    } else {
        if (!CurrentAccess::get().cast<const Filter>(plan) && !dynamic_cast<const SupportsSubquery *>(&*plan) && !CurrentAccess::get().cast<const Join>(plan) && !CurrentAccess::get().cast<const Project>(plan) && !CurrentAccess::get().cast<const Aggregate>(plan) && !CurrentAccess::get().cast<const Window>(plan)) fail("UNSUPPORTED_IN_EXISTS_SUBQUERY",expr->origin(),{{"treeNode",plan->tree_string()}});
        check_correlations_in_subquery(expr->plan());
    }
}
void ValidateSubqueryExpression::check_correlations_in_subquery(const Plan &sub, bool scalar, bool lateral) const {
    const bool framework = (settings_value().decorrelate_inner_query_enabled_for_exists_in || scalar || lateral) && settings_value().decorrelate_inner_query_enabled;
    const auto fail_outer = [](const Plan &p) {
        for (const auto &e : p->expressions()) if (SubExprUtils::contains_outer(*e)) fail("ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED",p->origin(),{{"treeNode",p->tree_string()}});
    };
    const auto invalid_outer = [&](const Plan &p) {
        Expression::Children outer;
        for (const auto &e : p->expressions()) {
            e->foreach([](const Expr &n) {
                if (const auto a = CurrentAccess::get().cast<const AggregateExpression>(n); a && SubExprUtils::contains_outer(*a) && !a->references().empty()) fail("AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES",a->origin(),{{"function",a->sql()}});
            });
            if (SubExprUtils::contains_outer(*e)) outer.push_back(SubExprUtils::strip_outer_reference(*e));
        }
        const bool can_host = bool(CurrentAccess::get().cast<const Filter>(p)) || (framework && (CurrentAccess::get().cast<const Project>(p) || CurrentAccess::get().cast<const Join>(p)));
        if (!can_host && !outer.empty()) fail("CORRELATED_REFERENCE",p->origin(),{{"sqlExprs",sql_exprs(outer)}});
    };
    std::function<void(const Plan &,bool,bool)> check;
    check = [&](const Plan &p, bool aggregated, bool allow) {
        if (!allow) fail_outer(p);
        const auto children = [&](bool next_aggregated,bool next_allow) {for (const auto &child:p->children()) check(child,next_aggregated,next_allow);};
        if (CurrentAccess::get().cast<const ResolvedHint>(p) || CurrentAccess::get().cast<const LeafNode>(p) || CurrentAccess::get().cast<const Repartition>(p) || CurrentAccess::get().cast<const SubqueryAlias>(p)) {children(aggregated,allow);return;}
        if (CurrentAccess::get().cast<const SQLFunctionNode>(p)) {children(aggregated,allow);return;}
        if (CurrentAccess::get().cast<const Union>(p) || CurrentAccess::get().cast<const SetOperation>(p)) {children(aggregated,allow && framework && settings_value().decorrelate_set_ops_enabled);return;}
        if (CurrentAccess::get().cast<const Project>(p) || CurrentAccess::get().cast<const Sort>(p) || CurrentAccess::get().cast<const RepartitionByExpression>(p) || CurrentAccess::get().cast<const LateralJoin>(p)) {invalid_outer(p);children(aggregated,allow);return;}
        if (const auto filter = CurrentAccess::get().cast<const Filter>(p)) {
            invalid_outer(p);
            Expression::Children unsupported;
            for (const auto &predicate:PredicateHelper::split_conjunctive_predicates(filter->condition())) if (SubExprUtils::contains_outer(*predicate) && !DecorrelateInnerQuery::can_pull_up_over_agg(predicate)) unsupported.push_back(predicate);
            if (aggregated && !framework && !unsupported.empty()) {
                std::string text;
                for(const auto &e:unsupported){if(!text.empty())text+='\n';text+=e->simple_string();}
                fail("CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE",p->origin(),{{"treeNode",text+"\n"+p->tree_string()}});
            }
            check(filter->child(),aggregated,allow);return;
        }
        if (CurrentAccess::get().cast<const Aggregate>(p) || CurrentAccess::get().cast<const Window>(p)) {invalid_outer(p);children(true,allow);return;}
        if (const auto distinct=CurrentAccess::get().cast<const Distinct>(p)) {check(distinct->child(),lateral,allow);return;}
        if (const auto join=CurrentAccess::get().cast<const Join>(p)) {
            invalid_outer(p);const auto &type=join->join_type();
            if(CurrentAccess::get().cast<const InnerLike>(type)){children(aggregated,allow);return;}
            if(CurrentAccess::get().cast<const LeftOuter>(type)||CurrentAccess::get().cast<const LeftSemi>(type)||CurrentAccess::get().cast<const LeftAnti>(type)||CurrentAccess::get().cast<const ExistenceJoin>(type)){check(join->left(),aggregated,allow);check(join->right(),aggregated,false);return;}
            if(CurrentAccess::get().cast<const RightOuter>(type)){check(join->left(),aggregated,false);check(join->right(),aggregated,allow);return;}
            children(aggregated,false);return;
        }
        if(const auto generate=CurrentAccess::get().cast<const Generate>(p);generate && !generate->required_child_output().empty()){invalid_outer(p);check(generate->child(),aggregated,allow);return;}
        if(const auto global=CurrentAccess::get().cast<const GlobalLimit>(p)) if(const auto limit=Limit::unapply(*global)){invalid_outer(p);check(limit->second,aggregated,allow && settings_value().decorrelate_limit_enabled);return;}
        if(const auto offset=CurrentAccess::get().cast<const Offset>(p)){invalid_outer(p);check(offset->child(),aggregated,allow && settings_value().decorrelate_offset_enabled);return;}
        if(CurrentAccess::get().cast<const WithCTE>(p)||CurrentAccess::get().cast<const CTERelationDef>(p)){children(aggregated,allow);return;}
        children(aggregated,false);
    };
    AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {check([&] { auto access = CurrentAccess::get(); return NodeFactory<BooleanSimplification>::make(access); }()->apply(sub),false,true);});
}
} // namespace cspark::catalyst
