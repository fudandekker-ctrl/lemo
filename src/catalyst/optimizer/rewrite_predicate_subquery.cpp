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
#include "lemo/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include <unordered_set>
namespace lemo::catalyst {
namespace {
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Exprs=Expression::Children;using Attrs=LogicalPlan::Attributes;using Names=Project::ProjectList;
bool relevant(const Expr &e){return SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(*e);}
std::optional<Expr> conjunction(const Exprs &e){std::optional<Expr> result;for(const auto &x:e)result=result?Expr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, *result,x); }()):x;return result;}
Exprs append(Exprs l,const Exprs&r){l.insert(l.end(),r.begin(),r.end());return l;}
Plan project_original(const Plan &original,Plan child){const auto output=original->output();return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Names(output.begin(),output.end()),std::move(child)); }();}
JoinHint hint(const std::shared_ptr<const HintInfo>&info){JoinHint h;if(info)h.right_hint=*info;return h;}
void collect_aggregates(const Expr&e,std::vector<PlanningBorrow<const AggregateExpression>>&out){if(auto a=CurrentAccess::get().cast<const AggregateExpression>(e))out.push_back(a);else for(const auto &child:e->children())collect_aggregates(child,out);}
}
bool RewritePredicateSubquery::expr_contains_aggregate_in_subquery(const Expression &expression){
 return expression.exists([](const Expr&e){const auto in=CurrentAccess::get().cast<const InSubquery>(e);return in&&[&] { const auto planning_range_0 = in->values(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),[](const Expr&v){return AggregateExpression::contains_aggregate(*v);}); }();});
}
bool RewritePredicateSubquery::exprs_contains_aggregate_in_subquery(const Exprs &expressions){return std::any_of(expressions.begin(),expressions.end(),[](const Expr&e){return expr_contains_aggregate_in_subquery(*e);});}
LogicalPlan::Ptr RewritePredicateSubquery::dedup_subquery(const Ptr &outer,const Ptr &sub,const std::optional<Exprs>&values,const std::optional<Expr>&condition){
 auto references=outer->output_set();if(values)references=references.united(AttributeSet::from_expressions(*values));const auto duplicates=references.intersect(sub->output_set());
 if(duplicates.empty())return sub;
 if(condition) {
  const auto conflicts=(*condition)->references().intersect(duplicates);
  if(!conflicts.empty()) {
   std::string attrs;
   for(const auto &a:conflicts.to_seq()){if(!attrs.empty())attrs+=",";attrs+=a->simple_string();}
   throw AnalysisException("_LEGACY_ERROR_TEMP_1212","",{{"conflictingAttrs",attrs},{"outerPlan",outer->tree_string()},{"subplan",sub->tree_string()}},
    CurrentOrigin::get(),"Found conflicting attributes "+attrs+" in the condition joining outer plan:\n"+outer->tree_string()+"and subplan:\n"+sub->tree_string());
  }
 }
 AttributeMap<PlanningBorrow<const Alias>>::Entries entries;
 for(const auto&a:duplicates.iterator())entries.emplace_back(a,[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, a,a->simple_string(25)); }());
 const AttributeMap<PlanningBorrow<const Alias>> aliases(std::move(entries));Names output;
 for(const auto&a:sub->output()){const auto replacement=aliases.get(*a);output.push_back(replacement?PlanningBorrow<const NamedExpression>(*replacement):PlanningBorrow<const NamedExpression>(a));}
 return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, output,sub); }();
}
LogicalPlan::Ptr RewritePredicateSubquery::domain(const Ptr &outer,const Ptr &sub,const std::optional<Expr>&condition)const{
 if(options_value().legacy_exists_in_incorrect_count_handling)return sub;
 if(!condition) {
  if(sub->exists([](const Ptr &p){return bool(CurrentAccess::get().cast<const DomainJoin>(p));}))
   throw std::invalid_argument("predicate domain rewrite requires pulled join condition");
  return sub;
 }
 return DecorrelateInnerQuery::rewrite_domain_joins(outer,sub,PredicateHelper::split_conjunctive_predicates(*condition),options_value().domain);
}
LogicalPlan::Ptr RewritePredicateSubquery::build_join(const Ptr&outer,const Ptr&sub,JoinType::Ptr type,const std::optional<Expr>&condition,const std::shared_ptr<const HintInfo>&info)const{
 return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, outer,dedup_subquery(outer,sub,{},condition),std::move(type),condition,hint(info)); }();
}
Expression::Children RewritePredicateSubquery::in_conditions(const InSubquery &in,const Ptr &sub,bool value_context)const{
 if(!in.binding_matches_input())throw std::invalid_argument("predicate IN requires analyzed native binding");
 const auto output=sub->output();if(in.values().empty()||in.values().size()>output.size()||in.query()->num_cols()!=static_cast<int32_t>(in.values().size()))throw std::invalid_argument("IN value/query widths do not match analyzed value domain");
 if(!options_value().domain.bind_comparison)throw std::invalid_argument("predicate IN requires native comparison binding");
 Exprs result;
 for(size_t i=0;i<in.values().size();++i){
  const auto request=[&] { auto access = CurrentAccess::get(); return NodeFactory<EqualTo>::make(access, in.values()[i],output[i]); }();auto equality=options_value().domain.bind_comparison(request);
  if(!equality||!dynamic_cast<const EqualTo*>([&] { const auto planning_checked_borrow = equality; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())||!equality->binding_matches_input()||!equality->left()->fast_equals(*request->left())||!equality->right()->fast_equals(*request->right()))throw std::invalid_argument("predicate equality binder changed comparison contract");
  // Comparison qualification is shared by filters and nullable value marks.
  (void)value_context; // Value contexts use a distinct nullable native MARK below.
  result.push_back(equality);
 }
 return result;
}
RewritePredicateSubquery::Rewritten RewritePredicateSubquery::rewrite_existential(const Exprs &expressions,const Ptr &plan)const{
 Ptr current=plan;Attrs introduced;Exprs rewritten;
 for(const auto&e:expressions)rewritten.push_back(e->transform_down_with_pruning([](const TreePatternBits&bits){return bits.contains_any_pattern({TreePattern::EXISTS_SUBQUERY,TreePattern::IN_SUBQUERY});},unknown_rule_id,[&](const Expr&node)->std::optional<Expr>{
  if(const auto exists=CurrentAccess::get().cast<const Exists>(node)){
   auto result=[&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, "exists",duckdb::LogicalType::BOOLEAN,false); }();auto condition=conjunction(exists->join_cond());
   current=build_join(current,domain(current,exists->plan(),condition),[&] { auto access = CurrentAccess::get(); return NodeFactory<ExistenceJoin>::make(access, result); }(),condition,exists->hint());introduced.push_back(result);return result;
  }
  const auto not_expr=CurrentAccess::get().cast<const Not>(node);const auto in=CurrentAccess::get().cast<const InSubquery>(not_expr?not_expr->child():node);
  if(!in)return {};
  auto access=CurrentAccess::get();
  auto result=NodeFactory<AttributeReference>::make(access,"in_mark",duckdb::LogicalType::BOOLEAN,true);
  auto sub=dedup_subquery(current,in->query()->plan(),in->values().to_vector());
  auto equalities=in_conditions(*in,sub,true);
  const auto comparisons=conjunction(equalities);
  const auto correlation=conjunction(in->query()->join_cond());
  // Correlation selects the RHS domain; UNKNOWN here excludes a candidate.
  // UNKNOWN from the IN comparison remains observable in the mark. Keep this
  // separation in the traversable expression tree, not hidden in JoinType.
  Expr condition=*comparisons;
  if(correlation)condition=NodeFactory<If>::make(access,*correlation,condition,
      NodeFactory<Literal>::make(access,duckdb::Value::BOOLEAN(false)));
  const auto domain_condition=conjunction(append(equalities,in->query()->join_cond()));
  current=NodeFactory<Join>::make(access,current,domain(current,sub,domain_condition),
      NodeFactory<NullableMarkJoin>::make(access,result),condition,hint(in->query()->hint()));
  introduced.push_back(result);
  return not_expr?Expr(NodeFactory<Not>::make(access,result)):Expr(result);
 }));
 return {conjunction(rewritten),current,introduced};
}
LogicalPlan::Ptr RewritePredicateSubquery::handle_unary(const PlanningBorrow<const UnaryNode>&unary)const{
 Ptr child=unary->child();Attrs introduced;
 auto updated=unary->map_expressions([&](const Expr&e){auto result=rewrite_existential({e},child);child=result.plan;introduced.insert(introduced.end(),result.attributes.begin(),result.attributes.end());if(!result.expression)throw std::logic_error("unary predicate rewrite lost expression");return *result.expression;})->with_new_children({child});
 const auto aggregate=CurrentAccess::get().cast<const Aggregate>(updated);if(!aggregate||!options_value().wrap_exists_in_aggregate_function)return updated;
 std::vector<PlanningBorrow<const AggregateExpression>> functions;for(const auto&e:aggregate->aggregate_expressions())collect_aggregates(e,functions);
 Attrs function_references;
 for(const auto&function:functions){const auto references=function->references();const auto attributes=references.to_seq();function_references.insert(function_references.end(),attributes.begin(),attributes.end());}
 Attrs wrap;
 for(const auto&a:introduced){bool referenced=false;for(const auto&e:aggregate->aggregate_expressions())if(e->references().contains(*a))referenced=true;
  const bool in_function=std::any_of(function_references.begin(),function_references.end(),[&](const auto&r){return r->fast_equals(*a);});if(referenced&&!in_function)wrap.push_back(a);}
 Names output;
 for(const auto&e:aggregate->aggregate_expressions()){
  auto replaced=e->transform_up([&](const Expr&node)->std::optional<Expr>{const auto a=CurrentAccess::get().cast<const Attribute>(node);if(!a)return {};
   if(std::none_of(wrap.begin(),wrap.end(),[&](const auto&r){return r->fast_equals(*a);}))return {};
   if(!options_value().first)throw std::invalid_argument("predicate aggregate existence needs native First binding");auto function=options_value().first(a);if(!function||!function->resolved())throw std::invalid_argument("invalid native First binding");return function->to_aggregate_expression();});
  auto name=CurrentAccess::get().cast<const NamedExpression>(replaced);if(!name)throw std::logic_error("predicate aggregate lost NamedExpression");output.push_back(name);
 }
 return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(),output,aggregate->child(),aggregate->hint()); }();
}
LogicalPlan::Ptr RewritePredicateSubquery::apply(const Ptr &plan)const{
 if(!plan)throw std::invalid_argument("null predicate subquery rewrite plan");
 return plan->transform_with_pruning([](const TreePatternBits&bits){return bits.contains_any_pattern({TreePattern::EXISTS_SUBQUERY,TreePattern::LIST_SUBQUERY});},unknown_rule_id,[&](const Ptr&p)->std::optional<Ptr>{
  if(const auto filter=CurrentAccess::get().cast<const Filter>(p);filter&&relevant(filter->condition())){
   Exprs with,without;for(const auto&c:PredicateHelper::split_conjunctive_predicates(filter->condition()))(relevant(c)?with:without).push_back(c);
   Ptr current=filter->child();if(const auto condition=conjunction(without))current=[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, *condition,current); }();
   for(const auto&predicate:with){const auto previous=current;const auto not_expr=CurrentAccess::get().cast<const Not>(predicate);const auto term=not_expr?not_expr->child():predicate;
    if(const auto exists=CurrentAccess::get().cast<const Exists>(term)){
     auto rewritten=rewrite_existential(exists->join_cond(),current);JoinType::Ptr type=not_expr?JoinType::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<LeftAnti>::make(access); }()):JoinType::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<LeftSemi>::make(access); }());
     current=project_original(previous,build_join(rewritten.plan,domain(rewritten.plan,exists->plan(),rewritten.expression),type,rewritten.expression,exists->hint()));
    }else if(const auto in=CurrentAccess::get().cast<const InSubquery>(term)){
     auto sub=dedup_subquery(current,in->query()->plan(),in->values().to_vector());auto equalities=in_conditions(*in,sub,false);
     auto rewritten=rewrite_existential(not_expr?equalities:append(equalities,in->query()->join_cond()),current);
     if(not_expr){if(!rewritten.expression)throw std::logic_error("NOT IN has no value equalities");auto conditions=PredicateHelper::split_conjunctive_predicates(*rewritten.expression);for(auto&c:conditions)c=[&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, c,[&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, c); }()); }();const auto final=conjunction(append(conditions,in->query()->join_cond()));
      current=[&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, rewritten.plan,domain(rewritten.plan,sub,final),[&] { auto access = CurrentAccess::get(); return NodeFactory<LeftAnti>::make(access); }(),final,hint(in->query()->hint())); }();
     }else current=project_original(previous,[&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, rewritten.plan,domain(rewritten.plan,sub,rewritten.expression),[&] { auto access = CurrentAccess::get(); return NodeFactory<LeftSemi>::make(access); }(),rewritten.expression,hint(in->query()->hint())); }());
    }else{auto rewritten=rewrite_existential({predicate},current);if(!rewritten.expression)throw std::logic_error("predicate filter lost expression");current=project_original(previous,[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, *rewritten.expression,rewritten.plan); }());}
   }return current;
  }
  if(const auto join=CurrentAccess::get().cast<const Join>(p);join&&join->condition()&&relevant(*join->condition())&&options_value().decorrelate_predicate_subqueries_in_join_condition){
   Exprs left,right,both;
   (*join->condition())->foreach([&](const Expr&e){bool use=false;if(const auto in=CurrentAccess::get().cast<const InSubquery>(e))use=in->query()->is_correlated()||options_value().optimize_uncorrelated_in_subqueries_in_join_condition;else if(const auto exists=CurrentAccess::get().cast<const Exists>(e))use=exists->is_correlated();if(!use)return;
    const auto references=e->references();const bool l=!references.intersect(join->left()->output_set()).empty(),r=!references.intersect(join->right()->output_set()).empty();if(l&&r)both.push_back(e);else if(l)left.push_back(e);else if(r)right.push_back(e);});
   if(!both.empty()) {
    std::string unsupported;
    for(const auto &e:both){if(!unsupported.empty())unsupported+=", ";unsupported+=e->sql();}
    throw AnalysisException("UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_CORRELATED_EXPRESSION_IN_JOIN_CONDITION","0A000",
     {{"subqueryExpression",unsupported}},CurrentOrigin::get(),"Correlated subqueries in the join predicate cannot reference both join inputs:\n"+unsupported);
   }
   if(left.empty()&&right.empty())return {};
   Expr condition=*join->condition();Ptr new_left=join->left(),new_right=join->right();
   const auto rewrite=[&](const Exprs&expressions,Ptr&input){for(const auto&e:expressions){auto result=rewrite_existential({e},input);if(!result.expression)throw std::logic_error("join predicate lost expression");condition=condition->transform([&](const Expr&node)->std::optional<Expr>{if(node->fast_equals(*e))return *result.expression;return {};});input=result.plan;}};
   rewrite(left,new_left);rewrite(right,new_right);return project_original(join,[&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, new_left,new_right,join->join_type(),condition,join->hint()); }());
  }
  if(exprs_contains_aggregate_in_subquery(p->expressions().to_vector()))if(const auto physical=PhysicalAggregation::unapply(p)){
   Names aggregates=physical->grouping_expressions;std::unordered_set<ExprId,ExprIdHash> ids;
   for(const auto&a:physical->aggregate_expressions){auto alias=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, a,"_aggregateexpression",a->result_id()); }();ids.insert(alias->expr_id());aggregates.push_back(alias);}
   Names result;
   for(const auto&e:physical->result_expressions){auto next=e->transform([&](const Expr&node)->std::optional<Expr>{const auto a=CurrentAccess::get().cast<const AttributeReference>(node);if(a&&ids.count(a->expr_id()))return a->with_name("_aggregateexpression");return {};});auto name=CurrentAccess::get().cast<const NamedExpression>(next);if(!name)throw std::logic_error("physical aggregation lost output");result.push_back(name);}
   return handle_unary([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, result,[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, Exprs(physical->grouping_expressions.begin(),physical->grouping_expressions.end()),aggregates,physical->child); }()); }());
  }
  if(const auto unary=CurrentAccess::get().cast<const UnaryNode>(p);unary&&[&] { const auto planning_range_0 = unary->expressions(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),relevant); }())return handle_unary(unary);
  return {};
 });
}
} // namespace lemo::catalyst
