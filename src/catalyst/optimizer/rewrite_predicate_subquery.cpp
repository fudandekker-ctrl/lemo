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
#include "cspark/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include <unordered_set>
namespace cspark::catalyst {
namespace {
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Exprs=Expression::Children;using Attrs=LogicalPlan::Attributes;using Names=Project::ProjectList;
bool relevant(const Expr &e){return SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(*e);}
std::optional<Expr> conjunction(const Exprs &e){std::optional<Expr> result;for(const auto &x:e)result=result?Expr(std::make_shared<And>(*result,x)):x;return result;}
Exprs append(Exprs l,const Exprs&r){l.insert(l.end(),r.begin(),r.end());return l;}
Plan project_original(const Plan &original,Plan child){const auto output=original->output();return std::make_shared<Project>(Names(output.begin(),output.end()),std::move(child));}
JoinHint hint(const std::shared_ptr<const HintInfo>&info){JoinHint h;if(info)h.right_hint=*info;return h;}
void collect_aggregates(const Expr&e,std::vector<std::shared_ptr<const AggregateExpression>>&out){if(auto a=std::dynamic_pointer_cast<const AggregateExpression>(e))out.push_back(a);else for(const auto &child:e->children())collect_aggregates(child,out);}
}
bool RewritePredicateSubquery::expr_contains_aggregate_in_subquery(const Expression &expression){
 return expression.exists([](const Expr&e){const auto in=std::dynamic_pointer_cast<const InSubquery>(e);return in&&std::any_of(in->values().begin(),in->values().end(),[](const Expr&v){return AggregateExpression::contains_aggregate(*v);});});
}
bool RewritePredicateSubquery::exprs_contains_aggregate_in_subquery(const Exprs &expressions){return std::any_of(expressions.begin(),expressions.end(),[](const Expr&e){return expr_contains_aggregate_in_subquery(*e);});}
LogicalPlan::Ptr RewritePredicateSubquery::dedup_subquery(const Ptr &outer,const Ptr &sub,const std::optional<Exprs>&values,const std::optional<Expr>&condition){
 auto references=outer->output_set();if(values)references=references.united(AttributeSet::from_expressions(*values));const auto duplicates=references.intersect(sub->output_set());
 if(duplicates.empty())return sub;
 if(condition&&!(*condition)->references().intersect(duplicates).empty())throw std::invalid_argument("conflicting attributes in predicate subquery join condition");
 AttributeMap<std::shared_ptr<const Alias>>::Entries entries;
 for(const auto&a:duplicates.iterator())entries.emplace_back(a,std::make_shared<Alias>(a,a->simple_string(25)));
 const AttributeMap<std::shared_ptr<const Alias>> aliases(std::move(entries));Names output;
 for(const auto&a:sub->output()){const auto replacement=aliases.get(*a);output.push_back(replacement?std::shared_ptr<const NamedExpression>(*replacement):std::shared_ptr<const NamedExpression>(a));}
 return std::make_shared<Project>(output,sub);
}
LogicalPlan::Ptr RewritePredicateSubquery::domain(const Ptr &outer,const Ptr &sub,const std::optional<Expr>&condition)const{
 if(options_.legacy_exists_in_incorrect_count_handling)return sub;
 if(!condition)throw std::invalid_argument("predicate domain rewrite requires pulled join condition");
 return DecorrelateInnerQuery::rewrite_domain_joins(outer,sub,PredicateHelper::split_conjunctive_predicates(*condition),options_.domain);
}
LogicalPlan::Ptr RewritePredicateSubquery::build_join(const Ptr&outer,const Ptr&sub,JoinType::Ptr type,const std::optional<Expr>&condition,const std::shared_ptr<const HintInfo>&info)const{
 return std::make_shared<Join>(outer,dedup_subquery(outer,sub,{},condition),std::move(type),condition,hint(info));
}
Expression::Children RewritePredicateSubquery::in_conditions(const InSubquery &in,const Ptr &sub,bool value_context)const{
 if(!in.binding_matches_input())throw std::invalid_argument("predicate IN requires analyzed native binding");
 const auto output=sub->output();if(in.values().empty()||in.values().size()>output.size()||in.query()->num_cols()!=static_cast<int32_t>(in.values().size()))throw std::invalid_argument("IN value/query widths do not match analyzed value domain");
 if(!options_.domain.bind_comparison)throw std::invalid_argument("predicate IN requires native comparison binding");
 Exprs result;
 for(size_t i=0;i<in.values().size();++i){
  const auto request=std::make_shared<EqualTo>(in.values()[i],output[i]);auto equality=options_.domain.bind_comparison(request);
  if(!equality||!dynamic_cast<const EqualTo*>(equality.get())||!equality->binding_matches_input()||!equality->left()->fast_equals(*request->left())||!equality->right()->fast_equals(*request->right()))throw std::invalid_argument("predicate equality binder changed comparison contract");
  // ExistenceJoin is a non-null boolean. Without proof that comparison cannot
  // produce UNKNOWN it cannot stand in for an IN value in arbitrary expressions.
  if(value_context&&(in.values()[i]->nullable()||output[i]->nullable()||!equality->native_binding()->non_null_inputs_produce_non_null))throw std::invalid_argument("nullable IN value-context requires native three-valued mark semantics qualification");
  result.push_back(equality);
 }
 return result;
}
RewritePredicateSubquery::Rewritten RewritePredicateSubquery::rewrite_existential(const Exprs &expressions,const Ptr &plan)const{
 Ptr current=plan;Attrs introduced;Exprs rewritten;
 for(const auto&e:expressions)rewritten.push_back(e->transform_down_with_pruning([](const TreePatternBits&bits){return bits.contains_any_pattern({TreePattern::EXISTS_SUBQUERY,TreePattern::IN_SUBQUERY});},unknown_rule_id,[&](const Expr&node)->std::optional<Expr>{
  if(const auto exists=std::dynamic_pointer_cast<const Exists>(node)){
   auto result=std::make_shared<AttributeReference>("exists",duckdb::LogicalType::BOOLEAN,false);auto condition=conjunction(exists->join_cond());
   current=build_join(current,domain(current,exists->plan(),condition),std::make_shared<ExistenceJoin>(result),condition,exists->hint());introduced.push_back(result);return result;
  }
  const auto not_expr=std::dynamic_pointer_cast<const Not>(node);const auto in=std::dynamic_pointer_cast<const InSubquery>(not_expr?not_expr->child():node);
  if(!in)return {};
  auto result=std::make_shared<AttributeReference>("exists",duckdb::LogicalType::BOOLEAN,false);auto sub=dedup_subquery(current,in->query()->plan(),in->values());
  if(not_expr&&!sub->fast_equals(*in->query()->plan()))throw std::invalid_argument("nested NOT IN requires analyzed attribute-deduplicated inputs");
  auto equalities=in_conditions(*in,not_expr?in->query()->plan():sub,true);
  if(not_expr)for(auto&c:equalities)c=std::make_shared<Or>(c,std::make_shared<IsNull>(c));
  const auto condition=conjunction(append(equalities,in->query()->join_cond()));
  current=std::make_shared<Join>(current,domain(current,sub,condition),std::make_shared<ExistenceJoin>(result),condition,hint(in->query()->hint()));introduced.push_back(result);
  return not_expr?Expr(std::make_shared<Not>(result)):Expr(result);
 }));
 return {conjunction(rewritten),current,introduced};
}
LogicalPlan::Ptr RewritePredicateSubquery::handle_unary(const std::shared_ptr<const UnaryNode>&unary)const{
 Ptr child=unary->child();Attrs introduced;
 auto updated=unary->map_expressions([&](const Expr&e){auto result=rewrite_existential({e},child);child=result.plan;introduced.insert(introduced.end(),result.attributes.begin(),result.attributes.end());if(!result.expression)throw std::logic_error("unary predicate rewrite lost expression");return *result.expression;})->with_new_children({child});
 const auto aggregate=std::dynamic_pointer_cast<const Aggregate>(updated);if(!aggregate||!options_.wrap_exists_in_aggregate_function)return updated;
 std::vector<std::shared_ptr<const AggregateExpression>> functions;for(const auto&e:aggregate->aggregate_expressions())collect_aggregates(e,functions);
 Attrs function_references;
 for(const auto&function:functions){const auto references=function->references();const auto attributes=references.to_seq();function_references.insert(function_references.end(),attributes.begin(),attributes.end());}
 Attrs wrap;
 for(const auto&a:introduced){bool referenced=false;for(const auto&e:aggregate->aggregate_expressions())if(e->references().contains(*a))referenced=true;
  const bool in_function=std::any_of(function_references.begin(),function_references.end(),[&](const auto&r){return r->fast_equals(*a);});if(referenced&&!in_function)wrap.push_back(a);}
 Names output;
 for(const auto&e:aggregate->aggregate_expressions()){
  auto replaced=e->transform_up([&](const Expr&node)->std::optional<Expr>{const auto a=std::dynamic_pointer_cast<const Attribute>(node);if(!a)return {};
   if(std::none_of(wrap.begin(),wrap.end(),[&](const auto&r){return r->fast_equals(*a);}))return {};
   if(!options_.first)throw std::invalid_argument("predicate aggregate existence needs native First binding");auto function=options_.first(a);if(!function||!function->resolved())throw std::invalid_argument("invalid native First binding");return function->to_aggregate_expression();});
  auto name=std::dynamic_pointer_cast<const NamedExpression>(replaced);if(!name)throw std::logic_error("predicate aggregate lost NamedExpression");output.push_back(name);
 }
 return std::make_shared<Aggregate>(aggregate->grouping_expressions(),output,aggregate->child(),aggregate->hint());
}
LogicalPlan::Ptr RewritePredicateSubquery::apply(const Ptr &plan)const{
 if(!plan)throw std::invalid_argument("null predicate subquery rewrite plan");
 return plan->transform_with_pruning([](const TreePatternBits&bits){return bits.contains_any_pattern({TreePattern::EXISTS_SUBQUERY,TreePattern::LIST_SUBQUERY});},unknown_rule_id,[&](const Ptr&p)->std::optional<Ptr>{
  if(const auto filter=std::dynamic_pointer_cast<const Filter>(p);filter&&relevant(filter->condition())){
   Exprs with,without;for(const auto&c:PredicateHelper::split_conjunctive_predicates(filter->condition()))(relevant(c)?with:without).push_back(c);
   Ptr current=filter->child();if(const auto condition=conjunction(without))current=std::make_shared<Filter>(*condition,current);
   for(const auto&predicate:with){const auto previous=current;const auto not_expr=std::dynamic_pointer_cast<const Not>(predicate);const auto term=not_expr?not_expr->child():predicate;
    if(const auto exists=std::dynamic_pointer_cast<const Exists>(term)){
     auto rewritten=rewrite_existential(exists->join_cond(),current);JoinType::Ptr type=not_expr?JoinType::Ptr(std::make_shared<LeftAnti>()):JoinType::Ptr(std::make_shared<LeftSemi>());
     current=project_original(previous,build_join(rewritten.plan,domain(rewritten.plan,exists->plan(),rewritten.expression),type,rewritten.expression,exists->hint()));
    }else if(const auto in=std::dynamic_pointer_cast<const InSubquery>(term)){
     auto sub=dedup_subquery(current,in->query()->plan(),in->values());auto equalities=in_conditions(*in,sub,false);
     auto rewritten=rewrite_existential(not_expr?equalities:append(equalities,in->query()->join_cond()),current);
     if(not_expr){if(!rewritten.expression)throw std::logic_error("NOT IN has no value equalities");auto conditions=PredicateHelper::split_conjunctive_predicates(*rewritten.expression);for(auto&c:conditions)c=std::make_shared<Or>(c,std::make_shared<IsNull>(c));const auto final=conjunction(append(conditions,in->query()->join_cond()));
      current=std::make_shared<Join>(rewritten.plan,domain(rewritten.plan,sub,final),std::make_shared<LeftAnti>(),final,hint(in->query()->hint()));
     }else current=project_original(previous,std::make_shared<Join>(rewritten.plan,domain(rewritten.plan,sub,rewritten.expression),std::make_shared<LeftSemi>(),rewritten.expression,hint(in->query()->hint())));
    }else{auto rewritten=rewrite_existential({predicate},current);if(!rewritten.expression)throw std::logic_error("predicate filter lost expression");current=project_original(previous,std::make_shared<Filter>(*rewritten.expression,rewritten.plan));}
   }return current;
  }
  if(const auto join=std::dynamic_pointer_cast<const Join>(p);join&&join->condition()&&relevant(*join->condition())&&options_.decorrelate_predicate_subqueries_in_join_condition){
   Exprs left,right;bool both=false;
   (*join->condition())->foreach([&](const Expr&e){bool use=false;if(const auto in=std::dynamic_pointer_cast<const InSubquery>(e))use=in->query()->is_correlated()||options_.optimize_uncorrelated_in_subqueries_in_join_condition;else if(const auto exists=std::dynamic_pointer_cast<const Exists>(e))use=exists->is_correlated();if(!use)return;
    const auto references=e->references();const bool l=!references.intersect(join->left()->output_set()).empty(),r=!references.intersect(join->right()->output_set()).empty();if(l&&r)both=true;else if(l)left.push_back(e);else if(r)right.push_back(e);});
   if(both)throw std::invalid_argument("correlated predicate subquery references both join inputs");if(left.empty()&&right.empty())return {};
   Expr condition=*join->condition();Ptr new_left=join->left(),new_right=join->right();
   const auto rewrite=[&](const Exprs&expressions,Ptr&input){for(const auto&e:expressions){auto result=rewrite_existential({e},input);if(!result.expression)throw std::logic_error("join predicate lost expression");condition=condition->transform([&](const Expr&node)->std::optional<Expr>{if(node->fast_equals(*e))return *result.expression;return {};});input=result.plan;}};
   rewrite(left,new_left);rewrite(right,new_right);return project_original(join,std::make_shared<Join>(new_left,new_right,join->join_type(),condition,join->hint()));
  }
  if(exprs_contains_aggregate_in_subquery(p->expressions()))if(const auto physical=PhysicalAggregation::unapply(p)){
   Names aggregates=physical->grouping_expressions;std::unordered_set<ExprId,ExprIdHash> ids;
   for(const auto&a:physical->aggregate_expressions){auto alias=std::make_shared<Alias>(a,"_aggregateexpression",a->result_id());ids.insert(alias->expr_id());aggregates.push_back(alias);}
   Names result;
   for(const auto&e:physical->result_expressions){auto next=e->transform([&](const Expr&node)->std::optional<Expr>{const auto a=std::dynamic_pointer_cast<const AttributeReference>(node);if(a&&ids.count(a->expr_id()))return a->with_name("_aggregateexpression");return {};});auto name=std::dynamic_pointer_cast<const NamedExpression>(next);if(!name)throw std::logic_error("physical aggregation lost output");result.push_back(name);}
   return handle_unary(std::make_shared<Project>(result,std::make_shared<Aggregate>(Exprs(physical->grouping_expressions.begin(),physical->grouping_expressions.end()),aggregates,physical->child)));
  }
  if(const auto unary=std::dynamic_pointer_cast<const UnaryNode>(p);unary&&std::any_of(unary->expressions().begin(),unary->expressions().end(),relevant))return handle_unary(unary);
  return {};
 });
}
} // namespace cspark::catalyst
