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
#include "cspark/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "cspark/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_set_operations.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto v=std::dynamic_pointer_cast<const T>(p);check(bool(v),"unexpected predicate rewrite shape");return v;}
template<class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const std::exception&){bad=true;}check(bad,m);}
auto attr(const std::string&n,bool nullable=false,duckdb::LogicalType t=duckdb::LogicalType::INTEGER){return std::make_shared<AttributeReference>(n,t,nullable);}
auto relation(LogicalPlan::Attributes a){return std::make_shared<LocalRelation>(std::move(a));}
auto lit(int v){return std::make_shared<Literal>(duckdb::Value::INTEGER(v));}
std::vector<std::shared_ptr<const Join>> joins(const Plan&p){return p->collect<std::shared_ptr<const Join>>([](const Plan&n)->std::optional<std::shared_ptr<const Join>>{auto j=std::dynamic_pointer_cast<const Join>(n);if(j)return j;return {};});}
struct Fixture {
 std::shared_ptr<duckdb::Connection> connection;
 PredicateSubqueryRewriteOptions options;DecorrelateInnerQueryServices services;
 explicit Fixture(std::shared_ptr<duckdb::Connection>c):connection(std::move(c)){
  auto backend=std::make_shared<cspark::NativeSetOperationBackend>(connection);
  options.domain.bind_comparison=[backend](auto e){return backend->comparison(e);};options.first=[backend](auto e){return backend->first(e);};services.domain=options.domain;
  services.eval_aggregate_on_zero_tuples=[c=connection](const Aggregate&a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,[&](const Expr&e){return cspark::CatalystExpressionCompiler(*c,AttributeSeq({})).evaluate_for_folding(e);});};
 }
 Expr eq(Expr a,Expr b)const{return options.domain.bind_comparison(std::make_shared<EqualTo>(a,b));}
 auto in(Expr value,Plan sub,Expression::Children conditions={})const{
  auto query=std::make_shared<ListQuery>(sub,Expression::Children{},ExprId::new_expr_id(),1,conditions);
  return cspark::CatalystExpressionCompiler(*connection,AttributeSeq({})).bind_in_subquery(std::make_shared<InSubquery>(Expression::Children{value},query));
 }
 Plan rewrite(Plan p)const{return RewritePredicateSubquery(options).apply(p);}
};
void filters(Fixture&f){
 auto x=attr("x",true),a=attr("a",true),b=attr("b",true);auto left=relation({x}),right=relation({a,b});auto correlation=f.eq(x,b);auto in=f.in(x,right,{correlation});
 for(bool negated:{false,true}){
  Expr condition=negated?Expr(std::make_shared<Not>(in)):Expr(in);auto result=f.rewrite(std::make_shared<Filter>(condition,left));auto j=joins(result);check(j.size()==1,"one direct predicate join");
  check(negated?bool(dynamic_cast<const LeftAnti*>(j[0]->join_type().get())):bool(dynamic_cast<const LeftSemi*>(j[0]->join_type().get())),"IN and NOT IN direct semi/anti");
  check(result->output().size()==1&&result->output()[0]->expr_id()==x->expr_id(),"direct filter public output retained");
  if(negated){auto both=as<And>(*j[0]->condition());check(both->right()==correlation&&bool(std::dynamic_pointer_cast<const Or>(both->left())),"NOT IN makes value equality null-aware but leaves correlation ordinary");
   auto nullaware=as<Or>(both->left());auto equality=as<EqualTo>(nullaware->left());check(as<IsNull>(nullaware->right())->child()==equality,"same native equality reused by IsNull");
   for(auto values:std::vector<std::pair<duckdb::Value,duckdb::Value>>{{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::INTEGER(1)},{duckdb::Value::INTEGER(1),duckdb::Value(duckdb::LogicalType::INTEGER)},{duckdb::Value::INTEGER(1),duckdb::Value::INTEGER(2)}}){
    auto constants=nullaware->transform([&](const Expr&e)->std::optional<Expr>{if(e->fast_equals(*x))return std::make_shared<Literal>(values.first);if(e->fast_equals(*a))return std::make_shared<Literal>(values.second);return {};});
    const auto actual=cspark::CatalystExpressionCompiler(*f.connection,AttributeSeq({})).evaluate_constant(constants);check(actual==duckdb::Value::BOOLEAN(values.first.IsNull()||values.second.IsNull()),"native evaluation of actual generated NULL-aware condition");
   }
  }
 }
 auto sub=std::make_shared<Project>(Names{a},std::make_shared<Filter>(f.eq(a,std::make_shared<OuterReference>(x)),right));auto exists=std::make_shared<Exists>(sub,Expression::Children{x});
 for(bool negate:{false,true}){Expr predicate=negate?Expr(std::make_shared<Not>(exists)):Expr(exists);auto pulled=PullupCorrelatedPredicates(f.services).apply(std::make_shared<Filter>(predicate,left));auto result=f.rewrite(pulled);check(joins(result).size()==1,"real Pullup EXISTS chain");}
 auto no_sub=std::make_shared<Filter>(f.eq(x,lit(1)),left);check(f.rewrite(no_sub)==no_sub,"SPARK-34598 subquery-free filter unchanged");
 auto uncorrelated=std::make_shared<Exists>(relation({a}));auto raw=std::make_shared<Filter>(uncorrelated,left);check(f.rewrite(raw)==raw,"uncorrelated Exists not selected by predicate helper");
 check(SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(*in->query())&&!SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(*uncorrelated),"source helper recognizes ListQuery and only correlated Exists");
}
void value_contexts(Fixture&f){
 auto x=attr("x"),a=attr("a");auto left=relation({x}),right=relation({a});auto in=f.in(x,right);auto outer=std::make_shared<Project>(Names{std::make_shared<Alias>(in,"member")},left);
 auto result=as<Project>(f.rewrite(outer));auto j=joins(result);check(j.size()==1&&dynamic_cast<const ExistenceJoin*>(j[0]->join_type().get()),"qualified IN projection uses ExistenceJoin");
 auto exists=as<Attribute>(as<Alias>(result->project_list()[0])->child());check(!exists->nullable(),"existence marker is non-null");
 auto compound=std::make_shared<Filter>(std::make_shared<Or>(f.eq(x,lit(1)),std::make_shared<Not>(in)),left);auto nested=f.rewrite(compound);
 check(dynamic_cast<const ExistenceJoin*>(joins(nested)[0]->join_type().get())&&bool(std::dynamic_pointer_cast<const Or>(*joins(nested)[0]->condition())),"source nested NOT IN branch retained for qualified domain");
 auto nullable=f.in(attr("nullable",true),right);rejects([&]{f.rewrite(std::make_shared<Project>(Names{std::make_shared<Alias>(nullable,"unknown")},relation({as<Attribute>(nullable->values()[0])})));},"nullable value IN explicitly rejected instead of UNKNOWN to false");
 auto shared=f.in(x,left);auto nested_shared=std::make_shared<Filter>(std::make_shared<Or>(f.eq(x,lit(1)),std::make_shared<Not>(shared)),left);
 rejects([&]{f.rewrite(nested_shared);},"source nested NOT IN conflicting attribute path requires analyzed dedup");
 auto direct=f.rewrite(std::make_shared<Filter>(shared,left));check(joins(direct)[0]->right()->output()[0]->expr_id()!=x->expr_id(),"direct IN self-join duplicates aliased before equality");
 check(f.rewrite(result)==result,"rewritten projection identity");
}
void joins_and_aggregates(Fixture&f){
 auto x=attr("x"),r=attr("r"),a=attr("a");auto left=relation({x}),right=relation({r}),sub=relation({a});auto in=f.in(x,sub);
 auto joined=std::make_shared<Join>(left,right,std::make_shared<LeftOuter>(),in);auto result=f.rewrite(joined);auto all=joins(result);
 check(result->output().size()==2&&all.size()==2&&dynamic_cast<const LeftOuter*>(all[0]->join_type().get())&&dynamic_cast<const ExistenceJoin*>(all[1]->join_type().get()),"Join ON subquery lowers on referenced input and trims marker");
 auto disabled=f.options;disabled.decorrelate_predicate_subqueries_in_join_condition=false;check(RewritePredicateSubquery(disabled).apply(joined)==joined,"Join option leaves original plan");
 disabled=f.options;disabled.optimize_uncorrelated_in_subqueries_in_join_condition=false;check(RewritePredicateSubquery(disabled).apply(joined)==joined,"uncorrelated IN option respected");
 auto both=std::make_shared<Exists>(sub,Expression::Children{x,r},ExprId::new_expr_id(),Expression::Children{f.eq(x,a)});
 rejects([&]{f.rewrite(std::make_shared<Join>(left,right,std::make_shared<Inner>(),both));},"predicate referencing both Join inputs rejected");
 auto exists=std::make_shared<Exists>(sub,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{f.eq(x,a)});
 auto aggregate=std::make_shared<Aggregate>(Expression::Children{x},Names{std::make_shared<Alias>(exists,"has")},left);auto wrapped=as<Aggregate>(f.rewrite(aggregate));
 check(bool(std::dynamic_pointer_cast<const AggregateExpression>(as<Alias>(wrapped->aggregate_expressions()[0])->child())),"exists outside aggregate function wrapped in real native First");
 auto no_first=f.options;no_first.first={};rejects([&]{RewritePredicateSubquery(no_first).apply(aggregate);},"missing First service rejects required aggregate wrap");
 auto count=cspark::bind_native_count_star(*f.connection)->to_aggregate_expression();auto big=attr("big",false,duckdb::LogicalType::BIGINT);auto count_in=f.in(count,relation({big}));
 auto physical=std::make_shared<Aggregate>(Expression::Children{},Names{std::make_shared<Alias>(count_in,"has_count")},left);
 check(RewritePredicateSubquery::expr_contains_aggregate_in_subquery(*count_in),"source aggregate-in-IN detector");
 auto lowered=f.rewrite(physical);check(joins(lowered).size()==1,"PhysicalAggregation pre-transform lowers full aggregate IN");
 check(!AggregateExpression::contains_aggregate(**joins(lowered)[0]->condition()),"SPARK-50091 no aggregate function left in Join condition");
 rejects([&]{f.rewrite(nullptr);},"null plan rejected");
}
}
int main(){try{duckdb::DuckDB db(nullptr);Fixture f(std::make_shared<duckdb::Connection>(db));filters(f);value_contexts(f);joins_and_aggregates(f);std::cout<<"Predicate subquery source mechanisms and native qualification passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
