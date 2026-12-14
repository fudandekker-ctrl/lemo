#include "gtest_runner.hpp"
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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "lemo/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class T,class U>auto as(const PlanningBorrow<U>&p){auto v=cast<const T>(p);check(bool(v),"unexpected predicate rewrite shape");return v;}
template<class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const std::invalid_argument&){bad=true;}check(bad,m);}
auto attr(const std::string&n,bool nullable=false,duckdb::LogicalType t=duckdb::LogicalType::INTEGER){return make<AttributeReference>(n,t,nullable);}
auto relation(LogicalPlan::Attributes a){return make<LocalRelation>(std::move(a));}
auto lit(int v){return make<Literal>(duckdb::Value::INTEGER(v));}
std::vector<PlanningBorrow<const Join>> joins(const Plan&p){return p->collect<PlanningBorrow<const Join>>([](const Plan&n)->std::optional<PlanningBorrow<const Join>>{auto j=cast<const Join>(n);if(j)return j;return {};});}
struct Fixture {
 std::shared_ptr<duckdb::Connection> connection;
 PredicateSubqueryRewriteOptions options;DecorrelateInnerQueryServices services;
 explicit Fixture(lemo::NativePlanningConnection lease):connection(lease.get()){
  auto backend=make<lemo::NativeSetOperationBackend>(lease);
  using Backend=PlanningBorrow<const lemo::NativeSetOperationBackend>;
  options.domain.bind_comparison=closure<CorrelationComparisonBinder>(backend,[](PlanningOwnerAccess &,const Backend &b,PlanningBorrow<const BinaryComparison> e){return b->comparison(e);});
  options.first=closure<decltype(options.first)>(backend,[](PlanningOwnerAccess &,const Backend &b,Expr e){return b->first(e);});services.domain=options.domain;
  auto evaluator=closure<ConstantEvaluator>(qualify_native(lease),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &c,const Expr &e){return lemo::CatalystExpressionCompiler(*c.get().get(),AttributeSeq({})).evaluate_for_folding(e);});
  services.eval_aggregate_on_zero_tuples=closure<decltype(services.eval_aggregate_on_zero_tuples)>(evaluator,[](PlanningOwnerAccess &,const ConstantEvaluator &eval,const Aggregate &a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,eval);});
 }
 Expr eq(Expr a,Expr b)const{return options.domain.bind_comparison(make<EqualTo>(a,b));}
 auto in(Expr value,Plan sub,Expression::Children conditions={})const{
  auto query=make<ListQuery>(sub,Expression::Children{},ExprId::new_expr_id(),1,conditions);
  return lemo::CatalystExpressionCompiler(*connection,AttributeSeq({})).bind_in_subquery(make<InSubquery>(Expression::Children{value},query));
 }
 Plan rewrite(Plan p)const{return make<RewritePredicateSubquery>(options)->apply(p);}
};
void filters(Fixture&f){
 auto x=attr("x",true),a=attr("a",true),b=attr("b",true);auto left=relation({x}),right=relation({a,b});auto correlation=f.eq(x,b);auto in=f.in(x,right,{correlation});
 for(bool negated:{false,true}){
  Expr condition=negated?Expr(make<Not>(in)):Expr(in);auto result=f.rewrite(make<Filter>(condition,left));auto j=joins(result);check(j.size()==1,"one direct predicate join");
  check(negated?bool(dynamic_cast<const LeftAnti*>(j.at(0)->join_type().operator->())):bool(dynamic_cast<const LeftSemi*>(j.at(0)->join_type().operator->())),"IN and NOT IN direct semi/anti");
  check(result->output().size()==1&&result->output().at(0)->expr_id()==x->expr_id(),"direct filter public output retained");
  if(negated){auto both=as<And>(j.at(0)->condition().value());check(both->right()==correlation&&bool(cast<const Or>(both->left())),"NOT IN makes value equality null-aware but leaves correlation ordinary");
   auto nullaware=as<Or>(both->left());auto equality=as<EqualTo>(nullaware->left());check(as<IsNull>(nullaware->right())->child()==equality,"same native equality reused by IsNull");
   for(auto values:std::vector<std::pair<duckdb::Value,duckdb::Value>>{{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::INTEGER(1)},{duckdb::Value::INTEGER(1),duckdb::Value(duckdb::LogicalType::INTEGER)},{duckdb::Value::INTEGER(1),duckdb::Value::INTEGER(2)}}){
    auto constants=nullaware->transform([&](const Expr&e)->std::optional<Expr>{if(e->fast_equals(*x))return make<Literal>(values.first);if(e->fast_equals(*a))return make<Literal>(values.second);return {};});
    const auto actual=lemo::CatalystExpressionCompiler(*f.connection,AttributeSeq({})).evaluate_constant(constants);check(actual==duckdb::Value::BOOLEAN(values.first.IsNull()||values.second.IsNull()),"native evaluation of actual generated NULL-aware condition");
   }
  }
 }
 auto sub=make<Project>(Names{a},make<Filter>(f.eq(a,make<OuterReference>(x)),right));auto exists=make<Exists>(sub,Expression::Children{x});
 for(bool negate:{false,true}){Expr predicate=negate?Expr(make<Not>(exists)):Expr(exists);auto pulled=make<PullupCorrelatedPredicates>(f.services)->apply(make<Filter>(predicate,left));auto result=f.rewrite(pulled);check(joins(result).size()==1,"real Pullup EXISTS chain");}
 auto no_sub=make<Filter>(f.eq(x,lit(1)),left);check(f.rewrite(no_sub)==no_sub,"SPARK-34598 subquery-free filter unchanged");
 auto uncorrelated=make<Exists>(relation({a}));auto raw=make<Filter>(uncorrelated,left);check(f.rewrite(raw)==raw,"uncorrelated Exists not selected by predicate helper");
 check(SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(*in->query())&&!SubqueryExpression<LogicalPlan>::has_in_or_correlated_exists_subquery(*uncorrelated),"source helper recognizes ListQuery and only correlated Exists");
}
void value_contexts(Fixture&f){
 auto x=attr("x"),a=attr("a");auto left=relation({x}),right=relation({a});auto in=f.in(x,right);auto outer=make<Project>(Names{make<Alias>(in,"member")},left);
 auto result=as<Project>(f.rewrite(outer));auto j=joins(result);check(j.size()==1&&dynamic_cast<const NullableMarkJoin*>(j.at(0)->join_type().operator->()),"IN projection uses nullable native mark");
 auto exists=as<Attribute>(as<Alias>(result->project_list()[0])->child());check(exists->nullable(),"membership marker retains UNKNOWN");
 auto compound=make<Filter>(make<Or>(f.eq(x,lit(1)),make<Not>(in)),left);auto nested=f.rewrite(compound);
 check(dynamic_cast<const NullableMarkJoin*>(joins(nested).at(0)->join_type().operator->())&&bool(cast<const EqualTo>(joins(nested).at(0)->condition().value())),"nested NOT IN retains nullable mark and outer negation");
 auto nullable=f.in(attr("nullable",true),right);auto nullable_plan=f.rewrite(make<Project>(Names{make<Alias>(nullable,"unknown")},relation({as<Attribute>(nullable->values()[0])})));
 check(bool(cast<const NullableMarkJoin>(joins(nullable_plan).at(0)->join_type())),"nullable value IN keeps a qualified three-valued mark");
 auto shared=f.in(x,left);auto nested_shared=make<Filter>(make<Or>(f.eq(x,lit(1)),make<Not>(shared)),left);
 auto shared_result=f.rewrite(nested_shared);check(joins(shared_result).at(0)->duplicate_resolved(),"nested quantified self-reference retains deduplicated inputs");
 auto direct=f.rewrite(make<Filter>(shared,left));check(joins(direct).at(0)->right()->output().at(0)->expr_id()!=x->expr_id(),"direct IN self-join duplicates aliased before equality");
 check(f.rewrite(result)==result,"rewritten projection identity");
}
void joins_and_aggregates(Fixture&f){
 auto x=attr("x"),r=attr("r"),a=attr("a");auto left=relation({x}),right=relation({r}),sub=relation({a});auto in=f.in(x,sub);
 auto joined=make<Join>(left,right,make<LeftOuter>(),in);auto result=f.rewrite(joined);auto all=joins(result);
 const auto output = result->output();
 const auto original = joined->output();
 check(output.size() == 2 && output.at(0)->fast_equals(*original.at(0)) && output.at(1)->fast_equals(*original.at(1)),
       "Join ON subquery keeps the original public output");
 check(all.size() == 2 && bool(cast<const LeftOuter>(all.at(0)->join_type())) &&
       bool(cast<const NullableMarkJoin>(all.at(1)->join_type())),
       "Join ON subquery lowers to a nullable mark under the outer join");
 const auto mark = cast<const NullableMarkJoin>(all.at(1)->join_type());
 const auto condition = all.at(0)->condition();
 check(all.at(0)->left() == all.at(1) && all.at(1)->left() == left && condition && (*condition)->fast_equals(*mark->exists()),
       "outer join ON consumes the nullable marker from the left input");
 auto disabled=f.options;disabled.decorrelate_predicate_subqueries_in_join_condition=false;check(make<RewritePredicateSubquery>(disabled)->apply(joined)==joined,"Join option leaves original plan");
 disabled=f.options;disabled.optimize_uncorrelated_in_subqueries_in_join_condition=false;check(make<RewritePredicateSubquery>(disabled)->apply(joined)==joined,"uncorrelated IN option respected");
 auto both=make<Exists>(sub,Expression::Children{x,r},ExprId::new_expr_id(),Expression::Children{f.eq(x,a)});
 bool source_error=false;
 try { f.rewrite(make<Join>(left,right,make<Inner>(),both)); }
 catch(const AnalysisException &error) {
  source_error=error.condition=="UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_CORRELATED_EXPRESSION_IN_JOIN_CONDITION" &&
   error.sql_state=="0A000" && error.parameters.at("subqueryExpression")==both->sql();
 }
 check(source_error,"both-input correlation retains source category, SQLSTATE and actual expression parameter");
 auto exists=make<Exists>(sub,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{f.eq(x,a)});
 auto aggregate=make<Aggregate>(Expression::Children{x},Names{make<Alias>(exists,"has")},left);auto wrapped=as<Aggregate>(f.rewrite(aggregate));
 check(bool(cast<const AggregateExpression>(as<Alias>(wrapped->aggregate_expressions().at(0))->child())),"exists outside aggregate function wrapped in real native First");
 auto no_first=f.options;no_first.first={};rejects([&]{make<RewritePredicateSubquery>(no_first)->apply(aggregate);},"missing First service rejects required aggregate wrap");
 auto count=lemo::bind_native_count_star(*f.connection)->to_aggregate_expression();auto big=attr("big",false,duckdb::LogicalType::BIGINT);auto count_in=f.in(count,relation({big}));
 auto physical=make<Aggregate>(Expression::Children{},Names{make<Alias>(count_in,"has_count")},left);
 check(RewritePredicateSubquery::expr_contains_aggregate_in_subquery(*count_in),"source aggregate-in-IN detector");
 auto lowered=f.rewrite(physical);check(joins(lowered).size()==1,"PhysicalAggregation pre-transform lowers full aggregate IN");
 check(!AggregateExpression::contains_aggregate(*joins(lowered).at(0)->condition().value()),"SPARK-50091 no aggregate function left in Join condition");
 rejects([&]{f.rewrite(nullptr);},"null plan rejected");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        duckdb::DuckDB db(nullptr);Fixture f(lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db)));
        scenario(f);
    });
}
} // namespace

TEST(PredicateSubqueryRewrite, Filters) {
    with_fixture([](auto &f) { filters(f); });
}

TEST(PredicateSubqueryRewrite, ValueContexts) {
    with_fixture([](auto &f) { value_contexts(f); });
}

TEST(PredicateSubqueryRewrite, JoinsAndAggregates) {
    with_fixture([](auto &f) { joins_and_aggregates(f); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
