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
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/domain_join.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/replicate_rows.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_set_operations.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected decorrelation shape");return r;}
template<class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const std::exception&){bad=true;}check(bad,m);}
auto attr(const std::string &n){return std::make_shared<AttributeReference>(n,duckdb::LogicalType::INTEGER,true);}
auto lit(int n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
auto relation(LogicalPlan::Attributes a){return std::make_shared<LocalRelation>(std::move(a));}
auto outer(const AttributePtr &a){return std::make_shared<Project>(Names{a},relation({a}));}
auto outer_ref(const AttributePtr&a){return std::make_shared<OuterReference>(a);}
Expr comparison(std::shared_ptr<const BinaryComparison>e,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(e);}
Expr eq(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return comparison(std::make_shared<EqualTo>(a,b),s);}
Expr gt(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return comparison(std::make_shared<GreaterThan>(a,b),s);}
void no_outer(const Plan&p,const Expression::Children&conditions){check(!SubExprUtils::has_outer_references(*p),"outer references eliminated from inner ordinary tree");for(const auto&e:conditions)check(!SubExprUtils::contains_outer(*e),"outer wrappers stripped from returned conditions");}
size_t domains(const Plan&p){return p->collect<Plan>([](const Plan &n)->std::optional<Plan>{if(std::dynamic_pointer_cast<const DomainJoin>(n))return n;return {};}).size();}
void filters_and_projects(const DecorrelateInnerQueryServices&s){
 auto a=attr("a"),b=attr("b"),x=attr("x");auto input=relation({a,b});auto out=outer(x);
 auto condition=std::make_shared<And>(eq(outer_ref(x),a,s),eq(b,lit(1),s));
 auto result=DecorrelateInnerQuery::apply(std::make_shared<Project>(Names{b},std::make_shared<Filter>(condition,input)),out,s);
 no_outer(result.first,result.second);check(domains(result.first)==0 && result.second.size()==1,"unaggregated equality lifts without domain");
 auto p=as<Project>(result.first);check(p->output().size()==2 && p->output()[0]->expr_id()==b->expr_id() && p->output()[1]->expr_id()==a->expr_id(),"Project preserves output and missing join key");
 check(as<Filter>(p->child())->condition()->semantic_equals(*eq(b,lit(1),s)),"local predicate retained");
 auto projected=std::make_shared<Alias>(outer_ref(x),"correlated");auto projection=DecorrelateInnerQuery::apply(std::make_shared<Project>(Names{projected},input),out,s);
 no_outer(projection.first,projection.second);check(domains(projection.first)==1 && projection.first->output()[0]->expr_id()==projected->expr_id(),"outer Project generates domain and retains alias ExprId");
 auto collision=DecorrelateInnerQuery::apply(std::make_shared<Project>(Names{a},std::make_shared<Filter>(eq(outer_ref(a),a,s),input)),outer(a),s);
 check(collision.first->output()[0]->expr_id()!=a->expr_id(),"final dedup uses outer inputSet collision");
 check(DecorrelateInnerQuery::apply(input,out,s).first==input,"uncorrelated input identity preserved");
 rejects([&]{DecorrelateInnerQuery::apply(nullptr,out,s);},"null input rejected");
}
void aggregate_and_count(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 auto a=attr("a"),x=attr("x");auto input=relation({a});auto out=outer(x);
 auto count=std::make_shared<Alias>(cspark::bind_native_count(connection,a)->to_aggregate_expression(),"cnt");
 auto equal_filter=std::make_shared<Filter>(eq(outer_ref(x),a,s),input);
 auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Names{count},equal_filter);
 auto lifted=DecorrelateInnerQuery::apply(aggregate,out,s);no_outer(lifted.first,lifted.second);
 check(domains(lifted.first)==0 && as<Aggregate>(lifted.first)->grouping_expressions().size()==1,"safe equality becomes grouping key, not domain");
 auto non_equal=std::make_shared<Aggregate>(Expression::Children{},Names{count},std::make_shared<Filter>(gt(outer_ref(x),a,s),input));
 auto domain=DecorrelateInnerQuery::apply(non_equal,out,s);no_outer(domain.first,domain.second);
 check(domains(domain.first)==1 && bool(std::dynamic_pointer_cast<const Filter>(as<Aggregate>(domain.first)->child())),"non-equi aggregation retains Filter over DomainJoin");
 auto corrected=DecorrelateInnerQuery::apply(aggregate,out,s,true);no_outer(corrected.first,corrected.second);
 auto projected=as<Project>(corrected.first);auto left_domain=as<DomainJoin>(projected->child());
 check(dynamic_cast<const LeftOuter*>(left_domain->join_type().get()) && projected->output()[0]->expr_id()==count->expr_id(),"COUNT bug inserts left domain and preserves public output identity");
 auto correction=as<If>(as<Alias>(projected->project_list()[0])->child());
 check(as<Literal>(correction->true_value())->value()==duckdb::Value::BIGINT(0),"default supplied by real native Count binding");
 auto lowered=DecorrelateInnerQuery::rewrite_domain_joins(out,corrected.first,corrected.second,s.domain);
 check(domains(lowered)==0,"generated COUNT domain lowered through original domain rewrite");
 auto missing=s;missing.eval_aggregate_on_zero_tuples={};rejects([&]{DecorrelateInnerQuery::apply(aggregate,out,missing,true);},"missing empty aggregate service rejects instead of wrong result");
 auto distinct=DecorrelateInnerQuery::apply(std::make_shared<Distinct>(std::make_shared<Filter>(gt(outer_ref(x),a,s),input)),out,s);
 check(domains(distinct.first)==1,"Distinct uses aggregated decorrelation restriction");
 auto win=std::make_shared<Window>(Names{},Expression::Children{},SortOrder::Ordering{},std::make_shared<Filter>(gt(outer_ref(x),a,s),input));
 auto window=as<Window>(DecorrelateInnerQuery::apply(win,out,s).first);
 check(window->partition_spec().size()==1 && window->window_expressions().size()==1,"Window preserves missing key in output and partition");
 auto invalid_win=std::make_shared<Window>(Names{std::make_shared<Alias>(outer_ref(x),"bad")},Expression::Children{},SortOrder::Ordering{},input);
 rejects([&]{DecorrelateInnerQuery::apply(invalid_win,out,s);},"correlation in window expression itself rejected");
}
void joins_and_sets(const DecorrelateInnerQueryServices&s){
 auto a=attr("a"),b=attr("b"),x=attr("x"),y=attr("y");auto left=relation({a}),right=relation({b});auto out=outer(x);
 for(const auto&type:std::vector<JoinType::Ptr>{std::make_shared<Inner>(),std::make_shared<LeftOuter>(),std::make_shared<FullOuter>()}){
  auto condition=std::make_shared<And>(eq(a,b,s),gt(a,outer_ref(x),s));auto join=std::make_shared<Join>(left,right,type,condition);
  auto result=DecorrelateInnerQuery::apply(join,out,s);no_outer(result.first,result.second);auto next=as<Join>(result.first);
  check(bool(next->condition()) && domains(result.first)>=1,"correlated ON retained with generated domain");
  if(dynamic_cast<const FullOuter*>(type.get()))check(domains(result.first)==2,"FullOuter supplies domain on both sides");
  auto disabled=s;disabled.decorrelate_join_predicate_enabled=false;rejects([&]{DecorrelateInnerQuery::apply(join,out,disabled);},"disabled join predicate rewrite rejects correlated ON");
 }
 auto join=std::make_shared<Join>(left,right,std::make_shared<Inner>(),eq(a,outer_ref(x),s));auto equality=DecorrelateInnerQuery::apply(join,out,s);
 check(domains(equality.first)==0 && equality.second.size()==1 && as<Join>(equality.first)->condition(),"Inner equality preserved in ON and lifted as outer join condition");
 auto l=std::make_shared<Filter>(eq(a,outer_ref(x),s),left),r=std::make_shared<Filter>(eq(b,outer_ref(y),s),right);
 auto outer_both=std::make_shared<Project>(Names{x,y},relation({x,y}));
 for(int kind=0;kind<3;++kind){Plan set=kind==0?Plan(std::make_shared<Union>(l,r)):(kind==1?Plan(std::make_shared<Intersect>(l,r,false)):Plan(std::make_shared<Except>(l,r,true)));
  auto result=DecorrelateInnerQuery::apply(set,outer_both,s);no_outer(result.first,result.second);
  check(domains(result.first)==2 && result.first->children()[0]->output().size()==3 && result.first->children()[1]->output().size()==3,"each set branch gets same complete domain columns");
  auto lowered=DecorrelateInnerQuery::rewrite_domain_joins(outer_both,result.first,result.second,s.domain);check(domains(lowered)==0,"set domains map to outer inputs through original rewrite");
 }
}
// Planning descriptor only, never a native ROW_NUMBER execution provider.
class RowNumberMetadata final : public LeafExpression, public AggregateWindowFunction {
public:
 duckdb::LogicalType data_type() const override{return duckdb::LogicalType::BIGINT;}
 bool nullable() const override{return false;}
 std::string node_name() const override{return "RowNumberMetadataFixture";}
 std::string arg_string(size_t) const override{return {};}
 std::string code_arguments() const override{return {};}
 JsonFields json_fields() const override{return {};}
protected:
 bool same_parameters(const Expression&) const override{return true;}
 size_t parameter_hash() const override{return 0;}
 Ptr copy_with_children(Children) const override{return std::make_shared<RowNumberMetadata>();}
};
void limits_and_generate(const DecorrelateInnerQueryServices&s,duckdb::Connection &connection){
 auto a=attr("a"),x=attr("x");auto input=relation({a});auto out=outer(x);auto filter=std::make_shared<Filter>(eq(a,outer_ref(x),s),input);
 auto limit=Limit::apply(lit(2),filter);rejects([&]{DecorrelateInnerQuery::apply(limit,out,s);},"correlated per-domain Limit requires native row_number, no global fallback");
 rejects([&]{DecorrelateInnerQuery::apply(std::make_shared<Offset>(lit(1),filter),out,s);},"correlated Offset requires native row_number");
 auto metadata=s;metadata.row_number=[](auto partitions,auto orders){return std::make_shared<WindowExpression>(std::make_shared<RowNumberMetadata>(),std::make_shared<WindowSpecDefinition>(partitions,orders,std::make_shared<SpecifiedWindowFrame>(RowFrame,std::make_shared<UnboundedPreceding>(),std::make_shared<CurrentRow>())));};
 auto per_domain=DecorrelateInnerQuery::apply(limit,out,metadata);auto trimmed=as<Project>(per_domain.first);auto limited=as<Filter>(trimmed->child());auto window=as<Window>(limited->child());
 check(window->partition_spec().size()==1 && bool(std::dynamic_pointer_cast<const LessThanOrEqual>(limited->condition())),"source per-domain Limit window/filter structure");
 auto with_offset=Limit::apply(lit(2),std::make_shared<Offset>(lit(1),filter));
 rejects([&]{DecorrelateInnerQuery::apply(with_offset,out,metadata);},"offset plus limit cannot proceed without native addition");
 auto native_add=metadata;native_add.add_offset_limit=[&](Expr left,Expr right){return cspark::bind_native_binary_arithmetic(connection,std::make_shared<Add>(left,right));};
 auto range=as<Filter>(as<Project>(DecorrelateInnerQuery::apply(with_offset,out,native_add).first)->child());
 check(bool(std::dynamic_pointer_cast<const And>(range->condition())),"source Limit+Offset uses two native bounds and bound native addition");
 auto offset_only=as<Project>(DecorrelateInnerQuery::apply(std::make_shared<Offset>(lit(1),filter),out,metadata).first);
 check(bool(std::dynamic_pointer_cast<const GreaterThan>(as<Filter>(offset_only->child())->condition())),"source Offset row_number lower bound structure");
 auto invalid=metadata;invalid.row_number=[](auto,auto){return std::make_shared<WindowExpression>(std::make_shared<RowNumberMetadata>(),std::make_shared<WindowSpecDefinition>(Expression::Children{},SortOrder::Ordering{},std::make_shared<SpecifiedWindowFrame>(RowFrame,std::make_shared<UnboundedPreceding>(),std::make_shared<CurrentRow>())));};
 rejects([&]{DecorrelateInnerQuery::apply(limit,out,invalid);},"row_number factory cannot discard requested domain partition");
 auto outer_only=std::make_shared<Filter>(eq(outer_ref(x),lit(1),s),input);
 auto plain_limit=DecorrelateInnerQuery::apply(Limit::apply(lit(2),std::make_shared<Offset>(lit(1),outer_only)),out,s);
 auto plain_parts=Limit::unapply(*as<GlobalLimit>(plain_limit.first));
 check(plain_parts && as<Offset>(plain_parts->second)->offset_expr()->fast_equals(*lit(1)) &&
       as<Offset>(plain_parts->second)->child()==input && plain_limit.second.size()==1,"unpartitioned Limit preserves stripped nonzero Offset after outer-only predicate lift");
 auto no_partition=std::make_shared<Project>(Names{std::make_shared<Alias>(outer_ref(x),"x")},Limit::apply(lit(2),input));
 auto result=DecorrelateInnerQuery::apply(no_partition,out,s);check(domains(result.first)==1,"ordinary uncorrelated Limit below correlated Project remains legal");
 auto multiplier=std::make_shared<Literal>(duckdb::Value::BIGINT(1));
 auto generator=std::make_shared<ReplicateRows>(Expression::Children{multiplier,outer_ref(x)});auto generated=attr("generated");
 auto generate=std::make_shared<Generate>(generator,std::vector<int32_t>{0},false,std::optional<std::string>{},LogicalPlan::Attributes{generated},input);
 auto rewritten=DecorrelateInnerQuery::apply(generate,out,s);no_outer(rewritten.first,rewritten.second);check(domains(rewritten.first)==1,"Generate with no required child output replaces generator correlation");
 auto illegal=std::make_shared<Generate>(generator,std::vector<int32_t>{},false,std::optional<std::string>{},LogicalPlan::Attributes{generated},input);
 rejects([&]{DecorrelateInnerQuery::apply(illegal,out,s);},"Generate with required child output cannot host own correlation");
}
void zero_tuple_values(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 static_assert(!std::is_default_constructible_v<RewriteCorrelatedScalarSubquery>);
 auto a=attr("a");auto count=cspark::bind_native_count(connection,a)->to_aggregate_expression();
 auto count_plus=cspark::bind_native_binary_arithmetic(connection,std::make_shared<Add>(count,std::make_shared<Literal>(duckdb::Value::BIGINT(3))));
 auto plus=std::make_shared<Alias>(count_plus,"plus");auto sum=std::make_shared<Alias>(cspark::bind_native_sum(connection,a)->to_aggregate_expression(),"sum");auto seven=std::make_shared<Alias>(lit(7),"seven");auto grouping=std::make_shared<Alias>(a,"group");
 auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Names{plus,sum,seven,grouping},relation({a}));auto values=s.eval_aggregate_on_zero_tuples(*aggregate);
 check(as<Literal>(*values.get(*plus->to_attribute()))->value()==duckdb::Value::BIGINT(3),"count plus constant evaluated by DuckDB, no hardcoded COUNT correction");
 check(as<Literal>(*values.get(*sum->to_attribute()))->value().IsNull() && as<Literal>(*values.get(*grouping->to_attribute()))->value().IsNull(),"sum default and grouping alias become typed NULL");
 check(as<Literal>(*values.get(*seven->to_attribute()))->value()==duckdb::Value::INTEGER(7),"SPARK-43156 literal default retained");
 rejects([&]{RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate,{});},"missing evaluator cannot silently retain foldable default");
 auto invalid=[](const Expr&){return ConstantEvaluation::evaluated(duckdb::Value("wrong"));};rejects([&]{RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate,invalid);},"wrong native return type rejected");
}
}
int main(){try{duckdb::DuckDB db(nullptr);auto owner=std::make_shared<duckdb::Connection>(db);cspark::NativeSetOperationBackend backend(owner);DecorrelateInnerQueryServices s;
 s.domain.bind_comparison=[&](auto e){return backend.comparison(e);};s.eval_aggregate_on_zero_tuples=[&](const Aggregate&a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,[&](const Expr&e){return cspark::CatalystExpressionCompiler(*owner,AttributeSeq({})).evaluate_for_folding(e);});};
 filters_and_projects(s);aggregate_and_count(*owner,s);joins_and_sets(s);limits_and_generate(s,*owner);zero_tuple_values(*owner,s);
 std::cout<<"DecorrelateInnerQuery recursive and native zero-input contracts passed\n";return 0;
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
