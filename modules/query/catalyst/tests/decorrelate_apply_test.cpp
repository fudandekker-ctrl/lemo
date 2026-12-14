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
#include "lemo/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/replicate_rows.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "planner_conf_fixture.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace lemo::catalyst;using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class T,class U>auto as(const PlanningBorrow<U>&p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected decorrelation shape");return r;}
template<class Error=std::invalid_argument,class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const Error&){bad=true;}check(bad,m);}
auto attr(const std::string &n){return make<AttributeReference>(n,duckdb::LogicalType::INTEGER,true);}
auto lit(int n){return make<Literal>(duckdb::Value::INTEGER(n));}
auto relation(LogicalPlan::Attributes a){return make<LocalRelation>(std::move(a));}
auto outer(const AttributePtr &a){return make<Project>(Names{a},relation({a}));}
auto outer_ref(const AttributePtr&a){return make<OuterReference>(a);}
Expr comparison(PlanningBorrow<const BinaryComparison>e,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(e);}
Expr eq(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return comparison(make<EqualTo>(a,b),s);}
Expr gt(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return comparison(make<GreaterThan>(a,b),s);}
void no_outer(const Plan&p,const Expression::Children&conditions){check(!SubExprUtils::has_outer_references(*p),"outer references eliminated from inner ordinary tree");for(const auto&e:conditions)check(!SubExprUtils::contains_outer(*e),"outer wrappers stripped from returned conditions");}
size_t domains(const Plan&p){return p->collect<Plan>([](const Plan &n)->std::optional<Plan>{if(planning_cast<const DomainJoin>(n))return n;return {};}).size();}
void filters_and_projects(const DecorrelateInnerQueryServices&s){
 auto a=attr("a"),b=attr("b"),x=attr("x");auto input=relation({a,b});auto out=outer(x);
 auto condition=make<And>(eq(outer_ref(x),a,s),eq(b,lit(1),s));
 auto result=DecorrelateInnerQuery::apply(make<Project>(Names{b},make<Filter>(condition,input)),out,s);
 no_outer(result.first,result.second);check(domains(result.first)==0 && result.second.size()==1,"unaggregated equality lifts without domain");
 auto p=as<Project>(result.first);check(p->output().size()==2 && p->output().at(0)->expr_id()==b->expr_id() && p->output().at(1)->expr_id()==a->expr_id(),"Project preserves output and missing join key");
 check(as<Filter>(p->child())->condition()->semantic_equals(*eq(b,lit(1),s)),"local predicate retained");
 auto projected=make<Alias>(outer_ref(x),"correlated");auto projection=DecorrelateInnerQuery::apply(make<Project>(Names{projected},input),out,s);
 no_outer(projection.first,projection.second);check(domains(projection.first)==1 && projection.first->output().at(0)->expr_id()==projected->expr_id(),"outer Project generates domain and retains alias ExprId");
 auto collision=DecorrelateInnerQuery::apply(make<Project>(Names{a},make<Filter>(eq(outer_ref(a),a,s),input)),outer(a),s);
 check(collision.first->output().at(0)->expr_id()!=a->expr_id(),"final dedup uses outer inputSet collision");
 check(DecorrelateInnerQuery::apply(input,out,s).first==input,"uncorrelated input identity preserved");
 rejects([&]{DecorrelateInnerQuery::apply(nullptr,out,s);},"null input rejected");
}
void aggregate_and_count(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 auto a=attr("a"),x=attr("x");auto input=relation({a});auto out=outer(x);
 auto count=make<Alias>(lemo::bind_native_count(connection,a)->to_aggregate_expression(),"cnt");
 auto equal_filter=make<Filter>(eq(outer_ref(x),a,s),input);
 auto aggregate=make<Aggregate>(Expression::Children{},Names{count},equal_filter);
 auto lifted=DecorrelateInnerQuery::apply(aggregate,out,s);no_outer(lifted.first,lifted.second);
 check(domains(lifted.first)==0 && as<Aggregate>(lifted.first)->grouping_expressions().size()==1,"safe equality becomes grouping key, not domain");
 auto non_equal=make<Aggregate>(Expression::Children{},Names{count},make<Filter>(gt(outer_ref(x),a,s),input));
 auto domain=DecorrelateInnerQuery::apply(non_equal,out,s);no_outer(domain.first,domain.second);
 check(domains(domain.first)==1 && bool(planning_cast<const Filter>(as<Aggregate>(domain.first)->child())),"non-equi aggregation retains Filter over DomainJoin");
 auto corrected=DecorrelateInnerQuery::apply(aggregate,out,s,true);no_outer(corrected.first,corrected.second);
 auto projected=as<Project>(corrected.first);auto left_domain=as<DomainJoin>(projected->child());
 check(dynamic_cast<const LeftOuter*>(&*left_domain->join_type()) && projected->output().at(0)->expr_id()==count->expr_id(),"COUNT bug inserts left domain and preserves public output identity");
 auto correction=as<If>(as<Alias>(projected->project_list()[0])->child());
 check(as<Literal>(correction->true_value())->value()==duckdb::Value::BIGINT(0),"default supplied by real native Count binding");
 const auto parent = make<Project>(Names{count->to_attribute()}, aggregate);
 const auto rebuilt = as<Project>(DecorrelateInnerQuery::apply(parent, out, s, true).first);
 check(!count->nullable() && rebuilt->project_list()[0]->nullable() &&
       rebuilt->project_list()[0]->expr_id() == count->expr_id() &&
       rebuilt->child()->output().at(0)->nullable(),
       "parent Project must keep the COUNT identity and use its corrected nullable input");
 auto ordered_count=make<SortOrder>(count->to_attribute(),SortDirection::ascending(),NullOrdering::nulls_first());
 auto count_window=make<Window>(Names{},Expression::Children{},SortOrder::Ordering{ordered_count},aggregate);
 auto corrected_window=as<Window>(DecorrelateInnerQuery::apply(count_window,out,s,true).first);
 check(corrected_window->order_spec()[0]->child()->nullable() &&
       corrected_window->order_spec()[0]->child()->semantic_equals(*count->to_attribute()),
       "Window ORDER retains COUNT identity and corrected nullable input");
 auto count_sort=make<Sort>(SortOrder::Ordering{ordered_count},true,aggregate);
 auto corrected_sort=as<Sort>(DecorrelateInnerQuery::apply(count_sort,out,s,true).first);
 check(corrected_sort->order()[0]->child()->nullable() &&
       corrected_sort->order()[0]->child()->semantic_equals(*count->to_attribute()),
       "Sort ORDER retains COUNT identity and corrected nullable input");
 auto lowered=DecorrelateInnerQuery::rewrite_domain_joins(out,corrected.first,corrected.second,s.domain);
 check(domains(lowered)==0,"generated COUNT domain lowered through original domain rewrite");
 auto missing=s;missing.eval_aggregate_on_zero_tuples={};rejects([&]{DecorrelateInnerQuery::apply(aggregate,out,missing,true);},"missing empty aggregate service rejects instead of wrong result");
 auto distinct=DecorrelateInnerQuery::apply(make<Distinct>(make<Filter>(gt(outer_ref(x),a,s),input)),out,s);
 check(domains(distinct.first)==1,"Distinct uses aggregated decorrelation restriction");
 auto win=make<Window>(Names{},Expression::Children{},SortOrder::Ordering{},make<Filter>(gt(outer_ref(x),a,s),input));
 auto window=as<Window>(DecorrelateInnerQuery::apply(win,out,s).first);
 check(window->partition_spec().size()==1 && window->window_expressions().empty() &&
     window->output().size()==window->child()->output().size(),
     "Window partitions by the domain key and forwards it once from the child");
 auto invalid_win=make<Window>(Names{make<Alias>(outer_ref(x),"bad")},Expression::Children{},SortOrder::Ordering{},input);
 rejects([&]{DecorrelateInnerQuery::apply(invalid_win,out,s);},"correlation in window expression itself rejected");
}
void joins_and_sets(const DecorrelateInnerQueryServices&s){
 auto a=attr("a"),b=attr("b"),x=attr("x"),y=attr("y");auto left=relation({a}),right=relation({b});auto out=outer(x);
 for(const auto&type:std::vector<JoinType::Ptr>{make<Inner>(),make<LeftOuter>(),make<FullOuter>()}){
  auto condition=make<And>(eq(a,b,s),gt(a,outer_ref(x),s));auto join=make<Join>(left,right,type,condition);
  auto result=DecorrelateInnerQuery::apply(join,out,s);no_outer(result.first,result.second);auto next=as<Join>(result.first);
  check(bool(next->condition()) && domains(result.first)>=1,"correlated ON retained with generated domain");
  if(dynamic_cast<const FullOuter*>(&*type))check(domains(result.first)==2,"FullOuter supplies domain on both sides");
  auto disabled=s;disabled.decorrelate_join_predicate_enabled=false;rejects([&]{DecorrelateInnerQuery::apply(join,out,disabled);},"disabled join predicate rewrite rejects correlated ON");
 }
 auto join=make<Join>(left,right,make<Inner>(),eq(a,outer_ref(x),s));auto equality=DecorrelateInnerQuery::apply(join,out,s);
 check(domains(equality.first)==0 && equality.second.size()==1 && as<Join>(equality.first)->condition(),"Inner equality preserved in ON and lifted as outer join condition");
 auto l=make<Filter>(eq(a,outer_ref(x),s),left),r=make<Filter>(eq(b,outer_ref(y),s),right);
 auto outer_both=make<Project>(Names{x,y},relation({x,y}));
 for(int kind=0;kind<3;++kind){Plan set=kind==0?Plan(make<Union>(l,r)):(kind==1?Plan(make<Intersect>(l,r,false)):Plan(make<Except>(l,r,true)));
  auto result=DecorrelateInnerQuery::apply(set,outer_both,s);no_outer(result.first,result.second);
  check(domains(result.first)==2 && result.first->children()[0]->output().size()==3 && result.first->children()[1]->output().size()==3,"each set branch gets same complete domain columns");
  auto lowered=DecorrelateInnerQuery::rewrite_domain_joins(outer_both,result.first,result.second,s.domain);check(domains(lowered)==0,"set domains map to outer inputs through original rewrite");
 }
}
// Planning descriptor only, never a native ROW_NUMBER execution provider.
class RowNumberMetadata final : public LeafExpression, public AggregateWindowFunction {
 struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<RowNumberMetadata>;
 static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),prepare_children(access,{}),{}};}
public:
 RowNumberMetadata(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{LeafExpression::Trace(v);AggregateWindowFunction::Trace(v);fields_.Trace(v);}
 duckdb::LogicalType data_type() const override{return duckdb::LogicalType::BIGINT;}
 bool nullable() const override{return false;}
 std::string node_name() const override{return "RowNumberMetadataFixture";}
 std::string arg_string(int32_t) const override{return {};}
 std::string code_arguments() const override{return {};}
 JsonFields json_fields() const override{return {};}
protected:
 bool same_parameters(const Expression&) const override{return true;}
 size_t parameter_hash() const override{return 0;}
 Ptr copy_with_children(Children) const override{return make<RowNumberMetadata>();}
private:PlanningFields<>fields_;
};
void limits_and_generate(const DecorrelateInnerQueryServices&s,const lemo::NativePlanningConnection &lease){
 auto a=attr("a"),x=attr("x");auto input=relation({a});auto out=outer(x);auto filter=make<Filter>(eq(a,outer_ref(x),s),input);
 auto limit=Limit::apply(lit(2),filter);rejects([&]{DecorrelateInnerQuery::apply(limit,out,s);},"correlated per-domain Limit requires native row_number, no global fallback");
 rejects([&]{DecorrelateInnerQuery::apply(make<Offset>(lit(1),filter),out,s);},"correlated Offset requires native row_number");
 auto metadata=s;metadata.row_number=closure<decltype(metadata.row_number)>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,Expression::Children partitions,SortOrder::Ordering orders)->PlanningBorrow<const WindowExpression>{return make<WindowExpression>(make<RowNumberMetadata>(),make<WindowSpecDefinition>(partitions,orders,make<SpecifiedWindowFrame>(RowFrame,make<UnboundedPreceding>(),make<CurrentRow>())));});
 auto per_domain=DecorrelateInnerQuery::apply(limit,out,metadata);auto trimmed=as<Project>(per_domain.first);auto limited=as<Filter>(trimmed->child());auto window=as<Window>(limited->child());
 check(window->partition_spec().size()==1 && bool(planning_cast<const LessThanOrEqual>(limited->condition())),"source per-domain Limit window/filter structure");
 auto y=attr("y");
 auto projected_domain=make<Project>(Names{make<Alias>(outer_ref(y),"owner_value")},limit);
 auto projected_result=DecorrelateInnerQuery::apply(projected_domain,relation({x,y}),metadata);
 PlanningBorrow<const Window> projected_window;
 projected_result.first->foreach([&](const Plan &node){
     if(const auto current=planning_cast<const Window>(node))projected_window=current;
 });
 no_outer(projected_result.first,projected_result.second);
 check(projected_window && projected_window->partition_spec().size()==2,
       "correlated LIMIT must isolate outer domains introduced by its parent projection");
 auto compound_filter=make<Filter>(eq(a,make<Coalesce>(Expression::Children{outer_ref(x),lit(1)}),s),input);
 auto compound_result=DecorrelateInnerQuery::apply(Limit::apply(lit(2),compound_filter),out,metadata);
 auto compound_window=as<Window>(as<Filter>(as<Project>(compound_result.first)->child())->child());
 no_outer(compound_result.first,compound_result.second);
 check(compound_window->partition_spec().size()==1 && domains(compound_window->child())==1 &&
       bool(planning_cast<const Filter>(compound_window->child())),
       "outer expression equality remains below its domain-partitioned LIMIT");
 auto with_offset=Limit::apply(lit(2),make<Offset>(lit(1),filter));
 rejects([&]{DecorrelateInnerQuery::apply(with_offset,out,metadata);},"offset plus limit cannot proceed without native addition");
 auto native_add=metadata;native_add.add_offset_limit=closure<decltype(native_add.add_offset_limit)>(std::tuple{qualify_native(lease)},[](PlanningOwnerAccess &,const auto &captures,Expr left,Expr right)->Expr{return lemo::bind_native_binary_arithmetic(*std::get<0>(captures).get().get(),make<Add>(left,right));});
 auto range=as<Filter>(as<Project>(DecorrelateInnerQuery::apply(with_offset,out,native_add).first)->child());
 check(bool(planning_cast<const And>(range->condition())),"source Limit+Offset uses two native bounds and bound native addition");
 auto offset_only=as<Project>(DecorrelateInnerQuery::apply(make<Offset>(lit(1),filter),out,metadata).first);
 check(bool(planning_cast<const GreaterThan>(as<Filter>(offset_only->child())->condition())),"source Offset row_number lower bound structure");
 auto invalid=metadata;invalid.row_number=closure<decltype(invalid.row_number)>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,Expression::Children,SortOrder::Ordering)->PlanningBorrow<const WindowExpression>{return make<WindowExpression>(make<RowNumberMetadata>(),make<WindowSpecDefinition>(Expression::Children{},SortOrder::Ordering{},make<SpecifiedWindowFrame>(RowFrame,make<UnboundedPreceding>(),make<CurrentRow>())));});
 rejects([&]{DecorrelateInnerQuery::apply(limit,out,invalid);},"row_number factory cannot discard requested domain partition");
 auto outer_only=make<Filter>(eq(outer_ref(x),lit(1),s),input);
 auto plain_limit=DecorrelateInnerQuery::apply(Limit::apply(lit(2),make<Offset>(lit(1),outer_only)),out,s);
 auto plain_parts=Limit::unapply(*as<GlobalLimit>(plain_limit.first));
 check(plain_parts && as<Offset>(plain_parts->second)->offset_expr()->fast_equals(*lit(1)) &&
       as<Offset>(plain_parts->second)->child()==input && plain_limit.second.size()==1,"unpartitioned Limit preserves stripped nonzero Offset after outer-only predicate lift");
 auto no_partition=make<Project>(Names{make<Alias>(outer_ref(x),"x")},Limit::apply(lit(2),input));
 auto result=DecorrelateInnerQuery::apply(no_partition,out,s);check(domains(result.first)==1,"ordinary uncorrelated Limit below correlated Project remains legal");
 auto multiplier=make<Literal>(duckdb::Value::BIGINT(1));
 auto generator=make<ReplicateRows>(Expression::Children{multiplier,outer_ref(x)});auto generated=attr("generated");
 auto generate=make<Generate>(generator,std::vector<int32_t>{0},false,std::optional<std::string>{},LogicalPlan::Attributes{generated},input);
 auto rewritten=DecorrelateInnerQuery::apply(generate,out,s);no_outer(rewritten.first,rewritten.second);check(domains(rewritten.first)==1,"Generate with no required child output replaces generator correlation");
 auto illegal=make<Generate>(generator,std::vector<int32_t>{},false,std::optional<std::string>{},LogicalPlan::Attributes{generated},input);
 rejects([&]{DecorrelateInnerQuery::apply(illegal,out,s);},"Generate with required child output cannot host own correlation");
}
void zero_tuple_values(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 static_assert(!std::is_default_constructible_v<RewriteCorrelatedScalarSubquery>);
 auto a=attr("a");auto count=lemo::bind_native_count(connection,a)->to_aggregate_expression();
 auto count_plus=lemo::bind_native_binary_arithmetic(connection,make<Add>(count,make<Literal>(duckdb::Value::BIGINT(3))));
 auto plus=make<Alias>(count_plus,"plus");auto sum=make<Alias>(lemo::bind_native_sum(connection,a)->to_aggregate_expression(),"sum");auto seven=make<Alias>(lit(7),"seven");auto grouping=make<Alias>(a,"group");
 auto aggregate=make<Aggregate>(Expression::Children{},Names{plus,sum,seven,grouping},relation({a}));auto values=s.eval_aggregate_on_zero_tuples(*aggregate);
 check(as<Literal>(values.get(*plus->to_attribute()).value())->value()==duckdb::Value::BIGINT(3),"count plus constant evaluated by DuckDB, no hardcoded COUNT correction");
 check(as<Literal>(values.get(*sum->to_attribute()).value())->value().IsNull() && as<Literal>(values.get(*grouping->to_attribute()).value())->value().IsNull(),"sum default and grouping alias become typed NULL");
 check(as<Literal>(values.get(*seven->to_attribute()).value())->value()==duckdb::Value::INTEGER(7),"SPARK-43156 literal default retained");
 rejects([&]{RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate,{});},"missing evaluator cannot silently retain foldable default");
 auto invalid=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr&){return ConstantEvaluation::evaluated(duckdb::Value("wrong"));});rejects<std::logic_error>([&]{RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate,invalid);},"wrong native return type rejected");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB db(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        auto backend=make<lemo::NativeSetOperationBackend>(lease);DecorrelateInnerQueryServices s;
        s.domain.bind_comparison=closure<CorrelationComparisonBinder>(std::tuple{backend},[](PlanningOwnerAccess &,const auto &captures,PlanningBorrow<const BinaryComparison> e){return std::get<0>(captures)->comparison(e);});
        auto evaluator=closure<ConstantEvaluator>(std::tuple{qualify_native(lease)},[](PlanningOwnerAccess &,const auto &captures,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_for_folding(e);});
        s.eval_aggregate_on_zero_tuples=closure<decltype(s.eval_aggregate_on_zero_tuples)>(std::tuple{evaluator},[](PlanningOwnerAccess &,const auto &captures,const Aggregate &a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,std::get<0>(captures));});
        scenario(s, lease);
    });
}
} // namespace

TEST(DecorrelateApply, FiltersAndProjects) {
    with_fixture([](auto &s, auto &) { filters_and_projects(s); });
}

TEST(DecorrelateApply, AggregateAndCount) {
    with_fixture([](auto &s, auto &lease) { aggregate_and_count(*lease.get(),s); });
}

TEST(DecorrelateApply, JoinsAndSets) {
    with_fixture([](auto &s, auto &) { joins_and_sets(s); });
}

TEST(DecorrelateApply, LimitsAndGenerate) {
    with_fixture([](auto &s, auto &lease) { limits_and_generate(s,lease); });
}

TEST(DecorrelateApply, ZeroTupleValues) {
    with_fixture([](auto &s, auto &lease) { zero_tuple_values(*lease.get(),s); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
