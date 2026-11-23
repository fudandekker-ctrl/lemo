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
#include "cspark/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "cspark/catalyst/optimizer/rewrite_lateral_subquery.hpp"
#include "cspark/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/domain_join.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_set_operations.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected subquery rewrite shape");return r;}
template<class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const std::exception&){bad=true;}check(bad,m);}
auto attr(const std::string&n){return std::make_shared<AttributeReference>(n,duckdb::LogicalType::INTEGER,true);}
auto lit(int n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
// Planning facts only: an analyzed relation without a maxRows proof or data.
class UnknownRows final:public LeafNode {
public:
 explicit UnknownRows(Attributes output,bool fail_max=false):output_(std::move(output)),fail_max_(fail_max){}
 std::optional<int64_t> max_rows() const override{if(fail_max_)throw std::runtime_error("cardinality proof must not be recomputed");return {};}
 Attributes output() const override{return output_;}
 std::string node_name() const override{return "UnknownRowsMetadataFixture";}
 std::string arg_string(size_t) const override{return {};}
 std::string code_arguments() const override{return {};}
 JsonFields json_fields() const override{return {};}
protected:
 Expressions expression_arguments()const override{return {output_.begin(),output_.end()};}
 Ptr copy_with_expressions(Expressions e)const override{Attributes output;for(const auto&x:e){auto a=std::dynamic_pointer_cast<const Attribute>(x);if(!a)throw std::logic_error("attribute required");output.push_back(a);}return std::make_shared<UnknownRows>(output,fail_max_);}
 Ptr copy_with_children(Children c)const override{if(!c.empty())throw std::logic_error("leaf");return std::make_shared<UnknownRows>(output_,fail_max_);}
 bool same_parameters(const LogicalPlan&p)const override{const auto&o=static_cast<const UnknownRows&>(p);if(output_.size()!=o.output_.size()||fail_max_!=o.fail_max_)return false;for(size_t i=0;i<output_.size();++i)if(!output_[i]->fast_equals(*o.output_[i]))return false;return true;}
 size_t parameter_hash()const override{size_t h=size_t(fail_max_);for(const auto&a:output_)h^=a->hash_code();return h;}
private:const Attributes output_;const bool fail_max_;
};
auto relation(LogicalPlan::Attributes a){return std::make_shared<UnknownRows>(std::move(a));}
auto outer_ref(const AttributePtr&a){return std::make_shared<OuterReference>(a);}
Expr eq(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(std::make_shared<EqualTo>(a,b));}
Expr gt(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(std::make_shared<GreaterThan>(a,b));}
Plan host(Expr e,Plan input){return std::make_shared<Project>(Names{std::make_shared<Alias>(e,"result")},input);}
template<class T>auto subquery(const Plan&p){return as<T>(as<Alias>(as<Project>(p)->project_list()[0])->child());}
void unchanged_fields(const SubqueryExpression<LogicalPlan>&old,const SubqueryExpression<LogicalPlan>&next){check(old.expr_id()==next.expr_id()&&old.hint()==next.hint()&&old.outer_attrs().size()==next.outer_attrs().size(),"subquery identity, hint, outer fields retained");for(size_t i=0;i<old.outer_attrs().size();++i)check(old.outer_attrs()[i]==next.outer_attrs()[i],"outerAttrs retained");}
void expression_families(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 auto x=attr("x"),a=attr("a"),b=attr("b");auto input=relation({x});auto leaf=relation({a,b});
 auto filtered=std::make_shared<Filter>(std::make_shared<And>(eq(a,outer_ref(x),s),gt(b,lit(0),s)),leaf);
 auto projected=std::make_shared<Project>(Names{b},filtered);auto hint=std::make_shared<HintInfo>(HintInfo{BROADCAST});PullupCorrelatedPredicates pull(s);
 auto exists=std::make_shared<Exists>(projected,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},hint);
 auto eh=host(exists,input);auto e1=pull.apply(eh);auto ex=subquery<Exists>(e1);unchanged_fields(*exists,*ex);
 check(!SubExprUtils::has_outer_references(*ex->plan())&&ex->join_cond().size()==1&&ex->plan()->output().size()==2,"Exists joins collected and hidden key preserved");
 check(pull.apply(e1)->fast_equals(*e1),"Exists idempotency preserves old conditions");
 auto list=std::make_shared<ListQuery>(projected,Expression::Children{x},ExprId::new_expr_id(),1,Expression::Children{},hint,true);
 auto lh=host(list,input);auto l1=pull.apply(lh);auto ls=subquery<ListQuery>(l1);unchanged_fields(*list,*ls);
 check(ls->num_cols()==1&&ls->legacy_in_subquery_nullability()&&ls->child_outputs().size()==1&&ls->plan()->output().size()==2,"ListQuery original value column count and legacy mode preserved");
 check(pull.apply(l1)->fast_equals(*l1),"ListQuery idempotency");
 auto in=cspark::CatalystExpressionCompiler(connection,AttributeSeq({})).bind_in_subquery(std::make_shared<InSubquery>(Expression::Children{x},list,true));
 auto in_host=std::make_shared<Filter>(in,input);auto in_result=pull.apply(in_host);auto in_expression=as<InSubquery>(as<Filter>(in_result)->condition());
 check(in_result->resolved() && in_expression->binding_matches_input() && in_expression->query()->num_cols()==1,"IN remains resolved and native binding valid when ListQuery adds hidden columns");
 check(pull.apply(in_result)->fast_equals(*in_result),"IN expression idempotency");
 auto scalar=std::make_shared<ScalarSubquery>(projected,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},hint);
 auto sh=host(scalar,input);auto s1=pull.apply(sh);auto sq=subquery<ScalarSubquery>(s1);unchanged_fields(*scalar,*sq);
 check(sq->need_single_join()==std::optional<bool>(true)&&sq->may_have_count_bug()==std::optional<bool>(false),"unknown scalar cardinality requires LEFT_SINGLE consumer");
 check(pull.apply(s1)->fast_equals(*s1),"scalar flags and conditions idempotent");
 auto old=std::make_shared<ScalarSubquery>(projected,Expression::Children{x},scalar->expr_id(),Expression::Children{},hint,true,false);
 auto preserved=subquery<ScalarSubquery>(pull.apply(host(old,input)));check(preserved->may_have_count_bug()==std::optional<bool>(true)&&preserved->need_single_join()==std::optional<bool>(false),"preexisting false/true optional flags never recomputed");
 auto guarded_input=std::make_shared<UnknownRows>(LogicalPlan::Attributes{a,b},true);
 auto guarded_sub=std::make_shared<Project>(Names{b},std::make_shared<Filter>(eq(a,outer_ref(x),s),guarded_input));
 auto saved_flag=std::make_shared<ScalarSubquery>(guarded_sub,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},nullptr,false,false);
 check(subquery<ScalarSubquery>(pull.apply(host(saved_flag,input)))->need_single_join()==std::optional<bool>(false),"existing needSingleJoin skips cardinality proof entirely");
 auto no_single=PullupCorrelatedPredicates(s,PullupCorrelatedPredicatesOptions{true,false,false,false,true});
 check(subquery<ScalarSubquery>(no_single.apply(sh))->need_single_join()==std::optional<bool>(false),"single join option honored");
 auto uncorrelated=std::make_shared<ScalarSubquery>(projected);auto untouched=host(uncorrelated,input);check(pull.apply(untouched)==untouched,"empty outerAttrs does not trigger correlation rewrite");
}
void legacy_and_join_options(const DecorrelateInnerQueryServices&s){
 auto x=attr("x"),a=attr("a"),b=attr("b");auto input=relation({x});auto leaf=relation({a,b});
 auto p=std::make_shared<Project>(Names{b},std::make_shared<Filter>(eq(a,outer_ref(x),s),leaf));
 auto exists=std::make_shared<Exists>(p,Expression::Children{x});auto h=host(exists,input);
 PullupCorrelatedPredicatesOptions options;options.decorrelate_inner_query_enabled=false;PullupCorrelatedPredicates legacy(s,options);
 auto result=subquery<Exists>(legacy.apply(h));check(result->join_cond().size()==1&&result->plan()->output().size()==2&&!SubExprUtils::has_outer_references(*result->plan()),"inner disabled selects real legacy pull-up for Exists");
 check(legacy.apply(legacy.apply(h))->fast_equals(*legacy.apply(h)),"legacy repeat idempotency");
 auto limit=Limit::apply(lit(1),p);auto eh=host(std::make_shared<Exists>(limit,Expression::Children{x}),input);
 rejects([&]{legacy.apply(eh);},"legacy correlated Limit explicitly refused");
 options.decorrelate_inner_query_enabled=true;options.legacy_exists_in_incorrect_count_handling=true;
 rejects([&]{PullupCorrelatedPredicates(s,options).apply(eh);},"Exists-specific legacy flag selects legacy path independently");
 auto right=relation({attr("r")});auto join=std::make_shared<Join>(input,right,std::make_shared<Inner>(),exists);
 options={};options.decorrelate_predicate_subqueries_in_join_condition=false;
 check(PullupCorrelatedPredicates(s,options).apply(join)==join,"join-host option disables rewrite, no fallthrough via other cases");
 auto rewritten=as<Join>(PullupCorrelatedPredicates(s).apply(join));check(as<Exists>(*rewritten->condition())->join_cond().size()==1,"enabled Join host rewrites correlated predicate");
}
void aggregate_flags(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filtered=std::make_shared<Filter>(eq(a,outer_ref(x),s),relation({a}));
 auto count=std::make_shared<Alias>(cspark::bind_native_count(connection,a)->to_aggregate_expression(),"count");
 auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Names{count},filtered);
 auto scalar=std::make_shared<ScalarSubquery>(aggregate,Expression::Children{x});auto h=host(scalar,input);PullupCorrelatedPredicates pull(s);
 auto first=subquery<ScalarSubquery>(pull.apply(h));check(first->may_have_count_bug()==std::optional<bool>(true)&&first->need_single_join()==std::optional<bool>(false),"top-level global aggregate leaves COUNT correction for scalar consumer and proves one row");
 check(pull.apply(pull.apply(h))->fast_equals(*pull.apply(h)),"COUNT flag preserved after decorrelation adds GROUP BY");
 auto wrapped=std::make_shared<Project>(Names{count->to_attribute()},aggregate);auto corrected=subquery<ScalarSubquery>(pull.apply(host(std::make_shared<ScalarSubquery>(wrapped,Expression::Children{x}),input)));
 check(corrected->may_have_count_bug()==std::optional<bool>(false),"wrapped COUNT aggregate handled inside decorrelation");
 check(corrected->plan()->exists([](const Plan&p){const auto d=std::dynamic_pointer_cast<const DomainJoin>(p);return d&&dynamic_cast<const LeftOuter*>(d->join_type().get());}),"COUNT marker domain retained for later lowering");
 auto grouped=std::make_shared<Aggregate>(Expression::Children{a},Names{count},filtered);
 auto guaranteed=subquery<ScalarSubquery>(pull.apply(host(std::make_shared<ScalarSubquery>(grouped,Expression::Children{x}),input)));
 check(guaranteed->need_single_join()==std::optional<bool>(false),"grouping equivalent to correlated key proves scalar cardinality");
 auto b=attr("b");auto independent=std::make_shared<Aggregate>(Expression::Children{b},Names{count},std::make_shared<Filter>(eq(a,outer_ref(x),s),relation({a,b})));
 auto unproved=subquery<ScalarSubquery>(pull.apply(host(std::make_shared<ScalarSubquery>(independent,Expression::Children{x}),input)));
 check(unproved->need_single_join()==std::optional<bool>(true),"independent grouping key retains multiple-row protection");
 auto alias=std::make_shared<SubqueryAlias>("sq",aggregate);auto split=RewriteCorrelatedScalarSubquery::split_subquery(std::make_shared<Project>(Names{count->to_attribute()},alias));
 check(split.top_part.size()==2&&split.aggregate==aggregate&&!split.having,"splitSubquery peels only Project and alias");
 auto having=std::make_shared<Filter>(s.domain.bind_comparison(std::make_shared<GreaterThan>(count->to_attribute(),std::make_shared<Literal>(duckdb::Value::BIGINT(0)))),aggregate);
 check(RewriteCorrelatedScalarSubquery::split_subquery(having).having==having,"HAVING bound only immediately above Aggregate");
 rejects([&]{RewriteCorrelatedScalarSubquery::split_subquery(filtered);},"non-aggregate unknown-row filter cannot masquerade as scalar shape");
}
void lateral_pipeline(const DecorrelateInnerQueryServices&s){
 auto x=attr("x");auto input=relation({x});auto value=std::make_shared<Alias>(outer_ref(x),"v");auto right=std::make_shared<Project>(Names{value},std::make_shared<OneRowRelation>());auto hint=std::make_shared<HintInfo>(HintInfo{BROADCAST});
 for(const auto&type:std::vector<JoinType::Ptr>{std::make_shared<Inner>(),std::make_shared<LeftOuter>(),std::make_shared<Cross>()}){
  auto sub=std::make_shared<LateralSubquery>(right,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},hint);
  auto source=std::make_shared<LateralJoin>(input,sub,type,std::optional<Expr>{});auto original=source->output();PullupCorrelatedPredicates pull(s);
  auto pulled=pull.apply(source);auto trim=as<Project>(pulled);check(trim->output().size()==original.size()&&trim->output()[1]->expr_id()==original[1]->expr_id(),"lateral expanded domain output trimmed to original identity");
  check(pull.apply(pulled)->fast_equals(*pulled),"lateral pull-up idempotency");
  auto lowered=as<Project>(RewriteLateralSubquery(s.domain).apply(pulled));auto join=as<Join>(lowered->child());
  check(*join->join_type()==*type&&join->hint().right_hint==std::optional<HintInfo>(*hint)&&!join->hint().left_hint,"original join type retained and subquery hint applied to right side");
  check(!join->exists([](const Plan&p){return bool(std::dynamic_pointer_cast<const DomainJoin>(p))||bool(std::dynamic_pointer_cast<const LateralJoin>(p));}),"actual pull-up/decorrelate/domain/lateral chain leaves ordinary Join/Aggregate");
  check(join->condition()&& !SubExprUtils::has_outer_references(*join),"lateral join conditions joined and no outer wrappers");
  check(RewriteLateralSubquery(s.domain).apply(lowered)==lowered,"lowered lateral rule identity");
 }
 auto condition=gt(value->to_attribute(),lit(0),s);auto sub=std::make_shared<LateralSubquery>(right,Expression::Children{x});
 auto source=std::make_shared<LateralJoin>(input,sub,std::make_shared<Inner>(),condition);auto lowered=as<Project>(RewriteLateralSubquery(s.domain).apply(PullupCorrelatedPredicates(s).apply(source)));
 auto combined=as<And>(*as<Join>(lowered->child())->condition());check(combined->left()==condition,"original Lateral condition precedes pulled conditions");
 rejects([&]{PullupCorrelatedPredicates(s).apply(nullptr);},"null pull-up plan rejected");rejects([&]{RewriteLateralSubquery(s.domain).apply(nullptr);},"null lateral plan rejected");
}
}
int main(){try{duckdb::DuckDB db(nullptr);auto owner=std::make_shared<duckdb::Connection>(db);cspark::NativeSetOperationBackend backend(owner);DecorrelateInnerQueryServices s;
 s.domain.bind_comparison=[&](auto e){return backend.comparison(e);};s.eval_aggregate_on_zero_tuples=[&](const Aggregate&a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,[&](const Expr&e){return cspark::CatalystExpressionCompiler(*owner,AttributeSeq({})).evaluate_for_folding(e);});};
 expression_families(*owner,s);legacy_and_join_options(s);aggregate_flags(*owner,s);lateral_pipeline(s);
 std::cout<<"Correlated predicate pull-up and lateral consumer contracts passed\n";return 0;
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
