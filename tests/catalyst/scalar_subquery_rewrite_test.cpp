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
#include "cspark/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "cspark/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/domain_join.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_set_operations.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected scalar rewrite shape");return r;}
template<class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const std::exception&){bad=true;}check(bad,m);}
auto attr(const std::string&n){return std::make_shared<AttributeReference>(n,duckdb::LogicalType::INTEGER,true);}
auto lit(int n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
// Unknown cardinality metadata only, without a data source or row evaluation.
class UnknownRows final:public LeafNode {
public:
 explicit UnknownRows(Attributes a):output_(std::move(a)){}
 Attributes output()const override{return output_;}
 std::string node_name()const override{return "UnknownRowsMetadataFixture";}
 std::string arg_string(size_t)const override{return {};}
 std::string code_arguments()const override{return {};}
 JsonFields json_fields()const override{return {};}
protected:
 Expressions expression_arguments()const override{return {output_.begin(),output_.end()};}
 Ptr copy_with_expressions(Expressions e)const override{Attributes a;for(const auto&x:e){auto v=std::dynamic_pointer_cast<const Attribute>(x);if(!v)throw std::logic_error("attribute required");a.push_back(v);}return std::make_shared<UnknownRows>(a);}
 Ptr copy_with_children(Children c)const override{if(!c.empty())throw std::logic_error("leaf");return std::make_shared<UnknownRows>(output_);}
 bool same_parameters(const LogicalPlan&p)const override{const auto&o=static_cast<const UnknownRows&>(p);if(output_.size()!=o.output_.size())return false;for(size_t i=0;i<output_.size();++i)if(!output_[i]->fast_equals(*o.output_[i]))return false;return true;}
 size_t parameter_hash()const override{size_t h=0;for(const auto&a:output_)h^=a->hash_code();return h;}
private:const Attributes output_;
};
auto relation(LogicalPlan::Attributes a){return std::make_shared<UnknownRows>(std::move(a));}
Expr eq(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(std::make_shared<EqualTo>(a,b));}
Expr gt(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(std::make_shared<GreaterThan>(a,b));}
Plan host(Expr e,Plan input){return std::make_shared<Project>(Names{std::make_shared<Alias>(e,"result")},input);}
auto scalar(Plan inner,const AttributePtr&outer,std::shared_ptr<const HintInfo>hint={}){return std::make_shared<ScalarSubquery>(inner,Expression::Children{outer},ExprId::new_expr_id(),Expression::Children{},hint);}
std::vector<std::shared_ptr<const Join>> joins(const Plan&p){return p->collect<std::shared_ptr<const Join>>([](const Plan&n)->std::optional<std::shared_ptr<const Join>>{if(auto j=std::dynamic_pointer_cast<const Join>(n))return j;return {};});}
void no_scalar(const Plan&p){p->foreach([](const Plan&n){for(const auto&e:n->expressions())check(!ScalarSubquery::has_correlated_scalar_subquery(*e),"correlated scalar removed from ordinary expressions");});}
struct Fixture {
 std::shared_ptr<duckdb::Connection> connection;
 DecorrelateInnerQueryServices services;
 ScalarSubqueryRewriteOptions options;
 explicit Fixture(std::shared_ptr<duckdb::Connection>c):connection(std::move(c)){
  auto backend=std::make_shared<cspark::NativeSetOperationBackend>(connection);
  services.domain.bind_comparison=[backend](auto e){return backend->comparison(e);};
  options.domain=services.domain;options.testing=true;
  options.evaluator=[c=connection](const Expr&e){return cspark::CatalystExpressionCompiler(*c,AttributeSeq({})).evaluate_for_folding(e);};
  services.eval_aggregate_on_zero_tuples=[evaluator=options.evaluator](const Aggregate&a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,evaluator);};
 }
 Plan pull(const Plan&p,bool legacy_count=false)const{PullupCorrelatedPredicatesOptions settings;settings.legacy_scalar_subquery_count_bug_handling=legacy_count;return PullupCorrelatedPredicates(services,settings).apply(p);}
 Plan rewrite(const Plan&p)const{return RewriteCorrelatedScalarSubquery(options).apply(p);}
};
void single_and_duplicates(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto inner=std::make_shared<Project>(Names{a},std::make_shared<Filter>(eq(a,std::make_shared<OuterReference>(x),f.services),relation({a})));
 auto hint=std::make_shared<HintInfo>(HintInfo{BROADCAST});auto s=scalar(inner,x,hint);auto original=host(s,input);
 auto result=f.rewrite(f.pull(original));no_scalar(result);auto j=joins(result);
 check(j.size()==1&&dynamic_cast<const LeftSingle*>(j[0]->join_type().get()),"unknown scalar cardinality consumes LEFT_SINGLE annotation");
 check(j[0]->hint().right_hint==std::optional<HintInfo>(*hint)&&!j[0]->hint().left_hint,"scalar hint is right-side only");
 check(result->output()[0]->expr_id()==original->output()[0]->expr_id()&&result->output()[0]->nullable(),"public scalar alias identity and nullable result retained");
 check(f.rewrite(result)==result,"already lowered scalar rule returns identity");
 auto repeated=std::make_shared<Project>(Names{std::make_shared<Alias>(s,"one"),std::make_shared<Alias>(s,"two")},input);
 auto pulled=f.pull(repeated);check(joins(f.rewrite(pulled)).size()==1,"same original scalar result reused rather than second join");
 auto legacy=f.options;legacy.legacy_duplicate_between_input=true;check(joins(RewriteCorrelatedScalarSubquery(legacy).apply(pulled)).size()==2,"legacy duplicate option preserves source duplicate behavior");
 auto uncorrelated=host(std::make_shared<ScalarSubquery>(inner),input);check(f.rewrite(uncorrelated)==uncorrelated,"uncorrelated scalar retained for its own physical consumer");
 auto unknown=host(s,input);rejects([&]{f.rewrite(unknown);},"testing mode requires Pullup count-bug annotation");
}
void count_project_filter(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filter=std::make_shared<Filter>(eq(a,std::make_shared<OuterReference>(x),f.services),relation({a}));
 auto count=std::make_shared<Alias>(cspark::bind_native_count(*f.connection,a)->to_aggregate_expression(),"cnt");auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Names{count},filter);
 auto s=scalar(aggregate,x);auto h=host(s,input);auto result=as<Project>(f.rewrite(f.pull(h)));no_scalar(result);
 auto correction=as<Project>(result->child());auto corrected=as<Alias>(correction->project_list().back());auto choice=as<If>(corrected->child());
 check(as<Literal>(choice->true_value())->value()==duckdb::Value::BIGINT(0),"COUNT unmatched default comes from native aggregate result");
 auto alias=as<Alias>(result->project_list()[0]);check(as<Attribute>(alias->child())->expr_id()==corrected->expr_id()&&corrected->expr_id()!=count->expr_id(),"fresh COUNT result mapping reaches host expression");
 auto j=joins(result);check(j.size()==1&&dynamic_cast<const LeftOuter*>(j[0]->join_type().get()),"scalar global COUNT uses LEFT_OUTER with correction");
 auto filtered=std::make_shared<Filter>(gt(s,std::make_shared<Literal>(duckdb::Value::BIGINT(0)),f.services),input);
 auto filtered_result=as<Project>(f.rewrite(f.pull(filtered)));check(filtered_result->output().size()==1&&filtered_result->output()[0]->expr_id()==x->expr_id(),"Filter rewrite restores original public columns");
 check(as<Filter>(filtered_result->child())->condition()->references().size()==1,"Filter references updated corrected scalar result");
 auto sum=std::make_shared<Alias>(cspark::bind_native_sum(*f.connection,a)->to_aggregate_expression(),"sum");
 auto sum_result=f.rewrite(f.pull(host(scalar(std::make_shared<Aggregate>(Expression::Children{},Names{sum},filter),x),input)));
 auto sum_projection=as<Project>(as<Project>(sum_result)->child());check(bool(std::dynamic_pointer_cast<const Attribute>(sum_projection->project_list().back())),"NULL empty-input SUM needs no COUNT correction expression");
 auto grouped=std::make_shared<Aggregate>(Expression::Children{a},Names{count},filter);auto grouped_host=host(scalar(grouped,x),input);auto grouped_pulled=f.pull(grouped_host);
 auto grouped_result=f.rewrite(grouped_pulled);check(bool(std::dynamic_pointer_cast<const Attribute>(as<Project>(as<Project>(grouped_result)->child())->project_list().back())),"grouped COUNT annotation suppresses incorrect empty-default correction");
 auto old=f.options;old.legacy_incorrect_count_handling=true;auto old_result=RewriteCorrelatedScalarSubquery(old).apply(grouped_pulled);
 check(bool(std::dynamic_pointer_cast<const Alias>(as<Project>(as<Project>(old_result)->child())->project_list().back())),"legacy incorrect-count flag follows source correction branch");
}
void having_and_wrappers(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filtered=std::make_shared<Filter>(eq(a,std::make_shared<OuterReference>(x),f.services),relation({a}));
 auto count=std::make_shared<Alias>(cspark::bind_native_count(*f.connection,a)->to_aggregate_expression(),"cnt");auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Names{count},filtered);
 auto condition=f.services.domain.bind_comparison(std::make_shared<GreaterThanOrEqual>(count->to_attribute(),std::make_shared<Literal>(duckdb::Value::BIGINT(0))));
 auto having=std::make_shared<Filter>(condition,aggregate);auto projected=std::make_shared<Project>(Names{count->to_attribute()},having);auto aliased=std::make_shared<SubqueryAlias>("sq",projected);
 auto source=host(scalar(aliased,x),input);auto result=f.rewrite(f.pull(source,true));no_scalar(result);
 auto correction=as<Project>(as<Project>(result)->child());auto expression=as<CaseWhen>(as<Alias>(correction->project_list().back())->child());
 check(expression->branches().size()==2&&bool(std::dynamic_pointer_cast<const IsNull>(expression->branches()[0].first))&&
       as<Not>(expression->branches()[1].first)->child()->semantic_equals(*condition),"HAVING moved to ordered marker/NOT(HAVING) CASE");
 check(as<Literal>(expression->branches()[1].second)->value().IsNull()&&expression->branches()[1].second->data_type()==count->data_type(),"HAVING failure emits typed NULL");
 auto right=joins(result)[0]->right();check(!right->exists([](const Plan&p){return bool(std::dynamic_pointer_cast<const Filter>(p));}),"original HAVING removed from right side of join");
 check(right->exists([](const Plan&p){return bool(std::dynamic_pointer_cast<const SubqueryAlias>(p));}),"top alias preserved while rebuilding HAVING inputs");
 auto false_having=std::make_shared<Filter>(gt(count->to_attribute(),std::make_shared<Literal>(duckdb::Value::BIGINT(0)),f.services),aggregate);
 auto false_result=f.rewrite(f.pull(host(scalar(false_having,x),input),true));
 check(joins(false_result)[0]->right()->exists([](const Plan&p){return bool(std::dynamic_pointer_cast<const Filter>(p));}),"empty-input HAVING false keeps original filtered subquery without correction");
 auto null_having=std::make_shared<Filter>(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN)),aggregate);
 auto null_result=f.rewrite(f.pull(host(scalar(null_having,x),input),true));check(joins(null_result)[0]->right()->exists([](const Plan&p){return bool(std::dynamic_pointer_cast<const Filter>(p));}),"native NULL HAVING is false on empty input");
 auto addition=cspark::bind_native_binary_arithmetic(*f.connection,std::make_shared<Add>(count->to_attribute(),std::make_shared<Literal>(duckdb::Value::BIGINT(3))));
 auto plus=std::make_shared<Alias>(addition,"plus");auto higher=std::make_shared<Project>(Names{plus},aggregate);
 auto default_plus=f.rewrite(f.pull(host(scalar(higher,x),input),true));auto corrected=as<If>(as<Alias>(as<Project>(as<Project>(default_plus)->child())->project_list().back())->child());
 check(as<Literal>(corrected->true_value())->value()==duckdb::Value::BIGINT(3),"Project above COUNT evaluates empty result using actual native addition");
}
void aggregate_host_and_failures(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filtered=std::make_shared<Filter>(eq(a,std::make_shared<OuterReference>(x),f.services),relation({a}));
 auto sum=std::make_shared<Alias>(cspark::bind_native_sum(*f.connection,a)->to_aggregate_expression(),"sum");auto inner=std::make_shared<Aggregate>(Expression::Children{},Names{sum},filtered);auto s=scalar(inner,x);
 auto outer=std::make_shared<Aggregate>(Expression::Children{s},Names{std::make_shared<Alias>(s,"grouped_scalar")},input);
 auto result=as<Aggregate>(f.rewrite(f.pull(outer)));no_scalar(result);check(bool(std::dynamic_pointer_cast<const Attribute>(result->grouping_expressions()[0]))&&joins(result).size()==1,"Aggregate host replaces whole scalar grouping and result");
 ScalarSubqueryRewriteOptions empty;rejects([&]{RewriteCorrelatedScalarSubquery rule(empty);},"native evaluator dependency mandatory");rejects([&]{f.rewrite(nullptr);},"null plan rejected");
 auto cast=cspark::CatalystExpressionCompiler(*f.connection,AttributeSeq({})).bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(duckdb::Value("invalid_integer")),duckdb::LogicalType::INTEGER,CastMode::Native));
 auto bad=std::make_shared<Alias>(cast,"bad");auto invalid=std::make_shared<Aggregate>(Expression::Children{},Names{bad},relation({a}));
 auto preannotated=std::make_shared<ScalarSubquery>(invalid,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},nullptr,true,false);
 rejects([&]{f.rewrite(host(preannotated,input));},"actual native error during empty-input evaluation propagates");
}
}
int main(){try{static_assert(!std::is_abstract_v<RewriteCorrelatedScalarSubquery>);duckdb::DuckDB db(nullptr);Fixture fixture(std::make_shared<duckdb::Connection>(db));
 single_and_duplicates(fixture);count_project_filter(fixture);having_and_wrappers(fixture);aggregate_host_and_failures(fixture);
 std::cout<<"Correlated scalar rewrite and native empty-input contracts passed\n";return 0;
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
