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
#include "cspark/catalyst/plans/logical/domain_join.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;
void check(bool v,const char *m){if(!v)throw std::runtime_error(m);}
template<class T,class U> auto as(const std::shared_ptr<U> &p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected domain rewrite node");return r;}
template<class F>void rejects(F f,const char *m){bool rejected=false;try{f();}catch(const std::exception &){rejected=true;}check(rejected,m);}
auto attr(const std::string &name,bool nullable=false){return std::make_shared<AttributeReference>(name,duckdb::LogicalType::INTEGER,nullable);}
auto row(){return std::make_shared<OneRowRelation>();}
auto relation(LogicalPlan::Attributes attrs){return std::make_shared<LocalRelation>(std::move(attrs));}
Expr eq(Expr l,Expr r,const DomainJoinRewriteOptions &options){return options.bind_comparison(std::make_shared<EqualNullSafe>(l,r));}
void node_contract(){
    auto d=attr("domain"),x=attr("x");auto child=relation({x});auto inner=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},child);
    check(inner->output().size()==2 && inner->output()[0]==d && inner->output()[1]==x,"domain attrs precede child");
    check(inner->produced_attributes()==AttributeSet(d) && inner->missing_input().empty(),"domain attributes locally produced");
    auto left=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},child,std::make_shared<LeftOuter>());
    check(!left->output()[0]->nullable() && left->output()[1]->nullable() && left->output()[1]->expr_id()==x->expr_id(),"LeftOuter only widens child nullability, retaining ExprId");
    auto duplicate=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},child);
    check(inner->fast_equals(*duplicate) && inner->hash_code()==duplicate->hash_code(),"structural equality and hash");
    auto replacement=attr("replacement");auto copied=as<DomainJoin>(inner->transform_expressions([&](const Expr&e)->std::optional<Expr>{if(e==d)return replacement;return {};}));
    check(copied->domain_attrs()[0]==replacement && copied->child()==child,"domain attributes participate in expression rewrite");
    check(as<DomainJoin>(inner->with_new_children({row()}))->domain_attrs()[0]==d,"child copy preserves domain");
    rejects([&]{std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},child,std::make_shared<LeftSemi>());},"only Inner and LeftOuter legal");
    rejects([&]{std::make_shared<DomainJoin>(LogicalPlan::Attributes{nullptr},child);},"null domain attr rejected");
}
void rewrite_and_guards(const DomainJoinRewriteOptions &options){
    auto x=attr("outer"),d=attr("domain"),y=attr("inner");auto outer=relation({x}),child=relation({y});
    auto domain=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},child);auto condition=eq(d,x,options);
    auto joined=as<Join>(DecorrelateInnerQuery::rewrite_domain_joins(outer,domain,{condition},options));auto aggregate=as<Aggregate>(joined->left());
    check(aggregate->child()==outer && aggregate->grouping_expressions()[0]==x && aggregate->output()[0]->expr_id()==d->expr_id(),"domain is grouped outer values with original inner output identity");
    check(joined->right()==child && dynamic_cast<const Inner*>(joined->join_type().get()) && !joined->condition(),"source Inner domain becomes unconditional join");
    auto one=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},row());
    check(bool(std::dynamic_pointer_cast<const Aggregate>(DecorrelateInnerQuery::rewrite_domain_joins(outer,one,{condition},options))),"OneRowRelation special case elides join");
    auto null_group=as<Aggregate>(DecorrelateInnerQuery::rewrite_domain_joins(outer,one,{std::make_shared<IsNull>(d)},options));
    auto null_value=as<Literal>(null_group->grouping_expressions()[0]);check(null_value->value().IsNull() && null_value->data_type()==d->data_type(),"IsNull reconstructs typed NULL domain value");
    auto list_type=duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    auto annotations=TypeAnnotations::collection(list_type,false);
    auto list_attr=std::make_shared<AttributeReference>("list_domain",list_type,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    auto list_domain=std::make_shared<DomainJoin>(LogicalPlan::Attributes{list_attr},row());
    auto list_group=as<Aggregate>(DecorrelateInnerQuery::rewrite_domain_joins(outer,list_domain,{std::make_shared<IsNull>(list_attr)},options));
    check(same_type_annotations(list_group->grouping_expressions()[0]->type_annotations(),annotations) &&
          same_type_annotations(list_group->output()[0]->type_annotations(),annotations),"typed NULL domain preserves nested planning attachments");
    rejects([&]{DecorrelateInnerQuery::rewrite_domain_joins(outer,domain,{},options);},"incomplete domain conditions rejected");
    auto nested_inner=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},one);
    rejects([&]{DecorrelateInnerQuery::rewrite_domain_joins(outer,nested_inner,{condition},options);},"Inner domain child cannot enclose another domain");
    auto missing_condition=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},child,std::make_shared<LeftOuter>());
    rejects([&]{DecorrelateInnerQuery::rewrite_domain_joins(outer,missing_condition,{condition},options);},"LeftOuter requires explicit condition");
    auto inside=attr("inside");auto nested=std::make_shared<DomainJoin>(LogicalPlan::Attributes{inside},row());
    auto left=std::make_shared<DomainJoin>(LogicalPlan::Attributes{d},nested,std::make_shared<LeftOuter>(),eq(inside,d,options));
    auto left_result=as<Join>(DecorrelateInnerQuery::rewrite_domain_joins(outer,left,{condition},options));
    check(dynamic_cast<const LeftOuter*>(left_result->join_type().get()) && left_result->condition()==left->condition(),"COUNT-bug outer join preserves actual join condition");
    auto nested_aggregate=as<Aggregate>(left_result->right());check(nested_aggregate->grouping_expressions()[0]==x && nested_aggregate->output()[0]->expr_id()==inside->expr_id(),"outer domain condition supplies recursive inner mapping");
    rejects([&]{DecorrelateInnerQuery::rewrite_domain_joins(nullptr,one,{condition},options);},"null outer plan rejected");
    check(DecorrelateInnerQuery::rewrite_domain_joins(outer,child,{},options)==child,"ordinary leaf unchanged");
}
void set_ops(const DomainJoinRewriteOptions &options){
    auto x=attr("outer"),l=attr("left"),r=attr("right");auto outer=relation({x});
    auto dl=std::make_shared<DomainJoin>(LogicalPlan::Attributes{l},row()),dr=std::make_shared<DomainJoin>(LogicalPlan::Attributes{r},row());
    auto united=std::make_shared<Union>(dl,dr);auto condition=eq(l,x,options);
    auto mapped=DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition,std::make_shared<IsNull>(l)},united,dr,options.bind_comparison);
    auto m=as<EqualNullSafe>(mapped.at(0));check(mapped.size()==1 && m->left()==r && m->right()==x && m->binding_matches_input(),"set op remaps inner lhs only, retaining native equality binding");
    auto rewritten=as<Union>(DecorrelateInnerQuery::rewrite_domain_joins(outer,united,{condition},options));
    check(as<Aggregate>(rewritten->children()[0])->output()[0]->expr_id()==l->expr_id() && as<Aggregate>(rewritten->children()[1])->output()[0]->expr_id()==r->expr_id(),"Union children retain individual domain output identities");
    for(bool intersect:{false,true}){
        Plan set=intersect?Plan(std::make_shared<Intersect>(dl,dr,false)):Plan(std::make_shared<Except>(dl,dr,false));
        auto rewritten_set=DecorrelateInnerQuery::rewrite_domain_joins(outer,set,{condition},options);
        check(bool(std::dynamic_pointer_cast<const Aggregate>(rewritten_set->children()[1])),"Intersect/Except children also remap");
    }
    for(bool semi:{false,true}){
        JoinType::Ptr type=semi?JoinType::Ptr(std::make_shared<LeftSemi>()):JoinType::Ptr(std::make_shared<LeftAnti>());
        auto join=std::make_shared<Join>(dl,dr,type,eq(l,r,options));
        auto conditions=DecorrelateInnerQuery::push_domain_conditions_through_semi_anti_join({condition},*join,options);
        check(conditions.size()==2 && as<EqualNullSafe>(conditions[1])->left()==r && as<EqualNullSafe>(conditions[1])->right()==x,"semi/anti transitive domain condition");
        auto result=as<Join>(DecorrelateInnerQuery::rewrite_domain_joins(outer,join,{condition},options));check(bool(std::dynamic_pointer_cast<const Aggregate>(result->right())),"post set-operation semi/anti right domain is rewritten");
        auto disabled=options;disabled.decorrelate_set_ops_enabled=false;
        check(DecorrelateInnerQuery::push_domain_conditions_through_semi_anti_join({condition},*join,disabled).size()==1,"source config disables transitive addition");
    }
    rejects([&]{DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition},united,row(),options.bind_comparison);},"mismatched output widths rejected");
    rejects([&]{DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition},united,dr,{});},"missing native binding rejected");
    rejects([&]{DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition},united,dr,[](const auto&e){return e;});},"unbound comparison cannot be returned by binder");
}
void deduplicate_contract(const DomainJoinRewriteOptions &options){
    auto a=attr("a"),b=attr("b");auto inner=relation({a,a,b});auto condition=eq(a,b,options);
    auto result=DecorrelateInnerQuery::deduplicate(inner,{condition},AttributeSet(a));auto project=as<Project>(result.first);
    check(project->project_list()[0]==project->project_list()[1] && project->output()[0]->expr_id()!=a->expr_id() && project->output()[2]==b,"duplicate outputs share one fresh alias, other output untouched");
    auto eq_result=as<EqualNullSafe>(result.second[0]);check(eq_result->left()->semantic_equals(*project->output()[0]) && eq_result->right()==b,"conditions remapped to aliased output");
    auto identity=DecorrelateInnerQuery::deduplicate(inner,{condition},AttributeSet(attr("other")));
    check(identity.first==inner && identity.second[0]==condition,"no collision returns original plan/conditions");
}
}
int main(){try{duckdb::DuckDB db(nullptr);duckdb::Connection connection(db);
 DomainJoinRewriteOptions options;options.bind_comparison=[&](auto e){return cspark::CatalystExpressionCompiler(connection,AttributeSeq({})).bind_comparison(e);};
 node_contract();rewrite_and_guards(options);set_ops(options);deduplicate_contract(options);
 std::cout<<"DomainJoin node and lowering contracts passed\n";return 0;
}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
