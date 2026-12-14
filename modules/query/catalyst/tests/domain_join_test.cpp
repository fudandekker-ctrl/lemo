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
#include "lemo/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}

using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;
void check(bool v,const char *m){if(!v)throw std::runtime_error(m);}
template<class T,class U> auto as(const PlanningBorrow<const U> &p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected domain rewrite node");return r;}
template<class Error=std::invalid_argument,class F>void rejects(F f,const char *m){bool rejected=false;try{f();}catch(const Error &){rejected=true;}check(rejected,m);}
auto attr(const std::string &name,bool nullable=false){return make<AttributeReference>(name,duckdb::LogicalType::INTEGER,nullable);}
auto row(){return make<OneRowRelation>();}
auto relation(LogicalPlan::Attributes attrs){return make<LocalRelation>(std::move(attrs));}
Expr eq(Expr l,Expr r,const DomainJoinRewriteOptions &options){return options.bind_comparison(make<EqualNullSafe>(l,r));}
void node_contract(){
    auto d=attr("domain"),x=attr("x");auto child=relation({x});auto inner=make<DomainJoin>(LogicalPlan::Attributes{d},child);
    check(inner->output().size()==2 && inner->output().at(0)==d && inner->output().at(1)==x,"domain attrs precede child");
    check(inner->produced_attributes()==AttributeSet(d) && inner->missing_input().empty(),"domain attributes locally produced");
    auto left=make<DomainJoin>(LogicalPlan::Attributes{d},child,make<LeftOuter>());
    check(!left->output().at(0)->nullable() && left->output().at(1)->nullable() && left->output().at(1)->expr_id()==x->expr_id(),"LeftOuter only widens child nullability, retaining ExprId");
    auto duplicate=make<DomainJoin>(LogicalPlan::Attributes{d},child);
    check(inner->fast_equals(*duplicate) && inner->hash_code()==duplicate->hash_code(),"structural equality and hash");
    auto replacement=attr("replacement");auto copied=as<DomainJoin>(inner->transform_expressions([&](const Expr&e)->std::optional<Expr>{if(e==d)return replacement;return {};}));
    check(copied->domain_attrs().at(0)==replacement && copied->child()==child,"domain attributes participate in expression rewrite");
    check(as<DomainJoin>(inner->with_new_children({row()}))->domain_attrs().at(0)==d,"child copy preserves domain");
    rejects([&]{make<DomainJoin>(LogicalPlan::Attributes{d},child,make<LeftSemi>());},"only Inner and LeftOuter legal");
    rejects([&]{make<DomainJoin>(LogicalPlan::Attributes{nullptr},child);},"null domain attr rejected");
}
void rewrite_and_guards(const DomainJoinRewriteOptions &options){
    auto x=attr("outer"),d=attr("domain"),y=attr("inner");auto outer=relation({x}),child=relation({y});
    auto domain=make<DomainJoin>(LogicalPlan::Attributes{d},child);auto condition=eq(d,x,options);
    auto joined=as<Join>(DecorrelateInnerQuery::rewrite_domain_joins(outer,domain,{condition},options));auto aggregate=as<Aggregate>(joined->left());
    check(aggregate->child()==outer && aggregate->grouping_expressions().at(0)==x && aggregate->output().at(0)->expr_id()==d->expr_id(),"domain is grouped outer values with original inner output identity");
    check(joined->right()==child && dynamic_cast<const Inner*>([&]{const auto local=joined->join_type();return local?&*local:nullptr;}()) && !joined->condition(),"source Inner domain becomes unconditional join");
    auto one=make<DomainJoin>(LogicalPlan::Attributes{d},row());
    check(bool(planning_cast<const Aggregate>(DecorrelateInnerQuery::rewrite_domain_joins(outer,one,{condition},options))),"OneRowRelation special case elides join");
    auto null_group=as<Aggregate>(DecorrelateInnerQuery::rewrite_domain_joins(outer,one,{make<IsNull>(d)},options));
    auto null_value=as<Literal>(null_group->grouping_expressions().at(0));check(null_value->value().IsNull() && null_value->data_type()==d->data_type(),"IsNull reconstructs typed NULL domain value");
    auto list_type=duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    auto annotations=TypeAnnotations::collection(list_type,false);
    auto list_attr=make<AttributeReference>("list_domain",list_type,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},annotations);
    auto list_domain=make<DomainJoin>(LogicalPlan::Attributes{list_attr},row());
    auto list_group=as<Aggregate>(DecorrelateInnerQuery::rewrite_domain_joins(outer,list_domain,{make<IsNull>(list_attr)},options));
    check(same_type_annotations(list_group->grouping_expressions().at(0)->type_annotations(),annotations) &&
          same_type_annotations(list_group->output().at(0)->type_annotations(),annotations),"typed NULL domain preserves nested planning attachments");
    rejects<std::logic_error>([&]{DecorrelateInnerQuery::rewrite_domain_joins(outer,domain,{},options);},"incomplete domain conditions rejected");
    auto nested_inner=make<DomainJoin>(LogicalPlan::Attributes{d},one);
    rejects<std::logic_error>([&]{DecorrelateInnerQuery::rewrite_domain_joins(outer,nested_inner,{condition},options);},"Inner domain child cannot enclose another domain");
    auto missing_condition=make<DomainJoin>(LogicalPlan::Attributes{d},child,make<LeftOuter>());
    rejects<std::logic_error>([&]{DecorrelateInnerQuery::rewrite_domain_joins(outer,missing_condition,{condition},options);},"LeftOuter requires explicit condition");
    auto inside=attr("inside");auto nested=make<DomainJoin>(LogicalPlan::Attributes{inside},row());
    auto left=make<DomainJoin>(LogicalPlan::Attributes{d},nested,make<LeftOuter>(),eq(inside,d,options));
    auto left_result=as<Join>(DecorrelateInnerQuery::rewrite_domain_joins(outer,left,{condition},options));
    check(dynamic_cast<const LeftOuter*>([&]{const auto local=left_result->join_type();return local?&*local:nullptr;}()) && left_result->condition()==left->condition(),"COUNT-bug outer join preserves actual join condition");
    auto nested_aggregate=as<Aggregate>(left_result->right());check(nested_aggregate->grouping_expressions().at(0)==x && nested_aggregate->output().at(0)->expr_id()==inside->expr_id(),"outer domain condition supplies recursive inner mapping");
    rejects([&]{DecorrelateInnerQuery::rewrite_domain_joins(nullptr,one,{condition},options);},"null outer plan rejected");
    check(DecorrelateInnerQuery::rewrite_domain_joins(outer,child,{},options)==child,"ordinary leaf unchanged");
}
void set_ops(const DomainJoinRewriteOptions &options){
    auto x=attr("outer"),l=attr("left"),r=attr("right");auto outer=relation({x});
    auto dl=make<DomainJoin>(LogicalPlan::Attributes{l},row()),dr=make<DomainJoin>(LogicalPlan::Attributes{r},row());
    auto united=make<Union>(dl,dr);auto condition=eq(l,x,options);
    auto mapped=DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition,make<IsNull>(l)},united,dr,options.bind_comparison);
    auto m=as<EqualNullSafe>(mapped.at(0));check(mapped.size()==1 && m->left()==r && m->right()==x && m->binding_matches_input(),"set op remaps inner lhs only, retaining native equality binding");
    auto rewritten=as<Union>(DecorrelateInnerQuery::rewrite_domain_joins(outer,united,{condition},options));
    check(as<Aggregate>(rewritten->children()[0])->output().at(0)->expr_id()==l->expr_id() && as<Aggregate>(rewritten->children()[1])->output().at(0)->expr_id()==r->expr_id(),"Union children retain individual domain output identities");
    for(bool intersect:{false,true}){
        Plan set=intersect?Plan(make<Intersect>(dl,dr,false)):Plan(make<Except>(dl,dr,false));
        auto rewritten_set=DecorrelateInnerQuery::rewrite_domain_joins(outer,set,{condition},options);
        check(bool(planning_cast<const Aggregate>(rewritten_set->children()[1])),"Intersect/Except children also remap");
    }
    for(bool semi:{false,true}){
        JoinType::Ptr type=semi?JoinType::Ptr(make<LeftSemi>()):JoinType::Ptr(make<LeftAnti>());
        auto join=make<Join>(dl,dr,type,eq(l,r,options));
        auto conditions=DecorrelateInnerQuery::push_domain_conditions_through_semi_anti_join({condition},*join,options);
        check(conditions.size()==2 && as<EqualNullSafe>(conditions[1])->left()==r && as<EqualNullSafe>(conditions[1])->right()==x,"semi/anti transitive domain condition");
        auto result=as<Join>(DecorrelateInnerQuery::rewrite_domain_joins(outer,join,{condition},options));check(bool(planning_cast<const Aggregate>(result->right())),"post set-operation semi/anti right domain is rewritten");
        auto disabled=options;disabled.decorrelate_set_ops_enabled=false;
        check(DecorrelateInnerQuery::push_domain_conditions_through_semi_anti_join({condition},*join,disabled).size()==1,"source config disables transitive addition");
    }
    rejects([&]{DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition},united,row(),options.bind_comparison);},"mismatched output widths rejected");
    rejects([&]{DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition},united,dr,{});},"missing native binding rejected");
    rejects([&]{DecorrelateInnerQuery::push_domain_conditions_through_set_operation({condition},united,dr,closure<CorrelationComparisonBinder>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,PlanningBorrow<const BinaryComparison> e){return e;}));},"unbound comparison cannot be returned by binder");
}
void deduplicate_contract(const DomainJoinRewriteOptions &options){
    auto a=attr("a"),b=attr("b");auto inner=relation({a,a,b});auto condition=eq(a,b,options);
    auto result=DecorrelateInnerQuery::deduplicate(inner,{condition},AttributeSet(a));auto project=as<Project>(result.first);
    check(project->project_list()[0]==project->project_list()[1] && project->output().at(0)->expr_id()!=a->expr_id() && project->output().at(2)==b,"duplicate outputs share one fresh alias, other output untouched");
    auto eq_result=as<EqualNullSafe>(result.second.at(0));check(eq_result->left()->semantic_equals(*project->output().at(0)) && eq_result->right()==b,"conditions remapped to aliased output");
    auto identity=DecorrelateInnerQuery::deduplicate(inner,{condition},AttributeSet(attr("other")));
    check(identity.first==inner && identity.second.at(0)==condition,"no collision returns original plan/conditions");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB db(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
        DomainJoinRewriteOptions options;options.bind_comparison=closure<CorrelationComparisonBinder>(Captures{qualify_native(lease)},[](PlanningOwnerAccess &,const Captures &captures,PlanningBorrow<const BinaryComparison> e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).bind_comparison(e);});
        scenario(options);
    });
}
} // namespace

TEST(DomainJoin, NodeContract) {
    with_fixture([](auto &) { node_contract(); });
}

TEST(DomainJoin, RewriteAndGuards) {
    with_fixture([](auto &options) { rewrite_and_guards(options); });
}

TEST(DomainJoin, SetOps) {
    with_fixture([](auto &options) { set_ops(options); });
}

TEST(DomainJoin, DeduplicateContract) {
    with_fixture([](auto &options) { deduplicate_contract(options); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
