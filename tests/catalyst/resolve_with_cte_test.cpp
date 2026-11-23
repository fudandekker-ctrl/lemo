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
#include "cspark/catalyst/analysis/resolve_with_cte.hpp"
#include "cspark/catalyst/analysis/deduplicate_relations.hpp"
#include "cspark/catalyst/analysis/resolve_subquery_column_aliases.hpp"
#include "cspark/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan=LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void error(F action,const std::string &expected){try{action();}catch(const AnalysisException &e){check(e.condition==expected && e.sql_state=="42836","recursive error identity");return;}throw std::runtime_error("expected recursive CTE error");}
auto ref(int64_t id,bool recursive=false){return std::make_shared<CTERelationRef>(id,false,LogicalPlan::Attributes{},false,std::nullopt,recursive);}
auto alias(Plan p){return std::make_shared<SubqueryAlias>("t",std::move(p));}
auto data(){return std::make_shared<LocalRelation>(LogicalPlan::Attributes{std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER,false)});}
class Host final:public RuleExecutor<LogicalPlan> {
protected:
    std::string name()const override{return "CTEAnalysisContractHost";}
    std::vector<Batch>batches()const override{return {Batch{"source-order CTE subset",fixed_point(20,true),{std::make_shared<DeduplicateRelations>(),std::make_shared<ResolveSubqueryColumnAliases>(),std::make_shared<ResolveWithCTE>()}}};}
};
void regular_references() {
    ResolveWithCTE rule;auto source=data();
    auto definition=std::make_shared<CTERelationDef>(source,11);
    auto pending=std::make_shared<CTERelationRef>(11,false,LogicalPlan::Attributes{},true,Statistics(9),true);
    auto plan=std::make_shared<WithCTE>(pending,WithCTE::Definitions{definition});
    auto result=std::dynamic_pointer_cast<const WithCTE>(rule.apply(plan));
    auto resolved=std::dynamic_pointer_cast<const CTERelationRef>(result->plan());
    check(resolved && resolved->resolved() && resolved->output()==definition->output() && !resolved->is_streaming(),"reference takes resolved definition output and stream state");
    check(!resolved->stats_opt() && !resolved->recursive(),"source constructor resets old stats and recursive marker");
    check(rule.apply(result)->fast_equals(*result),"resolved reference stable");
    check(rule.apply(ref(11))->output().empty(),"map is invocation-local and unknown ref waits");
    auto second=std::make_shared<CTERelationDef>(ref(11),12);
    auto chain=std::make_shared<WithCTE>(ref(12),WithCTE::Definitions{definition,second});
    Host host;auto chained=std::dynamic_pointer_cast<const WithCTE>(host.execute(chain));
    auto chained_ref=std::dynamic_pointer_cast<const CTERelationRef>(chained->plan());
    check(chained->resolved() && chained_ref && chained_ref->cte_id()==12 && chained_ref->output().size()==source->output().size() &&
        chained_ref->output()[0]->data_type()==source->output()[0]->data_type(),"definition dependency resolves through real deduplication and fixed-point propagation");
    auto scalar=std::make_shared<ScalarSubquery>(ref(11));
    auto subquery=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(scalar,"sub")},source);
    auto embedded=std::dynamic_pointer_cast<const WithCTE>(rule.apply(std::make_shared<WithCTE>(subquery,WithCTE::Definitions{definition})));
    auto project=std::dynamic_pointer_cast<const Project>(embedded->plan());
    auto out=std::dynamic_pointer_cast<const ScalarSubquery>(std::dynamic_pointer_cast<const Alias>(project->project_list()[0])->child());
    check(out->plan()->resolved() && out->expr_id()==scalar->expr_id(),"embedded subquery shares definition map and keeps expression identity");
    auto analyzed=std::make_shared<WithCTE>(ref(11),WithCTE::Definitions{definition});analyzed->set_analyzed();check(rule.apply(analyzed)==analyzed,"analyzed host skipped");
}
void recursive_shapes() {
    ResolveWithCTE rule;
    for(bool distinct:{false,true})for(bool names:{false,true}) {
        auto anchor=data();Plan recursion=alias(ref(23,true));
        Plan body=std::make_shared<Union>(anchor,recursion);
        if(distinct)body=std::make_shared<Distinct>(body);
        if(names)body=std::make_shared<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"renamed"},body);
        auto original=CTERelationDef::OriginalPlanWithPredicates{anchor,{Literal::true_literal()}};
        auto definition=std::make_shared<CTERelationDef>(alias(body),23,original,true);
        auto input=std::make_shared<WithCTE>(ref(23),WithCTE::Definitions{definition});
        auto first=std::dynamic_pointer_cast<const WithCTE>(rule.apply(input));
        auto rewritten_def=first->cte_defs()[0];
        auto outer=std::dynamic_pointer_cast<const SubqueryAlias>(rewritten_def->child());
        Plan loop_plan=outer->child();
        if(names)loop_plan=std::dynamic_pointer_cast<const UnresolvedSubqueryColumnAliases>(loop_plan)->child();
        auto loop=std::dynamic_pointer_cast<const UnionLoop>(loop_plan);
        check(loop && loop->id()==23 && !rewritten_def->has_self_reference_as_cte_ref() && rewritten_def->has_self_reference_as_union_loop_ref(),"four source shapes replace self reference with loop");
        check(rewritten_def->under_subquery() && rewritten_def->original_plan_with_predicates()->first==anchor,"definition copy retains side metadata");
        Plan term=loop->recursion();
        if(distinct) {
            auto except=std::dynamic_pointer_cast<const Except>(term);
            auto accumulated=std::dynamic_pointer_cast<const UnionLoopRef>(except->right());
            check(except && !except->is_all() && accumulated && accumulated->accumulated() && std::dynamic_pointer_cast<const Distinct>(loop->anchor()),"UNION distinct excludes accumulated prior rows");
            term=except->left();
        } else check(loop->anchor()==anchor,"UNION ALL retains anchor");
        Plan reference=std::dynamic_pointer_cast<const SubqueryAlias>(term)->child();
        if(names)reference=std::dynamic_pointer_cast<const UnresolvedSubqueryColumnAliases>(reference)->child();
        auto iteration=std::dynamic_pointer_cast<const UnionLoopRef>(reference);
        check(iteration && !iteration->accumulated() && iteration->output()==anchor->output(),"recursive reference consumes current iteration anchor schema");
        Host host;auto final=std::dynamic_pointer_cast<const WithCTE>(host.execute(first));
        if (!final->resolved() || !final->plan()->resolved() || final->output().size()!=1) {
            throw std::runtime_error("recursive fixed point unresolved: distinct="+std::to_string(distinct)+", names="+std::to_string(names)+"\n"+final->tree_string());
        }
        check(final->output()[0]->name()==(names?"renamed":"a"),"recursive column aliases recovered after loop rewrite");
    }
}
void rejects_and_waits() {
    ResolveWithCTE rule;auto anchor=data();
    auto multiple=std::make_shared<CTERelationDef>(alias(std::make_shared<Union>(anchor,std::make_shared<Union>(ref(31,true),ref(31,true)))),31);
    error([&]{rule.apply(std::make_shared<WithCTE>(ref(31),WithCTE::Definitions{multiple}));},"INVALID_RECURSIVE_REFERENCE.NUMBER");
    auto invalid=std::make_shared<CTERelationDef>(std::make_shared<Union>(anchor,ref(32,true)),32);
    error([&]{rule.apply(std::make_shared<WithCTE>(ref(32),WithCTE::Definitions{invalid}));},"INVALID_RECURSIVE_CTE");
    auto by_name=std::make_shared<CTERelationDef>(alias(std::make_shared<Union>(LogicalPlan::Children{anchor,ref(33,true)},true,false)),33);
    error([&]{rule.apply(std::make_shared<WithCTE>(ref(33),WithCTE::Definitions{by_name}));},"INVALID_RECURSIVE_CTE");
    auto waiting=std::make_shared<CTERelationDef>(alias(std::make_shared<Union>(ref(99),ref(34,true))),34);
    auto plan=std::make_shared<WithCTE>(ref(34),WithCTE::Definitions{waiting});check(rule.apply(plan)->fast_equals(*plan),"unresolved anchor waits");
}
void positions() {
    auto ordinary=data();auto recursive=std::make_shared<UnionLoopRef>(55,ordinary->output(),false);
    auto join=[&](JoinType::Ptr type,bool left){return std::make_shared<Join>(left?Plan(recursive):Plan(ordinary),left?Plan(ordinary):Plan(recursive),type);};
    for(const auto &type:std::vector<JoinType::Ptr>{std::make_shared<Inner>(),std::make_shared<LeftOuter>(),std::make_shared<LeftSemi>(),std::make_shared<LeftAnti>()})ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(type,true),55);
    ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(std::make_shared<RightOuter>(),false),55);
    for(const auto &type:std::vector<JoinType::Ptr>{std::make_shared<LeftOuter>(),std::make_shared<LeftSemi>(),std::make_shared<LeftAnti>(),std::make_shared<FullOuter>(),std::make_shared<Cross>()})error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(type,false),55);},"INVALID_RECURSIVE_REFERENCE.PLACE");
    error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(std::make_shared<RightOuter>(),true),55);},"INVALID_RECURSIVE_REFERENCE.PLACE");
    auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{},recursive);
    error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(aggregate,55);},"INVALID_RECURSIVE_REFERENCE.PLACE");
    ResolveWithCTE::check_if_self_reference_is_placed_correctly(aggregate,77);
    error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(recursive,55,false);},"INVALID_RECURSIVE_REFERENCE.PLACE");
}
}
int main(){try{regular_references();recursive_shapes();rejects_and_waits();positions();std::cout<<"CTE resolution contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
