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
#include "lemo/catalyst/analysis/resolve_with_cte.hpp"
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/analysis/resolve_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/planning_heap.hpp"
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
using Plan=LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void error(F action,const std::string &expected){try{action();}catch(const AnalysisException &e){check(e.condition==expected && e.sql_state=="42836","recursive error identity");return;}throw std::runtime_error("expected recursive CTE error");}
auto ref(int64_t id,bool recursive=false){return make<CTERelationRef>(id,false,LogicalPlan::Attributes{},false,std::nullopt,recursive);}
auto alias(Plan p){return make<SubqueryAlias>("t",std::move(p));}
auto data(){return make<LocalRelation>(LogicalPlan::Attributes{make<AttributeReference>("a",duckdb::LogicalType::INTEGER,false)});}
class Host final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Host>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "CTEAnalysisContractHost";}
    std::vector<Batch>batches()const override{return {Batch{"source-order CTE subset",fixed_point(20,true),{make<DeduplicateRelations>(),make<ResolveSubqueryColumnAliases>(),make<ResolveWithCTE>()}}};}
private:PlanningFields<>fields_;
};
void regular_references() {
    auto rule=make<ResolveWithCTE>();auto source=data();
    auto definition=make<CTERelationDef>(source,11);
    auto pending=make<CTERelationRef>(11,false,LogicalPlan::Attributes{},true,Statistics(9),true);
    auto plan=make<WithCTE>(pending,WithCTE::Definitions{definition});
    auto result=cast<const WithCTE>(rule->apply(plan));
    auto resolved=cast<const CTERelationRef>(result->plan());
    check(resolved && resolved->resolved() && resolved->output()==definition->output() && !resolved->is_streaming(),"reference takes resolved definition output and stream state");
    check(!resolved->stats_opt() && !resolved->recursive(),"source constructor resets old stats and recursive marker");
    check(rule->apply(result)->fast_equals(*result),"resolved reference stable");
    check(rule->apply(ref(11))->output().empty(),"map is invocation-local and unknown ref waits");
    auto second=make<CTERelationDef>(ref(11),12);
    auto chain=make<WithCTE>(ref(12),WithCTE::Definitions{definition,second});
    auto host=make<Host>();auto chained=cast<const WithCTE>(host->execute(chain));
    auto chained_ref=cast<const CTERelationRef>(chained->plan());
    check(chained->resolved() && chained_ref && chained_ref->cte_id()==12 && chained_ref->output().size()==source->output().size() &&
        chained_ref->output().at(0)->data_type()==source->output().at(0)->data_type(),"definition dependency resolves through real deduplication and fixed-point propagation");
    auto scalar=make<ScalarSubquery>(ref(11));
    auto subquery=make<Project>(Project::ProjectList{make<Alias>(scalar,"sub")},source);
    auto embedded=cast<const WithCTE>(rule->apply(make<WithCTE>(subquery,WithCTE::Definitions{definition})));
    auto project=cast<const Project>(embedded->plan());
    auto out=cast<const ScalarSubquery>(cast<const Alias>(project->project_list()[0])->child());
    check(out->plan()->resolved() && out->expr_id()==scalar->expr_id(),"embedded subquery shares definition map and keeps expression identity");
    auto analyzed=make<WithCTE>(ref(11),WithCTE::Definitions{definition});analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed host skipped");
}
void recursive_shapes() {
    auto rule=make<ResolveWithCTE>();
    for(bool distinct:{false,true})for(bool names:{false,true}) {
        auto anchor=data();Plan recursion=alias(ref(23,true));
        Plan body=make<Union>(anchor,recursion);
        if(distinct)body=make<Distinct>(body);
        if(names)body=make<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"renamed"},body);
        auto original=CTERelationDef::OriginalPlanWithPredicates{anchor,{Literal::true_literal()}};
        auto definition=make<CTERelationDef>(alias(body),23,original,true);
        auto input=make<WithCTE>(ref(23),WithCTE::Definitions{definition});
        auto first=cast<const WithCTE>(rule->apply(input));
        auto rewritten_def=first->cte_defs().at(0);
        auto outer=cast<const SubqueryAlias>(rewritten_def->child());
        Plan loop_plan=outer->child();
        if(names)loop_plan=cast<const UnresolvedSubqueryColumnAliases>(loop_plan)->child();
        auto loop=cast<const UnionLoop>(loop_plan);
        check(loop && loop->id()==23 && !rewritten_def->has_self_reference_as_cte_ref() && rewritten_def->has_self_reference_as_union_loop_ref(),"four source shapes replace self reference with loop");
        check(rewritten_def->under_subquery() && rewritten_def->original_plan_with_predicates().value().first==anchor,"definition copy retains side metadata");
        Plan term=loop->recursion();
        if(distinct) {
            auto except=cast<const Except>(term);
            auto accumulated=cast<const UnionLoopRef>(except->right());
            check(except && !except->is_all() && accumulated && accumulated->accumulated() && cast<const Distinct>(loop->anchor()),"UNION distinct excludes accumulated prior rows");
            term=except->left();
        } else check(loop->anchor()==anchor,"UNION ALL retains anchor");
        Plan reference=cast<const SubqueryAlias>(term)->child();
        if(names)reference=cast<const UnresolvedSubqueryColumnAliases>(reference)->child();
        auto iteration=cast<const UnionLoopRef>(reference);
        check(iteration && !iteration->accumulated() && iteration->output()==anchor->output(),"recursive reference consumes current iteration anchor schema");
        auto host=make<Host>();auto final=cast<const WithCTE>(host->execute(first));
        if (!final->resolved() || !final->plan()->resolved() || final->output().size()!=1) {
            throw std::runtime_error("recursive fixed point unresolved: distinct="+std::to_string(distinct)+", names="+std::to_string(names)+"\n"+final->tree_string());
        }
        check(final->output().at(0)->name()==(names?"renamed":"a"),"recursive column aliases recovered after loop rewrite");
    }
}
void rejects_and_waits() {
    auto rule=make<ResolveWithCTE>();auto anchor=data();
    auto multiple=make<CTERelationDef>(alias(make<Union>(anchor,make<Union>(ref(31,true),ref(31,true)))),31);
    error([&]{rule->apply(make<WithCTE>(ref(31),WithCTE::Definitions{multiple}));},"INVALID_RECURSIVE_REFERENCE.NUMBER");
    auto invalid=make<CTERelationDef>(make<Union>(anchor,ref(32,true)),32);
    error([&]{rule->apply(make<WithCTE>(ref(32),WithCTE::Definitions{invalid}));},"INVALID_RECURSIVE_CTE");
    auto by_name=make<CTERelationDef>(alias(make<Union>(LogicalPlan::Children{anchor,ref(33,true)},true,false)),33);
    error([&]{rule->apply(make<WithCTE>(ref(33),WithCTE::Definitions{by_name}));},"INVALID_RECURSIVE_CTE");
    auto waiting=make<CTERelationDef>(alias(make<Union>(ref(99),ref(34,true))),34);
    auto plan=make<WithCTE>(ref(34),WithCTE::Definitions{waiting});check(rule->apply(plan)->fast_equals(*plan),"unresolved anchor waits");
}
void positions() {
    auto ordinary=data();auto recursive=make<UnionLoopRef>(55,ordinary->output(),false);
    auto join=[&](JoinType::Ptr type,bool left){return make<Join>(left?Plan(recursive):Plan(ordinary),left?Plan(ordinary):Plan(recursive),type);};
    for(const auto &type:std::vector<JoinType::Ptr>{make<Inner>(),make<LeftOuter>(),make<LeftSemi>(),make<LeftAnti>()})ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(type,true),55);
    ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(make<RightOuter>(),false),55);
    for(const auto &type:std::vector<JoinType::Ptr>{make<LeftOuter>(),make<LeftSemi>(),make<LeftAnti>(),make<FullOuter>(),make<Cross>()})error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(type,false),55);},"INVALID_RECURSIVE_REFERENCE.PLACE");
    error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(join(make<RightOuter>(),true),55);},"INVALID_RECURSIVE_REFERENCE.PLACE");
    auto aggregate=make<Aggregate>(Expression::Children{},Aggregate::AggregateList{},recursive);
    error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(aggregate,55);},"INVALID_RECURSIVE_REFERENCE.PLACE");
    ResolveWithCTE::check_if_self_reference_is_placed_correctly(aggregate,77);
    error([&]{ResolveWithCTE::check_if_self_reference_is_placed_correctly(recursive,55,false);},"INVALID_RECURSIVE_REFERENCE.PLACE");
}
}

TEST(ResolveWithCte, RegularReferences) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { regular_references(); });
}

TEST(ResolveWithCte, RecursiveShapes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { recursive_shapes(); });
}

TEST(ResolveWithCte, RejectsAndWaits) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { rejects_and_waits(); });
}

TEST(ResolveWithCte, Positions) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { positions(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
