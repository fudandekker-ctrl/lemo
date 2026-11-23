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
#include "cspark/catalyst/optimizer/pushdown_predicates_and_prune_columns_for_cte_def.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
using Def = std::shared_ptr<const CTERelationDef>;
using Ref = std::shared_ptr<const CTERelationRef>;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class T, class U> auto as(const std::shared_ptr<U> &p) {
    auto result = std::dynamic_pointer_cast<const T>(p);
    check(bool(result), "unexpected CTE plan shape"); return result;
}
template<class F> void rejects(F f, const char *message) {
    bool rejected = false; try { f(); } catch (const std::exception &) { rejected = true; }
    check(rejected, message);
}
auto attr(const std::string &name) { return std::make_shared<AttributeReference>(name, duckdb::LogicalType::INTEGER, true); }
auto literal(int n) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
auto definition() {
    return std::make_shared<CTERelationDef>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr("a"),attr("b"),attr("c")}));
}
Ref cte_ref(const Def &d) {
    auto r = std::make_shared<CTERelationRef>(d->id(), true, d->output(), false, Statistics(123, BigInt(7)), true);
    return as<CTERelationRef>(r->new_instance());
}
Plan with(Plan body, WithCTE::Definitions defs) { return std::make_shared<WithCTE>(body, std::move(defs)); }
Plan project(Plan p, std::initializer_list<size_t> indices) {
    Project::ProjectList names; const auto output=p->output();
    for (auto i:indices) names.push_back(output.at(i));
    return std::make_shared<Project>(std::move(names),p);
}
Expr eq(duckdb::Connection &connection, Expr a, Expr b) {
    return cspark::CatalystExpressionCompiler(connection,AttributeSeq({})).bind_comparison(std::make_shared<EqualTo>(a,b));
}
class LocalBatch final : public RuleExecutor<LogicalPlan> {
public:
    LocalBatch() : push_(std::make_shared<PushdownPredicatesAndPruneColumnsForCTEDef>()), clean_(std::make_shared<CleanUpTempCTEInfo>()) {}
    std::string name() const override { return "CTEPushdownFixture"; }
    std::vector<Batch> batches() const override {
        return {{"CTE pushdown fixture", fixed_point(8), {push_}}, {"Clean Up Temporary CTE Info", once, {clean_}}};
    }
private:
    const std::shared_ptr<const Rule<LogicalPlan>> push_, clean_;
};
void combined_and_fixed_point(duckdb::Connection &connection) {
    auto d=definition();auto l=cte_ref(d),r=cte_ref(d);
    auto lp=project(std::make_shared<Filter>(eq(connection,l->output()[0],literal(1)),l),{0});
    auto rp=project(std::make_shared<Filter>(eq(connection,r->output()[0],literal(2)),r),{0});
    auto input=with(std::make_shared<Union>(lp,rp),{d});
    PushdownPredicatesAndPruneColumnsForCTEDef rule;
    auto result=as<WithCTE>(rule.apply(input));auto next=result->cte_defs()[0];
    auto filter=as<Filter>(next->child());auto combined=as<Or>(filter->condition());
    check(combined->left()->semantic_equals(*eq(connection,d->output()[0],literal(1))) &&
          combined->right()->semantic_equals(*eq(connection,d->output()[0],literal(2))),"per-reference AND predicates combined by OR in definition scope");
    auto pruned=as<Project>(filter->child());
    check(pruned->child()==d->child() && pruned->output().size()==1 && pruned->output()[0]->expr_id()==d->output()[0]->expr_id(),"only needed definition column retained");
    check(next->original_plan_with_predicates()->first==d->child() && next->original_plan_with_predicates()->second.size()==2,"original child and both prior predicates stored");
    auto union_plan=as<Union>(result->plan());
    for (size_t i=0;i<2;++i) {
        auto p=as<Project>(union_plan->children()[i]);auto f=as<Filter>(p->child());auto rr=as<CTERelationRef>(f->child());auto old=i==0?l:r;
        check(rr->output().size()==1 && rr->output()[0]->expr_id()==old->output()[0]->expr_id(),"pruned ref retains its own identity");
        check(rr->resolved() && rr->recursive() && !rr->is_streaming() && rr->stats_opt()==old->stats_opt(),"reference flags and stats preserved");
    }
    check(rule.apply(result)->fast_equals(*result),"same predicates converge without stacking Filter or Project");
    auto final=as<WithCTE>(LocalBatch().execute(input));
    check(!final->cte_defs()[0]->original_plan_with_predicates() && as<Filter>(final->cte_defs()[0]->child()),"real fixed-point then cleanup consumption");
    auto changed_body=project(std::make_shared<Filter>(eq(connection,as<CTERelationRef>(as<Filter>(as<Project>(union_plan->children()[0])->child())->child())->output()[0],literal(3)),
        as<Filter>(as<Project>(union_plan->children()[0])->child())->child()),{0});
    auto changed=as<WithCTE>(rule.apply(with(changed_body,{next})));auto rebuilt=as<Filter>(changed->cte_defs()[0]->child());
    check(as<Project>(rebuilt->child())->child()==d->child() && !std::dynamic_pointer_cast<const Filter>(as<Project>(rebuilt->child())->child()),"new predicate rebuilds from original child");
    check(rebuilt->condition()->semantic_equals(*eq(connection,d->output()[0],literal(3))),"old disjunction replaced by current reference predicates");
}
void pruning_and_true(duckdb::Connection &connection) {
    auto d=definition();auto l=cte_ref(d),r=cte_ref(d);PushdownPredicatesAndPruneColumnsForCTEDef rule;
    auto lp=project(std::make_shared<Filter>(eq(connection,l->output()[1],literal(1)),l),{0});
    auto rp=project(r,{0});auto result=as<WithCTE>(rule.apply(with(std::make_shared<Union>(lp,rp),{d})));
    auto next=result->cte_defs()[0];
    check(!std::dynamic_pointer_cast<const Filter>(next->child()) && next->output().size()==2,"unfiltered reference suppresses all predicate pushdown but keeps pruning");
    check(next->child()->output_set().contains(*d->output()[0]) && next->child()->output_set().contains(*d->output()[1]),"predicate-only column remains needed");
    auto reversed=project(r,{2,1,0});auto unchanged=as<WithCTE>(rule.apply(with(reversed,{d})));
    check(unchanged->cte_defs()[0]==d && as<Project>(unchanged->plan())->child()==r,"no pruning preserves original reference order and pointer");
    auto base=std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr("x"),attr("y"),attr("z")});
    auto values=base->output();auto dup=std::make_shared<CTERelationDef>(std::make_shared<Project>(Project::ProjectList{values[0],values[0],values[1],values[2]},base));
    auto dr=cte_ref(dup);auto duplicate_result=as<WithCTE>(rule.apply(with(project(dr,{0,2,3}),{dup})));
    check(duplicate_result->cte_defs()[0]==dup && dup->output().size()==4,"SPARK-44934 compare distinct outputSet size, not output vector size");
    auto constant=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(literal(1),"one")},r);
    auto zero=as<WithCTE>(rule.apply(with(constant,{d})));
    check(zero->cte_defs()[0]->output().empty() && as<CTERelationRef>(as<Project>(zero->plan())->child())->output().empty(),"no references permits zero-column definition and ref");
    auto all_predicates=std::make_shared<And>(eq(connection,l->output()[0],literal(1)),eq(connection,l->output()[1],literal(2)));
    auto and_result=as<WithCTE>(rule.apply(with(project(std::make_shared<Filter>(all_predicates,l),{0}),{d})));
    check(and_result->cte_defs()[0]->original_plan_with_predicates()->second.size()==1 &&
          as<Filter>(and_result->cte_defs()[0]->child())->condition()->references().size()==2,"one reference predicates joined with AND and all used columns retained");
    auto foreign=attr("foreign");auto foreign_result=as<WithCTE>(rule.apply(with(project(std::make_shared<Filter>(eq(connection,l->output()[0],foreign),l),{0}),{d})));
    check(foreign_result->cte_defs()[0]==d,"foreign references neither pushed nor pruned unsafely");
}
// Planning metadata only. No C++ boolean computation or random evaluator.
class Volatile final : public NondeterministicExpression<LeafExpression> {
public:
    bool nullable() const override{return false;}
    duckdb::LogicalType data_type() const override{return duckdb::LogicalType::BOOLEAN;}
    std::string node_name() const override{return "VolatileMetadataFixture";}
    std::string arg_string(size_t) const override{return {};}
    std::string code_arguments() const override{return {};}
    JsonFields json_fields() const override{return {};}
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<Volatile>(); }
};
void boundaries(duckdb::Connection &connection) {
    PushdownPredicatesAndPruneColumnsForCTEDef rule;CleanUpTempCTEInfo clean;
    auto d=definition();auto r=cte_ref(d);auto predicate=eq(connection,r->output()[0],literal(1));
    auto input=with(project(std::make_shared<Filter>(predicate,r),{0}),{d});
    auto root=std::make_shared<Subquery>(input,false);check(rule.apply(root)==root,"top Subquery skipped");
    auto no_cte=std::make_shared<OneRowRelation>();check(rule.apply(no_cte)==no_cte,"no CTE pattern returns same tree");
    auto hidden=std::make_shared<ScalarSubquery>(input);auto host=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(hidden,"scalar")},no_cte);
    auto held_result=as<Project>(rule.apply(host));auto held=as<ScalarSubquery>(as<Alias>(held_result->project_list()[0])->child());
    auto inner=as<WithCTE>(held->plan());check(bool(inner->cte_defs()[0]->original_plan_with_predicates()),"pushdown gathers and rewrites held CTE plan");
    check(clean.apply(held_result)==held_result,"cleanup ordinary traversal leaves held subquery to its owner phase");
    check(!as<WithCTE>(clean.apply(inner))->cte_defs()[0]->original_plan_with_predicates(),"explicit subquery owner cleans own ordinary tree");
    auto marked=std::make_shared<CTERelationDef>(d->child(),d->id(),CTERelationDef::OriginalPlanWithPredicates{d->child(),{predicate}},true);
    auto marked_clean=as<CTERelationDef>(clean.apply(marked));check(marked_clean->under_subquery() && !marked_clean->original_plan_with_predicates(),"source copy cleanup preserves underSubquery flag");
    auto flagged=std::make_shared<CTERelationDef>(d->child(),d->id(),std::nullopt,true);
    auto rebuilt=as<WithCTE>(rule.apply(with(project(r,{0}),{flagged})));
    check(!rebuilt->cte_defs()[0]->under_subquery(),"source fresh three-argument definition resets underSubquery default");
    auto v=std::make_shared<Alias>(std::make_shared<Volatile>(),"v");
    auto volatile_project=std::make_shared<Project>(Project::ProjectList{r->output()[0],v},r);
    auto guarded=as<WithCTE>(rule.apply(with(std::make_shared<Filter>(v->to_attribute(),volatile_project),{d})));
    check(!std::dynamic_pointer_cast<const Filter>(guarded->cte_defs()[0]->child()),"PhysicalOperation cannot move filter through nondeterministic Project");
    auto nested_filter=std::make_shared<Filter>(std::make_shared<Volatile>(),std::make_shared<Filter>(predicate,r));
    auto nested=as<WithCTE>(rule.apply(with(project(nested_filter,{0}),{d})));
    check(as<Filter>(nested->cte_defs()[0]->child())->condition()->semantic_equals(*eq(connection,d->output()[0],literal(1))),"noncombinable outer filter remains above while inner legal filter can push");
    rejects([&]{rule.apply(nullptr);},"null plan rejected");rejects([&]{clean.apply(nullptr);},"null cleanup rejected");
    rejects([&]{rule.apply(r);},"dangling reference outside definition map rejected");
}
void subquery_precedence(duckdb::Connection &connection) {
    PushdownPredicatesAndPruneColumnsForCTEDef rule;
    for (bool earlier:{false,true}) {
        auto d=definition();auto other=std::make_shared<CTERelationDef>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr("scalar")}));
        auto r=cte_ref(d),s=cte_ref(other);auto scalar=std::make_shared<ScalarSubquery>(s);
        auto condition=eq(connection,r->output()[0],scalar);
        auto body=project(std::make_shared<Filter>(condition,r),{0});
        auto defs=earlier?WithCTE::Definitions{other,d}:WithCTE::Definitions{d,other};
        auto result=as<WithCTE>(rule.apply(with(body,defs)));auto changed=result->cte_defs()[earlier?1:0];
        check(bool(std::dynamic_pointer_cast<const Filter>(changed->child()))==earlier,"subquery predicate requires strictly earlier CTE definition");
    }
    auto d=definition();auto r=cte_ref(d),s=cte_ref(d);
    auto self=eq(connection,r->output()[0],std::make_shared<ScalarSubquery>(project(s,{0})));
    auto result=as<WithCTE>(rule.apply(with(project(std::make_shared<Filter>(self,r),{0}),{d})));
    check(!std::dynamic_pointer_cast<const Filter>(result->cte_defs()[0]->child()),"equal precedence self reference excluded from pushed predicate");
}
}
int main(){try{
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    combined_and_fixed_point(connection);pruning_and_true(connection);boundaries(connection);subquery_precedence(connection);
    std::cout<<"CTE pushdown and cleanup source contracts passed\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
