#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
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
#include "lemo/catalyst/optimizer/pushdown_predicates_and_prune_columns_for_cte_def.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
using Def = PlanningBorrow<const CTERelationDef>;
using Ref = PlanningBorrow<const CTERelationRef>;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class T, class U> auto as(const PlanningBorrow<const U> &p) {
    auto result = cast<const T>(p);
    check(bool(result), "unexpected CTE plan shape"); return result;
}
template<class Error=std::invalid_argument, class F> void rejects(F f, const char *message) {
    bool rejected = false; try { f(); } catch (const Error &) { rejected = true; }
    check(rejected, message);
}
auto attr(const std::string &name) { return make<AttributeReference>(name, duckdb::LogicalType::INTEGER, true); }
auto literal(int n) { return make<Literal>(duckdb::Value::INTEGER(n)); }
auto definition() {
    return make<CTERelationDef>(make<LocalRelation>(LogicalPlan::Attributes{attr("a"),attr("b"),attr("c")}));
}
Ref cte_ref(const Def &d) {
    auto r = make<CTERelationRef>(d->id(), true, d->output(), false, Statistics(123, BigInt(7)), true);
    return as<CTERelationRef>(r->new_instance());
}
Plan with(Plan body, WithCTE::Definitions defs) { return make<WithCTE>(body, std::move(defs)); }
Plan project(Plan p, std::initializer_list<size_t> indices) {
    Project::ProjectList names; const auto output=p->output();
    for (auto i:indices) names.push_back(output.at(i));
    return make<Project>(std::move(names),p);
}
Expr eq(duckdb::Connection &connection, Expr a, Expr b) {
    return lemo::CatalystExpressionCompiler(connection,AttributeSeq({})).bind_comparison(make<EqualTo>(a,b));
}
class LocalBatch final : public RuleExecutor<LogicalPlan> {
    using RuleMember=cppgc::Member<const Rule<LogicalPlan>>;
    struct GCArgs{std::tuple<RuleMember,RuleMember>fields;};friend struct NodeFactory<LocalBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {{access.member(make<PushdownPredicatesAndPruneColumnsForCTEDef>()),access.member(make<CleanUpTempCTEInfo>())}};}
public:
    LocalBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
    std::string name() const override { return "CTEPushdownFixture"; }
    std::vector<Batch> batches() const override {auto access=CurrentAccess::get();return {{"CTE pushdown fixture",fixed_point(8),{access.local(fields_.get<0>())}},{"Clean Up Temporary CTE Info",once,{access.local(fields_.get<1>())}}};}
private:PlanningFields<RuleMember,RuleMember>fields_;
};
void combined_and_fixed_point(duckdb::Connection &connection) {
    const auto original=definition();
    const auto fenced=make<CTERelationDef>(original->child(),CTERelationDef::new_id(),
        std::optional<CTERelationDef::OriginalPlanWithPredicates>{},false,true);
    const auto reference=cte_ref(fenced);
    const auto filtered=project(make<Filter>(eq(connection,reference->output().at(0),literal(1)),reference),{0});
    const auto protected_plan=as<WithCTE>(make<PushdownPredicatesAndPruneColumnsForCTEDef>()->apply(with(filtered,{fenced})));
    const auto narrowed = protected_plan->cte_defs()[0];
    check(narrowed->materialized() && as<Project>(narrowed->child())->child() == fenced->child() &&
          narrowed->output().size() == 1,
        "materialization fence permits unused column pruning while keeping producer predicates unchanged");
    const auto consumer_filter = as<Filter>(as<Project>(protected_plan->plan())->child());
    check(consumer_filter->condition()->semantic_equals(*as<Filter>(as<Project>(filtered)->child())->condition()) &&
          as<CTERelationRef>(consumer_filter->child())->output().size() == narrowed->output().size(),
        "consumer retains the filter and reads the narrowed producer layout");
    check(make<PushdownPredicatesAndPruneColumnsForCTEDef>()->apply(protected_plan)->fast_equals(*protected_plan),
        "repeated CTE optimization cannot encounter a pruned reference against a full fenced definition");
    const auto other_reference = cte_ref(fenced);
    const auto both = make<Union>(filtered, project(other_reference, {2}));
    const auto shared = as<WithCTE>(make<PushdownPredicatesAndPruneColumnsForCTEDef>()->apply(with(both, {fenced})));
    const auto shared_output = shared->cte_defs()[0]->output();
    check(shared_output.size() == 2 && shared_output[0]->expr_id() == fenced->output()[0]->expr_id() &&
          shared_output[1]->expr_id() == fenced->output()[2]->expr_id(),
        "materialized producer retains the union of both readers' columns");
    const auto consumers = shared->plan()->children();
    const auto second_read = as<CTERelationRef>(as<Project>(consumers[1])->child());
    check(second_read->output().size() == 2 && second_read->output()[1]->expr_id() == other_reference->output()[2]->expr_id(),
        "pruning both references retains the selected reader's expression identity");
    const auto zero = with(project(reference, {}), {fenced});
    check(make<PushdownPredicatesAndPruneColumnsForCTEDef>()->apply(zero)->fast_equals(*zero),
        "empty materialized column demand preserves the row carrier");
    const auto duplicate = make<CTERelationDef>(project(fenced->child(), {0, 0, 1}), CTERelationDef::new_id(),
        std::optional<CTERelationDef::OriginalPlanWithPredicates>{}, false, true);
    const auto duplicate_read = with(project(cte_ref(duplicate), {1}), {duplicate});
    check(make<PushdownPredicatesAndPruneColumnsForCTEDef>()->apply(duplicate_read)->fast_equals(*duplicate_read),
        "duplicate producer slots retain their full materialized reference layout");
    const auto temporary=make<CTERelationDef>(fenced->child(),fenced->id(),
        CTERelationDef::OriginalPlanWithPredicates{fenced->child(),{}},false,true);
    const auto cleaned=as<CTERelationDef>(make<CleanUpTempCTEInfo>()->apply(temporary));
    check(cleaned->materialized() && !cleaned->original_plan_with_predicates(),"CTE temporary-info cleanup preserves the fence");
    auto d=definition();auto l=cte_ref(d),r=cte_ref(d);
    auto lp=project(make<Filter>(eq(connection,l->output().at(0),literal(1)),l),{0});
    auto rp=project(make<Filter>(eq(connection,r->output().at(0),literal(2)),r),{0});
    auto input=with(make<Union>(lp,rp),{d});
    auto rule=make<PushdownPredicatesAndPruneColumnsForCTEDef>();
    auto result=as<WithCTE>(rule->apply(input));auto next=result->cte_defs().at(0);
    auto filter=as<Filter>(next->child());auto combined=as<Or>(filter->condition());
    check(combined->left()->semantic_equals(*eq(connection,d->output().at(0),literal(1))) &&
          combined->right()->semantic_equals(*eq(connection,d->output().at(0),literal(2))),"per-reference AND predicates combined by OR in definition scope");
    auto pruned=as<Project>(filter->child());
    check(pruned->child()==d->child() && pruned->output().size()==1 && pruned->output().at(0)->expr_id()==d->output().at(0)->expr_id(),"only needed definition column retained");
    check(next->original_plan_with_predicates().value().first==d->child() && next->original_plan_with_predicates().value().second.size()==2,"original child and both prior predicates stored");
    auto union_plan=as<Union>(result->plan());
    for (size_t i=0;i<2;++i) {
        auto p=as<Project>(union_plan->children()[i]);auto f=as<Filter>(p->child());auto rr=as<CTERelationRef>(f->child());auto old=i==0?l:r;
        check(rr->output().size()==1 && rr->output().at(0)->expr_id()==old->output().at(0)->expr_id(),"pruned ref retains its own identity");
        check(rr->resolved() && rr->recursive() && !rr->is_streaming() && rr->stats_opt()==old->stats_opt(),"reference flags and stats preserved");
    }
    check(rule->apply(result)->fast_equals(*result),"same predicates converge without stacking Filter or Project");
    auto final=as<WithCTE>(make<LocalBatch>()->execute(input));
    check(!final->cte_defs().at(0)->original_plan_with_predicates() && as<Filter>(final->cte_defs().at(0)->child()),"real fixed-point then cleanup consumption");
    auto changed_body=project(make<Filter>(eq(connection,as<CTERelationRef>(as<Filter>(as<Project>(union_plan->children()[0])->child())->child())->output().at(0),literal(3)),
        as<Filter>(as<Project>(union_plan->children()[0])->child())->child()),{0});
    auto changed=as<WithCTE>(rule->apply(with(changed_body,{next})));auto rebuilt=as<Filter>(changed->cte_defs().at(0)->child());
    check(as<Project>(rebuilt->child())->child()==d->child() && !cast<const Filter>(as<Project>(rebuilt->child())->child()),"new predicate rebuilds from original child");
    check(rebuilt->condition()->semantic_equals(*eq(connection,d->output().at(0),literal(3))),"old disjunction replaced by current reference predicates");
}
void pruning_and_true(duckdb::Connection &connection) {
    auto d=definition();auto l=cte_ref(d),r=cte_ref(d);auto rule=make<PushdownPredicatesAndPruneColumnsForCTEDef>();
    auto lp=project(make<Filter>(eq(connection,l->output().at(1),literal(1)),l),{0});
    auto rp=project(r,{0});auto result=as<WithCTE>(rule->apply(with(make<Union>(lp,rp),{d})));
    auto next=result->cte_defs().at(0);
    check(!cast<const Filter>(next->child()) && next->output().size()==2,"unfiltered reference suppresses all predicate pushdown but keeps pruning");
    check(next->child()->output_set().contains(*d->output().at(0)) && next->child()->output_set().contains(*d->output().at(1)),"predicate-only column remains needed");
    auto reversed=project(r,{2,1,0});auto unchanged=as<WithCTE>(rule->apply(with(reversed,{d})));
    check(unchanged->cte_defs().at(0)==d && as<Project>(unchanged->plan())->child()==r,"no pruning preserves original reference order and pointer");
    auto base=make<LocalRelation>(LogicalPlan::Attributes{attr("x"),attr("y"),attr("z")});
    auto values=base->output();auto dup=make<CTERelationDef>(make<Project>(Project::ProjectList{values[0],values[0],values[1],values[2]},base));
    auto dr=cte_ref(dup);auto duplicate_result=as<WithCTE>(rule->apply(with(project(dr,{0,2,3}),{dup})));
    check(duplicate_result->cte_defs().at(0)==dup && dup->output().size()==4,"SPARK-44934 compare distinct outputSet size, not output vector size");
    auto constant=make<Project>(Project::ProjectList{make<Alias>(literal(1),"one")},r);
    auto zero=as<WithCTE>(rule->apply(with(constant,{d})));
    check(zero->cte_defs().at(0)->output().empty() && as<CTERelationRef>(as<Project>(zero->plan())->child())->output().empty(),"no references permits zero-column definition and ref");
    auto all_predicates=make<And>(eq(connection,l->output().at(0),literal(1)),eq(connection,l->output().at(1),literal(2)));
    auto and_result=as<WithCTE>(rule->apply(with(project(make<Filter>(all_predicates,l),{0}),{d})));
    check(and_result->cte_defs().at(0)->original_plan_with_predicates().value().second.size()==1 &&
          as<Filter>(and_result->cte_defs().at(0)->child())->condition()->references().size()==2,"one reference predicates joined with AND and all used columns retained");
    auto foreign=attr("foreign");auto foreign_result=as<WithCTE>(rule->apply(with(project(make<Filter>(eq(connection,l->output().at(0),foreign),l),{0}),{d})));
    check(foreign_result->cte_defs().at(0)==d,"foreign references neither pushed nor pruned unsafely");
}
// Planning metadata only. No C++ boolean computation or random evaluator.
class Volatile final : public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<Volatile>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),LeafLike<Expression>::prepare_children(access,{}),{}};}
public:
    Volatile(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExpression::Trace(v);fields_.Trace(v);}
    bool nullable() const override{return false;}
    duckdb::LogicalType data_type() const override{return duckdb::LogicalType::BOOLEAN;}
    std::string node_name() const override{return "VolatileMetadataFixture";}
    std::string arg_string(int32_t) const override{return {};}
    std::string code_arguments() const override{return {};}
    JsonFields json_fields() const override{return {};}
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return make<Volatile>(); }
private:PlanningFields<>fields_;
};
void boundaries(duckdb::Connection &connection) {
    auto rule=make<PushdownPredicatesAndPruneColumnsForCTEDef>();auto clean=make<CleanUpTempCTEInfo>();
    auto d=definition();auto r=cte_ref(d);auto predicate=eq(connection,r->output().at(0),literal(1));
    auto input=with(project(make<Filter>(predicate,r),{0}),{d});
    auto root=make<Subquery>(input,false);check(rule->apply(root)==root,"top Subquery skipped");
    auto no_cte=make<OneRowRelation>();check(rule->apply(no_cte)==no_cte,"no CTE pattern returns same tree");
    auto hidden=make<ScalarSubquery>(input);auto host=make<Project>(Project::ProjectList{make<Alias>(hidden,"scalar")},no_cte);
    auto held_result=as<Project>(rule->apply(host));auto held=as<ScalarSubquery>(as<Alias>(held_result->project_list()[0])->child());
    auto inner=as<WithCTE>(held->plan());check(bool(inner->cte_defs().at(0)->original_plan_with_predicates()),"pushdown gathers and rewrites held CTE plan");
    check(clean->apply(held_result)==held_result,"cleanup ordinary traversal leaves held subquery to its owner phase");
    check(!as<WithCTE>(clean->apply(inner))->cte_defs().at(0)->original_plan_with_predicates(),"explicit subquery owner cleans own ordinary tree");
    auto marked=make<CTERelationDef>(d->child(),d->id(),CTERelationDef::OriginalPlanWithPredicates{d->child(),{predicate}},true);
    auto marked_clean=as<CTERelationDef>(clean->apply(marked));check(marked_clean->under_subquery() && !marked_clean->original_plan_with_predicates(),"source copy cleanup preserves underSubquery flag");
    auto flagged=make<CTERelationDef>(d->child(),d->id(),std::nullopt,true);
    auto rebuilt=as<WithCTE>(rule->apply(with(project(r,{0}),{flagged})));
    check(!rebuilt->cte_defs().at(0)->under_subquery(),"source fresh three-argument definition resets underSubquery default");
    auto v=make<Alias>(make<Volatile>(),"v");
    auto volatile_project=make<Project>(Project::ProjectList{r->output().at(0),v},r);
    auto guarded=as<WithCTE>(rule->apply(with(make<Filter>(v->to_attribute(),volatile_project),{d})));
    check(!cast<const Filter>(guarded->cte_defs().at(0)->child()),"PhysicalOperation cannot move filter through nondeterministic Project");
    auto nested_filter=make<Filter>(make<Volatile>(),make<Filter>(predicate,r));
    auto nested=as<WithCTE>(rule->apply(with(project(nested_filter,{0}),{d})));
    check(as<Filter>(nested->cte_defs().at(0)->child())->condition()->semantic_equals(*eq(connection,d->output().at(0),literal(1))),"noncombinable outer filter remains above while inner legal filter can push");
    rejects([&]{rule->apply(nullptr);},"null plan rejected");rejects([&]{clean->apply(nullptr);},"null cleanup rejected");
    rejects<std::out_of_range>([&]{rule->apply(r);},"dangling reference outside definition map rejected");
}
void subquery_precedence(duckdb::Connection &connection) {
    auto rule=make<PushdownPredicatesAndPruneColumnsForCTEDef>();
    for (bool earlier:{false,true}) {
        auto d=definition();auto other=make<CTERelationDef>(make<LocalRelation>(LogicalPlan::Attributes{attr("scalar")}));
        auto r=cte_ref(d),s=cte_ref(other);auto scalar=make<ScalarSubquery>(s);
        auto condition=eq(connection,r->output().at(0),scalar);
        auto body=project(make<Filter>(condition,r),{0});
        auto defs=earlier?WithCTE::Definitions{other,d}:WithCTE::Definitions{d,other};
        auto result=as<WithCTE>(rule->apply(with(body,defs)));auto changed=result->cte_defs().at(earlier?1:0);
        check(bool(cast<const Filter>(changed->child()))==earlier,"subquery predicate requires strictly earlier CTE definition");
    }
    auto d=definition();auto r=cte_ref(d),s=cte_ref(d);
    auto self=eq(connection,r->output().at(0),make<ScalarSubquery>(project(s,{0})));
    auto result=as<WithCTE>(rule->apply(with(project(make<Filter>(self,r),{0}),{d})));
    check(!cast<const Filter>(result->cte_defs().at(0)->child()),"equal precedence self reference excluded from pushed predicate");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        scenario(connection);
    });
}
} // namespace

TEST(CtePushdown, CombinedAndFixedPoint) {
    with_fixture([](auto &connection) { combined_and_fixed_point(connection); });
}

TEST(CtePushdown, PruningAndTrue) {
    with_fixture([](auto &connection) { pruning_and_true(connection); });
}

TEST(CtePushdown, Boundaries) {
    with_fixture([](auto &connection) { boundaries(connection); });
}

TEST(CtePushdown, RejectsReferenceWidthMismatchWithoutPublishingPartialRewrite) {
    with_fixture([](auto &) {
        const auto rule = make<PushdownPredicatesAndPruneColumnsForCTEDef>();
        const auto d = definition();
        const auto original_child = d->child();
        for (const size_t width : {size_t(0), size_t(1), size_t(4)}) {
            LogicalPlan::Attributes output;
            for (size_t i = 0; i < width; ++i) output.push_back(attr("ref_" + std::to_string(i)));
            const auto invalid = make<CTERelationRef>(d->id(), true, output, false);
            const auto input = with(invalid, {d});
            try {
                (void)rule->apply(input);
                FAIL() << "expected CTE width refusal";
            } catch (const std::invalid_argument &error) {
                EXPECT_EQ(std::string(error.what()), "CTE reference width must match analyzed definition");
            }
            EXPECT_EQ(d->child(), original_child);
            EXPECT_FALSE(d->original_plan_with_predicates());
            EXPECT_EQ(invalid->output(), output);
            const auto valid = cte_ref(d);
            const auto recovered = as<WithCTE>(rule->apply(with(project(valid, {1}), {d})));
            ASSERT_EQ(recovered->cte_defs()[0]->output().size(), 1U);
            EXPECT_EQ(recovered->cte_defs()[0]->output()[0]->expr_id(), d->output()[1]->expr_id());
            const auto reader = as<CTERelationRef>(as<Project>(recovered->plan())->child());
            ASSERT_EQ(reader->output().size(), 1U);
            EXPECT_EQ(reader->output()[0]->expr_id(), valid->output()[1]->expr_id());
        }
    });
}

TEST(CtePushdown, SubqueryPrecedence) {
    with_fixture([](auto &connection) { subquery_precedence(connection); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
