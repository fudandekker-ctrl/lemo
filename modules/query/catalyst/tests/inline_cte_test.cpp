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
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
using Def = PlanningBorrow<const CTERelationDef>;
using Names = Project::ProjectList;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
// Planning metadata only, no RNG or computation in C++.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
    using Base=NondeterministicExpression<LeafExpression>;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<RandomFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),prepare_children(access,{})};}
public:
    RandomFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.origin),std::move(args.children)){}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DOUBLE; }
    std::string node_name() const override { return "RandomMetadataFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return make<RandomFixture>(); }
};
Def definition(bool nondeterministic = false) {
    Expression::Ptr e = nondeterministic ? Expression::Ptr(make<RandomFixture>()) : Expression::Ptr(make<Literal>(duckdb::Value(1)));
    return make<CTERelationDef>(make<Project>(Names{make<Alias>(e,"v")},make<OneRowRelation>()));
}
auto cte_ref(const Def &d) { return make<CTERelationRef>(d->id(),d->resolved(),d->output(),false); }
auto with(Plan body, WithCTE::Definitions defs) { return make<WithCTE>(body,std::move(defs)); }
bool contains_cte(const Plan &p) { return p->tree_pattern_bits().contains_pattern(TreePattern::CTE); }
void policy_and_output() {
    auto d = definition(); auto r = cte_ref(d);
    check(make<InlineCTE>()->apply(with(r,{d})) == d->child(), "equal outputSet uses source direct-child path");
    auto target = cast<const CTERelationRef>(r->new_instance());
    auto p = cast<const Project>(make<InlineCTE>()->apply(with(target,{d})));
    check(p && p->output().at(0)->expr_id()==target->output().at(0)->expr_id(), "different outputSet projects target ExprId");
    check(p->child()->output().at(0)->expr_id()!=d->output().at(0)->expr_id(), "different outputSet uses real self-join deduplication");
    auto shared = definition();
    auto readers = with(make<Except>(cte_ref(shared),cte_ref(shared),true),{shared});
    check(!contains_cte(make<InlineCTE>()->apply(readers)), "unmarked deterministic readers still inline");
    shared->set_tag_value(InlineCTE::prefer_shared_aggregate, true);
    check(make<InlineCTE>()->apply(readers)->fast_equals(*readers), "shared aggregate keeps both references");
    check(!shared->materialized() && !contains_cte(make<InlineCTE>(true)->apply(readers)),
        "a reuse preference never fences forced inlining");
    check(!contains_cte(make<InlineCTE>()->apply(with(cte_ref(shared),{shared}))),
        "a reuse preference cannot retain a lone reader");
    auto fenced=make<CTERelationDef>(d->child(),CTERelationDef::new_id(),
        std::optional<CTERelationDef::OriginalPlanWithPredicates>{},false,true);
    for(bool force:{false,true}) {
        auto single=with(cte_ref(fenced),{fenced});
        check(make<InlineCTE>(force)->apply(single)->fast_equals(*single),"PG materialization fence survives single-use and alwaysInline");
        auto multiple=with(make<Except>(cte_ref(fenced),cte_ref(fenced),true),{fenced});
        check(make<InlineCTE>(force)->apply(multiple)->fast_equals(*multiple),"PG materialization fence survives deterministic multiple use");
    }
    const auto copied=cast<const CTERelationDef>(fenced->with_new_children({d->child()}));
    check(copied->materialized() && !copied->json_fields().empty() && copied->json_fields().back().first=="materialized" && copied->json_fields().back().second=="true","CTE copies and JSON retain the semantic fence");
    auto random = definition(true);
    auto twice = with(make<Except>(cte_ref(random),cte_ref(random),true),{random});
    check(make<InlineCTE>()->apply(twice)->fast_equals(*twice), "multiply referenced nondeterministic CTE remains shared");
    check(!contains_cte(make<InlineCTE>(true)->apply(twice)), "alwaysInline overrides multiple nondeterministic use");
    check(!contains_cte(make<InlineCTE>()->apply(with(cte_ref(random),{random}))), "single-use nondeterministic CTE inlines");
}
void reference_counts() {
    auto r1 = definition(true);
    auto t1 = make<CTERelationDef>(cte_ref(r1));
    auto t2 = make<CTERelationDef>(cte_ref(r1));
    auto r2 = make<CTERelationDef>(with(cte_ref(t2),{t1,t2}));
    check(!contains_cte(make<InlineCTE>()->apply(with(cte_ref(r2),{r1,r2}))), "SPARK-49816 subtracts unused outgoing references");
    auto inner1 = definition(true);
    auto inner2 = make<CTERelationDef>(cte_ref(inner1));
    auto container = with(cte_ref(inner2),{inner1,inner2});
    auto outer1 = make<CTERelationDef>(container);
    auto outer2 = make<CTERelationDef>(container);
    auto repeated = with(make<Union>(LogicalPlan::Children{cte_ref(outer1),cte_ref(outer2)}),{outer1,outer2});
    check(!contains_cte(make<InlineCTE>()->apply(repeated)), "SPARK-49816 repeated self-contained WithCTE clears container dependency");
    auto dangling = with(make<OneRowRelation>(),{r1,r2});
    auto kept = cast<const WithCTE>(make<InlineCTE>(true,true)->apply(dangling));
    check(kept && kept->cte_defs().at(0)==r1 && kept->cte_defs().at(1)==r2, "keepDangling preserves original definitions without rewriting child");
    check(!contains_cte(make<InlineCTE>()->apply(dangling)), "default removes dangling definition chain");
}
void subqueries_and_recursion() {
    auto d = definition();
    auto filter = make<Filter>(make<Exists>(cte_ref(d)),make<OneRowRelation>());
    auto result = cast<const Filter>(make<InlineCTE>()->apply(with(filter,{d})));
    auto exists = cast<const Exists>(result->condition());
    check(exists && exists->plan()==d->child() && !contains_cte(result), "reference counts and rewrites traverse expression subplans");
    auto wrapped = make<Subquery>(with(cte_ref(d),{d}),true);
    check(make<InlineCTE>(true,true)->apply(wrapped)==wrapped, "root Subquery prevents independent CTE processing");
    auto expression = make<Exists>(cte_ref(d),Expression::Children{d->output().at(0)});
    auto from = Subquery::from_expression(*expression);
    check(from->child()==expression->plan() && from->correlated(), "Subquery factory derives correlation from expression");
    check(from->output()==expression->plan()->output() && from->clone()->fast_equals(*from), "wrapper output and clone preserve contract");
    auto a = d->output().at(0); auto id = CTERelationDef::new_id();
    auto loop_ref = make<UnionLoopRef>(id,LogicalPlan::Attributes{a},false);
    auto recursive = make<CTERelationDef>(loop_ref,id);
    auto multiple = with(make<Union>(LogicalPlan::Children{cte_ref(recursive),cte_ref(recursive)}),{recursive});
    check(dynamic_cast<const WithCTE *>(make<InlineCTE>()->apply(multiple).operator->()), "multiple-use deterministic recursive CTE stays shared");
    auto outer = make<CTERelationDef>(make<Project>(Names{make<OuterReference>(a),make<Alias>(make<RandomFixture>(),"random")},make<OneRowRelation>()));
    check(!contains_cte(make<InlineCTE>()->apply(with(make<Union>(LogicalPlan::Children{cte_ref(outer),cte_ref(outer)}),{outer}))), "direct outer reference remains eligible");
}
}

TEST(CatalystInlineCte, PolicyAndOutput) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { policy_and_output(); });
}

TEST(CatalystInlineCte, ReferenceCounts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { reference_counts(); });
}

TEST(CatalystInlineCte, SubqueriesAndRecursion) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { subqueries_and_recursion(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
