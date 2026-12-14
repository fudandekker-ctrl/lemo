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
#include "lemo/catalyst/plans/normalize_plan.hpp"
#include "lemo/catalyst/optimizer/replace_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <utility>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Names = Project::ProjectList;
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=CurrentAccess::get();
    return NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
void check(bool v,const char *message) { if (!v) throw std::runtime_error(message); }
auto attr(const char *name="a") { return make_node<AttributeReference>(name,d::LogicalType::INTEGER); }
auto input(AttributePtr a) { return make_node<LocalRelation>(LogicalPlan::Attributes{a}); }
Plan normalize(Plan p) { return NormalizePlan::apply(p); }
void identity_and_replacement() {
    auto a=attr(), b=attr();
    auto p=make_node<Project>(Names{make_node<Alias>(a,"result")},input(a));
    auto q=make_node<Project>(Names{make_node<Alias>(b,"result")},input(b));
    check(!p->fast_equals(*q) && normalize(p)->fast_equals(*normalize(q)), "distinct ExprIds normalize to equal source descriptions");
    check(p->output().at(0)->expr_id()!=ExprId(0), "normalization never mutates input identity");
    auto literal=make_node<Literal>(d::Value(1));
    auto nested=make_node<UnaryPositive>(make_node<UnaryPositive>(literal));
    auto runtime=make_node<Project>(Names{make_node<Alias>(nested,"v")},make_node<OneRowRelation>());
    auto replaced=CurrentAccess::get().cast<const Project>(make_node<ReplaceExpressions>()->apply(runtime));
    auto alias=CurrentAccess::get().cast<const Alias>(replaced->project_list()[0]);
    check(alias->child()==literal, "ReplaceExpressions recursively lowers replacement rather than using canonicalized");
    auto plain=make_node<Project>(Names{make_node<Alias>(literal,"v")},make_node<OneRowRelation>());
    check(normalize(runtime)->fast_equals(*normalize(plain)), "replacement precedes identity normalization");
    auto variable=make_node<NamedLambdaVariable>("x",d::LogicalType::INTEGER,false);
    auto lambda=make_node<Project>(Names{variable},make_node<OneRowRelation>());
    auto normalized=CurrentAccess::get().cast<const Project>(normalize(lambda));
    auto v=CurrentAccess::get().cast<const NamedLambdaVariable>(normalized->project_list()[0]);
    check(v && v->expr_id()==ExprId(0) && !v->value_identity() && variable->value_identity(), "lambda clears value identity only in normalized copy");
    auto type=d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});
    auto facts=TypeAnnotations::struct_type(type,{{"n",d::LogicalType::INTEGER,false,MetadataBuilder().put("nested",true).build(),{}}});
    auto annotated=make_node<AttributeReference>("s",type,false,MetadataBuilder().put("root",true).build(),ExprId::new_expr_id(),std::vector<std::string>{"q"},facts);
    auto result=normalize(input(annotated))->output().at(0);
    check(result->metadata().empty() && result->qualifier().empty() && same_type_annotations(result->type_annotations(),facts), "source removes root metadata/qualifier but retains nested dataType facts");
}
void predicates_and_sample() {
    auto a=attr("a"), b=attr("b");
    auto relation=make_node<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto equal=make_node<EqualTo>(a,b);
    auto safe=make_node<EqualNullSafe>(a,b);
    auto one=make_node<Filter>(make_node<And>(equal,safe),relation);
    auto two=make_node<Filter>(make_node<And>(make_node<EqualNullSafe>(b,a),make_node<EqualTo>(b,a)),relation);
    check(normalize(one)->fast_equals(*normalize(two)), "conjunction ordering and symmetric comparisons normalize");
    auto less=make_node<Filter>(make_node<LessThan>(a,b),relation);
    auto greater=make_node<Filter>(make_node<GreaterThan>(b,a),relation);
    check(normalize(less)->fast_equals(*normalize(greater)), "reversing inequality operands reverses comparison kind");
    check(!normalize(less)->fast_equals(*normalize(one)), "unequal predicate meaning remains unequal");
    auto first=make_node<Sample>(0.0,0.5,false,42,relation);
    auto second=make_node<Sample>(0.0,0.5,false,99,relation);
    check(normalize(first)->fast_equals(*normalize(second)) && first->seed()==42, "Sample seed normalizes without mutating original");
    auto join1=make_node<Join>(relation,relation,JoinType::parse("inner"),equal);
    auto join2=make_node<Join>(relation,relation,JoinType::parse("inner"),make_node<EqualTo>(b,a));
    check(normalize(join1)->fast_equals(*normalize(join2)), "Join condition uses same normalization");
    auto exists1=make_node<ExistenceJoin>(attr("exists"));
    auto exists2=make_node<ExistenceJoin>(attr("exists"));
    check(normalize(make_node<Join>(relation,relation,exists1,equal))->fast_equals(*normalize(make_node<Join>(relation,relation,exists2,equal))), "condition-bearing ExistenceJoin normalizes output identity");
}
void subqueries_and_cte() {
    auto a=attr(); auto relation=input(a);
    auto scalar=make_node<ScalarSubquery>(relation,Expression::Children{},ExprId::new_expr_id(),Expression::Children{},nullptr,true,false);
    auto list=make_node<ListQuery>(relation,Expression::Children{},ExprId::new_expr_id(),1,Expression::Children{},nullptr,true);
    auto lateral=make_node<LateralSubquery>(relation);
    auto exists=make_node<Exists>(relation);
    for (const Expression::Ptr &e : Expression::Children{scalar,list,lateral,exists}) {
        auto project=make_node<Project>(Names{make_node<Alias>(e,"sub")},make_node<OneRowRelation>());
        auto result=CurrentAccess::get().cast<const Project>(NormalizePlan::normalize_expr_ids(project));
        auto alias=CurrentAccess::get().cast<const Alias>(result->project_list()[0]);
        auto sub=CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(alias->child());
        check(sub && sub->expr_id()==ExprId(0) && sub->plan()->output().at(0)->expr_id()==ExprId(0), "concrete subquery identity and embedded plan normalize");
    }
    auto outer=make_node<Project>(Names{make_node<OuterReference>(a)},make_node<OneRowRelation>());
    check(normalize(outer)->output().at(0)->expr_id()==ExprId(0), "leaf OuterReference wrapper normalizes nested attribute");
    const auto make_cte=[&](int64_t id) -> Plan {
        auto def=make_node<CTERelationDef>(relation,id);
        auto ref=make_node<CTERelationRef>(id,true,def->output(),false);
        return make_node<WithCTE>(ref,WithCTE::Definitions{def});
    };
    check(normalize(make_cte(100))->fast_equals(*normalize(make_cte(200))), "CTE ids normalize in definition-before-reference order");
    CteIdNormalizer normalizer;
    const auto fenced=make_node<CTERelationDef>(relation,700,
        std::optional<CTERelationDef::OriginalPlanWithPredicates>{},false,true);
    check(normalizer.normalize_def(fenced)->materialized(),"CTE ID normalization retains PG materialization semantics");
    auto orphan=make_node<CTERelationRef>(900,true,LogicalPlan::Attributes{a},false);
    check(normalizer.normalize_ref(orphan)==orphan, "unknown CTE id retains source identity");
}
class NativeDataFixture final : public LocalRelationData {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<NativeDataFixture>;
    static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    NativeDataFixture(PlanningOwnerAccess &access,GCArgs &&)noexcept:LocalRelationData(access){}
    uint64_t row_count()const override{return 1;}
    const d::vector<d::LogicalType> &types()const override{
        // Fixed builtin metadata only; no caller-owned type payload or graph.
        static const d::vector<d::LogicalType> types{d::LogicalType::INTEGER};return types;
    }
    bool equals(const LocalRelationData &other)const override{return this==&other;}
};
void unsupported_data() {
    auto relation=make_node<LocalRelation>(LogicalPlan::Attributes{attr()},make_node<NativeDataFixture>());
    try { normalize(relation); } catch (const UnsupportedPlanNormalization &) { return; }
    throw std::runtime_error("nonempty native data must not silently compare as normalized rows");
}
}

TEST(CatalystNormalizePlan, IdentityAndReplacement) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { identity_and_replacement(); });
}

TEST(CatalystNormalizePlan, PredicatesAndSample) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { predicates_and_sample(); });
}

TEST(CatalystNormalizePlan, SubqueriesAndCte) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { subqueries_and_cte(); });
}

TEST(CatalystNormalizePlan, UnsupportedData) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { unsupported_data(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
