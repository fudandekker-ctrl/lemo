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
#include "cspark/catalyst/plans/normalize_plan.hpp"
#include "cspark/catalyst/optimizer/replace_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Names = Project::ProjectList;
void check(bool v,const char *message) { if (!v) throw std::runtime_error(message); }
auto attr(const char *name="a") { return NodeFactory<AttributeReference>::make(CurrentAccess::get(),name,d::LogicalType::INTEGER); }
auto input(AttributePtr a) { return NodeFactory<LocalRelation>::make(CurrentAccess::get(),LogicalPlan::Attributes{a}); }
Plan normalize(Plan p) { return NormalizePlan::apply(p); }
void identity_and_replacement() {
    auto a=attr(), b=attr();
    auto p=NodeFactory<Project>::make(CurrentAccess::get(),Names{NodeFactory<Alias>::make(CurrentAccess::get(),a,"result")},input(a));
    auto q=NodeFactory<Project>::make(CurrentAccess::get(),Names{NodeFactory<Alias>::make(CurrentAccess::get(),b,"result")},input(b));
    check(!p->fast_equals(*q) && normalize(p)->fast_equals(*normalize(q)), "distinct ExprIds normalize to equal source descriptions");
    check(p->output()[0]->expr_id()!=ExprId(0), "normalization never mutates input identity");
    auto literal=NodeFactory<Literal>::make(CurrentAccess::get(),d::Value(1));
    auto nested=NodeFactory<UnaryPositive>::make(CurrentAccess::get(),NodeFactory<UnaryPositive>::make(CurrentAccess::get(),literal));
    auto runtime=NodeFactory<Project>::make(CurrentAccess::get(),Names{NodeFactory<Alias>::make(CurrentAccess::get(),nested,"v")},NodeFactory<OneRowRelation>::make(CurrentAccess::get()));
    auto replaced=CurrentAccess::get().cast<const Project>(NodeFactory<ReplaceExpressions>::make(CurrentAccess::get())->apply(runtime));
    auto alias=CurrentAccess::get().cast<const Alias>(replaced->project_list()[0]);
    check(alias->child()==literal, "ReplaceExpressions recursively lowers replacement rather than using canonicalized");
    auto plain=NodeFactory<Project>::make(CurrentAccess::get(),Names{NodeFactory<Alias>::make(CurrentAccess::get(),literal,"v")},NodeFactory<OneRowRelation>::make(CurrentAccess::get()));
    check(normalize(runtime)->fast_equals(*normalize(plain)), "replacement precedes identity normalization");
    auto variable=NodeFactory<NamedLambdaVariable>::make(CurrentAccess::get(),"x",d::LogicalType::INTEGER,false);
    auto lambda=NodeFactory<Project>::make(CurrentAccess::get(),Names{variable},NodeFactory<OneRowRelation>::make(CurrentAccess::get()));
    auto normalized=CurrentAccess::get().cast<const Project>(normalize(lambda));
    auto v=CurrentAccess::get().cast<const NamedLambdaVariable>(normalized->project_list()[0]);
    check(v && v->expr_id()==ExprId(0) && !v->value_identity() && variable->value_identity(), "lambda clears value identity only in normalized copy");
    auto type=d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});
    auto facts=TypeAnnotations::struct_type(type,{{"n",d::LogicalType::INTEGER,false,MetadataBuilder().put("nested",true).build(),{}}});
    auto annotated=NodeFactory<AttributeReference>::make(CurrentAccess::get(),"s",type,false,MetadataBuilder().put("root",true).build(),ExprId::new_expr_id(),std::vector<std::string>{"q"},facts);
    auto result=normalize(input(annotated))->output()[0];
    check(result->metadata().empty() && result->qualifier().empty() && same_type_annotations(result->type_annotations(),facts), "source removes root metadata/qualifier but retains nested dataType facts");
}
void predicates_and_sample() {
    auto a=attr("a"), b=attr("b");
    auto relation=NodeFactory<LocalRelation>::make(CurrentAccess::get(),LogicalPlan::Attributes{a,b});
    auto equal=NodeFactory<EqualTo>::make(CurrentAccess::get(),a,b);
    auto safe=NodeFactory<EqualNullSafe>::make(CurrentAccess::get(),a,b);
    auto one=NodeFactory<Filter>::make(CurrentAccess::get(),NodeFactory<And>::make(CurrentAccess::get(),equal,safe),relation);
    auto two=NodeFactory<Filter>::make(CurrentAccess::get(),NodeFactory<And>::make(CurrentAccess::get(),NodeFactory<EqualNullSafe>::make(CurrentAccess::get(),b,a),NodeFactory<EqualTo>::make(CurrentAccess::get(),b,a)),relation);
    check(normalize(one)->fast_equals(*normalize(two)), "conjunction ordering and symmetric comparisons normalize");
    auto less=NodeFactory<Filter>::make(CurrentAccess::get(),NodeFactory<LessThan>::make(CurrentAccess::get(),a,b),relation);
    auto greater=NodeFactory<Filter>::make(CurrentAccess::get(),NodeFactory<GreaterThan>::make(CurrentAccess::get(),b,a),relation);
    check(normalize(less)->fast_equals(*normalize(greater)), "reversing inequality operands reverses comparison kind");
    check(!normalize(less)->fast_equals(*normalize(one)), "unequal predicate meaning remains unequal");
    auto first=NodeFactory<Sample>::make(CurrentAccess::get(),0.0,0.5,false,42,relation);
    auto second=NodeFactory<Sample>::make(CurrentAccess::get(),0.0,0.5,false,99,relation);
    check(normalize(first)->fast_equals(*normalize(second)) && first->seed()==42, "Sample seed normalizes without mutating original");
    auto join1=NodeFactory<Join>::make(CurrentAccess::get(),relation,relation,JoinType::parse("inner"),equal);
    auto join2=NodeFactory<Join>::make(CurrentAccess::get(),relation,relation,JoinType::parse("inner"),NodeFactory<EqualTo>::make(CurrentAccess::get(),b,a));
    check(normalize(join1)->fast_equals(*normalize(join2)), "Join condition uses same normalization");
    auto exists1=NodeFactory<ExistenceJoin>::make(CurrentAccess::get(),attr("exists"));
    auto exists2=NodeFactory<ExistenceJoin>::make(CurrentAccess::get(),attr("exists"));
    check(normalize(NodeFactory<Join>::make(CurrentAccess::get(),relation,relation,exists1,equal))->fast_equals(*normalize(NodeFactory<Join>::make(CurrentAccess::get(),relation,relation,exists2,equal))), "condition-bearing ExistenceJoin normalizes output identity");
}
void subqueries_and_cte() {
    auto a=attr(); auto relation=input(a);
    auto scalar=NodeFactory<ScalarSubquery>::make(CurrentAccess::get(),relation,Expression::Children{},ExprId::new_expr_id(),Expression::Children{},nullptr,true,false);
    auto list=NodeFactory<ListQuery>::make(CurrentAccess::get(),relation,Expression::Children{},ExprId::new_expr_id(),1,Expression::Children{},nullptr,true);
    auto lateral=NodeFactory<LateralSubquery>::make(CurrentAccess::get(),relation);
    auto exists=NodeFactory<Exists>::make(CurrentAccess::get(),relation);
    for (const Expression::Ptr &e : Expression::Children{scalar,list,lateral,exists}) {
        auto project=NodeFactory<Project>::make(CurrentAccess::get(),Names{NodeFactory<Alias>::make(CurrentAccess::get(),e,"sub")},NodeFactory<OneRowRelation>::make(CurrentAccess::get()));
        auto result=CurrentAccess::get().cast<const Project>(NormalizePlan::normalize_expr_ids(project));
        auto alias=CurrentAccess::get().cast<const Alias>(result->project_list()[0]);
        auto sub=CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(alias->child());
        check(sub && sub->expr_id()==ExprId(0) && sub->plan()->output()[0]->expr_id()==ExprId(0), "concrete subquery identity and embedded plan normalize");
    }
    auto outer=NodeFactory<Project>::make(CurrentAccess::get(),Names{NodeFactory<OuterReference>::make(CurrentAccess::get(),a)},NodeFactory<OneRowRelation>::make(CurrentAccess::get()));
    check(normalize(outer)->output()[0]->expr_id()==ExprId(0), "leaf OuterReference wrapper normalizes nested attribute");
    const auto make_cte=[&](int64_t id) -> Plan {
        auto def=NodeFactory<CTERelationDef>::make(CurrentAccess::get(),relation,id);
        auto ref=NodeFactory<CTERelationRef>::make(CurrentAccess::get(),id,true,def->output(),false);
        return NodeFactory<WithCTE>::make(CurrentAccess::get(),ref,WithCTE::Definitions{def});
    };
    check(normalize(make_cte(100))->fast_equals(*normalize(make_cte(200))), "CTE ids normalize in definition-before-reference order");
    CteIdNormalizer normalizer;
    auto orphan=NodeFactory<CTERelationRef>::make(CurrentAccess::get(),900,true,LogicalPlan::Attributes{a},false);
    check(normalizer.normalize_ref(orphan)==orphan, "unknown CTE id retains source identity");
}
class NativeDataFixture final : public LocalRelationData {
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<NativeDataFixture>;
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
    auto relation=NodeFactory<LocalRelation>::make(CurrentAccess::get(),LogicalPlan::Attributes{attr()},NodeFactory<NativeDataFixture>::make(CurrentAccess::get()));
    try { normalize(relation); } catch (const UnsupportedPlanNormalization &) { return; }
    throw std::runtime_error("nonempty native data must not silently compare as normalized rows");
}
}
int main() {
    try {cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){identity_and_replacement();predicates_and_sample();subqueries_and_cte();unsupported_data();}); std::cout << "NormalizePlan contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
