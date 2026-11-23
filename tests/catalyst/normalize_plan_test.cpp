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
auto attr(const char *name="a") { return std::make_shared<AttributeReference>(name,d::LogicalType::INTEGER); }
auto input(AttributePtr a) { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}); }
Plan normalize(Plan p) { return NormalizePlan::apply(p); }
void identity_and_replacement() {
    auto a=attr(), b=attr();
    auto p=std::make_shared<Project>(Names{std::make_shared<Alias>(a,"result")},input(a));
    auto q=std::make_shared<Project>(Names{std::make_shared<Alias>(b,"result")},input(b));
    check(!p->fast_equals(*q) && normalize(p)->fast_equals(*normalize(q)), "distinct ExprIds normalize to equal source descriptions");
    check(p->output()[0]->expr_id()!=ExprId(0), "normalization never mutates input identity");
    auto literal=std::make_shared<Literal>(d::Value(1));
    auto nested=std::make_shared<UnaryPositive>(std::make_shared<UnaryPositive>(literal));
    auto runtime=std::make_shared<Project>(Names{std::make_shared<Alias>(nested,"v")},std::make_shared<OneRowRelation>());
    auto replaced=std::dynamic_pointer_cast<const Project>(ReplaceExpressions().apply(runtime));
    auto alias=std::dynamic_pointer_cast<const Alias>(replaced->project_list()[0]);
    check(alias->child()==literal, "ReplaceExpressions recursively lowers replacement rather than using canonicalized");
    auto plain=std::make_shared<Project>(Names{std::make_shared<Alias>(literal,"v")},std::make_shared<OneRowRelation>());
    check(normalize(runtime)->fast_equals(*normalize(plain)), "replacement precedes identity normalization");
    auto variable=std::make_shared<NamedLambdaVariable>("x",d::LogicalType::INTEGER,false);
    auto lambda=std::make_shared<Project>(Names{variable},std::make_shared<OneRowRelation>());
    auto normalized=std::dynamic_pointer_cast<const Project>(normalize(lambda));
    auto v=std::dynamic_pointer_cast<const NamedLambdaVariable>(normalized->project_list()[0]);
    check(v && v->expr_id()==ExprId(0) && !v->value_identity() && variable->value_identity(), "lambda clears value identity only in normalized copy");
    auto type=d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});
    auto facts=TypeAnnotations::struct_type(type,{{"n",d::LogicalType::INTEGER,false,MetadataBuilder().put("nested",true).build(),{}}});
    auto annotated=std::make_shared<AttributeReference>("s",type,false,MetadataBuilder().put("root",true).build(),ExprId::new_expr_id(),std::vector<std::string>{"q"},facts);
    auto result=normalize(input(annotated))->output()[0];
    check(result->metadata().empty() && result->qualifier().empty() && same_type_annotations(result->type_annotations(),facts), "source removes root metadata/qualifier but retains nested dataType facts");
}
void predicates_and_sample() {
    auto a=attr("a"), b=attr("b");
    auto relation=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto equal=std::make_shared<EqualTo>(a,b);
    auto safe=std::make_shared<EqualNullSafe>(a,b);
    auto one=std::make_shared<Filter>(std::make_shared<And>(equal,safe),relation);
    auto two=std::make_shared<Filter>(std::make_shared<And>(std::make_shared<EqualNullSafe>(b,a),std::make_shared<EqualTo>(b,a)),relation);
    check(normalize(one)->fast_equals(*normalize(two)), "conjunction ordering and symmetric comparisons normalize");
    auto less=std::make_shared<Filter>(std::make_shared<LessThan>(a,b),relation);
    auto greater=std::make_shared<Filter>(std::make_shared<GreaterThan>(b,a),relation);
    check(normalize(less)->fast_equals(*normalize(greater)), "reversing inequality operands reverses comparison kind");
    check(!normalize(less)->fast_equals(*normalize(one)), "unequal predicate meaning remains unequal");
    auto first=std::make_shared<Sample>(0.0,0.5,false,42,relation);
    auto second=std::make_shared<Sample>(0.0,0.5,false,99,relation);
    check(normalize(first)->fast_equals(*normalize(second)) && first->seed()==42, "Sample seed normalizes without mutating original");
    auto join1=std::make_shared<Join>(relation,relation,JoinType::parse("inner"),equal);
    auto join2=std::make_shared<Join>(relation,relation,JoinType::parse("inner"),std::make_shared<EqualTo>(b,a));
    check(normalize(join1)->fast_equals(*normalize(join2)), "Join condition uses same normalization");
    auto exists1=std::make_shared<ExistenceJoin>(attr("exists"));
    auto exists2=std::make_shared<ExistenceJoin>(attr("exists"));
    check(normalize(std::make_shared<Join>(relation,relation,exists1,equal))->fast_equals(*normalize(std::make_shared<Join>(relation,relation,exists2,equal))), "condition-bearing ExistenceJoin normalizes output identity");
}
void subqueries_and_cte() {
    auto a=attr(); auto relation=input(a);
    auto scalar=std::make_shared<ScalarSubquery>(relation,Expression::Children{},ExprId::new_expr_id(),Expression::Children{},nullptr,true,false);
    auto list=std::make_shared<ListQuery>(relation,Expression::Children{},ExprId::new_expr_id(),1,Expression::Children{},nullptr,true);
    auto lateral=std::make_shared<LateralSubquery>(relation);
    auto exists=std::make_shared<Exists>(relation);
    for (const Expression::Ptr &e : Expression::Children{scalar,list,lateral,exists}) {
        auto project=std::make_shared<Project>(Names{std::make_shared<Alias>(e,"sub")},std::make_shared<OneRowRelation>());
        auto result=std::dynamic_pointer_cast<const Project>(NormalizePlan::normalize_expr_ids(project));
        auto alias=std::dynamic_pointer_cast<const Alias>(result->project_list()[0]);
        auto sub=std::dynamic_pointer_cast<const SubqueryExpression<LogicalPlan>>(alias->child());
        check(sub && sub->expr_id()==ExprId(0) && sub->plan()->output()[0]->expr_id()==ExprId(0), "concrete subquery identity and embedded plan normalize");
    }
    auto outer=std::make_shared<Project>(Names{std::make_shared<OuterReference>(a)},std::make_shared<OneRowRelation>());
    check(normalize(outer)->output()[0]->expr_id()==ExprId(0), "leaf OuterReference wrapper normalizes nested attribute");
    const auto make_cte=[&](int64_t id) -> Plan {
        auto def=std::make_shared<CTERelationDef>(relation,id);
        auto ref=std::make_shared<CTERelationRef>(id,true,def->output(),false);
        return std::make_shared<WithCTE>(ref,WithCTE::Definitions{def});
    };
    check(normalize(make_cte(100))->fast_equals(*normalize(make_cte(200))), "CTE ids normalize in definition-before-reference order");
    CteIdNormalizer normalizer;
    auto orphan=std::make_shared<CTERelationRef>(900,true,LogicalPlan::Attributes{a},false);
    check(normalizer.normalize_ref(orphan)==orphan, "unknown CTE id retains source identity");
}
class NativeDataFixture final : public LocalRelationData {
public:
    uint64_t row_count() const override { return 1; }
    const d::vector<d::LogicalType> &types() const override { return types_; }
    bool equals(const LocalRelationData &other) const override { return this==&other; }
private:
    const d::vector<d::LogicalType> types_{d::LogicalType::INTEGER};
};
void unsupported_data() {
    auto relation=std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr()},std::make_shared<NativeDataFixture>());
    try { normalize(relation); } catch (const UnsupportedPlanNormalization &) { return; }
    throw std::runtime_error("nonempty native data must not silently compare as normalized rows");
}
}
int main() {
    try { identity_and_replacement(); predicates_and_sample(); subqueries_and_cte(); unsupported_data(); std::cout << "NormalizePlan contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
