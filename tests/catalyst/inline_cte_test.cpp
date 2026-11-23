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
#include "cspark/catalyst/optimizer/inline_cte.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
using Def = std::shared_ptr<const CTERelationDef>;
using Names = Project::ProjectList;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Planning metadata only, no RNG or computation in C++.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
public:
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DOUBLE; }
    std::string node_name() const override { return "RandomMetadataFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<RandomFixture>(); }
};
Def definition(bool nondeterministic = false) {
    Expression::Ptr e = nondeterministic ? Expression::Ptr(std::make_shared<RandomFixture>()) : Expression::Ptr(std::make_shared<Literal>(duckdb::Value(1)));
    return std::make_shared<CTERelationDef>(std::make_shared<Project>(Names{std::make_shared<Alias>(e,"v")},std::make_shared<OneRowRelation>()));
}
auto cte_ref(const Def &d) { return std::make_shared<CTERelationRef>(d->id(),d->resolved(),d->output(),false); }
auto with(Plan body, WithCTE::Definitions defs) { return std::make_shared<WithCTE>(body,std::move(defs)); }
bool contains_cte(const Plan &p) { return p->tree_pattern_bits().contains_pattern(TreePattern::CTE); }
void policy_and_output() {
    auto d = definition(); auto r = cte_ref(d);
    check(InlineCTE().apply(with(r,{d})) == d->child(), "equal outputSet uses source direct-child path");
    auto target = std::dynamic_pointer_cast<const CTERelationRef>(r->new_instance());
    auto p = std::dynamic_pointer_cast<const Project>(InlineCTE().apply(with(target,{d})));
    check(p && p->output()[0]->expr_id()==target->output()[0]->expr_id(), "different outputSet projects target ExprId");
    check(p->child()->output()[0]->expr_id()!=d->output()[0]->expr_id(), "different outputSet uses real self-join deduplication");
    auto random = definition(true);
    auto twice = with(std::make_shared<Except>(cte_ref(random),cte_ref(random),true),{random});
    check(InlineCTE().apply(twice)->fast_equals(*twice), "multiply referenced nondeterministic CTE remains shared");
    check(!contains_cte(InlineCTE(true).apply(twice)), "alwaysInline overrides multiple nondeterministic use");
    check(!contains_cte(InlineCTE().apply(with(cte_ref(random),{random}))), "single-use nondeterministic CTE inlines");
}
void reference_counts() {
    auto r1 = definition(true);
    auto t1 = std::make_shared<CTERelationDef>(cte_ref(r1));
    auto t2 = std::make_shared<CTERelationDef>(cte_ref(r1));
    auto r2 = std::make_shared<CTERelationDef>(with(cte_ref(t2),{t1,t2}));
    check(!contains_cte(InlineCTE().apply(with(cte_ref(r2),{r1,r2}))), "SPARK-49816 subtracts unused outgoing references");
    auto inner1 = definition(true);
    auto inner2 = std::make_shared<CTERelationDef>(cte_ref(inner1));
    auto container = with(cte_ref(inner2),{inner1,inner2});
    auto outer1 = std::make_shared<CTERelationDef>(container);
    auto outer2 = std::make_shared<CTERelationDef>(container);
    auto repeated = with(std::make_shared<Union>(LogicalPlan::Children{cte_ref(outer1),cte_ref(outer2)}),{outer1,outer2});
    check(!contains_cte(InlineCTE().apply(repeated)), "SPARK-49816 repeated self-contained WithCTE clears container dependency");
    auto dangling = with(std::make_shared<OneRowRelation>(),{r1,r2});
    auto kept = std::dynamic_pointer_cast<const WithCTE>(InlineCTE(true,true).apply(dangling));
    check(kept && kept->cte_defs()[0]==r1 && kept->cte_defs()[1]==r2, "keepDangling preserves original definitions without rewriting child");
    check(!contains_cte(InlineCTE().apply(dangling)), "default removes dangling definition chain");
}
void subqueries_and_recursion() {
    auto d = definition();
    auto filter = std::make_shared<Filter>(std::make_shared<Exists>(cte_ref(d)),std::make_shared<OneRowRelation>());
    auto result = std::dynamic_pointer_cast<const Filter>(InlineCTE().apply(with(filter,{d})));
    auto exists = std::dynamic_pointer_cast<const Exists>(result->condition());
    check(exists && exists->plan()==d->child() && !contains_cte(result), "reference counts and rewrites traverse expression subplans");
    auto wrapped = std::make_shared<Subquery>(with(cte_ref(d),{d}),true);
    check(InlineCTE(true,true).apply(wrapped)==wrapped, "root Subquery prevents independent CTE processing");
    auto expression = std::make_shared<Exists>(cte_ref(d),Expression::Children{d->output()[0]});
    auto from = Subquery::from_expression(*expression);
    check(from->child()==expression->plan() && from->correlated(), "Subquery factory derives correlation from expression");
    check(from->output()==expression->plan()->output() && from->clone()->fast_equals(*from), "wrapper output and clone preserve contract");
    auto a = d->output()[0]; auto id = CTERelationDef::new_id();
    auto loop_ref = std::make_shared<UnionLoopRef>(id,LogicalPlan::Attributes{a},false);
    auto recursive = std::make_shared<CTERelationDef>(loop_ref,id);
    auto multiple = with(std::make_shared<Union>(LogicalPlan::Children{cte_ref(recursive),cte_ref(recursive)}),{recursive});
    check(dynamic_cast<const WithCTE *>(InlineCTE().apply(multiple).get()), "multiple-use deterministic recursive CTE stays shared");
    auto outer = std::make_shared<CTERelationDef>(std::make_shared<Project>(Names{std::make_shared<OuterReference>(a),std::make_shared<Alias>(std::make_shared<RandomFixture>(),"random")},std::make_shared<OneRowRelation>()));
    check(!contains_cte(InlineCTE().apply(with(std::make_shared<Union>(LogicalPlan::Children{cte_ref(outer),cte_ref(outer)}),{outer}))), "direct outer reference remains eligible");
}
}
int main() {
    try { policy_and_output(); reference_counts(); subqueries_and_recursion(); std::cout << "inline CTE contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
