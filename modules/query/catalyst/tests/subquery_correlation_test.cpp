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
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan=LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
struct Fixture {
    PlanningBorrow<const AttributeReference> a=make_node<AttributeReference>("a",duckdb::LogicalType::BOOLEAN);
    PlanningBorrow<const AttributeReference> b=make_node<AttributeReference>("b",duckdb::LogicalType::BOOLEAN);
    PlanningBorrow<const AttributeReference> c=make_node<AttributeReference>("c",duckdb::LogicalType::BOOLEAN);
    PlanningBorrow<const OuterReference> outer=make_node<OuterReference>(c);
    PlanningBorrow<const LocalRelation> left=make_node<LocalRelation>(LogicalPlan::Attributes{a});
    PlanningBorrow<const LocalRelation> right=make_node<LocalRelation>(LogicalPlan::Attributes{b});
    auto fa()const{return make_node<Filter>(make_node<EqualTo>(a,outer),left);}
    auto fb()const{return make_node<Filter>(make_node<EqualTo>(b,outer),right);}
};
void predicates_and_candidates() {
    Fixture f;auto local=make_node<IsNotNull>(f.a);
    auto equal=make_node<EqualTo>(f.a,f.outer);
    auto inner=make_node<Filter>(local,f.left);
    auto plan=make_node<Filter>(make_node<And>(equal,local),inner);
    auto predicates=SubExprUtils::get_correlated_predicates(*plan);
    check(predicates.size()==1 && !SubExprUtils::contains_outer(*predicates[0]) && predicates[0]->references().contains(*f.c),"only correlated conjuncts stripped in ordinary Filter traversal");
    auto duplicated=make_node<Filter>(equal,plan);
    check(SubExprUtils::get_correlated_predicates(*duplicated).size()==2,"correlated predicate repetitions preserved");
    auto eq=SubExprUtils::get_correlated_equivalent_inner_expressions(*plan);
    check(eq.size()==1 && eq.contains(f.a),"EqualTo proves inner expression single value per outer row");
    auto constant=make_node<Filter>(make_node<EqualTo>(f.a,make_node<Literal>(duckdb::Value::BOOLEAN(true))),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*constant).contains(f.a) && SubExprUtils::get_correlated_equivalent_inner_expressions(*constant,false).empty(),"constant grouping config is explicit snapshot default true");
    auto reversed=make_node<Filter>(make_node<EqualTo>(f.outer,f.a),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*reversed,false).contains(f.a),"outer equality accepted on either side");
    auto greater=make_node<Filter>(make_node<GreaterThan>(f.a,f.outer),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*greater).empty(),"non-equality does not prove cardinality");
    auto nullsafe=make_node<Filter>(make_node<EqualNullSafe>(f.a,f.outer),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*nullsafe).empty(),"source exact EqualTo does not include null-safe equality");
    auto mixed=make_node<Filter>(make_node<EqualTo>(f.a,make_node<And>(f.outer,f.b)),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*mixed).empty(),"right side with inner attribute rejects equivalence");
    auto expression=make_node<IsNotNull>(f.a);
    auto computed=make_node<Filter>(make_node<EqualTo>(expression,f.outer),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*computed).contains(expression) && !SubExprUtils::get_correlated_equivalent_inner_expressions(*computed).contains(f.a),"whole key expression proved, not its component attributes");
    auto hidden=make_node<Exists>(f.fa());
    auto embedded=make_node<Filter>(hidden,f.left);
    check(SubExprUtils::get_correlated_predicates(*embedded).empty() && SubExprUtils::get_correlated_equivalent_inner_expressions(*embedded).empty(),"embedded subquery is separate scope");
}
void aggregate_keys() {
    Fixture f;
    auto source=make_node<LocalRelation>(LogicalPlan::Attributes{f.a,f.b});
    auto condition=make_node<EqualTo>(f.a,f.outer);
    auto query=make_node<Filter>(condition,source);
    auto constant=make_node<Literal>(duckdb::Value::BOOLEAN(true));
    auto agg=make_node<Aggregate>(Expression::Children{f.a,f.b,f.outer,constant},Aggregate::AggregateList{},query);
    auto invalid=SubExprUtils::non_equivalent_groupby_cols(*query,*agg);
    check(invalid.size()==1 && invalid.contains(f.b),"only unproven local grouping key remains; outer and constant ignored");
    auto greater=make_node<Filter>(make_node<GreaterThan>(f.a,f.outer),source);
    auto unsafe=SubExprUtils::non_equivalent_groupby_cols(*greater,*agg);
    check(unsafe.contains(f.a) && unsafe.contains(f.b),"non-equality cannot make local grouping single-valued");
    auto key=make_node<IsNotNull>(f.a);
    auto computed=make_node<Filter>(make_node<EqualTo>(key,f.outer),source);
    auto grouped=make_node<Aggregate>(Expression::Children{key,f.a},Aggregate::AggregateList{},computed);
    auto parts=SubExprUtils::non_equivalent_groupby_cols(*computed,*grouped);
    check(parts.size()==1 && parts.contains(f.a) && !parts.contains(key),"computed key proof does not prove its component key");
}
void join_and_set_barriers() {
    Fixture f;
    const auto run=[&](JoinType::Ptr type,bool left,bool right) {
        auto join=make_node<Join>(f.fa(),f.fb(),type);
        const auto result=SubExprUtils::get_correlated_equivalent_inner_expressions(*join);
        check(result.contains(f.a)==left && result.contains(f.b)==right,"join side-specific equivalence propagation");
    };
    run(make_node<Inner>(),true,true);run(make_node<Cross>(),true,true);
    run(make_node<LeftOuter>(),true,false);run(make_node<RightOuter>(),false,true);
    run(make_node<LeftSemi>(),true,false);run(make_node<LeftAnti>(),true,false);run(make_node<FullOuter>(),false,false);
    auto uni=make_node<Union>(f.fa(),f.fb());
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*uni).empty(),"union is an equivalence barrier");
    auto except=make_node<Except>(f.fa(),f.fb(),false);
    auto ex=SubExprUtils::get_correlated_equivalent_inner_expressions(*except);check(ex.contains(f.a) && !ex.contains(f.b),"except propagates only left proof");
    auto intersect=make_node<Intersect>(f.fa(),f.fb(),false);
    auto both=SubExprUtils::get_correlated_equivalent_inner_expressions(*intersect);check(both.contains(f.a) && both.contains(f.b),"intersect propagates both child proofs");
    auto projected=make_node<Project>(Project::ProjectList{f.a},make_node<Distinct>(f.fa()));
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*projected).contains(f.a),"source transparent wrappers propagate proof");
}
void aggregate_aliases_and_barriers() {
    Fixture f;auto literal=make_node<Literal>(duckdb::Value::BOOLEAN(true));
    auto alias=make_node<Alias>(f.a,"renamed");
    auto aggregate=make_node<Aggregate>(Expression::Children{f.a,f.b,f.outer,literal,alias},Aggregate::AggregateList{f.a},f.fa());
    auto invalid=SubExprUtils::non_equivalent_groupby_cols(*aggregate,*aggregate);
    // Source helper does not trim Alias; ResolveReferencesInAggregate owns that
    // earlier phase. A raw Alias remains a different expression from its child.
    const auto untrimmed_alias=alias;
    check(invalid.size()==2 && invalid.contains(f.b) && invalid.contains(untrimmed_alias),"raw alias is not silently trimmed by correlation helper");
    auto union_query=make_node<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},make_node<Union>(f.fa(),f.left));
    check(SubExprUtils::non_equivalent_groupby_cols(*union_query,*union_query).contains(f.a),"grouping proof cannot cross union even if one branch correlated");
    auto constant_filter=make_node<Filter>(make_node<EqualTo>(f.a,literal),f.left);
    auto g=make_node<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},constant_filter);
    check(SubExprUtils::non_equivalent_groupby_cols(*g,*g).empty() && SubExprUtils::non_equivalent_groupby_cols(*g,*g,false).contains(f.a),"cardinality check forwards constant-grouping setting");
}
}

TEST(CatalystSubqueryCorrelation, PredicatesAndCandidates) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { predicates_and_candidates(); });
}

TEST(CatalystSubqueryCorrelation, AggregateKeys) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { aggregate_keys(); });
}

TEST(CatalystSubqueryCorrelation, JoinAndSetBarriers) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { join_and_set_barriers(); });
}

TEST(CatalystSubqueryCorrelation, AggregateAliasesAndBarriers) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { aggregate_aliases_and_barriers(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
