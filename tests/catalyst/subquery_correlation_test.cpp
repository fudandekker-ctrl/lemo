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
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan=LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
struct Fixture {
    std::shared_ptr<AttributeReference> a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::BOOLEAN);
    std::shared_ptr<AttributeReference> b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::BOOLEAN);
    std::shared_ptr<AttributeReference> c=std::make_shared<AttributeReference>("c",duckdb::LogicalType::BOOLEAN);
    std::shared_ptr<OuterReference> outer=std::make_shared<OuterReference>(c);
    std::shared_ptr<LocalRelation> left=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    std::shared_ptr<LocalRelation> right=std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    auto fa()const{return std::make_shared<Filter>(std::make_shared<EqualTo>(a,outer),left);}
    auto fb()const{return std::make_shared<Filter>(std::make_shared<EqualTo>(b,outer),right);}
};
void predicates_and_candidates() {
    Fixture f;auto local=std::make_shared<IsNotNull>(f.a);
    auto equal=std::make_shared<EqualTo>(f.a,f.outer);
    auto inner=std::make_shared<Filter>(local,f.left);
    auto plan=std::make_shared<Filter>(std::make_shared<And>(equal,local),inner);
    auto predicates=SubExprUtils::get_correlated_predicates(*plan);
    check(predicates.size()==1 && !SubExprUtils::contains_outer(*predicates[0]) && predicates[0]->references().contains(*f.c),"only correlated conjuncts stripped in ordinary Filter traversal");
    auto duplicated=std::make_shared<Filter>(equal,plan);
    check(SubExprUtils::get_correlated_predicates(*duplicated).size()==2,"correlated predicate repetitions preserved");
    auto eq=SubExprUtils::get_correlated_equivalent_inner_expressions(*plan);
    check(eq.size()==1 && eq.contains(f.a),"EqualTo proves inner expression single value per outer row");
    auto constant=std::make_shared<Filter>(std::make_shared<EqualTo>(f.a,std::make_shared<Literal>(duckdb::Value::BOOLEAN(true))),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*constant).contains(f.a) && SubExprUtils::get_correlated_equivalent_inner_expressions(*constant,false).empty(),"constant grouping config is explicit snapshot default true");
    auto reversed=std::make_shared<Filter>(std::make_shared<EqualTo>(f.outer,f.a),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*reversed,false).contains(f.a),"outer equality accepted on either side");
    auto greater=std::make_shared<Filter>(std::make_shared<GreaterThan>(f.a,f.outer),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*greater).empty(),"non-equality does not prove cardinality");
    auto nullsafe=std::make_shared<Filter>(std::make_shared<EqualNullSafe>(f.a,f.outer),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*nullsafe).empty(),"source exact EqualTo does not include null-safe equality");
    auto mixed=std::make_shared<Filter>(std::make_shared<EqualTo>(f.a,std::make_shared<And>(f.outer,f.b)),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*mixed).empty(),"right side with inner attribute rejects equivalence");
    auto expression=std::make_shared<IsNotNull>(f.a);
    auto computed=std::make_shared<Filter>(std::make_shared<EqualTo>(expression,f.outer),f.left);
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*computed).contains(expression) && !SubExprUtils::get_correlated_equivalent_inner_expressions(*computed).contains(f.a),"whole key expression proved, not its component attributes");
    auto hidden=std::make_shared<Exists>(f.fa());
    auto embedded=std::make_shared<Filter>(hidden,f.left);
    check(SubExprUtils::get_correlated_predicates(*embedded).empty() && SubExprUtils::get_correlated_equivalent_inner_expressions(*embedded).empty(),"embedded subquery is separate scope");
}
void aggregate_keys() {
    Fixture f;
    auto source=std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.a,f.b});
    auto condition=std::make_shared<EqualTo>(f.a,f.outer);
    auto query=std::make_shared<Filter>(condition,source);
    auto constant=std::make_shared<Literal>(duckdb::Value::BOOLEAN(true));
    auto agg=std::make_shared<Aggregate>(Expression::Children{f.a,f.b,f.outer,constant},Aggregate::AggregateList{},query);
    auto invalid=SubExprUtils::non_equivalent_groupby_cols(*query,*agg);
    check(invalid.size()==1 && invalid.contains(f.b),"only unproven local grouping key remains; outer and constant ignored");
    auto greater=std::make_shared<Filter>(std::make_shared<GreaterThan>(f.a,f.outer),source);
    auto unsafe=SubExprUtils::non_equivalent_groupby_cols(*greater,*agg);
    check(unsafe.contains(f.a) && unsafe.contains(f.b),"non-equality cannot make local grouping single-valued");
    auto key=std::make_shared<IsNotNull>(f.a);
    auto computed=std::make_shared<Filter>(std::make_shared<EqualTo>(key,f.outer),source);
    auto grouped=std::make_shared<Aggregate>(Expression::Children{key,f.a},Aggregate::AggregateList{},computed);
    auto parts=SubExprUtils::non_equivalent_groupby_cols(*computed,*grouped);
    check(parts.size()==1 && parts.contains(f.a) && !parts.contains(key),"computed key proof does not prove its component key");
}
void join_and_set_barriers() {
    Fixture f;
    const auto run=[&](JoinType::Ptr type,bool left,bool right) {
        auto join=std::make_shared<Join>(f.fa(),f.fb(),type);
        const auto result=SubExprUtils::get_correlated_equivalent_inner_expressions(*join);
        check(result.contains(f.a)==left && result.contains(f.b)==right,"join side-specific equivalence propagation");
    };
    run(std::make_shared<Inner>(),true,true);run(std::make_shared<Cross>(),true,true);
    run(std::make_shared<LeftOuter>(),true,false);run(std::make_shared<RightOuter>(),false,true);
    run(std::make_shared<LeftSemi>(),true,false);run(std::make_shared<LeftAnti>(),true,false);run(std::make_shared<FullOuter>(),false,false);
    auto uni=std::make_shared<Union>(f.fa(),f.fb());
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*uni).empty(),"union is an equivalence barrier");
    auto except=std::make_shared<Except>(f.fa(),f.fb(),false);
    auto ex=SubExprUtils::get_correlated_equivalent_inner_expressions(*except);check(ex.contains(f.a) && !ex.contains(f.b),"except propagates only left proof");
    auto intersect=std::make_shared<Intersect>(f.fa(),f.fb(),false);
    auto both=SubExprUtils::get_correlated_equivalent_inner_expressions(*intersect);check(both.contains(f.a) && both.contains(f.b),"intersect propagates both child proofs");
    auto projected=std::make_shared<Project>(Project::ProjectList{f.a},std::make_shared<Distinct>(f.fa()));
    check(SubExprUtils::get_correlated_equivalent_inner_expressions(*projected).contains(f.a),"source transparent wrappers propagate proof");
}
void aggregate_aliases_and_barriers() {
    Fixture f;auto literal=std::make_shared<Literal>(duckdb::Value::BOOLEAN(true));
    auto alias=std::make_shared<Alias>(f.a,"renamed");
    auto aggregate=std::make_shared<Aggregate>(Expression::Children{f.a,f.b,f.outer,literal,alias},Aggregate::AggregateList{f.a},f.fa());
    auto invalid=SubExprUtils::non_equivalent_groupby_cols(*aggregate,*aggregate);
    // Source helper does not trim Alias; ResolveReferencesInAggregate owns that
    // earlier phase. A raw Alias remains a different expression from its child.
    const auto untrimmed_alias=alias;
    check(invalid.size()==2 && invalid.contains(f.b) && invalid.contains(untrimmed_alias),"raw alias is not silently trimmed by correlation helper");
    auto union_query=std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},std::make_shared<Union>(f.fa(),f.left));
    check(SubExprUtils::non_equivalent_groupby_cols(*union_query,*union_query).contains(f.a),"grouping proof cannot cross union even if one branch correlated");
    auto constant_filter=std::make_shared<Filter>(std::make_shared<EqualTo>(f.a,literal),f.left);
    auto g=std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},constant_filter);
    check(SubExprUtils::non_equivalent_groupby_cols(*g,*g).empty() && SubExprUtils::non_equivalent_groupby_cols(*g,*g,false).contains(f.a),"cardinality check forwards constant-grouping setting");
}
}
int main(){try{predicates_and_candidates();aggregate_keys();join_and_set_barriers();aggregate_aliases_and_barriers();std::cout<<"subquery correlation contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
