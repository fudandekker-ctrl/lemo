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
#include "lemo/catalyst/plans/logical/transpose.hpp"
#include "lemo/catalyst/optimizer/replace_transpose.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d = duckdb;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    bool rejected=false;
    try { action(); } catch(const std::invalid_argument &) { rejected=true; }
    check(rejected,"expected typed relation boundary rejection");
}
auto native_data(lemo::NativePlanningConnection lease,const std::string &sql) {
    auto connection=lease.get();auto result=connection->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    std::vector<d::unique_ptr<d::DataChunk>> batches;
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    while(auto chunk=result->Fetch()) batches.push_back(std::move(chunk));
    for(auto &batch:batches) refs.emplace_back(*batch);
    return lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(lease,result->GetTypes(),refs));
}
void contracts() {
    d::DuckDB db(nullptr);auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));
    auto connection=lease.get();
    auto a=make<AttributeReference>("a",d::LogicalType::INTEGER,true,
        MetadataBuilder().put("source","native").build(),ExprId::new_expr_id(),std::vector<std::string>{"scope"});
    auto values=native_data(lease,"VALUES (7::INTEGER), (NULL::INTEGER), (7::INTEGER), (1::INTEGER)");
    auto table=make<Transpose>(LogicalPlan::Attributes{a},values);
    check(table->children().empty() && table->output().at(0)==a && table->expressions().size()==1 &&
        table->data()==values && table->resolved() && !table->max_rows() && !table->is_streaming() &&
        table->tree_pattern_bits().contains_pattern(TreePattern::TRANSPOSE),"complete leaf descriptor, pattern and source cardinality boundary");
    auto twin=make<Transpose>(LogicalPlan::Attributes{a},native_data(lease,"VALUES (7::INTEGER), (NULL::INTEGER), (7::INTEGER), (1::INTEGER)"));
    auto different=make<Transpose>(LogicalPlan::Attributes{a},native_data(lease,"VALUES (1::INTEGER), (NULL::INTEGER), (7::INTEGER), (7::INTEGER)"));
    check(table->fast_equals(*twin) && table->hash_code()==twin->hash_code(),"native value identity across distinct storage handles");
    check(table->hash_code()==different->hash_code() && !table->fast_equals(*different),"ordered data comparator resolves shape hash collisions");
    auto rule=make<ReplaceTranspose>();
    check(rule->rule_name()=="org.apache.spark.sql.catalyst.optimizer.ReplaceTranspose","source canonical rule identity");
    table->set_analyzed();
    auto local=cast<const LocalRelation>(rule->apply(table));
    check(local && local->output().at(0)==a && local->data()==values && local->max_rows()==4 && !local->is_streaming(),
        "lowering shares exact attributes and native collection with no new scan or materialization");
    check(local->data()->equals(*twin->data()) && rule->apply(local)==local && table->data()==values,"data values, NULL, duplicates and idempotence survive lowering");
    auto empty=make<Transpose>(LogicalPlan::Attributes{a});
    auto typed_empty=make<Transpose>(LogicalPlan::Attributes{a},native_data(lease,"SELECT 1::INTEGER WHERE false"));
    check(empty->fast_equals(*typed_empty) && empty->hash_code()==typed_empty->hash_code(),"default and native empty collection source identity");
    auto empty_local=cast<const LocalRelation>(rule->apply(empty));
    check(empty_local && empty_local->max_rows()==0 && empty_local->output().at(0)==a && !empty_local->data(),"default empty lowers without acquiring an engine");
    d::DataChunk no_columns;
    no_columns.Initialize(*connection->context,d::vector<d::LogicalType>{}); no_columns.SetChildCardinality(3);
    auto zero_data=lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(lease,d::vector<d::LogicalType>{},
        std::vector<std::reference_wrapper<d::DataChunk>>{no_columns}));
    auto zero=cast<const LocalRelation>(rule->apply(make<Transpose>(LogicalPlan::Attributes{},zero_data)));
    check(zero && zero->output().empty() && zero->max_rows()==3 && zero->data()==zero_data,"zero-column native row multiplicity is retained");
    auto fresh=a->new_instance();
    auto mapped=cast<const Transpose>(table->transform_all_expressions([&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        if(e==a) return fresh;
        return {};
    }));
    check(mapped && mapped->output().at(0)->expr_id()!=a->expr_id() && mapped->data()==values && table->output().at(0)==a,"attribute rewrite retains source data and original plan");
    rejects([&]{table->transform_expressions([](const Expression::Ptr &)->std::optional<Expression::Ptr> { return make<Literal>(d::Value::INTEGER(1)); });});
    auto host=make<Project>(Project::ProjectList{a},table);
    auto changed=cast<const Project>(rule->apply(host));
    check(changed && cast<const LocalRelation>(changed->child()) && host->child()==table,"ordinary child traversal is immutable");
    auto scalar=make<ScalarSubquery>(table);
    auto sub_host=make<Project>(Project::ProjectList{make<Alias>(scalar,"nested")},make<OneRowRelation>());
    check(rule->apply(sub_host)==sub_host && scalar->plan()==table,"source ordinary traversal leaves held subquery for FinishAnalysis recursion");
    auto wrong=make<AttributeReference>("wrong",d::LogicalType::BIGINT);
    rejects([&]{rule->apply(make<Transpose>(LogicalPlan::Attributes{wrong},values));});
    rejects([&]{rule->apply(make<Transpose>(LogicalPlan::Attributes{},values));});
    auto unresolved=make<Transpose>(LogicalPlan::Attributes{make<UnresolvedAttribute>(std::vector<std::string>{"a"})});
    check(!unresolved->resolved(),"source placeholder does not invent output resolution");
    rejects([&]{rule->apply(unresolved);});
    rejects([&]{rule->apply({});});
}
}

TEST(CatalystReplaceTranspose, StaticTransposeSourceRewrite) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &){contracts();});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
