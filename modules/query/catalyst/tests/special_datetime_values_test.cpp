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
#include "lemo/native_planning/catalyst_special_datetime.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include "lemo/execution/planning_heap.hpp"
namespace {
using namespace lemo::catalyst; namespace d=duckdb;
template<class T,class... Args> auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast_node(const U &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
auto text(const std::string &value) { return make<Literal>(d::Value(value)); }
auto project(Expression::Ptr expression,LogicalPlan::Ptr child=make<OneRowRelation>()) {
    return make<Project>(Project::ProjectList{make<Alias>(std::move(expression),"result")},std::move(child));
}
Expression::Ptr selected(const LogicalPlan::Ptr &plan) {
    auto p=cast_node<const Project>(plan);check(bool(p),"Project expected");
    return cast_node<const Alias>(p->project_list()[0])->child();
}
d::Value sql_value(d::Connection &connection,const std::string &sql,const std::string &parameter) {
    auto result=connection.Query(sql,d::Value(parameter));if(result->HasError())throw std::runtime_error("native SQL reference failed: "+sql+" ["+parameter+"]: "+result->GetError());
    auto chunk=result->Fetch();check(chunk && chunk->size()==1,"native SQL reference row");return chunk->GetValue(0,0);
}
void contracts(lemo::NativePlanningConnection owner) {
    auto connection=owner.get();
    auto converter=make<lemo::NativeSpecialDatetimeConverter>(owner);auto rule=make<SpecialDatetimeValues>(converter);
    lemo::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    struct Target { d::LogicalType type; std::string sql; };
    for(const auto &target:std::vector<Target>{{d::LogicalType::DATE,"DATE"},{d::LogicalType::TIMESTAMP,"TIMESTAMP"},{d::LogicalType::TIMESTAMP_TZ,"TIMESTAMPTZ"}}) {
        for(const std::string token:{"epoch","  ePoCh  ","infinity","-infinity"}) {
            auto cast=compiler.bind_cast(make<Cast>(text(token),target.type));auto input=project(cast);input->set_analyzed();
            auto output=rule->apply(input);auto literal=cast_node<const Literal>(selected(output));
            const auto expected=sql_value(*connection,"SELECT CAST(? AS "+target.sql+")",token);
            check(literal && literal->value()==expected && literal->data_type()==target.type && !literal->nullable(),"native special values/types agree with independent SQL");
            check(cast_node<const Alias>(cast_node<const Project>(output)->project_list()[0])->expr_id()==input->project_list()[0]->expr_id(),"output identity retained");
            check(rule->apply(output)==output && selected(input)==cast,"stable result without source mutation");
        }
        auto normal=compiler.bind_cast(make<Cast>(text("2001-02-03"),target.type));auto ordinary=project(normal);
        check(rule->apply(ordinary)==ordinary,"ordinary date string left to normal cast/constant folding");
        check(compiler.evaluate_constant(normal)==sql_value(*connection,"SELECT CAST(? AS "+target.sql+")","2001-02-03"),"unmodified ordinary cast retains native value");
    }
    auto null=compiler.bind_cast(make<Cast>(make<Literal>(d::Value(d::LogicalType::VARCHAR)),d::LogicalType::DATE));
    auto nullable=project(null);check(rule->apply(nullable)==nullable,"source Option(NULL) keeps original Cast");
    auto computed=make<If>(Literal::true_literal(),text("epoch"),text("not a date"));
    auto computed_cast=compiler.bind_cast(make<Cast>(computed,d::LogicalType::DATE));
    auto computed_output=cast_node<const Literal>(selected(rule->apply(project(computed_cast))));
    check(computed_output && computed_output->value()==sql_value(*connection,"SELECT CAST(? AS DATE)","epoch"),"foldable non-literal input evaluated by native engine before special classification");
    auto a=make<AttributeReference>("s",d::LogicalType::VARCHAR);
    auto column_cast=compiler.bind_cast(make<Cast>(a,d::LogicalType::DATE));
    auto column_plan=project(column_cast,make<LocalRelation>(LogicalPlan::Attributes{a}));
    check(rule->apply(column_plan)==column_plan,"nonfoldable string column never evaluated at planning time");
    auto other=compiler.bind_cast(make<Cast>(text("1"),d::LogicalType::INTEGER));auto other_plan=project(other);
    check(rule->apply(other_plan)==other_plan,"non-temporal target unchanged");
    auto inner=project(computed_cast);auto scalar=make<ScalarSubquery>(inner);auto host=project(scalar);
    check(rule->apply(host)==host && selected(inner)==computed_cast,"held subquery left to FinishAnalysis explicit recursion");
    for(const std::string token:{"today","now","tomorrow","yesterday"}) {
        auto native_result=connection->Query("SELECT CAST(? AS DATE)",d::Value(token));
        check(native_result->HasError(),"pinned native parser rejects Spark-only relative string");
        auto cast=compiler.bind_cast(make<Cast>(text(token),d::LogicalType::DATE));auto plan=project(cast);
        check(rule->apply(plan)==plan,"unsupported relative token is not replaced with an invented date");
        bool failed=false;try { compiler.evaluate_constant(cast); }catch(const d::Exception &) { failed=true; }
        check(failed,"unsupported normal Cast preserves native failure");
    }
    auto try_cast=compiler.bind_cast(make<Cast>(text("today"),d::LogicalType::DATE,CastMode::Try));
    auto try_plan=project(try_cast);check(rule->apply(try_plan)==try_plan && compiler.evaluate_constant(try_cast).IsNull(),"unsupported TRY_CAST token retains native NULL semantics");
}
}

TEST(CatalystSpecialDatetimeValues, ReplaceSpecialValuesWithPinnedUtcConnection) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &){d::DuckDB database(nullptr);
            auto connection = std::make_unique<d::Connection>(database);
            check(!connection->Query("SET TimeZone='UTC'")->HasError(), "native UTC setting");
            contracts(lemo::NativePlanningConnection::create(std::move(connection)));});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
