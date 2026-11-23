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
#include "cspark/native_planning/catalyst_collation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/star.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
namespace c=cspark::catalyst;
namespace d=duckdb;
using Expr=c::Expression::Ptr;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> std::string failure(F action) {
    try { action(); } catch(const std::exception &error) { return error.what(); }
    throw std::runtime_error("expected native collation failure");
}
void command(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
}
std::vector<d::Value> sql_values(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
    std::vector<d::Value> values;
    while(auto chunk=result->Fetch())for(d::idx_t i=0;i<chunk->size();++i)values.push_back(chunk->GetValue(0,i));
    return values;
}
void equal_values(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected) {
    check(actual.size()==expected.size(),"native collation row count matches independent SQL");
    for(size_t i=0;i<actual.size();++i) {
        if(actual[i].IsNull() || expected[i].IsNull())check(actual[i].IsNull() && expected[i].IsNull(),"native collation NULL matches SQL");
        else check(actual[i]==expected[i],"native collation comparison differs from SQL");
    }
}
std::vector<d::Value> compiled(d::Connection &connection,const Expr &expression,
        const c::LogicalPlan::Attributes &input,const std::string &sql) {
    auto bound=cspark::CatalystExpressionCompiler(connection,c::AttributeSeq(input)).compile(expression);
    auto result=connection.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
    check(result->GetTypes().size()==input.size(),"native comparison input width");
    for(size_t i=0;i<input.size();++i)check(result->GetTypes()[i].EqualsIncludingCollation(input[i]->data_type()),"native comparison input collation");
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
    std::vector<d::Value> values;
    for(const auto &chunk:chunks)connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context,*bound);d::Vector output(bound->GetReturnType());
        executor.ExecuteExpression(*chunk,output);
        for(d::idx_t i=0;i<chunk->size();++i)values.push_back(output.GetValue(i));
    });
    return values;
}
struct Inputs {
    std::shared_ptr<const c::AttributeReference> left,right;
    std::shared_ptr<const c::LocalRelation> relation;
    explicit Inputs(d::LogicalType type) {
        left=std::make_shared<c::AttributeReference>("l",type,true);
        right=std::make_shared<c::AttributeReference>("r",type,true);
        relation=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{left,right});
    }
    c::LogicalPlan::Attributes attributes() const { return {left,right}; }
};
std::shared_ptr<const c::BinaryComparison> comparison(const Inputs &input,int operation) {
    switch(operation) {
    case 0:return std::make_shared<c::EqualTo>(input.left,input.right);
    case 1:return std::make_shared<c::EqualNullSafe>(input.left,input.right);
    case 2:return std::make_shared<c::LessThan>(input.left,input.right);
    case 3:return std::make_shared<c::LessThanOrEqual>(input.left,input.right);
    case 4:return std::make_shared<c::GreaterThan>(input.left,input.right);
    default:return std::make_shared<c::GreaterThanOrEqual>(input.left,input.right);
    }
}
std::string rows(const std::string &collation) {
    const auto suffix=collation.empty()?std::string{}:" COLLATE \""+collation+"\"";
    return "SELECT l"+suffix+" l,r"+suffix+" r FROM (VALUES ('AA','aa'),('a','b'),('same','same'),"
        "(NULL::VARCHAR,'x'),('x',NULL::VARCHAR),(NULL::VARCHAR,NULL::VARCHAR))v(l,r)";
}
void actual_string_collations(d::Connection &connection) {
    const std::vector<std::string> operations{"=","IS NOT DISTINCT FROM","<","<=",">",">="};
    auto provider=cspark::make_native_collation_type_coercion(connection);
    c::CollationTypeCasts rule(provider);
    for(const auto &default_collation:{"","nocase"}) {
        command(connection,"SET default_collation='"+std::string(default_collation)+"'");
        for(const auto &explicit_collation:{"","nocase","binary"}) {
            const std::string collation=explicit_collation;
            Inputs input(collation.empty()?d::LogicalType::VARCHAR:d::LogicalType::VARCHAR_COLLATION(collation));
            for(int operation=0;operation<6;++operation) {
                auto candidate=comparison(input,operation);
                auto output=std::make_shared<c::Alias>(candidate,"matched");
                auto project=std::make_shared<c::Project>(c::Project::ProjectList{output},input.relation);
                auto prepared=std::dynamic_pointer_cast<const c::Project>(rule.apply(project));
                auto alias=std::dynamic_pointer_cast<const c::Alias>(prepared->project_list()[0]);
                auto bound=std::dynamic_pointer_cast<const c::BinaryComparison>(alias->child());
                check(bound && bound->binding_matches_input() && bound->check_input_data_types().is_success(),"real CollationTypeCasts produces native comparison binding");
                check(alias->expr_id()==output->expr_id() && bound->left()==input.left && bound->right()==input.right,
                    "coercion preserves alias identity and original same-type operands");
                equal_values(compiled(connection,bound,input.attributes(),rows(collation)),
                    sql_values(connection,"SELECT l "+operations[operation]+" r FROM ("+rows(collation)+")v"));
                if(operation==0) {
                    const auto values=compiled(connection,bound,input.attributes(),rows(collation));
                    check(values[0].GetValue<bool>()==(collation=="nocase" || (collation.empty() && std::string(default_collation)=="nocase")),
                        "case-insensitive, explicit binary and session default have distinct real results");
                }
            }
        }
    }
    command(connection,"SET default_collation=''");
}
void syntax_and_rejections(d::Connection &connection) {
    auto provider=cspark::make_native_collation_type_coercion(connection);
    auto unresolved=std::make_shared<c::UnresolvedAttribute>(std::vector<std::string>{"field"});
    auto literal=std::make_shared<c::Literal>(d::Value("text"));
    auto alias=std::make_shared<c::Alias>(literal,"field");
    auto unresolved_alias=std::make_shared<c::UnresolvedAlias>(literal);
    auto star=std::make_shared<c::ResolvedStar>(c::ResolvedStar::Expressions{alias});
    check(provider(unresolved)==unresolved && provider(unresolved_alias)==unresolved_alias && provider(star)==star,
        "precise unresolved naming syntax survives the pre-resolution collation pass");
    check(!unresolved->resolved() && !unresolved_alias->resolved() && !star->resolved(),"syntax pass does not grant resolved status");
    check(provider(literal)==literal && provider(alias)==alias,"collation-neutral typed leaves retain identity");
    auto unbound_order=std::make_shared<c::SortOrder>(literal,c::SortDirection::ascending());
    const auto order=cspark::CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_order(unbound_order);
    check(provider(order)==order && order->binding_matches_input(),
        "CollationTypeCasts preserves the original bound SortOrder wrapper and capability facts");
    check(failure([&]{provider(unbound_order);}).find("SortOrder")!=std::string::npos,
        "SortOrder passthrough must not manufacture missing native ordering capability");
    auto argument=std::make_shared<c::AttributeReference>("value",d::LogicalType::INTEGER);
    const auto count=cspark::bind_native_count(connection,argument);
    const auto aggregate=count->to_aggregate_expression();
    check(provider(count)==count && provider(aggregate)==aggregate,
        "collation prepass preserves qualified native aggregate definitions and original wrappers");
    const auto stale=count->with_new_children({std::make_shared<c::AttributeReference>("value",d::LogicalType::BIGINT)});
    check(failure([&]{provider(stale);}).find("rebinding")!=std::string::npos,
        "aggregate collation prepass rejects stale native parameter definitions");
    auto boolean=std::make_shared<c::Literal>(d::Value::BOOLEAN(true));
    for(const Expr &expression:std::vector<Expr>{std::make_shared<c::And>(boolean,boolean),std::make_shared<c::Or>(boolean,boolean),
        std::make_shared<c::Not>(boolean),std::make_shared<c::IsNull>(literal),std::make_shared<c::IsNotNull>(literal)})
        check(provider(expression)==expression,"typed boolean and NULL wrappers retain native semantics");
    check(failure([&] { provider(std::make_shared<c::Not>(literal)); }).find("input types")!=std::string::npos,"invalid boolean input cannot pass neutral classification");
    check(failure([&] { provider(std::make_shared<c::Cast>(literal,d::LogicalType::INTEGER)); }).find("expression Cast")!=std::string::npos,"unsupported expression family is not treated as identity");
    check(failure([&] { provider(std::make_shared<c::EqualTo>(literal,std::make_shared<c::Literal>(d::Value::INTEGER(1)))); }).find("heterogeneous")!=std::string::npos,"heterogeneous comparison requires explicit coercion");
    check(failure([&] { provider({}); }).find("null native collation")!=std::string::npos,"null semantic input rejected");
    Inputs invalid(d::LogicalType::VARCHAR_COLLATION("cspark_missing_collation"));
    const auto native_error=failure([&] { provider(comparison(invalid,0)); });
    const auto sql_error=failure([&] { sql_values(connection,"SELECT l=r FROM ("+rows("cspark_missing_collation")+")v"); });
    check(native_error.find("cspark_missing_collation")!=std::string::npos && sql_error.find("cspark_missing_collation")!=std::string::npos,
        "actual native invalid-collation errors escape and agree with independent SQL refusal");
}
void owned_binding_after_query_connection(d::DuckDB &database) {
    Inputs input(d::LogicalType::VARCHAR_COLLATION("nocase"));
    Expr bound;
    {
        d::Connection query(database);
        auto provider=cspark::make_native_collation_type_coercion(query);
        bound=provider(comparison(input,0));
    }
    d::Connection worker(database);
    equal_values(compiled(worker,bound,input.attributes(),rows("nocase")),
        sql_values(worker,"SELECT l=r FROM ("+rows("nocase")+")v"));
}
}
int main() {
    try { d::DuckDB database(nullptr);d::Connection connection(database);actual_string_collations(connection);syntax_and_rejections(connection);owned_binding_after_query_connection(database); }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
    return 0;
}
