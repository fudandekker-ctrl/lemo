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
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/catalyst/analysis/resolve_window_frame.hpp"
#include "cspark/catalyst/analysis/resolve_window_order.hpp"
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
class PretendRankingDefinition final : public c::NativeRankingWindowDefinition {
public:
    c::RankingWindowKind kind() const override { return c::RankingWindowKind::RowNumber; }
    const d::LogicalType &result_type() const override { return result_type_; }
    bool deterministic() const override { return true; }
    bool throwable() const override { return false; }
    bool equals(const c::NativeRankingWindowDefinition &) const override { return true; }
    size_t hash_code() const override { return 0; }
private:
    const d::LogicalType result_type_{d::LogicalType::BIGINT};
};
void window_syntax_and_native_definition(d::Connection &connection) {
    auto provider=cspark::make_native_collation_type_coercion(connection);
    c::CollationTypeCasts rule(provider);
    auto key=std::make_shared<c::AttributeReference>("key",d::LogicalType::BIGINT,true);
    auto input=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{key});
    auto order=cspark::CatalystExpressionCompiler(connection,c::AttributeSeq({key})).bind_order(
        std::make_shared<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
    const auto raw_frame=std::make_shared<c::UnspecifiedFrame>();
    const auto raw_spec=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},raw_frame);
    check(raw_spec->children_resolved() && !raw_spec->resolved() && provider(raw_spec)==raw_spec &&
        provider(raw_frame)==raw_frame,"raw Window syntax must remain unchanged before frame resolution");
    check(failure([&]{raw_spec->check_input_data_types();}).find("UnspecifiedFrame")!=std::string::npos,
        "collation passthrough must not resolve the original WindowSpec");
    for(const Expr &boundary:std::vector<Expr>{std::make_shared<c::UnboundedPreceding>(),
            std::make_shared<c::CurrentRow>(),std::make_shared<c::UnboundedFollowing>()})
        check(provider(boundary)==boundary,"special Window boundaries are non-scalar unchanged syntax");
    for(int kind=0;kind<3;++kind) {
        std::shared_ptr<const c::RankingWindowFunction> function;
        if(kind==0)function=std::make_shared<c::RowNumber>();
        else if(kind==1)function=std::make_shared<c::Rank>();
        else function=std::make_shared<c::DenseRank>();
        function=cspark::bind_native_ranking_window(connection,function);
        check(provider(function)==function,"native ranking collation authentication must preserve the actual function");
        auto expression=std::make_shared<c::WindowExpression>(function,raw_spec);
        auto alias=std::make_shared<c::Alias>(expression,"ranking");
        auto logical=std::make_shared<c::Window>(c::Window::WindowExpressions{alias},c::Expression::Children{},
            c::SortOrder::Ordering{order},input);
        auto before=std::dynamic_pointer_cast<const c::Window>(rule.apply(logical));
        const auto before_alias=std::dynamic_pointer_cast<const c::Alias>(before->window_expressions().front());
        const auto before_expression=std::dynamic_pointer_cast<const c::WindowExpression>(before_alias->child());
        check(before_expression==expression && before_expression->window_spec()==raw_spec && !raw_spec->resolved() &&
            before_alias->expr_id()==alias->expr_id(),"pre-resolution collation changed the actual Window/frame/alias identity");
        auto analyzed=c::ResolveWindowOrder().apply(c::ResolveWindowFrame().apply(before));
        auto after=std::dynamic_pointer_cast<const c::Window>(rule.apply(analyzed));
        const auto after_alias=std::dynamic_pointer_cast<const c::Alias>(after->window_expressions().front());
        const auto actual=std::dynamic_pointer_cast<const c::WindowExpression>(after_alias->child());
        const auto actual_function=std::dynamic_pointer_cast<const c::RankingWindowFunction>(actual->window_function());
        const auto actual_frame=std::dynamic_pointer_cast<const c::SpecifiedWindowFrame>(actual->window_spec()->frame_specification());
        check(actual->resolved() && actual_frame && actual_frame->frame_type()==c::RowFrame &&
            std::dynamic_pointer_cast<const c::UnboundedPreceding>(actual_frame->lower()) &&
            std::dynamic_pointer_cast<const c::CurrentRow>(actual_frame->upper()) && actual_function &&
            provider(actual_function)==actual_function && provider(actual)==actual && provider(actual_frame)==actual_frame,
            "post-resolution collation did not preserve complete actual native Window syntax");
        if(kind)check(actual_function->children().size()==1 && actual_function->children()[0]->fast_equals(*key),
            "original ResolveWindowOrder must retain actual internal Rank ordering through collation");
        (void)cspark::compile_native_ranking_window_expression(connection,*actual,c::AttributeSeq({key}));
        check(after_alias->expr_id()==alias->expr_id() && actual->data_type()==d::LogicalType::BIGINT &&
            std::dynamic_pointer_cast<const c::UnspecifiedFrame>(expression->window_spec()->frame_specification()),
            "collation/granted analysis must not mutate original input or native ranking return type");
    }
    check(failure([&]{provider(std::make_shared<c::RowNumber>());}).find("bound native ranking")!=std::string::npos,
        "unbound ranking definition was fabricated by collation passthrough");
    auto fake=std::make_shared<c::RowNumber>(std::make_shared<PretendRankingDefinition>());
    check(failure([&]{provider(fake);}).find("ranking definition")!=std::string::npos,
        "foreign ranking definition cannot authorize itself with an equals override");
    auto required=std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,
        std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::CurrentRow>());
    auto fake_complete=std::make_shared<c::WindowExpression>(fake,
        std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},required));
    check(failure([&]{provider(fake_complete);}).find("ranking definition")!=std::string::npos,
        "Window wrapper cannot bypass actual native ranking provider authentication");
    auto unknown=std::make_shared<c::WindowExpression>(c::Literal::true_literal(),
        std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},required));
    check(failure([&]{provider(unknown);}).find("bound native ranking")!=std::string::npos,
        "unknown Window function must not enter a scalar/blanket passthrough");
    // This pass does not replace original frame validity checks either.
    auto invalid=std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,
        std::make_shared<c::UnboundedFollowing>(),std::make_shared<c::CurrentRow>());
    check(provider(invalid)==invalid && invalid->check_input_data_types().is_failure(),
        "neutral Window syntax must not grant validity to an invalid frame");
    auto missing_order=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},
        std::make_shared<c::UnspecifiedFrame>());
    auto fake_window=std::make_shared<c::WindowExpression>(fake,missing_order);
    // Original rule owns childrenResolved short circuit; it neither invokes
    // coercion on this unresolved parent nor certifies its fake child.
    auto partial=rule.transform()(fake_window);
    check(partial && *partial==fake_window && !fake_window->resolved(),
        "collation rule must preserve the original unresolved-parent short circuit");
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
    try { d::DuckDB database(nullptr);d::Connection connection(database);actual_string_collations(connection);syntax_and_rejections(connection);window_syntax_and_native_definition(connection);owned_binding_after_query_connection(database); }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
    return 0;
}
