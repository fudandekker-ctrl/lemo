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
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/analysis/resolve_window_frame.hpp"
#include "lemo/catalyst/analysis/resolve_window_order.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/star.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c=lemo::catalyst;
namespace d=duckdb;
using Expr=c::Expression::Ptr;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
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
    auto bound=lemo::CatalystExpressionCompiler(connection,c::AttributeSeq(input)).compile(expression);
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
    lemo::execution::PlanningBorrow<const c::AttributeReference> left,right;
    lemo::execution::PlanningBorrow<const c::LocalRelation> relation;
    explicit Inputs(d::LogicalType type) {
        left=planning_node<c::AttributeReference>("l",type,true);
        right=planning_node<c::AttributeReference>("r",type,true);
        relation=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{left,right});
    }
    c::LogicalPlan::Attributes attributes() const { return {left,right}; }
};
lemo::execution::PlanningBorrow<const c::BinaryComparison> comparison(const Inputs &input,int operation) {
    switch(operation) {
    case 0:return planning_node<c::EqualTo>(input.left,input.right);
    case 1:return planning_node<c::EqualNullSafe>(input.left,input.right);
    case 2:return planning_node<c::LessThan>(input.left,input.right);
    case 3:return planning_node<c::LessThanOrEqual>(input.left,input.right);
    case 4:return planning_node<c::GreaterThan>(input.left,input.right);
    default:return planning_node<c::GreaterThanOrEqual>(input.left,input.right);
    }
}
std::string rows(const std::string &collation) {
    const auto suffix=collation.empty()?std::string{}:" COLLATE \""+collation+"\"";
    return "SELECT l"+suffix+" l,r"+suffix+" r FROM (VALUES ('AA','aa'),('a','b'),('same','same'),"
        "(NULL::VARCHAR,'x'),('x',NULL::VARCHAR),(NULL::VARCHAR,NULL::VARCHAR))v(l,r)";
}
void actual_string_collations(d::DuckDB &database) {
    auto access=lemo::execution::CurrentAccess::get();
    const std::vector<std::string> operations{"=","IS NOT DISTINCT FROM","<","<=",">",">="};
    for(const auto &default_collation:{"","nocase"}) {
        auto owner = std::make_unique<d::Connection>(database);
        command(*owner, "SET SESSION default_collation='" + std::string(default_collation) + "'");
        auto lease = lemo::NativePlanningConnection::create(std::move(owner));
        auto &connection = *lease.get();
        auto provider = lemo::make_native_collation_type_coercion(access, lease);
        auto rule = planning_node<c::CollationTypeCasts>(provider);
        for(const auto &explicit_collation:{"","nocase","binary"}) {
            const std::string collation=explicit_collation;
            Inputs input(collation.empty()?d::LogicalType::VARCHAR:d::LogicalType::VARCHAR_COLLATION(collation));
            for(int operation=0;operation<6;++operation) {
                auto candidate=comparison(input,operation);
                auto output=planning_node<c::Alias>(candidate,"matched");
                auto project=planning_node<c::Project>(c::Project::ProjectList{output},input.relation);
                auto prepared=planning_cast<const c::Project>(rule->apply(project));
                auto alias=planning_cast<const c::Alias>(prepared->project_list().at(0));
                auto bound=planning_cast<const c::BinaryComparison>(alias->child());
                check(bound && bound->binding_matches_input() && bound->check_input_data_types().is_success(),"real CollationTypeCasts produces native comparison binding");
                check(alias->expr_id()==output->expr_id() && bound->left()==input.left && bound->right()==input.right,
                    "coercion preserves alias identity and original same-type operands");
                equal_values(compiled(connection,bound,input.attributes(),rows(collation)),
                    sql_values(connection,"SELECT l "+operations[operation]+" r FROM ("+rows(collation)+")v"));
                if(operation==0) {
                    const auto values=compiled(connection,bound,input.attributes(),rows(collation));
                    check(values.size()==6,"fixed collation matrix row domain");
                    const bool expected = collation == "nocase" ||
                        (collation.empty() && std::string(default_collation) == "nocase");
                    if (values[0].GetValue<bool>() != expected) {
                        throw std::runtime_error("unexpected equality for default collation '" +
                            std::string(default_collation) + "' and explicit collation '" + collation +
                            "': " + values[0].ToString());
                    }
                }
            }
        }
    }
}
void syntax_and_rejections(lemo::NativePlanningConnection lease) {
    auto &connection=*lease.get();
    auto access=lemo::execution::CurrentAccess::get();
    auto provider=lemo::make_native_collation_type_coercion(access,lease);
    auto unresolved=planning_node<c::UnresolvedAttribute>(std::vector<std::string>{"field"});
    auto literal=planning_node<c::Literal>(d::Value("text"));
    auto alias=planning_node<c::Alias>(literal,"field");
    auto unresolved_alias=planning_node<c::UnresolvedAlias>(literal);
    auto star=planning_node<c::ResolvedStar>(c::ResolvedStar::Expressions{alias});
    check(provider(unresolved)==unresolved && provider(unresolved_alias)==unresolved_alias && provider(star)==star,
        "precise unresolved naming syntax survives the pre-resolution collation pass");
    check(!unresolved->resolved() && !unresolved_alias->resolved() && !star->resolved(),"syntax pass does not grant resolved status");
    check(provider(literal)==literal && provider(alias)==alias,"collation-neutral typed leaves retain identity");
    auto unbound_order=planning_node<c::SortOrder>(literal,c::SortDirection::ascending());
    const auto order=lemo::CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_order(unbound_order);
    check(provider(order)==order && order->binding_matches_input(),
        "CollationTypeCasts preserves the original bound SortOrder wrapper and capability facts");
    check(failure([&]{provider(unbound_order);}).find("SortOrder")!=std::string::npos,
        "SortOrder passthrough must not manufacture missing native ordering capability");
    auto argument=planning_node<c::AttributeReference>("value",d::LogicalType::INTEGER);
    const auto count=lemo::bind_native_count(connection,argument);
    const auto aggregate=count->to_aggregate_expression();
    check(provider(count)==count && provider(aggregate)==aggregate,
        "collation prepass preserves qualified native aggregate definitions and original wrappers");
    const auto stale=count->with_new_children({planning_node<c::AttributeReference>("value",d::LogicalType::BIGINT)});
    check(failure([&]{provider(stale);}).find("rebinding")!=std::string::npos,
        "aggregate collation prepass rejects stale native parameter definitions");
    auto boolean=planning_node<c::Literal>(d::Value::BOOLEAN(true));
    for(const Expr &expression:std::vector<Expr>{planning_node<c::And>(boolean,boolean),planning_node<c::Or>(boolean,boolean),
        planning_node<c::Not>(boolean),planning_node<c::IsNull>(literal),planning_node<c::IsNotNull>(literal)})
        check(provider(expression)==expression,"typed boolean and NULL wrappers retain native semantics");
    check(failure([&] { provider(planning_node<c::Not>(literal)); }).find("input types")!=std::string::npos,"invalid boolean input cannot pass neutral classification");
    check(failure([&] { provider(planning_node<c::Cast>(literal,d::LogicalType::INTEGER)); }).find("bound native Cast")!=std::string::npos,"unbound Cast cannot be treated as identity");
    check(failure([&] { provider(planning_node<c::EqualTo>(literal,planning_node<c::Literal>(d::Value::INTEGER(1)))); }).find("heterogeneous")!=std::string::npos,"heterogeneous comparison requires explicit coercion");
    check(failure([&] { provider({}); }).find("null native collation")!=std::string::npos,"null semantic input rejected");
    Inputs invalid(d::LogicalType::VARCHAR_COLLATION("lemo_missing_collation"));
    const auto native_error=failure([&] { provider(comparison(invalid,0)); });
    const auto sql_error=failure([&] { sql_values(connection,"SELECT l=r FROM ("+rows("lemo_missing_collation")+")v"); });
    check(native_error.find("lemo_missing_collation")!=std::string::npos && sql_error.find("lemo_missing_collation")!=std::string::npos,
        "actual native invalid-collation errors escape and agree with independent SQL refusal");
}
class PretendRankingDefinition final : public c::NativeRankingWindowDefinition {
    using Fields=c::PlanningFields<c::QualifiedNative<d::LogicalType>>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<PretendRankingDefinition>;
    static GCArgs prepare(Access &) { return {Fields(std::make_tuple(c::qualify_native(d::LogicalType(d::LogicalType::BIGINT))))}; }
public:
    PretendRankingDefinition(Access &access,GCArgs &&args) noexcept : NativeRankingWindowDefinition(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { NativeRankingWindowDefinition::Trace(visitor);fields_.Trace(visitor); }
    c::RankingWindowKind kind() const override { return c::RankingWindowKind::RowNumber; }
    const d::LogicalType &result_type() const override { return fields_.get<0>().get(); }
    bool deterministic() const override { return true; }
    bool throwable() const override { return false; }
    bool equals(const c::NativeRankingWindowDefinition &) const override { return true; }
    size_t hash_code() const override { return 0; }
private:
    Fields fields_;
};
void window_syntax_and_native_definition(lemo::NativePlanningConnection lease) {
    auto &connection=*lease.get();
    auto access=lemo::execution::CurrentAccess::get();
    auto provider=lemo::make_native_collation_type_coercion(access,lease);
    auto rule=planning_node<c::CollationTypeCasts>(provider);
    auto key=planning_node<c::AttributeReference>("key",d::LogicalType::BIGINT,true);
    auto input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{key});
    auto order=lemo::CatalystExpressionCompiler(connection,c::AttributeSeq({key})).bind_order(
        planning_node<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
    const auto raw_frame=planning_node<c::UnspecifiedFrame>();
    const auto raw_spec=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},raw_frame);
    check(raw_spec->children_resolved() && !raw_spec->resolved() && provider(raw_spec)==raw_spec &&
        provider(raw_frame)==raw_frame,"raw Window syntax must remain unchanged before frame resolution");
    check(failure([&]{raw_spec->check_input_data_types();}).find("UnspecifiedFrame")!=std::string::npos,
        "collation passthrough must not resolve the original WindowSpec");
    for(const Expr &boundary:std::vector<Expr>{planning_node<c::UnboundedPreceding>(),
            planning_node<c::CurrentRow>(),planning_node<c::UnboundedFollowing>()})
        check(provider(boundary)==boundary,"special Window boundaries are non-scalar unchanged syntax");
    for(int kind=0;kind<3;++kind) {
        lemo::execution::PlanningBorrow<const c::RankingWindowFunction> function;
        if(kind==0)function=planning_node<c::RowNumber>();
        else if(kind==1)function=planning_node<c::Rank>();
        else function=planning_node<c::DenseRank>();
        function=lemo::bind_native_ranking_window(connection,function);
        check(provider(function)==function,"native ranking collation authentication must preserve the actual function");
        auto expression=planning_node<c::WindowExpression>(function,raw_spec);
        auto alias=planning_node<c::Alias>(expression,"ranking");
        auto logical=planning_node<c::Window>(c::Window::WindowExpressions{alias},c::Expression::Children{},
            c::SortOrder::Ordering{order},input);
        auto before=planning_cast<const c::Window>(rule->apply(logical));
        const auto before_alias=planning_cast<const c::Alias>(before->window_expressions().at(0));
        const auto before_expression=planning_cast<const c::WindowExpression>(before_alias->child());
        check(before_expression==expression && before_expression->window_spec()==raw_spec && !raw_spec->resolved() &&
            before_alias->expr_id()==alias->expr_id(),"pre-resolution collation changed the actual Window/frame/alias identity");
        auto analyzed=planning_node<c::ResolveWindowOrder>()->apply(planning_node<c::ResolveWindowFrame>()->apply(before));
        auto after=planning_cast<const c::Window>(rule->apply(analyzed));
        const auto after_alias=planning_cast<const c::Alias>(after->window_expressions().at(0));
        const auto actual=planning_cast<const c::WindowExpression>(after_alias->child());
        const auto actual_function=planning_cast<const c::RankingWindowFunction>(actual->window_function());
        const auto actual_frame=planning_cast<const c::SpecifiedWindowFrame>(actual->window_spec()->frame_specification());
        check(actual->resolved() && actual_frame && actual_frame->frame_type()==c::RowFrame &&
            planning_cast<const c::UnboundedPreceding>(actual_frame->lower()) &&
            planning_cast<const c::CurrentRow>(actual_frame->upper()) && actual_function &&
            provider(actual_function)==actual_function && provider(actual)==actual && provider(actual_frame)==actual_frame,
            "post-resolution collation did not preserve complete actual native Window syntax");
        if(kind)check(actual_function->children().size()==1 && actual_function->children()[0]->fast_equals(*key),
            "original ResolveWindowOrder must retain actual internal Rank ordering through collation");
        (void)lemo::compile_native_ranking_window_expression(connection,*actual,c::AttributeSeq({key}));
        check(after_alias->expr_id()==alias->expr_id() && actual->data_type()==d::LogicalType::BIGINT &&
            planning_cast<const c::UnspecifiedFrame>(expression->window_spec()->frame_specification()),
            "collation/granted analysis must not mutate original input or native ranking return type");
    }
    check(failure([&]{provider(planning_node<c::RowNumber>());}).find("bound native ranking")!=std::string::npos,
        "unbound ranking definition was fabricated by collation passthrough");
    auto fake=planning_node<c::RowNumber>(planning_node<PretendRankingDefinition>());
    check(failure([&]{provider(fake);}).find("ranking definition")!=std::string::npos,
        "foreign ranking definition cannot authorize itself with an equals override");
    auto required=planning_node<c::SpecifiedWindowFrame>(c::RowFrame,
        planning_node<c::UnboundedPreceding>(),planning_node<c::CurrentRow>());
    auto fake_complete=planning_node<c::WindowExpression>(fake,
        planning_node<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},required));
    check(failure([&]{provider(fake_complete);}).find("ranking definition")!=std::string::npos,
        "Window wrapper cannot bypass actual native ranking provider authentication");
    auto unknown=planning_node<c::WindowExpression>(c::Literal::true_literal(),
        planning_node<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},required));
    check(failure([&]{provider(unknown);}).find("bound native ranking")!=std::string::npos,
        "unknown Window function must not enter a scalar/blanket passthrough");
    // This pass does not replace original frame validity checks either.
    auto invalid=planning_node<c::SpecifiedWindowFrame>(c::RowFrame,
        planning_node<c::UnboundedFollowing>(),planning_node<c::CurrentRow>());
    check(provider(invalid)==invalid && invalid->check_input_data_types().is_failure(),
        "neutral Window syntax must not grant validity to an invalid frame");
    auto missing_order=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{order},
        planning_node<c::UnspecifiedFrame>());
    auto fake_window=planning_node<c::WindowExpression>(fake,missing_order);
    // Original rule owns childrenResolved short circuit; it neither invokes
    // coercion on this unresolved parent nor certifies its fake child.
    auto partial=rule->transform()(fake_window);
    check(partial && *partial==fake_window && !fake_window->resolved(),
        "collation rule must preserve the original unresolved-parent short circuit");
}
void native_numeric_casts(lemo::NativePlanningConnection lease) {
    auto &connection=*lease.get();
    auto access=lemo::execution::CurrentAccess::get();
    auto provider=lemo::make_native_collation_type_coercion(access,lease);
    auto value=planning_node<c::AttributeReference>("v",d::LogicalType::HUGEINT,true);
    auto raw=planning_node<c::Cast>(value,d::LogicalType::DECIMAL(38,0));
    auto bound=lemo::CatalystExpressionCompiler(connection,c::AttributeSeq({value})).bind_cast(raw);
    check(provider(bound)==bound,"non-string native Cast retains its actual binding through collation coercion");
    const std::string rows="SELECT 42::HUGEINT AS v UNION ALL SELECT NULL::HUGEINT";
    equal_values(compiled(connection,bound,{value},rows),
        sql_values(connection,"SELECT CAST(v AS DECIMAL(38,0)) FROM ("+rows+")t"));
    check(failure([&] { (void)provider(raw); }).find("bound native Cast")!=std::string::npos,
        "collation coercion must reject an unbound Cast");
    auto stale=bound->native_binding().value();stale.can_throw=!stale.can_throw;
    check(failure([&] { (void)provider(bound->with_native_binding(stale)); }).find("current environment")!=std::string::npos,
        "collation coercion must authenticate the original native Cast facts");
}
void owned_binding_after_query_connection(lemo::execution::PlanningHeapHost &host,d::DuckDB &database) {
    lemo::execution::PlanningRoot<const c::BinaryComparison> bound;
    host.invoke([&](Access &access) {
        Inputs input(d::LogicalType::VARCHAR_COLLATION("nocase"));
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto provider=lemo::make_native_collation_type_coercion(access,lease);
        bound=access.export_root(planning_cast<const c::BinaryComparison>(provider(comparison(input,0))));
    });
    // Collect the provider and its controlled query Connection attachment after
    // all owner-frame pins have gone; only the bound comparison graph is rooted.
    host.collect();
    host.invoke([&](Access &access) {
        auto expression=access.borrow(bound);
        const c::LogicalPlan::Attributes input{
            planning_cast<const c::AttributeReference>(expression->left()),
            planning_cast<const c::AttributeReference>(expression->right())};
        d::Connection worker(database);
        equal_values(compiled(worker,expression,input,rows("nocase")),
            sql_values(worker,"SELECT l=r FROM ("+rows("nocase")+")v"));
    });
    bound.reset();host.collect();
}
}

static void run_contract(int scenario) {
    d::DuckDB database(nullptr);lemo::execution::PlanningHeapHost host;
    if(scenario==4)owned_binding_after_query_connection(host,database);
    else host.invoke([&](Access &) {
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        if(scenario==0)actual_string_collations(database);
        else if(scenario==1)syntax_and_rejections(lease);
        else if(scenario==2)window_syntax_and_native_definition(lease);
        else if(scenario==3)native_numeric_casts(lease);
        else throw std::invalid_argument("unknown collation test scenario");
    });
    host.close();
}

TEST(CatalystNativeCollationTypeCasts, NativeCollationTypeSyntaxAndConversion) {
    EXPECT_NO_THROW(run_contract(0));
}

TEST(CatalystNativeCollationTypeCasts, SyntaxAndRefusals) {
    EXPECT_NO_THROW(run_contract(1));
}

TEST(CatalystNativeCollationTypeCasts, WindowSyntaxAndNativeDefinition) {
    EXPECT_NO_THROW(run_contract(2));
}

TEST(CatalystNativeCollationTypeCasts, NativeNumericCasts) {
    EXPECT_NO_THROW(run_contract(3));
}

TEST(CatalystNativeCollationTypeCasts, BindingOutlivesQueryConnection) {
    EXPECT_NO_THROW(run_contract(4));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
