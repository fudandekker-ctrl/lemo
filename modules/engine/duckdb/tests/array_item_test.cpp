#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <limits>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Native = d::unique_ptr<d::Expression>;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
Native constant(d::Value value) { return d::make_uniq<d::BoundConstantExpression>(std::move(value)); }
Native call(d::Connection &connection, const std::string &name, Native argument) {
    d::vector<Native> args; args.push_back(std::move(argument));
    return lemo::bind_native_scalar(connection, "main", name, std::move(args));
}
// Instrumentation exists only in this fixture, executed by DuckDB's native
// executor. No sequence/catalog mutation or production compute callback.
Native counter(const char *name, int64_t &count) {
    d::ScalarFunction function(d::Identifier(name), d::vector<d::LogicalType>{}, d::LogicalType::BIGINT,
        [&count](d::DataChunk &input, d::ExpressionState &, d::Vector &output) {
            output.SetVectorType(d::VectorType::FLAT_VECTOR);
            auto writer = d::FlatVector::Writer<int64_t>(output,input.size());
            for (d::idx_t i=0;i<input.size();++i) writer.WriteValue(++count);
        });
    function.SetVolatile();
    return d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function),d::vector<Native>{},nullptr);
}
d::Value sql_value(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    return result->Fetch()->GetValue(0,0);
}
void descriptors() {
    auto list = planning_node<c::AttributeReference>("l",d::LogicalType::LIST(d::LogicalType::INTEGER),false);
    auto index = planning_node<c::AttributeReference>("i",d::LogicalType::BIGINT,false);
    auto node = planning_node<c::GetArrayItem>(list,index,false);
    check(node->resolved() && node->nullable() && node->throwable() && node->null_intolerant() && !node->foldable(), "array descriptor properties");
    check(node->data_type() == d::LogicalType::INTEGER && node->child() == list && node->ordinal() == index, "binary child/ordinal layout");
    check(dynamic_cast<const c::ExtractValue *>(node.operator->()) && dynamic_cast<const c::ExpectsInputTypes *>(node.operator->()) &&
        dynamic_cast<const c::SupportQueryContext *>(node.operator->()) && !dynamic_cast<const c::ImplicitCastInputTypes *>(node.operator->()), "source trait identity");
    for (auto type : {d::LogicalType::TINYINT,d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::LogicalType::BIGINT,
        d::LogicalType::UTINYINT,d::LogicalType::UBIGINT,d::LogicalType::HUGEINT,d::LogicalType::UHUGEINT})
        check(planning_node<c::GetArrayItem>(list,planning_node<c::Literal>(d::Value(type)))->resolved(), "native integral family");
    for (auto type : std::vector<d::LogicalType>{d::LogicalType::BOOLEAN,d::LogicalType::DOUBLE,d::LogicalType::DECIMAL(12,2),d::LogicalType::VARCHAR})
        check(!planning_node<c::GetArrayItem>(list,planning_node<c::Literal>(d::Value(type)))->resolved(), "uncoerced nonintegral remains unresolved");
    auto unresolved = planning_node<c::GetArrayItem>(list,planning_node<c::UnresolvedAttribute>(std::vector<std::string>{"i"}));
    check(!unresolved->resolved() && unresolved->data_type() == d::LogicalType::INTEGER, "output type independent of unresolved ordinal");
    check(node->clone()->fast_equals(*node) && node->clone()->hash_code() == node->hash_code(), "clone/equality/hash");
    check(!planning_node<c::GetArrayItem>(list,index,true)->fast_equals(*node), "ANSI policy participates in identity");
    auto factory = planning_cast<const c::GetArrayItem>(c::ExtractValue::apply(list,index,[](auto &a,auto &b){return a==b;},false));
    check(factory && !factory->fail_on_error() && factory->ordinal() == index, "factory ordinary array branch and explicit policy");
    c::Origin origin; origin.sql_text = std::make_shared<const std::u16string>(u"l[i]"); origin.start_index=0; origin.stop_index=3;
    auto strict = c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::GetArrayItem>(list,index,true);});
    auto context = strict->get_context_or_null();
    check(context && context->fragment()==u"l[i]" && !node->get_context_or_null(), "only strict access captures source context");
    auto changed = planning_cast<const c::GetArrayItem>(strict->with_new_children({list,index->with_nullability(true)}));
    check(changed && changed->get_context_or_null()==context && changed->fail_on_error(), "rewrite retains context and policy");
}
void arrays() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    for (auto type : {std::string("INTEGER[]"),std::string("INTEGER[3]")}) {
        auto result = connection.Query("WITH v(l,i) AS (VALUES ([10,NULL,30]::"+type+",0::BIGINT),([10,NULL,30]::"+type+",1),"
            "([10,NULL,30]::"+type+",2),([10,NULL,30]::"+type+",-1),([10,NULL,30]::"+type+",3),"
            "(NULL::"+type+",0),([10,NULL,30]::"+type+",NULL),([10,NULL,30]::"+type+",9223372036854775807),"
            "([10,NULL,30]::"+type+",-9223372036854775808),([10,NULL,30]::"+type+",4294967296)) "
            "SELECT l,i,CASE WHEN i>=0 AND i<array_length(l) THEN list_extract(l,i+1) ELSE NULL END FROM v");
        check(!result->HasError(), "native array access fixture"); auto batch=result->Fetch();
        auto list=planning_node<c::AttributeReference>("l",batch->data[0].GetType());
        auto index=planning_node<c::AttributeReference>("i",d::LogicalType::BIGINT);
        // Reverse physical column order to exercise ordinal capture rebasing.
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({index,list}));
        auto native=compiler.compile(planning_node<c::GetArrayItem>(list,index,false));
        d::DataChunk rows; rows.Initialize(d::Allocator::DefaultAllocator(),{index->data_type(),list->data_type()});
        rows.SetChildCardinality(batch->size());
        for(d::idx_t i=0;i<batch->size();++i){rows.data[0].SetValue(i,batch->GetValue(1,i));rows.data[1].SetValue(i,batch->GetValue(0,i));}
        auto execute=[&](const d::Expression &expr,const std::vector<d::idx_t> &order){
            connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,expr);d::Vector output(expr.GetReturnType());
                executor.ExecuteExpression(rows,output);
                for(size_t i=0;i<order.size();++i) check(d::Value::NotDistinctFrom(output.GetValue(i),batch->GetValue(2,order[i])), "zero-based NULL/OOB/large-index vector result");});
        };
        execute(*native,{0,1,2,3,4,5,6,7,8,9});
        auto strict=compiler.compile(planning_node<c::GetArrayItem>(list,index,true));
        rejects([&]{execute(*strict,{});},"INVALID_ARRAY_INDEX: index -1 length 3");
        d::SelectionVector selected(5); const std::vector<d::idx_t> order{2,5,0,2,6};
        for(size_t i=0;i<order.size();++i)selected.set_index(i,order[i]);
        rows.data[0].Slice(selected,5);rows.data[1].Slice(selected,5);rows.SetChildCardinality(5);
        execute(*native,order); execute(*strict,order);
    }
    lemo::CatalystExpressionCompiler constants(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    for (auto sql : {"SELECT []::INTEGER[]", "SELECT [NULL]::INTEGER[]", "SELECT [[1,2],[3]]", "SELECT [{'n':1}, {'n':2}]"}) {
        auto value=sql_value(connection,sql); auto literal=planning_node<c::Literal>(value);
        auto idx=planning_node<c::Literal>(d::Value::INTEGER(0));
        auto actual=constants.evaluate_constant(planning_node<c::GetArrayItem>(literal,idx,false));
        auto expected=sql_value(connection,std::string("SELECT list_extract((")+sql+"),1)");
        check(d::Value::NotDistinctFrom(actual,expected), "native empty/null/nested array elements");
    }
    // An already-lowered nested invocation has its own lambda-local references.
    auto indices=planning_node<c::AttributeReference>("indices",d::LogicalType::LIST(d::LogicalType::BIGINT));
    auto source=planning_node<c::AttributeReference>("source",d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto slot=planning_node<c::AttributeReference>("slot",d::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler nested(connection,c::AttributeSeq({indices,source,slot}));
    auto native=nested.compile(planning_node<c::GetArrayItem>(source,planning_node<c::GetArrayItem>(indices,slot,true),true));
    d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{indices->data_type(),source->data_type(),slot->data_type()});rows.SetChildCardinality(2);
    for(d::idx_t i=0;i<2;++i){rows.data[0].SetValue(i,sql_value(connection,"SELECT [1,0]::BIGINT[]"));rows.data[1].SetValue(i,sql_value(connection,"SELECT [10,20]"));rows.data[2].SetValue(i,d::Value::INTEGER(i));}
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::INTEGER);executor.ExecuteExpression(rows,out);
        check(out.GetValue(0).GetValue<int>()==20 && out.GetValue(1).GetValue<int>()==10,"nested lambda locals are not remapped as outer input captures");});
}
void evaluation_boundaries() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    const auto list_type=d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto bad_index=[&]{return lemo::bind_native_cast(connection,constant(d::Value("bad")),d::LogicalType::BIGINT);};
    auto skipped=lemo::bind_native_array_item(connection,constant(d::Value(list_type)),bad_index(),{},true);
    rejects([&]{lemo::evaluate_native_constant(connection,*skipped);},"deterministic constant");
    connection.context->RunFunctionInTransaction([&]{
        d::DataChunk rows; rows.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER}); rows.SetChildCardinality(1);
        d::ExpressionExecutor executor(*connection.context,*skipped); d::Vector output(d::LogicalType::INTEGER);
        executor.ExecuteExpression(rows,output);
        check(output.GetValue(0).IsNull(),"NULL array skips a throwing ordinal in native execution");
    });
    auto list=sql_value(connection,"SELECT [7]");
    auto selected=lemo::bind_native_array_item(connection,constant(list),bad_index(),{},false);
    rejects([&]{lemo::evaluate_native_constant(connection,*selected);},"Could not convert");
    int64_t array_count=0, index_count=0;
    auto array=call(connection,"list_value",counter("array_probe",array_count));
    d::vector<Native> mod;mod.push_back(counter("index_probe",index_count));mod.push_back(constant(d::Value::BIGINT(1)));
    auto ordinal=lemo::bind_native_scalar(connection,"main","%",std::move(mod),true);
    auto volatile_access=lemo::bind_native_array_item(connection,std::move(array),std::move(ordinal),{},true);
    check(lemo::native_expression_properties(*volatile_access).volatile_expression,"invoke propagates volatility from arguments and lambda body");
    rejects([&]{lemo::evaluate_native_constant(connection,*volatile_access);},"deterministic constant");
    d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});rows.SetChildCardinality(17);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*volatile_access);d::Vector output(d::LogicalType::BIGINT);executor.ExecuteExpression(rows,output);
        for(int i=0;i<17;++i)check(output.GetValue(i).GetValue<int64_t>()==i+1,"volatile array evaluated once per output row");});
    check(array_count==17 && index_count==17,"array and ordinal each evaluated exactly once");
    auto null_array=lemo::bind_native_array_item(connection,constant(d::Value(list_type)),counter("index_probe",index_count),{},true);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*null_array);d::Vector output(d::LogicalType::INTEGER);executor.ExecuteExpression(rows,output);
        for(int i=0;i<17;++i)check(output.GetValue(i).IsNull(),"NULL array yields typed NULL");});
    check(index_count==17,"NULL array never evaluates volatile ordinal");
    // Per-row gate: invalid strings on NULL-array rows must never be cast.
    auto mixed=lemo::bind_native_array_item(connection,d::make_uniq<d::BoundReferenceExpression>(list_type,0),
        lemo::bind_native_cast(connection,d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,1),d::LogicalType::BIGINT),
        {list_type,d::LogicalType::VARCHAR},true);
    d::DataChunk mixed_rows; mixed_rows.Initialize(d::Allocator::DefaultAllocator(),{list_type,d::LogicalType::VARCHAR});mixed_rows.SetChildCardinality(4);
    for(d::idx_t i=0;i<4;++i){mixed_rows.data[0].SetValue(i,i%2?list:d::Value(list_type));mixed_rows.data[1].SetValue(i,d::Value(i%2?"0":"bad"));}
    auto execute_mixed=[&]{connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*mixed);d::Vector output(d::LogicalType::INTEGER);
        executor.ExecuteExpression(mixed_rows,output);
        for(d::idx_t i=0;i<4;++i)check(i%2?output.GetValue(i).GetValue<int>()==7:output.GetValue(i).IsNull(),"mixed row NULL gate skips throwing casts and preserves order");});};
    execute_mixed();mixed_rows.data[0].SetValue(0,list);rejects(execute_mixed,"Could not convert");
    auto too_large=lemo::bind_native_array_item(connection,constant(list),constant(d::Value::UBIGINT(std::numeric_limits<uint64_t>::max())),{},false);
    rejects([&]{lemo::evaluate_native_constant(connection,*too_large);},"out of range");
    auto bad_ref=d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BIGINT,1);
    rejects([&]{lemo::bind_native_array_item(connection,constant(list),std::move(bad_ref),{d::LogicalType::BIGINT},false);},"input layout");
}
}

TEST(CatalystArrayItem, Descriptors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        descriptors();
    });
    host.close();
}

TEST(CatalystArrayItem, Arrays) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        arrays();
    });
    host.close();
}

TEST(CatalystArrayItem, EvaluationBoundaries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        evaluation_boundaries();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
