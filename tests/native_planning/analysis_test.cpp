#include "cspark/native_planning/analysis.hpp"
#include "cspark/native_planning/query.hpp"
#include <duckdb.hpp>
#include <cmath>
#include <functional>
#include <iostream>
#include <stdexcept>

namespace {
using namespace cspark;
void require(bool value,const std::string &reason) {if(!value)throw std::runtime_error(reason);}
void fails(const std::function<void()> &action,const std::string &expected) {
    try {action();}catch(const std::exception &error){require(std::string(error.what()).find(expected)!=std::string::npos,error.what());return;}
    throw std::runtime_error("expected failure: "+expected);
}
Expression observe(uint32_t id,Expression child) {
    BoundExpression value{ExpressionKind::Scalar,child->type,child->nullable};value.name="__cspark_native_analysis_expression";value.integer=id;value.children={std::move(child)};
    return std::make_shared<const BoundExpression>(std::move(value));
}
Expression numeric(const std::string &text) {
    BoundExpression lexeme{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};lexeme.name=text;
    BoundExpression value{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},false};value.name="__cspark_native_analysis_numeric";value.children={std::make_shared<const BoundExpression>(lexeme)};
    return std::make_shared<const BoundExpression>(value);
}
NativeAnalysisRequest scalar(Expression value) {
    NativeAnalysisRequest request;auto &query=request.query;query.format_version=3;query.native_query=true;query.native_query_version=18;query.native_analysis_only=true;query.native_root=1;
    query.relational=LogicalPlan{};NativeQueryBlock block;block.output_schema={{1,"value",value->type,value->nullable}};block.projections={{"value",value}};
    query.native_blocks={block};query.relational->output_schema=block.output_schema;return request;
}
void contracts() {
    // Preserve the explicit no-op CAST node: cast_expression deliberately
    // simplifies equal-type casts before an analysis request is constructed.
    BoundExpression no_op{ExpressionKind::Cast,{},false};no_op.children={observe(2,integer_expression(7))};
    const auto basic=scalar(observe(1,std::make_shared<const BoundExpression>(no_op)));
    const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(basic)),{});
    require(result.fields.size()==1 && result.fields[0].name=="value" && result.expressions.size()==2,"no-op cast lost observer or output name");
    const auto null=analyze_native_query(scalar(observe(1,null_expression({}))),{});
    require(null.expressions.size()==1,"NULL bypassed observer binding");
    BoundExpression divide{ExpressionKind::Divide,{},true};divide.children={integer_expression(1),integer_expression(2)};
    const auto division=analyze_native_query(scalar(observe(1,std::make_shared<const BoundExpression>(divide))),{});
    require(division.fields[0].type.public_type==std::optional<DataType>(DataType{TypeKind::Double}),"nominal integer division replaced native DOUBLE result");
    divide.children[1]=null_expression();
    require(analyze_native_query(scalar(observe(1,std::make_shared<const BoundExpression>(divide))),{}).fields[0].type.kernel_type=="DOUBLE",
        "NULL divisor changed native division type");
    divide.children[1]=integer_expression(0);
    require(analyze_native_query(scalar(observe(1,std::make_shared<const BoundExpression>(divide))),{}).fields[0].type.kernel_type=="DOUBLE",
        "zero divisor changed native division type");
    duckdb::DuckDB oracle_database(nullptr);duckdb::Connection oracle(oracle_database);
    auto division_values=oracle.Query("SELECT 1::BIGINT/2::BIGINT,1::BIGINT/NULL::BIGINT,1::BIGINT/0::BIGINT");
    require(!division_values->HasError(),division_values->GetError());auto division_chunk=division_values->Fetch();
    require(division_chunk && division_chunk->GetValue(0,0).GetValue<double>()==0.5 && division_chunk->GetValue(1,0).IsNull() &&
        std::isinf(division_chunk->GetValue(2,0).GetValue<double>()),"pinned DuckDB division oracle differs from adopted semantics");
    BoundExpression absolute{ExpressionKind::Scalar,{},false};absolute.name="abs";absolute.children={numeric("-1.250")};
    const auto inferred_absolute=analyze_native_query(scalar(observe(1,std::make_shared<const BoundExpression>(absolute))),{});
    require(inferred_absolute.fields[0].type.public_type && inferred_absolute.fields[0].type.public_type->kind==TypeKind::Decimal &&
        inferred_absolute.fields[0].type.public_type->scale==3,"nominal scalar result narrowed actual Decimal");
    BoundExpression explicit_cast{ExpressionKind::Cast,{},false};explicit_cast.children={std::make_shared<const BoundExpression>(absolute)};
    require(analyze_native_query(scalar(observe(1,std::make_shared<const BoundExpression>(explicit_cast))),{}).fields[0].type.kernel_type=="BIGINT",
        "explicit CAST was removed with nominal hints");
    const auto numeric_null=analyze_native_query(scalar(observe(1,numeric(""))),{});
    require(numeric_null.expressions.size()==1,"NULL numeric metadata was not observed");
    const auto whole=analyze_native_query(scalar(observe(1,numeric("12345678901234567890123456789012345678"))),{});
    require(whole.fields[0].type.public_type && *whole.fields[0].type.public_type==DataType{TypeKind::Decimal,38,0},
        "whole NUMERIC literal was rebound as opaque HUGEINT");
    const auto decimal=analyze_native_query(scalar(observe(1,numeric("12345678901234567890123456789012345.125"))),{});
    require(decimal.fields[0].type.kernel_type=="DECIMAL(38,3)" && decimal.fields[0].type.public_type && *decimal.fields[0].type.public_type==DataType{TypeKind::Decimal,38,3},"exact numeric literal was narrowed to nominal metadata");

    auto values=scalar(integer_expression(1));auto &block=values.query.native_blocks[0];
    NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="s1";input.schema={{1,"n",{TypeKind::Decimal,38,0},true}};
    input.infer_numeric_columns={0};input.rows={{observe(1,numeric("1.25"))},{observe(2,numeric("2.500"))},{observe(5,numeric(""))}};
    block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.projections={{"value",observe(3,bind_column(1,"s1",input.schema,"n"))}};block.output_schema={{1,"value",{TypeKind::Decimal,38,0},true}};values.query.relational->output_schema=block.output_schema;
    const auto common=analyze_native_query(values,{});
    require(common.fields[0].type.kernel_type=="DECIMAL(4,3)" && common.expressions.size()==4,"VALUES Binder did not choose common fractional type");
    auto derived=values;NativeQueryBlock consumer;consumer.inputs={{0,1,"s1",block.output_schema}};
    consumer.joins={{1,0,0,NativeJoinKind::Inner,{}}};consumer.join_root=1;
    BoundExpression addition{ExpressionKind::Add,{TypeKind::Decimal,38,0},true};
    addition.children={bind_column(1,"s1",block.output_schema,"value"),numeric("0.125")};
    consumer.projections={{"derived",observe(4,std::make_shared<const BoundExpression>(addition))}};
    consumer.output_schema={{1,"derived",{TypeKind::Decimal,38,0},true}};
    derived.query.native_blocks.push_back(consumer);derived.query.native_root=2;derived.query.relational->output_schema=consumer.output_schema;
    const auto computed=analyze_native_query(derived,{});
    require(computed.fields[0].type.public_type && computed.fields[0].type.public_type->kind==TypeKind::Decimal &&
        computed.fields[0].type.public_type->scale==3,"derived VALUES arithmetic was narrowed by placeholder schema");

    auto source=scalar(integer_expression(1));const Schema schema{{1,"k",{},true}};
    source.query.relational->relations={{1,"missing-source","s1",TableDefinition({},schema)}};
    auto &group=source.query.native_blocks[0];group.inputs={{1,0,"s1",schema}};group.joins={{1,0,0,NativeJoinKind::Inner,{}}};group.join_root=1;
    const auto key=observe(1,bind_column(1,"s1",schema,"k"));group.aggregation=true;group.groups={key};group.projections={{"value",key}};group.output_schema={{1,"value",{},true}};
    source.query.relational->output_schema=group.output_schema;
    const TableCatalog fixed{{"missing-source",TableDefinition({"/this/path/intentionally/does/not/exist.parquet"},schema)}};
    require(analyze_native_query(source,fixed).expressions.size()==1,"GROUP expression structural identity was not observed");
    group.groups.clear();group.aggregates={{"sum",{}, {bind_column(1,"s1",schema,"k")},false,{}}};
    BoundExpression aggregate{ExpressionKind::Scalar,{},true};aggregate.name="__cspark_native_aggregate";aggregate.integer=1;
    const auto sum=std::make_shared<const BoundExpression>(aggregate);group.projections={{"value",observe(2,sum)}};
    const auto opaque=analyze_native_query(source,fixed);
    require(opaque.fields[0].type.kernel_type=="HUGEINT" && !opaque.fields[0].type.public_type,"opaque HUGEINT was silently mapped to a public type");
    group.projections.push_back({"other",observe(2,sum)});group.output_schema.push_back({2,"other",{},true});source.query.relational->output_schema=group.output_schema;
    require(analyze_native_query(source,fixed).expressions.size()==1,"duplicate aggregates lost observer identities");
    auto average=source;auto &average_block=average.query.native_blocks[0];
    average_block.projections.resize(1);average_block.output_schema.resize(1);average.query.relational->output_schema=average_block.output_schema;
    average_block.aggregates[0].function="avg";average_block.aggregates[0].type={};
    require(analyze_native_query(average,fixed).fields[0].type.kernel_type=="DOUBLE","aggregate descriptor nominal type replaced native AVG result");
    auto window=source;auto &window_block=window.query.native_blocks[0];window_block.aggregation=false;window_block.aggregates.clear();
    NativeQueryWindow average_window;average_window.function="avg";average_window.type={TypeKind::Decimal,38,0};
    average_window.arguments={bind_column(1,"s1",schema,"k")};window_block.windows={average_window};
    BoundExpression window_reference{ExpressionKind::Scalar,average_window.type,true};window_reference.name="__cspark_native_window";window_reference.integer=1;
    window_block.projections={{"average",observe(7,std::make_shared<const BoundExpression>(window_reference))}};
    window_block.output_schema={{1,"average",average_window.type,true}};window.query.relational->output_schema=window_block.output_schema;
    require(analyze_native_query(window,fixed).fields[0].type.kernel_type=="DOUBLE","window descriptor nominal type replaced native AVG result");
    auto missing=source;auto &unused=missing.query.native_blocks[0];unused.projections={{"value",integer_expression(1)}};
    unused.output_schema={{1,"value",{},false}};missing.query.relational->output_schema=unused.output_schema;
    unused.aggregates[0].arguments={observe(99,bind_column(1,"s1",schema,"k"))};
    fails([&]{(void)analyze_native_query(missing,fixed);},"missing observed type id=99");
    auto distinct=scalar(integer_expression(7));distinct.query.native_query_version=19;
    distinct.query.native_blocks[0].distinct_on={integer_expression(2)};
    const auto distinct_wire=encode_native_analysis(distinct);
    require(decode_native_analysis(distinct_wire).query.native_blocks[0].distinct_on.size()==1,"DISTINCT ON codec lost key");
    require(analyze_native_query(distinct,{}).fields[0].type.kernel_type=="BIGINT","DISTINCT ON constant was treated as output ordinal");
    auto old_distinct=distinct;old_distinct.query.native_query_version=18;
    fails([&]{(void)encode_native_analysis(old_distinct);},"DISTINCT ON");
    auto future=distinct;future.query.native_query_version=20;
    fails([&]{(void)encode_native_analysis(future);},"analysis-only");
    auto invalid=basic;invalid.query.native_analysis_only=false;
    fails([&]{(void)analyze_native_query(invalid,{});},"analysis");
    fails([&]{(void)compile_native_query(basic.query,{},2);},"analysis template cannot execute");
    auto conflict=scalar(observe(1,integer_expression(7)));conflict.query.native_blocks[0].projections.push_back({"second",observe(1,numeric("1.25"))});
    conflict.query.native_blocks[0].output_schema.push_back({2,"second",{TypeKind::Decimal,38,0},true});conflict.query.relational->output_schema=conflict.query.native_blocks[0].output_schema;
    fails([&]{(void)analyze_native_query(conflict,{});},"semantic mismatch");
}
}
int main() {try {contracts();std::cout<<"PASS native Binder analysis, observer identity and opaque types\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
