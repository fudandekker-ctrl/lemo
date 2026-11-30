#include "lemo/duckdb/builtin_identity.hpp"
#include "../../../../tests/expression_builders.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/runtime.hpp"
#include <duckdb/main/connection_manager.hpp>
#include <duckdb/main/valid_checker.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <duckdb/main/client_context.hpp>
#include <future>
#include <exception>
#include <chrono>
#include <cstdlib>
#include "lemo/native_planning/query.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb.hpp>
#include <cmath>
#include <algorithm>
#include <functional>
#include <iostream>
#include <stdexcept>

namespace {
namespace d = duckdb;
using namespace lemo;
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
    NativeAnalysisRequest request;auto &query=request.query;query.native_analysis_only=true;query.native_root=1;
    query.relational=LogicalPlan{};NativeQueryBlock block;block.output_schema={{1,"value",value->type,value->nullable}};block.projections={{"value",value}};
    query.native_blocks={block};return request;
}
void floor_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,type,true};call.name="floor";call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(48,std::make_shared<const BoundExpression>(call))))),{});
        const auto expected=type.kind==TypeKind::Double?"DOUBLE":"DECIMAL(9,0)";
        require(result.fields.size()==1 && result.fields[0].type.kernel_type==expected && result.expressions.size()==1 &&
            result.expressions[0].id==48 && result.expressions[0].kernel_type==expected,"FLOOR metadata preserves actual native floating or scale-zero Decimal result");
    }
}
void expression_slice_analysis() {
    for(bool null:{false,true}) {
        auto request=scalar(integer_expression(7));auto &query=request.query;
        auto &block=query.native_blocks[0];block.has_slice=true;
        block.limit_expression=observe(61,null?null_expression({TypeKind::BigInt}):arithmetic_expression(ExpressionKind::Add,integer_expression(2),integer_expression(3)));
        block.offset_expression=null_expression({TypeKind::BigInt});
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="BIGINT" && result.expressions.size()==1 &&
            result.expressions[0].id==61 && result.expressions[0].kernel_type=="BIGINT","v25 analysis retains count observers and public output separately");
    }
    auto request=scalar(integer_expression(7));auto &query=request.query;
    auto root=query.native_blocks[0];root.has_slice=true;root.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};
    BoundExpression marker{ExpressionKind::Scalar,{TypeKind::BigInt},true};marker.name="__cspark_native_subquery";marker.integer=1;
    root.limit_expression=std::make_shared<const BoundExpression>(marker);
    NativeQueryBlock rhs;rhs.parent=2;rhs.projections={{"n",integer_expression(3)}};rhs.output_schema={{1,"n",{TypeKind::BigInt},false}};
    query.native_blocks={rhs,root};query.native_root=2;
    require(analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{}).fields[0].type.kernel_type=="BIGINT",
        "native Binder accepts an independent scalar count without exposing a hidden result column");
    query.native_blocks[1].limit_expression=integer_expression(-1);
    fails([&]{(void)analyze_native_query(request,{});},"cannot be negative");
}
void row_project_set_analysis() {
    for(auto phase:{NativeQueryProjectSetPhase::BeforeGroup,NativeQueryProjectSetPhase::BeforeWindow,NativeQueryProjectSetPhase::AfterWindow,NativeQueryProjectSetPhase::AfterOrder})
        for(auto type:{DataType{TypeKind::Integer},DataType{TypeKind::BigInt}}) {
            auto query=test::row_project_set_query_fixture(phase,type);query.native_analysis_only=true;
            const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
            require(result.fields.size()==1 && result.fields[0].type.kernel_type==(type.kind==TypeKind::Integer?"INTEGER":"BIGINT"),
                "row ProjectSet binds hidden argument columns at their actual TABLE input without empty-scope evaluation");
            // The source key is used only as a generator argument, never a public projection.
            query.native_blocks[0].aggregation=true;
            query.native_blocks[0].groups={phase==NativeQueryProjectSetPhase::BeforeGroup?query.native_blocks[0].projections[0].expression:test::query_column(query,1,"k")};
            require(analyze_native_query({query},{}).fields.size()==1,"row arguments retain their own stage without carrying pre-group columns through aggregation");
        }
}
void parallel_ordinal_input_analysis() {
    for(bool left:{false,true})for(bool lateral:{false,true}) {
        auto query=test::parallel_ordinal_input_query_fixture(left,lateral);query.native_analysis_only=true;
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==5 && result.fields[1].type.kernel_type=="INTEGER" && result.fields[2].type.kernel_type=="BIGINT" && result.fields.back().type.kernel_type=="BIGINT","parallel ordinal input binds each value and one combined BIGINT position");
    }
}
void scalar_project_set_analysis() {
    for(const auto name:{"abs","mod","length","ascii","nested","case","cast","text_cast"}){
        auto query=test::scalar_project_set_query_fixture(name);const auto type=query.native_blocks[0].project_set->generator.type;query.native_analysis_only=true;
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type==(type.kind==TypeKind::Integer?"INTEGER":"BIGINT"),"generator reuses ordinary scalar types and explicit conversions");
    }
}
void arithmetic_project_set_analysis() {
    for(auto kind:{ExpressionKind::Add,ExpressionKind::Subtract,ExpressionKind::Multiply})
        for(auto type:{DataType{TypeKind::Integer},DataType{TypeKind::BigInt}}){
            auto query=test::arithmetic_project_set_query_fixture(kind,NativeQueryProjectSetPhase::AfterWindow,type);query.native_analysis_only=true;
            require(analyze_native_query({query},{}).fields[0].type.kernel_type==(type.kind==TypeKind::Integer?"INTEGER":"BIGINT"),"integer control arithmetic keeps the generator result domain");
        }
}
void layered_project_set_analysis() {
    for(bool parallel:{false,true})for(auto type:{DataType{TypeKind::Integer},DataType{TypeKind::BigInt}}){
        auto query=test::layered_project_set_query_fixture(parallel,type);query.native_analysis_only=true;
        auto executable=query;executable.native_analysis_only=false;
        fails([&]{(void)compile_native_query(executable,{},1);},"analysis-only");
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==size_t(parallel?2:1) && result.fields[0].type.kernel_type==(type.kind==TypeKind::Integer?"INTEGER":"BIGINT"),"layered TABLE analysis lost its per-stage output type");
    }
    auto mixed=test::layered_project_set_query_fixture(false,{TypeKind::Integer});
    auto &later=mixed.native_blocks[0].additional_project_sets[0].generator;
    later.type={TypeKind::BigInt};later.start=integer_expression(1);later.step=integer_expression(1);later.end=cast_expression(later.end,{TypeKind::BigInt});
    auto output=std::make_shared<BoundExpression>(*mixed.native_blocks[0].projections[0].expression);output->type={TypeKind::BigInt};
    mixed.native_blocks[0].projections[0].expression=output;mixed.native_blocks[0].output_schema[0].type={TypeKind::BigInt};mixed.native_analysis_only=true;
    require(analyze_native_query({mixed},{}).fields[0].type.kernel_type=="BIGINT","later layer uses an explicit widening of the earlier INTEGER value");

}
void parallel_project_set_analysis() {
    for(auto phase:{NativeQueryProjectSetPhase::BeforeGroup,NativeQueryProjectSetPhase::BeforeWindow,NativeQueryProjectSetPhase::AfterWindow,NativeQueryProjectSetPhase::AfterOrder}) {
        auto query=test::parallel_project_set_query_fixture(phase);query.native_analysis_only=true;
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==3 && result.fields[0].type.kernel_type=="INTEGER" && result.fields[1].type.kernel_type=="BIGINT" && result.fields[2].type.kernel_type=="BIGINT","parallel ProjectSet preserves each slot type in all four phases");
    }
}
void ordinal_lateral_analysis() {
    for(unsigned depth:{1u,2u,3u})for(bool parallel:{false,true})for(bool left:{false,true}) {
        auto query=test::ancestor_ordinal_query_fixture(parallel,left,{TypeKind::BigInt},depth);query.native_analysis_only=true;
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==(parallel?5u:3u) && result.fields.back().type.kernel_type=="BIGINT",
            "ancestor ordinal function arguments bind through their original lexical parent");
    }
    for(bool left:{false,true})for(auto type:{DataType{TypeKind::Integer},DataType{TypeKind::BigInt}}) {
        auto query=test::ordinal_lateral_query_fixture(left,type);query.native_analysis_only=true;
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==3 && result.fields[1].type.kernel_type==(type.kind==TypeKind::Integer?"INTEGER":"BIGINT") && result.fields[2].type.kernel_type=="BIGINT",
            "ordinal LATERAL binds value and BIGINT ordinal in the actual left domain");
    }
}
void sample_analysis() {
    auto query=test::sample_query_fixture(null_expression({TypeKind::Double}),null_expression({TypeKind::BigInt}));
    query.native_analysis_only=true;
    const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
    require(result.fields.size()==1 && result.fields[0].type.kernel_type=="BIGINT",
        "Describe keeps row schema without evaluating parameter NULL placeholders or drawing a seed");
}
void recursive_cte_analysis() {
    for(bool distinct:{false,true})for(bool repeated:{false,true}) {
        auto query=test::recursive_query_fixture(distinct,repeated);query.native_analysis_only=true;
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        require(result.fields.size()==size_t(repeated?2:1),"recursive Binder preserves external occurrence width");
        for(const auto &field:result.fields)require(field.type.kernel_type=="BIGINT","recursive native working-table type follows the actual anchor");
    }
    auto narrow=test::recursive_integer_division_fixture();narrow.native_analysis_only=true;
    require(analyze_native_query(decode_native_analysis(encode_native_analysis({narrow})),{}).fields[0].type.kernel_type=="INTEGER",
        "native recursive Binder casts a DOUBLE term back to the INTEGER anchor rather than widening the loop");
    auto query=test::recursive_query_fixture();query.native_analysis_only=true;
    auto &blocks=query.native_blocks;blocks[0].projections[0].expression=arithmetic_expression(ExpressionKind::Divide,integer_expression(3),integer_expression(2));
    blocks[0].output_schema[0].type={TypeKind::Double};blocks[1].output_schema[0].type={TypeKind::Double};blocks[3].output_schema[0].type={TypeKind::Double};
    // The loop/ref declarations remain provisional BIGINT hints. The actual
    // anchor/work table is DOUBLE, with an explicit public DOUBLE boundary.
    const auto value=bind_column(1,"work",blocks[1].inputs[0].schema,"n");
    blocks[1].projections[0].expression=arithmetic_expression(ExpressionKind::Add,cast_expression(value,{TypeKind::Double}),cast_expression(integer_expression(1),{TypeKind::Double}));
    blocks[1].filter=comparison_expression("<",cast_expression(value,{TypeKind::Double}),cast_expression(integer_expression(3),{TypeKind::Double}));
    blocks[3].projections[0].expression=cast_expression(bind_column(1,"a",blocks[3].inputs[0].schema,"n"),{TypeKind::Double});
    require(analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{}).fields[0].type.kernel_type=="DOUBLE",
        "RecursiveCTENode binds native division before registering its work table");
}
void ceil_analysis() {
    for(const auto *alias:{"ceil","ceiling"})for(const auto type:std::vector<DataType>{{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,type,true};call.name=alias;call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(49,std::make_shared<const BoundExpression>(call))))),{});
        const auto expected=type.kind==TypeKind::Double?"DOUBLE":"DECIMAL(9,0)";
        require(result.fields.size()==1 && result.fields[0].type.kernel_type==expected && result.expressions.size()==1 &&
            result.expressions[0].id==49 && result.expressions[0].kernel_type==expected,"CEIL/CEILING metadata preserves actual native floating or scale-zero Decimal result");
    }
}
void round_control_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double}}) {
        auto query=test::scan_query_fixture("round_control_analysis",TableDefinition({},{{1,"v",type,true},{2,"p",{TypeKind::Integer},true}}));
        query.native_analysis_only=true;
        BoundExpression call{ExpressionKind::Scalar,type,true};call.name="round";call.children={test::query_column(query,1,"v"),test::query_column(query,1,"p")};
        test::query_outputs(query,{{"v",observe(55,std::make_shared<const BoundExpression>(call))}});
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({query})),{});
        const auto expected=type.kind==TypeKind::Integer?"INTEGER":type.kind==TypeKind::Float?"FLOAT":"DOUBLE";
        require(result.fields.size()==1 && result.fields[0].type.kernel_type==expected && result.expressions.size()==1 &&
            result.expressions[0].id==55 && result.expressions[0].kernel_type==expected,"dynamic primitive ROUND precision has a stable native result type");
    }
}
void round_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression precision{ExpressionKind::Integer,{TypeKind::Integer},false};precision.integer=1;
        BoundExpression call{ExpressionKind::Scalar,type,true};call.name="round";call.children={null_expression(type),std::make_shared<const BoundExpression>(precision)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(54,std::make_shared<const BoundExpression>(call))))),{});
        const auto expected=type.kind==TypeKind::Decimal?"DECIMAL(9,1)":type.kind==TypeKind::Integer?"INTEGER":type.kind==TypeKind::Float?"FLOAT":"DOUBLE";
        require(result.fields.size()==1 && result.fields[0].type.kernel_type==expected && result.expressions.size()==1 &&
            result.expressions[0].id==54 && result.expressions[0].kernel_type==expected,"ROUND analysis preserves native result type and precision-dependent Decimal scale");
    }
}
void power_analysis() {
    for(const auto *alias:{"power","pow"})for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name=alias;call.children={null_expression(type),integer_expression(3)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(59,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==59 && result.expressions[0].kernel_type=="DOUBLE","POWER/POW analysis retains native DOUBLE for original numeric inputs");
    }
}
void logarithm_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name="log";call.children={null_expression(type),integer_expression(64)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(58,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==58 && result.expressions[0].kernel_type=="DOUBLE","binary LOG analysis observes native DOUBLE independently of operand types");
    }
}
void log10_analysis() {
    for(const auto *alias:{"log","log10"})for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name=alias;call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(57,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==57 && result.expressions[0].kernel_type=="DOUBLE","unary LOG/LOG10 analysis preserves native DOUBLE for numeric inputs");
    }
}
void ln_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name="ln";call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(56,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==56 && result.expressions[0].kernel_type=="DOUBLE","LN analysis preserves native DOUBLE for numeric inputs");
    }
}
void exp_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name="exp";call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(53,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==53 && result.expressions[0].kernel_type=="DOUBLE","EXP analysis preserves native DOUBLE for numeric inputs");
    }
}
void cbrt_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name="cbrt";call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(52,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==52 && result.expressions[0].kernel_type=="DOUBLE","CBRT analysis preserves native DOUBLE for numeric inputs");
    }
}
void sqrt_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Integer},{TypeKind::Float},{TypeKind::Double},{TypeKind::Decimal,9,2}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Double},true};call.name="sqrt";call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(51,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="DOUBLE" && result.expressions.size()==1 &&
            result.expressions[0].id==51 && result.expressions[0].kernel_type=="DOUBLE","SQRT analysis preserves actual native DOUBLE for numeric inputs");
    }
}
void sign_analysis() {
    for(const auto type:std::vector<DataType>{{TypeKind::Double},{TypeKind::Decimal,9,2},{TypeKind::BigInt}}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::TinyInt},true};call.name="sign";call.children={null_expression(type)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(50,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="TINYINT" && result.expressions.size()==1 &&
            result.expressions[0].id==50 && result.expressions[0].kernel_type=="TINYINT","SIGN metadata preserves native TINYINT");
    }
}
void chr_analysis() {
    for(bool null:{false,true}) {
        BoundExpression number{ExpressionKind::Integer,{TypeKind::Integer},false};number.integer=128512;
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Varchar},true};call.name="chr";
        call.children={null?null_expression({TypeKind::Integer}):std::make_shared<const BoundExpression>(number)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(47,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="VARCHAR" && result.expressions.size()==1 &&
            result.expressions[0].id==47 && result.expressions[0].kernel_type=="VARCHAR","CHR metadata preserves native VARCHAR for Unicode and NULL");
    }
}
void ascii_analysis() {
    for(bool null:{false,true}) {
        BoundExpression text{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};text.name="🦆";
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Integer},true};call.name="ascii";
        call.children={null?null_expression({TypeKind::Varchar}):std::make_shared<const BoundExpression>(text)};
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(scalar(observe(46,std::make_shared<const BoundExpression>(call))))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="INTEGER" && result.expressions.size()==1 &&
            result.expressions[0].id==46 && result.expressions[0].kernel_type=="INTEGER","ASCII native metadata retains its public INTEGER signature");
    }
}
void least_analysis() {
    for(bool singleton:{false,true}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::BigInt},true};call.name="least";
        call.children={integer_expression(7)};if(!singleton)call.children.push_back(null_expression({TypeKind::BigInt}));
        const auto request=scalar(observe(45,std::make_shared<const BoundExpression>(call)));
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="BIGINT" && result.expressions.size()==1 &&
            result.expressions[0].id==45 && result.expressions[0].kernel_type=="BIGINT","LEAST native analysis must preserve BIGINT for singleton and nullable n-ary calls");
    }
}
void greatest_analysis() {
    for(bool singleton:{false,true}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::BigInt},true};call.name="greatest";
        call.children={integer_expression(7)};if(!singleton)call.children.push_back(null_expression({TypeKind::BigInt}));
        const auto request=scalar(observe(45,std::make_shared<const BoundExpression>(call)));
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="BIGINT" && result.expressions.size()==1 &&
            result.expressions[0].id==45 && result.expressions[0].kernel_type=="BIGINT","GREATEST native analysis must preserve BIGINT for singleton and nullable n-ary calls");
    }
}
void nullif_analysis() {
    for(bool null_left:{false,true}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Integer},true};call.name="null_if";
        call.children={null_left?null_expression({TypeKind::Integer}):cast_expression(integer_expression(7),{TypeKind::Integer}),
            cast_expression(integer_expression(8),{TypeKind::Double})};
        const auto request=scalar(observe(44,std::make_shared<const BoundExpression>(call)));
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="INTEGER" && result.expressions.size()==1 &&
            result.expressions[0].id==44 && result.expressions[0].kernel_type=="INTEGER","NULLIF result metadata must keep original left INTEGER despite DOUBLE comparison domain");
    }
}
void substring_analysis() {
    BoundExpression text{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};text.name="twoñ🦆end";
    for(bool omitted:{false,true})for(bool null_count:{false,true}) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Varchar},null_count};call.name="substring";
        call.children={std::make_shared<const BoundExpression>(text),null_count?null_expression({TypeKind::BigInt}):integer_expression(-4)};
        if(!omitted)call.children.push_back(integer_expression(-2));
        const auto request=scalar(observe(43,std::make_shared<const BoundExpression>(call)));
        const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="VARCHAR" && result.expressions.size()==1 &&
            result.expressions[0].id==43 && result.expressions[0].kernel_type=="VARCHAR","SUBSTRING metadata must retain native VARCHAR result with two/three/NULL counts");
    }
}
void like_analysis() {
    const auto text=[](const char *value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    for(const auto *name:{"like","not_like"})for(unsigned mode=0;mode<4;++mode) {
        BoundExpression call{ExpressionKind::Scalar,{TypeKind::Boolean},true};call.name=name;call.children={text("abc"),text("%")};
        if(mode)call.children.push_back(mode==1?text("!"):mode==2?text(""):null_expression({TypeKind::Varchar}));
        const auto result=analyze_native_query(scalar(observe(43,std::make_shared<const BoundExpression>(call))),{});
        require(result.fields.size()==1 && result.fields[0].type.kernel_type=="BOOLEAN" && result.expressions.size()==1 &&
            result.expressions[0].kernel_type=="BOOLEAN","LIKE metadata must retain BOOLEAN for default, fixed, empty and NULL ESCAPE");
    }
}
void concat_analysis() {
    const auto text=[](const char *value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(literal);
    };
    for(bool operation:{false,true})for(bool binary:{false,true}) {
        BoundExpression call{ExpressionKind::Scalar,{binary && operation?TypeKind::Blob:TypeKind::Varchar},true};
        call.name=operation?"concat_operator":"concat";
        call.children=binary?std::vector<Expression>{cast_expression(text("a"),{TypeKind::Blob}),null_expression({TypeKind::Blob})}:
            std::vector<Expression>{text("a"),null_expression({TypeKind::Varchar})};
        const auto result=analyze_native_query(scalar(observe(42,std::make_shared<const BoundExpression>(call))),{});
        const auto expected=binary && operation?"BLOB":"VARCHAR";
        require(result.fields.size()==1 && result.fields[0].type.kernel_type==expected && result.expressions.size()==1 &&
            result.expressions[0].kernel_type==expected,"concat function/operator Binder domains differ from standard LP provider");
    }
}
void text_length_analysis() {
    const auto text=[](const std::string &value) -> Expression {
        BoundExpression literal{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};literal.name=value;
        return std::make_shared<const BoundExpression>(std::move(literal));
    };
    for(const auto *name:{"length","char_length","octet_length","bit_length"}) {
        std::vector<Expression> values{text("a花花c"),null_expression({TypeKind::Varchar})};
        if(std::string(name)!="char_length") {
            values.push_back(cast_expression(text("a\\x00\\xFF"),{TypeKind::Blob}));
            values.push_back(null_expression({TypeKind::Blob}));
        }
        for(const auto &value:values) {
            BoundExpression call{ExpressionKind::Scalar,{TypeKind::Integer},value->nullable};call.name=name;call.children={value};
            const auto request=scalar(observe(41,std::make_shared<const BoundExpression>(std::move(call))));
            const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(request)),{});
            require(result.fields.size()==1 && result.fields[0].type.kernel_type=="INTEGER" &&
                result.expressions.size()==1 && result.expressions[0].id==41 && result.expressions[0].kernel_type=="INTEGER",
                "text length aliases must retain their INTEGER public/observed analysis signature for VARCHAR and admitted BLOB");
        }
    }
}
void lateral_analysis() {
    for(bool left:{false,true}) {
        auto query=test::lateral_query_fixture(left);query.native_analysis_only=true;
        const auto table=query.relational->relations[0];
        const auto result=analyze_native_query({query},{{table.table,table.definition}});
        require(result.fields.size()==2 && result.fields[0].type.kernel_type=="BIGINT" &&
            result.fields[1].type.kernel_type=="BIGINT","v24 lateral Binder analysis lost actual output types");
        auto values=test::lateral_values_query_fixture(left);values.native_analysis_only=true;
        const auto rows=analyze_native_query(decode_native_analysis(encode_native_analysis({values})),{{table.table,table.definition}});
        require(rows.fields.size()==2 && rows.fields[1].type.kernel_type=="BIGINT",
            "lateral VALUES analysis must bind row references inside the original full lexical graph");
    }
}
void zero_column_analysis() {
    auto request=scalar(integer_expression(1));
    request.query.native_blocks[0].projections.clear();request.query.native_blocks[0].output_schema.clear();
    const auto result=analyze_native_query(request,{});
    require(result.fields.empty() && result.expressions.empty(),"analysis row token leaked into zero-column result");
    require(decode_native_analysis_result(encode_native_analysis_result(result)).fields.empty(),"empty analysis result roundtrip");
    auto derived=request;derived.query.native_root=2;derived.query.native_blocks.emplace_back();
    NativeQueryInput input;input.query=1;input.alias="empty_projection";
    derived.query.native_blocks[1].inputs={input};derived.query.native_blocks[1].joins={{1,0,0,NativeJoinKind::Inner,{}}};derived.query.native_blocks[1].join_root=1;
    require(analyze_native_query(derived,{}).fields.empty(),"derived analysis token leaked into public fields");
    auto set=request;set.query.native_root=3;set.query.native_blocks.resize(3);
    set.query.native_blocks[2].kind=NativeQueryKind::UnionAll;set.query.native_blocks[2].left=1;set.query.native_blocks[2].right=2;
    require(analyze_native_query(set,{}).fields.empty(),"set analysis token leaked into public fields");
}
void shared_runtime_contracts() {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto &database=runtime->database();
    require(builtin_identities_ready(),"service owner did not capture fixed builtin identities");
    const auto *series_identity=&fixed_integer_series_identity();
    auto &connections=d::ConnectionManager::Get(*database.instance);
    NativePlanningOptions options;options.runtime=runtime;
    auto constant=scalar(integer_expression(7)).query;constant.native_analysis_only=false;
    NativeQueryInput seed;seed.kind=NativeQueryInputKind::Values;seed.alias="s1";
    seed.schema={{1,"n",{},false}};seed.rows={{integer_expression(7)}};
    constant.native_blocks[0].inputs={seed};
    constant.native_blocks[0].joins={{1,0,0,NativeJoinKind::Inner,{}}};constant.native_blocks[0].join_root=1;
    // The resulting adaptive plan can retain compilation sessions after the
    // service's immediate owner is released.
    auto compiled=compile_native_query(constant,{},2,options);
    std::weak_ptr<NativePlanningRuntime> retained=runtime;
    options.runtime.reset();runtime.reset();
    require(!retained.expired(),"compiled native session lost shared engine owner");
    runtime=retained.lock();
    auto incompatible=NativeOptimizerOptions{};incompatible.rules[NativeOptimizerRule::TopN]=false;
    fails([&]{runtime->require_options(incompatible);},"differ from shared instance");
    runtime->require_options({});
    NativePlanningRuntime differently_configured(incompatible);
    require(&fixed_integer_series_identity()==series_identity,"independent service replaced fixed builtin identity snapshot");
    require(differently_configured.database().instance->config.IsOptimizerDisabled(d::OptimizerType::TOP_N) &&
        !database.instance->config.IsOptimizerDisabled(d::OptimizerType::TOP_N),
        "service optimizer configurations leaked across engines");
    std::vector<std::future<void>> work;
    std::promise<void> release;auto ready=release.get_future().share();
    for(unsigned worker=0;worker<6;++worker)work.push_back(std::async(std::launch::async,[&,worker,ready] {
        ready.wait();
        for(unsigned round=0;round<6;++round) {
            if (worker==0 && round==0) {
                NativePlanningOptions shared;shared.runtime=runtime;
                (void)compile_native_query(constant,{},2,shared);
            }
            const bool fractional=worker%2;
            const auto expression=fractional?numeric("1.25"):integer_expression(7);
            auto request=scalar(observe(1,expression));
            const Schema schema{{1,"k",fractional?DataType{TypeKind::Double}:DataType{TypeKind::BigInt},true}};
            request.query.relational->relations={{1,"shared-source","s1",TableDefinition({},schema)}};
            auto &block=request.query.native_blocks[0];block.inputs={{1,0,"s1",schema}};
            block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
            block.projections={{"value",observe(1,bind_column(1,"s1",schema,"k"))}};
            block.output_schema={{1,"value",schema[0].type,true}};
            const TableCatalog fixed{{"shared-source",TableDefinition({},schema)}};
            const auto result=analyze_native_query(request,fixed,runtime);
            require(result.expressions.size()==1 && result.expressions[0].id==1 &&
                result.expressions[0].kernel_type==(fractional?"DOUBLE":"BIGINT"),
                "shared engine leaked source or observation types across connections");
        }
    }));
    release.set_value();for(auto &result:work)result.get();
    const auto before=connections.GetConnectionCount();
    // The observation binds before the intentionally invalid second argument:
    // the failed request must not leave its collected type for the next one.
    auto invalid=scalar(observe(1,numeric("1.25")));
    BoundExpression bad{ExpressionKind::Scalar,{},true};bad.name="abs";
    BoundExpression text{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};text.name="not-a-number";
    bad.children={std::make_shared<const BoundExpression>(text)};
    invalid.query.native_blocks[0].projections.push_back({"bad",std::make_shared<const BoundExpression>(bad)});
    invalid.query.native_blocks[0].output_schema.push_back({2,"bad",{},true});
    bool failed=false;try {(void)analyze_native_query(invalid,{},runtime);}catch(const std::exception &){failed=true;}
    require(failed,"invalid analysis unexpectedly succeeded");
    require(connections.GetConnectionCount()==before,"failed analysis leaked a connection");
    require(analyze_native_query(scalar(observe(1,integer_expression(7))),{},runtime).expressions[0].kernel_type=="BIGINT",
        "failed observation contaminated next request");
    {
        d::Connection cancelled(database),other(database);
        cancelled.Interrupt();
        auto result=other.Query("SELECT 42");require(!result->HasError(),"cancel crossed request connection");
    }
    // Fatal engine invalidation must reject reuse without replacing its identity.
    d::ValidChecker::Invalidate(*database.instance,"injected planning instance failure");
    fails([&]{(void)analyze_native_query(scalar(observe(1,integer_expression(7))),{},runtime);},"instance invalidated");
    NativePlanningRuntime unaffected;require(&unaffected.database()!=&database,"independent services shared an instance");
}
void count_tuple_key_contracts() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    const auto compare = [&](const std::string &input, int64_t expected) {
        const auto sql = input + " SELECT count(DISTINCT struct_pack(a:=a,b:=b)) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL),"
            "count(DISTINCT create_sort_key(a,'ASC NULLS FIRST',b,'ASC NULLS FIRST')) FILTER (WHERE a IS NOT NULL AND b IS NOT NULL) FROM t";
        auto result = connection.Query(sql); require(!result->HasError(), result->GetError());
        auto chunk = result->Fetch(); require(chunk && chunk->size() == 1, "tuple key oracle row count");
        require(chunk->GetValue(0,0).GetValue<int64_t>() == expected &&
            chunk->GetValue(1,0).GetValue<int64_t>() == expected, "native tuple key changed equality classes");
    };
    compare("WITH t(a,b) AS (VALUES (-0.0::DOUBLE,1::DOUBLE),(0.0::DOUBLE,1),('NaN'::DOUBLE,1),('NaN'::DOUBLE,1),"
        "('Infinity'::DOUBLE,2),('-Infinity'::DOUBLE,2),(NULL::DOUBLE,1),(1,NULL::DOUBLE),(1,2),(1,3))", 6);
    compare("WITH t(a,b) AS (VALUES (from_hex('00'),from_hex('01')),(from_hex(''),from_hex('0001')),"
        "(from_hex('0001'),from_hex('')),(from_hex('01'),from_hex('00')),(from_hex('00'),from_hex('01')),(NULL::BLOB,from_hex('01')))", 4);
    if (!std::getenv("LEMO_COUNT_KEY_COST_PROBE")) return;
    require(!connection.Query("SET threads=1")->HasError(), "tuple key cost thread setting");
    auto loaded = connection.Query("CREATE TABLE key_cost AS SELECT (i%1000)::DOUBLE a,(i%17)::DOUBLE b FROM range(100000) t(i)");
    require(!loaded->HasError(), loaded->GetError());
    const std::vector<std::string> queries{
        "SELECT count(DISTINCT struct_pack(a:=a,b:=b)) FROM key_cost",
        "SELECT count(DISTINCT create_sort_key(a,'ASC NULLS FIRST',b,'ASC NULLS FIRST')) FROM key_cost"};
    const auto measure = [&](size_t key) {
        const auto start = std::chrono::steady_clock::now();
        auto result = connection.Query(queries[key]); require(!result->HasError(), result->GetError());
        auto chunk = result->Fetch(); require(chunk && chunk->GetValue(0,0).GetValue<int64_t>() == 17000,
            "tuple key cost comparison changed work/results");
        return std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-start).count();
    };
    (void)measure(0); (void)measure(1); // R0; data preparation is outside timing.
    std::vector<double> elapsed[2];
    for (size_t round = 0; round < 3; ++round)
        for (size_t step = 0; step < 2; ++step) {
            const auto key = (round + step) % 2; elapsed[key].push_back(measure(key));
        }
    std::cout << "COUNT_TUPLE_KEY_COST rows=100000 distinct=17000 threads=1 scope=native_query_parse_plan_execute_fetch";
    for (size_t key = 0; key < 2; ++key) {
        std::cout << (key ? " sort_key_ms=" : " struct_ms=");
        for (size_t round = 0; round < elapsed[key].size(); ++round) std::cout << (round ? "," : "") << elapsed[key][round];
    }
    std::cout << std::endl;
}
void ties_contracts() {
    NativeQuery query;query.native_root=1;query.relational=LogicalPlan{};
    const Schema schema{{1,"s",{},true},{2,"v",{},true}};NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="s1";input.schema=schema;
    input.rows={{integer_expression(1),integer_expression(7)},{integer_expression(1),integer_expression(8)},{integer_expression(1),integer_expression(8)},{integer_expression(2),integer_expression(9)},{null_expression(),integer_expression(11)}};
    const auto s=bind_column(1,"s1",schema,"s"),v=bind_column(1,"s1",schema,"v");NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.projections={{"value",v}};block.output_schema={{1,"value",{},true}};block.order={{s,false,false}};block.has_slice=true;block.limit=1;block.with_ties=true;query.native_blocks={block};
    const auto execute=[](const NativeQuery &value){const auto decoded=decode_native_query(encode_native_query(value));const auto plan=compile_native_query(decoded,{},3);require(plan.stages.size()==1 && plan.stages[0].tasks.size()==1,"WITH TIES escaped complete Single domain");d::DuckDB database(nullptr);d::Connection connection(database);auto root=restore_native_task(connection,*plan.stages[0].native_fragment,{});auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));require(!result->HasError(),result->GetError());std::vector<std::string> rows;while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row)rows.push_back(chunk->GetValue(0,row).ToString());require(!result->HasError(),result->GetError());return rows;};
    require(execute(query)==std::vector<std::string>({"7","8","8"}),"WITH TIES lost boundary peers or hidden ORDER key");
    NativePlanningOptions conservative;
    const auto independent=compile_native_query(query,{},3,conservative);
    require(independent.stages.size()==1 && independent.stages[0].tasks.size()==1 &&
        independent.stages[0].native_fragment && independent.stages[0].native_fragment->sources.empty(),
        "source-free ordered domain depends on optional narrow composition");
    auto offset=query;offset.native_blocks[0].order.push_back({v,false,false});offset.native_blocks[0].offset=1;require(execute(offset)==std::vector<std::string>({"8","8"}),"WITH TIES OFFSET selected wrong peer domain");
    auto zero=query;zero.native_blocks[0].limit=0;zero.native_blocks[0].inputs[0].rows={{integer_expression(1),integer_expression(INT64_MIN)}};zero.native_blocks[0].projections[0].expression=scalar_expression("abs",{v});require(execute(zero).empty(),"FETCH0 evaluated its child");
    auto unlimited=query;unlimited.native_blocks[0].limit.reset();require(execute(unlimited).size()==5,"NULL FETCH count did not remain unlimited");
    auto huge=query;huge.native_blocks[0].limit=uint64_t(INT64_MAX);huge.native_blocks[0].offset=uint64_t(INT64_MAX);require(execute(huge).empty(),"WITH TIES endpoint overflowed");
    auto late=query;late.native_blocks[0].inputs[0].rows={{integer_expression(1),integer_expression(1)},{integer_expression(2),integer_expression(INT64_MIN)}};late.native_blocks[0].projections[0].expression=scalar_expression("abs",{v});require(execute(late)==std::vector<std::string>({"1"}),"WITH TIES evaluated an unselected projection");
    auto distinct=query;distinct.native_blocks[0].distinct=true;distinct.native_blocks[0].order={{v,false,false}};distinct.native_blocks[0].limit=2;require(execute(distinct)==std::vector<std::string>({"7","8"}),"DISTINCT ran after FETCH peers");
    auto distinct_on=query;distinct_on.native_blocks[0].distinct_on={s};distinct_on.native_blocks[0].order.push_back({v,false,false});distinct_on.native_blocks[0].limit=2;require(execute(distinct_on)==std::vector<std::string>({"7","9"}),"DISTINCT ON did not select before FETCH peers");
    auto set=query;auto branch=set.native_blocks[0];branch.with_ties=false;branch.has_slice=false;branch.limit.reset();branch.order.clear();NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=1;combined.right=2;combined.output_schema=branch.output_schema;combined.order={{bind_column(1,"set",combined.output_schema,"value"),false,false}};combined.with_ties=true;combined.has_slice=true;combined.limit=1;set.native_blocks={branch,branch,combined};set.native_root=3;require(execute(set)==std::vector<std::string>({"7","7"}),"set-scope FETCH did not retain peers");
    auto described=query;described.native_analysis_only=true;described.native_blocks[0].projections[0].expression=observe(701,v);const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis({described})),{});require(result.expressions.size()==1 && result.expressions[0].id==701,"WITH TIES lost Analyzer observations");
    auto no_order=query;no_order.native_blocks[0].order.clear();fails([&]{(void)encode_native_query(no_order);},"WITH TIES");
}
void contracts() {
    // Preserve the explicit no-op CAST node: cast_expression deliberately
    // simplifies equal-type casts before an analysis request is constructed.
    BoundExpression no_op{ExpressionKind::Cast,{},false};no_op.children={observe(2,integer_expression(7))};
    const auto basic=scalar(observe(1,std::make_shared<const BoundExpression>(no_op)));
    const auto result=analyze_native_query(decode_native_analysis(encode_native_analysis(basic)),{});
    require(result.fields.size()==1 && result.fields[0].name=="value" && result.expressions.size()==2,"no-op cast lost observer or output name");
    const DataType wide_decimal{TypeKind::Decimal,38,0};
    BoundExpression sum_ref{ExpressionKind::Scalar,wide_decimal,true};
    sum_ref.name="__cspark_native_aggregate";sum_ref.integer=1;
    auto public_sum=scalar(observe(3,std::make_shared<const BoundExpression>(sum_ref)));
    auto &sum_block=public_sum.query.native_blocks.front();
    sum_block.aggregation=true;
    sum_block.aggregates={{"sum",wide_decimal,{integer_expression(7)}}};
    BoundExpression is_null{ExpressionKind::IsNull,{TypeKind::Boolean},false};
    is_null.children={observe(3,std::make_shared<const BoundExpression>(sum_ref))};
    sum_block.projections.push_back({"empty",std::make_shared<const BoundExpression>(is_null)});
    sum_block.output_schema.push_back({2,"empty",{TypeKind::Boolean},false});
    const auto sum_description=analyze_native_query(public_sum,{});
    require(sum_description.fields[0].type.public_type==std::optional<DataType>(wide_decimal) &&
            sum_description.expressions[0].kernel_type=="HUGEINT",
            "BIGINT SUM public result depends on frontend type repair");
    BoundExpression quotient{ExpressionKind::Divide,{},true};
    quotient.children={integer_expression(3),integer_expression(2)};
    sum_block.aggregates.front().arguments={std::make_shared<const BoundExpression>(quotient)};
    require(analyze_native_query(public_sum,{}).fields[0].type.kernel_type=="DOUBLE",
            "BIGINT nominal division narrowed native DOUBLE SUM");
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
    block.projections={{"value",observe(3,bind_column(1,"s1",input.schema,"n"))}};block.output_schema={{1,"value",{TypeKind::Decimal,38,0},true}};
    const auto common=analyze_native_query(values,{});
    require(common.fields[0].type.kernel_type=="DECIMAL(4,3)" && common.expressions.size()==4,"VALUES Binder did not choose common fractional type");
    auto derived=values;NativeQueryBlock consumer;consumer.inputs={{0,1,"s1",block.output_schema}};
    consumer.joins={{1,0,0,NativeJoinKind::Inner,{}}};consumer.join_root=1;
    BoundExpression addition{ExpressionKind::Add,{TypeKind::Decimal,38,0},true};
    addition.children={bind_column(1,"s1",block.output_schema,"value"),numeric("0.125")};
    consumer.projections={{"derived",observe(4,std::make_shared<const BoundExpression>(addition))}};
    consumer.output_schema={{1,"derived",{TypeKind::Decimal,38,0},true}};
    derived.query.native_blocks.push_back(consumer);derived.query.native_root=2;
    const auto computed=analyze_native_query(derived,{});
    require(computed.fields[0].type.public_type && computed.fields[0].type.public_type->kind==TypeKind::Decimal &&
        computed.fields[0].type.public_type->scale==3,"derived VALUES arithmetic was narrowed by placeholder schema");

    auto source=scalar(integer_expression(1));const Schema schema{{1,"k",{},true}};
    source.query.relational->relations={{1,"missing-source","s1",TableDefinition({},schema)}};
    auto &group=source.query.native_blocks[0];group.inputs={{1,0,"s1",schema}};group.joins={{1,0,0,NativeJoinKind::Inner,{}}};group.join_root=1;
    const auto key=observe(1,bind_column(1,"s1",schema,"k"));group.aggregation=true;group.groups={key};group.projections={{"value",key}};group.output_schema={{1,"value",{},true}};

    const TableCatalog fixed{{"missing-source",TableDefinition({"/this/path/intentionally/does/not/exist.parquet"},schema)}};
    require(analyze_native_query(source,fixed).expressions.size()==1,"GROUP expression structural identity was not observed");
    auto descriptors=fixed;descriptors.at("missing-source").files.clear();
    require(analyze_native_query(source,descriptors).expressions.size()==1,"Schema-only analysis required execution files");
    auto executable=source.query;executable.native_analysis_only=false;
    executable.native_blocks[0].groups={bind_column(1,"s1",schema,"k")};
    executable.native_blocks[0].projections={{"value",bind_column(1,"s1",schema,"k")}};
    fails([&]{(void)compile_native_query(executable,descriptors,1);},"unsupported_source");
    group.groups.clear();group.aggregates={{"sum",{}, {bind_column(1,"s1",schema,"k")},false,{}}};
    BoundExpression aggregate{ExpressionKind::Scalar,{},true};aggregate.name="__cspark_native_aggregate";aggregate.integer=1;
    const auto sum=std::make_shared<const BoundExpression>(aggregate);group.projections={{"value",observe(2,sum)}};
    const auto opaque=analyze_native_query(source,fixed);
    require(opaque.fields[0].type.kernel_type=="HUGEINT" && !opaque.fields[0].type.public_type,"opaque HUGEINT was silently mapped to a public type");
    group.projections.push_back({"other",observe(2,sum)});group.output_schema.push_back({2,"other",{},true});
    require(analyze_native_query(source,fixed).expressions.size()==1,"duplicate aggregates lost observer identities");
    auto average=source;auto &average_block=average.query.native_blocks[0];
    average_block.projections.resize(1);average_block.output_schema.resize(1);
    average_block.aggregates[0].function="avg";average_block.aggregates[0].type={};
    require(analyze_native_query(average,fixed).fields[0].type.kernel_type=="DOUBLE","aggregate descriptor nominal type replaced native AVG result");
    auto window=source;auto &window_block=window.query.native_blocks[0];window_block.aggregation=false;window_block.aggregates.clear();
    NativeQueryWindow average_window;average_window.function="avg";average_window.type={TypeKind::Decimal,38,0};
    average_window.arguments={bind_column(1,"s1",schema,"k")};window_block.windows={average_window};
    BoundExpression window_reference{ExpressionKind::Scalar,average_window.type,true};window_reference.name="__cspark_native_window";window_reference.integer=1;
    window_block.projections={{"average",observe(7,std::make_shared<const BoundExpression>(window_reference))}};
    window_block.output_schema={{1,"average",average_window.type,true}};
    require(analyze_native_query(window,fixed).fields[0].type.kernel_type=="DOUBLE","window descriptor nominal type replaced native AVG result");
    auto missing=source;auto &unused=missing.query.native_blocks[0];unused.projections={{"value",integer_expression(1)}};
    unused.output_schema={{1,"value",{},false}};
    unused.aggregates[0].arguments={observe(99,bind_column(1,"s1",schema,"k"))};
    fails([&]{(void)analyze_native_query(missing,fixed);},"missing observed type id=99");
    auto distinct=scalar(integer_expression(7));
    distinct.query.native_blocks[0].distinct_on={integer_expression(2)};
    const auto distinct_wire=encode_native_analysis(distinct);
    require(decode_native_analysis(distinct_wire).query.native_blocks[0].distinct_on.size()==1,"DISTINCT ON codec lost key");
    require(analyze_native_query(distinct,{}).fields[0].type.kernel_type=="BIGINT","DISTINCT ON constant was treated as output ordinal");
    auto generator=scalar(observe(9,integer_expression(1)));
    NativeQueryInput series;series.kind=NativeQueryInputKind::IntegerSeries;series.alias="s1";series.schema={{1,"v",{},false}};series.generator=NativeQueryGenerator{{},integer_expression(1),integer_expression(3),integer_expression(1),false};
    auto &series_block=generator.query.native_blocks[0];series_block.inputs={series};series_block.joins={{1,0,0,NativeJoinKind::Inner,{}}};series_block.join_root=1;series_block.projections={{"value",observe(9,bind_column(1,"s1",series.schema,"v"))}};
    require(analyze_native_query(decode_native_analysis(encode_native_analysis(generator)),{}).fields[0].type.kernel_type=="BIGINT","Query22 generator analysis was not admitted");
    auto null_step=generator;
    BoundExpression null_if{ExpressionKind::Scalar,{},true};null_if.name="null_if";null_if.children={integer_expression(1),integer_expression(0)};
    null_step.query.native_blocks[0].inputs[0].generator->step=std::make_shared<const BoundExpression>(null_if);
    require(analyze_native_query(decode_native_analysis(encode_native_analysis(null_step)),{}).fields[0].type.kernel_type=="BIGINT","generator NULLIF step rejected canonical scalar name");
    auto subquery=scalar(integer_expression(1));
    auto rhs=subquery.query.native_blocks[0];rhs.parent=2;
    BoundExpression subquery_reference{ExpressionKind::Scalar,{},true};subquery_reference.name="__cspark_native_subquery";subquery_reference.integer=1;
    auto owner=scalar(observe(5,std::make_shared<const BoundExpression>(subquery_reference))).query.native_blocks[0];
    owner.subqueries={{NativeQuerySubqueryKind::Scalar,1,{}}};subquery.query.native_blocks={rhs,owner};subquery.query.native_root=2;
    require(analyze_native_query(decode_native_analysis(encode_native_analysis(subquery)),{}).expressions[0].kernel_type=="BIGINT","native scalar subquery Binder type lost");
    owner.subqueries[0].kind=NativeQuerySubqueryKind::Exists;
    subquery_reference.type={TypeKind::Boolean};owner.projections={{"value",observe(5,std::make_shared<const BoundExpression>(subquery_reference))}};
    owner.output_schema={{1,"value",{TypeKind::Boolean},true}};subquery.query.native_blocks[1]=owner;
    require(analyze_native_query(subquery,{}).fields[0].type.kernel_type=="BOOLEAN","native EXISTS Binder type lost");
    BoundExpression rhs_reference{ExpressionKind::Scalar,{},true};rhs_reference.name="__cspark_native_subquery_column";rhs_reference.integer=1;
    BoundExpression predicate{ExpressionKind::Compare,{TypeKind::Boolean},true};predicate.name="=";predicate.children={integer_expression(1),std::make_shared<const BoundExpression>(rhs_reference)};
    owner.subqueries[0]={NativeQuerySubqueryKind::Any,1,std::make_shared<const BoundExpression>(predicate)};
    subquery.query.native_blocks[1]=owner;
    require(analyze_native_query(subquery,{}).fields[0].type.kernel_type=="BOOLEAN","native quantified predicate Binder type lost");
    owner.subqueries[0].kind=NativeQuerySubqueryKind::All;subquery.query.native_blocks[1]=owner;
    require(analyze_native_query(subquery,{}).fields[0].type.kernel_type=="BOOLEAN","native ALL predicate Binder type lost");
    Schema outer_schema{{1,"k",{},true}};NativeQueryInput outer_input;outer_input.kind=NativeQueryInputKind::Values;outer_input.alias="outer";outer_input.schema=outer_schema;outer_input.rows={{integer_expression(1)},{integer_expression(2)}};
    owner.inputs={outer_input};owner.joins={{1,0,0,NativeJoinKind::Inner,{}}};owner.join_root=1;
    BoundExpression outer_reference{ExpressionKind::Scalar,{},true};outer_reference.name="__cspark_native_outer_ref";outer_reference.integer=1;outer_reference.children={bind_column(1,"s1",outer_schema,"k")};
    predicate.children={std::make_shared<const BoundExpression>(outer_reference),integer_expression(1)};
    rhs.filter=std::make_shared<const BoundExpression>(predicate);owner.subqueries[0]={NativeQuerySubqueryKind::Exists,1,{}};
    subquery.query.native_blocks={rhs,owner};
    require(analyze_native_query(subquery,{}).fields[0].type.kernel_type=="BOOLEAN","native lexical outer reference did not bind");
    for(bool rollup:{false,true}) {
        auto grouped=decode_native_analysis(encode_native_analysis(subquery));auto &root=grouped.query.native_blocks[1];
        const auto key=observe(99,bind_column(1,"s1",outer_schema,"k"));
        root.aggregation=true;root.groups={key};
        if(rollup)root.grouping_sets={{0},{}};
        root.projections.insert(root.projections.begin(),{"k",key});
        root.output_schema.insert(root.output_schema.begin(),{1,"k",{},true});root.output_schema[1].id=2;

        const auto analyzed=analyze_native_query(grouped,{});
        require(analyzed.fields.size()==2 && std::any_of(analyzed.expressions.begin(),analyzed.expressions.end(),
            [](const auto &type){return type.id==99 && type.kernel_type=="BIGINT";}),
            "group observation hid the correlated outer grouping key");
    }
    auto invalid_depth=subquery;outer_reference.integer=2;predicate.children[0]=std::make_shared<const BoundExpression>(outer_reference);invalid_depth.query.native_blocks[0].filter=std::make_shared<const BoundExpression>(predicate);
    fails([&]{(void)encode_native_analysis(invalid_depth);},"outer reference depth");
    struct TruthCase {const char *relation;int any,all;};
    for(const auto &truth:std::vector<TruthCase>{{"SELECT TRUE AS p WHERE FALSE",0,1},{"VALUES (NULL::BOOLEAN)",-1,-1},{"VALUES (TRUE),(NULL::BOOLEAN)",1,-1},{"VALUES (FALSE),(NULL::BOOLEAN)",-1,0},{"VALUES (TRUE),(FALSE)",1,0},{"VALUES (TRUE)",1,1},{"VALUES (FALSE)",0,0}}) {
        const std::string rows=truth.relation;
        auto values=oracle.Query("SELECT TRUE=ANY("+rows+"),TRUE=ALL("+rows+"),NOT(TRUE<>ANY("+rows+"))");
        require(!values->HasError(),values->GetError());auto chunk=values->Fetch();require(chunk && chunk->size()==1,"quantified truth oracle has no row");
        const auto matches=[](const duckdb::Value &value,int expected){return expected<0?value.IsNull():!value.IsNull() && value.GetValue<bool>()==bool(expected);};
        require(matches(chunk->GetValue(0,0),truth.any) && matches(chunk->GetValue(1,0),truth.all) && matches(chunk->GetValue(2,0),truth.all),"Boolean predicate ANY/ALL mapping changed NULL or empty semantics");
    }
    BoundExpression misplaced_aggregate{ExpressionKind::Scalar,{},true};misplaced_aggregate.name="__cspark_native_aggregate";misplaced_aggregate.integer=1;
    auto direct_aggregate=subquery;direct_aggregate.query.native_blocks[0].filter={};auto &direct_owner=direct_aggregate.query.native_blocks[1];
    direct_owner.aggregation=true;NativeQueryAggregate count_owner;count_owner.function="count_star";count_owner.type={};direct_owner.aggregates={count_owner};
    predicate.children={std::make_shared<const BoundExpression>(misplaced_aggregate),std::make_shared<const BoundExpression>(rhs_reference)};
    direct_owner.subqueries[0]={NativeQuerySubqueryKind::Any,1,std::make_shared<const BoundExpression>(predicate)};
    require(analyze_native_query(direct_aggregate,{}).fields[0].type.kernel_type=="BOOLEAN","owned direct ANY did not bind aggregate in its owner");
    direct_owner.subqueries[0].kind=NativeQuerySubqueryKind::All;
    require(analyze_native_query(direct_aggregate,{}).fields[0].type.kernel_type=="BOOLEAN","owned direct ALL did not bind aggregate in its owner");
    auto observed_direct=direct_aggregate;
    auto observed_predicate=predicate;observed_predicate.children[0]=observe(7,observed_predicate.children[0]);
    observed_predicate.children[1]=observe(8,observe(8,observed_predicate.children[1]));
    observed_direct.query.native_blocks[1].subqueries[0].test=observe(6,std::make_shared<const BoundExpression>(observed_predicate));
    const auto direct_observations=analyze_native_query(observed_direct,{});
    require(direct_observations.expressions.size()==4 && direct_observations.expressions[0].id==5 && direct_observations.expressions[1].id==6 && direct_observations.expressions[1].kernel_type=="BOOLEAN" && direct_observations.expressions[2].id==7 && direct_observations.expressions[2].kernel_type=="BIGINT" && direct_observations.expressions[3].id==8 && direct_observations.expressions[3].kernel_type=="BIGINT","direct quantified predicate lost root, owner or RHS observer identity");
    auto production_direct=direct_aggregate.query;production_direct.native_analysis_only=false;
    production_direct.native_blocks[1].projections[0].expression=std::make_shared<const BoundExpression>(subquery_reference);
    const auto production_plan = [&] {
        try {
            return compile_native_query(production_direct, {}, 2);
        } catch (const std::exception &error) {
            std::throw_with_nested(std::runtime_error(
                std::string("production direct quantified plan: ") + error.what()));
        }
    }();
    require(!production_plan.stages.empty(),"production direct quantified plan has no Stage");
    for(const auto &stage:production_plan.stages)if(stage.native_fragment)
        require(stage.native_fragment->payload.find("__cspark_observe_type")==std::string::npos,"analysis observer leaked into production quantified graph");
    auto direct_window=direct_aggregate;auto &window_owner=direct_window.query.native_blocks[1];window_owner.aggregation=false;window_owner.aggregates.clear();
    NativeQueryWindow row_owner;row_owner.function="row_number";row_owner.type={};window_owner.windows={row_owner};
    auto owner_window=misplaced_aggregate;owner_window.name="__cspark_native_window";predicate.children[0]=std::make_shared<const BoundExpression>(owner_window);
    window_owner.subqueries[0]={NativeQuerySubqueryKind::Any,1,std::make_shared<const BoundExpression>(predicate)};
    require(analyze_native_query(direct_window,{}).fields[0].type.kernel_type=="BOOLEAN","owned direct ANY did not bind window in its owner");
    window_owner.subqueries[0].kind=NativeQuerySubqueryKind::All;
    require(analyze_native_query(direct_window,{}).fields[0].type.kernel_type=="BOOLEAN","owned direct ALL did not bind window in its owner");
    const auto private_value=[](const std::string &name,int64_t slot,DataType type=DataType{}){BoundExpression value{ExpressionKind::Scalar,type,true};value.name=name;value.integer=slot;return std::make_shared<const BoundExpression>(std::move(value));};
    const auto comparison=[](const std::string &name,Expression left,Expression right){BoundExpression value{ExpressionKind::Compare,{TypeKind::Boolean},true};value.name=name;value.children={std::move(left),std::move(right)};return std::make_shared<const BoundExpression>(std::move(value));};
    const auto boolean=[](ExpressionKind kind,std::vector<Expression> children){BoundExpression value{kind,{TypeKind::Boolean},true};value.children=std::move(children);return std::make_shared<const BoundExpression>(std::move(value));};
    const auto execute_owned=[&](const char *scenario, NativeQuery request){
        request.native_analysis_only=false;
        const auto compiled = [&] {
            try {
                return compile_native_query(request, {}, 2);
            } catch (const std::exception &error) {
                std::throw_with_nested(std::runtime_error(
                    std::string("owner carrier ") + scenario + ": " + error.what()));
            }
        }();
        require(compiled.stages.size()==1 && compiled.stages[0].native_fragment,"owner carrier escaped complete native domain");
        require(compiled.stages[0].tasks.size()==1 && compiled.stages[0].native_fragment->sources.empty(),
            "source-free owner carrier must execute once without external inputs");
        duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
        auto logical=restore_native_task(receiver,*compiled.stages[0].native_fragment,{});
        auto result=receiver.Query(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(logical)));require(!result->HasError(),result->GetError());
        std::vector<std::string> rows;while(auto chunk=result->Fetch())for(duckdb::idx_t row=0;row<chunk->size();++row){std::string text;for(duckdb::idx_t col=0;col<chunk->ColumnCount();++col){if(col)text+='|';const auto value=chunk->GetValue(col,row);text+=value.IsNull()?"NULL":value.ToString();}rows.push_back(std::move(text));}std::sort(rows.begin(),rows.end());return rows;
    };
    { // Keep native SUM's HUGEINT intermediate; adapt only the public boundary.
        auto sum_request=scalar(null_expression({TypeKind::Decimal,38,0}));auto &sum_query=sum_request.query;
        auto &sum_block=sum_query.native_blocks[0];Schema input_schema{{1,"v",{},true}};
        NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="s1";input.schema=input_schema;input.rows={{integer_expression(INT64_MAX)},{integer_expression(INT64_MAX)}};
        sum_block.inputs={input};sum_block.joins={{1,0,0,NativeJoinKind::Inner,{}}};sum_block.join_root=1;sum_block.aggregation=true;
        NativeQueryAggregate sum;sum.function="sum";sum.type={TypeKind::Decimal,38,0};sum.arguments={bind_column(1,"s1",input_schema,"v")};sum_block.aggregates={sum};
        auto value=private_value("__cspark_native_aggregate",1,{TypeKind::Decimal,38,0});sum_block.projections={{"value",value}};
        const auto inferred_sum=analyze_native_query(sum_request,{});
        require(inferred_sum.fields[0].type.public_type==std::optional<DataType>(DataType{TypeKind::Decimal,38,0}),
                "public BIGINT SUM must bind directly to the checked Decimal38 result");
        require(execute_owned("exact SUM first binding", sum_query)==std::vector<std::string>{"18446744073709551614"},
                "bare BIGINT SUM changed the native accumulator range");
        BoundExpression boundary{ExpressionKind::Cast,{TypeKind::Decimal,38,0},true};boundary.children={value};auto checked=std::make_shared<const BoundExpression>(boundary);sum_block.projections[0].expression=checked;
        const auto described=analyze_native_query(sum_request,{});require(described.fields[0].type.public_type && *described.fields[0].type.public_type==DataType{TypeKind::Decimal,38,0},"checked SUM boundary did not describe Decimal38");
        require(execute_owned("bounded SUM public type", sum_query)==std::vector<std::string>{"18446744073709551614"},"bounded SUM narrowed to BIGINT");
        sum_block.filter=boolean(ExpressionKind::BooleanLiteral,{});require(execute_owned("empty SUM", sum_query)==std::vector<std::string>{"NULL"},"empty SUM public boundary changed NULL");sum_block.filter={};
        sum_block.inputs[0].rows={{null_expression({})}};require(execute_owned("NULL SUM", sum_query)==std::vector<std::string>{"NULL"},"NULL SUM public boundary changed NULL");
        sum_block.inputs[0].rows=input.rows;BoundExpression product{ExpressionKind::Multiply,{},true};product.children={value,integer_expression(9000000000000000000LL)};boundary.children={std::make_shared<const BoundExpression>(product)};sum_block.projections[0].expression=std::make_shared<const BoundExpression>(boundary);
        fails([&]{(void)execute_owned("overflow SUM", sum_query);},"DECIMAL(38,0)");
    }
    auto complex_owner=direct_aggregate.query;auto &complex_rhs=complex_owner.native_blocks[0];auto &complex_scope=complex_owner.native_blocks[1];
    Schema pair_schema{{1,"x",{},true},{2,"y",{},true}};NativeQueryInput pair_input;pair_input.kind=NativeQueryInputKind::Values;pair_input.alias="r";pair_input.schema=pair_schema;
    pair_input.rows={{integer_expression(2),null_expression()},{integer_expression(3),integer_expression(2)}};
    complex_rhs.inputs={pair_input};complex_rhs.joins={{1,0,0,NativeJoinKind::Inner,{}}};complex_rhs.join_root=1;
    complex_rhs.projections={{"x",bind_column(1,"s1",pair_schema,"x")},{"y",bind_column(1,"s1",pair_schema,"y")}};complex_rhs.output_schema=pair_schema;
    NativeQueryAggregate maximum;maximum.function="max";maximum.type={};maximum.arguments={bind_column(1,"s1",outer_schema,"k")};complex_scope.aggregates.push_back(maximum);
    const auto pair_test=boolean(ExpressionKind::And,{comparison("=",private_value("__cspark_native_aggregate",1),private_value("__cspark_native_subquery_column",1)),comparison("=",private_value("__cspark_native_aggregate",2),private_value("__cspark_native_subquery_column",2))});
    complex_scope.subqueries[0]={NativeQuerySubqueryKind::Any,1,pair_test};complex_scope.projections[0].expression=private_value("__cspark_native_subquery",1,{TypeKind::Boolean});
    require(analyze_native_query({complex_owner},{}).fields[0].type.kernel_type=="BOOLEAN","complex aggregate carrier did not bind");
    auto observed_complex=complex_owner;
    observed_complex.native_blocks[1].subqueries[0].test=observe(6,boolean(ExpressionKind::And,{comparison("=",observe(7,private_value("__cspark_native_aggregate",1)),observe(8,private_value("__cspark_native_subquery_column",1))),comparison("=",private_value("__cspark_native_aggregate",2),observe(9,private_value("__cspark_native_subquery_column",2)))}));
    require(analyze_native_query({observed_complex},{}).expressions.size()==4,"complex owner carrier lost analysis observer identities");
    require(execute_owned("complex COUNT/MAX ANY", complex_owner)==std::vector<std::string>{"NULL"},"complex COUNT/MAX ANY changed NULL refinement");
    complex_scope.subqueries[0].kind=NativeQuerySubqueryKind::All;
    require(execute_owned("complex COUNT/MAX ALL", complex_owner)==std::vector<std::string>{"false"},"complex COUNT/MAX ALL changed false/NULL precedence");
    complex_rhs.filter=boolean(ExpressionKind::BooleanLiteral,{}); // FALSE literal: preserve the native empty RHS path.
    require(execute_owned("empty aggregate ALL", complex_owner)==std::vector<std::string>{"true"},"complex aggregate ALL lost empty-domain identity");complex_rhs.filter={};
    auto grouped_owner=complex_owner;auto &grouped=grouped_owner.native_blocks[1];grouped.inputs[0].rows={{integer_expression(1)},{integer_expression(1)},{integer_expression(2)}};
    const auto group_key=bind_column(1,"s1",outer_schema,"k");grouped.groups={group_key};
    grouped_owner.native_blocks[0].inputs[0].rows={{integer_expression(2),integer_expression(1)},{integer_expression(1),null_expression()}};
    grouped.subqueries[0].kind=NativeQuerySubqueryKind::Any;grouped.having=private_value("__cspark_native_subquery",1,{TypeKind::Boolean});
    // COUNT OVER () covers the full partition. The owned default is explicit
    // ROWS through CURRENT ROW, which would instead produce cumulative counts.
    NativeQueryWindow group_count;group_count.function="count_star";group_count.type={};group_count.end=NativeWindowBoundary::UnboundedFollowing;grouped.windows={group_count};grouped.projections={{"value",private_value("__cspark_native_window",1)}};grouped.output_schema={{1,"value",{},true}};
    require(execute_owned("HAVING before window", grouped_owner)==std::vector<std::string>{"1"},"HAVING carrier ran after window evaluation");
    auto grouping_owner=grouped_owner;auto &grouping_scope=grouping_owner.native_blocks[1];grouping_scope.windows.clear();grouping_scope.grouping_sets={{0},{}};
    BoundExpression grouping_value{ExpressionKind::Scalar,{TypeKind::Integer},true};grouping_value.name="__cspark_native_grouping";grouping_value.children={group_key};
    grouping_scope.subqueries[0].test=boolean(ExpressionKind::And,{comparison("=",std::make_shared<const BoundExpression>(grouping_value),private_value("__cspark_native_subquery_column",1)),comparison("=",private_value("__cspark_native_aggregate",1),private_value("__cspark_native_subquery_column",2))});
    grouping_owner.native_blocks[0].inputs[0].rows={{integer_expression(1),integer_expression(3)}};grouping_scope.projections[0].expression=private_value("__cspark_native_aggregate",1);
    require(execute_owned("GROUPING sets", grouping_owner)==std::vector<std::string>{"3"},"GROUPING carrier lost grouping-set identity");
    auto window_pair=complex_owner;auto &window_pair_scope=window_pair.native_blocks[1];window_pair_scope.aggregation=false;window_pair_scope.aggregates.clear();
    NativeQueryWindow row_number;row_number.function="row_number";row_number.type={};window_pair_scope.windows={row_number,group_count};
    window_pair.native_blocks[0].inputs[0].rows={{integer_expression(1),integer_expression(2)},{null_expression(),integer_expression(3)}};
    window_pair_scope.subqueries[0]={NativeQuerySubqueryKind::Any,1,boolean(ExpressionKind::And,{comparison("=",private_value("__cspark_native_window",1),private_value("__cspark_native_subquery_column",1)),comparison("=",private_value("__cspark_native_window",2),private_value("__cspark_native_subquery_column",2))})};
    const auto window_pair_rows=execute_owned("multiple window owners", window_pair);std::string actual_window_pair;for(const auto &row:window_pair_rows)actual_window_pair+='['+row+']';
    require(window_pair_rows==std::vector<std::string>({"false","true"}),"window pair carrier changed row domains or NULL refinement: actual="+actual_window_pair);
    auto having_domain=window_pair;auto &global_having=having_domain.native_blocks[1];global_having.aggregation=true;
    BoundExpression truth{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false};truth.integer=1;global_having.having=std::make_shared<const BoundExpression>(truth);
    having_domain.native_blocks[0].inputs[0].rows={{integer_expression(1),integer_expression(1)}};
    require(execute_owned("window-only HAVING", having_domain)==std::vector<std::string>{"true"},"window-only HAVING lost global aggregate cardinality");
    global_having.filter=boolean(ExpressionKind::BooleanLiteral,{});
    require(execute_owned("empty-input HAVING", having_domain)==std::vector<std::string>{"true"},"empty-input HAVING lost global aggregate row");
    auto short_circuit=complex_owner;auto &short_owner=short_circuit.native_blocks[1];short_owner.inputs[0].rows={{integer_expression(0)},{integer_expression(0)}};short_owner.aggregates[1].function="min";
    short_circuit.native_blocks[0].inputs[0].rows={{integer_expression(2),integer_expression(0)}};short_owner.subqueries[0].kind=NativeQuerySubqueryKind::Any;
    BoundExpression add_min{ExpressionKind::Add,{},true};add_min.children={integer_expression(INT64_MIN),private_value("__cspark_native_aggregate",2)};
    BoundExpression absolute_min{ExpressionKind::Scalar,{},true};absolute_min.name="abs";absolute_min.children={std::make_shared<const BoundExpression>(add_min)};
    BoundExpression conditional{ExpressionKind::Case,{},true};conditional.children={std::make_shared<const BoundExpression>(truth),integer_expression(0),std::make_shared<const BoundExpression>(absolute_min)};
    short_owner.projections.insert(short_owner.projections.begin(),{"safe",std::make_shared<const BoundExpression>(conditional)});short_owner.output_schema={{1,"safe",{},true},{2,"value",{TypeKind::Boolean},true}};
    require(execute_owned("CASE short circuit", short_circuit)==std::vector<std::string>{"0|true"},"owner carrier evaluated an unselected CASE scalar branch");
    auto native_owner_aggregate=oracle.Query("SELECT count(*)=ANY(SELECT n FROM (VALUES (2),(NULL::BIGINT)) r(n)) FROM (VALUES (1),(2)) l(n)");
    require(!native_owner_aggregate->HasError(),native_owner_aggregate->GetError());auto aggregate_truth=native_owner_aggregate->Fetch();
    require(aggregate_truth && aggregate_truth->size()==1 && aggregate_truth->GetValue(0,0).GetValue<bool>(),"native direct ANY did not bind aggregate in its owner");
    auto native_owner_window=oracle.Query("SELECT row_number() OVER ()=ANY(SELECT n FROM (VALUES (1),(2)) r(n)) FROM (VALUES (1),(2)) l(n)");
    require(!native_owner_window->HasError(),native_owner_window->GetError());auto window_truth=native_owner_window->Fetch();
    require(window_truth && window_truth->size()==2 && window_truth->GetValue(0,0).GetValue<bool>() && window_truth->GetValue(0,1).GetValue<bool>(),"native direct ANY did not bind window in its owner");
    // The native multi-column path must retain SQL's decisive mismatch and
    // UNKNOWN rules. A tuple-valued single RHS column is not this contract.
    for(const auto &sql:std::vector<std::string>{
        "SELECT row(1,2) <> ANY(SELECT * FROM (VALUES (1,NULL::BIGINT)) r(x,y)) IS NULL",
        "SELECT row(NULL::BIGINT,3) <> ANY(SELECT * FROM (VALUES (1,2)) r(x,y))",
        "SELECT row(NULL::BIGINT,2) <> ANY(SELECT * FROM (VALUES (1,2)) r(x,y)) IS NULL",
        "SELECT row(1,2) = ALL(SELECT * FROM (VALUES (1,2)) r(x,y) WHERE FALSE)",
        "SELECT row(count(*),count(*)) = ANY(SELECT * FROM (VALUES (2,2),(NULL::BIGINT,3)) r(x,y)) FROM (VALUES (1),(2)) l(n)",
        "SELECT TRUE=ANY(SELECT c=x AND c=y FROM (VALUES (2,2),(NULL::BIGINT,3)) r(x,y)) FROM (SELECT count(*) c FROM (VALUES (1),(2)) l(n)) owner"
    }) {
        auto value=oracle.Query(sql);require(!value->HasError(),value->GetError());auto chunk=value->Fetch();
        require(chunk && chunk->size()==1 && !chunk->GetValue(0,0).IsNull() && chunk->GetValue(0,0).GetValue<bool>(),"native ROW/owner-carrier quantified semantic evidence changed");
    }
    auto correlated_row=oracle.Query("SELECT row(a,b)<>ANY(SELECT x,y FROM (VALUES (1,NULL::BIGINT),(2,20)) r(x,y) WHERE x=a) FROM (VALUES (1,10)) owner(a,b)");
    require(correlated_row->HasError() && correlated_row->GetError().find("not yet supported")!=std::string::npos,"pinned native correlated multi-column boundary changed");
    auto binder_values=scalar(integer_expression(1));
    NativeQueryInput value_input;value_input.kind=NativeQueryInputKind::Values;value_input.alias="v";value_input.schema={{1,"n",{},true}};
    BoundExpression fraction{ExpressionKind::Divide,{},true};fraction.children={integer_expression(3),integer_expression(2)};value_input.rows={{std::make_shared<const BoundExpression>(fraction)}};
    auto &values_owner=binder_values.query.native_blocks[0];values_owner.inputs={value_input};values_owner.joins={{1,0,0,NativeJoinKind::Inner,{}}};values_owner.join_root=1;
    values_owner.projections={{"value",bind_column(1,"s1",value_input.schema,"n")}};
    const auto native_values=analyze_native_query(decode_native_analysis(encode_native_analysis(binder_values)),{});
    require(native_values.fields[0].type.kernel_type=="DOUBLE","Query21 VALUES nominal schema narrowed native arithmetic");
    value_input.schema[0].type={TypeKind::Decimal,8,3};value_input.rows={{null_expression(value_input.schema[0].type)}};
    values_owner.inputs={value_input};values_owner.projections={{"value",bind_column(1,"s1",value_input.schema,"n")}};values_owner.output_schema[0].type=value_input.schema[0].type;
    require(analyze_native_query(binder_values,{}).fields[0].type.kernel_type=="DECIMAL(8,3)","Query21 all-NULL VALUES lost explicit numeric declaration");
    auto value_subquery=subquery;value_subquery.query.native_blocks[0].filter={};
    auto &value_scope=value_subquery.query.native_blocks[1];value_scope.subqueries[0]={NativeQuerySubqueryKind::Scalar,1,{}};subquery_reference.type={};
    value_input.schema={{1,"n",{},true}};value_input.rows={{std::make_shared<const BoundExpression>(subquery_reference)}};value_scope.inputs={value_input};
    value_scope.projections={{"value",bind_column(1,"s1",value_input.schema,"n")}};value_scope.output_schema={{1,"value",{},true}};
    require(analyze_native_query(value_subquery,{}).fields[0].type.kernel_type=="BIGINT","native subquery in VALUES did not bind in full root");
    auto invalid_scope=subquery;invalid_scope.query.native_blocks[0].parent=1;
    fails([&]{(void)encode_native_analysis(invalid_scope);},"scope");
    auto invalid=basic;invalid.query.native_analysis_only=false;
    fails([&]{(void)analyze_native_query(invalid,{});},"analysis");
    fails([&]{(void)compile_native_query(basic.query,{},2);},"analysis template cannot execute");
    auto conflict=scalar(observe(1,integer_expression(7)));conflict.query.native_blocks[0].projections.push_back({"second",observe(1,numeric("1.25"))});
    conflict.query.native_blocks[0].output_schema.push_back({2,"second",{TypeKind::Decimal,38,0},true});
    fails([&]{(void)analyze_native_query(conflict,{});},"semantic mismatch");
}
}
int main(int argc,char **argv) {try {if(argc==2 && std::string(argv[1])=="--shared-runtime"){shared_runtime_contracts();std::cout<<"PASS shared runtime identity, configuration, connection and failure isolation\n";return 0;}require(argc==1,"unknown analysis test arguments");zero_column_analysis();parallel_ordinal_input_analysis();scalar_project_set_analysis();arithmetic_project_set_analysis();layered_project_set_analysis();parallel_project_set_analysis();ordinal_lateral_analysis();row_project_set_analysis();sample_analysis();expression_slice_analysis();recursive_cte_analysis();lateral_analysis();text_length_analysis();concat_analysis();like_analysis();substring_analysis();nullif_analysis();least_analysis();greatest_analysis();ascii_analysis();chr_analysis();floor_analysis();ceil_analysis();sign_analysis();sqrt_analysis();cbrt_analysis();exp_analysis();round_analysis();round_control_analysis();ln_analysis();log10_analysis();logarithm_analysis();power_analysis();count_tuple_key_contracts();contracts();ties_contracts();shared_runtime_contracts();std::cout<<"PASS native Binder analysis, observer identity and opaque types\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
