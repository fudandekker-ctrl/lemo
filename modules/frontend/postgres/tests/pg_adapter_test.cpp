#include "gtest_runner.hpp"
#include "lemo/frontend/pg_bridge.h"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/protocol/write_result.hpp"
#include <cstring>
#include <iostream>
#include <memory>
using namespace lemo;
bool current_layout_roundtrips(const NativeQuery &query) {
    const auto wire=encode_native_composition(query);
    return query.dialect == NativeQueryDialect::Postgres174V1 &&
        wire.rfind("LEMO_NATIVE_COMPOSITION\ndialect postgres_17_4_v1\nrelations ",0)==0 &&
        encode_native_composition(decode_native_composition(wire,query.native_analysis_only))==wire;
}
void check(bool ok,const char *m){if(!ok)throw std::runtime_error(m);}
using Handle=std::unique_ptr<void,decltype(&lemo_pg_plan_free)>;

enum class AdapterCase {
    LayeredProjectSetDependencies,
    ZeroColumnOutput,
    ExtractTemporalTypeSignature,
    ConcatNullPolicy,
    FloorPublicDecimalBoundary,
    SignSmallIntBoundary,
    SqrtNumericInput,
    CbrtNumericInput,
    ExpNumericInput,
    RoundFrozenPrecision,
    RoundComputedPrecision,
    NaturalLogNumericInput,
    PowerAliases,
    BinaryLogArgumentOrder,
    UnaryLogAliases,
    CeilingAliases,
    ChrCodepoint,
    AsciiUnicodeInput,
    LikeEscapeNullSignature,
    LateralValuesCapture,
    ArithmeticOperatorsAndArity,
    TypedLiteralAndNullSignatures,
    DecimalTypmodSignature,
    MultiJoinTreeValidation,
    ScopedCompositionAndWindows,
    AnalysisHandleIsolation,
    CompactIntegerCarriers,
    ValuesAndDistinctOnSignatures,
    LexicalSubqueryValidation,
    ExpressionProjectionSignature,
    InsertSourceAndTargetEnvelope,
    GeneratorAndProjectSetControls,
    TerminalOrderingAndSlice,
    SliceExpressionValidation,
    RecursiveOwnerValidation,
    RepeatableSampleSignature,
    RowProjectSetSourceIdentity,
    OrdinalLateralGenerator,
    ParallelProjectSetSlots,
    CombinedOrdinalFunctions,
    GroupedAggregateMetadata,
    OuterJoinNullExtension,
    IdentityAndValidation
};

static int run_contract(AdapterCase scenario) {
    try {
        if (scenario == AdapterCase::LayeredProjectSetDependencies) {
            LemoPgExpr one{LEMO_PG_INTEGER,0,0,0,0,"1",nullptr},three=one;three.value="3";
            LemoPgExpr previous{LEMO_PG_SCALAR,0,0,1,0,"__lemo_native_series_value",nullptr},last=previous;last.slot=2;
            LemoPgNativeProjectSet first{},second{};first.phase=second.phase=2;
            first.generator={0,&one,&three,&one,0};second.generator={0,&one,&previous,&one,0};
            LemoPgField field{1,0,0,0,0,"v"};LemoPgOutput target{"v",&last};LemoPgNativeBlock block{};
            block.project_set=&first;block.additional_project_sets=1;block.additional_project_set=&second;block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;LemoPgError error{};
            Handle value(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(value),error.message);
            const std::string wire=lemo_pg_plan_wire(value.get());const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks.at(0).project_set_size()==2 && decoded.native_blocks.at(0).additional_project_sets.at(0).generator.end->integer==1,"layer ABI retains dependency identity");
            check(lemo_pg_native_signature(wire.c_str(),value.get(),&error),"layer ABI exact signature");
            second.phase=3;Handle changed(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(changed),error.message);
            check(!lemo_pg_native_signature(wire.c_str(),changed.get(),&error),"cached layer phase change accepted");second.phase=2;
            previous.slot=2;Handle self(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!self,"same-layer/future target dependency accepted");previous.slot=1;
            block.additional_project_set=nullptr;Handle missing(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!missing,"missing layer ABI array accepted");
            return 0;
        }
        LogicalSchema schema{{9,"id",{LogicalTypeId::Integer},false},{42,"amount",{},true}};
        const auto seed=encode_source_binding(source_binding("orders",TableDefinition({},schema)));
        const char *bindings[]={seed.c_str(),seed.c_str()};LemoPgError error{};
        Handle binding(lemo_pg_binding(seed.c_str(),&error),lemo_pg_plan_free);LemoPgField field;
        check(binding && lemo_pg_field(binding.get(),0,&field) && field.id==9,"stable source ID");
        LemoPgExpr id{LEMO_PG_COLUMN,5,1,1,0,nullptr,nullptr},amount{LEMO_PG_COLUMN,0,1,2,0,nullptr,nullptr};
        LemoPgExpr right{LEMO_PG_COLUMN,5,2,1,0,nullptr,nullptr};
        TableDefinition target_table;target_table.schema=schema;target_table.snapshot=SourceSnapshot{"native-orders",3,"/tmp/native-snapshot",3};
        std::vector<LemoPgField> source_fields(schema.size());
        for(uint32_t i=0;i<source_fields.size();++i)check(lemo_pg_field(binding.get(),i,&source_fields[i]),"fixed source field");
        const LemoPgExpr *join_args[]={&id,&right};LemoPgExpr join{LEMO_PG_COMPARE,2,0,0,2,"=",join_args};
        LemoPgOutput joined_outputs[]={{"left_id",&id},{"right_id",&right}};
        if (scenario == AdapterCase::ZeroColumnOutput) {
            LemoPgNativeBlock empty{};LemoPgQuery zero{};
            zero.native_blocks=zero.native_root=1;zero.native_block=&empty;
            std::unique_ptr<void,decltype(&lemo_pg_plan_free)> handle(lemo_pg_adapt_native_query(&zero,&error),lemo_pg_plan_free);
            check(bool(handle),error.message);
            const auto adapted=decode_native_query(lemo_pg_plan_wire(handle.get()));
            check(current_layout_roundtrips(adapted), "PG execution lost the versioned dialect");
            auto other = adapted;
            other.dialect = NativeQueryDialect::Unspecified;
            check(!lemo_pg_native_signature(encode_native_query(other).c_str(), handle.get(), &error) &&
                std::strstr(error.message, "dialect"), "PG Portal accepted an unmarked cached plan");
            check(adapted.native_blocks.at(0).output_schema.empty() && adapted.native_blocks.at(0).projections.empty(),"zero-column ABI must not synthesize a public target");
            return 0;
        }
        if (scenario == AdapterCase::ExtractTemporalTypeSignature) {
            LemoPgExpr field_name{LEMO_PG_TEXT,3,0,0,0,"epoch",nullptr};
            LemoPgExpr source{LEMO_PG_NULL,11,0,0,0,nullptr,nullptr};const LemoPgExpr *args[]={&field_name,&source};
            LemoPgExpr extract{LEMO_PG_SCALAR,6,0,0,2,"date_extract",args};LemoPgField field{1,6,0,0,1,"v"};
            LemoPgOutput target{"v",&extract};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle timestamp(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(timestamp),error.message);
            const std::string wire=lemo_pg_plan_wire(timestamp.get());source.type=12;
            Handle time(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(time),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(time.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="date_extract" && value->type==LogicalType{LogicalTypeId::Double} && value->children.at(1)->type==LogicalType{LogicalTypeId::Time} &&
                !lemo_pg_native_signature(wire.c_str(),time.get(),&error),"EXTRACT ABI retains native DOUBLE result and distinct temporal source signatures");
            return 0;
        }
        if (scenario == AdapterCase::ConcatNullPolicy) {
            LemoPgExpr text{LEMO_PG_TEXT,3,0,0,0,"a",nullptr},null{LEMO_PG_NULL,3,0,0,0,nullptr,nullptr};
            const LemoPgExpr *args[]={&text,&null};LemoPgExpr call{LEMO_PG_SCALAR,3,0,0,2,"concat",args};
            LemoPgField field{1,3,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};
            block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};
            query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle function(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(function),error.message);
            const std::string wire=lemo_pg_plan_wire(function.get());call.value="concat_operator";
            Handle operation(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(operation),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(operation.get()));
            check(decoded.native_blocks.at(0).projections.at(0).expression->name=="concat_operator" &&
                !lemo_pg_native_signature(wire.c_str(),operation.get(),&error),"concat ABI/cache signature erased the operator NULL policy");
            return 0;
        }
        if (scenario == AdapterCase::FloorPublicDecimalBoundary) {
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"-1.25",nullptr};number.precision=9;number.scale=2;
            const LemoPgExpr *args[]={&number};LemoPgExpr floor{LEMO_PG_SCALAR,1,0,0,1,"floor",args};
            const LemoPgExpr *outer_args[]={&floor};LemoPgExpr cast{LEMO_PG_CAST,1,0,0,1,nullptr,outer_args};cast.precision=9;
            LemoPgField field{1,1,9,0,1,"v"};LemoPgOutput target{"v",&cast};LemoPgNativeBlock block{};
            block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->kind==ExpressionKind::Cast && value->type==LogicalType{LogicalTypeId::Decimal,9,0} && value->children.at(0)->name=="floor" && value->children.at(0)->type==pg_numeric_family,
                "FLOOR ABI separates PG FuncExpr provisional NUMERIC from its explicit public result typmod");
            return 0;
        }
        if (scenario == AdapterCase::SignSmallIntBoundary) {
            LemoPgExpr number{LEMO_PG_INTEGER,0,0,0,0,"-7",nullptr};const LemoPgExpr *args[]={&number};
            LemoPgExpr call{LEMO_PG_SCALAR,7,0,0,1,"sign",args};const LemoPgExpr *outer_args[]={&call};
            LemoPgExpr cast{LEMO_PG_CAST,7,0,0,1,nullptr,outer_args};LemoPgField field{1,7,0,0,1,"v"};LemoPgOutput target{"v",&cast};
            LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};
            query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->kind==ExpressionKind::Cast && value->type==LogicalType{LogicalTypeId::SmallInt} && value->children.at(0)->name=="sign" && value->children.at(0)->type==LogicalType{LogicalTypeId::SmallInt},
                "SIGN ABI retains the explicit PG SMALLINT boundary around its provisional function declaration");
            return 0;
        }
        if (scenario == AdapterCase::SqrtNumericInput) {
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"2.25",nullptr};number.precision=9;number.scale=2;
            const LemoPgExpr *args[]={&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,1,"sqrt",args};
            LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="sqrt" && value->type==LogicalType{LogicalTypeId::Double} && value->children.at(0)->type==LogicalType{LogicalTypeId::Decimal,9,2},
                "SQRT ABI keeps its numeric child and native DOUBLE output rather than the original PG numeric overload result");
            return 0;
        }
        if (scenario == AdapterCase::CbrtNumericInput) {
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"-27.0",nullptr};number.precision=9;number.scale=2;
            const LemoPgExpr *args[]={&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,1,"cbrt",args};
            LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="cbrt" && value->type==LogicalType{LogicalTypeId::Double} && value->children.at(0)->type==LogicalType{LogicalTypeId::Decimal,9,2},
                "CBRT ABI preserves its registered scalar, numeric child and native DOUBLE output");
            return 0;
        }
        if (scenario == AdapterCase::ExpNumericInput) {
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"1.0",nullptr};number.precision=9;number.scale=2;
            const LemoPgExpr *args[]={&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,1,"exp",args};
            LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="exp" && value->type==LogicalType{LogicalTypeId::Double} && value->children.at(0)->type==LogicalType{LogicalTypeId::Decimal,9,2},
                "EXP ABI preserves numeric input and native DOUBLE output independently of the original PG numeric overload");
            return 0;
        }
        if (scenario == AdapterCase::RoundFrozenPrecision) {
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"9999",nullptr};number.precision=4;
            LemoPgExpr scale{LEMO_PG_INTEGER,5,0,0,0,"-4",nullptr};const LemoPgExpr *args[]={&number,&scale};
            LemoPgExpr call{LEMO_PG_SCALAR,1,0,0,2,"round",args};const LemoPgExpr *outer_args[]={&call};
            LemoPgExpr cast{LEMO_PG_CAST,1,0,0,1,nullptr,outer_args};cast.precision=5;
            LemoPgField field{1,1,5,0,1,"v"};LemoPgOutput target{"v",&cast};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->kind==ExpressionKind::Cast && value->type==LogicalType{LogicalTypeId::Decimal,5,0} && value->children.at(0)->name=="round" &&
                value->children.at(0)->type==pg_numeric_family && value->children.at(0)->children.at(1)->type==LogicalType{LogicalTypeId::Integer} && value->children.at(0)->children.at(1)->integer==-4,
                "ROUND ABI preserves frozen precision and separates provisional NUMERIC from the explicit carry-width result boundary");
            return 0;
        }
        if (scenario == AdapterCase::RoundComputedPrecision) {
            LemoPgExpr number{LEMO_PG_DOUBLE,6,0,0,0,"2.555",nullptr},one{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr};
            const LemoPgExpr *operands[]={&one,&one};LemoPgExpr precision{LEMO_PG_ARITHMETIC,5,0,0,2,"+",operands};
            const LemoPgExpr *args[]={&number,&precision};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,2,"round",args};
            LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="round" && value->children.at(1)->kind==ExpressionKind::Add && value->children.at(1)->children.size()==2,
                "ROUND ABI retains computed precision without frontend evaluation or coercion to a frozen count");
            return 0;
        }
        if (scenario == AdapterCase::NaturalLogNumericInput) {
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"2.0",nullptr};number.precision=9;number.scale=2;
            const LemoPgExpr *args[]={&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,1,"ln",args};
            LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="ln" && value->type==LogicalType{LogicalTypeId::Double} && value->children.at(0)->type==LogicalType{LogicalTypeId::Decimal,9,2},
                "LN ABI preserves natural-log identity and native DOUBLE independently of the original PG numeric overload");
            return 0;
        }
        if (scenario == AdapterCase::PowerAliases) {
            for(const auto *alias:{"power","pow"}) {
                LemoPgExpr base{LEMO_PG_INTEGER,5,0,0,0,"2",nullptr};
                LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"64.0",nullptr};number.precision=9;number.scale=2;
                const LemoPgExpr *args[]={&base,&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,2,alias,args};
                LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
                LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
                Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
                const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
                check(value->name==alias && value->type==LogicalType{LogicalTypeId::Double} && value->children.size()==2 &&
                    value->children.at(0)->integer==2 && value->children.at(1)->type==LogicalType{LogicalTypeId::Decimal,9,2},"POWER/POW ABI retains base,value order and actual numeric argument types");
            }
            return 0;
        }
        if (scenario == AdapterCase::BinaryLogArgumentOrder) {
            LemoPgExpr base{LEMO_PG_INTEGER,5,0,0,0,"2",nullptr};
            LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"64.0",nullptr};number.precision=9;number.scale=2;
            const LemoPgExpr *args[]={&base,&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,2,"log",args};
            LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="log" && value->type==LogicalType{LogicalTypeId::Double} && value->children.size()==2 &&
                value->children.at(0)->integer==2 && value->children.at(1)->type==LogicalType{LogicalTypeId::Decimal,9,2},"binary LOG ABI retains base,value order and actual numeric argument types");
            return 0;
        }
        if (scenario == AdapterCase::UnaryLogAliases) {
            for(const auto *alias:{"log","log10"}) {
                LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"100.0",nullptr};number.precision=9;number.scale=2;
                const LemoPgExpr *args[]={&number};LemoPgExpr call{LEMO_PG_SCALAR,6,0,0,1,alias,args};
                LemoPgField field{1,6,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;
                LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
                Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
                const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
                check(value->name==alias && value->type==LogicalType{LogicalTypeId::Double} && value->children.at(0)->type==LogicalType{LogicalTypeId::Decimal,9,2},
                    "unary LOG/LOG10 ABI retains its public name, numeric input and native DOUBLE output");
            }
            return 0;
        }
        if (scenario == AdapterCase::CeilingAliases) {
            for(const auto *alias:{"ceil","ceiling"}) {
                LemoPgExpr number{LEMO_PG_DECIMAL,1,0,0,0,"-1.25",nullptr};number.precision=9;number.scale=2;
                const LemoPgExpr *args[]={&number};LemoPgExpr ceil{LEMO_PG_SCALAR,1,0,0,1,alias,args};
                const LemoPgExpr *outer_args[]={&ceil};LemoPgExpr cast{LEMO_PG_CAST,1,0,0,1,nullptr,outer_args};cast.precision=9;
                LemoPgField field{1,1,9,0,1,"v"};LemoPgOutput target{"v",&cast};LemoPgNativeBlock block{};
                block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
                Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
                const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
                check(value->kind==ExpressionKind::Cast && value->type==LogicalType{LogicalTypeId::Decimal,9,0} && value->children.at(0)->name==alias && value->children.at(0)->type==pg_numeric_family,
                    "CEIL/CEILING ABI separates PG FuncExpr provisional NUMERIC from its explicit public result typmod");
            }
            return 0;
        }
        if (scenario == AdapterCase::ChrCodepoint) {
            LemoPgExpr number{LEMO_PG_INTEGER,5,0,0,0,"128512",nullptr};const LemoPgExpr *args[]={&number};
            LemoPgExpr call{LEMO_PG_SCALAR,3,0,0,1,"chr",args};LemoPgField field{1,3,0,0,1,"v"};LemoPgOutput target{"v",&call};
            LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};
            query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="chr" && value->type==LogicalType{LogicalTypeId::Varchar} && value->children.at(0)->type==LogicalType{LogicalTypeId::Integer} && value->children.at(0)->integer==128512,
                "CHR ABI preserves its registered scalar identity, codepoint input and VARCHAR output");
            return 0;
        }
        if (scenario == AdapterCase::AsciiUnicodeInput) {
            LemoPgExpr text{LEMO_PG_TEXT,3,0,0,0,"🦆",nullptr};const LemoPgExpr *args[]={&text};
            LemoPgExpr call{LEMO_PG_SCALAR,5,0,0,1,"ascii",args};LemoPgField field{1,5,0,0,1,"v"};LemoPgOutput target{"v",&call};
            LemoPgNativeBlock block{};block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};
            query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));
            const auto value=decoded.native_blocks.at(0).projections.at(0).expression;
            check(value->name=="ascii" && value->type==LogicalType{LogicalTypeId::Integer} && value->children.at(0)->name=="🦆",
                "ASCII ABI preserves the registered unary name, INTEGER result and Unicode argument");
            return 0;
        }
        if (scenario == AdapterCase::LikeEscapeNullSignature) {
            LemoPgExpr text{LEMO_PG_TEXT,3,0,0,0,"a",nullptr},pattern{LEMO_PG_TEXT,3,0,0,0,"%",nullptr},escape{LEMO_PG_TEXT,3,0,0,0,"",nullptr};
            const LemoPgExpr *args[]={&text,&pattern,&escape};LemoPgExpr call{LEMO_PG_SCALAR,2,0,0,3,"like",args};
            LemoPgField field{1,2,0,0,1,"v"};LemoPgOutput target{"v",&call};LemoPgNativeBlock block{};
            block.outputs=1;block.schema=&field;block.target=&target;LemoPgQuery query{};
            query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle empty(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(empty),error.message);
            const std::string wire=lemo_pg_plan_wire(empty.get());escape.kind=LEMO_PG_NULL;escape.value=nullptr;
            Handle null(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(null),error.message);
            const auto decoded=decode_native_query(lemo_pg_plan_wire(null.get()));
            check(decoded.native_blocks.at(0).projections.at(0).expression->children.at(2)->kind==ExpressionKind::Null &&
                !lemo_pg_native_signature(wire.c_str(),null.get(),&error),"LIKE ABI/cache signature merged empty and NULL ESCAPE");
            return 0;
        }
        if (scenario == AdapterCase::LateralValuesCapture) {
            const LemoPgExpr *args[]={&id};LemoPgExpr captured{LEMO_PG_SCALAR,5,0,1,1,"__lemo_native_outer_ref",args};
            LemoPgField output_field{1,5,0,0,1,"copy"};LemoPgOutput child_output{"copy",&captured};
            LemoPgNativeBlock blocks[2]{};blocks[0].parent=2;blocks[0].outputs=1;blocks[0].schema=&output_field;blocks[0].target=&child_output;
            LemoPgNativeInput inputs[]={{1,0,2,"s1",source_fields.data()},{0,1,1,"s2",&output_field}};inputs[1].lateral=1;
            LemoPgExpr truth{LEMO_PG_BOOLEAN,2,0,0,0,"t",nullptr};
            LemoPgNativeJoin joins[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,0,&truth}};
            LemoPgExpr value{LEMO_PG_COLUMN,5,2,1,0,nullptr,nullptr};LemoPgOutput root_output{"copy",&value};
            blocks[1].inputs=2;blocks[1].input=inputs;blocks[1].joins=blocks[1].join_root=3;blocks[1].join=joins;
            blocks[1].outputs=1;blocks[1].schema=&output_field;blocks[1].target=&root_output;
            LemoPgQuery query{};query.sources=1;query.bindings=bindings;query.native_blocks=query.native_root=2;query.native_block=blocks;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const std::string wire=lemo_pg_plan_wire(adapted.get());const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks.at(1).inputs.at(1).lateral &&
                lemo_pg_native_signature(wire.c_str(),adapted.get(),&error),"LATERAL ABI flag/version/signature lost");
            inputs[1].lateral=2;Handle forged(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!forged,"invalid lateral ABI flag accepted");
            inputs[1].lateral=1;blocks[0].parent=0;Handle owner(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!owner,"lateral input with a different lexical owner accepted");
            blocks[0].parent=2;LemoPgNativeInput rows{};rows.alias="rows";rows.kind=1;rows.fields=1;rows.schema=&output_field;
            const LemoPgExpr *cells[]={&captured,&captured};rows.rows=2;rows.values=cells;
            LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgExpr selected{LEMO_PG_COLUMN,5,1,1,0,nullptr,nullptr};LemoPgOutput values_output{"copy",&selected};
            blocks[0].inputs=1;blocks[0].input=&rows;blocks[0].joins=blocks[0].join_root=1;blocks[0].join=&leaf;blocks[0].target=&values_output;
            Handle values(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(values),error.message);
            const std::string values_wire=lemo_pg_plan_wire(values.get());const auto decoded_values=decode_native_query(values_wire);
            check(decoded_values.native_blocks.at(0).inputs.at(0).rows.size()==2 &&
                decoded_values.native_blocks.at(0).inputs.at(0).rows.at(0).at(0)->name=="__lemo_native_outer_ref" &&
                lemo_pg_native_signature(values_wire.c_str(),values.get(),&error),"lateral VALUES ABI rows/captures/signature lost");
            return 0;
        }
        LemoPgField joined_schema[]={{1,5,0,0,1,"left_id"},{2,5,0,0,1,"right_id"}};
        LemoPgNativeInput joined_inputs[]={{1,0,2,"s1",source_fields.data()},{2,0,2,"s2",source_fields.data()}};
        LemoPgNativeJoin joined_nodes[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,0,&join}};
        LemoPgNativeBlock joined{};joined.inputs=2;joined.input=joined_inputs;joined.joins=joined.join_root=3;joined.join=joined_nodes;
        joined.outputs=2;joined.schema=joined_schema;joined.target=joined_outputs;
        LemoPgQuery q{};q.sources=2;q.bindings=bindings;
        q.native_blocks=q.native_root=1;q.native_block=&joined;
        Handle native(lemo_pg_adapt_native_query(&q,&error),lemo_pg_plan_free);check(bool(native),error.message);
        const std::string native_wire=lemo_pg_plan_wire(native.get());const auto native_value=decode_native_query(native_wire);
        check(native_value.native_blocks.at(0).joins.size()==3 &&
            native_value.relational->relations.at(0).table==native_value.relational->relations.at(1).table &&
            encode_native_query(native_value)==native_wire,"scoped self Join identity/roundtrip");
        check(lemo_pg_native_signature(native_wire.c_str(),native.get(),&error),"native signature rejected itself");
        // Typed expression fixture constructs the same query-block ABI as PG.
        const auto adapt_expression=[&](const LemoPgExpr &expression,const char *name) {
            auto block=joined;LemoPgField field{1,expression.type,expression.precision,expression.scale,1,name};
            LemoPgOutput output{name,&expression};block.outputs=1;block.schema=&field;block.target=&output;
            auto query=q;query.native_block=&block;
            return Handle(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
        };
        if (scenario == AdapterCase::ArithmeticOperatorsAndArity) {
            LemoPgExpr seven{LEMO_PG_INTEGER,0,0,0,0,"7",nullptr};const LemoPgExpr *arguments[]={&amount,&seven};
            for(const auto &entry:std::vector<std::pair<const char *,ExpressionKind>>{
                {"*",ExpressionKind::Multiply},{"/",ExpressionKind::Divide},{"+",ExpressionKind::Add},{"-",ExpressionKind::Subtract}}) {
                LemoPgExpr arithmetic{LEMO_PG_ARITHMETIC,0,0,0,2,entry.first,arguments};
                auto adapted=adapt_expression(arithmetic,"arithmetic");check(bool(adapted),error.message);
                const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto &expression=decoded.native_blocks.at(0).projections.at(0).expression;
                check(expression->kind==entry.second && expression->type==LogicalType{LogicalTypeId::BigInt} && expression->children.size()==2,"native arithmetic lost operator/type/arguments");
                arithmetic.children=1;auto unary=adapt_expression(arithmetic,"arithmetic");
                check(bool(unary)==(entry.second==ExpressionKind::Add || entry.second==ExpressionKind::Subtract),"native arithmetic unary arity");
            }
            return 0;
        }
        if (scenario == AdapterCase::TypedLiteralAndNullSignatures) {
            for(const auto &entry:std::vector<std::pair<uint32_t,const char *>>{
                {4,"2026-10-29"},{9,"00112233-4455-6677-8899-aabbccddeeff"},{10,"\\x00\\xff"},
                {11,"2026-10-29 12:34:56.123456"},{12,"24:00:00.000000"},{13,"2026-10-29 12:34:56.123456+00"}}) {
                LemoPgExpr typed{};typed.kind=entry.first==4?LEMO_PG_DATE:LEMO_PG_TEXT;typed.type=entry.first;typed.value=entry.second;
                auto adapted=adapt_expression(typed,"typed");check(bool(adapted),error.message);
                const auto decoded=decode_native_query(lemo_pg_plan_wire(adapted.get()));const auto &expression=decoded.native_blocks.at(0).projections.at(0).expression;
                check(expression->kind==ExpressionKind::Cast && unsigned(expression->type.kind)==entry.first &&
                    expression->children.at(0)->kind==ExpressionKind::TextLiteral && expression->children.at(0)->name==entry.second,"typed literal lost explicit cast/canonical bytes");
                typed.kind=LEMO_PG_NULL;typed.value=nullptr;auto null_value=adapt_expression(typed,"typed");
                check(bool(null_value) && lemo_pg_native_signature(lemo_pg_plan_wire(adapted.get()),null_value.get(),&error),"typed NULL changed cached signature");
            }
            return 0;
        }
        if (scenario == AdapterCase::DecimalTypmodSignature) {
            LemoPgExpr decimal{};decimal.kind=LEMO_PG_DECIMAL;decimal.type=1;decimal.precision=18;decimal.scale=4;decimal.value="123.4500";
            auto adapted=adapt_expression(decimal,"decimal");check(bool(adapted),error.message);
            check(decode_native_query(lemo_pg_plan_wire(adapted.get())).native_blocks.at(0).projections.at(0).expression->type==LogicalType{LogicalTypeId::Decimal,18,4},"fixed DECIMAL type changed");
            const std::string cached=lemo_pg_plan_wire(adapted.get());decimal.kind=LEMO_PG_NULL;decimal.value=nullptr;
            auto null_value=adapt_expression(decimal,"decimal");check(bool(null_value) && lemo_pg_native_signature(cached.c_str(),null_value.get(),&error),"DECIMAL NULL changed cached signature");
            return 0;
        }
        if (scenario == AdapterCase::MultiJoinTreeValidation) {
            const char *three_bindings[]={bindings[0],bindings[1],bindings[0]};
            auto third=id;third.relation=3;const LemoPgExpr *third_args[]={&right,&third};
            LemoPgExpr third_join{LEMO_PG_COMPARE,2,0,0,2,"=",third_args};
            LemoPgNativeJoin tree_nodes[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,1,&join},{3,0,0,0,nullptr},{0,3,4,3,&third_join}};
            LemoPgNativeInput tree_inputs[]={{1,0,2,"s1",source_fields.data()},{2,0,2,"s2",source_fields.data()},{3,0,2,"s3",source_fields.data()}};
            auto tree_block=joined;tree_block.inputs=3;tree_block.input=tree_inputs;tree_block.joins=tree_block.join_root=5;tree_block.join=tree_nodes;
            auto tree=q;tree.sources=3;tree.bindings=three_bindings;tree.native_block=&tree_block;
            Handle tree_plan(lemo_pg_adapt_native_query(&tree,&error),lemo_pg_plan_free);check(bool(tree_plan),error.message);
            const std::string tree_wire=lemo_pg_plan_wire(tree_plan.get());const auto tree_value=decode_native_query(tree_wire);
            check(tree_value.native_blocks.at(0).join_root==5 && tree_value.native_blocks.at(0).joins.at(2).kind==NativeJoinKind::Left &&
                tree_value.native_blocks.at(0).joins.at(4).kind==NativeJoinKind::Full && tree_value.native_blocks.at(0).projections.at(0).expression->nullable && encode_native_query(tree_value)==tree_wire,"native multi Join tree identity/roundtrip");
            check(lemo_pg_native_signature(tree_wire.c_str(),tree_plan.get(),&error),"multi Join signature rejected itself");
            tree_nodes[4].kind=0;
            Handle changed_tree(lemo_pg_adapt_native_query(&tree,&error),lemo_pg_plan_free);check(bool(changed_tree),error.message);
            check(!lemo_pg_native_signature(tree_wire.c_str(),changed_tree.get(),&error),"cached multi Join kind change accepted");
            tree_nodes[4].left=5;Handle cyclic_tree(lemo_pg_adapt_native_query(&tree,&error),lemo_pg_plan_free);check(!cyclic_tree,"cyclic native tree accepted");tree_nodes[4].left=3;
            tree_nodes[3].source=2;Handle duplicate_tree(lemo_pg_adapt_native_query(&tree,&error),lemo_pg_plan_free);check(!duplicate_tree,"duplicate native leaf accepted");
            return 0;
        }
        if (scenario == AdapterCase::ScopedCompositionAndWindows) {
            Handle binding(lemo_pg_binding(bindings[0],&error),lemo_pg_plan_free);check(bool(binding),error.message);
            const auto width=lemo_pg_field_count(binding.get());std::vector<LemoPgField> fields(width);
            for(uint32_t i=0;i<width;++i)check(lemo_pg_field(binding.get(),i,&fields[i]),"source field");
            LemoPgField output{1,5,0,0,1,"__pg_col_1"};LemoPgOutput target{"__pg_col_1",&id};
            LemoPgNativeInput input{1,0,width,"s1",fields.data()};LemoPgNativeJoin leaf{1,0,0,0,nullptr};
            LemoPgNativeBlock blocks[2]{};blocks[0].inputs=1;blocks[0].input=&input;blocks[0].joins=1;blocks[0].join_root=1;blocks[0].join=&leaf;blocks[0].outputs=1;blocks[0].schema=&output;blocks[0].target=&target;blocks[0].cte_mode=LEMO_PG_CTE_MATERIALIZED;
            LemoPgNativeInput derived{0,1,1,"s1",&output};blocks[1]=blocks[0];blocks[1].input=&derived;blocks[1].distinct=1;blocks[1].cte_mode=LEMO_PG_CTE_NONE;
            LemoPgQuery compose{};compose.sources=1;compose.bindings=bindings;compose.native_blocks=2;compose.native_root=2;compose.native_block=blocks;
            Handle value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(value),error.message);const std::string wire=lemo_pg_plan_wire(value.get());
            const auto source_plan = decode_native_query(wire);
            check(source_plan.native_blocks.size() == 2 && current_layout_roundtrips(source_plan) &&
                  lemo_pg_native_signature(wire.c_str(), value.get(), &error), "composition adapter identity/signature");
            blocks[0].parent=2;
            Handle lexical(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(lexical),error.message);
            const auto scoped=decode_native_query(lemo_pg_plan_wire(lexical.get()));
            check(scoped.native_blocks.at(0).parent==2 && scoped.native_blocks.at(0).materialized,
                "materialized CTE lexical ownership survives ABI adaptation without expression subqueries");
            blocks[0].cte_mode=LEMO_PG_CTE_ORDINARY;
            Handle ordinary(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(ordinary),error.message);
            const auto ordinary_plan=decode_native_query(lemo_pg_plan_wire(ordinary.get()));
            check(ordinary_plan.native_blocks.at(0).ordinary_cte && !ordinary_plan.native_blocks.at(0).materialized &&
                ordinary_plan.native_blocks.at(0).parent==2,"ordinary CTE preserves ownership without acquiring a fence");
            check(!lemo_pg_native_signature(lemo_pg_plan_wire(lexical.get()),ordinary.get(),&error),
                "cached CTE classification changed silently");
            blocks[0].cte_mode=LEMO_PG_CTE_MATERIALIZED;
            blocks[0].parent=0;
            blocks[1].distinct=0;Handle changed(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(changed),error.message);check(!lemo_pg_native_signature(wire.c_str(),changed.get(),&error),"cached DISTINCT changed silently");
            LemoPgNativeBlock set_blocks[3]{blocks[0],blocks[1],{}};
            set_blocks[1].distinct=0;set_blocks[2].left=1;set_blocks[2].right=2;set_blocks[2].outputs=1;set_blocks[2].schema=&output;
            auto set_compose=compose;set_compose.native_blocks=3;set_compose.native_root=3;set_compose.native_block=set_blocks;
            for(uint32_t kind=3;kind<=6;++kind) {
                set_blocks[2].kind=kind;Handle set_value(lemo_pg_adapt_native_query(&set_compose,&error),lemo_pg_plan_free);check(bool(set_value),error.message);
                const std::string set_wire=lemo_pg_plan_wire(set_value.get());const auto set_plan=decode_native_query(set_wire);
                check(unsigned(set_plan.native_blocks.back().kind)==kind && encode_native_query(set_plan)==set_wire,"native INTERSECT/EXCEPT ABI kind");
                set_blocks[2].kind=kind==6?3:kind+1;Handle changed_set(lemo_pg_adapt_native_query(&set_compose,&error),lemo_pg_plan_free);
                check(bool(changed_set) && !lemo_pg_native_signature(set_wire.c_str(),changed_set.get(),&error),"cached set operation changed silently");
            }
            set_blocks[2].kind=7;Handle invalid_set(lemo_pg_adapt_native_query(&set_compose,&error),lemo_pg_plan_free);check(!invalid_set,"unknown native set kind accepted");
            {
                LemoPgExpr aggregate_ref{LEMO_PG_NATIVE_AGGREGATE,0,0,1,0,nullptr,nullptr};
                const LemoPgExpr *arguments[]={&id};
                LemoPgExpr condition{LEMO_PG_IS_NOT_NULL,2,0,0,1,nullptr,arguments};
                LemoPgNativeAggregate aggregate{};aggregate.function="count";aggregate.type=0;aggregate.arguments=1;aggregate.argument=arguments;aggregate.distinct=1;aggregate.filter=&condition;
                LemoPgOutput aggregate_target{"__pg_col_1",&aggregate_ref};LemoPgField aggregate_output{1,0,0,0,1,"__pg_col_1"};
                auto aggregate_block=blocks[0];aggregate_block.aggregation=1;aggregate_block.aggregates=1;aggregate_block.aggregate=&aggregate;
                aggregate_block.target=&aggregate_target;aggregate_block.schema=&aggregate_output;
                auto aggregate_query=compose;aggregate_query.native_blocks=aggregate_query.native_root=1;aggregate_query.native_block=&aggregate_block;
                Handle aggregate_value(lemo_pg_adapt_native_query(&aggregate_query,&error),lemo_pg_plan_free);check(bool(aggregate_value),error.message);
                const std::string aggregate_wire=lemo_pg_plan_wire(aggregate_value.get());const auto aggregate_plan=decode_native_query(aggregate_wire);
                check(aggregate_plan.native_blocks.at(0).aggregates.size()==1 &&
                    aggregate_plan.native_blocks.at(0).aggregates.at(0).distinct && aggregate_plan.native_blocks.at(0).aggregates.at(0).filter &&
                    lemo_pg_native_signature(aggregate_wire.c_str(),aggregate_value.get(),&error),"native aggregate ABI/version/signature");
                {
                    const LemoPgExpr *pair_args[]={&id,&id};aggregate.arguments=2;aggregate.argument=pair_args;
                    for(const auto &name:{"count","regr_count"}){aggregate.function=name;Handle compatible(lemo_pg_adapt_native_query(&aggregate_query,&error),lemo_pg_plan_free);check(bool(compatible),error.message);check(current_layout_roundtrips(decode_native_query(lemo_pg_plan_wire(compatible.get()))),"native compatible count ABI version");}
                    aggregate.function="count";aggregate.arguments=1;aggregate.argument=arguments;
                }
                aggregate.distinct=0;Handle changed_aggregate(lemo_pg_adapt_native_query(&aggregate_query,&error),lemo_pg_plan_free);
                check(bool(changed_aggregate) && !lemo_pg_native_signature(aggregate_wire.c_str(),changed_aggregate.get(),&error),"cached aggregate DISTINCT changed silently");
                aggregate.distinct=1;aggregate.filter=nullptr;Handle changed_filter(lemo_pg_adapt_native_query(&aggregate_query,&error),lemo_pg_plan_free);
                check(bool(changed_filter) && !lemo_pg_native_signature(aggregate_wire.c_str(),changed_filter.get(),&error),"cached aggregate FILTER changed silently");
                aggregate.filter=&condition;aggregate_ref.slot=2;Handle bad_reference(lemo_pg_adapt_native_query(&aggregate_query,&error),lemo_pg_plan_free);check(!bad_reference,"unknown native aggregate reference accepted");
                aggregate_ref.slot=1;aggregate_block.filter=&aggregate_ref;Handle misplaced(lemo_pg_adapt_native_query(&aggregate_query,&error),lemo_pg_plan_free);check(!misplaced,"native aggregate reference accepted before grouping");
            }
            {
                const LemoPgExpr *group_args[]={&id};LemoPgExpr grouping{LEMO_PG_GROUPING,5,0,0,1,nullptr,group_args};
                LemoPgOutput target{"__pg_col_1",&grouping};LemoPgField output{1,5,0,0,0,"__pg_col_1"};
                auto grouping_block=blocks[0];grouping_block.aggregation=1;grouping_block.target=&target;grouping_block.schema=&output;grouping_block.groups=1;grouping_block.group=group_args;
                uint32_t sizes[]={1,0,1},key[]={0};const uint32_t *sets[]={key,nullptr,key};grouping_block.grouping_sets=3;grouping_block.grouping_set_sizes=sizes;grouping_block.grouping_set=sets;
                auto grouping_query=compose;grouping_query.native_blocks=grouping_query.native_root=1;grouping_query.native_block=&grouping_block;
                Handle value(lemo_pg_adapt_native_query(&grouping_query,&error),lemo_pg_plan_free);check(bool(value),error.message);auto wire=std::string(lemo_pg_plan_wire(value.get()));auto plan=decode_native_query(wire);
                check(plan.native_blocks.at(0).grouping_sets==std::vector<std::vector<uint32_t>>{{0},{},{0}},"native grouping sets ABI/version");
                grouping_block.grouping_sets=0;Handle ordinary(lemo_pg_adapt_native_query(&grouping_query,&error),lemo_pg_plan_free);check(bool(ordinary),error.message);
                check(!lemo_pg_native_signature(wire.c_str(),ordinary.get(),&error),"cached grouping sets changed silently");
                grouping_block.filter=&grouping;Handle invalid(lemo_pg_adapt_native_query(&grouping_query,&error),lemo_pg_plan_free);check(!invalid,"GROUPING accepted in WHERE");
            }
            LemoPgNativeWindow rank{};rank.function="row_number";rank.type=0;rank.start=0;rank.end=2;
            LemoPgExpr reference{LEMO_PG_WINDOW,0,0,1,0,nullptr,nullptr};LemoPgOutput rank_target{"__pg_col_1",&reference};LemoPgField rank_output{1,0,0,0,0,"__pg_col_1"};
            blocks[1].windows=1;blocks[1].window=&rank;blocks[1].target=&rank_target;blocks[1].schema=&rank_output;
            Handle window_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(window_value),error.message);
            const std::string window_wire=lemo_pg_plan_wire(window_value.get());check(current_layout_roundtrips(decode_native_query(window_wire)) && lemo_pg_native_signature(window_wire.c_str(),window_value.get(),&error),"native window ABI/signature");
            rank.function="dense_rank";Handle changed_window(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(changed_window),error.message);check(!lemo_pg_native_signature(window_wire.c_str(),changed_window.get(),&error),"cached window kind changed silently");
            rank.function="count_star";rank.start=1;rank.start_offset=2;Handle frame_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(frame_value),error.message);const std::string frame_wire=lemo_pg_plan_wire(frame_value.get());rank.start_offset=4;
            Handle changed_offset(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(changed_offset) && lemo_pg_native_signature(frame_wire.c_str(),changed_offset.get(),&error),"frame parameter value changed structural signature");
            {
                const auto saved_orders=rank.orders;const auto *saved_order=rank.order;
                LemoPgOrder typed_order{&id,0,0};rank.orders=1;rank.order=&typed_order;
                LemoPgExpr literal{LEMO_PG_INTEGER,5,0,0,0,"2",nullptr};const LemoPgExpr *args[]={&literal};
                LemoPgExpr offset{LEMO_PG_CAST,0,0,0,1,nullptr,args};rank.start_expression=&offset;rank.start_offset=0;
                Handle typed(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(typed),error.message);
                const std::string typed_wire=lemo_pg_plan_wire(typed.get());const auto decoded=decode_native_query(typed_wire);
                const auto &bound=decoded.native_blocks.at(1).windows.at(0);
                check(!bound.start_offset && bound.start_expression &&
                    bound.start_expression->kind==ExpressionKind::Cast && bound.start_expression->type==LogicalType{LogicalTypeId::BigInt} &&
                    bound.start_expression->children.at(0)->integer==2,"PG ROWS ABI retains the typed literal Cast expression carrier");
                literal.value="3";Handle changed(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);
                check(bool(changed) && lemo_pg_native_signature(typed_wire.c_str(),changed.get(),&error),"typed ROWS values retain the existing parameter signature contract");
                rank.frame_unit=2;Handle group(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(group),error.message);
                const auto grouped=decode_native_query(lemo_pg_plan_wire(group.get()));
                check(grouped.native_blocks.at(1).windows.at(0).frame_unit==NativeWindowFrameUnit::Groups &&
                    grouped.native_blocks.at(1).windows.at(0).start_expression && !lemo_pg_native_signature(typed_wire.c_str(),group.get(),&error),
                    "typed GROUPS retains its frame unit and cannot masquerade as the ROWS cache signature");
                const std::string group_wire=lemo_pg_plan_wire(group.get());literal.kind=LEMO_PG_NULL;literal.value=nullptr;
                Handle null_group(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(null_group),error.message);
                const auto null_query=decode_native_query(lemo_pg_plan_wire(null_group.get()));
                check(null_query.native_blocks.at(1).windows.at(0).start_expression && null_query.native_blocks.at(1).windows.at(0).start_expression->children.at(0)->kind==ExpressionKind::Null &&
                    lemo_pg_native_signature(group_wire.c_str(),null_group.get(),&error),"NULL GROUPS Cast stays in the ABI payload and preserves the existing parameter signature");
                rank.frame_unit=1;Handle null_range(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(null_range),error.message);
                const auto ranged=decode_native_query(lemo_pg_plan_wire(null_range.get()));
                check(ranged.native_blocks.at(1).windows.at(0).frame_unit==NativeWindowFrameUnit::Range &&
                    ranged.native_blocks.at(1).windows.at(0).start_expression &&
                    ranged.native_blocks.at(1).windows.at(0).start_expression->children.at(0)->kind==ExpressionKind::Null &&
                    !lemo_pg_native_signature(group_wire.c_str(),null_range.get(),&error),"NULL RANGE preserves its typed payload and distinct frame-unit signature");
                const std::string null_range_wire=lemo_pg_plan_wire(null_range.get());literal.kind=LEMO_PG_INTEGER;literal.value="3";
                Handle typed_range(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(typed_range),error.message);
                const auto numeric_range=decode_native_query(lemo_pg_plan_wire(typed_range.get()));
                check(numeric_range.native_blocks.at(1).windows.at(0).start_expression && numeric_range.native_blocks.at(1).windows.at(0).start_expression->type==LogicalType{LogicalTypeId::BigInt} &&
                    numeric_range.native_blocks.at(1).windows.at(0).start_expression->children.at(0)->integer==3 &&
                    lemo_pg_native_signature(null_range_wire.c_str(),typed_range.get(),&error),"numeric RANGE preserves the integer Cast carrier and its NULL parameter signature");
                offset.type=5;Handle changed_range_type(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(changed_range_type),error.message);
                check(!lemo_pg_native_signature(null_range_wire.c_str(),changed_range_type.get(),&error),"RANGE Cast target types remain part of its cache signature");offset.type=0;
                rank.frame_unit=0;rank.orders=saved_orders;rank.order=saved_order;
                rank.start_expression=nullptr;rank.start_offset=4;
            }
            LemoPgOrder window_order{&id,0,0};rank.orders=1;rank.order=&window_order;rank.frame_unit=2;rank.exclusion=3;
            Handle groups_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(groups_value),error.message);
            const std::string groups_wire=lemo_pg_plan_wire(groups_value.get());check(current_layout_roundtrips(decode_native_query(groups_wire)),"extended window ABI version");
            rank.start_offset=8;Handle groups_rebound(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(groups_rebound) && lemo_pg_native_signature(groups_wire.c_str(),groups_rebound.get(),&error),"GROUPS parameter changed structural signature");
            rank.exclusion=2;Handle groups_exclusion(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(groups_exclusion) && !lemo_pg_native_signature(groups_wire.c_str(),groups_exclusion.get(),&error),"EXCLUDE changed cached signature silently");
            rank.frame_unit=1;rank.start=0;rank.start_offset=0;Handle range_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(range_value),error.message);
            rank.function="percent_rank";rank.type=6;reference.type=6;rank_output.type=6;rank.frame_unit=0;rank.exclusion=0;
            Handle fractional_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(fractional_value),error.message);check(current_layout_roundtrips(decode_native_query(lemo_pg_plan_wire(fractional_value.get()))),"fractional ranking ABI version");
            {
                rank.function="lag";rank.type=0;reference.type=0;rank_output.type=0;const LemoPgExpr *args[]={&id,&id,&id};rank.arguments=3;rank.argument=args;
                Handle lag_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(lag_value),error.message);
                const auto lag_wire=std::string(lemo_pg_plan_wire(lag_value.get()));check(current_layout_roundtrips(decode_native_query(lag_wire)),"value window ABI version");
                rank.function="count";rank.arguments=1;const LemoPgExpr *condition_args[]={&id};LemoPgExpr condition{LEMO_PG_IS_NOT_NULL,2,0,0,1,nullptr,condition_args};rank.filter=&condition;
                Handle filtered(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(filtered),error.message);const auto filter_wire=std::string(lemo_pg_plan_wire(filtered.get()));check(decode_native_query(filter_wire).native_blocks.at(1).windows.at(0).filter!=nullptr,"window FILTER missing");
                rank.filter=nullptr;Handle unfiltered(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(unfiltered) && !lemo_pg_native_signature(filter_wire.c_str(),unfiltered.get(),&error),"window FILTER signature changed silently");
                rank.arguments=2;rank.argument=args;rank.filter=&condition;
                for(const auto &name:{"count","regr_count"}){rank.function=name;Handle compatible(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(compatible),error.message);check(current_layout_roundtrips(decode_native_query(lemo_pg_plan_wire(compatible.get()))),"native compatible window count ABI version");}
                rank.function="row_number";rank.arguments=0;rank.filter=&condition;Handle invalid_filter(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(!invalid_filter,"ranking FILTER accepted");rank.filter=nullptr;
            }
            {
                rank.function="count_star";rank.type=0;reference.type=0;rank_output.type=0;rank.arguments=0;rank.argument=nullptr;rank.frame_unit=1;rank.start=1;rank.end=2;rank.start_offset=0;
                LemoPgExpr lexeme{LEMO_PG_TEXT,3,0,0,0,"",nullptr};const LemoPgExpr *lexeme_args[]={&lexeme};LemoPgExpr numeric{LEMO_PG_SCALAR,1,0,0,1,"__lemo_native_range_numeric",lexeme_args};numeric.precision=38;rank.start_expression=&numeric;
                Handle range_template(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(range_template),error.message);const auto range_wire=std::string(lemo_pg_plan_wire(range_template.get()));check(current_layout_roundtrips(decode_native_query(range_wire)),"typed RANGE ABI version");
                for(const auto &value:{"1.500","0.125",""}){lexeme.value=value;Handle bound(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(bound) && lemo_pg_native_signature(range_wire.c_str(),bound.get(),&error),"numeric RANGE scale/NULL changed signature");}
                lexeme.value="100000000000000000000000000000000000000";Handle too_wide(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(!too_wide,"overwide numeric RANGE accepted");
                lexeme.value="NaN";Handle nonfinite(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(!nonfinite,"nonfinite numeric RANGE accepted");lexeme.value="1";
                rank.start_expression=nullptr;LemoPgCalendarOffset interval{};interval.months=1;interval.days=2;interval.micros=3;rank.start_calendar=&interval;
                Handle calendar_value(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(calendar_value),error.message);auto calendar_wire=std::string(lemo_pg_plan_wire(calendar_value.get()));
                const auto calendar_query=decode_native_query(calendar_wire);const auto &calendar=calendar_query.native_blocks.at(1).windows.at(0).start_calendar;
                check(calendar && calendar->months==1 && calendar->days==2 && calendar->micros==3,"calendar RANGE ABI preserves months, days and microseconds independently");
                interval.operation=1;interval.months=0;interval.days=0;interval.micros=0;
                Handle calendar_null(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(bool(calendar_null) && lemo_pg_native_signature(calendar_wire.c_str(),calendar_null.get(),&error),"calendar NULL changed signature");
                interval.operation=0;interval.infinity=1;Handle infinite(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(!infinite,"infinite interval RANGE accepted");
                rank.start_calendar=nullptr;rank.frame_unit=0;rank.start=0;
            }
            derived.query=2;Handle invalid(lemo_pg_adapt_native_query(&compose,&error),lemo_pg_plan_free);check(!invalid,"cyclic native scope accepted");
            return 0;
        }
        if (scenario == AdapterCase::AnalysisHandleIsolation) {
            LemoPgError analysis_error{};LemoPgExpr lexeme{LEMO_PG_TEXT,3,0,0,0,"1.250",nullptr};const LemoPgExpr *lexeme_args[]={&lexeme};LemoPgExpr numeric{LEMO_PG_SCALAR,1,0,0,1,"__lemo_native_analysis_numeric",lexeme_args};const LemoPgExpr *cells[]={&numeric};
            LemoPgField hint{1,1,0,0,1,"v"};uint32_t infer[]={0};LemoPgNativeInput input{};input.kind=1;input.fields=1;input.alias="v";input.schema=&hint;input.rows=1;input.values=cells;input.infer_numeric_columns=1;input.infer_numeric_column=infer;
            LemoPgExpr column{LEMO_PG_COLUMN,1,1,1,0,nullptr,nullptr};const LemoPgExpr *children[]={&column};LemoPgExpr observer{LEMO_PG_SCALAR,1,0,7,1,"__lemo_native_analysis_expression",children};LemoPgOutput target{"v",&observer};LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&hint;block.target=&target;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle analysis(lemo_pg_adapt_native_analysis(&query, &analysis_error), lemo_pg_plan_free);
            check(bool(analysis), analysis_error.message);
            const std::string wire = lemo_pg_plan_wire(analysis.get());
            const auto request = decode_native_analysis(wire);
            check(request.query.native_analysis_only && current_layout_roundtrips(request.query) &&
                  request.projections.empty() && lemo_pg_field_count(analysis.get()) == 0,
                  "VALUES analysis must retain the scoped graph without executable fields");
            const auto &values = request.query.native_blocks.at(0).inputs.at(0);
            const auto &cell = values.rows.at(0).at(0);
            check(values.kind == NativeQueryInputKind::Values && values.schema.at(0).type == pg_numeric_family &&
                  values.infer_numeric_columns == std::vector<uint32_t>{0} &&
                  cell->name == "__lemo_native_analysis_numeric" && cell->children.at(0)->name == "1.250",
                  "VALUES lost its pending column or exact numeric cell");
            LemoPgField hidden{};
            check(!lemo_pg_field(analysis.get(),0,&hidden),"analysis handle exposed executable field");
            check(!lemo_pg_native_signature(native_wire.c_str(),analysis.get(),&analysis_error) &&
                !strcmp(analysis_error.sqlstate,"0A000"),"analysis handle accepted by executable signature check");
            Handle decoded(lemo_pg_decode_plan(wire.c_str(), &analysis_error), lemo_pg_plan_free);
            check(!decoded, "analysis request accepted by executable decoder");

            // Freeze the column first so an unresolved declaration cannot mask
            // failures at the inference and observer boundaries.
            hint.precision = column.precision = observer.precision = 4;
            hint.scale = column.scale = observer.scale = 3;
            const LemoPgExpr *operand[] = {&numeric};
            LemoPgExpr cast{LEMO_PG_CAST, 1, 0, 0, 1, nullptr, operand, 4, 3};
            cells[0] = &cast;
            target.expression = &column;
            Handle pending(lemo_pg_adapt_native_query(&query, &analysis_error), lemo_pg_plan_free);
            check(!pending, "execution accepted analysis-only VALUES inference");
            input.infer_numeric_columns = 0;
            input.infer_numeric_column = nullptr;
            target.expression = &observer;
            Handle observed(lemo_pg_adapt_native_query(&query, &analysis_error), lemo_pg_plan_free);
            check(!observed, "execution accepted an analysis observer");
            target.expression = &column;
            Handle executable(lemo_pg_adapt_native_query(&query, &analysis_error), lemo_pg_plan_free);
            check(bool(executable), analysis_error.message);
            const auto fixed = decode_native_query(lemo_pg_plan_wire(executable.get()));
            const auto &bound = fixed.native_blocks.at(0).inputs.at(0);
            check(!fixed.native_analysis_only && current_layout_roundtrips(fixed) &&
                  bound.infer_numeric_columns.empty() && bound.rows.at(0).at(0)->kind == ExpressionKind::Cast &&
                  bound.schema.at(0).type == LogicalType{LogicalTypeId::Decimal, 4, 3},
                  "execution lost the fixed VALUES declaration or cell cast");
            NativeAnalysisResult result{{{"v",{0,"DECIMAL(4,3)",LogicalType{LogicalTypeId::Decimal,4,3}}}},{{7,"HUGEINT",{}}}};const auto response=encode_native_analysis_result(result);std::unique_ptr<void,decltype(&lemo_pg_native_analysis_result_free)> output(lemo_pg_native_analysis_result(response.c_str(),&analysis_error),lemo_pg_native_analysis_result_free);check(bool(output),analysis_error.message);
            const char *kernel=nullptr;int public_type=0;LemoPgField field{};check(lemo_pg_native_analysis_field(output.get(),0,&field,&kernel,&public_type) && public_type && field.precision==4 && field.scale==3 && std::string(kernel)=="DECIMAL(4,3)","analysis field ABI");check(lemo_pg_native_analysis_expression(output.get(),0,&field,&kernel,&public_type) && !public_type && field.id==7 && std::string(kernel)=="HUGEINT","analysis nonpublic expression ABI");
            return 0;
        }
        if (scenario == AdapterCase::CompactIntegerCarriers) {
            // Fixed lossless PG carriers, independent of the adapter's widening helper.
            const std::vector<std::pair<LogicalTypeId,LogicalType>> carriers{
                {LogicalTypeId::TinyInt,{LogicalTypeId::SmallInt}},
                {LogicalTypeId::UTinyInt,{LogicalTypeId::SmallInt}},
                {LogicalTypeId::USmallInt,{LogicalTypeId::Integer}},
                {LogicalTypeId::UInteger,{LogicalTypeId::BigInt}},
                {LogicalTypeId::UBigInt,{LogicalTypeId::Decimal,20,0}}};
            for(const auto &entry:carriers) {
                const auto kind=entry.first;
                const LogicalType source_type{kind},carrier=entry.second;
                const auto source_wire=encode_source_binding(source_binding("compact",TableDefinition({},{{1,"v",source_type,true}})));
                const char *sources[]={source_wire.c_str()};
                LemoPgField physical{1,unsigned(kind),0,0,1,"v"};
                LemoPgField output{1,unsigned(carrier.kind),carrier.precision,carrier.scale,1,"v"};
                LemoPgExpr column{LEMO_PG_COLUMN,unsigned(carrier.kind),1,1,0,nullptr,nullptr};
                column.precision=carrier.precision;column.scale=carrier.scale;
                LemoPgOutput projection{"v",&column};LemoPgNativeInput input{1,0,1,"s1",&physical};
                LemoPgNativeJoin leaf{1,0,0,0,nullptr};LemoPgNativeBlock block{};
                block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;
                block.outputs=1;block.schema=&output;block.target=&projection;
                LemoPgQuery query{};query.sources=1;query.bindings=sources;
                query.native_blocks=query.native_root=1;query.native_block=&block;
                Handle value(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(value),error.message);
                const auto decoded=decode_native_query(lemo_pg_plan_wire(value.get()));
                const auto &expression=decoded.native_blocks.at(0).projections.at(0).expression;
                check(expression->kind==ExpressionKind::Cast && expression->type==carrier &&
                    expression->children.at(0)->type==source_type && decoded.relational->relations.at(0).definition.schema.at(0).type==source_type,
                    "compact source lost its lossless PG carrier cast");
                block.schema=&physical;
                Handle invalid(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
                check(!invalid,"executable projection accepted a conflicting public Schema");
                Handle analysis(lemo_pg_adapt_native_analysis(&query,&error),lemo_pg_plan_free);
                check(bool(analysis),error.message);
            }
            return 0;
        }
        if (scenario == AdapterCase::ValuesAndDistinctOnSignatures) {
            LemoPgExpr one{LEMO_PG_INTEGER,0,0,0,0,"1",nullptr};
            const LemoPgExpr *cells[]={&one,&one};LemoPgField hint{1,0,0,0,1,"v"};
            LemoPgNativeInput input{};input.kind=1;input.fields=1;input.alias="s1";input.schema=&hint;input.rows=1;input.values=cells;
            LemoPgExpr column{LEMO_PG_COLUMN,0,1,1,0,nullptr,nullptr};
            const LemoPgExpr *sum_args[]={&column,&one};LemoPgExpr sum{LEMO_PG_ARITHMETIC,0,0,0,2,"+",sum_args};
            const LemoPgExpr *keys[]={&sum,&column};LemoPgOutput target{"v",&column};LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;
            block.outputs=1;block.schema=&hint;block.target=&target;block.distinct_on=1;block.distinct_on_expression=keys;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle cached(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(cached),error.message);
            const std::string wire=lemo_pg_plan_wire(cached.get());
            one.value="2";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),"VALUES/DISTINCT ON parameter values changed cached structure");
            block.distinct_on=2;Handle more_keys(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(more_keys) && !lemo_pg_native_signature(wire.c_str(),more_keys.get(),&error),"cached DISTINCT ON key count changed silently");
            block.distinct_on=1;keys[0]=&column;Handle other_key(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(other_key) && !lemo_pg_native_signature(wire.c_str(),other_key.get(),&error),"cached DISTINCT ON key structure changed silently");
            keys[0]=&sum;input.rows=2;Handle more_rows(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(more_rows) && !lemo_pg_native_signature(wire.c_str(),more_rows.get(),&error),"cached VALUES row count changed silently");
            // Fixed numeric parameters export typed NULL during validation,
            // then literal text under the same explicit DECIMAL cast at Bind.
            input.rows=1;hint.type=column.type=1;hint.precision=column.precision=8;hint.scale=column.scale=3;
            LemoPgExpr numeric_null{LEMO_PG_NULL,1,0,0,0,nullptr,nullptr};numeric_null.precision=8;numeric_null.scale=3;
            const LemoPgExpr *cast_args[]={&numeric_null};LemoPgExpr fixed_cast{LEMO_PG_CAST,1,0,0,1,nullptr,cast_args};fixed_cast.precision=8;fixed_cast.scale=3;
            cells[0]=&fixed_cast;block.distinct_on=0;
            Handle numeric_cached(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(numeric_cached),error.message);
            const std::string numeric_wire=lemo_pg_plan_wire(numeric_cached.get());
            LemoPgExpr numeric_value{LEMO_PG_DECIMAL,1,0,0,0,"1.250",nullptr};numeric_value.precision=8;numeric_value.scale=3;cast_args[0]=&numeric_value;
            Handle numeric_bound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(numeric_bound) && lemo_pg_native_signature(numeric_wire.c_str(),numeric_bound.get(),&error),"fixed numeric parameter literal carrier changed cached signature");
            fixed_cast.scale=2;Handle numeric_changed(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(numeric_changed) && !lemo_pg_native_signature(numeric_wire.c_str(),numeric_changed.get(),&error),"changed fixed numeric boundary escaped cached signature");
            hint.type=column.type=0;hint.precision=column.precision=hint.scale=column.scale=0;block.distinct_on=1;
            input.rows=1;const LemoPgExpr *cell_args[]={&one,&one};LemoPgExpr computed_cell{LEMO_PG_ARITHMETIC,0,0,0,2,"+",cell_args};cells[0]=&computed_cell;
            Handle computed(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(computed) && !lemo_pg_native_signature(wire.c_str(),computed.get(),&error),"cached VALUES cell structure changed silently");
            return 0;
        }
        if (scenario == AdapterCase::LexicalSubqueryValidation) {
            LemoPgExpr one{LEMO_PG_INTEGER,0,0,0,0,"1",nullptr};const LemoPgExpr *cells[]={&one};LemoPgField number{1,0,0,0,1,"v"},boolean{1,2,0,0,1,"v"};
            LemoPgNativeInput input{};input.kind=1;input.fields=1;input.alias="s1";input.schema=&number;input.rows=1;input.values=cells;
            LemoPgNativeJoin leaf{};leaf.source=1;LemoPgExpr column{LEMO_PG_COLUMN,0,1,1,0,nullptr,nullptr};LemoPgOutput rhs_target{"v",&column};
            LemoPgNativeBlock blocks[2]{};blocks[0].inputs=1;blocks[0].input=&input;blocks[0].joins=blocks[0].join_root=1;blocks[0].join=&leaf;blocks[0].outputs=1;blocks[0].schema=&number;blocks[0].target=&rhs_target;blocks[0].parent=2;
            LemoPgExpr reference{LEMO_PG_SCALAR,0,0,1,0,"__lemo_native_subquery",nullptr};LemoPgOutput target{"v",&reference};
            LemoPgNativeSubquery subquery{};subquery.query=1;
            blocks[1].outputs=1;blocks[1].schema=&number;blocks[1].target=&target;blocks[1].subqueries=1;blocks[1].subquery=&subquery;
            LemoPgQuery query{};query.native_blocks=query.native_root=2;query.native_block=blocks;
            Handle scalar(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(scalar),error.message);
            const auto plan=decode_native_query(lemo_pg_plan_wire(scalar.get()));check(plan.native_blocks.at(0).parent==2 && plan.native_blocks.at(1).subqueries.size()==1,"native lexical scalar ABI/codec");
            TableDefinition scoped_target;scoped_target.schema=statement_query_schema(plan);scoped_target.snapshot=target_table.snapshot;
            const auto scoped_binding=encode_source_binding(source_binding("native_orders",scoped_target));
            Handle scoped_insert(lemo_pg_insert_plan(lemo_pg_plan_wire(scalar.get()),scoped_binding.c_str(),nullptr,&error),lemo_pg_plan_free);check(bool(scoped_insert),error.message);
            const auto scoped_statement=decode_statement(lemo_pg_plan_wire(scoped_insert.get()));check(scoped_statement.query.native_root==2 && scoped_statement.query.native_blocks.size()==2 && statement_query_schema(scoped_statement.query)==statement_query_schema(plan),"scoped native INSERT lost root schema");
            subquery.kind=1;reference.type=2;blocks[1].schema=&boolean;Handle exists(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(exists),error.message);
            LemoPgExpr rhs_column{LEMO_PG_SCALAR,0,0,1,0,"__lemo_native_subquery_column",nullptr};const LemoPgExpr *predicate_args[]={&one,&rhs_column};LemoPgExpr predicate{LEMO_PG_COMPARE,2,0,0,2,"=",predicate_args};
            subquery.kind=2;subquery.test=&predicate;Handle any(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(any),error.message);
            const std::string any_wire=lemo_pg_plan_wire(any.get());one.value="2";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(rebound) && lemo_pg_native_signature(any_wire.c_str(),rebound.get(),&error),"quantified parameter value changed cached signature");
            subquery.kind=3;Handle all(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(all) && !lemo_pg_native_signature(any_wire.c_str(),all.get(),&error),"ANY/ALL semantics changed cached signature silently");
            blocks[1].inputs=1;blocks[1].input=&input;blocks[1].joins=blocks[1].join_root=1;blocks[1].join=&leaf;
            const LemoPgExpr *outer_args[]={&column};LemoPgExpr outer{LEMO_PG_SCALAR,0,0,1,1,"__lemo_native_outer_ref",outer_args};const LemoPgExpr *correlation_args[]={&column,&outer};LemoPgExpr correlation{LEMO_PG_COMPARE,2,0,0,2,"=",correlation_args};blocks[0].filter=&correlation;
            Handle correlated(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(correlated),error.message);
            outer.slot=2;Handle invalid(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!invalid,"invalid lexical outer depth accepted by ABI");
            return 0;
        }
        if (scenario == AdapterCase::ExpressionProjectionSignature) {
            LemoPgExpr add{LEMO_PG_ARITHMETIC,0,0,0,2,"+",join_args};
            LemoPgOutput expressions[]={{"sum",&add},{"id",&id}};LemoPgField expression_schema[]={{1,0,0,0,1,"sum"},{2,5,0,0,1,"id"}};
            auto expression_block=joined;expression_block.target=expressions;expression_block.schema=expression_schema;
            auto extended=q;extended.native_block=&expression_block;
            Handle expression_plan(lemo_pg_adapt_native_query(&extended,&error),lemo_pg_plan_free);check(bool(expression_plan),error.message);
            check(decode_native_query(lemo_pg_plan_wire(expression_plan.get())).native_blocks.at(0).projections.at(0).expression->kind==ExpressionKind::Add,"native expression projection missing");
            check(!lemo_pg_native_signature(native_wire.c_str(),expression_plan.get(),&error),"native Describe signature changed silently");
            return 0;
        }
        if (scenario == AdapterCase::InsertSourceAndTargetEnvelope) {
            TableDefinition native_target=target_table;native_target.schema=statement_query_schema(native_value);
            const auto target_wire=encode_source_binding(source_binding("native_orders",native_target));
            Handle inserted_native(lemo_pg_insert_plan(native_wire.c_str(),target_wire.c_str(),nullptr,&error),lemo_pg_plan_free);
            check(bool(inserted_native) && lemo_pg_field_count(inserted_native.get())==0,"native INSERT exposed result rows");
            const std::string wire=lemo_pg_plan_wire(inserted_native.get());const auto inserted_statement=decode_statement(wire);
            check(inserted_statement.insert_target && encode_native_query(inserted_statement.query)==native_wire && encode_statement(inserted_statement)==wire,"native INSERT statement changed source/target envelope");
            Handle decoded(lemo_pg_decode_plan(wire.c_str(),&error),lemo_pg_plan_free);check(bool(decoded) && !lemo_pg_field_count(decoded.get()),"native INSERT decode exposed source schema");
            Handle unversioned(lemo_pg_insert_plan(native_wire.c_str(),seed.c_str(),nullptr,&error),lemo_pg_plan_free);check(!unversioned,"native INSERT accepted nonfixed target");
            native_target.schema.at(0).type={LogicalTypeId::BigInt};const auto incompatible=encode_source_binding(source_binding("native_orders",native_target));
            Handle mismatch(lemo_pg_insert_plan(native_wire.c_str(),incompatible.c_str(),nullptr,&error),lemo_pg_plan_free);check(!mismatch,"native INSERT accepted mismatched target type");
            return 0;
        }
        if (scenario == AdapterCase::GeneratorAndProjectSetControls) {
            LemoPgExpr start{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr},end{LEMO_PG_INTEGER,5,0,0,0,"3",nullptr},step{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr};
            LemoPgNativeGenerator generator{5,&start,&end,&step,0};LemoPgField field{1,5,0,0,0,"v"};
            LemoPgNativeInput input{};input.kind=2;input.fields=1;input.alias="s1";input.schema=&field;input.generator=&generator;
            LemoPgNativeJoin leaf{};leaf.source=1;LemoPgExpr column{LEMO_PG_COLUMN,5,1,1,0,nullptr,nullptr};LemoPgOutput output{"v",&column};
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&field;block.target=&output;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle from(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(from),error.message);const std::string wire=lemo_pg_plan_wire(from.get());
            const auto plan=decode_native_query(wire);check(plan.native_blocks.at(0).inputs.at(0).generator && encode_native_query(plan)==wire,"native generator ABI/codec lost bounds");
            start.kind=LEMO_PG_NULL;start.value=nullptr;Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),"generator NULL parameter changed signature");start.kind=LEMO_PG_INTEGER;start.value="1";
            LemoPgField ordinal_fields[]={{1,5,0,0,0,"v"},{2,0,0,0,0,"n"}};generator.ordinality=1;input.fields=2;input.schema=ordinal_fields;
            Handle ordinality(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(ordinality),error.message);generator.ordinality=0;input.fields=1;input.schema=&field;
            generator.type=6;Handle bad_type(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!bad_type,"floating generator ABI accepted");generator.type=5;
            const LemoPgExpr *args[]={&start,&end};LemoPgExpr arithmetic{LEMO_PG_ARITHMETIC,5,0,0,2,"+",args};generator.start=&arithmetic;
            Handle computed(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(computed),error.message);
            const std::string computed_wire=lemo_pg_plan_wire(computed.get());check(decode_native_query(computed_wire).native_blocks.at(0).inputs.at(0).generator.value().start->kind==ExpressionKind::Add,"fixed arithmetic control was not retained");
            arithmetic.value="*";Handle changed_operator(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(changed_operator) && !lemo_pg_native_signature(computed_wire.c_str(),changed_operator.get(),&error),"cached generator operator changed silently");
            arithmetic.value="/";Handle bad_argument(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!bad_argument,"generator integer division was admitted");generator.start=&start;
            const LemoPgExpr *scalar_args[]={&end};LemoPgExpr absolute{LEMO_PG_SCALAR,5,0,0,1,"abs",scalar_args};generator.end=&absolute;
            Handle scalar_control(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(scalar_control),error.message);
            const std::string scalar_wire=lemo_pg_plan_wire(scalar_control.get());check(decode_native_query(scalar_wire).native_blocks.at(0).inputs.at(0).generator.value().end->name=="abs","fixed scalar argument lost its canonical function");
            absolute.value="random";Handle volatile_control(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!volatile_control,"unknown generator function accepted");generator.end=&end;
            LemoPgNativeProjectSet set{generator,3};LemoPgExpr generated{LEMO_PG_SCALAR,5,0,1,0,"__lemo_native_series_value",nullptr};output.expression=&generated;block.inputs=0;block.input=nullptr;block.joins=block.join_root=0;block.join=nullptr;block.project_set=&set;
            Handle project(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(project),error.message);const auto project_wire=std::string(lemo_pg_plan_wire(project.get()));check(decode_native_query(project_wire).native_blocks.at(0).project_set.value().phase==NativeQueryProjectSetPhase::AfterOrder,"ProjectSet late phase lost");
            set.phase=2;Handle early(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(early) && !lemo_pg_native_signature(project_wire.c_str(),early.get(),&error),"ProjectSet phase changed cache signature silently");set.phase=4;Handle invalid_phase(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!invalid_phase,"invalid ProjectSet phase accepted");set.phase=3;
            const LemoPgExpr *wrapped_args[]={&generated,&start};LemoPgExpr wrapped{LEMO_PG_ARITHMETIC,5,0,0,2,"+",wrapped_args};output.expression=&wrapped;
            Handle wrapped_value(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(wrapped_value),error.message);check(decode_native_query(lemo_pg_plan_wire(wrapped_value.get())).native_blocks.at(0).projections.at(0).expression->kind==ExpressionKind::Add,"wrapped single SRF lost scalar consumer");output.expression=&generated;
            block.project_set=nullptr;Handle unbound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!unbound,"unbound ProjectSet marker accepted");
            bool trailing=false;try{decode_native_query(wire+" trailing");}catch(const std::exception &){trailing=true;}check(trailing,"generator codec accepted trailing data");
            return 0;
        }
        // Terminal, grouping and outer-Join contracts use the production block ABI.
        LemoPgOutput single_output{"id",&id};LemoPgField single_schema{1,5,0,0,1,"id"};
        auto single_block=joined;single_block.inputs=1;single_block.joins=single_block.join_root=1;
        single_block.outputs=1;single_block.target=&single_output;single_block.schema=&single_schema;
        auto single=q;single.sources=1;single.native_block=&single_block;
        Handle single_plan(lemo_pg_adapt_native_query(&single,&error),lemo_pg_plan_free);check(bool(single_plan),error.message);
        const std::string single_wire=lemo_pg_plan_wire(single_plan.get());
        check(!lemo_pg_native_signature(single_wire.c_str(),native.get(),&error),"same source name hid Join signature change");
        LemoPgOrder orders[]={{&id,1,1},{&right,0,0}};
        if (scenario == AdapterCase::TerminalOrderingAndSlice) {
            auto ordered_block=single_block;ordered_block.orders=1;ordered_block.order=orders;
            ordered_block.has_slice=ordered_block.has_limit=1;ordered_block.limit=7;ordered_block.offset=2;
            auto ordered=single;ordered.native_block=&ordered_block;
            Handle ordered_plan(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);check(bool(ordered_plan),error.message);
            const std::string ordered_wire=lemo_pg_plan_wire(ordered_plan.get());
            const auto ordered_value=decode_native_query(ordered_wire);const auto &terminal=ordered_value.native_blocks.at(0);
            check(terminal.order.size()==1 && terminal.order.at(0).descending && terminal.order.at(0).nulls_first && terminal.limit==7 && terminal.offset==2,"terminal metadata lost");
            ordered_block.with_ties=1;
            Handle tied_plan(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);check(bool(tied_plan),error.message);
            const auto tied_value=decode_native_query(lemo_pg_plan_wire(tied_plan.get()));
            check(tied_value.native_blocks.at(0).with_ties,"WITH TIES flag lost");
            ordered_block.with_ties=2;
            Handle invalid_ties(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);check(!invalid_ties,"invalid block WITH TIES marker accepted");
            ordered_block.with_ties=0;
            const auto saved_outputs=ordered_block.outputs;ordered_block.outputs=0;
            Handle zero_outputs(lemo_pg_adapt_native_query(&ordered, &error), lemo_pg_plan_free);
            check(bool(zero_outputs), error.message);
            const auto zero_value = decode_native_query(lemo_pg_plan_wire(zero_outputs.get()));
            const auto &zero_terminal = zero_value.native_blocks.at(0);
            check(zero_terminal.output_schema.empty() && zero_terminal.projections.empty() &&
                zero_terminal.order.size() == 1 && zero_terminal.limit == 7 && zero_terminal.offset == 2 &&
                !lemo_pg_native_signature(ordered_wire.c_str(), zero_outputs.get(), &error),
                "zero-column root retains hidden ordering and cannot change a cached one-column signature");
            ordered_block.outputs = saved_outputs;
            ordered_block.has_limit=0;ordered_block.limit=ordered_block.offset=0;
            Handle unlimited(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);check(bool(unlimited) && lemo_pg_native_signature(ordered_wire.c_str(),unlimited.get(),&error),"NULL limit changed cached signature");
            orders[0].descending=0;Handle direction(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);
            check(bool(direction) && !lemo_pg_native_signature(ordered_wire.c_str(),direction.get(),&error),"order direction escaped signature");orders[0].descending=1;
            ordered_block.has_slice=0;ordered_block.offset=1;
            Handle no_slice(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);check(!no_slice,"slice without context accepted");
            ordered_block.has_slice=1;ordered_block.offset=UINT64_MAX;
            Handle oversized(lemo_pg_adapt_native_query(&ordered,&error),lemo_pg_plan_free);check(!oversized,"oversized slice accepted");
            return 0;
        }
        if (scenario == AdapterCase::SliceExpressionValidation) {
            auto expression_block=single_block;expression_block.has_slice=1;
            LemoPgExpr left{};left.kind=LEMO_PG_INTEGER;left.type=0;left.value="2";
            LemoPgExpr right=left;right.value="3";const LemoPgExpr *children[]={&left,&right};
            LemoPgExpr sum{};sum.kind=LEMO_PG_ARITHMETIC;sum.value="+";sum.type=0;sum.children=2;sum.args=children;
            LemoPgExpr null_count{};null_count.kind=LEMO_PG_NULL;null_count.type=0;
            expression_block.limit_expression=&sum;expression_block.offset_expression=&null_count;
            auto expression_query=single;expression_query.native_block=&expression_block;
            Handle adapted(lemo_pg_adapt_native_query(&expression_query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto expression_wire=std::string(lemo_pg_plan_wire(adapted.get()));
            const auto value=decode_native_query(expression_wire);check(value.native_blocks.at(0).limit_expression && value.native_blocks.at(0).offset_expression &&
                value.native_blocks.at(0).limit_expression->kind==ExpressionKind::Add &&
                value.native_blocks.at(0).offset_expression->kind==ExpressionKind::Null,"v25 ABI lost count expression/NULL identity");
            right.value="8";Handle rebound(lemo_pg_adapt_native_query(&expression_query,&error),lemo_pg_plan_free);check(bool(rebound),error.message);
            check(lemo_pg_native_signature(expression_wire.c_str(),rebound.get(),&error),error.message);
            sum.value="*";Handle changed(lemo_pg_adapt_native_query(&expression_query,&error),lemo_pg_plan_free);check(bool(changed),error.message);
            check(!lemo_pg_native_signature(expression_wire.c_str(),changed.get(),&error),"cached count allowed a computation change");sum.kind=LEMO_PG_ARITHMETIC;sum.value="+";
            expression_block.has_limit=1;expression_block.limit=1;Handle duplicate(lemo_pg_adapt_native_query(&expression_query,&error),lemo_pg_plan_free);
            check(!duplicate,"count ABI accepted two authorities");expression_block.has_limit=0;
            expression_block.offset=1;Handle duplicate_offset(lemo_pg_adapt_native_query(&expression_query,&error),lemo_pg_plan_free);check(!duplicate_offset,"offset ABI accepted two authorities");expression_block.offset=0;
            expression_block.limit_expression=&id;Handle input_count(lemo_pg_adapt_native_query(&expression_query,&error),lemo_pg_plan_free);check(!input_count,"count ABI accepted owner-row dependence");
            return 0;
        }
        if (scenario == AdapterCase::RecursiveOwnerValidation) {
            LemoPgField field{1,0,0,0,1,"n"};
            LemoPgExpr one{};one.kind=LEMO_PG_INTEGER;one.type=0;one.value="1";
            LemoPgExpr column{};column.kind=LEMO_PG_COLUMN;column.type=0;column.relation=1;column.slot=1;
            const LemoPgExpr *args[]={&column,&one};LemoPgExpr sum{};sum.kind=LEMO_PG_ARITHMETIC;sum.type=0;sum.value="+";sum.children=2;sum.args=args;
            LemoPgOutput seed{"n",&one},next{"n",&sum},result{"n",&column};
            LemoPgNativeInput work{};work.kind=3;work.loop=3;work.alias="work";work.fields=1;work.schema=&field;
            LemoPgNativeInput use{};use.query=3;use.alias="out";use.fields=1;use.schema=&field;
            LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgNativeBlock blocks[4]{};
            for(auto &block:blocks){block.outputs=1;block.schema=&field;}
            blocks[0].parent=3;blocks[0].target=&seed;
            blocks[1].parent=3;blocks[1].inputs=1;blocks[1].input=&work;blocks[1].joins=blocks[1].join_root=1;blocks[1].join=&leaf;blocks[1].target=&next;
            blocks[2].kind=1;blocks[2].left=1;blocks[2].right=2;blocks[2].recursive=1;blocks[2].cte_mode=LEMO_PG_CTE_MATERIALIZED;blocks[2].parent=4;
            blocks[3].inputs=1;blocks[3].input=&use;blocks[3].joins=blocks[3].join_root=1;blocks[3].join=&leaf;blocks[3].target=&result;
            LemoPgQuery recursive{};recursive.native_blocks=recursive.native_root=4;recursive.native_block=blocks;
            Handle adapted(lemo_pg_adapt_native_query(&recursive,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const auto wire=std::string(lemo_pg_plan_wire(adapted.get()));const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks.at(2).recursive && decoded.native_blocks.at(1).inputs.at(0).loop==3,
                "recursive ABI retains symbolic owner rather than a query cycle");
            one.value="2";Handle rebound(lemo_pg_adapt_native_query(&recursive,&error),lemo_pg_plan_free);check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),error.message);
            blocks[2].recursive=2;Handle invalid(lemo_pg_adapt_native_query(&recursive,&error),lemo_pg_plan_free);check(!invalid,"recursive ABI accepted a bad marker");blocks[2].recursive=1;
            work.loop=4;Handle owner(lemo_pg_adapt_native_query(&recursive,&error),lemo_pg_plan_free);check(!owner,"recursive ABI accepted another owner");
            return 0;
        }
        if (scenario == AdapterCase::RepeatableSampleSignature) {
            LemoPgExpr percentage{LEMO_PG_INTEGER,0,0,0,0,"25",nullptr},seed_value{LEMO_PG_INTEGER,0,0,0,0,"42",nullptr};
            LemoPgNativeSample sample{1,&percentage,&seed_value};
            LemoPgNativeInput input{};input.source=1;input.alias="s";input.fields=source_fields.size();input.schema=source_fields.data();input.sample=&sample;
            LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgField output{1,5,0,0,0,"id"};LemoPgOutput target{"id",&id};
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&output;block.target=&target;
            LemoPgQuery query{};query.sources=1;query.bindings=bindings;query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const std::string wire=lemo_pg_plan_wire(adapted.get());const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks.at(0).inputs.at(0).sample.value().repeatable &&
                decoded.native_blocks.at(0).inputs.at(0).sample.value().repeatable->integer==42,"sample ABI retains explicit seed");
            percentage.value="50";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),error.message);
            sample.repeatable=nullptr;Handle unseeded(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(unseeded) && !lemo_pg_native_signature(wire.c_str(),unseeded.get(),&error),"seed presence must be part of cached signature");
            sample.method=2;Handle invalid(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!invalid,"custom/SYSTEM sampling method accepted");
            return 0;
        }
        if (scenario == AdapterCase::RowProjectSetSourceIdentity) {
            LemoPgExpr one{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr},generated{LEMO_PG_SCALAR,5,0,1,0,"__lemo_native_series_value",nullptr};
            LemoPgNativeGenerator generator{5,&one,&id,&one,0};LemoPgNativeProjectSet set{generator,2};
            LemoPgNativeInput input{};input.source=1;input.alias="s";input.fields=source_fields.size();input.schema=source_fields.data();
            LemoPgNativeJoin leaf{};leaf.source=1;LemoPgField output{1,5,0,0,0,"v"};LemoPgOutput target{"v",&generated};
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=1;block.schema=&output;block.target=&target;block.project_set=&set;
            LemoPgQuery query{};query.sources=1;query.bindings=bindings;query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle handle(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(handle),error.message);
            const std::string wire=lemo_pg_plan_wire(handle.get());auto decoded=decode_native_query(wire);
            check(decoded.native_blocks.at(0).project_set.value().generator.end->kind==ExpressionKind::Column,"row ProjectSet ABI retains source identity");
            one.value="2";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),error.message);
            const LemoPgExpr *args[]{&id};
            LemoPgExpr negative{LEMO_PG_ARITHMETIC, 5, 0, 0, 1, "-", args};
            set.generator.start = &negative;
            Handle analysis(lemo_pg_adapt_native_analysis(&query, &error), lemo_pg_plan_free);
            check(bool(analysis), error.message);
            auto request = decode_native_analysis(lemo_pg_plan_wire(analysis.get()));
            const auto start = request.query.native_blocks.at(0).project_set.value().generator.start;
            check(start->kind == ExpressionKind::Subtract && start->children.size() == 1 &&
                  start->children[0]->kind == ExpressionKind::Column, "analysis lost unary generator argument");
            Handle executable(lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
            check(bool(executable), error.message);
            auto execution = decode_native_query(lemo_pg_plan_wire(executable.get()));
            const auto unary = execution.native_blocks.at(0).project_set.value().generator.start;
            check(unary->kind == ExpressionKind::Subtract && unary->children.size() == 1 &&
                  unary->children[0]->kind == ExpressionKind::Column, "execution lost unary generator argument");
            negative.value = "*";
            Handle invalid(lemo_pg_adapt_native_analysis(&query, &error), lemo_pg_plan_free);
            check(!invalid, "unary multiplication in generator accepted");
            set.generator.start = &one;
            set.generator.end = &right;
            Handle escaped(lemo_pg_adapt_native_query(&query, &error), lemo_pg_plan_free);
            check(!escaped, "row generator accepted an unavailable input");
            return 0;
        }
        if (scenario == AdapterCase::OrdinalLateralGenerator) {
            LemoPgExpr one{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr};
            LemoPgNativeGenerator generator{5,&one,&id,&one,1};
            LemoPgField fields[]={{1,5,0,0,0,"v"},{2,0,0,0,0,"n"}};
            LemoPgNativeInput inputs[]={{1,0,2,"a",source_fields.data()},{0,0,2,"g",fields}};
            inputs[1].kind=2;inputs[1].lateral=1;inputs[1].generator=&generator;
            LemoPgNativeJoin nodes[]={{1,0,0,0,nullptr},{2,0,0,0,nullptr},{0,1,2,0,&join}};
            LemoPgExpr ordinal{LEMO_PG_COLUMN,0,2,2,0,nullptr,nullptr};
            LemoPgOutput outputs[]={{"v",&right},{"n",&ordinal}};
            LemoPgNativeBlock block{};block.inputs=2;block.input=inputs;block.joins=block.join_root=3;block.join=nodes;
            block.outputs=2;block.schema=fields;block.target=outputs;
            LemoPgQuery query{};query.sources=1;query.bindings=bindings;
            query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);
            const std::string wire=lemo_pg_plan_wire(adapted.get());const auto decoded=decode_native_query(wire);
            check(decoded.native_blocks.at(0).inputs.at(1).generator.value().ordinality,
                "ordinal LATERAL ABI lost version or mode");
            one.value="2";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);
            check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),"ordinal LATERAL value rebind changed signature");
            generator.end=&right;Handle self(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!self,"ordinal LATERAL self reference accepted");generator.end=&id;
            generator.ordinality=0;Handle mode(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!mode,"nonordinal raw lateral generator accepted");generator.ordinality=1;
            fields[1].type=5;Handle bad_schema(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!bad_schema,"non-BIGINT ordinal ABI schema accepted");
            return 0;
        }
        if (scenario == AdapterCase::ParallelProjectSetSlots) {
            LemoPgExpr one{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr},big{LEMO_PG_INTEGER,0,0,0,0,"10",nullptr};
            LemoPgNativeGenerator generator{5,&one,&id,&one,0},extra{0,&big,&big,&big,0};LemoPgNativeProjectSet set{generator,2,1,&extra};
            LemoPgExpr first{LEMO_PG_SCALAR,5,0,1,0,"__lemo_native_series_value",nullptr},second{LEMO_PG_SCALAR,0,0,2,0,"__lemo_native_series_value",nullptr};
            LemoPgNativeInput input{};input.source=1;input.alias="s";input.fields=source_fields.size();input.schema=source_fields.data();LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgField fields[]={{1,5,0,0,1,"v"},{2,0,0,0,1,"w"}};LemoPgOutput outputs[]={{"v",&first},{"w",&second}};
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=2;block.schema=fields;block.target=outputs;block.project_set=&set;
            LemoPgQuery query{};query.sources=1;query.bindings=bindings;query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);const std::string wire=lemo_pg_plan_wire(adapted.get());
            const auto decoded=decode_native_query(wire);check(decoded.native_blocks.at(0).project_set.value().size()==2 && decoded.native_blocks.at(0).projections.at(1).expression->integer==2 && decoded.native_blocks.at(0).projections.at(1).expression->nullable,"parallel ABI retains slot identity and padding NULLs");
            big.value="20";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),"parallel control value rebind changed signature");
            second.slot=3;Handle bad_slot(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!bad_slot,"out-of-range parallel marker accepted");second.slot=2;
            extra.ordinality=1;Handle ordinal(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!ordinal,"target parallel ordinal mode accepted");extra.ordinality=0;
            set.additional_generator=nullptr;Handle missing(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!missing,"parallel ABI missing array accepted");
            return 0;
        }
        if (scenario == AdapterCase::CombinedOrdinalFunctions) {
            LemoPgExpr one{LEMO_PG_INTEGER,5,0,0,0,"1",nullptr},two{LEMO_PG_INTEGER,5,0,0,0,"2",nullptr};
            LemoPgExpr ten{LEMO_PG_INTEGER,0,0,0,0,"10",nullptr},end{LEMO_PG_INTEGER,0,0,0,0,"12",nullptr},step{LEMO_PG_INTEGER,0,0,0,0,"1",nullptr};
            LemoPgNativeGenerator primary{5,&one,&two,&one,1},extra[]={{0,&ten,&end,&step,0},{0,&ten,&end,&step,0}};
            LemoPgField fields[]={{1,5,0,0,1,"v"},{2,0,0,0,1,"w"},{3,0,0,0,1,"z"},{4,0,0,0,0,"n"}};
            LemoPgNativeInput input{};input.kind=2;input.alias="g";input.fields=4;input.schema=fields;input.generator=&primary;input.additional_generators=2;input.additional_generator=extra;
            LemoPgExpr values[]={{LEMO_PG_COLUMN,5,1,1,0,nullptr,nullptr},{LEMO_PG_COLUMN,0,1,2,0,nullptr,nullptr},{LEMO_PG_COLUMN,0,1,3,0,nullptr,nullptr},{LEMO_PG_COLUMN,0,1,4,0,nullptr,nullptr}};
            LemoPgOutput outputs[]={{"v",&values[0]},{"w",&values[1]},{"z",&values[2]},{"n",&values[3]}};LemoPgNativeJoin leaf{};leaf.source=1;
            LemoPgNativeBlock block{};block.inputs=1;block.input=&input;block.joins=block.join_root=1;block.join=&leaf;block.outputs=4;block.schema=fields;block.target=outputs;
            LemoPgQuery query{};query.native_blocks=query.native_root=1;query.native_block=&block;
            Handle adapted(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(adapted),error.message);const std::string wire=lemo_pg_plan_wire(adapted.get());
            const auto decoded=decode_native_query(wire);check(decoded.native_blocks.at(0).inputs.at(0).series_size()==3,"combined ordinal ABI lost its ordered function list");
            end.value="14";Handle rebound(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(rebound) && lemo_pg_native_signature(wire.c_str(),rebound.get(),&error),"combined ordinal literal rebind changed signature");
            const LemoPgExpr *cast_args[]={&end};LemoPgExpr cast{LEMO_PG_CAST,0,0,0,1,nullptr,cast_args};
            extra[1].end=&cast;Handle structure(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(structure) && !lemo_pg_native_signature(wire.c_str(),structure.get(),&error),"secondary ordinal input structure changed signature silently");extra[1].end=&end;
            input.additional_generator=nullptr;Handle missing(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!missing,"missing ordinal input array accepted");input.additional_generator=extra;
            extra[1].ordinality=1;Handle bad_mode(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!bad_mode,"secondary public ordinal accepted");extra[1].ordinality=0;
            fields[3].nullable=1;Handle bad_schema(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(!bad_schema,"nullable declared input ordinal accepted");fields[3].nullable=0;
            primary=extra[0];primary.ordinality=1;fields[0].type=0;values[0].type=0;Handle changed(lemo_pg_adapt_native_query(&query,&error),lemo_pg_plan_free);check(bool(changed) && !lemo_pg_native_signature(wire.c_str(),changed.get(),&error),"combined ordinal function type changed cache signature silently");
            return 0;
        }
        if (scenario == AdapterCase::GroupedAggregateMetadata) {
            LemoPgExpr count_reference{};count_reference.kind=LEMO_PG_NATIVE_AGGREGATE;count_reference.type=0;count_reference.slot=1;
            LemoPgNativeAggregate count{};count.function="count_star";count.type=0;
            LemoPgOutput grouped_output[]={{"n",&count_reference},{"id",&id}};
            LemoPgField grouped_schema[]={{1,0,0,0,1,"n"},{2,5,0,0,1,"id"}};
            const LemoPgExpr *groups[]={&id};auto grouped_block=joined;grouped_block.aggregation=1;
            grouped_block.groups=1;grouped_block.group=groups;grouped_block.aggregates=1;grouped_block.aggregate=&count;
            grouped_block.target=grouped_output;grouped_block.schema=grouped_schema;
            auto grouped=q;grouped.native_block=&grouped_block;
            Handle grouped_plan(lemo_pg_adapt_native_query(&grouped,&error),lemo_pg_plan_free);check(bool(grouped_plan),error.message);
            const auto grouped_value=decode_native_query(lemo_pg_plan_wire(grouped_plan.get()));
            check(grouped_value.native_blocks.at(0).aggregation && grouped_value.native_blocks.at(0).groups.size()==1 && grouped_value.native_blocks.at(0).aggregates.size()==1,"grouped aggregate metadata lost");
            return 0;
        }
        if (scenario == AdapterCase::OuterJoinNullExtension) {
            for(const auto kind:{1u,2u,3u}) {
                joined_nodes[2].kind=kind;
                Handle outer(lemo_pg_adapt_native_query(&q,&error),lemo_pg_plan_free);check(bool(outer),error.message);
                const std::string outer_wire=lemo_pg_plan_wire(outer.get());const auto outer_value=decode_native_query(outer_wire);
                check(!outer_value.native_blocks.at(0).joins.empty() &&
                    outer_value.native_blocks.at(0).joins.back().kind==static_cast<NativeJoinKind>(kind) &&
                    outer_value.native_blocks.at(0).projections.at(kind==1?1:0).expression->nullable &&
                    outer_value.relational->relations.at(1).definition.schema==native_value.relational->relations.at(1).definition.schema,"outer Join identity/NULL extension lost");
                check(!lemo_pg_native_signature(native_wire.c_str(),outer.get(),&error),"outer Join changed cached INNER signature silently");
                const LemoPgExpr *null_args[]={&right};LemoPgExpr null_filter{LEMO_PG_IS_NULL,2,0,0,1,nullptr,null_args};
                joined.filter=&null_filter;joined.orders=2;joined.order=orders;joined.has_slice=joined.has_limit=1;joined.limit=3;
                Handle filtered(lemo_pg_adapt_native_query(&q,&error),lemo_pg_plan_free);check(bool(filtered),error.message);
                const auto filtered_value=decode_native_query(lemo_pg_plan_wire(filtered.get()));const auto &block=filtered_value.native_blocks.at(0);
                check(!block.joins.empty() && block.joins.back().condition && block.filter &&
                    block.joins.back().condition->kind==ExpressionKind::Compare && block.filter->kind==ExpressionKind::IsNull &&
                    block.filter->children.at(0)->nullable && block.order.size()==2 && block.limit==3,"outer ON/WHERE/terminal contract lost");
                joined.filter=nullptr;joined.orders=0;joined.order=nullptr;joined.has_slice=joined.has_limit=0;joined.limit=0;
            }
            return 0;
        }
        check(scenario == AdapterCase::IdentityAndValidation,"unknown adapter scenario");
        joined_nodes[2].kind=4;Handle unknown_join(lemo_pg_adapt_native_query(&q,&error),lemo_pg_plan_free);check(!unknown_join,"unknown Join accepted");joined_nodes[2].kind=0;
        auto retired=q;retired.native_blocks=0;retired.native_block=nullptr;
        Handle legacy(lemo_pg_adapt_native_query(&retired,&error),lemo_pg_plan_free);check(!legacy,"unscoped query accepted");
        right.slot=3;Handle invalid(lemo_pg_adapt_native_query(&q,&error),lemo_pg_plan_free);check(!invalid && !strcmp(error.sqlstate,"0A000"),"exception escaped ABI");
        Handle malformed(lemo_pg_binding("malformed",&error),lemo_pg_plan_free);check(!malformed,"malformed binding accepted");
        std::cout<<"PASS native PG adapter, stable slots, nullable schema, typed queries and exception boundary\n";
    }catch(const std::exception &e){ADD_FAILURE() <<e.what()<<'\n';return 1;}
    return 0;
}

TEST(PgAdapter, NativeQueryAbiSourceIdentityAndValidation) {
    const int status = run_contract(AdapterCase::IdentityAndValidation);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(PgAdapter, LayeredProjectSetDependencies) {
    EXPECT_EQ(run_contract(AdapterCase::LayeredProjectSetDependencies), 0);
}

TEST(PgAdapter, ZeroColumnOutput) {
    EXPECT_EQ(run_contract(AdapterCase::ZeroColumnOutput), 0);
}

TEST(PgAdapter, ExtractTemporalTypeSignature) {
    EXPECT_EQ(run_contract(AdapterCase::ExtractTemporalTypeSignature), 0);
}

TEST(PgAdapter, ConcatNullPolicy) {
    EXPECT_EQ(run_contract(AdapterCase::ConcatNullPolicy), 0);
}

TEST(PgAdapter, FloorPublicDecimalBoundary) {
    EXPECT_EQ(run_contract(AdapterCase::FloorPublicDecimalBoundary), 0);
}

TEST(PgAdapter, SignSmallIntBoundary) {
    EXPECT_EQ(run_contract(AdapterCase::SignSmallIntBoundary), 0);
}

TEST(PgAdapter, SqrtNumericInput) {
    EXPECT_EQ(run_contract(AdapterCase::SqrtNumericInput), 0);
}

TEST(PgAdapter, CbrtNumericInput) {
    EXPECT_EQ(run_contract(AdapterCase::CbrtNumericInput), 0);
}

TEST(PgAdapter, ExpNumericInput) {
    EXPECT_EQ(run_contract(AdapterCase::ExpNumericInput), 0);
}

TEST(PgAdapter, RoundFrozenPrecision) {
    EXPECT_EQ(run_contract(AdapterCase::RoundFrozenPrecision), 0);
}

TEST(PgAdapter, RoundComputedPrecision) {
    EXPECT_EQ(run_contract(AdapterCase::RoundComputedPrecision), 0);
}

TEST(PgAdapter, NaturalLogNumericInput) {
    EXPECT_EQ(run_contract(AdapterCase::NaturalLogNumericInput), 0);
}

TEST(PgAdapter, PowerAliases) {
    EXPECT_EQ(run_contract(AdapterCase::PowerAliases), 0);
}

TEST(PgAdapter, BinaryLogArgumentOrder) {
    EXPECT_EQ(run_contract(AdapterCase::BinaryLogArgumentOrder), 0);
}

TEST(PgAdapter, UnaryLogAliases) {
    EXPECT_EQ(run_contract(AdapterCase::UnaryLogAliases), 0);
}

TEST(PgAdapter, CeilingAliases) {
    EXPECT_EQ(run_contract(AdapterCase::CeilingAliases), 0);
}

TEST(PgAdapter, ChrCodepoint) {
    EXPECT_EQ(run_contract(AdapterCase::ChrCodepoint), 0);
}

TEST(PgAdapter, AsciiUnicodeInput) {
    EXPECT_EQ(run_contract(AdapterCase::AsciiUnicodeInput), 0);
}

TEST(PgAdapter, LikeEscapeNullSignature) {
    EXPECT_EQ(run_contract(AdapterCase::LikeEscapeNullSignature), 0);
}

TEST(PgAdapter, LateralValuesCapture) {
    EXPECT_EQ(run_contract(AdapterCase::LateralValuesCapture), 0);
}

TEST(PgAdapter, ArithmeticOperatorsAndArity) {
    EXPECT_EQ(run_contract(AdapterCase::ArithmeticOperatorsAndArity), 0);
}

TEST(PgAdapter, TypedLiteralAndNullSignatures) {
    EXPECT_EQ(run_contract(AdapterCase::TypedLiteralAndNullSignatures), 0);
}

TEST(PgAdapter, DecimalTypmodSignature) {
    EXPECT_EQ(run_contract(AdapterCase::DecimalTypmodSignature), 0);
}

TEST(PgAdapter, MultiJoinTreeValidation) {
    EXPECT_EQ(run_contract(AdapterCase::MultiJoinTreeValidation), 0);
}

TEST(PgAdapter, ScopedCompositionAndWindows) {
    EXPECT_EQ(run_contract(AdapterCase::ScopedCompositionAndWindows), 0);
}

TEST(PgAdapter, AnalysisHandleIsolation) {
    EXPECT_EQ(run_contract(AdapterCase::AnalysisHandleIsolation), 0);
}

TEST(PgAdapter, CompactIntegerCarriers) {
    EXPECT_EQ(run_contract(AdapterCase::CompactIntegerCarriers), 0);
}

TEST(PgAdapter, ValuesAndDistinctOnSignatures) {
    EXPECT_EQ(run_contract(AdapterCase::ValuesAndDistinctOnSignatures), 0);
}

TEST(PgAdapter, LexicalSubqueryValidation) {
    EXPECT_EQ(run_contract(AdapterCase::LexicalSubqueryValidation), 0);
}

TEST(PgAdapter, ExpressionProjectionSignature) {
    EXPECT_EQ(run_contract(AdapterCase::ExpressionProjectionSignature), 0);
}

TEST(PgAdapter, InsertSourceAndTargetEnvelope) {
    EXPECT_EQ(run_contract(AdapterCase::InsertSourceAndTargetEnvelope), 0);
}

TEST(PgAdapter, GeneratorAndProjectSetControls) {
    EXPECT_EQ(run_contract(AdapterCase::GeneratorAndProjectSetControls), 0);
}

TEST(PgAdapter, TerminalOrderingAndSlice) {
    EXPECT_EQ(run_contract(AdapterCase::TerminalOrderingAndSlice), 0);
}

TEST(PgAdapter, SliceExpressionValidation) {
    EXPECT_EQ(run_contract(AdapterCase::SliceExpressionValidation), 0);
}

TEST(PgAdapter, RecursiveOwnerValidation) {
    EXPECT_EQ(run_contract(AdapterCase::RecursiveOwnerValidation), 0);
}

TEST(PgAdapter, RepeatableSampleSignature) {
    EXPECT_EQ(run_contract(AdapterCase::RepeatableSampleSignature), 0);
}

TEST(PgAdapter, RowProjectSetSourceIdentity) {
    EXPECT_EQ(run_contract(AdapterCase::RowProjectSetSourceIdentity), 0);
}

TEST(PgAdapter, OrdinalLateralGenerator) {
    EXPECT_EQ(run_contract(AdapterCase::OrdinalLateralGenerator), 0);
}

TEST(PgAdapter, ParallelProjectSetSlots) {
    EXPECT_EQ(run_contract(AdapterCase::ParallelProjectSetSlots), 0);
}

TEST(PgAdapter, CombinedOrdinalFunctions) {
    EXPECT_EQ(run_contract(AdapterCase::CombinedOrdinalFunctions), 0);
}

TEST(PgAdapter, GroupedAggregateMetadata) {
    EXPECT_EQ(run_contract(AdapterCase::GroupedAggregateMetadata), 0);
}

TEST(PgAdapter, OuterJoinNullExtension) {
    EXPECT_EQ(run_contract(AdapterCase::OuterJoinNullExtension), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
