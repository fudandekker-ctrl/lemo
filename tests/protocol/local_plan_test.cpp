#include "cspark/protocol/local_plan.hpp"
#include "cspark/duckdb/expression.hpp"
#include <functional>
#include <iostream>
#include <thread>

namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
cspark::Expression column(uint32_t input, const cspark::ColumnField &field) {
    return std::make_shared<const cspark::BoundExpression>(cspark::BoundExpression{
        cspark::ExpressionKind::Column, field.type, field.nullable, input, field.id, {}, field.name, 0, {}});
}
}
int main() {
    using namespace cspark;
    try {
        // Descriptor binding on short-lived caller threads must release its
        // DuckDB instance before the kernel's thread-local allocator is torn down.
        for (unsigned i=0;i<8;++i) {
            std::exception_ptr failure;
            std::thread caller([&] {
                try {
                    const auto value=scalar_expression("mod",{integer_expression(10000),integer_expression(997)});
                    require(value->type==DataType{},"threaded scalar binding changed type");
                    require(sum_type(value->type)==DataType{TypeKind::Decimal,38,0},"threaded SUM binding changed type");
                } catch (...) { failure=std::current_exception(); }
            });
            caller.join();
            if(failure)std::rethrow_exception(failure);
        }
        {
            const DataType wide{TypeKind::Decimal,38,0},narrow{TypeKind::Decimal,7,2};
            const auto null_cast=cast_expression(null_expression(wide),narrow);
            require(!expression_requires_acceptance(null_cast),"literal NULL cast requires acceptance");
            require(!expression_requires_acceptance(case_expression({comparison_expression("=",integer_expression(1),integer_expression(1)),decimal_expression("12.34"),null_cast})),"CASE NULL fallback requires acceptance");
            require(expression_requires_acceptance(cast_expression(column(0,{1,"v",wide,true}),narrow)),"nullable column narrowing lost acceptance");
            require(expression_requires_acceptance(cast_expression(decimal_expression("999999.99"),narrow)),"non-NULL narrowing lost acceptance");
            require(expression_requires_acceptance(cast_expression(arithmetic_expression(ExpressionKind::Divide,integer_expression(1),integer_expression(0)),narrow)),"failing child lost acceptance");
        }
        {
            LocalPlan plan;plan.version=52;LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;
            values.schema={{1,"k",{},true},{2,"v",{TypeKind::Decimal,38,2},true}};
            values.expressions={integer_expression(1),cast_expression(decimal_expression("12.34"),values.schema[1].type),null_expression(),null_expression(values.schema[1].type)};
            plan.nodes={values};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"VALUES roundtrip");
            for(unsigned fault=0;fault<8;++fault){auto bad=plan;auto &node=bad.nodes[0];
                if(fault==0)bad.version=51;else if(fault==1)node.expressions.pop_back();else if(fault==2)node.expressions.clear();
                else if(fault==3)node.expressions[0]=null_expression({TypeKind::Varchar});
                else if(fault==4)node.schema[0].nullable=false;
                else if(fault==5)node.expressions[0]=column(0,node.schema[0]);
                else if(fault==6)node.predicate=comparison_expression("=",integer_expression(1),integer_expression(1));
                else node.input_port=1;
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid VALUES admitted");
            }
        }
        {
            Schema schema{{1,"bucket",{TypeKind::Integer},true}};
            LocalPlan plan;plan.version=54;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;
            LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowAggregate;window.children={0};window.schema=schema;
            window.window_values={{LocalValueWindowKind::Ntile,column(0,schema[0]),{}}};
            window.schema.push_back({2,"ntile",{TypeKind::Integer},true});plan.nodes={input,window};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"NTILE v54 roundtrip");
            for(unsigned fault=0;fault<6;++fault){auto bad=plan;auto &w=bad.nodes[1];
                if(fault==0)bad.version=53;
                else if(fault==1)w.window_values[0].index=column(0,schema[0]);
                else if(fault==2)w.window_values[0].value=integer_expression(4);
                else if(fault==3)w.schema.back().nullable=false;
                else if(fault==4)w.schema.back().type={TypeKind::BigInt};
                else w.window_values[0].kind=static_cast<LocalValueWindowKind>(4);
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid NTILE contract admitted");
            }
        }
        {
            Schema schema{{1,"key",{TypeKind::Decimal,38,2},true}};
            LocalPlan plan;plan.version=55;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;
            LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=schema;
            window.sort_keys={{column(0,schema[0]),false,true}};window.aggregates={{LocalAggregateKind::CountStar,{}}};
            window.schema.push_back({2,"count",{},false});window.range_frame=LocalRangeFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,decimal_expression("0.005"),integer_expression(3)};
            plan.nodes={input,window};plan.outputs={{0,1,true}};const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"exact RANGE frame roundtrip");
            for(unsigned fault=0;fault<7;++fault){auto bad=plan;auto &w=bad.nodes[1];
                if(fault==0)bad.version=54;else if(fault==1)w.range_frame->start_offset.reset();
                else if(fault==2)w.sort_keys.push_back(w.sort_keys[0]);
                else if(fault==3)w.range_frame->end_offset=column(0,schema[0]);
                else if(fault==4)w.rows_frame=LocalRowsFrame{};
                else if(fault==5)w.range_frame->start=LocalWindowBoundary::UnboundedFollowing;
                else w.range_frame->start_offset=null_expression({TypeKind::Double});
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid exact RANGE frame admitted");
            }
        }
        {
            Schema schema{{1,"key",{TypeKind::Timestamp},true}};LocalPlan plan;plan.version=59;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=schema;
            window.sort_keys={{column(0,schema[0]),false,true}};window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"count",{},false});
            LocalRangeFrame frame;frame.start=LocalWindowBoundary::Preceding;frame.end=LocalWindowBoundary::Following;frame.start_calendar=LocalCalendarOffset{1,-30,7,0};frame.end_calendar=LocalCalendarOffset{0,0,0,1};window.range_frame=frame;
            plan.nodes={input,window};plan.outputs={{0,1,true}};const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"calendar RANGE signed components roundtrip");
            for(unsigned fault=0;fault<6;++fault){auto bad=plan;auto &w=bad.nodes[1];
                if(fault==0)bad.version=58;else if(fault==1)w.range_frame->start_offset=integer_expression(1);
                else if(fault==2)w.range_frame->start_calendar.reset();else if(fault==3)w.range_frame->end_calendar->infinity=2;
                else if(fault==4)w.range_frame->end_calendar->days=1;else w.sort_keys.clear();
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid calendar RANGE contract admitted");
            }
            auto malformed=wire;const auto offset=malformed.find("calendar_offset 1 1 -30");require(offset!=std::string::npos,"calendar wire fixture");malformed.replace(offset,std::string("calendar_offset 1 1 -30").size(),"calendar_offset 1 2147483648 -30");
            bool rejected=false;try{decode_local_plan(malformed);}catch(const std::exception &){rejected=true;}require(rejected,"oversized calendar component admitted");
        }
        {
            Schema schema{{1,"key",{TypeKind::Time},true}};LocalPlan plan;plan.version=60;plan.inputs={{0,schema}};LocalPlanNode input;input.schema=schema;
            LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=schema;window.sort_keys={{column(0,schema[0]),false,true}};
            window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"n",{},false});
            LocalRangeFrame frame;frame.start=LocalWindowBoundary::Preceding;frame.start_calendar=LocalCalendarOffset{INT32_MIN,-3,1,0};window.range_frame=frame;plan.nodes={input,window};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"TIME RANGE v60 exact offsets roundtrip");
            plan.version=59;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"TIME RANGE accepted before v60");
        }
        {
            Schema schema{{1,"key",{TypeKind::TimestampTz},true}};LocalPlan plan;plan.version=62;plan.inputs={{0,schema}};LocalPlanNode input;input.schema=schema;
            LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=schema;window.sort_keys={{column(0,schema[0]),false,true}};
            window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"n",{},false});
            LocalRangeFrame frame;frame.start=LocalWindowBoundary::Preceding;frame.start_calendar=LocalCalendarOffset{0,0,13,0};window.range_frame=frame;plan.nodes={input,window};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"TIMESTAMPTZ time-only RANGE v62 roundtrip");
            for(unsigned fault=0;fault<4;++fault){auto bad=plan;
                if(!fault)bad.version=61;else if(fault==1)bad.nodes[1].range_frame->start_calendar->months=1;
                else if(fault==2)bad.nodes[1].range_frame->start_calendar->days=1;
                else {bad.nodes[1].range_frame->start_calendar->months=1;bad.nodes[1].range_frame->start_calendar->days=-30;}
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}
                require(rejected,"TIMESTAMPTZ RANGE missing version/timezone contract admitted");
            }
        }
        {
            auto value=[](int64_t n){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},n,{}});};
            LocalPlan plan;plan.version=63;LocalPlanNode series;series.id=1;series.kind=LocalNodeKind::IntegerSeries;
            series.schema={{1,"value",{TypeKind::Integer},false},{2,"ordinality",{},false}};
            series.expressions={value(-3),value(3),value(2)};plan.nodes={series};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"integer series v63 roundtrip");
            require(integer_series_cardinality(series)==std::optional<uint64_t>(4),"integer series inclusive cardinality");
            for(unsigned fault=0;fault<5;++fault){auto bad=plan;
                if(!fault)bad.version=62;else if(fault==1)bad.nodes[0].schema[0].nullable=true;
                else if(fault==2)bad.nodes[0].schema[1].type={TypeKind::Integer};else if(fault==3)bad.nodes[0].expressions.pop_back();
                else {bad.nodes[0].schema[0].type={};bad.nodes[0].expressions={integer_expression(INT64_MIN),integer_expression(INT64_MAX),integer_expression(1)};}
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid integer series admitted");
            }
            series.expressions[2]=value(0);require(!integer_series_cardinality(series),"zero step lost demanded error");
            series.expressions[0]=null_expression({TypeKind::Integer});require(integer_series_cardinality(series)==std::optional<uint64_t>(0),"strict NULL did not protect zero step");
        }
        {
            auto pair=scalar_expression("__cspark_regr_pair",{null_expression({TypeKind::Double}),cast_expression(integer_expression(1),{TypeKind::Double})});
            LocalPlan plan;plan.version=61;LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.schema={{1,"pair",{},true}};values.expressions={pair};plan.nodes={values};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"REGR_COUNT pair guard v61 roundtrip");
            plan.version=60;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"pair guard admitted before v61");
            for(unsigned fault=0;fault<3;++fault){rejected=false;try{
                if(fault==0)scalar_expression("__cspark_regr_pair",{integer_expression(1),integer_expression(2)});
                else if(fault==1)scalar_expression("__cspark_regr_pair",{null_expression({TypeKind::Double})});
                else {auto bad=decode_local_plan(wire);bad.nodes[0].schema[0].nullable=false;encode_local_plan(bad);}
            }catch(const std::exception &){rejected=true;}require(rejected,"invalid regression pair guard admitted");}
        }
        {
            Schema schema{{1,"key",{TypeKind::Date},true}};LocalPlan plan;plan.version=64;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=schema;
            window.sort_keys={{column(0,schema[0]),false,true}};window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"n",{},false});
            LocalCalendarOffset tree;tree.operation=6;tree.arguments={{1,0,0,0}};tree.factor=cast_expression(integer_expression(12),{TypeKind::Double});
            LocalRangeFrame frame;frame.start=LocalWindowBoundary::Preceding;frame.start_calendar=tree;window.range_frame=frame;plan.nodes={input,window};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"calendar expression v64 roundtrip");
            for(unsigned fault=0;fault<4;++fault){auto bad=plan;auto &value=*bad.nodes[1].range_frame->start_calendar;
                if(!fault)bad.version=63;else if(fault==1)value.arguments.clear();else if(fault==2)value.factor=integer_expression(1);else value.factor=column(0,schema[0]);
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"malformed calendar expression admitted");
            }
        }
        {
            Schema schema{{1,"key",{TypeKind::Integer},false}};LocalPlan plan;plan.version=65;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRows;window.children={0};window.schema=schema;
            window.sort_keys={{column(0,schema[0]),false,true}};window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"n",{},false});
            LocalRowsFrame frame;frame.start=LocalWindowBoundary::Preceding;frame.start_expression=arithmetic_expression(ExpressionKind::Add,integer_expression(1),integer_expression(1));window.rows_frame=frame;
            plan.nodes={input,window};plan.outputs={{0,1,true}};const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"ROWS initialization expression v65 roundtrip");
            for(unsigned fault=0;fault<3;++fault){auto bad=plan;if(!fault)bad.version=64;else if(fault==1)bad.nodes[1].rows_frame->start_offset=1;else bad.nodes[1].rows_frame->start_expression=column(0,schema[0]);
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"malformed ROWS initialization admitted");}
            plan.nodes[1].kind=LocalNodeKind::WindowAggregate;plan.nodes[1].frame_initialization_only=true;plan.nodes[1].aggregates.clear();
            plan.nodes[1].window_values={{LocalValueWindowKind::Ntile,cast_expression(integer_expression(2),{TypeKind::Integer}),{}}};plan.nodes[1].schema.back().type={TypeKind::Integer};plan.nodes[1].schema.back().nullable=true;
            const auto ignored=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(ignored))==ignored,"ignored frame initialization v65 roundtrip");
            plan.version=64;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"old version admitted initialization-only frame");
        }
        {
            Schema fields{{1,"k",{TypeKind::Integer},true},{2,"flag",{TypeKind::Boolean},true}};
            LocalPlan plan;plan.version=66;plan.inputs={{0,fields},{1,fields}};LocalPlanNode left;left.schema=fields;LocalPlanNode right=left;right.id=1;right.input_port=1;
            LocalPlanNode mark;mark.id=2;mark.kind=LocalNodeKind::LeftMarkJoin;mark.children={0,1};mark.mark_true_only=true;mark.schema=fields;mark.schema.push_back({3,"exists",{TypeKind::Boolean},false});
            mark.predicate=boolean_expression(ExpressionKind::And,{comparison_expression("<",column(0,fields[0]),column(1,fields[0])),comparison_expression("=",column(0,fields[1]),column(1,fields[1]))});
            plan.nodes={left,right,mark};plan.outputs={{0,2,true}};const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"truth-only compound Mark v66 roundtrip");
            for(unsigned fault=0;fault<4;++fault){auto bad=plan;
                if(!fault)bad.version=65;else if(fault==1)bad.nodes[2].mark_true_only=false;else if(fault==2)bad.nodes[2].schema.back().nullable=true;
                else bad.nodes[2].predicate=comparison_expression("<",column(1,fields[0]),column(0,fields[0]));
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid truth-only Mark admitted");
            }
        }
        for(auto kind:{TypeKind::Float,TypeKind::Double}){
            Schema schema{{1,"key",{kind},true}};
            LocalPlan plan;plan.version=56;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;
            LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=schema;
            window.sort_keys={{column(0,schema[0]),false,true}};window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"count",{},false});
            auto infinity=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},"Infinity",0,{}});
            window.range_frame=LocalRangeFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,infinity,infinity};
            plan.nodes={input,window};plan.outputs={{0,1,true}};const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"floating RANGE roundtrip");
            plan.version=55;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"old version admitted floating RANGE");
            plan.version=56;plan.inputs[0].schema[0].type={TypeKind::Decimal,38,2};plan.nodes[0].schema=plan.inputs[0].schema;plan.nodes[1].schema[0]=plan.inputs[0].schema[0];plan.nodes[1].sort_keys[0].expression=column(0,plan.inputs[0].schema[0]);
            rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"exact RANGE admitted floating offset");
        }
        {
            Schema schema{{1,"v",{},true}};LocalPlan plan;plan.version=57;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;
            LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.children={0};values.schema={{2,"cell",{},true}};values.expressions={column(0,schema[0]),integer_expression(7)};
            plan.nodes={input,values};plan.outputs={{0,1,true}};const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"input VALUES roundtrip");
            for(unsigned fault=0;fault<4;++fault){auto bad=plan;
                if(fault==0)bad.version=56;else if(fault==1)bad.nodes[1].children.push_back(0);
                else if(fault==2)bad.nodes[1].expressions[0]=column(1,schema[0]);
                else bad.nodes[1].schema[0].nullable=false;
                bool rejected=false;try{encode_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid input VALUES admitted");
            }
        }
        {
            auto value=scalar_expression("__cspark_deferred_error",{integer_expression(7),integer_expression(0)});
            require(value->type==DataType{TypeKind::BigInt} && !value->nullable && expression_requires_acceptance(value),"deferred error value/evaluation contract");
            LocalPlan plan;plan.version=68;LocalPlanNode seed;seed.id=1;seed.kind=LocalNodeKind::Values;seed.schema={{1,"v",{},false}};seed.expressions={value};plan.nodes={seed};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"deferred error roundtrip");
            auto capability=plan;capability.version=69;const auto new_wire=encode_local_plan(capability);
            require(encode_local_plan(decode_local_plan(new_wire))==new_wire,"v69 capability changed existing node layout");
            auto unknown=capability;unknown.version=71;bool future_rejected=false;try{encode_local_plan(unknown);}catch(const std::exception &){future_rejected=true;}require(future_rejected,"unknown future LocalPlan capability accepted");
            auto series=capability;series.version=70;series.nodes[0].expressions={scalar_expression("__cspark_deferred_error",{integer_expression(7),integer_expression(4)})};
            require(encode_local_plan(decode_local_plan(encode_local_plan(series)))==encode_local_plan(series),"v70 series state roundtrip");
            series.version=69;bool series_rejected=false;try{encode_local_plan(series);}catch(const std::exception &){series_rejected=true;}require(series_rejected,"v69 admitted series zero-step state");
            plan.version=67;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"v67 admitted deferred error");
            auto old_wire=wire;old_wire.replace(old_wire.find("CSPARK_LOCAL_PLAN 68"),std::string("CSPARK_LOCAL_PLAN 68").size(),"CSPARK_LOCAL_PLAN 67");rejected=false;try{decode_local_plan(old_wire);}catch(const std::exception &){rejected=true;}require(rejected,"v67 reader admitted deferred error");
            for(auto state:{null_expression(),comparison_expression("=",integer_expression(1),integer_expression(1))}){
                rejected=false;try{scalar_expression("__cspark_deferred_error",{integer_expression(7),state});}catch(const std::exception &){rejected=true;}require(rejected,"invalid deferred error state type admitted");
            }
            auto nullable=scalar_expression("__cspark_deferred_error",{null_expression({TypeKind::Varchar}),integer_expression(0)});
            require(nullable->nullable && nullable->type==DataType{TypeKind::Varchar},"deferred error changed NULL/type");
        }
        {
            auto value=scalar_expression("__cspark_slice_bounds",{integer_expression(7),null_expression(),integer_expression(0)});
            require(value->type==DataType{TypeKind::BigInt} && !value->nullable && expression_requires_acceptance(value),"slice bound value/evaluation contract");
            LocalPlan plan;plan.version=67;LocalPlanNode seed;seed.id=1;seed.kind=LocalNodeKind::Values;seed.schema={{1,"v",{},false}};seed.expressions={value};plan.nodes={seed};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"slice bound roundtrip");
            plan.version=66;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"v66 admitted slice bounds");
            auto old_wire=wire;old_wire.replace(old_wire.find("CSPARK_LOCAL_PLAN 67"),std::string("CSPARK_LOCAL_PLAN 67").size(),"CSPARK_LOCAL_PLAN 66");rejected=false;try{decode_local_plan(old_wire);}catch(const std::exception &){rejected=true;}require(rejected,"v66 reader admitted slice bounds");
            rejected=false;try{scalar_expression("__cspark_slice_bounds",{integer_expression(7),comparison_expression("=",integer_expression(1),integer_expression(1)),integer_expression(0)});}catch(const std::exception &){rejected=true;}require(rejected,"BOOLEAN slice bound admitted");
        }
        {
            auto value=scalar_expression("__cspark_scalar_value",{integer_expression(7),integer_expression(1)});
            require(value->type==DataType{TypeKind::BigInt} && value->nullable && expression_requires_acceptance(value),"scalar result type/evaluation contract");
            LocalPlan plan;plan.version=58;LocalPlanNode seed;seed.id=1;seed.kind=LocalNodeKind::Values;seed.schema={{1,"v",{},true}};seed.expressions={value};plan.nodes={seed};plan.outputs={{0,1,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"deferred scalar roundtrip");
            plan.version=57;bool rejected=false;try{encode_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"old version admitted deferred scalar");
            rejected=false;try{scalar_expression("__cspark_scalar_value",{integer_expression(7),null_expression()});}catch(const std::exception &){rejected=true;}require(rejected,"nullable scalar count admitted");
        }
        for(auto kind:{LocalValueWindowKind::First,LocalValueWindowKind::Last,LocalValueWindowKind::Nth}){
            LocalPlan plan;plan.version=49;Schema schema{{1,"v",{},true},{2,"n",{TypeKind::Integer},true}};plan.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowAggregate;window.children={1};window.schema=schema;
            window.window_values={{kind,column(0,schema[0]),kind==LocalValueWindowKind::Nth?std::optional<Expression>(column(0,schema[1])):std::nullopt}};
            window.schema.push_back({3,"value",{},true});plan.nodes={input,window};plan.outputs={{0,2,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"frame value roundtrip");
            for(bool index:{false,true}){
                if(index && kind!=LocalValueWindowKind::Nth)continue;
                auto lazy=plan;lazy.version=51;auto &w=lazy.nodes[1].window_values[0];
                if(index)w.index=cast_expression(arithmetic_expression(ExpressionKind::Add,column(0,schema[1]),integer_expression(1)),{TypeKind::Integer});
                else w.value=arithmetic_expression(ExpressionKind::Add,column(0,schema[0]),integer_expression(1));
                auto encoded=encode_local_plan(lazy);require(encode_local_plan(decode_local_plan(encoded))==encoded,"lazy frame value roundtrip");
                for(auto version:{49u,50u}){lazy.version=version;bool rejected=false;try{validate_local_plan(lazy);}catch(const std::exception &){rejected=true;}require(rejected,"old version admitted lazy frame argument");}
            }
            for(unsigned fault=0;fault<6;++fault){auto bad=plan;auto &w=bad.nodes[1];
                if(fault==0)bad.version=48;else if(fault==1)w.schema.back().nullable=false;
                else if(fault==2)w.window_values[0].kind=static_cast<LocalValueWindowKind>(3);
                else if(fault==3){if(kind==LocalValueWindowKind::Nth)w.window_values[0].index.reset();else w.window_values[0].index=column(0,schema[1]);}
                else if(fault==4)w.window_values[0].value=arithmetic_expression(ExpressionKind::Add,column(0,schema[0]),integer_expression(1));
                else w.window_values[0].value.reset();
                bool rejected=false;try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid frame value admitted");
            }
        }
        for(bool groups:{false,true})for(auto exclusion:{LocalWindowExclusion::NoOthers,LocalWindowExclusion::CurrentRow,LocalWindowExclusion::Group,LocalWindowExclusion::Ties}){
            LocalPlan plan;plan.version=48;Schema schema{{1,"v",{},true}};plan.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowRows;window.children={1};window.schema=schema;
            window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({2,"n",{},false});
            window.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,2,1,groups};window.window_exclusion=exclusion;
            window.sort_keys={{column(0,schema[0]),false,true}};plan.nodes={input,window};plan.outputs={{0,2,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"GROUPS/exclusion roundtrip");
            if(groups || exclusion!=LocalWindowExclusion::NoOthers){auto old=plan;old.version=47;bool rejected=false;
                try{encode_local_plan(old);}catch(const std::exception &){rejected=true;}require(rejected,"old version admitted frame extension");}
            auto invalid=plan;invalid.nodes[1].window_exclusion=static_cast<LocalWindowExclusion>(4);bool rejected=false;
            try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"invalid exclusion admitted");
        }
        for(auto kind:{LocalNodeKind::WindowPercentRank,LocalNodeKind::WindowCumeDist}) {
            LocalPlan plan;plan.version=46;Schema schema{{1,"v",{},true}};plan.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode window;window.id=2;window.kind=kind;window.children={1};window.schema=schema;
            window.schema.push_back({2,"fraction",{TypeKind::Double},false});
            window.sort_keys={{column(0,schema[0]),false,true}};
            plan.nodes={input,window};plan.outputs={{0,2,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"fractional ranking roundtrip");
            for(unsigned fault=0;fault<3;++fault){auto bad=plan;
                if(fault==0)bad.version=45;else if(fault==1)bad.nodes[1].schema.back().type={};else bad.nodes[1].schema.back().nullable=true;
                bool rejected=false;try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}
                require(rejected,"invalid fractional ranking admitted");
            }
        }
        {
            const Schema schema{{1,"v",{},true},{2,"step",{TypeKind::Integer},true}};
            LocalPlan plan;plan.version=45;plan.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowAggregate;window.children={1};window.schema=schema;
            window.schema.push_back({3,"previous",{},true});
            window.window_offsets={{false,column(0,schema[0]),column(0,schema[1]),null_expression({})}};
            plan.nodes={input,window};plan.outputs={{0,2,true}};
            const auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"v45 LAG roundtrip");
            for(unsigned parameter=0;parameter<3;++parameter){auto lazy=plan;lazy.version=50;auto &w=lazy.nodes[1].window_offsets[0];
                if(parameter==0)w.value=arithmetic_expression(ExpressionKind::Add,column(0,schema[0]),integer_expression(1));
                else if(parameter==1)w.offset=cast_expression(arithmetic_expression(ExpressionKind::Add,column(0,schema[1]),integer_expression(1)),{TypeKind::Integer});
                else w.default_value=arithmetic_expression(ExpressionKind::Add,column(0,schema[0]),integer_expression(1));
                const auto encoded=encode_local_plan(lazy);require(encode_local_plan(decode_local_plan(encoded))==encoded,"lazy offset roundtrip");
                lazy.version=49;bool rejected=false;try{validate_local_plan(lazy);}catch(const std::exception &){rejected=true;}require(rejected,"old version admitted lazy offset");
            }

            for(unsigned fault=0;fault<10;++fault){auto invalid=plan;auto &w=invalid.nodes[1];
                if(fault==0)invalid.version=44;
                else if(fault==1)w.window_offsets[0].offset=integer_expression(1);
                else if(fault==2)w.window_offsets[0].default_value=null_expression({TypeKind::Date});
                else if(fault==3)w.schema.back().nullable=false;
                else if(fault==4)w.schema.back().type={TypeKind::Date};
                else if(fault==5)w.window_offsets[0].value=arithmetic_expression(ExpressionKind::Add,column(0,schema[0]),integer_expression(1));
                else if(fault==6)invalid.nodes[0].window_offsets=w.window_offsets;
                else if(fault==7)w.schema.pop_back();
                else if(fault==8)w.window_offsets[0].value.reset();
                else {auto stale=std::make_shared<BoundExpression>(*w.window_offsets[0].value);stale->column_id=99;w.window_offsets[0].value=stale;}
                bool bad=false;try{validate_local_plan(invalid);}catch(const std::exception &){bad=true;}require(bad,"malformed LAG contract admitted");
            }
            auto malformed=wire;const auto flag=malformed.find("offset_windows 1\n0\n");require(flag!=std::string::npos,"missing offset wire flag");
            malformed.replace(flag,19,"offset_windows 1\n2\n");bool rejected=false;
            try{decode_local_plan(malformed);}catch(const std::exception &){rejected=true;}require(rejected,"invalid LAG direction wire admitted");
            auto legacy=plan;legacy.version=44;legacy.nodes[1].window_offsets.clear();legacy.nodes[1].window_rankings={LocalNodeKind::WindowRowNumber};legacy.nodes[1].aggregates={{LocalAggregateKind::CountStar,{}}};
            legacy.nodes[1].schema=schema;legacy.nodes[1].schema.push_back({3,"count",{},false});legacy.nodes[1].schema.push_back({4,"rank",{},false});
            const auto old_wire=encode_local_plan(legacy);require(old_wire.find("offset_windows")==std::string::npos && encode_local_plan(decode_local_plan(old_wire))==old_wire,"v44 layout changed");
        }
        {
            LocalPlan empty;empty.version=35;LocalPlanNode node;node.id=1;node.kind=LocalNodeKind::Empty;
            node.schema={{1,"exact",{TypeKind::Decimal,38,38},false},{2,"text",{TypeKind::Varchar},true}};
            empty.nodes={node};empty.outputs={{0,1,true}};
            const auto wire=encode_local_plan(empty);require(encode_local_plan(decode_local_plan(wire))==wire,"typed empty roundtrip");
            for(unsigned fault=0;fault<5;++fault){auto bad=empty;
                if(fault==0)bad.version=34;else if(fault==1)bad.nodes[0].expressions={null_expression({})};
                else if(fault==2)bad.nodes[0].predicate=comparison_expression("=",integer_expression(1),integer_expression(0));
                else if(fault==3)bad.nodes[0].input_port=1;else bad.nodes[0].children={1};
                bool rejected=false;try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"invalid empty relation accepted");
            }
            auto old=wire;old.replace(0,std::string("CSPARK_LOCAL_PLAN 35").size(),"CSPARK_LOCAL_PLAN 34");
            bool rejected=false;try{decode_local_plan(old);}catch(const std::exception &){rejected=true;}require(rejected,"v34 decoded empty relation");
        }
        {
            Schema fields{{1,"k",{},true},{2,"v",{TypeKind::Varchar},true}};
            auto hash=scalar_expression("__cspark_partition_hash",{column(0,fields[0]),column(0,fields[1])});
            require(hash->type==DataType{TypeKind::Decimal,20,0} && !hash->nullable,"partition hash exact unsigned domain/NULL contract");
            LocalPlan plan;plan.version=38;plan.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;
            LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            project.schema={{3,"key",hash->type,false}};project.expressions={hash};plan.nodes={input,project};plan.outputs={{0,1,true}};
            auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"partition hash persistence");
            plan.version=37;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"old worker plan admitted partition hash");
        }
        {
            Schema fields{{1,"id",{TypeKind::Uuid},true}};
            LocalPlan plan;plan.version=40;plan.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;plan.nodes={input};plan.outputs={{0,0,true}};
            const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"UUID schema persistence");
            plan.version=39;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}
            require(rejected,"UUID admitted by pre-v40 plan");
            plan.version=40;LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"ffffffff-ffff-ffff-ffff-ffffffffffff",0,{}});
            auto value=cast_expression(text,{TypeKind::Uuid});project.schema={{2,"literal",{TypeKind::Uuid},false}};project.expressions={value};
            plan.nodes.push_back(project);plan.outputs={{0,1,true}};
            require(encode_local_plan(decode_local_plan(encode_local_plan(plan)))==encode_local_plan(plan),"UUID literal CAST persistence");
            auto bad=plan;bad.nodes[1].schema[0].type.precision=1;rejected=false;
            try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"UUID precision accepted");
        }
        {
            Schema fields{{1,"id",{TypeKind::Blob},true}};
            LocalPlan plan;plan.version=41;plan.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;plan.nodes={input};plan.outputs={{0,0,true}};
            const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"BLOB schema persistence");
            plan.version=40;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}
            require(rejected,"BLOB admitted by pre-v41 plan");
            plan.version=41;LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"\\x00\\x80\\xff",0,{}});
            auto value=cast_expression(text,{TypeKind::Blob});project.schema={{2,"literal",{TypeKind::Blob},false}};project.expressions={value};
            plan.nodes.push_back(project);plan.outputs={{0,1,true}};
            require(encode_local_plan(decode_local_plan(encode_local_plan(plan)))==encode_local_plan(plan),"BLOB literal CAST persistence");
            auto bad=plan;bad.nodes[1].schema[0].type.precision=1;rejected=false;
            try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"BLOB precision accepted");
        }
        {
            for(auto source : {TypeKind::Date,TypeKind::Timestamp}) {
                const auto target=source==TypeKind::Date?TypeKind::Timestamp:TypeKind::Date;
                Schema fields{{1,"value",{source},true}};
                LocalPlan plan;plan.version=53;plan.inputs={{0,fields}};
                LocalPlanNode input;input.schema=fields;plan.nodes={input};
                LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
                project.schema={{2,"converted",{target},true}};
                project.expressions={cast_expression(column(0,fields[0]),{target})};
                plan.nodes.push_back(project);plan.outputs={{0,1,true}};
                const auto wire=encode_local_plan(plan);
                require(encode_local_plan(decode_local_plan(wire))==wire,"temporal CAST persistence");
                plan.version=52;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}
                require(rejected,"temporal CAST accepted before v53");
            }
        }
        {
            Schema fields{{1,"id",{TypeKind::Timestamp},true}};
            LocalPlan plan;plan.version=42;plan.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;plan.nodes={input};plan.outputs={{0,0,true}};
            const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"TIMESTAMP schema persistence");
            plan.version=41;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}
            require(rejected,"TIMESTAMP admitted by pre-v42 plan");
            plan.version=42;LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"2000-01-01 00:00:00.000001",0,{}});
            auto value=cast_expression(text,{TypeKind::Timestamp});project.schema={{2,"literal",{TypeKind::Timestamp},false}};project.expressions={value};
            plan.nodes.push_back(project);plan.outputs={{0,1,true}};
            require(encode_local_plan(decode_local_plan(encode_local_plan(plan)))==encode_local_plan(plan),"TIMESTAMP literal CAST persistence");
            auto bad=plan;bad.nodes[1].schema[0].type.precision=1;rejected=false;
            try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"TIMESTAMP precision accepted");
        }
        {
            Schema fields{{1,"id",{TypeKind::Time},true}};
            LocalPlan plan;plan.version=43;plan.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;plan.nodes={input};plan.outputs={{0,0,true}};
            const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"TIME schema persistence");
            plan.version=42;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}
            require(rejected,"TIME admitted by pre-v43 plan");
            plan.version=43;LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"23:59:59.999999",0,{}});
            auto value=cast_expression(text,{TypeKind::Time});project.schema={{2,"literal",{TypeKind::Time},false}};project.expressions={value};
            plan.nodes.push_back(project);plan.outputs={{0,1,true}};
            require(encode_local_plan(decode_local_plan(encode_local_plan(plan)))==encode_local_plan(plan),"TIME literal CAST persistence");
            auto bad=plan;bad.nodes[1].schema[0].type.precision=1;rejected=false;
            try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"TIME precision accepted");
        }
        {
            Schema fields{{1,"id",{TypeKind::TimestampTz},true}};
            LocalPlan plan;plan.version=43;plan.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;plan.nodes={input};plan.outputs={{0,0,true}};
            const auto wire=encode_local_plan(plan);
            require(encode_local_plan(decode_local_plan(wire))==wire,"TIMESTAMPTZ schema persistence");
            plan.version=42;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}
            require(rejected,"TIMESTAMPTZ admitted by pre-v43 plan");
            plan.version=43;LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"2000-01-01 00:00:00.000001+00",0,{}});
            auto value=cast_expression(text,{TypeKind::TimestampTz});project.schema={{2,"literal",{TypeKind::TimestampTz},false}};project.expressions={value};
            plan.nodes.push_back(project);plan.outputs={{0,1,true}};
            require(encode_local_plan(decode_local_plan(encode_local_plan(plan)))==encode_local_plan(plan),"TIMESTAMPTZ literal CAST persistence");
            auto bad=plan;bad.nodes[1].schema[0].type.precision=1;rejected=false;
            try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"TIMESTAMPTZ precision accepted");
        }
        for(auto kind:{TypeKind::TinyInt,TypeKind::UTinyInt,TypeKind::USmallInt,TypeKind::UInteger,TypeKind::UBigInt}){
            Schema fields{{1,"value",{kind},true}};LocalPlan p;p.version=44;p.inputs={{0,fields}};
            LocalPlanNode input;input.schema=fields;p.nodes={input};p.outputs={{0,0,true}};
            const auto wire=encode_local_plan(p);require(encode_local_plan(decode_local_plan(wire))==wire,"integer batch schema persistence");
            p.version=43;bool rejected=false;try{validate_local_plan(p);}catch(const std::exception &){rejected=true;}require(rejected,"old plan admitted integer batch");
            p.version=44;auto value=column(0,fields[0]);LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};
            auto wide=widened_integer_type({kind});project.expressions={cast_expression(value,wide)};project.schema={{2,"value",wide,true}};p.nodes.push_back(project);p.outputs={{0,1,true}};
            require(encode_local_plan(decode_local_plan(encode_local_plan(p)))==encode_local_plan(p),"integer widening persistence");
            require(!expression_requires_acceptance(project.expressions[0]),"exact integer widening marked fallible");
            auto bad=p;bad.nodes[1].expressions={cast_expression(value,{TypeKind::Double})};bad.nodes[1].schema[0].type={TypeKind::Double};rejected=false;
            try{validate_local_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"implicit approximate integer cast admitted");
        }
        const Schema schema{{17, "k", {}, true}};
        LocalPlan plan;
        plan.inputs = {{3, schema}, {7, schema}};
        LocalPlanNode left; left.id = 10; left.input_port = 3; left.schema = schema;
        LocalPlanNode right = left; right.id = 20; right.input_port = 7;
        LocalPlanNode join; join.id = 30; join.kind = LocalNodeKind::InnerJoin;
        join.children = {10, 20}; join.schema = {{91, "joined", {}, true}};
        join.expressions = {column(0, schema[0])};
        join.predicate = comparison_expression("=", column(0, schema[0]), column(1, schema[0]));
        LocalPlanNode aggregate; aggregate.id = 40; aggregate.kind = LocalNodeKind::Aggregate;
        aggregate.children = {30}; aggregate.schema = {{92, "total", {TypeKind::Decimal, 38, 0}, true}};
        aggregate.aggregates = {{LocalAggregateKind::Sum, column(0, join.schema[0])}};
        plan.nodes = {aggregate, right, join, left}; // Definition order is not execution order.
        plan.outputs = {{5, 30, true}, {9, 40, true}};
        require(validate_local_plan(plan) == std::vector<uint32_t>({10,20,30,40}), "topological order");
        auto encoded = encode_local_plan(plan);
        require(encode_local_plan(decode_local_plan(encoded)) == encoded, "multi-input/output codec roundtrip");
        {
            auto value=scalar_expression("distinct_from",{column(0,schema[0]),column(1,schema[0])});
            require(value->type==DataType{TypeKind::Boolean} && !value->nullable,"NULL-safe equality must be non-nullable");
            auto typed=plan;typed.version=26;typed.nodes[2].predicate=value;
            auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"NULL-safe equality wire");
            typed.version=25;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"old plan accepted NULL-safe equality");
            auto malformed=std::make_shared<BoundExpression>(*value);malformed->nullable=true;typed.version=26;typed.nodes[2].predicate=malformed;
            validate_local_plan(typed);
            bad=false;try{validate_duckdb_expression_signature(malformed);}catch(const std::exception &){bad=true;}require(bad,"nullable NULL-safe equality admitted by backend");
        }
        {
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"你好",0,{}});
            for(const auto &name:{"lpad","rpad"}){
                auto value=scalar_expression(name,{text,integer_expression(8)});
                require(value->type==DataType{TypeKind::Varchar} && !value->nullable && value->children[1]->type==DataType{TypeKind::Integer},"padding type contract");
                auto typed=plan;typed.version=27;typed.nodes.erase(typed.nodes.begin());typed.outputs={{5,30,true}};
                typed.nodes[1].schema={{91,"padded",{TypeKind::Varchar},false}};typed.nodes[1].expressions={value};
                auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"padding roundtrip");
                typed.version=26;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"padding accepted by v26");
                bad=false;try{scalar_expression(name,{text,text});}catch(const std::exception &){bad=true;}require(bad,"padding accepted text length");
            }
        }
        {
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"你好",0,{}});
            auto value=scalar_expression("repeat",{text,integer_expression(3)});
            require(value->type==DataType{TypeKind::Varchar} && !value->nullable && value->children[1]->type==DataType{TypeKind::Integer},"repeat type contract");
            require(scalar_expression("repeat",{text,null_expression({TypeKind::Integer})})->nullable,"repeat NULL count contract");
            auto typed=plan;typed.version=36;typed.nodes.erase(typed.nodes.begin());typed.outputs={{5,30,true}};
            typed.nodes[1].schema={{91,"repeated",{TypeKind::Varchar},false}};typed.nodes[1].expressions={value};
            const auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"repeat v36 roundtrip");
            typed.version=35;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"repeat accepted by v35");
            for(const auto &args:std::vector<std::vector<Expression>>{{text},{text,text},{integer_expression(1),integer_expression(2)}}){
                bad=false;try{scalar_expression("repeat",args);}catch(const std::exception &){bad=true;}require(bad,"invalid repeat arguments accepted");
            }
        }
        {
            auto value=scalar_expression("null_if",{cast_expression(column(0,schema[0]),{TypeKind::Integer}),column(1,schema[0])});
            require(value->type==DataType{TypeKind::Integer} && value->nullable,"NULLIF first result type/nullable");
            auto typed=plan;typed.version=28;typed.nodes.erase(typed.nodes.begin());typed.outputs={{5,30,true}};
            typed.nodes[1].schema={{91,"value",{TypeKind::Integer},true}};typed.nodes[1].expressions={value};
            auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"NULLIF mixed comparison wire");
            typed.version=27;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"NULLIF accepted by old version");
            bad=false;try{scalar_expression("null_if",{integer_expression(1)});}catch(const std::exception &){bad=true;}require(bad,"NULLIF wrong arity admitted");
        }
        {
            for(const auto &name:{"greatest","least"}){
                auto value=scalar_expression(name,{column(0,schema[0]),integer_expression(3)});
                require(value->type==DataType{} && !value->nullable,"extremum ignores NULL with nonnull argument");
                require(scalar_expression(name,{null_expression({}),column(0,schema[0])})->nullable,"all nullable extremum must be nullable");
                auto typed=plan;typed.version=29;typed.nodes.erase(typed.nodes.begin());typed.outputs={{5,30,true}};
                typed.nodes[1].schema={{91,"extreme",{},false}};typed.nodes[1].expressions={value};
                auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"extremum wire");
                typed.version=28;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"extremum accepted by old protocol");
                bad=false;try{scalar_expression(name,{});}catch(const std::exception &){bad=true;}require(bad,"empty extremum admitted");
            }
        }
        {
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"|",0,{}});
            auto value=scalar_expression("concat_ws",{text,null_expression({TypeKind::Varchar})});
            require(value->type==DataType{TypeKind::Varchar} && !value->nullable,"CONCAT_WS nullable must follow separator only");
            require(scalar_expression("concat_ws",{null_expression({TypeKind::Varchar}),text})->nullable,"NULL separator must be nullable");
            auto typed=plan;typed.version=30;typed.nodes.erase(typed.nodes.begin());typed.outputs={{5,30,true}};
            typed.nodes[1].schema={{91,"joined",{TypeKind::Varchar},false}};typed.nodes[1].expressions={value};
            auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"CONCAT_WS wire");
            typed.version=29;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"CONCAT_WS accepted by old protocol");
            bad=false;try{scalar_expression("concat_ws",{text,integer_expression(1)});}catch(const std::exception &){bad=true;}require(bad,"CONCAT_WS generic numeric conversion admitted");
        }
        {
            LocalPlan multi;multi.version=31;multi.inputs={{3,schema}};multi.nodes={left};
            LocalPlanNode count;count.id=11;count.kind=LocalNodeKind::Aggregate;count.children={10};
            count.schema={{1,"n",{},false}};count.aggregates={{LocalAggregateKind::Count,{},true,{column(0,schema[0]),column(0,schema.at(0))}}};
            multi.nodes.push_back(count);multi.outputs={{0,11,true}};
            auto wire=encode_local_plan(multi);require(encode_local_plan(decode_local_plan(wire))==wire,"multi-count vector wire roundtrip");
            require(!supports_partial_merge(count.aggregates[0]),"multi-count admits scalar partial merge");
            auto ordinary=count.aggregates[0];ordinary.distinct=false;require(supports_partial_merge(ordinary),"ordinary multi-count missing scalar merge capability");
            for(int bad=0;bad<7;++bad){auto invalid=multi;auto &a=invalid.nodes.back().aggregates[0];
                if(bad==0)invalid.version=30;
                if(bad==1)a.kind=LocalAggregateKind::Sum;
                if(bad==2)a.argument=column(0,schema[0]);
                if(bad==3)a.arguments.resize(1);
                if(bad==4)a.arguments[1]=column(1,schema.at(0));
                if(bad==5)a.arguments[1]={};
                if(bad==6)invalid.nodes.back().schema[0].nullable=true;
                bool rejected=false;try{validate_local_plan(invalid);}catch(const std::invalid_argument &){rejected=true;}
                require(rejected,"malformed multi-count accepted");
            }
            auto malformed=wire;auto at=malformed.find("arguments 2");require(at!=std::string::npos,"missing multi-count wire vector");malformed.replace(at,11,"arguments 10001");
            bool rejected=false;try{decode_local_plan(malformed);}catch(const std::exception &){rejected=true;}require(rejected,"oversized count vector decoded");
        }
        {
            LocalPlan window;window.version=32;window.inputs={{3,schema}};window.nodes={left};
            LocalPlanNode count;count.id=11;count.kind=LocalNodeKind::WindowAggregate;count.children={10};count.schema=schema;count.schema.push_back({18,"n",{},false});
            count.aggregates={{LocalAggregateKind::Count,{},false,{column(0,schema.at(0)),null_expression({TypeKind::Varchar})}}};
            window.nodes.push_back(count);window.outputs={{0,11,true}};
            for(auto kind:{LocalNodeKind::WindowAggregate,LocalNodeKind::WindowRows,LocalNodeKind::WindowRange}){
                auto typed=window;typed.nodes.back().kind=kind;
                auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"multi-count window wire");
                for(int bad=0;bad<5;++bad){auto invalid=typed;auto &a=invalid.nodes.back().aggregates[0];
                    if(bad==0)invalid.version=31;
                    if(bad==1)a.distinct=true;
                    if(bad==2)a.kind=LocalAggregateKind::Average;
                    if(bad==3)a.arguments.resize(1);
                    if(bad==4)invalid.nodes.back().schema.back().nullable=true;
                    bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}
                    require(rejected,"malformed multi-count window accepted");
                }
            }
        }
        {
            for(auto kind:{LocalAggregateKind::CovarianceSamp,LocalAggregateKind::CovariancePop,LocalAggregateKind::Correlation,LocalAggregateKind::RegressionAvgX,LocalAggregateKind::RegressionAvgY}){
                LocalPlan covariance;covariance.version=(kind==LocalAggregateKind::RegressionAvgX || kind==LocalAggregateKind::RegressionAvgY)?37:kind==LocalAggregateKind::Correlation?34:33;covariance.inputs={{3,schema}};covariance.nodes={left};
                LocalPlanNode node;node.id=11;node.kind=LocalNodeKind::Aggregate;node.children={10};node.schema={{1,"covariance",{TypeKind::Double},true}};
                node.aggregates={{kind,{},false,{cast_expression(column(0,schema.at(0)),{TypeKind::Double}),null_expression({TypeKind::Double})}}};covariance.nodes.push_back(node);covariance.outputs={{0,11,true}};
                for(bool distinct:{false,true}){auto typed=covariance;typed.nodes.back().aggregates[0].distinct=distinct;auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"covariance codec roundtrip");}
                if(kind==LocalAggregateKind::Correlation){
                    auto older=encode_local_plan(covariance);older.replace(0,std::string("CSPARK_LOCAL_PLAN 34").size(),"CSPARK_LOCAL_PLAN 33");
                    bool rejected=false;try{decode_local_plan(older);}catch(const std::exception &){rejected=true;}require(rejected,"old decoder admitted CORR kind");
                }
                require(is_pair_statistical_aggregate(kind) && !supports_partial_merge(node.aggregates[0]),"covariance scalar merge admitted");
                auto window=covariance;window.nodes.back().kind=LocalNodeKind::WindowAggregate;window.nodes.back().schema=schema;window.nodes.back().schema.push_back({18,"covariance",{TypeKind::Double},true});
                require(encode_local_plan(decode_local_plan(encode_local_plan(window)))==encode_local_plan(window),"covariance window roundtrip");
                for(int bad=0;bad<8;++bad){auto invalid=covariance;auto &a=invalid.nodes.back().aggregates[0];
                    if(bad==0)invalid.version=covariance.version-1;
                    if(bad==1)a.arguments.resize(1);
                    if(bad==2)a.arguments.push_back(a.arguments[0]);
                    if(bad==3)a.argument=a.arguments[0];
                    if(bad==4)a.arguments[0]=column(0,schema.at(0));
                    if(bad==5)invalid.nodes.back().schema[0].nullable=false;
                    if(bad==6)invalid.nodes.back().schema[0].type={};
                    if(bad==7)a.arguments[1]={};
                    bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"malformed covariance admitted");
                }
                window.nodes.back().aggregates[0].distinct=true;bool rejected=false;try{validate_local_plan(window);}catch(const std::exception &){rejected=true;}require(rejected,"window covariance distinct admitted");
            }
        }
        size_t rejection_case=0;
        auto rejects = [&](const std::function<void(LocalPlan &)> &change) {
            ++rejection_case;
            auto invalid = plan; change(invalid); bool rejected = false;
            try { validate_local_plan(invalid); } catch (const std::invalid_argument &) { rejected = true; }
            if(!rejected) throw std::runtime_error("malformed local plan accepted: "+std::to_string(rejection_case));
        };
        rejects([](auto &p) { p.nodes[2].children[0] = 40; });
        rejects([](auto &p) { p.nodes[2].children.pop_back(); });
        rejects([](auto &p) { p.nodes[2].expressions[0] = column(2, p.inputs[0].schema[0]); });
        rejects([](auto &p) { auto field = p.inputs[0].schema[0]; field.id = 999; p.nodes[2].expressions[0] = column(0, field); });
        rejects([](auto &p) { p.outputs[1].id = p.outputs[0].id; });
        rejects([](auto &p) { p.inputs.push_back({99, p.inputs[0].schema}); });
        // Aggregate type legality is checked when the Worker binds DuckDB.
        auto deferred_sum=plan; deferred_sum.nodes[0].schema[0].type={};
        validate_local_plan(deferred_sum);
        rejects([](auto &p) { p.nodes[2].schema[0].nullable = false; });
        {
            LocalPlan sets;sets.version=12;sets.inputs={{3,schema}};sets.nodes={left};
            LocalPlanNode grouped;grouped.id=11;grouped.kind=LocalNodeKind::GroupingSets;grouped.children={10};
            grouped.expressions={column(0,schema[0])};grouped.grouping_sets={{0},{},{0},{}};grouped.grouping_functions={{0}};
            grouped.aggregates={{LocalAggregateKind::CountStar,{}}};grouped.schema={{1,"key",{},true},{2,"count",{},false},{3,"gid",{},false}};
            sets.nodes.push_back(grouped);sets.outputs={{0,11,true}};
            auto wire=encode_local_plan(sets);require(encode_local_plan(decode_local_plan(wire))==wire,"grouping set duplicates/empty codec");
            for(unsigned bad=0;bad<6;++bad){auto invalid=sets;
                if(bad==0)invalid.version=11;
                if(bad==1)invalid.nodes.back().grouping_sets={{1}};
                if(bad==2)invalid.nodes.back().grouping_sets={{0,0}};
                if(bad==3)invalid.nodes.back().grouping_functions={{1}};
                if(bad==4)invalid.nodes.back().schema[0].nullable=false;
                if(bad==5)invalid.nodes.back().kind=LocalNodeKind::Aggregate;
                bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"invalid grouping contract admitted");
            }
        }
        {
            LocalPlan scalar;scalar.version=13;scalar.inputs={{3,schema}};scalar.nodes={left};
            LocalPlanNode single;single.id=11;single.kind=LocalNodeKind::ScalarSubquery;single.children={10};single.schema={{1,"value",{},true}};
            scalar.nodes.push_back(single);scalar.outputs={{0,11,true}};
            auto wire=encode_local_plan(scalar);require(encode_local_plan(decode_local_plan(wire))==wire,"scalar subquery codec");
            for(unsigned bad=0;bad<3;++bad){auto invalid=scalar;if(bad==0)invalid.version=12;if(bad==1)invalid.nodes.back().schema[0].nullable=false;if(bad==2)invalid.nodes.back().expressions={column(0,schema[0])};
                bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"bad scalar contract accepted");}
        }
        {
            auto semi=plan;semi.version=14;semi.outputs={{0,30,true}};semi.nodes.erase(semi.nodes.begin());semi.nodes[1].kind=LocalNodeKind::LeftSemiJoin;
            const auto wire=encode_local_plan(semi);require(encode_local_plan(decode_local_plan(wire))==wire,"semi Join codec");
            for(unsigned bad=0;bad<2;++bad){auto invalid=semi;if(bad==0)invalid.version=13;else invalid.nodes[1].expressions[0]=column(1,schema[0]);
                bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"malformed semi output/version accepted");}
        }
        {
            auto mark=plan;mark.version=15;mark.outputs={{0,30,true}};mark.nodes.erase(mark.nodes.begin());auto &n=mark.nodes[1];n.kind=LocalNodeKind::LeftMarkJoin;n.expressions.clear();n.schema=schema;n.schema.push_back({18,"matched",{TypeKind::Boolean},true});
            auto wire=encode_local_plan(mark);require(encode_local_plan(decode_local_plan(wire))==wire,"mark Join codec");
            for(const auto *op:{"<>","<","<=",">",">="}){
                auto ordered=mark;ordered.version=47;ordered.nodes[1].predicate=comparison_expression(op,column(0,schema[0]),column(1,schema[0]));
                const auto encoded=encode_local_plan(ordered);require(encode_local_plan(decode_local_plan(encoded))==encoded,"ordered mark roundtrip");
                ordered.version=46;bool rejected=false;try{validate_local_plan(ordered);}catch(const std::exception &){rejected=true;}
                require(rejected,"old version admitted ordered mark");
            }

            for(unsigned bad=0;bad<4;++bad){auto invalid=mark;auto &node=invalid.nodes[1];if(bad==0)invalid.version=14;if(bad==1)node.schema.back().nullable=false;if(bad==2)node.schema.front().id=999;if(bad==3)node.predicate=comparison_expression(">",column(0,schema[0]),column(1,schema[0]));
                bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"bad mark contract admitted");}
        }
        auto fused=plan;
        LocalPlanNode filter;filter.id=50;filter.kind=LocalNodeKind::Filter;
        filter.children={40};filter.schema=aggregate.schema;
        filter.predicate=null_test_expression(column(0,filter.schema[0]),true);
        fused.nodes.push_back(filter);fused.outputs.push_back({12,50,true});
        require(!validate_local_plan(fused).empty(),"Stage-local checked computation rejected");
        require(encode_local_plan(decode_local_plan(encode_local_plan(fused)))==encode_local_plan(fused),"checked fused wire roundtrip");
        rejects([](auto &p) { p.outputs[0].required = p.outputs[1].required = false; });
        bool rejected = false;
        try { decode_local_plan(encoded + "trailing"); } catch (const std::exception &) { rejected = true; }
        require(rejected, "trailing wire data accepted");
        auto version = encoded; version.replace(version.find(" 1"), 2, " 26"); rejected = false;
        try { decode_local_plan(version); } catch (const std::exception &) { rejected = true; }
        require(rejected, "future wire version accepted");
        {
            auto complete=plan;complete.version=3;auto &a=complete.nodes.front();
            // Existing aggregate fixture is replaced without altering its grouping output.
            a.aggregates={{LocalAggregateKind::Count,column(0,join.schema[0]),true}};
            a.schema.back().type={};a.schema.back().nullable=false;
            auto wire=encode_local_plan(complete);auto copy=decode_local_plan(wire);
            require(copy.nodes.front().aggregates[0].distinct,"distinct flag lost");
            require(!supports_partial_merge(a.aggregates[0]) && !supports_partial_merge({LocalAggregateKind::StddevSamp,a.aggregates[0].argument}),"complete-only aggregate capability");
            complete.version=2;bool bad=false;try{validate_local_plan(complete);}catch(const std::exception &){bad=true;}require(bad,"v2 accepted distinct aggregate");
            complete.version=3;a.aggregates[0].distinct=false;a.aggregates[0].kind=LocalAggregateKind::StddevSamp;
            a.schema.back().type={TypeKind::Double,0,0};a.schema.back().nullable=true;
            require(encode_local_plan(decode_local_plan(encode_local_plan(complete)))==encode_local_plan(complete),"stddev wire roundtrip");
            complete.version=2;bad=false;try{validate_local_plan(complete);}catch(const std::exception &){bad=true;}require(bad,"v2 accepted stddev");
            complete.version=3;a.schema.back().nullable=false;bad=false;try{validate_local_plan(complete);}catch(const std::exception &){bad=true;}require(bad,"nonnullable stddev accepted");
            a.schema.back().nullable=true;a.aggregates[0].distinct=true;
            complete.version=3;a.aggregates[0].kind=LocalAggregateKind::Sum;bad=false;try{validate_local_plan(complete);}catch(const std::exception &){bad=true;}require(bad,"unsupported distinct mode accepted");
        }
        {
            for(auto kind:{LocalAggregateKind::StddevSamp,LocalAggregateKind::VarianceSamp,LocalAggregateKind::VariancePop,LocalAggregateKind::StddevPop})for(bool distinct:{false,true}){
                auto statistics=plan;statistics.version=23;auto &a=statistics.nodes.front();
                a.aggregates={{kind,column(0,join.schema[0]),distinct}};a.schema={{92,"statistic",{TypeKind::Double},true}};
                auto wire=encode_local_plan(statistics);require(encode_local_plan(decode_local_plan(wire))==wire,"statistical aggregate codec");
                require(is_statistical_aggregate(kind) && !supports_partial_merge(a.aggregates.front()),"statistical scalar partial merge admitted");
                if(kind!=LocalAggregateKind::StddevSamp || distinct){auto old=statistics;old.version=22;bool bad=false;try{validate_local_plan(old);}catch(const std::exception &){bad=true;}require(bad,"old version accepted statistical extension");}
                for(unsigned invalid=0;invalid<3;++invalid){auto wrong=statistics;
                    if(invalid==0)wrong.nodes.front().schema.front().nullable=false;
                    if(invalid==1)wrong.nodes.front().schema.front().type={TypeKind::Float};
                    if(invalid==2)wrong.nodes.front().aggregates.front().argument=null_expression({TypeKind::Boolean});
                    bool bad=false;try{validate_local_plan(wrong);}catch(const std::exception &){bad=true;}require(bad,"bad statistical type/nullable accepted");
                }
                if(!distinct){LocalPlan window;window.version=23;window.inputs={{3,schema}};window.nodes={left};
                    LocalPlanNode w;w.id=11;w.kind=LocalNodeKind::WindowAggregate;w.children={10};w.schema=schema;w.schema.push_back({92,"statistic",{TypeKind::Double},true});w.aggregates={{kind,column(0,schema[0])}};
                    window.nodes.push_back(w);window.outputs={{0,11,true}};
                    require(encode_local_plan(decode_local_plan(encode_local_plan(window)))==encode_local_plan(window),"statistical window codec");
                    window.nodes.back().aggregates.front().distinct=true;bool bad=false;try{validate_local_plan(window);}catch(const std::exception &){bad=true;}require(bad,"statistical window DISTINCT admitted");
                }
            }
        }
        {
            LocalPlan top;top.version=24;top.inputs={{3,schema}};top.nodes={left};
            LocalPlanNode candidate;candidate.id=11;candidate.kind=LocalNodeKind::LocalTopK;candidate.children={10};candidate.schema=schema;candidate.sort_keys={{column(0,schema[0]),true,true}};candidate.limit=3;
            top.nodes.push_back(candidate);top.outputs={{0,11,true}};
            require(operator_contract(candidate.kind).scope==OperatorScope::Partition,"TopK marked global");
            require(encode_local_plan(decode_local_plan(encode_local_plan(top)))==encode_local_plan(top),"local TopK codec");
            for(unsigned invalid=0;invalid<7;++invalid){auto wrong=top;
                if(invalid==0)wrong.version=23;
                if(invalid==1)wrong.nodes.back().limit.reset();
                if(invalid==2)wrong.nodes.back().limit=uint64_t(INT64_MAX)+1;
                if(invalid==3)wrong.nodes.back().offset=1;
                if(invalid==4)wrong.nodes.back().sort_keys.clear();
                if(invalid==5)wrong.nodes.back().schema[0].nullable=false;
                if(invalid==6)wrong.nodes.back().expressions={column(0,schema[0])};
                bool bad=false;try{validate_local_plan(wrong);}catch(const std::exception &){bad=true;}require(bad,"malformed local TopK admitted");
            }
            top.nodes.back().limit=0;validate_local_plan(top);
        }
        {
            auto literal=[](const std::string &text){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},text,0,{}});};
            auto date=date_expression("2024-02-29");
            for(const auto &part:{"year","month","day","quarter","doy","dow","isodow","week","isoyear","YEAR"}){
                auto e=scalar_expression("date_extract",{literal(part),date});require(e->type==DataType{TypeKind::Integer} && !e->nullable && expression_requires_acceptance(e),"date extraction type/acceptance");
                auto typed=plan;typed.version=25;typed.nodes[2].expressions={e};typed.nodes[2].schema={{91,"part",{TypeKind::Integer},false}};typed.nodes.erase(typed.nodes.begin());typed.outputs={{5,30,true}};
                auto wire=encode_local_plan(typed);require(encode_local_plan(decode_local_plan(wire))==wire,"date extraction wire");
                typed.version=24;bool bad=false;try{validate_local_plan(typed);}catch(const std::exception &){bad=true;}require(bad,"date extraction accepted by old version");
            }
            for(unsigned invalid=0;invalid<4;++invalid){bool bad=false;try{
                auto field=invalid==0?literal("epoch"):invalid==1?integer_expression(1):invalid==2?column(0,ColumnField{17,"part",{TypeKind::Varchar},false}):literal("year");
                scalar_expression("date_extract",{field,invalid==3?integer_expression(1):date});
            }catch(const std::exception &){bad=true;}require(bad,"bad DATE extraction admitted");}
            require(scalar_expression("date_extract",{null_expression({TypeKind::Varchar}),date})->nullable,"NULL date field not nullable");
        }
        {
            auto nested=plan;nested.version=4;auto &join=nested.nodes[2];join.kind=LocalNodeKind::NestedLoopJoin;join.predicate.reset();
            const auto wire=encode_local_plan(nested);
            require(encode_local_plan(decode_local_plan(wire))==wire,"nested loop wire roundtrip");
            nested.version=3;bool bad=false;try{validate_local_plan(nested);}catch(const std::exception &){bad=true;}require(bad,"old version accepted nested loop");
            require(local_input_ports(plan,30)==std::vector<uint32_t>({3,7}),"nested input origins");
        }
        {
            auto average=plan;average.version=4;auto &a=average.nodes.front();
            a.aggregates[0].kind=LocalAggregateKind::Average;a.schema[0].type={TypeKind::Double};
            const auto wire=encode_local_plan(average);require(encode_local_plan(decode_local_plan(wire))==wire,"AVG wire roundtrip");
            average.version=3;bool bad=false;try{validate_local_plan(average);}catch(const std::exception &){bad=true;}require(bad,"old version accepted native AVG");
        }
        {
            auto outer=plan;outer.version=5;auto &join=outer.nodes[2];join.kind=LocalNodeKind::LeftJoin;
            const auto wire=encode_local_plan(outer);require(encode_local_plan(decode_local_plan(wire))==wire,"outer Join wire roundtrip");
            outer.version=4;bool bad=false;try{validate_local_plan(outer);}catch(const std::exception &){bad=true;}require(bad,"old version accepted outer Join");
            outer.version=5;join.schema[0].nullable=false;bad=false;try{validate_local_plan(outer);}catch(const std::exception &){bad=true;}require(bad,"outer output dropped nullable expression");
        }
        {
            LocalPlan date;date.version=5;const Schema source{{1,"day",{TypeKind::Date},true}};date.inputs={{0,source}};
            LocalPlanNode input;input.id=1;input.schema=source;
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};project.schema={{2,"after",{TypeKind::Date},true}};
            project.expressions={arithmetic_expression(ExpressionKind::Add,column(0,source[0]),cast_expression(integer_expression(5),{TypeKind::Integer}))};
            date.nodes={input,project};date.outputs={{0,2,true}};const auto wire=encode_local_plan(date);
            require(encode_local_plan(decode_local_plan(wire))==wire,"DATE arithmetic wire");
            date.version=4;bool bad=false;try{validate_local_plan(date);}catch(const std::exception &){bad=true;}require(bad,"old version accepted DATE arithmetic");
        }
        for(auto kind:{LocalNodeKind::Intersect,LocalNodeKind::IntersectAll,LocalNodeKind::Except,LocalNodeKind::ExceptAll}) {
            LocalPlan set;set.version=6;Schema schema{{1,"key",{TypeKind::Varchar},true}};set.inputs={{0,schema},{1,schema}};
            LocalPlanNode l;l.id=1;l.schema=schema;auto r=l;r.id=2;r.input_port=1;
            LocalPlanNode operation;operation.id=3;operation.kind=kind;operation.children={1,2};operation.schema=schema;
            set.nodes={l,r,operation};set.outputs={{0,3,true}};
            const auto wire=encode_local_plan(set);require(encode_local_plan(decode_local_plan(wire))==wire,"set operation wire");
            set.version=5;bool bad=false;try{validate_local_plan(set);}catch(const std::exception &){bad=true;}require(bad,"old version accepted set operation");
            set.version=6;set.nodes.back().children={1};bad=false;try{validate_local_plan(set);}catch(const std::exception &){bad=true;}require(bad,"set arity accepted");
            set.nodes.back().children={1,2};set.nodes.back().schema[0].nullable=false;bad=false;try{validate_local_plan(set);}catch(const std::exception &){bad=true;}require(bad,"set schema mismatch accepted");
        }
        {
            LocalPlan window;window.version=7;Schema schema{{1,"k",{TypeKind::Varchar},true},{2,"v",{},true}};window.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode n;n.id=2;n.kind=LocalNodeKind::WindowAggregate;n.children={1};n.schema=schema;n.schema.push_back({3,"total",{TypeKind::Decimal,38,0},true});
            n.expressions={column(0,schema[0])};n.aggregates={{LocalAggregateKind::Sum,column(0,schema[1]),false}};
            window.nodes={input,n};window.outputs={{0,2,true}};const auto wire=encode_local_plan(window);
            require(encode_local_plan(decode_local_plan(wire))==wire,"window wire roundtrip");
            auto bad=[&](LocalPlan p){bool rejected=false;try{validate_local_plan(p);}catch(const std::exception &){rejected=true;}require(rejected,"invalid whole-partition window accepted");};
            auto cumulative=window;cumulative.version=10;cumulative.nodes.back().kind=LocalNodeKind::WindowRows;
            cumulative.nodes.back().sort_keys={{column(0,schema[1]),true,true}};
            auto cumulative_wire=encode_local_plan(cumulative);require(encode_local_plan(decode_local_plan(cumulative_wire))==cumulative_wire,"ROWS wire");
            cumulative.nodes.back().kind=LocalNodeKind::WindowRange;
            cumulative_wire=encode_local_plan(cumulative);require(encode_local_plan(decode_local_plan(cumulative_wire))==cumulative_wire,"RANGE wire");
            auto v9=cumulative;v9.version=9;bad(v9);v9=cumulative;v9.nodes.back().schema[0].nullable=false;bad(v9);
            auto old=window;old.version=6;bad(old);auto changed=window;changed.nodes.back().schema[0].nullable=false;bad(changed);
            changed=window;changed.nodes.back().aggregates[0].distinct=true;bad(changed);
            changed=window;changed.nodes.back().sort_keys={{column(0,schema[1]),false,false}};bad(changed);
            changed=window;changed.nodes.back().aggregates[0].kind=LocalAggregateKind::Average;bad(changed);
            changed.version=8;changed.nodes.back().schema.back().type={TypeKind::Double};
            const auto avg_wire=encode_local_plan(changed);require(encode_local_plan(decode_local_plan(avg_wire))==avg_wire,"window AVG wire");
            auto wrong=changed;wrong.nodes.back().schema.back().nullable=false;bad(wrong);
            wrong=changed;wrong.nodes.back().aggregates[0].distinct=true;bad(wrong);
        }
        {
            LocalPlan absolute;absolute.version=8;Schema schema{{1,"value",{TypeKind::Decimal,18,2},true}};absolute.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode projection;projection.id=2;projection.kind=LocalNodeKind::Project;projection.children={1};projection.schema=schema;
            projection.expressions={scalar_expression("abs",{column(0,schema[0])})};absolute.nodes={input,projection};absolute.outputs={{0,2,true}};
            const auto wire=encode_local_plan(absolute);require(encode_local_plan(decode_local_plan(wire))==wire,"ABS wire");
            absolute.version=7;bool rejected=false;try{validate_local_plan(absolute);}catch(const std::exception &){rejected=true;}require(rejected,"old version accepted ABS");
            rejected=false;try{scalar_expression("abs",{null_expression({TypeKind::Varchar})});}catch(const std::exception &){rejected=true;}require(rejected,"ABS accepted text");
        }
        {
            LocalPlan rank;rank.version=9;Schema schema{{1,"v",{},true}};rank.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode n;n.id=2;n.kind=LocalNodeKind::WindowRank;n.children={1};n.schema=schema;n.schema.push_back({2,"rank",{},false});n.sort_keys={{column(0,schema[0]),true,true}};
            rank.nodes={input,n};rank.outputs={{0,2,true}};const auto wire=encode_local_plan(rank);require(encode_local_plan(decode_local_plan(wire))==wire,"rank wire");
            auto bad=[&](LocalPlan p){bool rejected=false;try{validate_local_plan(p);}catch(const std::exception &){rejected=true;}require(rejected,"invalid rank accepted");};
            auto old=rank;old.version=8;bad(old);old=rank;old.nodes.back().schema.back().nullable=true;bad(old);
            old=rank;old.nodes.back().aggregates={{LocalAggregateKind::CountStar,{},false}};bad(old);
            old=rank;old.nodes.back().schema[0].nullable=false;bad(old);
            for(auto kind:{LocalNodeKind::WindowDenseRank,LocalNodeKind::WindowRowNumber}){
                auto family=rank;family.version=11;family.nodes.back().kind=kind;
                const auto encoded=encode_local_plan(family);require(encode_local_plan(decode_local_plan(encoded))==encoded,"rank family wire");
                family.version=10;bad(family);
            }
        }
        auto ordered=plan;ordered.version=2;
        LocalPlanNode sort;sort.id=60;sort.kind=LocalNodeKind::Sort;sort.children={40};sort.schema=aggregate.schema;
        sort.sort_keys={{column(0,sort.schema[0]),true,true}};
        LocalPlanNode limit;limit.id=70;limit.kind=LocalNodeKind::Limit;limit.children={60};limit.schema=sort.schema;limit.limit=0;limit.offset=9;
        ordered.nodes.push_back(sort);ordered.nodes.push_back(limit);ordered.outputs={{0,70,true}};
        auto roundtrip=decode_local_plan(encode_local_plan(ordered));
        require(roundtrip.nodes.back().limit==std::optional<uint64_t>{0} && roundtrip.nodes.back().offset==9 &&
            roundtrip.nodes[roundtrip.nodes.size()-2].sort_keys[0].nulls_first,"sort/zero-limit wire semantics lost");
        require(operator_contract(LocalNodeKind::Sort).scope==OperatorScope::Global &&
            operator_contract(LocalNodeKind::Filter).scope==OperatorScope::Partition,"operator distribution contract");
        auto malformed=ordered;malformed.version=1;rejected=false;
        try{validate_local_plan(malformed);}catch(const std::exception &){rejected=true;}require(rejected,"v1 accepted new operator");
        malformed=ordered;malformed.nodes[0].limit=1;rejected=false;
        try{validate_local_plan(malformed);}catch(const std::exception &){rejected=true;}require(rejected,"misplaced limit metadata accepted");
        {
            LocalPlan scalar;scalar.version=2;Schema schema{{7,"n",{TypeKind::Integer},true}};scalar.inputs={{1,schema}};
            LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
            auto n=column(0,schema[0]);auto quotient=arithmetic_expression(ExpressionKind::Divide,n,integer_expression(2));
            auto value=case_expression({null_test_expression(n,false),null_expression({TypeKind::Double}),quotient});
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};project.schema={{1,"value",{TypeKind::Double},true}};project.expressions={value};
            scalar.nodes={input,project};scalar.outputs={{0,2,true}};auto wire=encode_local_plan(scalar);
            require(encode_local_plan(decode_local_plan(wire))==wire,"CASE/DOUBLE/division wire roundtrip");
            project.expressions={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Case,{TypeKind::Double},true,0,0,{}, {},0,{n,quotient}})};
            scalar.nodes.back()=project;bool bad=false;try{validate_local_plan(scalar);}catch(const std::exception &){bad=true;}
            require(bad,"malformed CASE accepted");
        }
        {
            auto text=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"你好",0,{}});
            auto bankers=round_even_expression(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},"2.5",0,{}}));validate_local_expression(bankers,{});
            require(bankers->type==DataType{TypeKind::Double} && !bankers->nullable,"round-even result type");
            auto lowered=scalar_expression("lower",{text});validate_local_expression(lowered,{});
            require(lowered->type==text->type && lowered->nullable==text->nullable,"LOWER type and nullability");
            auto rounded=scalar_expression("round",{decimal_expression("12.34"),integer_expression(1)});validate_local_expression(rounded,{});
            require(rounded->type.kind==TypeKind::Decimal && rounded->type.scale==1,"ROUND decimal scale");
            bool invalid=false;try{scalar_expression("round",{text});}catch(const std::exception &){invalid=true;}require(invalid,"ROUND text accepted");
            invalid=false;try{scalar_expression("round",{decimal_expression("12.34"),null_expression({TypeKind::Integer})});}catch(const std::exception &){invalid=true;}require(invalid,"DECIMAL ROUND NULL scale accepted");
            auto membership=scalar_expression("not_in",{integer_expression(1),integer_expression(2),null_expression()});
            auto negated=scalar_expression("not",{membership});validate_local_expression(negated,{});
            auto joined=scalar_expression("concat",{text,null_expression({TypeKind::Varchar})});
            require(!joined->nullable,"CONCAT ignores NULL arguments");validate_local_expression(joined,{});
            auto substring=scalar_expression("substring",{text,integer_expression(1),integer_expression(2)});validate_local_expression(substring,{});
            auto like=scalar_expression("like",{text,text});validate_local_expression(like,{});
            require(expression_requires_acceptance(substring) && expression_requires_acceptance(like),"fallible scalar must complete before publication");
            auto malformed=*joined;malformed.name="unregistered";bool bad=false;
            try{validate_local_expression(std::make_shared<const BoundExpression>(malformed),{});}catch(const std::exception &){bad=true;}
            require(bad,"unknown scalar function accepted");
            malformed=*joined;malformed.nullable=true;bad=false;
            validate_local_expression(std::make_shared<const BoundExpression>(malformed),{});
            try{validate_duckdb_expression_signature(std::make_shared<const BoundExpression>(malformed));}catch(const std::exception &){bad=true;}
            require(bad,"invalid scalar nullability accepted by backend");
            LocalPlan scalar;scalar.inputs={{1,{{1,"dummy",{},false}}}};
            LocalPlanNode input;input.id=1;input.input_port=1;input.schema=scalar.inputs[0].schema;
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};
            project.schema={{1,"membership",negated->type,negated->nullable},{2,"text",joined->type,joined->nullable}};project.expressions={negated,joined};
            scalar.nodes={input,project};scalar.outputs={{0,2,true}};auto wire=encode_local_plan(scalar);
            require(encode_local_plan(decode_local_plan(wire))==wire,"registered scalar wire roundtrip");
        }
        {
            Schema source{{1,"v",{TypeKind::Integer},true}};
            LocalPlan distinct;distinct.version=17;distinct.inputs={{0,source}};
            LocalPlanNode input;input.id=1;input.schema=source;
            LocalPlanNode aggregate;aggregate.id=2;aggregate.kind=LocalNodeKind::Aggregate;aggregate.children={1};
            for(auto kind:{LocalAggregateKind::Sum,LocalAggregateKind::Average,LocalAggregateKind::Min,LocalAggregateKind::Max}){
                auto type=kind==LocalAggregateKind::Sum?sum_type(source[0].type):kind==LocalAggregateKind::Average?DataType{TypeKind::Double}:source[0].type;
                aggregate.schema.push_back({static_cast<uint32_t>(aggregate.schema.size()+1),"v"+std::to_string(aggregate.schema.size()),type,true});
                aggregate.aggregates.push_back({kind,column(0,source[0]),true});
                require(!supports_partial_merge(aggregate.aggregates.back()),"DISTINCT permitted scalar partial merge");
            }
            distinct.nodes={input,aggregate};distinct.outputs={{0,2,true}};
            auto wire=encode_local_plan(distinct);require(encode_local_plan(decode_local_plan(wire))==wire,"v17 distinct wire roundtrip");
            distinct.version=16;bool rejected=false;try{validate_local_plan(distinct);}catch(const std::exception &){rejected=true;}require(rejected,"v16 accepted extended DISTINCT");
            distinct.version=17;distinct.nodes.back().aggregates[0]={LocalAggregateKind::CountStar,{},true};rejected=false;
            try{validate_local_plan(distinct);}catch(const std::exception &){rejected=true;}require(rejected,"DISTINCT star accepted");
        }
        {
            Schema source{{1,"v",{TypeKind::Integer},true}};LocalPlan mixed;mixed.version=18;mixed.inputs={{0,source}};
            LocalPlanNode input;input.id=1;input.schema=source;
            LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowRows;window.children={1};window.schema=source;
            window.schema.push_back({2,"count",{},false});window.aggregates={{LocalAggregateKind::CountStar,{}}};
            window.sort_keys={{column(0,source[0]),false,true}};
            window.window_rankings={LocalNodeKind::WindowRank,LocalNodeKind::WindowDenseRank,LocalNodeKind::WindowRowNumber};
            for(uint32_t i=0;i<3;++i)window.schema.push_back({i+3,"rank"+std::to_string(i),{},false});
            mixed.nodes={input,window};mixed.outputs={{0,2,true}};
            auto wire=encode_local_plan(mixed);require(encode_local_plan(decode_local_plan(wire))==wire,"mixed window wire roundtrip");
            auto bad=[&](LocalPlan invalid){bool rejected=false;try{validate_local_plan(invalid);}catch(const std::exception &){rejected=true;}require(rejected,"malformed mixed window accepted");};
            auto invalid=mixed;invalid.version=17;bad(invalid);
            invalid=mixed;invalid.nodes.back().window_rankings[0]=LocalNodeKind::Aggregate;bad(invalid);
            invalid=mixed;invalid.nodes.back().schema.back().nullable=true;bad(invalid);
            invalid=mixed;invalid.nodes.back().schema.back().type={TypeKind::Integer};bad(invalid);
            invalid=mixed;invalid.nodes.front().window_rankings={LocalNodeKind::WindowRank};bad(invalid);
            invalid=mixed;invalid.nodes.back().aggregates.clear();bad(invalid);
            invalid=mixed;invalid.nodes.back().schema.pop_back();bad(invalid);
            auto rows=mixed;rows.version=19;rows.nodes.back().rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,2,1};
            auto rows_wire=encode_local_plan(rows);require(encode_local_plan(decode_local_plan(rows_wire))==rows_wire,"ROWS frame wire roundtrip");
            invalid=rows;invalid.version=18;bad(invalid);
            invalid=rows;invalid.nodes.back().kind=LocalNodeKind::WindowRange;bad(invalid);
            invalid=rows;invalid.nodes.back().rows_frame->start=LocalWindowBoundary::UnboundedFollowing;bad(invalid);
            invalid=rows;invalid.nodes.back().rows_frame->end=LocalWindowBoundary::UnboundedPreceding;bad(invalid);
            invalid=rows;invalid.nodes.back().rows_frame->start_offset=UINT64_MAX;bad(invalid);
            invalid=rows;invalid.nodes.back().rows_frame->start=LocalWindowBoundary::CurrentRow;bad(invalid);
            rows.nodes.back().rows_frame=LocalRowsFrame{LocalWindowBoundary::Following,LocalWindowBoundary::Following,2,1};validate_local_plan(rows);
            rows.nodes.back().rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::CurrentRow,INT64_MAX,0};validate_local_plan(rows);

        }
        {
            auto decimal=cast_expression(integer_expression(12),{TypeKind::Decimal,18,2});
            for(auto name:{"floor","ceil","ceiling","trunc","sign"}){
                auto value=scalar_expression(name,{decimal});require(value->type==DataType{TypeKind::Decimal,18,0},"numeric scalar DECIMAL result");validate_local_expression(value,{});
                bool rejected=false;try{scalar_expression(name,{null_expression({TypeKind::Varchar})});}catch(const std::exception &){rejected=true;}require(rejected,"numeric scalar accepted text");
            }
            auto value=scalar_expression("mod",{integer_expression(INT64_MIN),integer_expression(-1)});require(expression_requires_acceptance(value),"MOD did not require acceptance");
            require(scalar_expression("trunc",{decimal,integer_expression(1)})->type==DataType{TypeKind::Decimal,18,1},"TRUNC fixed scale");
            require(scalar_expression("trunc",{decimal,null_expression({TypeKind::Integer})})->nullable,"TRUNC NULL scale not nullable");
            bool rejected=false;try{scalar_expression("mod",{cast_expression(integer_expression(1),{TypeKind::Double}),integer_expression(1)});}catch(const std::exception &){rejected=true;}require(rejected,"MOD accepted DOUBLE");
        }
        {
            Schema schema{{1,"small",{TypeKind::SmallInt},true}};LocalPlan small;small.version=21;small.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;small.nodes={input};small.outputs={{0,1,true}};
            auto wire=encode_local_plan(small);require(encode_local_plan(decode_local_plan(wire))==wire,"SMALLINT wire roundtrip");
            small.version=20;bool rejected=false;try{validate_local_plan(small);}catch(const std::exception &){rejected=true;}require(rejected,"old version accepted SMALLINT schema");
            small.version=21;LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};project.schema=schema;
            auto literal=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::SmallInt},false,0,0,{}, {},INT16_MIN,{}});project.expressions={literal};small.nodes.push_back(project);small.outputs={{0,2,true}};validate_local_plan(small);
            auto invalid=*literal;invalid.integer=INT16_MAX+1;small.nodes.back().expressions={std::make_shared<const BoundExpression>(invalid)};
            rejected=false;try{validate_local_plan(small);}catch(const std::exception &){rejected=true;}require(rejected,"out of range SMALLINT literal accepted");
            auto hidden=small;hidden.version=20;hidden.inputs[0].schema[0].type={TypeKind::BigInt};hidden.nodes[0].schema=hidden.inputs[0].schema;hidden.nodes.back().schema[0].type={TypeKind::Double};hidden.nodes.back().expressions={cast_expression(literal,{TypeKind::Double})};
            rejected=false;try{validate_local_plan(hidden);}catch(const std::exception &){rejected=true;}require(rejected,"old version accepted nested SMALLINT expression");
            auto cast=cast_expression(column(0,schema[0]),{TypeKind::Integer});require(!expression_requires_acceptance(cast),"SMALLINT widening considered fallible");
            require(expression_requires_acceptance(cast_expression(integer_expression(32768),{TypeKind::SmallInt})),"SMALLINT narrowing not checked");
            require(common_numeric_type({TypeKind::SmallInt},{TypeKind::Integer})==DataType{TypeKind::Integer},"SMALLINT/INTEGER common type");
            require(common_numeric_type({TypeKind::SmallInt},{TypeKind::BigInt})==DataType{},"SMALLINT/BIGINT common type");
        }
        {
            Schema schema{{1,"real",{TypeKind::Float},true}};LocalPlan plan;plan.version=22;plan.inputs={{0,schema}};
            LocalPlanNode input;input.id=1;input.schema=schema;plan.nodes={input};plan.outputs={{0,1,true}};
            auto wire=encode_local_plan(plan);require(encode_local_plan(decode_local_plan(wire))==wire,"FLOAT wire roundtrip");
            plan.version=21;bool rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"old version accepted FLOAT schema");
            auto value=column(0,schema[0]);require(sum_type(value->type)==DataType{TypeKind::Double},"FLOAT SUM must accumulate in DOUBLE");
            require(common_numeric_type(value->type,{TypeKind::Integer})==value->type && common_numeric_type(value->type,{TypeKind::Decimal,18,2})==value->type,"FLOAT numeric promotion");
            require(arithmetic_expression(ExpressionKind::Add,value,value)->type==value->type,"FLOAT arithmetic widened unexpectedly");
            require(!expression_requires_acceptance(cast_expression(value,{TypeKind::Double})),"FLOAT exact widening considered fallible");
            require(expression_requires_acceptance(cast_expression(integer_expression(1),value->type)),"FLOAT narrowing not checked");
            auto literal=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Float},false,0,0,{},"0.1",0,{}});
            validate_local_expression(literal,{});auto doubled=cast_expression(literal,{TypeKind::Double});
            plan.inputs[0].schema[0].type={TypeKind::Double};plan.nodes[0].schema=plan.inputs[0].schema;
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};project.schema=plan.inputs[0].schema;project.expressions={doubled};plan.nodes.push_back(project);plan.outputs={{0,2,true}};
            rejected=false;try{validate_local_plan(plan);}catch(const std::exception &){rejected=true;}require(rejected,"old version accepted nested FLOAT");
        }
        std::cout << "PASS typed multi-input/output graph, schema, fields, cycles, arity, versioned wire\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
