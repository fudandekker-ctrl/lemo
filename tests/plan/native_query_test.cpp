#include "cspark/plan/native_query.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/plan/statement.hpp"
#include <functional>
#include <iostream>
using namespace cspark;
namespace {
void checked(bool ok,int line){if(!ok)throw std::runtime_error("native query contract assertion at line "+std::to_string(line));}
#define check(...) checked((__VA_ARGS__),__LINE__)
void rejects(const std::function<void()> &action){try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid native query accepted");}
}
int main(){
    try {
        {
            const Schema fields{{1,"k",{},true}};LogicalPlan query;
            query.relations={{1,"left","l",TableDefinition({},fields)},{2,"right","r",TableDefinition({},fields)}};
            auto left=bind_column(1,"l",fields,"k"),right=bind_column(2,"r",fields,"k");
            query.join_condition=comparison_expression("=",left,right);query.projections={{"k",left}};query.output_schema=fields;
            NativeQuery value;value.format_version=3;value.relational=query;value.native_query=true;value.native_query_version=2;
            const auto wire=encode_native_query(value);check(decode_native_query(wire).native_query);
            check(encode_native_query(decode_native_query(wire))==wire);
            auto bad=wire;bad.replace(0,std::string("CSPARK_NATIVE_QUERY 2").size(),"CSPARK_NATIVE_QUERY 1");
            rejects([&]{decode_native_query(bad);});
            rejects([&]{decode_native_query(wire+" trailing");});
            auto extended=value;extended.native_query_version=2;
            auto expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Add,{},true,0,0,{}, {},0,{left,integer_expression(1)}});
            extended.relational->projections[0].expression=expression;
            const auto version2=encode_native_query(extended);
            check(version2.rfind("CSPARK_NATIVE_QUERY 2",0)==0 && encode_native_query(decode_native_query(version2))==version2);
            auto wrong=extended;wrong.native_query_version=1;rejects([&]{encode_native_query(wrong);});
            wrong=extended;wrong.relational->projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{},true,0,0,{},"unregistered",0,{left}});
            rejects([&]{encode_native_query(wrong);});
            wrong=extended;wrong.relational->projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Add,{},true,0,0,{}, {},0,{left}});
            rejects([&]{encode_native_query(wrong);});
            wrong=extended;wrong.relational->output_schema[0].type={TypeKind::Boolean};rejects([&]{encode_native_query(wrong);});
            auto downgraded=version2;downgraded.replace(0,std::string("CSPARK_NATIVE_QUERY 2").size(),"CSPARK_NATIVE_QUERY 1");
            rejects([&]{decode_native_query(downgraded);});
            auto aggregate=extended;aggregate.native_query_version=3;aggregate.native_aggregation=true;
            aggregate.native_groups={left};aggregate.native_having=comparison_expression(">",left,integer_expression(0));
            aggregate.relational->projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{},true,0,0,{},"count_star",0,{}});
            const auto v3=encode_native_query(aggregate);check(v3.rfind("CSPARK_NATIVE_QUERY 3",0)==0 && encode_native_query(decode_native_query(v3))==v3);
            auto unsupported=aggregate;unsupported.native_query_version=2;rejects([&]{encode_native_query(unsupported);});
            unsupported=aggregate;unsupported.native_aggregation=false;rejects([&]{encode_native_query(unsupported);});
            auto downgrade=v3;downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 3").size(),"CSPARK_NATIVE_QUERY 2");rejects([&]{decode_native_query(downgrade);});
            auto single=extended;single.native_query_version=4;
            single.relational->relations.resize(1);single.relational->join_condition.reset();
            const auto v4=encode_native_query(single);
            check(v4.rfind("CSPARK_NATIVE_QUERY 4",0)==0 && encode_native_query(decode_native_query(v4))==v4);
            auto single_old=single;single_old.native_query_version=2;rejects([&]{encode_native_query(single_old);});
            single_old=single;single_old.native_query_version=3;rejects([&]{encode_native_query(single_old);});
            auto wrong_single=single;wrong_single.relational->join_condition=query.join_condition;rejects([&]{encode_native_query(wrong_single);});
            wrong_single=single;wrong_single.relational->relations=query.relations;rejects([&]{encode_native_query(wrong_single);});
            wrong_single=single;wrong_single.relational->projections[0].expression=right;rejects([&]{encode_native_query(wrong_single);});
            auto v4_downgrade=v4;v4_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 4").size(),"CSPARK_NATIVE_QUERY 3");rejects([&]{decode_native_query(v4_downgrade);});
            auto single_grouped=aggregate;single_grouped.native_query_version=4;
            single_grouped.relational->relations.resize(1);single_grouped.relational->join_condition.reset();
            const auto v4_grouped=encode_native_query(single_grouped);
            const auto decoded_single=decode_native_query(v4_grouped);
            check(decoded_single.native_aggregation && decoded_single.native_groups.size()==1 && decoded_single.native_having &&
                encode_native_query(decoded_single)==v4_grouped);
            auto terminal=single;terminal.native_query_version=5;
            terminal.native_order={{left,true,true}};terminal.native_has_slice=true;terminal.native_limit=7;terminal.native_offset=2;
            const auto v5=encode_native_query(terminal);const auto decoded_terminal=decode_native_query(v5);
            check(v5.rfind("CSPARK_NATIVE_QUERY 5",0)==0 && encode_native_query(decoded_terminal)==v5 &&
                decoded_terminal.native_order.size()==1 && decoded_terminal.native_order[0].descending && decoded_terminal.native_order[0].nulls_first &&
                decoded_terminal.native_limit==7 && decoded_terminal.native_offset==2);
            auto unbounded=terminal;unbounded.native_limit.reset();unbounded.native_offset=0;
            check(!decode_native_query(encode_native_query(unbounded)).native_limit);
            auto join_terminal=extended;join_terminal.native_query_version=5;join_terminal.native_order={{right,false,false}};
            check(decode_native_query(encode_native_query(join_terminal)).relational->relations.size()==2);
            auto invalid_terminal=terminal;invalid_terminal.native_query_version=4;rejects([&]{encode_native_query(invalid_terminal);});
            invalid_terminal=terminal;invalid_terminal.native_has_slice=false;rejects([&]{encode_native_query(invalid_terminal);});
            invalid_terminal=terminal;invalid_terminal.native_offset=UINT64_MAX;rejects([&]{encode_native_query(invalid_terminal);});
            invalid_terminal=terminal;invalid_terminal.native_order={{right,false,false}};rejects([&]{encode_native_query(invalid_terminal);});
            invalid_terminal=single;invalid_terminal.native_query_version=5;rejects([&]{encode_native_query(invalid_terminal);});
            auto terminal_downgrade=v5;terminal_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 5").size(),"CSPARK_NATIVE_QUERY 4");
            rejects([&]{decode_native_query(terminal_downgrade);});
            auto left_join=extended;left_join.native_query_version=6;left_join.native_join_kind=NativeJoinKind::Left;
            left_join.relational->projections[0].expression=right;
            const auto v6=encode_native_query(left_join);const auto decoded_left=decode_native_query(v6);
            check(v6.rfind("CSPARK_NATIVE_QUERY 6",0)==0 && decoded_left.native_join_kind==NativeJoinKind::Left &&
                decoded_left.relational->relations.size()==2 && encode_native_query(decoded_left)==v6);
            auto left_terminal=left_join;left_terminal.native_order={{right,true,false}};
            left_terminal.native_has_slice=true;left_terminal.native_limit=3;left_terminal.native_offset=1;
            const auto decoded_left_terminal=decode_native_query(encode_native_query(left_terminal));
            check(decoded_left_terminal.native_order.size()==1 && decoded_left_terminal.native_limit==3);
            for(const auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}) {
                auto outer=extended;outer.native_query_version=7;outer.native_join_kind=kind;
                outer.relational->projections[0].expression=left;
                const auto v7=encode_native_query(outer);const auto decoded_outer=decode_native_query(v7);
                check(v7.rfind("CSPARK_NATIVE_QUERY 7",0)==0 && decoded_outer.native_join_kind==kind &&
                    encode_native_query(decoded_outer)==v7);
                outer.native_order={{right,true,false}};outer.native_has_slice=true;outer.native_limit=3;outer.native_offset=1;
                check(decode_native_query(encode_native_query(outer)).native_order.size()==1);
                auto invalid_outer=outer;invalid_outer.native_query_version=6;rejects([&]{encode_native_query(invalid_outer);});
                invalid_outer=outer;invalid_outer.native_join_kind=NativeJoinKind::Left;rejects([&]{encode_native_query(invalid_outer);});
                invalid_outer=outer;invalid_outer.relational->relations.resize(1);invalid_outer.relational->join_condition.reset();rejects([&]{encode_native_query(invalid_outer);});
                invalid_outer=outer;invalid_outer.native_join_kind=static_cast<NativeJoinKind>(4);rejects([&]{encode_native_query(invalid_outer);});
                auto nonnull=*left;nonnull.nullable=false;
                invalid_outer=outer;invalid_outer.relational->projections[0].expression=std::make_shared<const BoundExpression>(nonnull);
                rejects([&]{encode_native_query(invalid_outer);});
                if(kind==NativeJoinKind::Full) {
                    auto nonnull_right=*right;nonnull_right.nullable=false;
                    invalid_outer=outer;invalid_outer.relational->projections[0].expression=std::make_shared<const BoundExpression>(nonnull_right);
                    rejects([&]{encode_native_query(invalid_outer);});
                }
                auto downgrade=v7;downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 7").size(),"CSPARK_NATIVE_QUERY 6");
                rejects([&]{decode_native_query(downgrade);});
            }
            auto multi=extended;multi.native_query_version=8;multi.relational->join_condition.reset();
            multi.relational->relations.push_back({3,"third","t",TableDefinition({},fields)});
            auto third=bind_column(3,"t",fields,"k");
            multi.native_joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
                {0,1,2,NativeJoinKind::Left,comparison_expression("=",left,right)},
                {3,0,0,NativeJoinKind::Inner,{}},{0,3,4,NativeJoinKind::Full,comparison_expression("=",right,third)}};
            multi.native_join_root=5;const auto multi_wire=encode_native_query(multi);
            check(multi_wire.rfind("CSPARK_NATIVE_QUERY 8",0)==0 && encode_native_query(decode_native_query(multi_wire))==multi_wire);
            {
                NativeQuery composed;composed.format_version=3;composed.native_query=true;composed.native_query_version=9;composed.relational=LogicalPlan{};
                composed.relational->relations={extended.relational->relations[0]};
                NativeQueryBlock leaf;leaf.inputs={{1,0,"s1",fields}};leaf.joins={{1,0,0,NativeJoinKind::Inner,{}}};leaf.join_root=1;
                leaf.output_schema={{1,"__pg_col_1",left->type,true}};leaf.projections={{"__pg_col_1",left}};leaf.materialized=true;
                NativeQueryBlock derived;derived.inputs={{0,1,"s1",leaf.output_schema}};derived.joins=leaf.joins;derived.join_root=1;derived.output_schema=leaf.output_schema;
                derived.projections={{"__pg_col_1",bind_column(1,"s1",leaf.output_schema,"__pg_col_1")}};derived.distinct=true;
                NativeQueryBlock set;set.kind=NativeQueryKind::UnionDistinct;set.left=1;set.right=2;set.output_schema=leaf.output_schema;
                composed.native_blocks={leaf,derived,set};composed.native_root=3;composed.relational->output_schema=set.output_schema;
                const auto wire=encode_native_query(composed);check(wire.rfind("CSPARK_NATIVE_QUERY 9",0)==0 && encode_native_query(decode_native_query(wire))==wire);
                // New frontend literal/parameter mappings use the existing v9
                // CAST(VARCHAR) representation, not a new wire expression kind.
                for(const auto kind:{NativeQueryKind::IntersectDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptDistinct,NativeQueryKind::ExceptAll}) {
                    auto sets=composed;sets.native_query_version=12;sets.native_blocks.back().kind=kind;
                    const auto set_wire=encode_native_query(sets);
                    check(set_wire.rfind("CSPARK_NATIVE_QUERY 12",0)==0 && set_wire.find("CSPARK_NATIVE_COMPOSITION 4")!=std::string::npos &&
                        encode_native_query(decode_native_query(set_wire))==set_wire);
                    for(const auto version:{9u,10u,11u}) {auto old=sets;old.native_query_version=version;rejects([&]{encode_native_query(old);});}
                }
                auto unnecessary_v12=composed;unnecessary_v12.native_query_version=12;rejects([&]{encode_native_query(unnecessary_v12);});
                {
                    auto aggregated=composed;aggregated.native_query_version=13;aggregated.native_blocks={leaf};aggregated.native_root=1;
                    auto &block=aggregated.native_blocks[0];block.materialized=false;block.aggregation=true;
                    block.output_schema={{1,"__pg_col_1",{},true}};
                    BoundExpression reference{ExpressionKind::Scalar,{},true};reference.name="__cspark_native_aggregate";reference.integer=1;
                    block.projections={{"__pg_col_1",std::make_shared<const BoundExpression>(reference)}};
                    NativeQueryAggregate call;call.function="count";call.type={};call.arguments={left};call.distinct=true;
                    call.filter=comparison_expression(">",left,integer_expression(0));block.aggregates={call};
                    aggregated.relational->output_schema=block.output_schema;
                    const auto aggregate_wire=encode_native_query(aggregated);
                    check(aggregate_wire.rfind("CSPARK_NATIVE_QUERY 13",0)==0 && aggregate_wire.find("CSPARK_NATIVE_COMPOSITION 5")!=std::string::npos &&
                        encode_native_query(decode_native_query(aggregate_wire))==aggregate_wire);
                    for(const auto version:{9u,10u,11u,12u}){auto old=aggregated;old.native_query_version=version;rejects([&]{encode_native_query(old);});}
                    auto misplaced=aggregated;misplaced.native_blocks[0].filter=block.projections[0].expression;rejects([&]{encode_native_query(misplaced);});
                    auto nested=aggregated;nested.native_blocks[0].aggregates[0].arguments={block.projections[0].expression};rejects([&]{encode_native_query(nested);});
                    auto window_arg=aggregated;auto win=reference;win.name="__cspark_native_window";
                    window_arg.native_blocks[0].aggregates[0].arguments={std::make_shared<const BoundExpression>(win)};rejects([&]{encode_native_query(window_arg);});
                    auto bad_filter=aggregated;bad_filter.native_blocks[0].aggregates[0].filter=integer_expression(1);rejects([&]{encode_native_query(bad_filter);});
                    auto bad_function=aggregated;bad_function.native_blocks[0].aggregates[0].function="regr_count";rejects([&]{encode_native_query(bad_function);});
                    auto multi_count=aggregated;multi_count.native_blocks[0].aggregates[0].arguments.push_back(left);rejects([&]{encode_native_query(multi_count);});
                    auto mixed=aggregated;auto other=block;other.aggregates[0].distinct=false;mixed.native_blocks.push_back(other);
                    auto difference=set;difference.kind=NativeQueryKind::ExceptAll;difference.output_schema=block.output_schema;mixed.native_blocks.push_back(difference);mixed.native_root=3;
                    check(encode_native_query(decode_native_query(encode_native_query(mixed)))==encode_native_query(mixed));
                    auto grouping=aggregated;grouping.native_query_version=14;auto &gb=grouping.native_blocks[0];gb.groups={left};gb.grouping_sets={{0},{},{0}};
                    const auto grouping_wire=encode_native_query(grouping);check(grouping_wire.find("CSPARK_NATIVE_COMPOSITION 6")!=std::string::npos && encode_native_query(decode_native_query(grouping_wire))==grouping_wire);
                    auto old_grouping=grouping;old_grouping.native_query_version=13;rejects([&]{encode_native_query(old_grouping);});
                    auto invalid_group=grouping;invalid_group.native_blocks[0].grouping_sets={{1}};rejects([&]{encode_native_query(invalid_group);});
                    invalid_group=grouping;invalid_group.native_blocks[0].grouping_sets={{0,0}};rejects([&]{encode_native_query(invalid_group);});
                    BoundExpression grouping_call{ExpressionKind::Scalar,{TypeKind::Integer},false};grouping_call.name="__cspark_native_grouping";grouping_call.children={left};
                    gb.aggregates.clear();gb.grouping_sets.clear();gb.projections={{"__pg_col_1",std::make_shared<const BoundExpression>(grouping_call)}};gb.output_schema[0].type={TypeKind::Integer};grouping.relational->output_schema=gb.output_schema;
                    check(encode_native_query(decode_native_query(encode_native_query(grouping)))==encode_native_query(grouping));
                    auto misplaced_group=grouping;misplaced_group.native_blocks[0].filter=gb.projections[0].expression;rejects([&]{encode_native_query(misplaced_group);});
                    misplaced_group=grouping;misplaced_group.native_blocks[0].groups={gb.projections[0].expression};rejects([&]{encode_native_query(misplaced_group);});
                    for(const auto &name:{"count","regr_count"}){
                        auto compatible=aggregated;compatible.native_query_version=16;auto &call=compatible.native_blocks[0].aggregates[0];call.function=name;call.arguments={left,left};
                        const auto wire=encode_native_query(compatible);check(wire.find("CSPARK_NATIVE_COMPOSITION 8")!=std::string::npos && encode_native_query(decode_native_query(wire))==wire);
                        auto old=compatible;old.native_query_version=15;rejects([&]{encode_native_query(old);});
                        if(call.function=="count"){call.arguments.assign(100,left);check(encode_native_query(decode_native_query(encode_native_query(compatible)))==encode_native_query(compatible));call.arguments.push_back(left);rejects([&]{encode_native_query(compatible);});}
                        else {call.arguments.pop_back();rejects([&]{encode_native_query(compatible);});}
                    }
                    auto unnecessary_v13=composed;unnecessary_v13.native_query_version=13;rejects([&]{encode_native_query(unnecessary_v13);});
                }
                auto typed=composed;typed.native_blocks={leaf};typed.native_root=1;
                auto &typed_block=typed.native_blocks[0];typed_block.materialized=false;
                typed_block.projections.clear();typed_block.output_schema.clear();
                const std::vector<std::pair<DataType,std::string>> typed_values{
                    {{TypeKind::Date},"2024-02-29"},
                    {{TypeKind::Uuid},"00112233-4455-6677-8899-aabbccddeeff"},
                    {{TypeKind::Blob},"\\x00\\xff"},
                    {{TypeKind::Timestamp},"2024-02-29 23:59:59.123456"},
                    {{TypeKind::Time},"24:00:00.000000"},
                    {{TypeKind::TimestampTz},"2024-02-29 23:59:59.123456+00"},
                    {{TypeKind::Decimal,18,5},"12.34000"},
                    {{TypeKind::Float},"1.234567"},{{TypeKind::Double},"1.23456789012345"}
                };
                for(size_t i=0;i<typed_values.size();++i) {
                    const auto &value=typed_values[i];const auto name="value"+std::to_string(i),null_name="null"+std::to_string(i);
                    const auto literal=std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},value.second});
                    typed_block.projections.push_back({name,cast_expression(literal,value.first)});
                    typed_block.output_schema.push_back({static_cast<uint32_t>(2*i+1),name,value.first,false});
                    typed_block.projections.push_back({null_name,cast_expression(null_expression({TypeKind::Varchar}),value.first)});
                    typed_block.output_schema.push_back({static_cast<uint32_t>(2*i+2),null_name,value.first,true});
                }
                typed.relational->output_schema=typed_block.output_schema;
                const auto typed_wire=encode_native_query(typed);const auto restored_typed=decode_native_query(typed_wire);
                check(typed_wire.rfind("CSPARK_NATIVE_QUERY 9",0)==0 && encode_native_query(restored_typed)==typed_wire &&
                    restored_typed.native_blocks[0].output_schema==typed_block.output_schema);
                auto bad=composed;bad.native_blocks[1].inputs[0].query=2;rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_blocks[2].left=3;rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_blocks[1].inputs[0].schema[0].name="wrong";rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_blocks[1].projections[0].expression=bind_column(2,"s2",fields,"k");rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_query_version=8;rejects([&]{encode_native_query(bad);});
                bad=composed;bad.native_root=1;rejects([&]{encode_native_query(bad);});
                auto windowed=composed;windowed.native_query_version=10;windowed.native_blocks={leaf};windowed.native_root=1;
                auto &block=windowed.native_blocks[0];block.materialized=false;
                NativeQueryWindow rank;rank.function="row_number";rank.type={TypeKind::BigInt};rank.partitions={left};rank.order={{left,false,true}};
                block.windows.push_back(rank);BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},false};reference.name="__cspark_native_window";reference.integer=1;
                auto ref=std::make_shared<const BoundExpression>(reference);block.projections.push_back({"rn",ref});block.output_schema.push_back({2,"rn",{TypeKind::BigInt},false});windowed.relational->output_schema=block.output_schema;
                const auto window_wire=encode_native_query(windowed);check(window_wire.rfind("CSPARK_NATIVE_QUERY 10",0)==0 && encode_native_query(decode_native_query(window_wire))==window_wire);
                {
                    for(const auto &name:{"lag","lead","first_value","last_value","nth_value","ntile","stddev_samp","var_pop","covar_pop","corr","regr_avgx","regr_avgy","bool_and","bool_or"}){
                        auto newer=windowed;newer.native_query_version=15;auto &w=newer.native_blocks[0].windows[0];w.function=name;w.arguments={left};
                        if(w.function=="nth_value" || w.function=="covar_pop" || w.function=="corr" || w.function=="regr_avgx" || w.function=="regr_avgy")w.arguments.push_back(integer_expression(2));
                        if(w.function=="ntile")w.type={TypeKind::Integer};else if(w.function=="bool_and" || w.function=="bool_or")w.type={TypeKind::Boolean};
                        auto r=reference;r.type=w.type;newer.native_blocks[0].projections.back().expression=std::make_shared<const BoundExpression>(r);newer.native_blocks[0].output_schema.back().type=w.type;newer.relational->output_schema=newer.native_blocks[0].output_schema;
                        const auto wire=encode_native_query(newer);check(wire.find("CSPARK_NATIVE_COMPOSITION 7")!=std::string::npos && encode_native_query(decode_native_query(wire))==wire);
                        auto old=newer;old.native_query_version=14;rejects([&]{encode_native_query(old);});
                        w.arguments.clear();rejects([&]{encode_native_query(newer);});
                    }
                    auto filtered=windowed;filtered.native_query_version=15;auto &w=filtered.native_blocks[0].windows[0];w.function="count_star";w.filter=comparison_expression(">",left,integer_expression(0));
                    check(encode_native_query(decode_native_query(encode_native_query(filtered)))==encode_native_query(filtered));
                    w.filter=ref;rejects([&]{encode_native_query(filtered);});w.filter=integer_expression(1);rejects([&]{encode_native_query(filtered);});
                    w.filter={};rejects([&]{encode_native_query(filtered);});
                    auto bad_rank=windowed;bad_rank.native_query_version=15;bad_rank.native_blocks[0].windows[0].filter=comparison_expression(">",left,integer_expression(0));rejects([&]{encode_native_query(bad_rank);});
                }
                for(const auto &name:{"count","regr_count"}){
                    auto compatible=windowed;compatible.native_query_version=16;auto &w=compatible.native_blocks[0].windows[0];w.function=name;w.arguments={left,left};w.filter=comparison_expression(">",left,integer_expression(0));
                    const auto wire=encode_native_query(compatible);check(encode_native_query(decode_native_query(wire))==wire);
                    auto old=compatible;old.native_query_version=15;rejects([&]{encode_native_query(old);});
                    w.arguments.assign(101,left);rejects([&]{encode_native_query(compatible);});
                }
                {
                    auto ranged=windowed;ranged.native_query_version=17;auto &w=ranged.native_blocks[0].windows[0];w.function="count_star";w.frame_unit=NativeWindowFrameUnit::Range;w.start=NativeWindowBoundary::Preceding;w.start_expression=integer_expression(2);
                    const auto wire=encode_native_query(ranged);check(wire.find("CSPARK_NATIVE_COMPOSITION 9")!=std::string::npos && encode_native_query(decode_native_query(wire))==wire);
                    auto old=ranged;old.native_query_version=16;rejects([&]{encode_native_query(old);});
                    auto bad=ranged;bad.native_blocks[0].windows[0].start_offset=1;rejects([&]{encode_native_query(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression=left;rejects([&]{encode_native_query(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Rows;rejects([&]{encode_native_query(bad);});
                    LocalCalendarOffset literal{1,2,3,0};w.start_expression={};w.start_calendar=literal;
                    check(encode_native_query(decode_native_query(encode_native_query(ranged)))==encode_native_query(ranged));
                    w.start_calendar->operation=5;w.start_calendar->months=0;w.start_calendar->days=0;w.start_calendar->micros=0;w.start_calendar->arguments={literal};w.start_calendar->factor=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},"0.5",0,{}});
                    check(encode_native_query(decode_native_query(encode_native_query(ranged)))==encode_native_query(ranged));
                    w.start_calendar->infinity=1;rejects([&]{encode_native_query(ranged);});w.start_calendar={};
                    BoundExpression lexeme{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};lexeme.name="0.125";
                    BoundExpression numeric{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};numeric.name="__cspark_native_range_numeric";numeric.children={std::make_shared<const BoundExpression>(lexeme)};w.start_expression=std::make_shared<const BoundExpression>(numeric);
                    check(encode_native_query(decode_native_query(encode_native_query(ranged)))==encode_native_query(ranged));
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression={};rejects([&]{encode_native_query(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression={};bad.native_blocks[0].windows[0].start=NativeWindowBoundary::UnboundedPreceding;bad.native_blocks[0].filter=comparison_expression("=",w.start_expression,w.start_expression);rejects([&]{encode_native_query(bad);});
                    lexeme.name="NaN";numeric.children={std::make_shared<const BoundExpression>(lexeme)};w.start_expression=std::make_shared<const BoundExpression>(numeric);rejects([&]{encode_native_query(ranged);});
                }
                {
                    NativeAnalysisRequest request;auto &q=request.query;q.native_query=true;q.native_query_version=18;q.native_analysis_only=true;q.format_version=3;q.relational=LogicalPlan{};q.native_root=1;
                    NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="v";input.schema={{1,"v",{TypeKind::Decimal,38,0},true}};input.infer_numeric_columns={0};
                    BoundExpression numeric{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};numeric.name="__cspark_native_analysis_numeric";numeric.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"1.250",0,{}})};input.rows={{std::make_shared<const BoundExpression>(numeric)}};
                    NativeQueryBlock b;b.inputs={input};b.joins={{1,0,0,NativeJoinKind::Inner,{}}};b.join_root=1;b.output_schema={{1,"v",{TypeKind::Decimal,38,0},true}};
                    auto c=bind_column(1,"v",input.schema,"v");BoundExpression observer{ExpressionKind::Scalar,c->type,true};observer.name="__cspark_native_analysis_expression";observer.integer=1;observer.children={c};auto observed=std::make_shared<const BoundExpression>(observer);b.projections={{"v",observed}};b.aggregation=true;b.groups={observed};q.native_blocks={b};q.relational->output_schema=b.output_schema;
                    const auto wire=encode_native_analysis(request);check(encode_native_analysis(decode_native_analysis(wire))==wire && wire.find("CSPARK_NATIVE_COMPOSITION 10")!=std::string::npos);
                    rejects([&]{encode_native_query(q);});rejects([&]{validate_statement({q,{}});});rejects([&]{decode_native_query(wire);});rejects([&]{decode_statement(wire);});rejects([&]{decode_native_analysis(wire+" trailing");});
                    auto bad=request;observer.integer=2;bad.query.native_blocks[0].groups={std::make_shared<const BoundExpression>(observer)};rejects([&]{encode_native_analysis(bad);});
                    bad=request;observer.integer=1;observer.children={decimal_expression("2.00")};observer.type=observer.children[0]->type;bad.query.native_blocks[0].groups={std::make_shared<const BoundExpression>(observer)};rejects([&]{encode_native_analysis(bad);});
                    bad=request;bad.query.native_analysis_only=false;rejects([&]{encode_native_query(bad.query);});
                    bad=request;bad.query.native_blocks[0].inputs[0].infer_numeric_columns={1};rejects([&]{encode_native_analysis(bad);});
                    NativeAnalysisResult result{{{"v",{0,"DECIMAL(4,3)",DataType{TypeKind::Decimal,4,3}}}},{{1,"HUGEINT",{}},{2,"BIGINT",DataType{TypeKind::BigInt}}}};
                    const auto result_wire=encode_native_analysis_result(result);check(encode_native_analysis_result(decode_native_analysis_result(result_wire))==result_wire);
                    rejects([&]{decode_native_analysis_result(result_wire+" trailing");});
                    auto invalid_result=result;invalid_result.fields[0].type.public_type=DataType{TypeKind::BigInt};rejects([&]{encode_native_analysis_result(invalid_result);});
                    auto malformed=result_wire;auto version=malformed.find("RESULT 1");malformed.replace(version,8,"RESULT 2");rejects([&]{decode_native_analysis_result(malformed);});
                    auto resolved=request.query;resolved.native_analysis_only=false;resolved.native_blocks[0].inputs[0].infer_numeric_columns.clear();resolved.native_blocks[0].projections[0].expression=c;resolved.native_blocks[0].groups={c};
                    const auto resolved_wire=encode_native_query(resolved);check(encode_native_query(decode_native_query(resolved_wire))==resolved_wire);
                    result.expressions[1].id=1;rejects([&]{encode_native_analysis_result(result);});
                }
                auto invalid_window=windowed;invalid_window.native_query_version=9;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].function="lag";rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].filter=ref;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].partitions={ref};rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].start=NativeWindowBoundary::Following;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].start_offset=1;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].type={TypeKind::Double};rejects([&]{encode_native_query(invalid_window);});
                auto downgraded_window=window_wire;downgraded_window.replace(0,std::string("CSPARK_NATIVE_QUERY 10").size(),"CSPARK_NATIVE_QUERY 9");rejects([&]{decode_native_query(downgraded_window);});
                auto framed=windowed;auto &aggregate_window=framed.native_blocks[0].windows[0];aggregate_window.function="count";aggregate_window.arguments={left};aggregate_window.start=NativeWindowBoundary::Preceding;aggregate_window.end=NativeWindowBoundary::Following;aggregate_window.start_offset=3;aggregate_window.end_offset=2;
                const auto framed_wire=encode_native_query(framed);check(encode_native_query(decode_native_query(framed_wire))==framed_wire);
                invalid_window=framed;invalid_window.native_blocks[0].windows[0].end_offset=UINT64_MAX;rejects([&]{encode_native_query(invalid_window);});
                auto extended=framed;extended.native_query_version=11;
                auto &extended_window=extended.native_blocks[0].windows[0];
                extended_window.frame_unit=NativeWindowFrameUnit::Groups;extended_window.exclusion=NativeWindowExclusion::Ties;
                const auto groups_wire=encode_native_query(extended);check(groups_wire.rfind("CSPARK_NATIVE_QUERY 11",0)==0 && encode_native_query(decode_native_query(groups_wire))==groups_wire);
                invalid_window=extended;invalid_window.native_query_version=10;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].order.clear();rejects([&]{encode_native_query(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Range;rejects([&]{encode_native_query(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].exclusion=static_cast<NativeWindowExclusion>(4);rejects([&]{encode_native_query(invalid_window);});
                extended_window.frame_unit=NativeWindowFrameUnit::Range;extended_window.start=NativeWindowBoundary::UnboundedPreceding;extended_window.end=NativeWindowBoundary::CurrentRow;extended_window.start_offset=extended_window.end_offset=0;
                for(const auto exclusion:{NativeWindowExclusion::NoOthers,NativeWindowExclusion::CurrentRow,NativeWindowExclusion::Group,NativeWindowExclusion::Ties}){
                    extended_window.exclusion=exclusion;const auto encoded=encode_native_query(extended);check(encode_native_query(decode_native_query(encoded))==encoded);
                }
                auto mixed_sets=extended;mixed_sets.native_query_version=12;
                NativeQueryBlock intersect;intersect.kind=NativeQueryKind::IntersectAll;intersect.left=1;intersect.right=1;
                intersect.output_schema=mixed_sets.native_blocks[0].output_schema;mixed_sets.native_blocks.push_back(intersect);
                mixed_sets.native_root=2;mixed_sets.relational->output_schema=intersect.output_schema;
                const auto mixed_set_wire=encode_native_query(mixed_sets);
                const auto mixed_set_value=decode_native_query(mixed_set_wire);
                check(encode_native_query(mixed_set_value)==mixed_set_wire && mixed_set_value.native_blocks[0].windows[0].frame_unit==NativeWindowFrameUnit::Range &&
                    mixed_set_value.native_blocks[0].windows[0].exclusion==NativeWindowExclusion::Ties);
                for(const auto function:{"percent_rank","cume_dist"}){
                    auto fractional=windowed;fractional.native_query_version=11;auto &fractional_block=fractional.native_blocks[0];fractional_block.windows[0].function=function;fractional_block.windows[0].type={TypeKind::Double};
                    auto fraction_reference=reference;fraction_reference.type={TypeKind::Double};fractional_block.projections.back().expression=std::make_shared<const BoundExpression>(fraction_reference);fractional_block.output_schema.back().type={TypeKind::Double};fractional.relational->output_schema=fractional_block.output_schema;
                    const auto encoded=encode_native_query(fractional);check(encode_native_query(decode_native_query(encoded))==encoded);
                    invalid_window=fractional;invalid_window.native_query_version=10;rejects([&]{encode_native_query(invalid_window);});
                }


            }
            auto bad_multi=multi;bad_multi.native_joins[4].left=5;rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_joins[3].source=2;rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_joins[2].condition=comparison_expression("=",left,third);rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_joins[4].right=1;rejects([&]{encode_native_query(bad_multi);});
            bad_multi=multi;bad_multi.native_query_version=5;rejects([&]{encode_native_query(bad_multi);});
            auto multi_downgrade=multi_wire;multi_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 8").size(),"CSPARK_NATIVE_QUERY 7");rejects([&]{decode_native_query(multi_downgrade);});
            auto invalid_left=left_join;invalid_left.native_query_version=5;rejects([&]{encode_native_query(invalid_left);});
            invalid_left=left_join;invalid_left.native_join_kind=NativeJoinKind::Inner;rejects([&]{encode_native_query(invalid_left);});
            invalid_left=left_join;invalid_left.relational->relations.resize(1);invalid_left.relational->join_condition.reset();rejects([&]{encode_native_query(invalid_left);});
            invalid_left=left_join;invalid_left.native_join_kind=static_cast<NativeJoinKind>(2);rejects([&]{encode_native_query(invalid_left);});
            invalid_left=left_join;auto nonnull_right=*right;nonnull_right.nullable=false;
            invalid_left.relational->projections[0].expression=std::make_shared<const BoundExpression>(std::move(nonnull_right));
            rejects([&]{encode_native_query(invalid_left);});
            auto left_downgrade=v6;left_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 6").size(),"CSPARK_NATIVE_QUERY 5");
            rejects([&]{decode_native_query(left_downgrade);});
            value.relational->projections[0].aggregate=AggregateFunction::Sum;
            rejects([&]{encode_native_query(value);});
        }
        std::cout<<"PASS native query codecs, version boundaries, invalid descriptors and analysis isolation\n";
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
