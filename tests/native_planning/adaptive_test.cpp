#include "../native_query_fixture.hpp"
#include "cspark/native_planning/adaptive.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include <functional>
#include <iostream>
#include <stdexcept>

namespace {
using namespace cspark;
void check(bool ok,const std::string &message){if(!ok)throw std::runtime_error(message);}
void rejects(const std::function<void()> &action){bool rejected=false;try{action();}catch(const std::exception &){rejected=true;}check(rejected,"corrupt native adaptive input was treated as unsupported");}
TableCatalog sources(DataType type={}) {
    TableDefinition left;left.schema={{7,"k",type,true},{19,"v",{},true}};left.files={"/does-not-exist/native-adaptive-left.parquet"};
    auto right=left;right.files={"/does-not-exist/native-adaptive-right.parquet"};return {{"left_source",left},{"right_source",right}};
}
NativeTaskFragment hash_join(DataType type={}) {
    const auto fixed=sources(type);auto query=test::join_query_fixture(fixed,"left_source","right_source");
    query.native_blocks[0].filter=comparison_expression(">",test::query_column(query,1,"v"),integer_expression(0));
    const auto plan=compile_native_query(query,fixed,3);
    for(const auto &stage:plan.stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::HashJoin)return *stage.native_fragment;
    throw std::runtime_error("native adaptive fixture did not produce a Hash Join");
}
void contracts() {
    for(const auto &type:std::vector<DataType>{{},{TypeKind::Double},{TypeKind::Varchar},{TypeKind::Decimal,12,3}}){
        const auto original=hash_join(type);const auto before=encode_native_task_fragment(original);
        const auto proof=inspect_native_adaptive_join(original);check(bool(proof),"ordinary native Inner Join was not inspected");
        check(proof->probe_port && proof->build_port && proof->probe_port!=proof->build_port && proof->probe_key.port==proof->probe_port && proof->build_key.port==proof->build_port,"native adaptive facts confused actual child/source ports");
        for(const auto &key:{proof->probe_key,proof->build_key}){bool found=false;for(const auto &source:original.sources)if(source.port==key.port)for(const auto &field:source.schema)found|=field.id==key.field;check(found,"native adaptive key is not a public source field ID");}
        const auto &broadcast=proof->broadcast_fragment;
        check(broadcast.format_version==17 && broadcast.join_keys && broadcast.partitioning.scope==NativePartitionScope::BroadcastJoin && broadcast.partitioning.broadcast && broadcast.partitioning.broadcast->probe_port==proof->probe_port && broadcast.partitioning.broadcast->build_port==proof->build_port && native_task_protocol(broadcast)==26,"native adaptive rebind lost its existing Broadcast capability");
        auto unchanged=broadcast;unchanged.format_version=original.format_version;unchanged.join_keys=original.join_keys;unchanged.partitioning=original.partitioning;
        check(encode_native_task_fragment(unchanged)==before && encode_native_task_fragment(original)==before,"native adaptive rebind changed payload or unrelated immutable fields");
        check(!inspect_native_adaptive_join(broadcast),"already Broadcast graph was reclassified as a Hash candidate");
        const auto &skew=proof->skew_fragment;check(skew.format_version==18 && skew.join_keys && skew.partitioning.scope==NativePartitionScope::SkewJoin && !skew.partitioning.broadcast && skew.partitioning.keys[0].port==proof->probe_port && skew.partitioning.keys[1].port==proof->build_port && native_task_protocol(skew)==27,"native Skew lost actual child order or Task27 capability");
        auto skew_unchanged=skew;skew_unchanged.format_version=original.format_version;skew_unchanged.join_keys=original.join_keys;skew_unchanged.partitioning=original.partitioning;check(encode_native_task_fragment(skew_unchanged)==before,"native Skew rebind changed payload or unrelated fields");
        check(!inspect_native_adaptive_join(skew),"already Skew graph became a fresh Hash candidate");
        auto reversed=skew;std::swap(reversed.partitioning.keys[0],reversed.partitioning.keys[1]);rejects([&]{(void)inspect_native_adaptive_join(reversed);});
        auto bad_version=skew;bad_version.format_version=17;rejects([&]{(void)inspect_native_adaptive_join(bad_version);});
        auto bad=original;bad.payload="invalid-payload";rejects([&]{(void)inspect_native_adaptive_join(bad);});
        bad=original;bad.output_schema[0].type={TypeKind::Boolean};rejects([&]{(void)inspect_native_adaptive_join(bad);});
        bad=broadcast;std::swap(bad.partitioning.broadcast->probe_port,bad.partitioning.broadcast->build_port);rejects([&]{(void)inspect_native_adaptive_join(bad);});
    }
    const auto fixed=sources();
    for(unsigned shape=0;shape<6;++shape){
        auto query=shape==0?test::scan_query_fixture("left_source",fixed.at("left_source")):
            test::join_query_fixture(fixed,"left_source","right_source",shape==1?NativeJoinKind::Left:NativeJoinKind::Inner);
        const auto key=test::query_column(query,1,"k");test::query_outputs(query,{{"k",key}});auto &block=query.native_blocks[0];
        if(shape==2){block.aggregation=true;block.groups={key};block.aggregates={{"count_star",{}, {}}};test::query_outputs(query,{{"k",key},{"count",test::aggregate_reference({},1,false)}});}
        if(shape==3){block.order={{key,false,false}};block.has_slice=true;block.limit=1;}
        if(shape==4){NativeQueryWindow window;window.function="row_number";window.type={};block.windows={window};BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__cspark_native_window";reference.integer=1;test::query_outputs(query,{{"k",key},{"row_number",std::make_shared<const BoundExpression>(reference)}});}
        if(shape==5)block.joins.back().condition=comparison_expression("=",arithmetic_expression(ExpressionKind::Add,key,integer_expression(1)),test::query_column(query,2,"k"));
        const auto plan=compile_native_query(query,fixed,3);
        check(!inspect_native_adaptive_join(*plan.stages.back().native_fragment),"global/outer/computed native graph was admitted: "+std::to_string(shape));
        const auto &terminal=*plan.stages.back().native_fragment;
        if(terminal.partitioning.scope==NativePartitionScope::HashJoin || terminal.partitioning.scope==NativePartitionScope::HashJoinAggregate){auto forged=terminal;forged.format_version=18;forged.join_keys=true;forged.partitioning.scope=NativePartitionScope::SkewJoin;forged.partitioning.broadcast.reset();rejects([&]{(void)inspect_native_adaptive_join(forged);});}
    }
    NativeQuery constant;constant.native_query=true;constant.native_query_version=19;constant.native_root=1;constant.relational=LogicalPlan{};constant.native_blocks={NativeQueryBlock{}};test::query_outputs(constant,{{"value",integer_expression(1)}});
    const auto source_free=compile_native_query(constant,{},3);check(!inspect_native_adaptive_join(*source_free.stages[0].native_fragment),"source-free graph became Join candidate");
}
}
int main(){try{contracts();std::cout<<"PASS native adaptive actual-graph inspection and same-payload Broadcast rebind\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
